#[cfg(feature = "s3")]
mod bucket;
mod kv;
mod management;
mod resp;
mod shutdown;
mod tools;
mod transfer;

use anyhow::{Context, Result, ensure};
use base64::prelude::{BASE64_STANDARD, Engine as _};
use clap::{Parser, Subcommand};
use limebase::{
    ClusterConfig, Database, DatabaseConfig, Limebase, LimebaseConfig,
    cluster::{DatabaseName, PeerTransport},
};
use object_store::{local::LocalFileSystem, path::Path};
use std::{borrow::Cow, env, path::PathBuf, sync::Arc};
use tokio::{net::TcpListener, task::JoinSet};

#[derive(Parser)]
#[command(
    name = "limebase",
    version,
    about = "Serve Limebase databases over HTTP",
    args_conflicts_with_subcommands = true
)]
struct Cli {
    #[command(subcommand)]
    command: Option<Command>,
    #[command(flatten)]
    server: Serve,
}

#[derive(Subcommand)]
enum Command {
    /// Archive the writer's current committed revision and wait for confirmation.
    Backup {
        #[command(flatten)]
        target: management::Target,
    },
    /// Show the writer, backup checkpoint and configured replicas.
    Status {
        #[command(flatten)]
        target: management::Target,
        /// Print the full report as JSON.
        #[arg(long)]
        json: bool,
    },
    /// Execute one SQL statement and print its result as JSON.
    #[cfg_attr(feature = "s3", command(group(clap::ArgGroup::new("storage-source").args(["dir", "bucket"]))))]
    Query {
        sql: String,
        #[command(flatten)]
        target: DatabaseTarget,
        /// Query a server or database at its HTTP(S) base URL.
        #[arg(long, conflicts_with_all = ["dir", "storage_prefix"])]
        #[cfg_attr(feature = "s3", arg(conflicts_with = "bucket"))]
        url: Option<reqwest::Url>,
    },
    /// Save one committed snapshot to a new plaintext SQLite file. Rerun to resume.
    #[cfg_attr(feature = "s3", command(group(clap::ArgGroup::new("storage-source").args(["dir", "bucket"]))))]
    Dump {
        file: PathBuf,
        #[command(flatten)]
        target: DatabaseTarget,
    },
    /// Initialize an empty Limebase database from a local SQLite file. Rerun to resume.
    Import {
        file: PathBuf,
        #[command(flatten)]
        target: DatabaseTarget,
    },
    /// Restore from the archive or a stopped replica after fencing the old primary.
    Recover {
        /// Use an existing filesystem archive. The default source is LIMEBASE_STORAGE_BUCKET.
        #[arg(long, conflicts_with = "offline")]
        archive_dir: Option<PathBuf>,
        /// Deployment storage prefix (default: storage root).
        #[arg(long, value_name = "PREFIX")]
        storage_prefix: Option<String>,
        /// Select the SQL database to recover.
        #[arg(long, value_name = "NAME", default_value = "main")]
        database: DatabaseName,
        /// Local directory used by the stopped replica.
        #[arg(long)]
        from_replica_dir: Option<PathBuf>,
        /// Use only the stopped replica's installed position, even if the archive may be newer.
        #[arg(long, requires = "from_replica_dir")]
        offline: bool,
        /// Destination for the recovered writer. Each database needs a fresh directory.
        #[arg(long)]
        dir: PathBuf,
    },
    /// Inspect backup parts and optionally remove proven losing uploads.
    #[cfg_attr(feature = "s3", command(group(clap::ArgGroup::new("storage-source").args(["dir", "bucket"]))))]
    Cleanup {
        #[command(flatten)]
        target: DatabaseTarget,
        /// Delete payload parts proven unreachable by a confirmed upload.
        #[arg(long)]
        apply: bool,
    },
}

#[derive(clap::Args)]
struct Serve {
    /// Restrict SQL and KV service to these names. Omit to open stores on demand.
    #[arg(long = "database", value_name = "NAME")]
    databases: Vec<DatabaseName>,
    /// Address and port to bind. Repeat for multiple listeners. Use :PORT for all IPv4 interfaces.
    #[arg(long, default_value = "127.0.0.1:8080")]
    listen: Vec<String>,
    /// Optional Redis RESP2 TCP listen address for authenticated KV clients.
    #[arg(long, value_name = "ADDRESS", conflicts_with = "primary_url")]
    redis_listen: Option<String>,
    #[command(flatten)]
    storage: Storage,
    /// Follow this primary as a replica.
    #[arg(long, value_name = "URL")]
    primary_url: Option<reqwest::Url>,
    /// Persistent on-disk data (default: ./limebase-data standalone, ./replica with backups or replication).
    #[arg(long)]
    dir: Option<PathBuf>,
    /// Use a local filesystem archive for a replicated deployment.
    #[arg(long)]
    #[cfg_attr(feature = "s3", arg(conflicts_with = "bucket"))]
    archive_dir: Option<PathBuf>,
}

#[derive(clap::Args)]
struct Storage {
    /// Use the S3-compatible bucket named by LIMEBASE_STORAGE_BUCKET.
    #[cfg(feature = "s3")]
    #[arg(long)]
    bucket: bool,
    /// Deployment storage prefix (default: storage root).
    #[arg(long, value_name = "PREFIX")]
    storage_prefix: Option<String>,
}

#[derive(clap::Args)]
struct DatabaseTarget {
    #[command(flatten)]
    storage: Storage,
    /// Local node directory. Bucket imports keep the primary here (default: ./replica).
    #[arg(long)]
    dir: Option<PathBuf>,
    /// Select a SQL database (default: main for a local disk or bucket).
    #[arg(long, value_name = "NAME")]
    database: Option<DatabaseName>,
}

impl DatabaseTarget {
    fn name(&self) -> DatabaseName {
        self.database.clone().unwrap_or_default()
    }

    fn path(&self) -> Result<Path> {
        Ok(self.name().storage_prefix(&self.storage.prefix()?))
    }

    fn open(&self) -> Result<Database> {
        Ok(self.connect()?.open(self.path()?))
    }

    fn connect(&self) -> Result<Connection> {
        self.storage.connect(self.dir.as_deref())
    }
}

// Both the local node and the object store use the validated namespace. This
// keeps import, named serving, and offline recovery on the same physical disk.
fn local_namespace(root: &std::path::Path, prefix: &Path) -> PathBuf {
    prefix
        .parts()
        .fold(root.to_path_buf(), |dir, part| dir.join(part.as_ref()))
}

fn env_setting(name: &str) -> Result<String> {
    env::var(name).with_context(|| format!("set {name} to a valid UTF-8 value"))
}

fn decode_secret(name: &str, value: &str) -> Result<[u8; 32]> {
    let mut bytes = [0; 32];
    ensure!(
        BASE64_STANDARD.decode_slice(value, &mut bytes) == Ok(bytes.len()),
        "{name} must encode 32 bytes in standard padded Base64"
    );
    Ok(bytes)
}

fn encryption_key() -> Result<[u8; 32]> {
    decode_secret(
        "LIMEBASE_ENCRYPTION_KEY",
        &env_setting("LIMEBASE_ENCRYPTION_KEY")?,
    )
}

fn listen_address(listen: &str) -> Cow<'_, str> {
    match listen.strip_prefix(':') {
        Some(port) if !port.contains(':') => format!("0.0.0.0:{port}").into(),
        _ => listen.into(),
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    match cli.command {
        Some(Command::Backup { target }) => target.backup().await?,
        Some(Command::Status { target, json }) => target.status(json).await?,
        Some(Command::Query { sql, target, url }) => tools::query(sql, target, url).await?,
        Some(Command::Dump { file, target }) => transfer::dump(&file, target).await?,
        Some(Command::Import { file, target }) => transfer::import(&file, target).await?,
        Some(Command::Recover {
            archive_dir,
            storage_prefix,
            database,
            from_replica_dir,
            offline,
            dir,
        }) => {
            use limebase::cluster::Cluster;
            let name = Some(&database);
            let namespace = Path::parse(storage_prefix.as_deref().unwrap_or_default())?;
            let dest = local_namespace(&dir, &namespace);
            let source = from_replica_dir.map(|p| local_namespace(&p, &namespace));
            let prefix = database.storage_prefix(&namespace);
            let key = encryption_key()?;
            let position = if offline {
                Cluster::recover_from_replica_offline(
                    key,
                    prefix,
                    name,
                    source
                        .as_deref()
                        .context("offline recovery requires a replica disk")?,
                    &dest,
                )
                .await?
            } else {
                let backend = match archive_dir {
                    Some(path) => Backend::Local(Arc::new(LocalFileSystem::new_with_prefix(path)?)),
                    #[cfg(feature = "s3")]
                    None => bucket::from_env()?,
                    #[cfg(not(feature = "s3"))]
                    None => anyhow::bail!("recovery needs --archive-dir or --offline"),
                };
                let archive = Connection { backend, key }.open(prefix);
                match source {
                    Some(source) => {
                        Cluster::recover_from_replica(&archive, name, &source, &dest).await?
                    }
                    None => Cluster::recover_from_archive(&archive, name, &dest).await?,
                }
            };
            println!(
                "Recovered through revision {}",
                position.map_or(0, |r| r.revision)
            );
        }
        Some(Command::Cleanup { target, apply }) => {
            let report = target.open()?.cleanup_native_archive(apply).await?;
            println!(
                "published={} unreachable={} unresolved={} applied={apply}",
                report.published, report.unreachable, report.unresolved
            );
        }
        None => serve(cli.server).await?,
    }
    Ok(())
}

impl Serve {
    async fn routes(self) -> Result<(axum::Router, Option<Arc<kv::Catalog>>)> {
        #[cfg(feature = "s3")]
        let backed_up = self.storage.bucket;
        #[cfg(not(feature = "s3"))]
        let backed_up = false;
        let replicated = backed_up || self.archive_dir.is_some() || self.primary_url.is_some();
        let storage_dir = if replicated {
            &self.archive_dir
        } else {
            &self.dir
        };
        let connection = self.storage.connect(storage_dir.as_deref())?;
        let prefix = self.storage.prefix()?;
        let token = env_setting("LIMEBASE_AUTH_TOKEN")?;
        decode_secret("LIMEBASE_AUTH_TOKEN", &token)?;
        let mut config = LimebaseConfig::new().with_client_token(token.clone());
        let on_demand = self.databases.is_empty();
        let disk_dir = local_namespace(
            self.dir
                .as_deref()
                .unwrap_or(std::path::Path::new("replica")),
            &prefix,
        );
        if let Some(archive) = &self.archive_dir {
            limebase::cluster::check_server_storage_paths(
                &disk_dir,
                &local_namespace(archive, &prefix),
            )?;
        }
        let kv = if self.primary_url.is_none() {
            let root = if replicated {
                disk_dir.clone()
            } else {
                connection.standalone_directory(&prefix)?
            };
            Some(kv::router(
                root,
                prefix.clone(),
                token.clone(),
                Arc::new(connection.clone()),
                replicated,
                self.databases.clone(),
            ))
        } else {
            None
        };
        let mut seen = std::collections::HashSet::new();
        for name in &self.databases {
            ensure!(
                seen.insert(name.as_str()),
                "duplicate database name {}",
                name.as_str()
            );
        }
        if !on_demand {
            let mut databases = Vec::with_capacity(self.databases.len());
            for name in self.databases {
                let path = name.storage_prefix(&prefix);
                let db = if replicated {
                    connection.open(path)
                } else {
                    Database::open_native_node(
                        connection.standalone_directory(&path)?,
                        connection.key,
                    )
                    .await?
                };
                databases.push(match &self.primary_url {
                    Some(url) => DatabaseConfig::replica(name.as_str(), db, url.clone()),
                    None => DatabaseConfig::primary(name.as_str(), db),
                });
            }
            config.set_databases(databases)?;
        }
        let mut peer = if replicated {
            let config = ClusterConfig::fixed(disk_dir, token)?;
            Some(if on_demand {
                match self.primary_url {
                    Some(url) => config.follow(url),
                    None => config,
                }
            } else {
                config
            })
        } else {
            None
        };
        if let Some(peer) = &mut peer {
            peer.transport = Some(cli_peer_transport()?);
        }
        config.cluster = peer;
        let sql = if on_demand {
            let catalog = if replicated {
                connection.open(prefix)
            } else {
                Database::open_native_catalog(
                    connection.standalone_directory(&prefix)?,
                    connection.key,
                )?
            };
            Limebase::on_demand_router(config, catalog).await?
        } else {
            Limebase::open(config).await?.router()
        };
        Ok(match kv {
            Some((kv, catalog)) => (kv.merge(sql), Some(catalog)),
            None => (sql, None),
        })
    }
}

async fn serve(args: Serve) -> Result<()> {
    let mut listeners = Vec::with_capacity(args.listen.len());
    for address in &args.listen {
        let listener = TcpListener::bind(listen_address(address).as_ref())
            .await
            .with_context(|| format!("bind --listen {address}"))?;
        listeners.push((listener.local_addr()?, listener));
    }
    let redis_listener = match &args.redis_listen {
        Some(address) => Some(
            TcpListener::bind(listen_address(address).as_ref())
                .await
                .with_context(|| format!("bind --redis-listen {address}"))?,
        ),
        None => None,
    };
    let (routes, catalog) = args.routes().await?;
    let stop = shutdown::signal()?;
    let mut servers = JoinSet::new();
    if let Some(listener) = redis_listener {
        let catalog = catalog.context("Redis listener requires a KV primary")?;
        eprintln!("Serving Limebase Redis on {}", listener.local_addr()?);
        servers.spawn(resp::serve(listener, catalog));
    }
    for (bound, listener) in listeners {
        let routes = routes.clone();
        servers.spawn(async move { axum::serve(listener, routes).await });
        eprintln!("Serving limebase on http://{bound}");
    }
    tokio::select! {
        result = servers.join_next() => {
            let result = result.context("no HTTP listeners")?;
            result??;
        }
        result = stop => result?,
    }
    Ok(())
}

fn cli_peer_transport() -> Result<PeerTransport> {
    #[cfg(all(target_os = "macos", feature = "replication-tls"))]
    if env::var_os("SSL_CERT_FILE").is_none() && env::var_os("SSL_CERT_DIR").is_none() {
        use rustls_platform_verifier::BuilderVerifierExt;
        // Let Keychain verify the chain during TLS, including for HTTPS proxies.
        // Exporting every native trust anchor at startup costs a round of
        // Keychain calls per client, even when every peer speaks plain HTTP.
        let mut tls = rustls::ClientConfig::builder_with_provider(
            rustls::crypto::aws_lc_rs::default_provider().into(),
        )
        .with_safe_default_protocol_versions()?
        .with_platform_verifier()?
        .with_no_client_auth();
        tls.alpn_protocols.push(b"h2".to_vec());
        tls.alpn_protocols.push(b"http/1.1".to_vec());
        return PeerTransport::from_builder(|| {
            reqwest::Client::builder().tls_backend_preconfigured(tls.clone())
        });
    }
    PeerTransport::from_builder(tools::http_builder)
}

impl Storage {
    fn prefix(&self) -> Result<Path> {
        Ok(Path::parse(
            self.storage_prefix.as_deref().unwrap_or_default(),
        )?)
    }

    fn connect(&self, directory: Option<&std::path::Path>) -> Result<Connection> {
        let key = encryption_key()?;
        #[cfg(feature = "s3")]
        if self.bucket {
            return Ok(Connection {
                backend: bucket::from_env()?,
                key,
            });
        }
        let directory = directory.unwrap_or(std::path::Path::new("limebase-data"));
        let backend = Backend::Local(Arc::new(limebase::open_local_store(directory)?));
        Ok(Connection { backend, key })
    }
}

#[derive(Clone)]
enum Backend {
    Local(Arc<LocalFileSystem>),
    #[cfg(feature = "s3")]
    Bucket {
        store: Arc<object_store::aws::AmazonS3>,
        address: [String; 4],
    },
}

#[derive(Clone)]
struct Connection {
    backend: Backend,
    key: [u8; 32],
}

impl Connection {
    fn open(&self, path: Path) -> Database {
        match &self.backend {
            Backend::Local(store) => Database::new_local(store.clone(), path, self.key),
            #[cfg(feature = "s3")]
            Backend::Bucket { store, .. } => Database::new(store.clone(), path, self.key),
        }
    }

    fn standalone_directory(&self, prefix: &Path) -> Result<PathBuf> {
        match &self.backend {
            Backend::Local(store) => {
                let path = store.path_to_filesystem(&prefix.clone().join("data"))?;
                let root = path.parent().context("invalid native disk directory")?;
                Ok(root.to_path_buf())
            }
            #[cfg(feature = "s3")]
            Backend::Bucket { .. } => anyhow::bail!("standalone serving requires a local disk"),
        }
    }

    /// Offline commands take the same native engine lock as a running primary.
    /// A bucket is an archive handle and uses its own transfer operations.
    async fn database(&self, prefix: Path, name: Option<&DatabaseName>) -> Result<Database> {
        match &self.backend {
            Backend::Local(store) => {
                let data = store.path_to_filesystem(&prefix.clone().join("data"))?;
                let directory = data.parent().context("invalid local database directory")?;
                limebase::cluster::Cluster::open_offline_primary(
                    &self.open(prefix),
                    name,
                    directory,
                )
                .await
            }
            #[cfg(feature = "s3")]
            Backend::Bucket { .. } => {
                anyhow::bail!("a local disk is required for a writable database")
            }
        }
    }
}

#[cfg(test)]
mod cli_tests {
    use super::*;

    #[test]
    fn listen_accepts_repeated_addresses() {
        let parsed = Cli::try_parse_from([
            "limebase",
            "--listen",
            "127.0.0.1:8080",
            "--listen",
            "[::1]:8080",
            "--listen",
            ":8081",
        ])
        .unwrap();
        assert_eq!(
            parsed.server.listen,
            ["127.0.0.1:8080", "[::1]:8080", ":8081"]
        );
        assert!(parsed.server.primary_url.is_none());
        assert_eq!(listen_address(":8081"), "0.0.0.0:8081");
    }

    #[test]
    fn a_replica_only_takes_the_primary_url() {
        let parsed =
            Cli::try_parse_from(["limebase", "--primary-url", "https://primary.example.com/"])
                .unwrap();
        assert_eq!(
            parsed.server.primary_url.unwrap().as_str(),
            "https://primary.example.com/"
        );
    }

    #[cfg(feature = "s3")]
    #[test]
    fn recovery_allows_an_optional_replica_disk() {
        for source in [vec![], vec!["--from-replica-dir", "replica"]] {
            let args = ["limebase", "recover", "--dir", "new-disk"];
            let parsed =
                Cli::try_parse_from(args.into_iter().chain(source.iter().copied())).unwrap();
            let Some(Command::Recover {
                from_replica_dir, ..
            }) = parsed.command
            else {
                panic!("expected recovery command")
            };
            assert_eq!(from_replica_dir.is_some(), !source.is_empty());
        }
    }
}
