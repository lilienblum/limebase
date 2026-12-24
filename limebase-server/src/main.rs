#[cfg(feature = "s3")]
mod bucket;
mod management;
mod shutdown;
mod tools;
mod transfer;

use anyhow::{Context, Result, ensure};
use base64::prelude::{BASE64_STANDARD, Engine as _};
use clap::{Parser, Subcommand};
use limebase::{
    ClusterConfig, Database, DatabaseConfig, Limebase, LimebaseConfig,
    cluster::{Cluster, DatabaseName, PeerTransport},
    sql::QueryLimits,
};
use object_store::{local::LocalFileSystem, path::Path};
use std::{borrow::Cow, env, path::PathBuf, sync::Arc};
use tokio::{net::TcpListener, task::JoinSet};
use turso_sdk_kit::rsapi::statement_cache;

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
    /// Write an unencrypted database file that the Turso shell can open.
    #[cfg_attr(feature = "s3", command(group(clap::ArgGroup::new("storage-source").args(["dir", "bucket"]))))]
    Dump {
        /// New Turso database file. Keep it private.
        file: PathBuf,
        #[command(flatten)]
        target: DatabaseTarget,
    },
    /// Replace a standalone database.
    #[cfg_attr(
        feature = "s3",
        command(about = "Replace a standalone database or initialize an empty bucket database")
    )]
    Import {
        /// Turso file or encrypted database directory. For local imports, set
        /// LIMEBASE_SOURCE_KEY to decrypt a file or use a different directory key.
        file: PathBuf,
        #[command(flatten)]
        target: DatabaseTarget,
    },
    /// Restore from the archive or a stopped replica after fencing the old primary.
    Recover {
        /// Use an existing filesystem archive. The default source is LIMEBASE_STORAGE_BUCKET.
        #[arg(long, conflicts_with = "offline")]
        archive_dir: Option<PathBuf>,
        /// Prefix for archive objects in the bucket or filesystem archive (default: archive root).
        #[arg(long, value_name = "PREFIX")]
        storage_prefix: Option<String>,
        #[command(flatten)]
        store: StoreSelector,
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
    Cleanup {
        #[command(flatten)]
        storage: Storage,
        /// Filesystem archive to inspect.
        #[arg(long)]
        #[cfg_attr(
            feature = "s3",
            arg(conflicts_with = "bucket", required_unless_present = "bucket")
        )]
        #[cfg_attr(not(feature = "s3"), arg(required = true))]
        archive_dir: Option<PathBuf>,
        #[command(flatten)]
        store: StoreSelector,
        /// Delete payload parts proven unreachable by a confirmed upload.
        #[arg(long)]
        apply: bool,
    },
}

#[derive(clap::Args)]
struct StoreSelector {
    /// Select a SQL database (default: main).
    #[arg(long, value_name = "NAME")]
    database: Option<DatabaseName>,
    /// Select a KV store.
    #[arg(long, value_name = "NAME", value_parser = DatabaseName::kv, conflicts_with = "database")]
    kv: Option<DatabaseName>,
}

impl StoreSelector {
    fn into_name(self) -> DatabaseName {
        self.kv.or(self.database).unwrap_or_default()
    }
}

#[derive(clap::Args)]
struct Serve {
    /// Process-wide estimated byte budget for cached SQL programs. Zero disables retention.
    #[arg(long, env = "LIMEBASE_STATEMENT_CACHE_BYTES", default_value_t = statement_cache::DEFAULT_MAX_BYTES)]
    statement_cache_bytes: usize,
    /// Maximum bytes in a single SQL text or blob value.
    #[arg(long, env = "LIMEBASE_MAX_VALUE_BYTES", default_value_t = QueryLimits::default().max_value_bytes)]
    max_value_bytes: usize,
    /// Maximum bytes in one raw SQL result row.
    #[arg(long, env = "LIMEBASE_MAX_ROW_BYTES", default_value_t = QueryLimits::default().max_row_bytes)]
    max_row_bytes: usize,
    /// Maximum bytes in a buffered SQL response or one streamed row.
    #[arg(long, env = "LIMEBASE_MAX_RESULT_BYTES", default_value_t = QueryLimits::default().max_result_bytes)]
    max_result_bytes: usize,
    /// SQL statement timeout in seconds. Zero disables the deadline.
    #[arg(long, env = "LIMEBASE_STATEMENT_TIMEOUT", value_name = "SECONDS", default_value_t = QueryLimits::default().statement_timeout.as_secs() as u32)]
    statement_timeout: u32,
    /// Restrict SQL and KV service to these names. Omit to open stores on demand.
    #[arg(long = "database", value_name = "NAME")]
    databases: Vec<DatabaseName>,
    /// Address and port to bind. Repeat for multiple listeners. Use :PORT for all IPv4 interfaces.
    #[arg(long, default_value = "127.0.0.1:8080")]
    listen: Vec<String>,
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
    /// Prefix for archive objects in the bucket or filesystem archive (default: archive root).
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

    fn local_path(&self) -> Path {
        self.name().storage_prefix(&Path::default())
    }

    #[cfg(feature = "s3")]
    fn archive_path(&self) -> Result<Path> {
        Ok(self.name().storage_prefix(&self.storage.prefix()?))
    }

    fn connect(&self) -> Result<Connection> {
        self.storage.connect(self.dir.as_deref())
    }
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
            store,
            from_replica_dir,
            offline,
            dir,
        }) => {
            let database = store.into_name();
            let name = Some(&database);
            let namespace = Path::parse(storage_prefix.as_deref().unwrap_or_default())?;
            let prefix = database.storage_prefix(&namespace);
            let key = encryption_key()?;
            let position = if offline {
                let source = from_replica_dir
                    .as_deref()
                    .context("offline recovery requires a replica disk")?;
                let recorded =
                    Cluster::retained_archive_path(key, name, &database.replica_directory(source))?
                        .context("replica disk has no recorded archive")?;
                ensure!(
                    storage_prefix.is_none() || recorded == prefix,
                    "replica is bound to a different archive prefix"
                );
                Cluster::recover_from_replica_offline(key, recorded, name, source, &dir).await?
            } else {
                let backend = match archive_dir {
                    Some(path) => Backend::Local(Arc::new(LocalFileSystem::new_with_prefix(path)?)),
                    #[cfg(feature = "s3")]
                    None => bucket::from_env()?,
                    #[cfg(not(feature = "s3"))]
                    None => anyhow::bail!("recovery needs --archive-dir or --offline"),
                };
                let archive = Connection { backend, key }.open(prefix);
                match from_replica_dir {
                    Some(source) => {
                        Cluster::recover_from_replica(&archive, name, &source, &dir).await?
                    }
                    None => Cluster::recover_from_archive(&archive, name, &dir).await?,
                }
            };
            println!(
                "Recovered through revision {}",
                position.map_or(0, |r| r.revision)
            );
        }
        Some(Command::Cleanup {
            storage,
            archive_dir,
            store,
            apply,
        }) => {
            let archive = storage
                .connect(archive_dir.as_deref())?
                .open(store.into_name().storage_prefix(&storage.prefix()?));
            let report = archive.cleanup_archive(apply).await?;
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
    fn query_limits(&self) -> QueryLimits {
        QueryLimits {
            max_value_bytes: self.max_value_bytes,
            max_row_bytes: self.max_row_bytes,
            max_result_bytes: self.max_result_bytes,
            statement_timeout: std::time::Duration::from_secs(self.statement_timeout.into()),
        }
    }

    async fn router(self) -> Result<axum::Router> {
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
        let mut config = LimebaseConfig::new()
            .with_client_token(token.clone())
            .with_query_limits(self.query_limits());
        let on_demand = self.databases.is_empty();
        let disk_dir = self.dir.unwrap_or_else(|| {
            PathBuf::from(if replicated {
                "replica"
            } else {
                "limebase-data"
            })
        });
        if let (true, Backend::Local(store)) = (replicated, &connection.backend) {
            let sql = store.path_to_filesystem(&prefix.clone().join("sql"))?;
            limebase::cluster::check_server_storage_paths(
                &disk_dir,
                sql.parent().context("invalid archive directory")?,
            )?;
        }
        let catalog = if replicated {
            connection.open(prefix.clone())
        } else {
            Database::open_catalog(&disk_dir, connection.key)?
        };
        if !on_demand {
            let mut seen = std::collections::BTreeSet::new();
            for name in &self.databases {
                ensure!(
                    seen.insert(name),
                    "duplicate database name: {}",
                    name.as_str()
                );
            }
            let mut databases = Vec::with_capacity(self.databases.len());
            for name in &self.databases {
                let db = if replicated {
                    connection.open(name.storage_prefix(&prefix))
                } else {
                    Database::open_node(name.replica_directory(&disk_dir), connection.key).await?
                };
                databases.push(match &self.primary_url {
                    Some(url) => DatabaseConfig::replica(name.as_str(), db, url.clone()),
                    None => DatabaseConfig::primary(name.as_str(), db),
                });
            }
            config.set_databases(databases)?;
        }
        let mut kv_config = LimebaseConfig::new().with_client_token(token.clone());
        if replicated {
            let mut peer = ClusterConfig::fixed(&disk_dir, token.clone())?;
            peer.transport = Some(cli_peer_transport()?);
            let role = match self.primary_url {
                Some(url) => peer.clone().follow(url),
                None => peer.clone(),
            };
            kv_config.cluster = Some(role.clone());
            config.cluster = Some(if on_demand { role } else { peer });
        }
        let kv = Limebase::kv_router(kv_config, catalog.clone(), self.databases).await?;
        let sql = if on_demand {
            Limebase::on_demand_router(config, catalog).await?
        } else {
            Limebase::open(config).await?.router()
        };
        let diagnostics = axum::routing::get(statement_cache_stats).route_layer(
            axum::middleware::from_fn_with_state(Arc::new(token), limebase::http::authorize),
        );
        Ok(sql.merge(kv).route("/v1/statement-cache", diagnostics))
    }
}

async fn statement_cache_stats() -> axum::Json<serde_json::Value> {
    let stats = statement_cache::stats();
    axum::Json(serde_json::json!({
        "max_bytes": stats.max_bytes,
        "retained_bytes": stats.retained_bytes,
        "hits": stats.hits,
        "misses": stats.misses,
        "evictions": stats.evictions,
        "compile_nanos": stats.compile_nanos,
    }))
}

async fn serve(args: Serve) -> Result<()> {
    ensure!(
        statement_cache::configure(args.statement_cache_bytes),
        "statement cache already initialized"
    );
    let mut listeners = Vec::with_capacity(args.listen.len());
    for address in &args.listen {
        let listener = TcpListener::bind(listen_address(address).as_ref())
            .await
            .with_context(|| format!("bind --listen {address}"))?;
        listeners.push((listener.local_addr()?, listener));
    }
    let routes = args.router().await?;
    let stop = shutdown::signal()?;
    let mut servers = JoinSet::new();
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

    /// Offline commands take the same native engine lock as a running primary.
    /// A bucket is an archive handle and uses its own transfer operations.
    async fn database(&self, prefix: Path, name: Option<&DatabaseName>) -> Result<Database> {
        match &self.backend {
            Backend::Local(store) => {
                let directory = store.path_to_filesystem(&prefix)?;
                let binding =
                    Cluster::retained_archive_path(self.key, name, &directory)?.unwrap_or(prefix);
                Cluster::open_offline_primary(&self.open(binding), name, &directory).await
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
    fn local_transfers_select_a_named_database() {
        for command in ["dump", "import"] {
            let cli = Cli::try_parse_from([
                "limebase",
                command,
                "notes.db",
                "--dir",
                "dev",
                "--database",
                "notes",
            ])
            .unwrap();
            let Some(Command::Dump { file, target } | Command::Import { file, target }) =
                cli.command
            else {
                panic!("expected a database transfer")
            };
            assert_eq!(file, PathBuf::from("notes.db"));
            assert_eq!(target.dir.as_deref(), Some(std::path::Path::new("dev")));
            assert_eq!(target.name().as_str(), "notes");
        }
    }

    #[test]
    fn sql_limit_flags_override_each_budget() {
        let cli = Cli::try_parse_from([
            "limebase",
            "--max-value-bytes",
            "1024",
            "--max-row-bytes",
            "2048",
            "--max-result-bytes",
            "4096",
            "--statement-timeout",
            "0",
        ])
        .unwrap();
        assert_eq!(
            cli.server.query_limits(),
            QueryLimits {
                max_value_bytes: 1024,
                max_row_bytes: 2048,
                max_result_bytes: 4096,
                statement_timeout: std::time::Duration::ZERO,
            }
        );
        assert!(Cli::try_parse_from(["limebase", "--statement-timeout", "-1"]).is_err());
    }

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
