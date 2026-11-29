#[cfg(feature = "s3")]
mod bucket;
#[cfg(feature = "bench-s3-trace")]
mod query_trace;
mod shutdown;
mod tools;
mod transfer;

use anyhow::{Context, Result, ensure};
use axum::Router;
use base64::prelude::{BASE64_STANDARD, Engine as _};
use clap::{Parser, Subcommand};
use limebase::{
    ClusterConfig, Database, Limebase, LimebaseConfig,
    cluster::{DatabaseName, PeerTransport},
};
use object_store::{local::LocalFileSystem, path::Path};
use std::{env, net::SocketAddr, path::PathBuf, sync::Arc};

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
    /// Execute one SQL statement and print its result as JSON.
    Query {
        sql: String,
        #[command(flatten)]
        target: DatabaseTarget,
        /// Query a server or database at its HTTP(S) base URL.
        #[arg(long, conflicts_with_all = ["data_dir", "storage_prefix"])]
        #[cfg_attr(feature = "s3", arg(conflicts_with = "s3"))]
        url: Option<reqwest::Url>,
    },
    /// Save one committed snapshot to a new plaintext SQLite file. Rerun to resume.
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
    /// Reconstruct a new writer directory from its archive and a stopped read replica.
    Recover {
        #[command(flatten)]
        target: DatabaseTarget,
        /// Local directory used by the stopped replica.
        #[arg(long)]
        from_replica_dir: PathBuf,
        /// Destination for the recovered writer. Each database needs a fresh directory.
        #[arg(long)]
        cluster_local_dir: PathBuf,
    },
    /// Inspect tracked uploads and optionally remove unreachable payloads.
    Cleanup {
        #[command(flatten)]
        target: DatabaseTarget,
        /// Delete proven losers and completed upload intents.
        #[arg(long)]
        apply: bool,
    },
}

#[derive(clap::Args)]
struct Serve {
    /// Serve this database at /databases/NAME/. Repeat for each configured database.
    #[arg(long = "database", value_name = "NAME")]
    databases: Vec<DatabaseName>,
    #[arg(long, default_value = "127.0.0.1:8080")]
    listen: SocketAddr,
    #[command(flatten)]
    storage: Storage,
    /// This node's directly reachable HTTP(S) base URL, including its mount path.
    #[arg(long)]
    node_url: Option<reqwest::Url>,
    /// Follow this fixed writer. Omit on the writer itself.
    #[arg(long, value_name = "URL", requires = "node_url")]
    writer_url: Option<reqwest::Url>,
    /// Run the shared-bucket election deployment.
    #[cfg(feature = "elections")]
    #[arg(long, conflicts_with_all = ["writer_url", "voters"])]
    bucket_election: bool,
    /// Prefer this member's advertised URL in elections. Repeat in priority order on every node.
    #[cfg(feature = "elections")]
    #[arg(
        long = "preferred-leader",
        value_name = "URL",
        requires = "node_url",
        conflicts_with = "writer_url"
    )]
    preferred_leaders: Vec<reqwest::Url>,
    /// A data-bearing Raft voter URL. Repeat for each voter in a fixed odd group of three or more.
    #[cfg(feature = "elections")]
    #[arg(
        long = "voter",
        value_name = "URL",
        requires = "node_url",
        conflicts_with = "writer_url"
    )]
    voters: Vec<reqwest::Url>,
    /// Enroll this fresh disk at a lost voter's URL using a surviving majority.
    #[cfg(feature = "elections")]
    #[arg(long, requires = "voters", value_name = "OLD_ID")]
    replace_voter: Option<u64>,
    /// Persistent writer or replica directory (default: ./replica).
    #[arg(long)]
    cluster_local_dir: Option<PathBuf>,
}

#[derive(clap::Args)]
struct Storage {
    /// Local object directory (default: ./limebase-data).
    #[arg(long)]
    data_dir: Option<PathBuf>,
    /// Use S3-compatible storage configured with LIMEBASE_STORAGE_BUCKET.
    #[cfg(feature = "s3")]
    #[arg(long, conflicts_with = "data_dir")]
    s3: bool,
    /// Deployment storage prefix (default: storage root).
    #[arg(long, value_name = "PREFIX")]
    storage_prefix: Option<String>,
}

#[derive(clap::Args)]
struct DatabaseTarget {
    #[command(flatten)]
    storage: Storage,
    /// Select a named database. Omit for a server with no declared names.
    #[arg(long, value_name = "NAME")]
    database: Option<DatabaseName>,
}

impl DatabaseTarget {
    fn path(&self) -> Result<Path> {
        let parent = self.storage.prefix()?;
        Ok(match &self.database {
            Some(name) => name.storage_prefix(&parent),
            None => parent,
        })
    }

    fn open(&self) -> Result<Database> {
        Ok(self.storage.connect()?.open(self.path()?))
    }
}

fn env_setting(name: &str) -> Result<String> {
    env::var(name).with_context(|| format!("set {name} to a valid UTF-8 value"))
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    match cli.command {
        Some(Command::Query { sql, target, url }) => tools::query(sql, target, url).await?,
        Some(Command::Dump { file, target }) => transfer::dump(&file, target).await?,
        Some(Command::Import { file, target }) => transfer::import(&file, target).await?,
        Some(Command::Recover {
            target,
            from_replica_dir,
            cluster_local_dir,
        }) => {
            let position = limebase::cluster::Cluster::recover_from_replica(
                &target.open()?,
                target.database.as_ref(),
                &from_replica_dir,
                &cluster_local_dir,
            )
            .await?;
            println!(
                "Recovered through revision {}",
                position.map_or(0, |r| r.revision)
            );
        }
        Some(Command::Cleanup { target, apply }) => {
            let report = target.open()?.cleanup_uploads(apply).await?;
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
    fn service_config(self) -> Result<LimebaseConfig> {
        #[cfg(feature = "s3")]
        let backed_up = self.storage.s3;
        #[cfg(not(feature = "s3"))]
        let backed_up = false;
        ensure!(
            self.cluster_local_dir.is_none() || backed_up || self.node_url.is_some(),
            "use --data-dir to select the persistent disk for a standalone server; --cluster-local-dir requires --s3 or --node-url"
        );
        #[cfg(feature = "elections")]
        let elect = self.bucket_election;
        #[cfg(not(feature = "elections"))]
        let elect = false;
        ensure!(
            !elect || backed_up || self.node_url.is_some(),
            "bucket elections require --s3 or --node-url"
        );
        let connection = self.storage.connect()?;
        let prefix = self.storage.prefix()?;
        let token = env_setting("LIMEBASE_AUTH_TOKEN")?;
        let mut config = LimebaseConfig::new(connection.open(prefix), token)
            .with_database_names(self.databases)?;
        let directory = self.cluster_local_dir.unwrap_or_else(|| "replica".into());
        let mut peer = if let Some(url) = self.node_url {
            let secret = env::var("LIMEBASE_REPLICATION_TOKEN")
                .context("set LIMEBASE_REPLICATION_TOKEN for cluster traffic")?;
            Some(if elect {
                ClusterConfig::bucket_election(url, directory, secret)
            } else {
                ClusterConfig::new(url, directory, secret)
            })
        } else if backed_up {
            Some(if elect {
                ClusterConfig::single_node_bucket_election(directory)?
            } else {
                ClusterConfig::single_node(directory)?
            })
        } else {
            None
        };
        if let Some(peer) = &mut peer {
            peer.transport = Some(cli_peer_transport()?);
            peer.writer_url = self.writer_url;
            #[cfg(feature = "elections")]
            {
                ensure!(
                    self.preferred_leaders.is_empty()
                        || self.bucket_election
                        || !self.voters.is_empty(),
                    "preferred leaders require elections"
                );
                peer.preferred_leaders = self.preferred_leaders;
                peer.voters = self.voters;
                peer.replace_voter = self.replace_voter;
            }
        } else {
            config.checkpoint_index = Some("limebase-checkpoint-index".into());
        }
        config.cluster = peer;
        Ok(config)
    }
}

async fn serve(args: Serve) -> Result<()> {
    let listener = tokio::net::TcpListener::bind(args.listen).await?;
    let mount = args
        .node_url
        .as_ref()
        .map(|url| url.path().trim_end_matches('/').to_owned())
        .unwrap_or_default();
    let service = Limebase::open(args.service_config()?).await?;
    let routes = if mount.is_empty() {
        service.router()
    } else {
        Router::new()
            .without_v07_checks()
            .nest(&mount, service.router())
    };
    #[cfg(feature = "bench-s3-trace")]
    let routes = routes.layer(axum::middleware::from_fn(query_trace::scope));
    eprintln!("Serving limebase on http://{}", listener.local_addr()?);
    let stop = shutdown::signal()?;
    tokio::select! {
        result = axum::serve(listener, routes).into_future() => result?,
        result = async {
            stop.await?;
            service.shutdown().await
        } => result?,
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
            rustls::crypto::ring::default_provider().into(),
        )
        .with_safe_default_protocol_versions()?
        .with_platform_verifier()?
        .with_no_client_auth();
        #[cfg(feature = "s3")] // object_store enables reqwest HTTP/2
        tls.alpn_protocols.push(b"h2".to_vec());
        tls.alpn_protocols.push(b"http/1.1".to_vec());
        return PeerTransport::from_builder(|| {
            reqwest::Client::builder().use_preconfigured_tls(tls.clone())
        });
    }
    PeerTransport::from_builder(reqwest::Client::builder)
}

impl Storage {
    fn prefix(&self) -> Result<Path> {
        Ok(Path::parse(
            self.storage_prefix.as_deref().unwrap_or_default(),
        )?)
    }

    fn connect(&self) -> Result<Connection> {
        let secret = env_setting("LIMEBASE_ENCRYPTION_KEY")?;
        let mut key = [0; 32];
        ensure!(
            BASE64_STANDARD.decode_slice(secret, &mut key) == Ok(key.len()),
            "LIMEBASE_ENCRYPTION_KEY must encode 32 bytes in standard padded Base64"
        );
        #[cfg(feature = "s3")]
        if self.s3 {
            return Ok(Connection {
                backend: bucket::from_env()?,
                key,
            });
        }
        let directory = self
            .data_dir
            .as_deref()
            .unwrap_or(std::path::Path::new("limebase-data"));
        let backend = Backend::Local(Arc::new(limebase::open_local_store(directory)?));
        Ok(Connection { backend, key })
    }
}

enum Backend {
    Local(Arc<LocalFileSystem>),
    #[cfg(feature = "s3")]
    Bucket {
        store: Arc<object_store::aws::AmazonS3>,
        address: [String; 4],
    },
}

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

    fn multipart(&self) -> Option<&dyn object_store::multipart::MultipartStore> {
        match &self.backend {
            Backend::Local(_) => None,
            #[cfg(feature = "s3")]
            Backend::Bucket { store, .. } => Some(store.as_ref()),
        }
    }
}
