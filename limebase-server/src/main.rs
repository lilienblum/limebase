mod ownership;
mod replication;

use anyhow::{Context, Result, ensure};
use axum::Router;
use base64::prelude::{BASE64_STANDARD, Engine as _};
use clap::{Parser, Subcommand};
use limebase::Database;
use limebase_server::{
    cluster::{Cluster, PeerTransport},
    databases::{self, DatabaseName},
};
use object_store::{ObjectStore, local::LocalFileSystem, path::Path};
use std::{env, net::SocketAddr, path::PathBuf, sync::Arc};

#[derive(Parser)]
#[command(
    name = "limebase",
    version,
    about = "Try limebase over HTTP with a Turso or libSQL client"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Serve databases over the Hrana JSON HTTP protocol.
    Serve(Box<Serve>),
    /// Print the current writer epoch (REVISION:UUID or unowned).
    Epoch(Storage),
    /// Inspect tracked uploads and optionally remove unreachable payloads.
    Cleanup {
        #[command(flatten)]
        storage: Storage,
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
    #[command(flatten)]
    ownership: ownership::Ownership,
    #[arg(long, default_value = "127.0.0.1:8080")]
    listen: SocketAddr,
    #[command(flatten)]
    storage: Storage,
    /// This node's directly reachable HTTP(S) base URL, including its mount path.
    #[arg(long, requires = "cluster_local_dir", conflicts_with_all = ["replica_of", "promote_from", "primary_epoch", "handoff_on_shutdown"])]
    node_url: Option<reqwest::Url>,
    /// Base URL of another cluster member. Repeat once per other member.
    #[arg(long, requires = "node_url")]
    peer: Vec<reqwest::Url>,
    /// Directory reserved for this node's local read replica.
    #[arg(long, requires = "node_url")]
    cluster_local_dir: Option<PathBuf>,
    /// Track uploaded payloads so cleanup can reclaim lost commit attempts.
    #[arg(long, conflicts_with = "replica_of")]
    track_uploads: bool,
    /// Serve a read-only local replica, following this primary with LIMEBASE_REPLICATION_TOKEN.
    #[arg(
        long,
        value_name = "PRIMARY_URL",
        requires = "data_dir",
        conflicts_with = "incremental"
    )]
    replica_of: Option<reqwest::Url>,
    /// Enable incremental WAL publication on the next commit (requires format-2 readers).
    #[arg(long)]
    incremental: bool,
    /// Fetch verified checkpoint ranges on demand.
    #[arg(long)]
    paged_checkpoints: bool,
    /// Maximum encrypted payload bytes retained between transactions (default: 16 MiB).
    #[arg(long)]
    read_cache_bytes: Option<usize>,
    /// Save a verified checkpoint receipt here to speed up restarts.
    #[arg(long, value_name = "DIRECTORY")]
    checkpoint_index: Option<PathBuf>,
}

#[derive(clap::Args)]
struct Storage {
    /// Local object directory (default: ./limebase-data).
    #[arg(long)]
    data_dir: Option<PathBuf>,
    /// Use the S3-compatible bucket configured through AWS environment variables.
    #[cfg(feature = "s3")]
    #[arg(long, conflicts_with = "data_dir")]
    s3: bool,
    /// Database prefix (default: databases/main), or parent prefix with --database (default: databases).
    #[arg(long)]
    prefix: Option<String>,
}

fn env_setting(primary: &str, previous: &str) -> Result<String> {
    env::var_os(primary)
        .or_else(|| env::var_os(previous))
        .with_context(|| format!("set {primary}"))?
        .into_string()
        .map_err(|_| anyhow::anyhow!("{primary} must be valid UTF-8"))
}

#[tokio::main]
async fn main() -> Result<()> {
    match Cli::parse().command {
        Command::Epoch(storage) => ownership::show_epoch(&storage.open()?).await?,
        Command::Cleanup { storage, apply } => {
            let report = storage.open()?.cleanup_uploads(apply).await?;
            println!(
                "published={} unreachable={} unresolved={} applied={apply}",
                report.published, report.unreachable, report.unresolved
            );
        }
        Command::Serve(args) => serve(*args).await?,
    }
    Ok(())
}

async fn serve(mut args: Serve) -> Result<()> {
    args.databases.sort();
    let names = &args.databases;
    ensure!(
        names.windows(2).all(|pair| pair[0] != pair[1]),
        "each --database name must be unique"
    );
    ensure!(
        names.len() <= 1 || !args.ownership.manually_managed(),
        "manual epoch and handoff flags identify one database; use --node-url for automatic ownership of multiple databases"
    );
    let token = env_setting("LIMEBASE_AUTH_TOKEN", "CLIONEDB_AUTH_TOKEN")?;
    ensure!(
        !token.is_empty() && token.bytes().all(|b| b.is_ascii_graphic()),
        "LIMEBASE_AUTH_TOKEN must be a nonempty token without whitespace"
    );
    if let (Some(local), Some(shared)) = (&args.cluster_local_dir, args.storage.local_directory()?)
    {
        std::fs::create_dir_all(local)?;
        std::fs::create_dir_all(&shared)?;
        let shared = shared.canonicalize()?;
        ensure!(
            local.canonicalize()? != shared,
            "use separate directories for shared storage and the local replica"
        );
        for name in names {
            let replica = name.replica_directory(local);
            ensure!(
                !replica.try_exists()? || replica.canonicalize()? != shared,
                "a named replica directory overlaps shared storage"
            );
        }
    }
    let replication_token = match env::var("LIMEBASE_REPLICATION_TOKEN") {
        Ok(token) => Some(token),
        Err(env::VarError::NotPresent) => None,
        Err(env::VarError::NotUnicode(_)) => anyhow::bail!("invalid LIMEBASE_REPLICATION_TOKEN"),
    };
    if let Some(secret) = &replication_token {
        ensure!(
            !secret.is_empty() && secret.bytes().all(|b| b.is_ascii_graphic()),
            "invalid LIMEBASE_REPLICATION_TOKEN"
        );
    }
    let (store, key) = args.storage.connect()?;
    let default_prefix = if names.is_empty() {
        "databases/main"
    } else {
        "databases"
    };
    let parent = Path::parse(args.storage.prefix.as_deref().unwrap_or(default_prefix))?;
    let open = |prefix: Path| args.configure_database(Database::new(store.clone(), prefix, key));
    let listener = tokio::net::TcpListener::bind(args.listen).await?;
    let shutdown = args
        .ownership
        .handoff_on_shutdown
        .then(ownership::shutdown_signal)
        .transpose()?;
    let mut handoff_db = None;
    let app = if let Some(base) = &args.node_url {
        let local = args
            .cluster_local_dir
            .as_ref()
            .context("set --cluster-local-dir")?;
        let secret =
            replication_token.context("set LIMEBASE_REPLICATION_TOKEN for cluster traffic")?;
        // The standalone server uses the deployment's proxy and native CA settings.
        let transport = PeerTransport::from_builder(reqwest::Client::builder)?;
        let routes = if names.is_empty() {
            Cluster::open_with_transport(
                open(parent),
                local,
                base.clone(),
                args.peer.clone(),
                secret,
                transport,
            )
            .await?
            .router(token)?
        } else {
            let databases = names
                .iter()
                .map(|name| (name.clone(), open(name.storage_prefix(&parent))))
                .collect();
            databases::cluster_router_with_transport(
                databases, local, base, &args.peer, &token, &secret, transport,
            )
            .await?
        };
        if base.path() == "/" {
            routes
        } else {
            Router::new().without_v07_checks().nest(base.path(), routes)
        }
    } else {
        let mut app = Router::new();
        // With no declared names, keep the original root routes and exact prefix.
        let entries = names
            .iter()
            .map(Some)
            .chain(names.is_empty().then_some(None));
        for name in entries {
            let prefix = name.map_or_else(|| parent.clone(), |n| n.storage_prefix(&parent));
            let db = open(prefix);
            let routes = if let Some(primary) = &args.replica_of {
                let secret = replication_token
                    .as_ref()
                    .context("set LIMEBASE_REPLICATION_TOKEN for the replica")?;
                match name {
                    Some(n) => replication::Follower::new(n.member_url(primary)?, secret.clone())?
                        .start_named(db, token.clone()),
                    None => {
                        let follower = replication::Follower::new(primary.clone(), secret.clone())?;
                        let replica = limebase::ReadReplica::open(db).await?;
                        let routes = limebase_server::router(
                            replica.database().clone(),
                            token.clone(),
                            None,
                        );
                        tokio::spawn(follower.run(replica, |_| {}));
                        routes
                    }
                }
            } else {
                let db = args.ownership.attach(db).await?;
                if shutdown.is_some() {
                    handoff_db = Some(db.clone());
                }
                limebase_server::router(db, token.clone(), replication_token.clone())
            };
            app = match name {
                Some(n) => app.nest(&n.mount_path(), routes),
                None => app.merge(routes),
            };
        }
        app
    };
    eprintln!("Serving limebase on http://{}", listener.local_addr()?);
    let server = axum::serve(listener, app);
    if let Some((shutdown, db)) = shutdown.zip(handoff_db) {
        let (send, received) = tokio::sync::oneshot::channel();
        server
            .with_graceful_shutdown(async move {
                // Keep taking HTTP requests while open baton transactions finish.
                let result = match shutdown.await {
                    Ok(()) => ownership::handoff(&db).await,
                    Err(err) => Err(err.into()),
                };
                let _ = send.send(result);
            })
            .await?;
        received.await??;
    } else {
        server.await?;
    }
    Ok(())
}

impl Serve {
    fn configure_database(&self, mut db: Database) -> Database {
        if self.track_uploads {
            db = db.with_cleanup_tracking();
        }
        if self.paged_checkpoints {
            db = db.with_paged_checkpoints();
        }
        if self.incremental {
            db = db.with_incremental_writes();
        }
        if let Some(bytes) = self.read_cache_bytes {
            db = db.with_read_cache_bytes(bytes);
        }
        if let Some(directory) = &self.checkpoint_index {
            db = db.with_checkpoint_index(directory);
        }
        db
    }
}

impl Storage {
    fn local_directory(&self) -> Result<Option<PathBuf>> {
        #[cfg(feature = "s3")]
        if self.s3 {
            return Ok(None);
        }
        let default = PathBuf::from("limebase-data");
        let previous = PathBuf::from("clionedb-data");
        Ok(Some(match &self.data_dir {
            Some(dir) => dir.clone(),
            None if !default.try_exists()? && previous.try_exists()? => previous,
            None => default,
        }))
    }

    fn open(&self) -> Result<Database> {
        let (store, key) = self.connect()?;
        let prefix = Path::parse(self.prefix.as_deref().unwrap_or("databases/main"))?;
        Ok(Database::new(store, prefix, key))
    }

    fn connect(&self) -> Result<(Arc<dyn ObjectStore>, [u8; 32])> {
        let secret = env_setting("LIMEBASE_ENCRYPTION_KEY", "CLIONEDB_ENCRYPTION_KEY")?;
        let mut key = [0; 32];
        let valid_key = if secret.len() == 64 {
            hex::decode_to_slice(secret, &mut key).is_ok()
        } else {
            BASE64_STANDARD.decode_slice(secret, &mut key) == Ok(32)
        };
        ensure!(
            valid_key,
            "LIMEBASE_ENCRYPTION_KEY must encode 32 bytes in standard padded Base64 or 64-digit hex"
        );
        let store: Arc<dyn ObjectStore> = match self.local_directory()? {
            #[cfg(feature = "s3")]
            None => Arc::new(object_store::aws::AmazonS3Builder::from_env().build()?),
            #[cfg(not(feature = "s3"))]
            None => unreachable!("only S3 uses a remote directory"),
            Some(dir) => {
                std::fs::create_dir_all(&dir)?;
                Arc::new(LocalFileSystem::new_with_prefix(dir)?)
            }
        };
        Ok((store, key))
    }
}
