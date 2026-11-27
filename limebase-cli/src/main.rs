mod ownership;
mod replication;

use anyhow::{Context, Result, ensure};
use base64::prelude::{BASE64_STANDARD, Engine as _};
use clap::{Parser, Subcommand};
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
    /// Serve one database over the Hrana JSON HTTP protocol.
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
    /// Existing or new database prefix inside the object store.
    #[arg(long, default_value = "databases/main")]
    prefix: String,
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

async fn serve(args: Serve) -> Result<()> {
    let Serve {
        ownership,
        listen,
        storage,
        node_url,
        peer,
        cluster_local_dir,
        replica_of,
        incremental,
        track_uploads,
        paged_checkpoints,
        read_cache_bytes,
        checkpoint_index,
    } = args;
    let token = env_setting("LIMEBASE_AUTH_TOKEN", "CLIONEDB_AUTH_TOKEN")?;
    ensure!(
        !token.is_empty() && token.bytes().all(|b| b.is_ascii_graphic()),
        "LIMEBASE_AUTH_TOKEN must be a nonempty token without whitespace"
    );
    if let (Some(local), Some(shared)) = (&cluster_local_dir, storage.local_directory()?) {
        std::fs::create_dir_all(local)?;
        std::fs::create_dir_all(&shared)?;
        ensure!(
            local.canonicalize()? != shared.canonicalize()?,
            "use separate directories for shared storage and the local replica"
        );
    }
    let mut db = storage.open()?;
    if track_uploads {
        db = db.with_cleanup_tracking();
    }
    if paged_checkpoints {
        db = db.with_paged_checkpoints();
    }
    if incremental {
        db = db.with_incremental_writes();
    }
    if let Some(bytes) = read_cache_bytes {
        db = db.with_read_cache_bytes(bytes);
    }
    if let Some(directory) = checkpoint_index {
        db = db.with_checkpoint_index(directory);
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
    if let Some(node_url) = node_url {
        let listener = tokio::net::TcpListener::bind(listen).await?;
        let cluster = limebase_server::cluster::Cluster::open(
            db,
            cluster_local_dir.context("set --cluster-local-dir")?,
            node_url,
            peer,
            replication_token.context("set LIMEBASE_REPLICATION_TOKEN for cluster traffic")?,
        )
        .await?;
        let router = cluster.router(token)?;
        let mount = cluster.node_url().path();
        let router = if mount == "/" {
            router
        } else {
            axum::Router::new().without_v07_checks().nest(mount, router)
        };
        eprintln!("Serving limebase on http://{}", listener.local_addr()?);
        axum::serve(listener, router).await?;
        return Ok(());
    }
    let follower = if let Some(primary) = replica_of {
        let secret = replication_token
            .clone()
            .context("set LIMEBASE_REPLICATION_TOKEN for the replica")?;
        let replica = limebase::ReadReplica::open(db).await?;
        db = replica.database().clone();
        Some(replication::Follower::new(primary, secret, replica)?)
    } else {
        None
    };
    let listener = tokio::net::TcpListener::bind(listen).await?;
    let shutdown = ownership
        .handoff_on_shutdown
        .then(ownership::shutdown_signal)
        .transpose()?;
    let db = ownership.attach(db).await?;
    eprintln!("Serving limebase on http://{}", listener.local_addr()?);
    if let Some(follower) = follower {
        tokio::spawn(follower.run());
    }
    let server = axum::serve(
        listener,
        limebase_server::router(db.clone(), token, replication_token),
    );
    if let Some(shutdown) = shutdown {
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

    fn open(self) -> Result<limebase::Database> {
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
        let prefix = Path::parse(self.prefix)?;
        Ok(limebase::Database::new(store, prefix, key))
    }
}
