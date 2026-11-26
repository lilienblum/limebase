mod http;
mod sql;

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
    Serve {
        #[arg(long, default_value = "127.0.0.1:8080")]
        listen: SocketAddr,
        /// Local object directory (default: ./limebase-data).
        #[arg(long)]
        data_dir: Option<PathBuf>,
        /// Use the S3-compatible bucket configured through AWS environment variables.
        #[cfg(feature = "s3")]
        #[arg(long, conflicts_with = "data_dir")]
        s3: bool,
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
        /// Existing or new database prefix inside the object store.
        #[arg(long, default_value = "databases/main")]
        prefix: String,
    },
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
    let Command::Serve {
        listen,
        data_dir,
        #[cfg(feature = "s3")]
        s3,
        incremental,
        paged_checkpoints,
        read_cache_bytes,
        checkpoint_index,
        prefix,
    } = Cli::parse().command;
    let token = env_setting("LIMEBASE_AUTH_TOKEN", "CLIONEDB_AUTH_TOKEN")?;
    ensure!(
        !token.is_empty() && token.bytes().all(|b| b.is_ascii_graphic()),
        "LIMEBASE_AUTH_TOKEN must be a nonempty token without whitespace"
    );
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
    let prefix = Path::parse(prefix)?;
    let store: Arc<dyn ObjectStore> = match data_dir {
        #[cfg(feature = "s3")]
        None if s3 => Arc::new(object_store::aws::AmazonS3Builder::from_env().build()?),
        data_dir => {
            let default = PathBuf::from("limebase-data");
            let previous = PathBuf::from("clionedb-data");
            let dir = match data_dir {
                Some(dir) => dir,
                None if !default.try_exists()? && previous.try_exists()? => previous,
                None => default,
            };
            std::fs::create_dir_all(&dir)?;
            Arc::new(LocalFileSystem::new_with_prefix(dir)?)
        }
    };
    let mut db = limebase::Database::new(store, prefix, key);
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
    let listener = tokio::net::TcpListener::bind(listen).await?;
    eprintln!("Serving limebase on http://{}", listener.local_addr()?);
    axum::serve(listener, http::router(db, token)).await?;
    Ok(())
}
