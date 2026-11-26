mod http;
mod sql;

use anyhow::{Context, Result, ensure};
use base64::prelude::{BASE64_STANDARD, Engine as _};
use clap::{Parser, Subcommand};
use object_store::{ObjectStore, aws::AmazonS3Builder, local::LocalFileSystem, path::Path};
use std::{env, net::SocketAddr, path::PathBuf, sync::Arc};

#[derive(Parser)]
#[command(
    version,
    about = "Try clionedb over HTTP with a Turso or libSQL client"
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
        /// Local object directory (default: ./clionedb-data).
        #[arg(long, conflicts_with = "s3")]
        data_dir: Option<PathBuf>,
        /// Use the S3-compatible bucket configured through AWS environment variables.
        #[arg(long)]
        s3: bool,
        /// Enable incremental WAL publication on the next commit (requires format-2 readers).
        #[arg(long)]
        incremental: bool,
        /// Maximum encrypted payload bytes retained between transactions (default: 16 MiB).
        #[arg(long)]
        read_cache_bytes: Option<usize>,
        /// Existing or new database prefix inside the object store.
        #[arg(long, default_value = "databases/main")]
        prefix: String,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    let Command::Serve {
        listen,
        data_dir,
        s3,
        incremental,
        read_cache_bytes,
        prefix,
    } = Cli::parse().command;
    let token = env::var("CLIONEDB_AUTH_TOKEN").context("set CLIONEDB_AUTH_TOKEN")?;
    ensure!(
        !token.is_empty() && token.bytes().all(|b| b.is_ascii_graphic()),
        "CLIONEDB_AUTH_TOKEN must be a nonempty token without whitespace"
    );
    let secret = env::var("CLIONEDB_ENCRYPTION_KEY")
        .context("set CLIONEDB_ENCRYPTION_KEY to the database's Base64-encoded 32-byte key")?;
    let mut key = [0; 32];
    let valid_key = if secret.len() == 64 {
        hex::decode_to_slice(secret, &mut key).is_ok()
    } else {
        BASE64_STANDARD.decode_slice(secret, &mut key) == Ok(32)
    };
    ensure!(
        valid_key,
        "CLIONEDB_ENCRYPTION_KEY must encode 32 bytes in standard padded Base64 or 64-digit hex"
    );
    let prefix = Path::parse(prefix)?;
    let store: Arc<dyn ObjectStore> = if s3 {
        Arc::new(AmazonS3Builder::from_env().build()?)
    } else {
        let dir = data_dir.unwrap_or_else(|| PathBuf::from("clionedb-data"));
        std::fs::create_dir_all(&dir)?;
        Arc::new(LocalFileSystem::new_with_prefix(dir)?)
    };
    let mut db = clionedb::Database::new(store, prefix, key);
    if incremental {
        db = db.with_incremental_writes();
    }
    if let Some(bytes) = read_cache_bytes {
        db = db.with_read_cache_bytes(bytes);
    }
    let listener = tokio::net::TcpListener::bind(listen).await?;
    eprintln!("Serving clionedb on http://{}", listener.local_addr()?);
    axum::serve(listener, http::router(db, token)).await?;
    Ok(())
}
