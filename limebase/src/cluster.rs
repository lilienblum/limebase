//! Shared database names, authentication, and local storage checks.
#[cfg(feature = "http")]
use crate::{Database, Receipt};
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
mod databases;
mod reader;
#[cfg(feature = "ha")]
pub(crate) use databases::check_storage_paths;
pub use databases::{DatabaseName, s3_archive_prefix};
#[cfg(feature = "http")]
pub(crate) use databases::{Primitive, REPLICA_SUFFIX};
pub(crate) use reader::NativeRead;

/// The requested revision and the confirmed backup covering it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackupResult {
    pub target_revision: u64,
    pub archived_revision: u64,
}

pub fn validate_token(token: &str) -> Result<()> {
    ensure!(
        !token.is_empty() && token.bytes().all(|byte| byte.is_ascii_graphic()),
        "expected a nonempty token without whitespace"
    );
    Ok(())
}

#[cfg(feature = "http")]
impl Database {
    /// Import a snapshot into a standalone mount. A failed first import
    /// leaves no empty database at the destination.
    pub async fn import_standalone(
        source: &std::path::Path,
        directory: &std::path::Path,
        key: [u8; 32],
        source_key: Option<[u8; 32]>,
    ) -> Result<Receipt> {
        Database::check_standalone_node_directory(directory)?;
        crate::open_local_store(directory)?;
        let lock = std::fs::File::options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(directory.join(".import-lock"))?;
        lock.try_lock()?;
        Database::check_standalone_node_directory(directory)?;
        let data = directory.join("data");
        if data.try_exists()? {
            let db = Database::open(data, key).await?;
            return Ok(db.import(source, source_key).await?);
        }
        // Do not leave a new, empty database behind after a failed import.
        let staged = tempfile::tempdir_in(directory)?;
        let db = Database::open(staged.path(), key).await?;
        let receipt = db.import(source, source_key).await?;
        drop(db);
        crate::native_archive::install_staged(staged, &data)?;
        Ok(receipt)
    }
}
