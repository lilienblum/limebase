//! Bind a resumable SQLite file operation to the CLI's configured storage.
use crate::{Backend, Connection, DatabaseTarget};
use anyhow::{Context, Result};
use hmac::{Hmac, KeyInit, Mac};
use sha2::Sha256;
use std::path::{Path, PathBuf};

// Canonicalize the parent only. A resume must work before the output appears
// and after a snapshotted input has been moved away.
fn transfer_path(path: &Path) -> Result<PathBuf> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    Ok(parent
        .canonicalize()?
        .join(path.file_name().context("expected a SQLite file path")?))
}

impl Connection {
    fn transfer_target(&self, target: &DatabaseTarget) -> Result<object_store::path::Path> {
        match &self.backend {
            Backend::Local(_) => Ok(target.local_path()),
            #[cfg(feature = "s3")]
            Backend::Bucket { .. } => target.archive_path(),
        }
    }

    // Bind local state to the actual target without persisting credentials.
    fn transfer_id(
        &self,
        operation: &str,
        file: &Path,
        prefix: &object_store::path::Path,
    ) -> Result<[u8; 32]> {
        let mut mac = Hmac::<Sha256>::new_from_slice(&self.key).expect("32-byte key");
        let mut field = |value: &[u8]| {
            mac.update(&(value.len() as u64).to_be_bytes());
            mac.update(value);
        };
        field(b"limebase/cli-transfer/v1");
        field(operation.as_bytes());
        field(file.as_os_str().as_encoded_bytes());
        field(prefix.as_ref().as_bytes());
        match &self.backend {
            Backend::Local(store) => {
                field(b"local");
                field(
                    store
                        .path_to_filesystem(&prefix.clone().join("data"))?
                        .as_os_str()
                        .as_encoded_bytes(),
                );
            }
            #[cfg(feature = "s3")]
            Backend::Bucket { address, .. } => {
                field(b"s3");
                for part in address {
                    field(part.as_bytes());
                }
            }
        }
        Ok(mac.finalize().into_bytes().into())
    }
}

pub(super) async fn dump(path: &Path, target: DatabaseTarget) -> Result<()> {
    let path = transfer_path(path)?;
    let connection = target.connect()?;
    let prefix = connection.transfer_target(&target)?;
    let id = connection.transfer_id("dump", &path, &prefix)?;
    #[cfg(feature = "s3")]
    let staging;
    let db = match &connection.backend {
        Backend::Local(_) => connection.database(prefix, Some(&target.name())).await?,
        #[cfg(feature = "s3")]
        Backend::Bucket { .. } => {
            staging = tempfile::tempdir()?;
            connection
                .open(prefix)
                .restore_native_local(&staging.path().join("snapshot"))
                .await?
        }
    };
    match db.dump_sqlite_file(&path, &id).await? {
        Some(receipt) => eprintln!("Dumped revision {} to {}", receipt.revision, path.display()),
        None => eprintln!("Dump already completed at {}", path.display()),
    }
    Ok(())
}

pub(super) async fn import(path: &Path, target: DatabaseTarget) -> Result<()> {
    let path = transfer_path(path)?;
    let connection = target.connect()?;
    let prefix = connection.transfer_target(&target)?;
    let id = connection.transfer_id("import", &path, &prefix)?;
    let receipt = match &connection.backend {
        Backend::Local(_) => {
            let db = connection.database(prefix, Some(&target.name())).await?;
            db.import_sqlite_file(&path, &id, None).await?
        }
        #[cfg(feature = "s3")]
        Backend::Bucket { .. } => {
            use limebase::cluster::Cluster;
            let root = target.dir.as_deref().unwrap_or(Path::new("replica"));
            let name = Some(&target.name());
            Cluster::import_sqlite_archive(&connection.open(prefix), name, root, &path, &id).await?
        }
    };
    eprintln!(
        "Imported {} at revision {}",
        path.display(),
        receipt.revision
    );
    Ok(())
}
