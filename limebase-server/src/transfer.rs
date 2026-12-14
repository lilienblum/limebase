//! Offline database exchange for the CLI.
use crate::{Backend, Connection, DatabaseTarget};
use anyhow::{Context, Result, bail};
use limebase::cluster::Cluster;
use std::fs;
use std::path::{Path, PathBuf};

// Canonicalize the parent only. A snapshot must work before the output appears.
fn transfer_path(path: &Path) -> Result<PathBuf> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    Ok(parent.canonicalize()?.join(
        path.file_name()
            .context("expected an import or dump path")?,
    ))
}

impl Connection {
    fn transfer_target(&self, target: &DatabaseTarget) -> Result<object_store::path::Path> {
        match &self.backend {
            Backend::Local(_) => Ok(target.local_path()),
            #[cfg(feature = "s3")]
            Backend::Bucket { .. } => target.archive_path(),
        }
    }
}

pub(super) async fn dump(path: &Path, target: DatabaseTarget) -> Result<()> {
    let path = transfer_path(path)?;
    match fs::symlink_metadata(&path) {
        Ok(_) => bail!("destination already exists: {}", path.display()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    let connection = target.connect()?;
    let prefix = connection.transfer_target(&target)?;
    #[cfg(feature = "s3")]
    let staging;
    let db = match &connection.backend {
        Backend::Local(_) => connection.database(prefix, Some(&target.name())).await?,
        #[cfg(feature = "s3")]
        Backend::Bucket { .. } => {
            staging = tempfile::tempdir()?;
            connection
                .open(prefix)
                .restore_local(&staging.path().join("snapshot"))
                .await?
        }
    };
    match db.dump(&path).await? {
        Some(receipt) => eprintln!(
            "Dumped revision {} to {} (unencrypted)",
            receipt.revision,
            path.display()
        ),
        None => eprintln!("Dumped empty database to {} (unencrypted)", path.display()),
    }
    Ok(())
}

pub(super) async fn import(path: &Path, target: DatabaseTarget) -> Result<()> {
    let path = transfer_path(path)?;
    let connection = target.connect()?;
    let prefix = connection.transfer_target(&target)?;
    const SOURCE_KEY: &str = "LIMEBASE_SOURCE_KEY";
    let source_key = match std::env::var(SOURCE_KEY) {
        Ok(value) => Some(crate::decode_secret(SOURCE_KEY, &value)?),
        Err(std::env::VarError::NotPresent) => None,
        Err(std::env::VarError::NotUnicode(_)) => bail!("invalid LIMEBASE_SOURCE_KEY"),
    };
    let receipt = match &connection.backend {
        Backend::Local(store) => {
            let source_key = source_key.or(path.metadata()?.is_dir().then_some(connection.key));
            // Only standalone nodes allow local replacement. Configured disks
            // must retain their archive binding and follow the recovery path.
            let directory = store.path_to_filesystem(&prefix)?;
            Cluster::import_standalone(&path, &directory, connection.key, source_key).await?
        }
        #[cfg(feature = "s3")]
        Backend::Bucket { .. } => {
            if source_key.is_some() {
                bail!("LIMEBASE_SOURCE_KEY is only supported for local imports");
            }
            let root = target.dir.as_deref().unwrap_or(Path::new("replica"));
            Cluster::import(&connection.open(prefix), Some(&target.name()), root, &path).await?
        }
    };
    eprintln!(
        "Imported {} at revision {}",
        path.display(),
        receipt.revision
    );
    Ok(())
}
