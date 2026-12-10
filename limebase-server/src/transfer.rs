//! Native snapshot exchange for the CLI.
use crate::{Backend, Connection, DatabaseTarget};
use anyhow::{Context, Result, bail};
use limebase::Database;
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
                .restore_native_local(&staging.path().join("snapshot"))
                .await?
        }
    };
    let receipt = db.dump(&path).await?;
    eprintln!("Dumped revision {} to {}", receipt.revision, path.display());
    Ok(())
}

pub(super) async fn import(path: &Path, target: DatabaseTarget) -> Result<()> {
    let path = transfer_path(path)?;
    let connection = target.connect()?;
    let prefix = connection.transfer_target(&target)?;
    let receipt = match &connection.backend {
        Backend::Local(store) if path.is_dir() => {
            let directory = store.path_to_filesystem(&prefix)?;
            fs::create_dir_all(&directory)?;
            Database::import(&path, &directory.join("data"), connection.key).await?
        }
        Backend::Local(_) => {
            let db = connection.database(prefix, Some(&target.name())).await?;
            db.import_sqlite_file(&path).await?
        }
        #[cfg(feature = "s3")]
        Backend::Bucket { .. } => {
            use limebase::cluster::Cluster;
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
