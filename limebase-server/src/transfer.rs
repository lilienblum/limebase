//! Native snapshot exchange for the CLI.
use crate::{Backend, Connection, DatabaseTarget};
use anyhow::{Context, Result, bail, ensure};
use limebase::Database;
use std::fs;
use std::path::{Path, PathBuf};

// Canonicalize the parent only. A snapshot must work before the output appears.
fn transfer_path(path: &Path) -> Result<PathBuf> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    Ok(parent
        .canonicalize()?
        .join(path.file_name().context("expected a snapshot directory")?))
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
    match fs::create_dir(&path) {
        Ok(()) => {}
        Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {
            bail!("destination already exists: {}", path.display());
        }
        Err(err) => return Err(err.into()),
    }
    let written: Result<limebase::Receipt> = async {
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
        db.dump_native_snapshot(&path)
            .await
            .map_err(anyhow::Error::from)
    }
    .await;
    match written {
        Ok(receipt) => {
            eprintln!("Dumped revision {} to {}", receipt.revision, path.display());
            Ok(())
        }
        Err(err) => {
            let _ = fs::remove_dir_all(&path);
            Err(err)
        }
    }
}

pub(super) async fn import(path: &Path, target: DatabaseTarget) -> Result<()> {
    let path = transfer_path(path)?;
    if path.is_dir() {
        return import_native(path, target).await;
    }
    import_sqlite(path, target).await
}

async fn import_native(path: PathBuf, target: DatabaseTarget) -> Result<()> {
    let connection = target.connect()?;
    let prefix = connection.transfer_target(&target)?;
    let receipt = match &connection.backend {
        Backend::Local(store) => {
            let directory = store.path_to_filesystem(&prefix)?;
            fs::create_dir_all(&directory)?;
            let data = directory.join("data");
            ensure!(
                !data.try_exists()?,
                "import requires an empty destination database"
            );
            fs::create_dir(&data)?;
            if let Err(error) = Database::copy_native_snapshot(&path, &data) {
                let _ = fs::remove_dir_all(&data);
                return Err(error.into());
            }
            let db = Database::open_native_local(&data, connection.key).await?;
            db.latest_receipt()
                .await?
                .context("native snapshot has no committed revision")?
        }
        #[cfg(feature = "s3")]
        Backend::Bucket { .. } => {
            use limebase::cluster::Cluster;
            let root = target.dir.as_deref().unwrap_or(Path::new("replica"));
            Cluster::import_native_snapshot(
                &connection.open(prefix),
                Some(&target.name()),
                root,
                &path,
            )
            .await?
        }
    };
    eprintln!(
        "Imported {} at revision {}",
        path.display(),
        receipt.revision
    );
    Ok(())
}

async fn import_sqlite(path: PathBuf, target: DatabaseTarget) -> Result<()> {
    let connection = target.connect()?;
    let prefix = connection.transfer_target(&target)?;
    let receipt = match &connection.backend {
        Backend::Local(_) => {
            let db = connection.database(prefix, Some(&target.name())).await?;
            db.import_sqlite_file(&path).await?
        }
        #[cfg(feature = "s3")]
        Backend::Bucket { .. } => {
            use limebase::cluster::Cluster;
            let root = target.dir.as_deref().unwrap_or(Path::new("replica"));
            Cluster::import_sqlite_archive(
                &connection.open(prefix),
                Some(&target.name()),
                root,
                &path,
            )
            .await?
        }
    };
    eprintln!(
        "Imported {} at revision {}",
        path.display(),
        receipt.revision
    );
    Ok(())
}
