//! Offline database exchange for the CLI.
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
        Backend::Local(_) => connection.database(prefix).await?,
        #[cfg(feature = "s3")]
        Backend::Bucket { .. } => {
            staging = tempfile::tempdir()?;
            connection
                .open(prefix)
                .restore_voter_backup(&staging.path().join("snapshot"))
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

pub(super) async fn import(path: &Path, target: crate::LocalTarget) -> Result<()> {
    let path = transfer_path(path)?;
    let key = crate::encryption_key()?;
    let root = target.root();
    Database::check_standalone_root(root)?;
    let directory = target
        .database
        .clone()
        .unwrap_or_default()
        .replica_directory(root);
    const SOURCE_KEY: &str = "LIMEBASE_SOURCE_KEY";
    let source_key = match std::env::var(SOURCE_KEY) {
        Ok(value) => Some(crate::decode_secret(SOURCE_KEY, &value)?),
        Err(std::env::VarError::NotPresent) => None,
        Err(std::env::VarError::NotUnicode(_)) => bail!("invalid LIMEBASE_SOURCE_KEY"),
    };
    let source_key = source_key.or(path.metadata()?.is_dir().then_some(key));
    let receipt = Database::import_standalone(&path, &directory, key, source_key).await?;
    eprintln!(
        "Imported {} at revision {}",
        path.display(),
        receipt.revision
    );
    Ok(())
}
