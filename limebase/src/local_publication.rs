//! The local authority must persist both inode contents and directory entries.

use std::{
    fs::{self, File},
    io::{self, Write},
    path::{Path, PathBuf},
};

use bytes::Bytes;
use object_store::{local::LocalFileSystem, path::Path as ObjectPath};
use tempfile::NamedTempFile;

use crate::Database;
#[cfg(feature = "cluster")]
mod archive_image;
#[cfg(feature = "cluster")]
mod checkpoint;
#[cfg(feature = "cluster")]
mod checkpoint_cleanup;
#[cfg(feature = "cluster")]
mod checkpoint_image;
mod journal;
mod journal_store;
#[cfg(feature = "cluster")]
pub(crate) use checkpoint::{RETENTION_CHECKPOINT_INTERVAL, RetentionCheckpoint};
pub(crate) use journal::JournalIndex;
#[cfg(feature = "cluster")]
pub(crate) use journal::JournalPin;
#[cfg(feature = "cluster")]
pub(crate) use journal::REVISIONS as JOURNAL_SEGMENT_REVISIONS;
pub(crate) use journal_store::JournalStore;

/// Create or open a durable store root for [`Database::new_local`].
/// Keep the store path, its ancestors, and Limebase-managed directories in place
/// while the store is open. Close all handles before moving or restoring it.
pub fn open_local_store(directory: impl AsRef<Path>) -> crate::Result<LocalFileSystem> {
    let absolute = std::path::absolute(directory)?;
    let mut missing = Vec::new();
    let mut existing = absolute.as_path();
    while !existing.try_exists()? {
        missing.push(existing);
        existing = existing
            .parent()
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "missing filesystem root"))?;
    }
    if !fs::metadata(existing)?.is_dir() {
        return Err(
            io::Error::new(io::ErrorKind::NotADirectory, existing.display().to_string()).into(),
        );
    }
    // Another opener may have just created this entry. Make it durable
    // before creating children, then apply the same rule at each new level.
    if let Some(parent) = existing.parent() {
        open_directory(parent)?.sync_all()?;
    }
    for path in missing.into_iter().rev() {
        match fs::create_dir(path) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists && path.is_dir() => {}
            Err(e) => return Err(e.into()),
        }
        open_directory(path.parent().expect("new directory has a parent"))?.sync_all()?;
    }
    Ok(LocalFileSystem::new_with_prefix(absolute)?)
}

#[cfg(test)]
pub(crate) type SyncProbe = std::sync::Arc<dyn Fn(&Path, &File) -> io::Result<()> + Send + Sync>;

#[derive(Clone)]
pub(crate) struct LocalObject {
    pub(crate) path: PathBuf,
    depth: usize,
    revision: Option<u64>,
    publications: std::sync::Arc<crate::PublicationProgress>,
    #[cfg(test)]
    probe: Option<SyncProbe>,
}

impl Database {
    pub(crate) fn local_object(
        &self,
        key: &ObjectPath,
    ) -> object_store::Result<Option<LocalObject>> {
        self.local_store
            .as_ref()
            .map(|store| LocalObject::new(store, &self.prefix, key, self.publications.clone()))
            .transpose()
    }
}

impl LocalObject {
    fn new(
        store: &LocalFileSystem,
        prefix: &ObjectPath,
        key: &ObjectPath,
        publications: std::sync::Arc<crate::PublicationProgress>,
    ) -> object_store::Result<Self> {
        let revision = journal::slot_revision(prefix, key);
        let mut path = store.path_to_filesystem(key)?;
        if let Some(revision) = revision {
            path.set_file_name(journal::segment_name(revision));
        }
        #[cfg(test)]
        let probe = publications.local_sync_probe.lock().unwrap().clone();
        Ok(Self {
            path,
            depth: key.parts().count(),
            revision,
            #[cfg(test)]
            probe,
            publications,
        })
    }
    pub(crate) fn stage(&self) -> io::Result<NamedTempFile> {
        let directory = self.path.parent().expect("local object has a directory");
        fs::create_dir_all(directory)?;
        let mut builder = tempfile::Builder::new();
        // LocalFileSystem hides staging names ending in '#' and decimal digits.
        builder.suffix("#0");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            builder.permissions(fs::Permissions::from_mode(0o666));
        }
        builder.tempfile_in(directory)
    }

    pub(crate) fn install(&self, staging: NamedTempFile) -> io::Result<()> {
        // Flush before the create-only installation. A successor can see the
        // slot immediately and make its directory entry durable before we do.
        self.sync(&self.path, staging.as_file())?;
        staging.persist_noclobber(&self.path).map_err(|e| e.error)?;
        self.sync_directories()
    }

    #[cfg(feature = "cluster")]
    fn install_matching(&self, temp: NamedTempFile, expected: [u8; 32]) -> io::Result<()> {
        use sha2::{Digest, Sha256};
        match self.install(temp) {
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                let mut file = File::options()
                    .read(true)
                    .write(cfg!(windows))
                    .open(&self.path)?;
                let mut digest = Sha256::new();
                io::copy(&mut file, &mut digest)?;
                if digest.finalize()[..] != expected {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "existing local checkpoint differs",
                    ));
                }
                self.sync_installed(&file)
            }
            result => result,
        }
    }

    pub(super) async fn create_holding(
        self,
        bytes: Bytes,
        permit: impl Send + 'static,
    ) -> object_store::Result<()> {
        self.blocking(move |object| {
            let _permit = permit;
            if let Some(revision) = object.revision {
                return object.append(revision, &bytes);
            }
            let mut staging = object.stage()?;
            staging.write_all(&bytes)?;
            object.install(staging)
        })
        .await
    }

    pub(crate) async fn confirm(self) -> object_store::Result<()> {
        self.blocking(|object| {
            if let Some(revision) = object.revision {
                return object.with_segment(false, |index, file| {
                    index.frame(revision)?;
                    index.confirm(object, &file)
                });
            }
            let file = File::options()
                .read(true)
                .write(cfg!(windows))
                .open(&object.path)?;
            object.sync_installed(&file)
        })
        .await
    }

    pub(crate) fn sync_installed(&self, file: &File) -> io::Result<()> {
        self.sync(&self.path, file)?;
        self.sync_directories()
    }

    async fn blocking<T: Send + 'static>(
        self,
        action: impl FnOnce(&Self) -> io::Result<T> + Send + 'static,
    ) -> object_store::Result<T> {
        tokio::task::spawn_blocking(move || action(&self).map_err(|err| self.error(err))).await?
    }

    pub(crate) fn sync_directories(&self) -> io::Result<()> {
        #[cfg(unix)]
        if self.depth <= directory_cache::MAX_DEPTH {
            return self.sync_cached_directories();
        }
        // A concurrent process may have created any of these directories.
        // Include the store root so its first component is durable too.
        for dir in self.path.ancestors().skip(1).take(self.depth) {
            self.sync(dir, &open_directory(dir)?)?;
        }
        Ok(())
    }

    fn sync(&self, path: &Path, file: &File) -> io::Result<()> {
        self.sync_with(path, file, File::sync_all)
    }

    fn sync_with(
        &self,
        _path: &Path,
        file: &File,
        sync: fn(&File) -> io::Result<()>,
    ) -> io::Result<()> {
        sync(file)?;
        #[cfg(test)]
        if let Some(probe) = &self.probe {
            probe(_path, file)?;
        }
        Ok(())
    }

    fn error(&self, err: io::Error) -> object_store::Error {
        if err.kind() == io::ErrorKind::AlreadyExists {
            object_store::Error::AlreadyExists {
                path: self.path.display().to_string(),
                source: Box::new(err),
            }
        } else if err.kind() == io::ErrorKind::NotFound {
            object_store::Error::NotFound {
                path: self.path.display().to_string(),
                source: Box::new(err),
            }
        } else {
            object_store::Error::Generic {
                store: "local publication",
                source: format!("{}: {err}", self.path.display()).into(),
            }
        }
    }
}

#[cfg(unix)]
mod directory_cache;
#[cfg(unix)]
pub(crate) use directory_cache::SyncedDirectories;

pub(crate) fn open_directory(path: &Path) -> io::Result<File> {
    let mut options = File::options();
    options.read(true);
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        // FILE_FLAG_BACKUP_SEMANTICS opens a directory handle. FlushFileBuffers
        // requires write access and errors propagate on unsupported filesystems.
        options.write(true).custom_flags(0x0200_0000);
    }
    options.open(path)
}

#[cfg(test)]
mod tests;
