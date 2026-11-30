//! A signed local intent authorizes deletion of exactly the auxiliary image
//! and index for one immutable patch. The journal's canonical payload is a
//! patch, and a genuine checkpoint never receives an intent.
use super::LocalObject;
use crate::{
    Database, Error, Receipt, Record, Result, archive_reader::signature,
    checkpoint_blocks::pack_path,
};
use std::sync::atomic::Ordering;
use std::{
    fs::{self, File, TryLockError},
    io::{self, Read, Write},
    sync::Arc,
};
use tokio::sync::OwnedMutexGuard;
use uuid::Uuid;

const DIRECTORY: &str = "journal-image-intents";
pub(super) const STAGING: &str = "journal-image-staging";
const LEN: usize = 8 + 16 + 32;

fn signed(db: &Database, receipt: Receipt) -> Vec<u8> {
    let mut value = Vec::with_capacity(LEN);
    value.extend_from_slice(&receipt.revision.to_be_bytes());
    value.extend_from_slice(receipt.id.as_bytes());
    value.extend_from_slice(&signature(db, b"journal-image-intent", &value));
    value
}

fn read_intent(db: &Database, file: &mut File, id: Uuid) -> io::Result<Receipt> {
    let invalid = || {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid local checkpoint image intent",
        )
    };
    if file.metadata()?.len() != LEN as u64 {
        return Err(invalid());
    }
    let mut bytes = [0; LEN];
    file.read_exact(&mut bytes)?;
    let receipt = Receipt {
        revision: u64::from_be_bytes(bytes[..8].try_into().unwrap()),
        id,
    };
    if receipt.revision == 0 || signed(db, receipt) != bytes {
        return Err(invalid());
    }
    Ok(receipt)
}

fn clear_staging(db: &Database, id: Uuid) -> io::Result<()> {
    let key = db.prefix.child(STAGING).child(id.to_string());
    let directory = db
        .local_object(&key)
        .map_err(io::Error::other)?
        .expect("local image");
    let files = match fs::read_dir(&directory.path) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            if directory
                .path
                .parent()
                .expect("staging parent")
                .try_exists()?
            {
                directory.sync_directories()?;
            }
            return Ok(());
        }
        result => result?,
    };
    for entry in files {
        let entry = entry?;
        if !entry.file_type()?.is_file()
            || !entry
                .file_name()
                .to_str()
                .is_some_and(|name| name.ends_with("#0"))
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "unexpected local checkpoint staging file",
            ));
        }
        fs::remove_file(entry.path())?;
    }
    fs::remove_dir(&directory.path)?;
    directory.sync_directories()
}

impl Database {
    fn auxiliary_objects(&self, receipt: Receipt) -> Result<[LocalObject; 2]> {
        let image = self.prefix.child("images").child(receipt.id.to_string());
        Ok([
            self.local_object(&image)?
                .ok_or_else(|| Error::Invalid("local checkpoint requires a disk".into()))?,
            self.local_object(&pack_path(self, receipt))?
                .expect("local image"),
        ])
    }

    pub(super) async fn claim_retention_image(&self, canonical: &Record) -> Result<Arc<File>> {
        if !canonical.is_patch() {
            return Err(Error::Invalid(
                "only an immutable patch can acquire an auxiliary checkpoint image".into(),
            ));
        }
        let receipt = canonical.receipt;
        if let Some(state) = &self.retention_checkpoint {
            state.cleanup_pending.store(true, Ordering::Relaxed);
        }
        let paths = self.auxiliary_objects(receipt)?;
        let key = self.prefix.child(DIRECTORY).child(receipt.id.to_string());
        let db = self.clone();
        Ok(self
            .local_object(&key)?
            .expect("local image")
            .blocking(move |intent| {
                let open = || {
                    File::options()
                        .read(true)
                        .write(cfg!(windows))
                        .open(&intent.path)
                };
                let (mut file, installed) = match open() {
                    Err(e) if e.kind() == io::ErrorKind::NotFound => {
                        for file in paths {
                            if file.path.try_exists()? {
                                return Err(io::Error::new(
                                    io::ErrorKind::AlreadyExists,
                                    "auxiliary checkpoint path is already occupied",
                                ));
                            }
                        }
                        let mut staged = intent.stage()?;
                        staged.write_all(&signed(&db, receipt))?;
                        let installed = match intent.install(staged) {
                            Ok(()) => true,
                            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => false,
                            Err(e) => return Err(e),
                        };
                        (open()?, installed)
                    }
                    result => (result?, false),
                };
                file.lock()?;
                if read_intent(&db, &mut file, receipt.id)? != receipt {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "conflicting local checkpoint image intent",
                    ));
                }
                // An ambiguous earlier install may still need its directory barrier.
                if !installed {
                    intent.sync_installed(&file)?;
                }
                clear_staging(&db, receipt.id)?;
                Ok(Arc::new(file))
            })
            .await?)
    }

    pub(crate) fn has_pending_retention_images(&self) -> bool {
        self.retention_checkpoint
            .as_ref()
            .is_some_and(|s| s.cleanup_pending.load(Ordering::Relaxed))
    }

    pub(crate) async fn retry_retention_image_cleanup(&self) -> Result<()> {
        let Some(state) = &self.retention_checkpoint else {
            return Ok(());
        };
        let gate = state.install.clone().lock_owned().await;
        self.reconcile_retention_marker().await?;
        let current = self.retention_receipt().await?;
        self.cleanup_retention_images(current, gate).await
    }

    /// Called under the per-disk installer gate after its current marker is
    /// durable. Remove child objects durably before forgetting the intent.
    pub(super) async fn cleanup_retention_images(
        &self,
        current: Option<Receipt>,
        gate: OwnedMutexGuard<()>,
    ) -> Result<()> {
        let state = self
            .retention_checkpoint
            .as_ref()
            .ok_or_else(|| Error::Invalid("retention requires a fixed disk".into()))?;
        let state = Arc::clone(state);
        state.cleanup_pending.store(true, Ordering::Relaxed);
        let active: std::collections::HashSet<_> = {
            let mut images = state.images.lock().unwrap();
            images.retain(|_, image| image.strong_count() > 0);
            images.keys().copied().collect()
        };
        let root = self.prefix.child(DIRECTORY);
        let db = self.clone();
        self.local_object(&root)?
            .expect("local image")
            .blocking(move |directory| {
                let _gate = gate;
                let mut pending = false;
                let entries = match fs::read_dir(&directory.path) {
                    Err(e) if e.kind() == io::ErrorKind::NotFound => {
                        state.cleanup_pending.store(false, Ordering::Relaxed);
                        return Ok(());
                    }
                    result => result?,
                };
                for entry in entries {
                    let name = entry?.file_name();
                    let Some(id) = name
                        .to_str()
                        .and_then(|n| n.parse::<Uuid>().ok())
                        .filter(|id| name == std::ffi::OsStr::new(&id.to_string()))
                    else {
                        continue;
                    };
                    let intent = db
                        .local_object(&root.child(id.to_string()))
                        .map_err(io::Error::other)?
                        .expect("local image");
                    let mut file = File::options()
                        .read(true)
                        .write(cfg!(windows))
                        .open(&intent.path)?;
                    match file.try_lock() {
                        Ok(()) => (),
                        Err(TryLockError::WouldBlock) => {
                            pending = true;
                            continue;
                        }
                        Err(TryLockError::Error(e)) => return Err(e),
                    }
                    let receipt = read_intent(&db, &mut file, id)?;
                    clear_staging(&db, id)?;
                    if current.is_some_and(|r| r.id == id) {
                        continue;
                    }
                    if active.contains(&id) {
                        pending = true;
                        continue;
                    }
                    for object in db.auxiliary_objects(receipt).map_err(io::Error::other)? {
                        match fs::remove_file(&object.path) {
                            Err(e) if e.kind() == io::ErrorKind::NotFound => (),
                            result => result?,
                        }
                        // A prior interrupted unlink still needs this barrier.
                        if object
                            .path
                            .parent()
                            .expect("object has a parent")
                            .try_exists()?
                        {
                            object.sync_directories()?;
                        }
                    }
                    fs::remove_file(&intent.path)?;
                    intent.sync_directories()?;
                }
                state.cleanup_pending.store(pending, Ordering::Relaxed);
                Ok(())
            })
            .await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn pinned_and_interrupted_auxiliary_images_are_collected_after_restart() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let disk = Arc::new(crate::open_local_store(temp.path())?);
        let open = || {
            let mut db = Database::new_local(disk.clone(), "orders".into(), [6; 32])
                .with_paged_checkpoints();
            db.retention_checkpoint = Some(Arc::default());
            db
        };
        let db = open();
        let base = db
            .execute("CREATE TABLE orders AS SELECT 1 value", ())
            .await?;
        let first = db.execute("UPDATE orders SET value=2", ()).await?;
        let second = db.execute("UPDATE orders SET value=3", ()).await?;
        let orphan = db.execute("UPDATE orders SET value=4", ()).await?;
        let canonical = db.record(base.revision).await?.unwrap();
        assert!(db.claim_retention_image(&canonical).await.is_err());

        db.install_retention_checkpoint(first).await?;
        let pinned = db.retention_base().await?.unwrap();
        db.install_retention_checkpoint(second).await?;
        let [obsolete, _] = db.auxiliary_objects(first)?;
        assert!(db.has_pending_retention_images());
        assert!(obsolete.path.exists());
        drop(pinned);
        db.retry_retention_image_cleanup().await?;
        assert!(!obsolete.path.exists());
        assert!(!db.has_pending_retention_images());

        let _ = db.materialize_retention_image(orphan).await?;
        let [incomplete, pack] = db.auxiliary_objects(orphan)?;
        let key = db.prefix.child(DIRECTORY).child(orphan.id.to_string());
        let intent = disk.path_to_filesystem(&key)?;
        let abandoned = db.prefix.child(STAGING).child(orphan.id.to_string());
        let abandoned = disk.path_to_filesystem(&abandoned)?;
        std::fs::create_dir_all(&abandoned)?;
        std::fs::write(
            abandoned.join(".interrupted#0"),
            b"incomplete encrypted image",
        )?;
        db.create_immutable(
            &pack_path(&db, orphan),
            bytes::Bytes::from_static(b"orphaned auxiliary index"),
        )
        .await?;
        // Interrupt after unlinking the image, before its directory barrier.
        let parent = incomplete.path.parent().unwrap().to_owned();
        *db.publications.local_sync_probe.lock().unwrap() = Some(Arc::new(move |path, _| {
            if path == parent {
                Err(io::Error::other("interrupted auxiliary cleanup"))
            } else {
                Ok(())
            }
        }));
        assert!(db.retry_retention_image_cleanup().await.is_err());
        assert!(!incomplete.path.exists() && pack.path.exists() && intent.exists());
        assert!(!abandoned.exists());
        let reopened = open();
        reopened.retry_retention_image_cleanup().await?;
        assert!(!pack.path.exists() && !intent.exists());
        assert!(db.auxiliary_objects(base)?[0].path.exists());
        assert!(db.auxiliary_objects(second)?[0].path.exists());
        assert_eq!(reopened.retention_receipt().await?, Some(second));

        let forged = db.prefix.child(DIRECTORY).child(base.id.to_string());
        std::fs::write(disk.path_to_filesystem(&forged)?, signed(&db, orphan))?;
        assert!(reopened.retry_retention_image_cleanup().await.is_err());
        assert!(db.auxiliary_objects(base)?[0].path.exists());
        Ok(())
    }
}
