//! The durable local snapshot from which a fixed node can replay its live journal.
use crate::{Database, Error, History, Receipt, Record, Result, archive_reader::signature};
use futures_util::TryStreamExt;
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    io::Write,
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::sync::OnceCell;
use uuid::Uuid;

pub(crate) const RETENTION_CHECKPOINT_INTERVAL: u64 = 1024;

#[derive(Default)]
pub(crate) struct RetentionCheckpoint {
    pub(super) readers: Mutex<std::collections::BTreeMap<(u64, u64), usize>>,
    pub(super) images: Mutex<HashMap<Uuid, Weak<Record>>>,
    current: OnceCell<Mutex<Option<Arc<Record>>>>,
    pub(super) cleanup_pending: AtomicBool,
    pending_marker: Mutex<Option<Receipt>>,
    // The guard is kept through the durable rename, even if the role task is cancelled.
    pub(super) install: Arc<tokio::sync::Mutex<()>>,
}

impl Database {
    async fn load_retention_checkpoint(&self) -> Result<Option<Arc<Record>>> {
        let path = self.prefix.child("journal-checkpoint");
        let object = match self.store.get(&path).await {
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            result => result?,
        };
        let invalid = || Error::Invalid("invalid journal checkpoint descriptor".into());
        if !(72..=crate::patch::MAX_RECOVERY_INDEX_BYTES as u64).contains(&object.meta.size) {
            return Err(invalid());
        }
        let bytes = object.bytes().await?;
        let (tag, body) = bytes.split_at_checked(32).ok_or_else(invalid)?;
        if signature(self, b"journal-snapshot", body).as_ref() != tag || body.len() < 40 {
            return Err(invalid());
        }
        let revision = u64::from_be_bytes(body[..8].try_into().unwrap());
        let canonical = self.record(revision).await?.ok_or_else(invalid)?;
        let record = Arc::new(Record::decode(&body[40..], revision)?);
        if !record.is_checkpoint()
            || canonical.receipt != record.receipt
            || Sha256::digest(canonical.encode()?)[..] != body[8..40]
        {
            return Err(invalid());
        }
        // A previous process may have died after rename and before directory sync.
        self.confirm_local_object(&path).await?;
        if canonical.is_patch() {
            let mut images = self
                .retention_checkpoint
                .as_ref()
                .unwrap()
                .images
                .lock()
                .unwrap();
            if let Some(pinned) = images.get(&record.receipt.id).and_then(Weak::upgrade) {
                if *pinned != *record {
                    return Err(invalid());
                }
                return Ok(Some(pinned));
            }
            images.insert(record.receipt.id, Arc::downgrade(&record));
        }
        Ok(Some(record))
    }

    pub(crate) async fn retention_base(&self) -> Result<Option<Arc<Record>>> {
        let Some(state) = &self.retention_checkpoint else {
            return Ok(None);
        };
        let current = state
            .current
            .get_or_try_init(|| async { self.load_retention_checkpoint().await.map(Mutex::new) })
            .await?;
        Ok(current.lock().unwrap().clone())
    }

    pub(crate) async fn retention_receipt(&self) -> Result<Option<Receipt>> {
        Ok(self.retention_base().await?.map(|base| base.receipt))
    }

    // Caller owns the installer gate. A failed rename or directory barrier
    // may leave either descriptor durable. Preserve both images until the
    // observed directory binding has itself survived a successful barrier.
    pub(super) async fn reconcile_retention_marker(&self) -> Result<()> {
        let state = self.retention_checkpoint.as_ref().expect("fixed disk");
        let Some(proposed) = *state.pending_marker.lock().unwrap() else {
            return Ok(());
        };
        let path = self.prefix.child("journal-checkpoint");
        let object = self.local_object(&path)?.expect("fixed disk");
        let disk_lock = self.fixed_disk_lock.clone();
        object
            .blocking(move |object| {
                let _disk_lock = disk_lock;
                object.sync_directories()
            })
            .await?;
        let found = self.load_retention_checkpoint().await?;
        let mut current = state
            .current
            .get()
            .expect("loaded journal checkpoint")
            .lock()
            .unwrap();
        let observed = found.as_ref().map(|record| record.receipt);
        if observed != current.as_ref().map(|record| record.receipt) && observed != Some(proposed) {
            return Err(Error::Invalid(
                "unexpected journal checkpoint after an interrupted install".into(),
            ));
        }
        *current = found;
        *state.pending_marker.lock().unwrap() = None;
        Ok(())
    }

    pub(crate) async fn install_retention_checkpoint(&self, receipt: Receipt) -> Result<()> {
        let state = self
            .retention_checkpoint
            .clone()
            .ok_or_else(|| Error::Invalid("retention requires a fixed database disk".into()))?;
        let gate = state.install.clone().lock_owned().await;
        self.reconcile_retention_marker().await?;
        if let Some(current) = self.retention_receipt().await?
            && current.revision >= receipt.revision
        {
            self.cleanup_retention_images(Some(current), gate).await?;
            return Ok(());
        }
        let canonical = self
            .record(receipt.revision)
            .await?
            .filter(|r| r.receipt == receipt)
            .ok_or_else(|| {
                Error::Invalid("missing local revision for journal checkpoint".into())
            })?;
        let record = Arc::new(self.materialize_retention_image(receipt).await?);
        let map = record
            .ranges
            .as_ref()
            .ok_or_else(|| Error::Invalid("missing checkpoint range map".into()))?;
        let mut history = History::from_retention(record.clone())?;
        crate::patch::Sources::new(self, &record, map, &history)?;
        let mut image = self
            .store
            .get(&record.path(&self.prefix))
            .await?
            .into_stream();
        let mut digest = Sha256::new();
        let mut size = 0u64;
        while let Some(chunk) = image.try_next().await? {
            size += chunk.len() as u64;
            digest.update(&chunk);
        }
        if size != map.len || digest.finalize()[..] != record.sha256 {
            return Err(Error::Invalid(
                "invalid local retention checkpoint image".into(),
            ));
        }
        self.verify_local_checkpoint_index(&record).await?;
        self.verify_replica_snapshot(&mut history).await?;
        let mut body = receipt.revision.to_be_bytes().to_vec();
        body.extend_from_slice(&Sha256::digest(canonical.encode()?));
        body.extend_from_slice(&record.encode()?);
        let tag = signature(self, b"journal-snapshot", &body);
        let object = self
            .local_object(&self.prefix.child("journal-checkpoint"))?
            .ok_or_else(|| Error::Invalid("missing local journal".into()))?;
        let disk_lock = self.fixed_disk_lock.clone();
        let gate = object
            .blocking(move |object| {
                let _disk_lock = disk_lock;
                let mut staged = object.stage()?;
                staged.write_all(&tag)?;
                staged.write_all(&body)?;
                object.sync(&object.path, staged.as_file())?;
                *state.pending_marker.lock().unwrap() = Some(receipt);
                state.cleanup_pending.store(true, Ordering::Relaxed);
                staged.persist(&object.path).map_err(|err| err.error)?;
                object.sync_directories()?;
                if canonical.is_patch() {
                    state
                        .images
                        .lock()
                        .unwrap()
                        .insert(receipt.id, Arc::downgrade(&record));
                }
                *state
                    .current
                    .get()
                    .expect("loaded checkpoint")
                    .lock()
                    .unwrap() = Some(record);
                *state.pending_marker.lock().unwrap() = None;
                Ok(gate)
            })
            .await?;
        self.cleanup_retention_images(Some(receipt), gate).await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::open_local_store;
    use std::sync::Arc;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn uncertain_directory_sync_preserves_both_images_until_marker_reconciliation()
    -> Result<()> {
        let root = tempfile::tempdir()?;
        let disk = Arc::new(open_local_store(root.path())?);
        let open = || {
            let mut db = Database::new_local(disk.clone(), "orders".into(), [9; 32])
                .with_paged_checkpoints();
            db.retention_checkpoint = Some(Arc::default());
            db
        };
        let db = open();
        db.execute("CREATE TABLE ledger AS SELECT 1 amount", ())
            .await?;
        let old = db.execute("UPDATE ledger SET amount=2", ()).await?;
        let next = db.execute("UPDATE ledger SET amount=3", ()).await?;
        db.install_retention_checkpoint(old).await?;
        let marker = disk.path_to_filesystem(&db.prefix.child("journal-checkpoint"))?;
        let fail = Arc::new(AtomicBool::new(true));
        *db.publications.local_sync_probe.lock().unwrap() = Some(Arc::new({
            let fail = fail.clone();
            move |dir, _| {
                if fail.load(Ordering::Relaxed)
                    && Some(dir) == marker.parent()
                    && std::fs::read(&marker)?.get(32..40) == Some(&next.revision.to_be_bytes()[..])
                {
                    return Err(std::io::Error::other(
                        "failed after replacing checkpoint descriptor",
                    ));
                }
                Ok(())
            }
        }));
        assert!(db.install_retention_checkpoint(next).await.is_err());
        assert!(db.retry_retention_image_cleanup().await.is_err());
        for r in [old, next] {
            assert!(
                disk.path_to_filesystem(&db.prefix.child("images").child(r.id.to_string()))?
                    .exists()
            );
        }
        fail.store(false, Ordering::Relaxed);
        // Even a request for the older receipt must recheck the new binding
        // before its already-installed shortcut is allowed to clean anything.
        db.install_retention_checkpoint(old).await?;
        assert_eq!(db.retention_receipt().await?, Some(next));
        let mut reopened = open();
        let current = reopened.retention_base().await?.unwrap();
        assert_eq!(current.receipt, next);
        reopened.pinned_history = Some(Arc::new(History::from_retention(current)?));
        let tx = reopened.begin().await?;
        let mut rows = tx.query("SELECT amount FROM ledger", ()).await?;
        assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 3);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn checkpoint_requires_an_intact_local_image_and_durable_marker() -> Result<()> {
        let root = tempfile::tempdir()?;
        let disk = Arc::new(open_local_store(root.path())?);
        let open = || {
            let mut db =
                Database::new_local(disk.clone(), "shop".into(), [7; 32]).with_paged_checkpoints();
            db.retention_checkpoint = Some(Arc::default());
            db
        };
        let db = open();
        let receipt = db
            .execute("CREATE TABLE ledger AS SELECT 7 balance", ())
            .await?;
        let record = db.record(receipt.revision).await?.unwrap();
        // Damage a page outside the file header so opening the schema alone
        // could still succeed. Cleanup must verify the complete image.
        let path = disk.path_to_filesystem(&record.path(&db.prefix))?;
        let original = std::fs::read(&path)?;
        let mut corrupt = original.clone();
        *corrupt.last_mut().unwrap() ^= 1;
        std::fs::write(&path, corrupt)?;
        assert!(db.install_retention_checkpoint(receipt).await.is_err());
        assert_eq!(open().retention_receipt().await?, None);
        std::fs::write(path, original)?;

        db.install_retention_checkpoint(receipt).await?;
        let reopened = open();
        assert_eq!(reopened.retention_receipt().await?, Some(receipt));
        assert_eq!(reopened.committed_head().await?, Some(receipt));
        let marker = disk.path_to_filesystem(&db.prefix.child("journal-checkpoint"))?;
        let mut bytes = std::fs::read(&marker)?;
        *bytes.last_mut().unwrap() ^= 1;
        std::fs::write(marker, bytes)?;
        assert!(open().committed_head().await.is_err());
        Ok(())
    }
}
