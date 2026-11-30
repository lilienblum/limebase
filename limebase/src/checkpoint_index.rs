//! Disposable checkpoint hints. An authenticated pointer is useful only when
//! its receipt matches a physical checkpoint in the canonical numbered log.

use bytes::Bytes;
use hmac::{Hmac, Mac};
use object_store::{ObjectStore, PutMode, UpdateVersion, path::Path};
use prost::Message;
#[cfg(not(target_arch = "wasm32"))]
use sha2::Digest;
use sha2::Sha256;
use std::sync::Arc;

use crate::{Database, Error, History, Receipt, Record, Result, patch::RecoveryIndex};

pub(crate) struct CheckpointIndex {
    files: Arc<dyn ObjectStore>,
    path: Path,
    signer: Hmac<Sha256>,
}

#[cfg(not(target_arch = "wasm32"))]
#[derive(Default)]
pub(super) struct IndexWork {
    pending: Option<History>,
    worker: Option<tokio::task::JoinHandle<()>>,
    pub(super) completed: Option<History>,
}

impl Database {
    pub(crate) fn recovery_index_path(&self) -> Path {
        self.prefix.child("recovery-index-v1")
    }

    /// Reconstruct a range map only after checking its signed contents and
    /// matching both ends against immutable slots in this database.
    pub(crate) async fn read_recovery_index(&self, path: &Path) -> Result<History> {
        let object = self.store.get(path).await?;
        if object.meta.size > crate::patch::MAX_RECOVERY_INDEX_BYTES as u64 {
            return Err(Error::Invalid("oversized recovery index".into()));
        }
        let bytes = object.bytes().await?;
        let index = crate::patch::RecoveryIndex::decode(bytes, self)?;
        let (checkpoint, tip) = index.receipts();
        let (base, last) =
            tokio::try_join!(self.record(checkpoint.revision), self.record(tip.revision))?;
        let base = base
            .filter(|r| r.receipt == checkpoint && r.is_checkpoint())
            .ok_or_else(|| Error::Invalid("missing indexed checkpoint".into()))?;
        let last = last
            .filter(|r| r.receipt == tip && r.is_patch())
            .ok_or_else(|| Error::Invalid("missing indexed revision".into()))?;
        index.into_history(&last, base, self)
    }

    pub(crate) async fn shared_recovery_index(&self) -> Option<History> {
        self.read_recovery_index(&self.recovery_index_path())
            .await
            .ok()
    }

    pub(crate) fn index_due(record: &Record) -> bool {
        record.is_patch() && record.receipt.revision.is_multiple_of(32)
    }

    pub(super) async fn write_recovery_index(&self, history: &History) -> Option<History> {
        let record = history.last()?;
        let bytes = history.encode_recovery_index(self, self).await.ok()??;
        let root = self.replace_recovery_root(bytes).await.ok()??;
        root.into_history(record, history.checkpoint_record()?.clone(), self)
            .ok()
    }

    /// One worker and one replaceable pending snapshot per database. Canonical
    /// publication can continue throughout a slow or failed hint upload.
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) fn schedule_recovery_index(&self, history: &History) {
        #[cfg(feature = "cluster")]
        if history.retained.is_some() {
            // Shared indexes name canonical checkpoint records. The fixed
            // disk has its own durable image and bounded replay tail.
            return;
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let mut work = self.publications.index.lock().unwrap();
        if work
            .pending
            .as_ref()
            .is_none_or(|h| h.revision() < history.revision())
        {
            work.pending = Some(history.metadata_cursor());
        }
        if work.worker.as_ref().is_some_and(|task| !task.is_finished()) {
            return;
        }
        let db = self.clone();
        work.worker = Some(runtime.spawn(async move {
            loop {
                let (mut history, previous) = {
                    let mut work = db.publications.index.lock().unwrap();
                    let Some(history) = work.pending.take() else {
                        work.worker = None;
                        return;
                    };
                    (history, work.completed.clone())
                };
                // If several requests coalesced during a blocked upload, the
                // writer may already have compacted away the intervening slots.
                // Reuse stable groups by replaying that gap here, off the writer.
                if let Some(mut index) = previous
                    && index.revision() < history.revision()
                    && index.checkpoint_receipt() == history.checkpoint_receipt()
                    && !history.adopt_recovery_index(&index)
                {
                    if db
                        .scan_through(&mut index, history.revision())
                        .await
                        .is_err()
                        || index.last().map(|r| r.receipt) != history.last().map(|r| r.receipt)
                    {
                        continue;
                    }
                    history = index;
                }
                if let Some(index) = db.write_recovery_index(&history).await {
                    db.publications.index.lock().unwrap().completed = Some(index);
                }
            }
        }));
    }

    #[cfg(all(test, not(target_arch = "wasm32")))]
    pub(crate) async fn wait_for_index_worker(&self) {
        tokio::time::timeout(std::time::Duration::from_secs(15), async {
            while self.publications.index.lock().unwrap().worker.is_some() {
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("recovery index worker stalled");
    }

    pub(crate) async fn replace_recovery_root(
        &self,
        bytes: Bytes,
    ) -> Result<Option<RecoveryIndex>> {
        let path = self.recovery_index_path();
        let next = RecoveryIndex::decode(bytes.clone(), self)?;
        let mode = match self.store.get(&path).await {
            Ok(object) => {
                let version = UpdateVersion {
                    e_tag: object.meta.e_tag.clone(),
                    version: object.meta.version.clone(),
                };
                let old = if object.meta.size <= crate::patch::MAX_RECOVERY_INDEX_BYTES as u64 {
                    RecoveryIndex::decode(object.bytes().await?, self).ok()
                } else {
                    None
                };
                if old
                    .as_ref()
                    .is_some_and(|old| old.receipts().1.revision >= next.receipts().1.revision)
                {
                    return Ok(old.filter(|root| root.receipts() == next.receipts()));
                }
                PutMode::Update(version)
            }
            Err(object_store::Error::NotFound { .. }) => PutMode::Create,
            Err(err) => return Err(err.into()),
        };
        match self
            .store
            .put_opts(&path, bytes.clone().into(), mode.into())
            .await
        {
            Ok(_) => {}
            // Stores supporting immutable data but lacking conditional updates
            // can still host disposable hints. Pinning and hash checks in the
            // reader protect SQL if it opens a superseded hint.
            Err(object_store::Error::NotImplemented | object_store::Error::NotSupported { .. }) => {
                self.store.put(&path, bytes.into()).await?;
            }
            Err(err) => return Err(err.into()),
        }
        // A remote transaction or durable replica seed can pin any older
        // signed root. Its immutable packs share the lifetime of the log.
        Ok(Some(next))
    }
}

impl CheckpointIndex {
    #[cfg(not(target_arch = "wasm32"))]
    pub fn new(dir: &std::path::Path, db: &Database) -> Option<Self> {
        std::fs::create_dir_all(dir).ok()?;
        let files = object_store::local::LocalFileSystem::new_with_prefix(dir).ok()?;
        let prefix = db.prefix.as_ref().as_bytes();
        let name = format!("limebase-checkpoint-v1-{:x}", Sha256::digest(prefix));
        Some(Self::at(
            db,
            Arc::new(files),
            Path::from(name),
            b"limebase/local-checkpoint-hint/protobuf/v1\0",
        ))
    }

    pub fn shared(db: &Database) -> Self {
        Self::at(
            db,
            db.store.clone(),
            db.prefix.child("checkpoint-hint-v1"),
            b"limebase/shared-checkpoint-hint/protobuf/v1\0",
        )
    }

    fn at(db: &Database, files: Arc<dyn ObjectStore>, path: Path, domain: &[u8]) -> Self {
        let mut signer = Hmac::new_from_slice(&db.key).expect("HMAC accepts a 32-byte key");
        signer.update(domain);
        let prefix = db.prefix.as_ref().as_bytes();
        signer.update(&(prefix.len() as u64).to_be_bytes());
        signer.update(prefix);
        Self {
            files,
            path,
            signer,
        }
    }

    fn hint_mac(&self, body: &[u8]) -> Hmac<Sha256> {
        let mut mac = self.signer.clone();
        mac.update(body);
        mac
    }

    pub async fn checkpoint(&self, db: &Database) -> Option<Record> {
        let file = self.files.get(&self.path).await.ok()?;
        if file.meta.size > 128 {
            return None;
        }
        let bytes = file.bytes().await.ok()?;
        let hint = crate::patch::SignedIndex::decode(bytes).ok()?;
        if hint.version != crate::patch::SignedIndex::VERSION {
            return None;
        }
        self.hint_mac(&hint.body).verify_slice(&hint.mac).ok()?;
        let receipt: Receipt = crate::storage::ProtoReceipt::decode(hint.body)
            .ok()?
            .try_into()
            .ok()?;
        let record = db.record(receipt.revision).await.ok().flatten()?;
        (record.receipt == receipt && record.is_checkpoint()).then_some(record)
    }

    pub async fn save(&self, receipt: Receipt) {
        let body: Bytes = crate::storage::ProtoReceipt::from(receipt)
            .encode_to_vec()
            .into();
        let tag = self.hint_mac(&body).finalize().into_bytes();
        let bytes = crate::patch::SignedIndex {
            version: crate::patch::SignedIndex::VERSION,
            body,
            mac: Bytes::copy_from_slice(&tag),
        }
        .encode_to_vec();
        // A lost or older hint only increases the metadata read on restart.
        let _ = self.files.put(&self.path, bytes.into()).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::memory::InMemory;

    #[tokio::test]
    async fn signed_checkpoint_hint_checks_version_and_signature() -> Result<()> {
        let db = Database::new(Arc::new(InMemory::new()), Path::from("notes"), [42; 32]);
        let published = db.execute("CREATE TABLE t(n)", ()).await?;
        let hint = CheckpointIndex::shared(&db);
        hint.save(published).await;
        let raw = hint.files.get(&hint.path).await?.bytes().await?;
        let mut decoded = crate::patch::SignedIndex::decode(raw).unwrap();
        assert_eq!(decoded.version, 1);
        assert_eq!(hint.checkpoint(&db).await.unwrap().receipt, published);
        decoded.version = 2;
        hint.files
            .put(&hint.path, decoded.encode_to_vec().into())
            .await?;
        assert!(hint.checkpoint(&db).await.is_none());
        decoded.version = 1;
        decoded.mac = Bytes::from_static(&[0; 32]);
        hint.files
            .put(&hint.path, decoded.encode_to_vec().into())
            .await?;
        assert!(hint.checkpoint(&db).await.is_none());
        Ok(())
    }
}
