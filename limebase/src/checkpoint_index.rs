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

    pub(crate) async fn index_published_patch(
        &self,
        record: &Record,
        parent: Option<&History>,
    ) -> Option<History> {
        const INTERVAL: u64 = 32;
        if !record.is_patch() || !record.receipt.revision.is_multiple_of(INTERVAL) {
            return None;
        }
        let mut history = parent
            .cloned()
            .unwrap_or_else(|| self.read_cache.lock().unwrap().clone());
        if history.revision().checked_add(1) == Some(record.receipt.revision) {
            history.push(record.clone()).ok()?;
        }
        if history.last()?.receipt != record.receipt {
            return None;
        }
        // The slot is already durable. Failed accelerator writes leave the writer's
        // previous cursor usable. A new root preserves unchanged pack references.
        let bytes = history.encode_recovery_index(self, self).await.ok()??;
        let root = self.replace_recovery_root(bytes).await.ok()??;
        root.into_history(record, history.checkpoint_record()?.clone(), self)
            .ok()
    }

    pub(crate) async fn replace_recovery_root(
        &self,
        bytes: Bytes,
    ) -> Result<Option<RecoveryIndex>> {
        let path = self.recovery_index_path();
        let next = RecoveryIndex::decode(bytes.clone(), self)?;
        let (mode, previous) = match self.store.get(&path).await {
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
                (PutMode::Update(version), old)
            }
            Err(object_store::Error::NotFound { .. }) => (PutMode::Create, None),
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
        // Only retire previously authenticated, derived packs after switching
        // the root. Readers pinned to an older root can rebuild from the log.
        if let Some(previous) = previous {
            use std::collections::BTreeSet;
            let before: BTreeSet<_> = previous.pack_digests().collect();
            let after: BTreeSet<_> = next.pack_digests().collect();
            for digest in before.difference(&after) {
                let key = self
                    .prefix
                    .child("recovery-packs-v1")
                    .child(hex::encode(digest));
                let _ = self.store.delete(&key).await;
            }
        }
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
