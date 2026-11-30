//! A compact replica starts at a verified checkpoint. Its records are staged
//! outside the live commit directory. A single create-only marker publishes
//! the entire range, including when the checkpoint is revision one.
use bytes::Bytes;
use futures_util::TryStreamExt;
use hmac::{Hmac, Mac};
use object_store::{ObjectStore, WriteMultipart, path::Path};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::{
    Database, Error, History, ReadReplica, Receipt, Record, Result, Uuid, patch::SourceRange,
};

pub(crate) fn range_cache_key(prefix: &Path, source: &SourceRange) -> Path {
    range_cache_path(prefix, source.receipt, source.offset)
}

pub(crate) fn range_cache_path(prefix: &Path, receipt: Receipt, offset: u64) -> Path {
    prefix
        .child("replica-ranges-v1")
        .child(receipt.id.to_string())
        .child(offset.to_string())
}

/// Recovery can repair a damaged local entry from its immutable source.
pub(crate) async fn cached_range(
    store: &dyn ObjectStore,
    key: &Path,
    source: &SourceRange,
) -> Result<Option<Bytes>> {
    match store.get(key).await {
        Ok(object) if source.end.checked_sub(source.offset) == Some(object.meta.size) => {
            let bytes = object.bytes().await?;
            Ok(source.verifies(&bytes).then_some(bytes))
        }
        Ok(_) | Err(object_store::Error::NotFound { .. }) => Ok(None),
        Err(err) => Err(err.into()),
    }
}

#[derive(Clone, Copy, Serialize, Deserialize)]
pub(crate) struct ReplicaBase {
    pub checkpoint: Receipt,
    pub(crate) tip: Receipt,
    sparse: bool,
    pub indexed: bool,
}

impl ReplicaBase {
    fn root(db: &Database) -> Path {
        db.prefix.child("replica-seed-v1")
    }

    pub fn slot_path(db: &Database, revision: u64) -> Path {
        Self::root(db)
            .child("commits")
            .child(format!("{revision:020}"))
    }

    pub(crate) fn index_path(&self, db: &Database) -> Path {
        Self::root(db)
            .child("indexes")
            .child(self.tip.id.to_string())
    }

    pub(crate) fn is_sparse(&self) -> bool {
        self.sparse
    }

    pub(crate) fn floor(&self) -> u64 {
        if self.indexed {
            self.tip.revision
        } else {
            self.checkpoint.revision.saturating_sub(1)
        }
    }

    pub fn contains(&self, revision: u64) -> bool {
        (self.checkpoint.revision..=self.tip.revision).contains(&revision)
    }

    pub(crate) fn staged_slot(&self, receipt: Receipt) -> bool {
        self.contains(receipt.revision)
            && (!self.indexed || receipt == self.checkpoint || receipt == self.tip)
    }

    pub fn check_record(&self, record: &Record) -> Result<()> {
        let receipt = record.receipt;
        if (receipt.revision == self.checkpoint.revision
            && (receipt != self.checkpoint || !record.is_checkpoint()))
            || (receipt.revision == self.tip.revision && receipt != self.tip)
        {
            return Err(Error::Invalid(
                "replica base does not match its slots".into(),
            ));
        }
        Ok(())
    }

    fn signer(db: &Database) -> Hmac<Sha256> {
        let mut mac = Hmac::new_from_slice(&db.key).expect("32-byte key");
        mac.update(b"limebase/replica-seed/v1\0");
        let prefix = db.prefix.as_ref().as_bytes();
        mac.update(&(prefix.len() as u64).to_be_bytes());
        mac.update(prefix);
        mac
    }

    fn encode(&self, db: &Database) -> Result<Bytes> {
        let mut bytes = serde_json::to_vec(self).map_err(|err| Error::Invalid(err.to_string()))?;
        let mut mac = Self::signer(db);
        mac.update(&bytes);
        bytes.extend_from_slice(&mac.finalize().into_bytes());
        Ok(bytes.into())
    }

    pub async fn load(db: &Database) -> Result<Option<Self>> {
        let object = match db.store.get(&Self::root(db).child("base")).await {
            Ok(object) => object,
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            Err(err) => return Err(err.into()),
        };
        let invalid = || Error::Invalid("invalid replica base marker".into());
        if !(33..=512).contains(&object.meta.size) {
            return Err(invalid());
        }
        let bytes = object.bytes().await?;
        let (body, tag) = bytes.split_at(bytes.len().checked_sub(32).ok_or_else(invalid)?);
        let mut mac = Self::signer(db);
        mac.update(body);
        mac.verify_slice(tag).map_err(|_| invalid())?;
        let base: Self = serde_json::from_slice(body).map_err(|_| invalid())?;
        if base.checkpoint.revision == 0
            || base.checkpoint.revision > base.tip.revision
            || (base.indexed && (!base.sparse || base.tip == base.checkpoint))
        {
            return Err(invalid());
        }
        Ok(Some(base))
    }
}

impl Database {
    // Inline bytes are verified by decoding the slot. External seed payloads
    // may be large: check their size now and authenticate ranges as SQL reads them.
    async fn check_seed_payload_size(&self, record: &Record) -> Result<()> {
        if record.inline_payload().is_none() {
            let object = self.store.head(&record.path(&self.prefix)).await?;
            if record.payload_len_hint() != Some(object.size) {
                return Err(Error::Invalid("invalid ranged replica payload size".into()));
            }
        }
        Ok(())
    }

    // Fetch the exact slot and check any external payload in one round trip.
    async fn ranged_seed_slot(&self, record: &Record) -> Result<(u64, Bytes)> {
        let rev = record.receipt.revision;
        let (slot, ()) =
            tokio::try_join!(self.record_bytes(rev), self.check_seed_payload_size(record))?;
        let slot =
            slot.ok_or_else(|| Error::Invalid(format!("missing source slot at revision {rev}")))?;
        if Record::decode(&slot, rev)? != *record {
            return Err(Error::Invalid(format!(
                "ranged seed disagrees with its source at revision {rev}"
            )));
        }
        Ok((rev, slot))
    }

    pub(crate) fn is_remote_replica_payload(&self, record: &Record) -> bool {
        self.replica_base.get().is_some_and(|base| {
            base.sparse
                && base.contains(record.receipt.revision)
                && (record.ranges.is_some() || record.is_patch())
        })
    }

    pub(crate) fn payload_store(&self, record: &Record) -> &dyn ObjectStore {
        if self.is_remote_replica_payload(record)
            && let Some(source) = &self.replica_source
        {
            return source.as_ref();
        }
        self.store.as_ref()
    }

    pub(crate) async fn read_checkpoint_range(
        &self,
        index: u64,
        source: &crate::patch::SourceRange,
    ) -> Result<Bytes> {
        if source.inline
            && let Some(group) = &self.verification_group
            && let Some(bytes) = group.inline_payload(source.receipt)
        {
            return source.inline_slice(bytes);
        }
        if self.writer_cache.is_some() {
            return self.read_payload_range(source).await;
        }
        let receipt = source.receipt;
        // Only immutable ranges from the sparse seed belong in the disk cache.
        // A live stream installs later publications as complete local objects.
        let sparse = self
            .replica_base
            .get()
            .is_some_and(|base| base.sparse && base.contains(receipt.revision));
        if !sparse {
            let result = self.read_payload_range(source).await;
            if result.is_err()
                && let Some(ready) = &self.replica_ready
                && self.read_cache.lock().unwrap().range_owner(index) == Some(receipt)
            {
                ready.record_range_failure(index);
            }
            return result;
        }
        // Sparse range files are disposable. A local read or write error
        // cannot invalidate bytes authenticated against the committed map.
        let key = range_cache_key(&self.prefix, source);
        if let Ok(Some(bytes)) = cached_range(self.store.as_ref(), &key, source).await {
            return Ok(bytes);
        }
        if source.inline
            && self
                .replica_base
                .get()
                .is_some_and(|base| base.staged_slot(receipt))
            && let Ok(bytes) = source
                .read_verified_from(self, self.store.as_ref(), true)
                .await
        {
            return Ok(bytes);
        }
        let store = self
            .replica_source
            .as_ref()
            .ok_or_else(|| Error::Invalid("sparse replica requires its authority".into()))?;
        let bytes = source
            .read_verified_from(self, store.as_ref(), false)
            .await?;
        let _ = self.store.put(&key, bytes.clone().into()).await;
        Ok(bytes)
    }
}

impl ReadReplica {
    /// Seed an empty local store from the authority's latest checkpoint and
    /// its contiguous patch tail. Later publications follow with `change_after`.
    /// An empty authority returns `None`. An initialized replica keeps its
    /// current position after verifying it against the authority.
    pub async fn seed_from(&mut self, authority: &Database) -> Result<Option<Receipt>> {
        let authority = &*authority.offline_snapshot().await?;
        self.seed_from_view(authority).await
    }

    async fn seed_from_view(&mut self, authority: &Database) -> Result<Option<Receipt>> {
        if self.db.prefix != authority.prefix || self.db.key != authority.key {
            return Err(Error::Invalid(
                "replica authority prefix or key mismatch".into(),
            ));
        }
        if self.position().is_some() {
            return self.verified_position(authority).await;
        }
        // A cancelled task or lost PUT reply may already have installed a
        // different, still valid snapshot before newer source commits arrived.
        if let Some(base) = ReplicaBase::load(&self.db).await? {
            let recovered = Self::open(self.db.clone()).await?;
            recovered.verified_position(authority).await?;
            self.install_base(base, recovered.history);
            return Ok(self.position());
        }

        // Use the same bounded metadata walk and parent checks as recovery.
        let history = match authority.pinned_history.as_deref() {
            Some(pinned) => pinned.clone(),
            None => authority.scan_history(&authority.head_cache).await?.1,
        };
        #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
        let history = if history.retained.is_some() {
            // Seeds leave this machine. A receiver needs canonical publications
            // and cannot resolve the sender's private materialized checkpoint.
            let mut canonical = History::default();
            if let Some(base) = crate::CheckpointIndex::shared(authority)
                .checkpoint(authority)
                .await
                && base.receipt.revision <= history.revision()
            {
                canonical.push(base)?;
            }
            authority
                .scan_through(&mut canonical, history.revision())
                .await?;
            if canonical.last().map(|r| r.receipt) != history.last().map(|r| r.receipt) {
                return Err(Error::Invalid(
                    "replica seed has an incomplete publication history".into(),
                ));
            }
            canonical
        } else {
            history
        };
        let Some(checkpoint) = history.checkpoint_receipt() else {
            return Ok(None);
        };
        let tip = history.last().unwrap().receipt;
        #[cfg(not(target_arch = "wasm32"))]
        let sparse = self.db.replica_source.is_some()
            && crate::paged::supported()
            && history
                .checkpoint_record()
                .is_some_and(|r| r.ranges.is_some());
        #[cfg(target_arch = "wasm32")]
        let sparse = false;
        let index = if sparse {
            history.encode_recovery_index(authority, &self.db).await?
        } else {
            None
        };
        let base = ReplicaBase {
            checkpoint,
            tip,
            sparse,
            indexed: index.is_some(),
        };
        let mut candidate = History::default();
        let mut slots = Vec::new();
        if let Some(bytes) = index {
            // An indexed seed installs exactly two canonical slots. Both slot
            // reads and both payload size checks can run concurrently.
            let first = history.checkpoint_record().unwrap();
            let last = history.last().unwrap();
            let (base_slot, tip_slot) = tokio::try_join!(
                authority.ranged_seed_slot(first),
                authority.ranged_seed_slot(last)
            )?;
            slots.extend([base_slot, tip_slot]);
            candidate = crate::patch::RecoveryIndex::decode(bytes.clone(), authority)?
                .into_history(last, first.clone(), authority)?;
            self.db
                .store
                .put(&base.index_path(&self.db), bytes.into())
                .await?;
        } else if sparse && checkpoint == tip {
            let only = history.checkpoint_record().unwrap();
            slots.push(authority.ranged_seed_slot(only).await?);
            candidate.push(only.clone())?;
        } else {
            for revision in checkpoint.revision..=tip.revision {
                let slot = authority.record_bytes(revision).await?.ok_or_else(|| {
                    Error::Invalid(format!("missing source slot at revision {revision}"))
                })?;
                let record = Record::decode(&slot, revision)?;
                base.check_record(&record)?;
                if sparse && (record.ranges.is_some() || record.is_patch()) {
                    authority.check_seed_payload_size(&record).await?;
                } else if record.inline_payload().is_none() {
                    self.copy_seed_payload(authority, &record).await?;
                }
                candidate.push(record)?;
                slots.push((revision, slot));
            }
        }
        authority.head_cache.lock().unwrap().remember(history);
        // Exercise the real SQL open before publishing the seed. Every later
        // sparse range is independently verified before it reaches SQL.
        let mut verifier = self.db.clone();
        verifier.paged = sparse;
        verifier.replica_base = std::sync::Arc::new(std::sync::OnceLock::from(base));
        verifier.verify_replica_snapshot(&mut candidate).await?;
        // A previous crash may have left damaged staging metadata. Each
        // revision has one canonical byte string in this authority's log.
        for (revision, slot) in slots {
            self.db
                .store
                .put(&ReplicaBase::slot_path(&self.db, revision), slot.into())
                .await?;
        }
        self.put_immutable(
            &ReplicaBase::root(&self.db).child("base"),
            base.encode(&self.db)?,
        )
        .await?;
        self.install_base(base, candidate);
        Ok(Some(tip))
    }

    /// Recover missed publications directly from storage. Pin a finite target
    /// so continuous writes cannot postpone the handoff to the live stream.
    /// Every successfully installed revision is a durable restart point.
    pub async fn catch_up_from(&mut self, authority: &Database) -> Result<Option<Receipt>> {
        let authority = &*authority.offline_snapshot().await?;
        let resumed = self.position().is_some();
        let Some(mut position) = self.seed_from_view(authority).await? else {
            return Ok(None);
        };
        if resumed {
            let target = match authority.pinned_history.as_deref() {
                Some(history) => history.revision(),
                None => authority.published_tip_after(position.revision).await?,
            };
            while position.revision < target {
                let change = authority
                    .change_after(Some(position))
                    .await?
                    .ok_or_else(|| {
                        Error::Invalid(format!(
                            "missing committed revision {}",
                            position.revision + 1
                        ))
                    })?;
                position = self.apply_change(change).await?;
            }
        }
        Ok(Some(position))
    }

    fn install_base(&mut self, base: ReplicaBase, history: History) {
        self.db.replica_base.get_or_init(|| base);
        self.history = history;
        self.expose_position();
    }

    async fn copy_seed_payload(&self, source: &Database, record: &Record) -> Result<()> {
        self.db.copy_seed_index(source, record).await?;
        let path = record.path(&self.db.prefix);
        let replace_damaged = match self.db.store.get(&path).await {
            Ok(existing) => {
                let mut stream = existing.into_stream();
                let mut hash = Sha256::new();
                while let Some(chunk) = stream.try_next().await? {
                    hash.update(chunk);
                }
                if hash.finalize()[..] == record.sha256 {
                    return Ok(());
                }
                true
            }
            Err(object_store::Error::NotFound { .. }) => false,
            Err(err) => return Err(err.into()),
        };
        let mut stream = source.store.get(&path).await?.into_stream();
        let staging = ReplicaBase::root(&self.db)
            .child("uploads")
            .child(Uuid::new_v4().to_string());
        const PART: usize = 8 * 1024 * 1024;
        let mut writer =
            WriteMultipart::new_with_chunk_size(self.db.store.put_multipart(&staging).await?, PART);
        let transfer: Result<()> = async {
            let mut hash = Sha256::new();
            while let Some(mut chunk) = stream.try_next().await? {
                hash.update(&chunk);
                while !chunk.is_empty() {
                    writer.wait_for_capacity(1).await?;
                    writer.put(chunk.split_to(PART.min(chunk.len())));
                }
            }
            if hash.finalize()[..] != record.sha256 {
                return Err(Error::Invalid(format!(
                    "seed payload checksum at revision {}",
                    record.receipt.revision
                )));
            }
            Ok(())
        }
        .await;
        if let Err(err) = transfer {
            let _ = writer.abort().await;
            return Err(err);
        }
        writer.finish().await?;
        // Replace a damaged staged file only once the complete replacement
        // matches its canonical digest. A failed download leaves it untouched.
        let copied = if replace_damaged {
            self.db.store.copy(&staging, &path).await
        } else {
            self.db.store.copy_if_not_exists(&staging, &path).await
        };
        self.db.store.delete(&staging).await?;
        match copied {
            Ok(()) | Err(object_store::Error::AlreadyExists { .. }) => Ok(()),
            Err(err) => Err(err.into()),
        }
    }
}

#[cfg(test)]
mod tests;
