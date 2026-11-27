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
    prefix
        .child("replica-ranges-v1")
        .child(source.receipt.id.to_string())
        .child(source.offset.to_string())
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
    tip: Receipt,
    #[serde(default)]
    sparse: bool,
    #[serde(default)]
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
    // The history already pins this immutable record. Fetch its exact wire
    // bytes for the mirror and check its payload is present in one round trip.
    async fn ranged_seed_slot(&self, record: &Record) -> Result<(u64, Bytes)> {
        let rev = record.receipt.revision;
        let path = record.path(&self.prefix);
        let (slot, object) = tokio::try_join!(self.record_bytes(rev), async {
            Ok(self.store.head(&path).await?)
        })?;
        let slot =
            slot.ok_or_else(|| Error::Invalid(format!("missing source slot at revision {rev}")))?;
        if Record::decode(&slot, rev)? != *record || record.payload_len_hint() != Some(object.size)
        {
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
        if self.writer_cache.is_some() {
            return self.read_payload_range(source).await;
        }
        let receipt = source.receipt;
        let start = source.offset;
        let end = source.end;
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
        let store = self
            .replica_source
            .as_ref()
            .ok_or_else(|| Error::Invalid("sparse replica requires its authority".into()))?;
        let bytes = store
            .get_range(&source.path(&self.prefix), start..end)
            .await?;
        if !source.verifies(&bytes) {
            return Err(Error::Invalid(format!(
                "checkpoint range checksum mismatch at byte {start}"
            )));
        }
        let _ = self.store.put(&key, bytes.clone().into()).await;
        Ok(bytes)
    }
}

impl ReadReplica {
    /// Seed an empty local store from the authority's latest checkpoint and
    /// its contiguous WAL tail. Later publications follow with `change_after`.
    /// An empty authority returns `None`. An initialized replica keeps its
    /// current position after verifying it against the authority.
    pub async fn seed_from(&mut self, authority: &Database) -> Result<Option<Receipt>> {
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

        // Use the same bounded metadata walk and epoch checks as recovery.
        let (_, history) = authority.scan_history(&authority.epoch_cache).await?;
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
                    let object = authority
                        .store
                        .head(&record.path(&authority.prefix))
                        .await?;
                    if record.payload_len_hint() != Some(object.size) {
                        return Err(Error::Invalid("invalid ranged replica payload size".into()));
                    }
                } else {
                    self.copy_seed_payload(authority, &record).await?;
                }
                candidate.push(record)?;
                slots.push((revision, slot));
            }
        }
        authority.epoch_cache.lock().unwrap().remember(history);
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
        let resumed = self.position().is_some();
        let Some(mut position) = self.seed_from(authority).await? else {
            return Ok(None);
        };
        if resumed {
            let target = authority.published_tip_after(position.revision).await?;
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
mod tests {
    use super::*;
    use object_store::{ObjectStore, local::LocalFileSystem, memory::InMemory};
    use std::sync::Arc;

    fn authority() -> Database {
        Database::new(Arc::new(InMemory::new()), Path::from("notes"), [41; 32])
    }

    async fn count(db: &Database) -> Result<i64> {
        let tx = db.begin().await?;
        let mut rows = tx.query("SELECT n FROM counter", ()).await?;
        Ok(rows.next().await?.unwrap().get(0)?)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn compacted_range_readiness_tracks_disk_repairs_and_replacements() -> Result<()> {
        let writer = authority()
            .with_incremental_writes()
            .with_paged_checkpoints();
        let tx = writer.begin().await?;
        tx.execute("CREATE TABLE counter AS SELECT 0 AS n", ())
            .await?;
        tx.execute("CREATE TABLE padding(data BLOB)", ()).await?;
        tx.execute("INSERT INTO padding VALUES (randomblob(1245184))", ())
            .await?;
        let base = tx.commit().await?;
        let disk = Arc::new(InMemory::new());
        let local = ReadReplica::on_demand_handle(&writer, disk.clone());
        let mut replica = ReadReplica::resume_for(&writer, local.clone()).await?;
        replica.seed_from(&writer).await?;
        assert!(local.replica_available());
        assert_eq!(count(&local).await?, 0);

        async fn last_byte(db: &Database) -> Result<String> {
            last_byte_in(&db.begin().await?).await
        }
        async fn last_byte_in(tx: &crate::Transaction) -> Result<String> {
            let mut rows = tx
                .query("SELECT hex(substr(data,-1)) FROM padding", ())
                .await?;
            Ok(rows.next().await?.unwrap().get(0)?)
        }

        // A cache miss against a temporarily unavailable sparse seed must leave
        // the installed snapshot available to queries hitting its cached ranges.
        let base_path = writer
            .record(base.revision)
            .await?
            .unwrap()
            .path(&writer.prefix);
        let image = writer.store.get(&base_path).await?.bytes().await?;
        writer.store.delete(&base_path).await?;
        assert!(last_byte(&local).await.is_err());
        assert!(local.replica_available());
        assert_eq!(count(&local).await?, 0);
        writer.store.put(&base_path, image.into()).await?;

        let touched = writer
            .execute("UPDATE padding SET data=zeroblob(1245184)", ())
            .await?;
        let change = writer.change_after(replica.position()).await?.unwrap();
        replica.apply_change(change).await?;
        for _ in 0..33 {
            writer.execute("UPDATE counter SET n=n+1", ()).await?;
            let change = writer.change_after(replica.position()).await?.unwrap();
            replica.apply_change(change).await?;
        }
        let position = replica.position().unwrap();
        assert!(replica.history.records().all(|r| r.receipt != touched));
        assert_eq!(last_byte(&local).await?, "00");
        let path = writer
            .record(touched.revision)
            .await?
            .unwrap()
            .path(&writer.prefix);
        let correct = disk.get(&path).await?.bytes().await?;
        let mut damaged = correct.to_vec();
        // Preserve the first range so the schema, counter and HEADs still pass.
        for byte in damaged[crate::patch::RANGE as usize..]
            .iter_mut()
            .step_by(crate::patch::RANGE as usize)
        {
            *byte ^= 1;
        }
        disk.put(&path, damaged.into()).await?;
        assert!(last_byte(&local).await.is_err());
        assert!(!local.replica_available());
        for _ in 0..8 {
            assert!(local.check_replica_storage(position).await.is_err());
            assert!(!local.replica_available());
        }
        disk.put(&path, correct.clone().into()).await?;
        local.check_replica_storage(position).await?;
        assert!(local.replica_available());
        assert_eq!(last_byte(&local).await?, "00");

        // Idle health checks rotate over the compacted index, so deleting the
        // same intermediate payload is detected without a foreground request.
        disk.delete(&path).await?;
        for _ in 0..16 {
            if local.check_replica_storage(position).await.is_err() {
                break;
            }
        }
        assert!(!local.replica_available());
        assert!(local.check_replica_storage(position).await.is_err());
        disk.put(&path, correct.into()).await?;
        local.check_replica_storage(position).await?;
        assert!(local.replica_available());
        // Saturate the bounded failure set while an older transaction is
        // pinned, then overwrite the missing ranges with a new publication.
        let pinned = local.begin().await?;
        disk.delete(&path).await?;
        let checkpoint = replica.history.checkpoint_record().unwrap();
        let sources = crate::patch::Sources::new(
            &local,
            checkpoint,
            checkpoint.ranges.as_ref().unwrap(),
            &replica.history,
        )?;
        let mut failed = 0;
        for index in 0..sources.overlay.len.div_ceil(crate::patch::RANGE) {
            if let Some(source) = sources.extent(&local, index).await?
                && source.receipt == touched
            {
                assert!(local.read_checkpoint_range(index, &source).await.is_err());
                failed += 1;
            }
        }
        assert!(failed > 16);
        assert!(local.check_replica_storage(position).await.is_err());
        writer
            .execute("UPDATE padding SET data=randomblob(1245184)", ())
            .await?;
        let change = writer.change_after(replica.position()).await?.unwrap();
        let partial = replica.apply_change(change).await?;
        // Turso reuses the first allocation while this older extent is on
        // its freelist. The second replacement overwrites that extent too.
        assert!(local.check_replica_storage(partial).await.is_err());
        writer
            .execute("UPDATE padding SET data=randomblob(1245184)", ())
            .await?;
        let change = writer.change_after(replica.position()).await?.unwrap();
        let replacement = replica.apply_change(change).await?;
        let retained: Vec<_> = (0..sources.overlay.len.div_ceil(crate::patch::RANGE))
            .filter(|index| replica.history.range_owner(*index) == Some(touched))
            .collect();
        assert!(
            retained.is_empty(),
            "obsolete extent still live at {retained:?}"
        );
        local
            .check_replica_storage(replacement)
            .await
            .expect("probe latest replacements");
        assert_eq!(last_byte(&local).await?, last_byte(&writer).await?);
        assert!(local.replica_available());
        assert!(last_byte_in(&pinned).await.is_err());
        assert!(local.replica_available());

        // A superseded patch can also still be described by the replay tail.
        let first = writer.execute("UPDATE counter SET n=n+1", ()).await?;
        let change = writer.change_after(replica.position()).await?.unwrap();
        replica.apply_change(change).await?;
        writer.execute("UPDATE counter SET n=n+1", ()).await?;
        let change = writer.change_after(replica.position()).await?.unwrap();
        let current = replica.apply_change(change).await?;
        assert!(replica.history.records().any(|r| r.receipt == first));
        let path = writer
            .record(first.revision)
            .await?
            .unwrap()
            .path(&writer.prefix);
        disk.delete(&path).await?;
        local.check_replica_storage(current).await?;
        assert!(local.replica_available());
        assert_eq!(count(&local).await?, 35);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn indexed_sparse_replica_resumes_after_many_range_updates() -> Result<()> {
        let store = Arc::new(InMemory::new());
        let empty_handle = || {
            Database::new(store.clone(), "notes".into(), [41; 32])
                .with_incremental_writes()
                .with_paged_checkpoints()
        };
        let writer = empty_handle();
        writer
            .execute("CREATE TABLE counter(n INTEGER)", ())
            .await?;
        writer.execute("INSERT INTO counter VALUES (0)", ()).await?;
        writer
            .execute("CREATE TABLE padding(data BLOB)", ())
            .await?;
        writer
            .execute("INSERT INTO padding VALUES (randomblob(262144))", ())
            .await?;
        let mut last = None;
        for _ in 0..36 {
            last = Some(writer.execute("UPDATE counter SET n=n+1", ()).await?);
        }
        let fresh = empty_handle();
        let index = fresh
            .shared_recovery_index()
            .await
            .expect("periodic index published");
        assert!(last.unwrap().revision - index.revision() < 32);
        assert_eq!(count(&fresh).await?, 36);

        let disk = Arc::new(InMemory::new());
        let local = || ReadReplica::on_demand_handle(&fresh, disk.clone());
        let mut replica = ReadReplica::resume_for(&fresh, local()).await?;
        assert_eq!(replica.seed_from(&fresh).await?, last);
        assert!(replica.db.replica_base.get().unwrap().indexed);
        assert_eq!(count(&replica.db).await?, 36);
        let staged = ReplicaBase::root(&replica.db).child("commits");
        assert_eq!(
            disk.list(Some(&staged))
                .try_collect::<Vec<_>>()
                .await?
                .len(),
            2
        );
        drop(replica);
        let resumed = ReadReplica::resume_for(&fresh, local()).await?;
        assert_eq!(resumed.position(), last);
        assert_eq!(count(&resumed.db).await?, 36);

        // Corrupting a disposable shared index falls back to the canonical log.
        store
            .put(
                &fresh.prefix.child("recovery-index-v1"),
                Bytes::from_static(b"torn").into(),
            )
            .await?;
        assert_eq!(count(&empty_handle()).await?, 36);
        Ok(())
    }

    #[tokio::test]
    async fn seed_reaches_a_finite_tip_while_the_writer_keeps_publishing() -> Result<()> {
        use futures_util::FutureExt;
        use object_store::throttle::{ThrottleConfig, ThrottledStore};
        use std::time::Duration;

        let source = authority();
        let first = source
            .execute("CREATE TABLE counter AS SELECT 1 AS n", ())
            .await?;
        let mut record = source.record(first.revision).await?.unwrap();
        let image = record.read_verified(&source).await?;
        let delayed = Database::new(
            Arc::new(ThrottledStore::new(
                source.store.clone(),
                ThrottleConfig {
                    wait_get_per_call: Duration::from_millis(1),
                    ..Default::default()
                },
            )),
            source.prefix.clone(),
            source.key,
        );
        let mut mirror = ReadReplica::open_for(&delayed, Arc::new(InMemory::new())).await?;
        let seeded = {
            let mut future = std::pin::pin!(mirror.seed_from(&delayed));
            loop {
                if let Some(result) = future.as_mut().now_or_never() {
                    break result?.unwrap();
                }
                // A poll can complete at most one delayed GET. Publish another
                // real slot before the next poll, so an open-ended scan could
                // never observe a vacant successor.
                record.receipt = Receipt {
                    revision: record.receipt.revision + 1,
                    id: Uuid::new_v4(),
                };
                assert!(
                    record.receipt.revision < 512,
                    "seed kept chasing the writer"
                );
                source
                    .store
                    .put(&record.path(&source.prefix), image.clone().into())
                    .await?;
                source
                    .store
                    .put(
                        &source.record_path(record.receipt.revision),
                        record.encode()?.into(),
                    )
                    .await?;
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        };
        assert!(seeded.revision < record.receipt.revision);
        assert_eq!(count(mirror.database()).await?, 1);
        let next = source.change_after(Some(seeded)).await?.unwrap();
        assert_eq!(
            mirror.apply_change(next).await?.revision,
            seeded.revision + 1
        );
        Ok(())
    }

    #[tokio::test]
    async fn cold_seed_skips_obsolete_payloads_and_recovers_its_wal_tail() -> Result<()> {
        let source = authority();
        let first = source
            .execute("CREATE TABLE counter AS SELECT 1 AS n", ())
            .await?;
        let checkpoint = source.execute("UPDATE counter SET n=2", ()).await?;
        let source = source.with_incremental_writes();
        let tip = source.execute("UPDATE counter SET n=3", ()).await?;
        assert!(!source.record(tip.revision).await?.unwrap().is_checkpoint());
        // The canonical history stays contiguous, but no copy of the obsolete
        // image exists to download. Only the checkpoint and WAL can restore.
        let obsolete = source
            .record(first.revision)
            .await?
            .unwrap()
            .path(&source.prefix);
        source.store.delete(&obsolete).await?;

        let dir = tempfile::tempdir()?;
        let local = || -> Result<Arc<dyn ObjectStore>> {
            Ok(Arc::new(LocalFileSystem::new_with_prefix(dir.path())?))
        };
        let handle = ReadReplica::local_handle(&source, local()?);
        let mut mirror = ReadReplica::resume_for(&source, handle.clone()).await?;
        // Simulate a worker which missed completion of the marker PUT.
        let mut interrupted = ReadReplica::open_for(&source, local()?).await?;
        assert!(matches!(handle.begin().await, Err(Error::ReplicaWarming)));
        assert_eq!(mirror.seed_from(&source).await?, Some(tip));
        assert_eq!(count(&handle).await?, 3);
        assert!(matches!(
            handle.change_after(None).await,
            Err(Error::Conflict(0))
        ));
        assert_eq!(
            handle
                .change_after(Some(checkpoint))
                .await?
                .unwrap()
                .into_chunks(),
            source
                .change_after(Some(checkpoint))
                .await?
                .unwrap()
                .into_chunks()
        );
        assert!(local()?.head(&obsolete).await.is_err());

        let next = source.execute("UPDATE counter SET n=4", ()).await?;
        assert_eq!(interrupted.seed_from(&source).await?, Some(tip));
        let pinned = handle.begin().await?;
        let change = source.change_after(Some(tip)).await?.unwrap();
        assert_eq!(mirror.apply_change(change).await?, next);
        let mut rows = pinned.query("SELECT n FROM counter", ()).await?;
        assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 3);
        assert_eq!(count(&handle).await?, 4);

        let restarted = ReadReplica::local_handle(&source, local()?);
        assert!(matches!(
            restarted.try_begin().await,
            Err(Error::ReplicaWarming)
        ));
        let wrong = authority();
        assert!(
            ReadReplica::resume_for(&wrong, restarted.clone())
                .await
                .is_err()
        );
        assert!(matches!(
            restarted.begin().await,
            Err(Error::ReplicaWarming)
        ));
        assert_eq!(
            ReadReplica::resume_for(&source, restarted.clone())
                .await?
                .position(),
            Some(next)
        );
        assert_eq!(count(&restarted).await?, 4);

        // A missing slot below the marker tip must never silently truncate
        // this mirror at the older checkpoint.
        local()?
            .delete(&ReplicaBase::slot_path(&handle, tip.revision))
            .await?;
        let damaged = ReadReplica::local_handle(&source, local()?);
        assert!(
            ReadReplica::resume_for(&source, damaged.clone())
                .await
                .is_err()
        );
        assert!(matches!(damaged.begin().await, Err(Error::ReplicaWarming)));
        Ok(())
    }

    #[tokio::test]
    async fn empty_authority_and_invalid_tail_do_not_publish_partial_snapshots() -> Result<()> {
        let source = authority().with_incremental_writes();
        let local = Arc::new(InMemory::new());
        let mut mirror = ReadReplica::open_for(&source, local.clone()).await?;
        assert_eq!(mirror.seed_from(&source).await?, None);
        let reader = mirror.database().clone();
        assert!(matches!(reader.begin().await, Err(Error::ReplicaWarming)));
        source
            .execute("CREATE TABLE counter AS SELECT 1 AS n", ())
            .await?;
        let tip = source.execute("UPDATE counter SET n=2", ()).await?;
        let slot = source.record_path(tip.revision);
        let valid = source.store.get(&slot).await?.bytes().await?;
        let mut broken = Record::decode(&valid, tip.revision)?;
        let Some(crate::storage::Payload::Wal { offset, .. }) = &mut broken.payload else {
            panic!("expected WAL segment");
        };
        *offset = 8;
        source.store.put(&slot, broken.encode()?.into()).await?;
        assert!(matches!(
            mirror.seed_from(&source).await,
            Err(Error::Invalid(_))
        ));
        assert_eq!(mirror.position(), None);
        assert!(matches!(reader.begin().await, Err(Error::ReplicaWarming)));
        assert_eq!(
            ReadReplica::open_for(&source, local.clone())
                .await?
                .position(),
            None
        );
        assert!(
            local
                .head(&ReplicaBase::root(&reader).child("base"))
                .await
                .is_err()
        );
        source.store.put(&slot, valid.into()).await?;
        // An interrupted attempt has staged both payloads without publishing
        // the marker. Damage to one of them can be repaired from the source.
        let checkpoint = source.record(1).await?.unwrap();
        let path = checkpoint.path(&reader.prefix);
        let image = checkpoint.read_verified(&source).await?;
        let damaged_payload = Bytes::from_static(b"damaged local file");
        local.put(&path, damaged_payload.clone().into()).await?;
        let staged_slot = ReplicaBase::slot_path(&reader, tip.revision);
        local
            .put(&staged_slot, Bytes::from_static(b"truncated slot").into())
            .await?;
        source
            .store
            .put(&path, Bytes::from_static(b"damaged upstream file").into())
            .await?;
        assert!(matches!(
            mirror.seed_from(&source).await,
            Err(Error::Invalid(_))
        ));
        assert_eq!(local.get(&path).await?.bytes().await?, damaged_payload);
        assert!(matches!(reader.begin().await, Err(Error::ReplicaWarming)));
        source.store.put(&path, image.clone().into()).await?;
        assert_eq!(mirror.seed_from(&source).await?, Some(tip));
        assert_eq!(
            local.get(&staged_slot).await?.bytes().await?,
            source.record_bytes(tip.revision).await?.unwrap()
        );
        assert_eq!(local.get(&path).await?.bytes().await?, image);
        assert_eq!(count(&reader).await?, 2);
        // A corrupt marker in an otherwise complete directory is a failed
        // restore, rather than permission to serve an empty database.
        let marker = ReplicaBase::root(&reader).child("base");
        let mut bytes = local.get(&marker).await?.bytes().await?.to_vec();
        *bytes.last_mut().unwrap() ^= 1;
        local.put(&marker, bytes.into()).await?;
        let damaged = ReadReplica::local_handle(&source, local);
        assert!(
            ReadReplica::resume_for(&source, damaged.clone())
                .await
                .is_err()
        );
        assert!(matches!(damaged.begin().await, Err(Error::ReplicaWarming)));
        Ok(())
    }
}
