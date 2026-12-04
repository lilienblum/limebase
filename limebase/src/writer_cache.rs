//! A reader can reuse verified immutable SQL payloads stored on disk.
//! The bucket remains the source for commit slots and upload receipts.
use std::sync::{Arc, OnceLock};

use bytes::Bytes;
use object_store::{ObjectStore, ObjectStoreExt, path::Path};
use sha2::{Digest, Sha256};

use crate::{
    Database, Error, Record, ReplicaBase, Result,
    patch::SourceRange,
    replica_seed::{cached_range, range_cache_key},
};

#[derive(Clone)]
pub(crate) struct WriterCache {
    pub(super) bucket: Arc<dyn ObjectStore>,
    pub(super) disk: Arc<dyn ObjectStore>,
    pub(super) seed: Arc<OnceLock<ReplicaBase>>,
    // A fixed member restores whole objects on its journal disk while archive
    // SQL can already be faulting ranges into the separate disposable cache.
    pub(crate) restored: Option<Arc<RestoredImages>>,
}

pub(crate) struct RestoredImages {
    pub(crate) store: Arc<dyn ObjectStore>,
    pub(crate) range_added: tokio::sync::Notify,
}

impl SourceRange {
    pub(crate) fn inline_slice(&self, payload: &Bytes) -> Result<Bytes> {
        if self.offset > self.end || self.end > payload.len() as u64 {
            return Err(Error::Invalid("invalid inline patch range".into()));
        }
        let bytes = payload.slice(self.offset as usize..self.end as usize);
        self.verify_bytes(bytes)
    }

    pub(crate) fn verify_bytes(&self, bytes: Bytes) -> Result<Bytes> {
        if !self.verifies(&bytes) {
            return Err(Error::Invalid(format!(
                "checkpoint range checksum mismatch at byte {}",
                self.offset
            )));
        }
        Ok(bytes)
    }

    pub(crate) async fn read_verified_from(
        &self,
        db: &Database,
        store: &dyn ObjectStore,
        seed_slot: bool,
    ) -> Result<Bytes> {
        if !self.inline {
            let bytes = store
                .get_range(&self.path(&db.prefix), self.offset..self.end)
                .await?;
            return self.verify_bytes(bytes);
        }
        let revision = self.receipt.revision;
        let slot = if seed_slot {
            store
                .get(&ReplicaBase::slot_path(db, revision))
                .await?
                .bytes()
                .await?
        } else {
            db.canonical_group(store, revision)
                .await?
                .ok_or_else(|| {
                    Error::Invalid(format!("missing inline patch at revision {revision}"))
                })?
                .member(revision)?
                .clone()
        };
        let record = Record::decode(&slot, revision)?;
        let payload = record
            .inline_payload()
            .filter(|_| record.receipt == self.receipt)
            .ok_or_else(|| Error::Invalid("inline patch disagrees with its slot".into()))?;
        self.inline_slice(payload)
    }
}

impl WriterCache {
    #[cfg(all(test, feature = "cluster", not(target_arch = "wasm32")))]
    pub(crate) fn use_restored_images(&mut self, store: Arc<dyn ObjectStore>) {
        self.restored = Some(Arc::new(RestoredImages {
            store,
            range_added: Default::default(),
        }));
    }

    pub(crate) async fn cache_range(&self, key: &Path, bytes: Bytes) {
        if self.disk.put(key, bytes.into()).await.is_ok()
            && let Some(restored) = &self.restored
        {
            restored.range_added.notify_one();
        }
    }

    fn seed_key(&self, prefix: &Path, source: &SourceRange) -> Option<Path> {
        self.seed
            .get()
            .filter(|seed| seed.is_sparse() && seed.contains(source.receipt.revision))
            .map(|_| range_cache_key(prefix, source))
    }
}

impl Database {
    /// Use this authority's on-demand replica as a verified local cache for SQL.
    /// An unavailable or damaged local copy falls back to authoritative storage.
    /// Mirrors installed after this call also become visible to the returned handle.
    pub fn with_replica_cache(mut self, replica: &Database) -> Result<Self> {
        if self.read_only
            || !replica.read_only
            || replica.prefix != self.prefix
            || replica.key != self.key
            || !replica
                .replica_source
                .as_ref()
                .is_some_and(|store| Arc::ptr_eq(store, &self.store))
            || replica.shares_store_with(&self)
        {
            return Err(Error::Invalid(
                "expected this authority's on-demand replica".into(),
            ));
        }
        self.writer_cache = Some(Arc::new(WriterCache {
            bucket: self.store.clone(),
            disk: replica.store.clone(),
            seed: replica.replica_base.clone(),
            restored: None,
        }));
        Ok(self)
    }

    /// Read-only SQL handles for the local replica log and the authoritative log,
    /// respectively. Both verify and cache payloads on the same replica disk.
    /// The original replica handle remains independent for disk health checks.
    pub fn replica_readers(&self, replica: &Database) -> Result<(Self, Self)> {
        let mut bucket = self.clone().with_replica_cache(replica)?;
        bucket.read_only = true;
        let mut local = replica.clone();
        local.writer_cache = bucket.writer_cache.clone();
        Ok((local, bucket))
    }

    /// Pin the last verified bucket-backed read snapshot during a storage outage.
    /// Each page still has to match the immutable source named by that snapshot.
    pub fn cached_replica_snapshot(&self, minimum: u64) -> Option<Self> {
        if !self.read_only || self.writer_cache.is_none() || self.replica_ready.is_some() {
            return None;
        }
        let history = self.read_cache.lock().unwrap();
        if history.revision() < minimum.max(1) {
            return None;
        }
        let mut snapshot = self.clone();
        snapshot.pinned_history = Some(Arc::new(history.clone()));
        Some(snapshot)
    }

    pub(crate) async fn read_payload_range(&self, source: &SourceRange) -> Result<Bytes> {
        let cache = self.writer_cache.as_ref();
        let sparse = cache.and_then(|c| c.seed_key(&self.prefix, source));
        let range_key = sparse.clone().or_else(|| {
            (cache.is_some() && self.read_only).then(|| range_cache_key(&self.prefix, source))
        });
        if let Some(cache) = cache {
            if !source.patch
                && let Some(restored) = &cache.restored
                && let Ok(bytes) = source
                    .read_verified_from(self, restored.store.as_ref(), false)
                    .await
            {
                return Ok(bytes);
            }
            let seed_slot = cache
                .seed
                .get()
                .is_some_and(|base| base.staged_slot(source.receipt));
            if (sparse.is_none() || source.inline && seed_slot)
                && let Ok(bytes) = source
                    .read_verified_from(self, cache.disk.as_ref(), seed_slot)
                    .await
            {
                return Ok(bytes);
            }
            if let Some(key) = &range_key
                && let Ok(Some(bytes)) = cached_range(cache.disk.as_ref(), key, source).await
            {
                return Ok(bytes);
            }
        }
        let store = cache.map_or(&self.store, |c| &c.bucket);
        let seed_slot = cache.is_none()
            && self
                .replica_base
                .get()
                .is_some_and(|base| base.staged_slot(source.receipt));
        let bytes = source
            .read_verified_from(self, store.as_ref(), seed_slot)
            .await?;
        if let (Some(cache), Some(key)) = (cache, range_key) {
            // Share verified ranges with subsequent reads and background seeding.
            cache.cache_range(&key, bytes.clone()).await;
        }
        Ok(bytes)
    }

    // Checkpoints can be verified using their whole-object digest.
    // Only SQL restoration uses this path. Reconciliation of a lost PUT reply
    // must always read the object from the authoritative store.
    pub(crate) async fn read_snapshot_payload(&self, record: &Record) -> Result<Bytes> {
        if let Some(payload) = record.inline_payload() {
            return Ok(payload.clone());
        }
        let Some(cache) = &self.writer_cache else {
            return record.read_verified(self).await;
        };
        let path = record.path(&self.prefix);
        if let Some(restored) = &cache.restored
            && let Ok(object) = restored.store.get(&path).await
            && let Ok(bytes) = object.bytes().await
            && Sha256::digest(&bytes)[..] == record.sha256
        {
            return Ok(bytes);
        }
        if let Ok(local) = cache.disk.get(&path).await
            && let Ok(bytes) = local.bytes().await
            && Sha256::digest(&bytes)[..] == record.sha256
        {
            return Ok(bytes);
        }
        let bytes = record
            .read_verified_from(cache.bucket.as_ref(), &self.prefix)
            .await?;
        if self.read_only {
            // Verify the whole object before trusting a cached checkpoint.
            let _ = cache.disk.put(&path, bytes.clone().into()).await;
        }
        Ok(bytes)
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;
    use crate::{ReadReplica, patch::CHECKPOINT_RANGE};
    use object_store::memory::InMemory;

    async fn tail(db: &Database) -> Result<String> {
        let tx = db.begin().await?;
        let mut rows = tx
            .query("SELECT hex(substr(data, -8)) FROM archive", ())
            .await?;
        Ok(rows.next().await?.unwrap().get(0)?)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn bucket_reader_caches_only_requested_ranges_before_a_seed_exists() -> Result<()> {
        use futures_util::StreamExt;
        let disk = Arc::new(InMemory::new());
        let db = Database::new(Arc::new(InMemory::new()), "notes".into(), [9; 32])
            .with_read_cache_bytes(0)
            .with_paged_checkpoints();
        let tx = db.begin().await?;
        tx.execute("CREATE TABLE items(id INTEGER PRIMARY KEY, body BLOB)", ())
            .await?;
        tx.execute("WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<512) INSERT INTO items SELECT i, zeroblob(4000) FROM n", ()).await?;
        let receipt = tx.commit().await?;
        let local = ReadReplica::on_demand_handle(&db, disk.clone());
        let (_, reader) = db.replica_readers(&local)?;
        let query = async |id: i64| -> Result<i64> {
            let tx = reader.begin().await?;
            let mut rows = tx
                .query("SELECT length(body) FROM items WHERE id=?1", [id])
                .await?;
            Ok(rows.next().await?.unwrap().get(0)?)
        };
        assert_eq!(query(1).await?, 4000);
        let record = db.record(receipt.revision).await?.unwrap();
        let total = record
            .ranges
            .as_ref()
            .unwrap()
            .len
            .div_ceil(CHECKPOINT_RANGE);
        let cached = disk
            .list(Some(&db.prefix.clone().join("replica-ranges-v1")))
            .count()
            .await as u64;
        assert!(cached > 0 && cached < total);
        db.store.delete(&record.path(&db.prefix)).await?;
        assert_eq!(query(1).await?, 4000);
        assert!(query(512).await.is_err());
        assert!(!local.replica_available());
        assert!(reader.execute("DELETE FROM items", ()).await.is_err());
        assert!(db.receipt_at(receipt.revision + 1).await?.is_none());
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn writer_reuses_verified_seed_and_streamed_ranges() -> Result<()> {
        let disk = Arc::new(InMemory::new());
        let db = Database::new(Arc::new(InMemory::new()), "test".into(), [5; 32])
            .with_read_cache_bytes(0)
            .with_paged_checkpoints();
        let base = db
            .execute(
                "CREATE TABLE archive AS SELECT randomblob(262144) AS data",
                (),
            )
            .await?;
        let local = ReadReplica::on_demand_handle(&db, disk.clone());
        let writer = db.clone().with_replica_cache(&local)?;
        let mut replica = ReadReplica::resume_for(&db, local.clone()).await?;
        replica.seed_from(&db).await?;
        let initial = tail(&local).await?;
        let record = db.record(base.revision).await?.unwrap();
        let path = record.path(&db.prefix);
        let image = record.read_verified(&db).await?;
        db.store.delete(&path).await?;
        assert_eq!(tail(&writer).await?, initial);
        // Lost-upload reconciliation must still see the missing remote object.
        assert!(record.read_verified(&writer).await.is_err());
        db.store.put(&path, image.clone().into()).await?;

        // The authority repairs a corrupt seed range for subsequent readers.
        let header = db
            .prefix
            .clone()
            .join("replica-ranges-v1")
            .join(base.id.to_string())
            .join("0");
        disk.put(&header, vec![7; CHECKPOINT_RANGE as usize].into())
            .await?;
        assert_eq!(tail(&writer).await?, initial);
        assert_eq!(
            disk.get(&header).await?.bytes().await?,
            image.slice(..CHECKPOINT_RANGE as usize)
        );

        let revision = writer
            .execute("UPDATE archive SET data=zeroblob(262144)", ())
            .await?;
        let patch = db.record(revision.revision).await?.unwrap();
        assert!(patch.is_patch());
        let path = patch.path(&db.prefix);
        let expected = patch.read_verified(&db).await?;
        // A primary can read through the bucket while replication catches up.
        assert_eq!(tail(&writer).await?, "0000000000000000");
        let change = db.change_after(replica.position()).await?.unwrap();
        replica.apply_change(change).await?;
        db.store.delete(&path).await?;
        assert_eq!(tail(&writer).await?, "0000000000000000");
        assert!(patch.read_verified(&writer).await.is_err());
        db.store.put(&path, expected.clone().into()).await?;
        disk.put(&path, vec![1; expected.len()].into()).await?;
        assert_eq!(tail(&writer).await?, "0000000000000000");
        // A live object is owned by replication, including its integrity
        // checks. The writer never builds another per-range copy for it.
        use futures_util::StreamExt;
        assert_eq!(
            disk.list(Some(
                &db.prefix
                    .clone()
                    .join("replica-ranges-v1")
                    .join(revision.id.to_string())
            ))
            .count()
            .await,
            0
        );
        Ok(())
    }
}
