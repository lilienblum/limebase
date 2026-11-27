//! Warm an installed sparse seed without acquiring replication or SQL admission.
use crate::{
    Database, Error, Receipt, Result,
    patch::{RANGE, SourceRange, Sources},
    replica_seed::{cached_range, range_cache_key},
};
use std::time::Duration;
use tokio::time::timeout;

// One background request can occupy the bucket while foreground SQL starts.
// Bound both its response size and the number of local probes per turn.
const BATCH_RANGES: u64 = 16;
const BATCH_TIMEOUT: Duration = Duration::from_secs(60);

fn stalled(_: tokio::time::error::Elapsed) -> Error {
    std::io::Error::new(std::io::ErrorKind::TimedOut, "replica warmup stalled").into()
}

/// Progress through the sparse portion of a cluster member's local database.
/// A waiting scan keeps the replica handle, checkpoint receipt and range cursor.
pub struct ReplicaWarmup {
    db: Database,
    checkpoint: Option<Receipt>,
    next: u64,
}

impl ReplicaWarmup {
    /// Bind progress to this particular local replica cache, including when
    /// multiple replicas have the same durable checkpoint in different stores.
    pub fn new(db: &Database) -> Self {
        Self {
            db: db.clone(),
            checkpoint: None,
            next: 0,
        }
    }

    /// Warm the installed sparse checkpoint into the local cache. Call after
    /// the local snapshot is ready; newer streamed commits are already on disk.
    /// Work advances one verified batch at a time. On error, call again with
    /// the same cursor for this local replica. After restart, a fresh cursor
    /// reuses verified disk data.
    pub async fn download(&mut self) -> Result<()> {
        self.download_with_timeout(BATCH_TIMEOUT).await
    }

    async fn download_with_timeout(&mut self, batch_timeout: Duration) -> Result<()> {
        let Some(mut plan) = WarmPlan::new(&self.db).await? else {
            return Ok(());
        };
        if self.checkpoint == Some(plan.checkpoint) {
            plan.next = self.next.min(plan.sources.overlay.len.div_ceil(RANGE));
        }
        self.checkpoint = Some(plan.checkpoint);
        self.next = plan.next;
        loop {
            let complete = timeout(batch_timeout, plan.warm_next_batch())
                .await
                .map_err(stalled)??;
            self.next = plan.next;
            if complete {
                return Ok(());
            }
            tokio::task::yield_now().await;
        }
    }
}

struct WarmPlan {
    db: Database,
    sources: Sources,
    checkpoint: Receipt,
    revision: u64,
    next: u64,
}

impl WarmPlan {
    async fn new(db: &Database) -> Result<Option<Self>> {
        let Some(base) = db.replica_base.get().filter(|base| base.is_sparse()) else {
            return Ok(None);
        };
        // Read the installed metadata from the local store when the SQL cursor
        // is empty. Long, valid legacy WAL chains are deliberately not memoized.
        let missing = db.read_cache.lock().unwrap().checkpoint_record().is_none();
        let recovered = if missing {
            let (_, history) = timeout(BATCH_TIMEOUT, db.scan_history(&db.read_cache))
                .await
                .map_err(stalled)??;
            Some(history)
        } else {
            None
        };
        let base_checkpoint = base.checkpoint;
        let db = db.clone();
        // Decoding and authenticating the captured map can take time. Keep it
        // off the async executor and outside the shared foreground history lock.
        tokio::task::spawn_blocking(move || {
            let history = recovered.unwrap_or_else(|| db.read_cache.lock().unwrap().clone());
            let checkpoint = history.checkpoint_record().ok_or_else(|| {
                Error::Invalid("missing installed sparse replica checkpoint".into())
            })?;
            if checkpoint.receipt != base_checkpoint {
                return Ok(None);
            }
            let map = checkpoint
                .ranges
                .as_ref()
                .ok_or_else(|| Error::Invalid("missing sparse replica range map".into()))?;
            Ok(Some(WarmPlan {
                sources: Sources::new(&db, checkpoint, map, &history)?,
                db,
                checkpoint: checkpoint.receipt,
                revision: history.revision(),
                next: 0,
            }))
        })
        .await
        .map_err(std::io::Error::other)?
    }

    /// Install up to 1 MiB of missing, verified local ranges with at most one
    /// remote GET. Returns true when finished. Cancellation or a failed batch
    /// can be retried, including after process restart, using the on-disk cache.
    async fn warm_next_batch(&mut self) -> Result<bool> {
        let total = self.sources.overlay.len.div_ceil(RANGE);
        let end = total.min(self.next + BATCH_RANGES);
        let base = self.db.replica_base.get().expect("installed sparse seed");
        let mut next = self.next;
        let mut missing: Vec<SourceRange> = Vec::new();
        for index in self.next..end {
            // Never hold the foreground history mutex across index-block I/O.
            let candidate = self.sources.extent(&self.db, index).await?;
            let candidate = {
                let current = self.db.read_cache.lock().unwrap();
                let newer = (current.revision() > self.revision).then_some(&*current);
                if newer.is_some_and(|h| h.checkpoint_receipt() != Some(self.checkpoint)) {
                    return Ok(true);
                }
                candidate.filter(|s| {
                    base.contains(s.receipt.revision)
                        && newer.is_none_or(|h| h.range_may_belong_to(index, s.receipt))
                })
            };
            if let Some(source) = candidate {
                if let Some(last) = missing.last()
                    && (source.receipt != last.receipt || source.offset != last.end)
                {
                    break;
                }
                let key = range_cache_key(&self.db.prefix, &source);
                if cached_range(self.db.store.as_ref(), &key, &source)
                    .await?
                    .is_none()
                {
                    missing.push(source);
                }
            }
            next += 1;
        }
        if let (Some(first), Some(last)) = (missing.first(), missing.last()) {
            let store =
                self.db.replica_source.as_ref().ok_or_else(|| {
                    Error::Invalid("sparse replica requires its authority".into())
                })?;
            let start = first.offset;
            let bytes = store
                .get_range(&first.path(&self.db.prefix), start..last.end)
                .await?;
            if bytes.len() as u64 != last.end - start {
                return Err(Error::Invalid(
                    "incomplete background checkpoint range".into(),
                ));
            }
            for source in missing {
                let slice =
                    bytes.slice((source.offset - start) as usize..(source.end - start) as usize);
                if !source.verifies(&slice) {
                    return Err(Error::Invalid(format!(
                        "checkpoint range checksum mismatch at byte {}",
                        source.offset
                    )));
                }
                let key = range_cache_key(&self.db.prefix, &source);
                self.db.store.put(&key, slice.into()).await?;
            }
        }
        self.next = next;
        Ok(next == total)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ReadReplica;
    use bytes::Bytes;
    use object_store::{ObjectStore, memory::InMemory};
    use std::sync::Arc;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn installed_long_wal_seed_warms_without_an_in_memory_history() -> Result<()> {
        use crate::{Payload, Record, Uuid};
        use object_store::throttle::{ThrottleConfig, ThrottledStore};
        use sha2::{Digest, Sha256};
        let bucket = Arc::new(ThrottledStore::new(
            InMemory::new(),
            ThrottleConfig::default(),
        ));
        let db = Database::new(bucket.clone(), "main".into(), [5; 32]);
        let writer = db
            .clone()
            .with_paged_checkpoints()
            .with_incremental_writes();
        let tx = writer.begin().await?;
        tx.execute("CREATE TABLE counter(n)", ()).await?;
        tx.execute("INSERT INTO counter VALUES(0)", ()).await?;
        tx.execute(
            "CREATE TABLE notes AS SELECT randomblob(524288) AS body",
            (),
        )
        .await?;
        let base = tx.commit().await?;
        // Construct a valid legacy tail one transaction per published slot.
        // Current writers choose a new checkpoint after 15 WAL segments, but
        // readers support longer tails and deliberately omit them from RAM.
        let legacy = db.begin().await?;
        let mut parent = base;
        let mut offset = 0;
        for n in 1..=16 {
            if n > 1 {
                legacy.connection.execute("BEGIN", ()).await?;
            }
            legacy.execute("UPDATE counter SET n=n+1", ()).await?;
            legacy.connection.execute("COMMIT", ()).await?;
            let segment = legacy.image.wal_bytes()?.split_off(offset);
            let record = Record {
                format: 2,
                epoch: None,
                cluster_epoch: None,
                ranges: None,
                receipt: Receipt {
                    revision: parent.revision + 1,
                    id: Uuid::new_v4(),
                },
                payload: Some(Payload::Wal {
                    parent,
                    offset: offset as u64,
                }),
                sha256: Sha256::digest(&segment).into(),
            };
            offset += segment.len();
            db.store
                .put(&record.path(&db.prefix), segment.into())
                .await?;
            db.store
                .put(
                    &db.record_path(record.receipt.revision),
                    record.encode()?.into(),
                )
                .await?;
            parent = record.receipt;
        }
        drop(legacy);

        let local = ReadReplica::on_demand_handle(&writer, Arc::new(InMemory::new()));
        let mut replica = ReadReplica::resume_for(&writer, local.clone()).await?;
        assert_eq!(replica.seed_from(&writer).await?, Some(parent));
        assert!(local.replica_available());
        assert!(
            local
                .read_cache
                .lock()
                .unwrap()
                .checkpoint_receipt()
                .is_none()
        );
        let mut warming = ReplicaWarmup::new(&local);
        bucket.config_mut(|config| config.wait_get_per_call = Duration::from_secs(120));
        assert!(
            matches!(warming.download_with_timeout(Duration::from_millis(40)).await,
            Err(Error::Io(err)) if err.kind() == std::io::ErrorKind::TimedOut)
        );
        assert!(local.replica_available());
        bucket.config_mut(|config| config.wait_get_per_call = Duration::ZERO);
        warming.download().await?;
        let image = db.record(base.revision).await?.unwrap().path(&db.prefix);
        db.store.delete(&image).await?;
        let tx = local.begin().await?;
        let mut rows = tx
            .query("SELECT n,length(hex(body)) FROM counter,notes", ())
            .await?;
        let row = rows.next().await?.unwrap();
        assert_eq!(row.get::<i64>(0)?, 16);
        assert_eq!(row.get::<i64>(1)?, 1048576);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn unreadable_and_unwritable_sparse_cache_allows_verified_foreground_reads() -> Result<()>
    {
        let bucket = Arc::new(InMemory::new());
        let writer =
            Database::new(bucket.clone(), "notes".into(), [1; 32]).with_paged_checkpoints();
        let receipt = writer
            .execute(
                "CREATE TABLE notes AS SELECT randomblob(262144) AS body",
                (),
            )
            .await?;
        let temp = tempfile::tempdir()?;
        let disk = Arc::new(object_store::local::LocalFileSystem::new_with_prefix(
            temp.path(),
        )?);
        let local = ReadReplica::on_demand_handle(&writer, disk.clone());
        let mut replica = ReadReplica::resume_for(&writer, local.clone()).await?;
        replica.seed_from(&writer).await?;
        let mut warm = ReplicaWarmup::new(&local);

        // Block just the optional range directory. The durable seed marker
        // and commit records remain installed and readable throughout.
        let cache = temp.path().join("notes/replica-ranges-v1");
        let saved = temp.path().join("saved-cache");
        std::fs::rename(&cache, &saved)?;
        std::fs::write(&cache, b"cannot open children")?;
        let key = range_cache_key(
            &writer.prefix,
            &WarmPlan::new(&local)
                .await?
                .unwrap()
                .sources
                .extent(&local, 0)
                .await?
                .unwrap(),
        );
        assert!(disk.get(&key).await.is_err());
        assert!(
            disk.put(&key, Bytes::from_static(b"probe").into())
                .await
                .is_err()
        );
        assert!(warm.download().await.is_err());
        assert!(local.replica_available());

        let read = async || -> Result<i64> {
            let tx = local.begin().await?;
            let mut rows = tx.query("SELECT length(hex(body)) FROM notes", ()).await?;
            Ok(rows.next().await?.unwrap().get(0)?)
        };
        assert_eq!(read().await?, 524288);
        // When the fallback itself is damaged, its bytes cannot reach SQL.
        let payload = writer
            .record(receipt.revision)
            .await?
            .unwrap()
            .path(&writer.prefix);
        let valid = bucket.get(&payload).await?.bytes().await?;
        let mut damaged = valid.to_vec();
        damaged[0] ^= 1;
        bucket.put(&payload, damaged.into()).await?;
        assert!(read().await.is_err());
        bucket.put(&payload, valid.into()).await?;
        std::fs::remove_file(&cache)?;
        std::fs::rename(saved, cache)?;
        warm.download().await?;
        bucket.delete(&payload).await?;
        assert_eq!(read().await?, 524288);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn streamed_checkpoint_supersedes_an_unfinished_sparse_download() -> Result<()> {
        let bucket = Arc::new(InMemory::new());
        let db = Database::new(bucket.clone(), "main".into(), [2; 32]);
        let writer = db.clone().with_paged_checkpoints();
        let first = writer
            .execute(
                "CREATE TABLE records AS SELECT randomblob(2097152) AS body",
                (),
            )
            .await?;
        let old = writer
            .record(first.revision)
            .await?
            .unwrap()
            .path(&writer.prefix);
        let local = ReadReplica::on_demand_handle(&writer, Arc::new(InMemory::new()));
        let mut replica = ReadReplica::resume_for(&writer, local.clone()).await?;
        replica.seed_from(&writer).await?;
        let mut warm = WarmPlan::new(&local).await?.unwrap();
        assert!(!warm.warm_next_batch().await?);

        // A writer using full checkpoints replaces every prior sparse range.
        db.promote(None).await?;
        let change = db.change_after(replica.position()).await?.unwrap();
        replica.apply_change(change).await?;
        bucket.delete(&old).await?;
        assert!(warm.warm_next_batch().await?);
        assert!(WarmPlan::new(&local).await?.is_none());
        let read = local.begin().await?;
        let mut rows = read
            .query("SELECT length(hex(body)) FROM records", ())
            .await?;
        assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 2 * 2097152);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn warmup_repairs_damage_and_resumes_without_refetching_verified_ranges() -> Result<()> {
        let bucket = Arc::new(InMemory::new());
        let writer = Database::new(bucket.clone(), "main".into(), [3; 32])
            .with_paged_checkpoints()
            .with_incremental_writes();
        let tx = writer.begin().await?;
        tx.execute(
            "CREATE TABLE records(id INTEGER PRIMARY KEY, body BLOB)",
            (),
        )
        .await?;
        tx.execute("INSERT INTO records VALUES(1,randomblob(4194304))", ())
            .await?;
        tx.execute("CREATE TABLE meta(n)", ()).await?;
        tx.execute("INSERT INTO meta VALUES(1)", ()).await?;
        let base = tx.commit().await?;
        writer.execute("UPDATE meta SET n=2", ()).await?;
        let disk = Arc::new(InMemory::new());
        let local = || ReadReplica::on_demand_handle(&writer, disk.clone());
        let mut replica = ReadReplica::resume_for(&writer, local()).await?;
        assert!(WarmPlan::new(replica.database()).await?.is_none());
        replica.seed_from(&writer).await?;
        let mut warm = WarmPlan::new(replica.database()).await?.unwrap();
        // An indexed seed can have most of its live bytes in the base and its
        // schema or last page in patches. Warm only sources at the live tip.
        assert!(!warm.warm_next_batch().await?);
        let mut source = None;
        for i in 2 * BATCH_RANGES..warm.sources.overlay.len.div_ceil(RANGE) {
            if let Some(extent) = warm.sources.extent(&warm.db, i).await?
                && extent.receipt == base
                && extent.visible == RANGE
            {
                source = Some(extent);
                break;
            }
        }
        let source = source.unwrap();
        let saved_key = range_cache_key(&writer.prefix, &source);
        let saved_offset = source.offset;
        let base_path = source.path(&writer.prefix);
        while disk.head(&saved_key).await.is_err() {
            assert!(!warm.warm_next_batch().await?);
        }
        let image = bucket.get(&base_path).await?.bytes().await?;
        drop(warm);
        drop(replica);

        let resumed = ReadReplica::resume_for(&writer, local()).await?;
        // A restart would fail if it tried to redownload this already valid
        // range. The missing remainder is still available in the same object.
        let mut changed = image.to_vec();
        changed[saved_offset as usize] ^= 1;
        bucket.put(&base_path, changed.into()).await?;
        ReplicaWarmup::new(resumed.database()).download().await?;
        let mut warm = ReplicaWarmup::new(resumed.database());
        disk.put(&saved_key, Bytes::from_static(b"damaged").into())
            .await?;
        assert!(matches!(warm.download().await,
            Err(Error::Invalid(why)) if why.contains("checksum")));
        assert!(
            warm.next >= BATCH_RANGES,
            "retry lost completed batch progress"
        );
        assert!(resumed.database().replica_available());
        bucket.put(&base_path, image.into()).await?;
        warm.download().await?;
        // Retain only local bytes. The whole seeded snapshot, including the
        // overlay, should serve SQL and pass another background scan.
        for record in resumed.history.records() {
            bucket.delete(&record.path(&writer.prefix)).await?;
        }
        ReplicaWarmup::new(resumed.database()).download().await?;
        let tx = resumed.database().begin().await?;
        let mut rows = tx
            .query("SELECT n, length(hex(body)) FROM meta, records", ())
            .await?;
        let row = rows.next().await?.unwrap();
        assert_eq!(row.get::<i64>(0)?, 2);
        assert_eq!(row.get::<i64>(1)?, 2 * 4194304);
        Ok(())
    }
}
