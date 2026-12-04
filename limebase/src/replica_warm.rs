//! Warm an installed sparse seed without acquiring replication or SQL admission.
use crate::{
    Database, Error, Receipt, Result,
    patch::{RANGE, SourceRange, Sources},
    replica_seed::{cached_range, range_cache_key},
};
use object_store::ObjectStoreExt;
use std::time::Duration;
use tokio::time::timeout;

// One background request can occupy the bucket while foreground SQL starts.
// Bound both its response size and the number of local probes per turn.
const BATCH_RANGES: u64 = (1024 * 1024) / RANGE;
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
        // is empty.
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
        let mut checked_checkpoint = None;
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
                if source.inline {
                    if !missing.is_empty() {
                        break;
                    }
                    let key = range_cache_key(&self.db.prefix, &source);
                    let disk = self.db.store.as_ref();
                    if cached_range(disk, &key, &source).await?.is_none()
                        && !(base.staged_slot(source.receipt)
                            && source
                                .read_verified_from(&self.db, disk, true)
                                .await
                                .is_ok())
                    {
                        // Warmup may declare this page complete only after a
                        // verified copy has reached disk.
                        let bucket = self.db.replica_source.as_ref().ok_or_else(|| {
                            Error::Invalid("sparse replica requires its authority".into())
                        })?;
                        let bytes = source
                            .read_verified_from(&self.db, bucket.as_ref(), false)
                            .await?;
                        disk.put(&key, bytes.into()).await?;
                    }
                    self.next = index + 1;
                    return Ok(self.next == total);
                }
                // Sibling pages share one authenticated checkpoint block and
                // one disk cache entry. Probe it at most once in this batch.
                if !source.patch && checked_checkpoint == Some(source.offset) {
                    next += 1;
                    continue;
                }
                if !source.patch {
                    checked_checkpoint = Some(source.offset);
                }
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
mod tests;
