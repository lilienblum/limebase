//! Track replica availability and verify local storage after read failures.

use std::sync::{
    Mutex,
    atomic::{AtomicBool, AtomicU64, Ordering},
};

use bytes::Bytes;
use object_store::ObjectStore;

use crate::{Database, Error, History, Receipt, Record, Result, storage::Payload};

/// Private to one contiguous batch. The SQL verifier can read the incoming
/// inline pages before publication. Ordinary queries and disk audits cannot.
pub(crate) struct VerificationGroup {
    patches: Vec<(Receipt, Bytes)>,
    schema_pages: AtomicU64,
}

impl VerificationGroup {
    pub(super) fn new(patches: Vec<(Receipt, Bytes)>) -> Self {
        Self {
            patches,
            schema_pages: AtomicU64::new(0),
        }
    }

    pub(crate) fn inline_payload(&self, receipt: Receipt) -> Option<&Bytes> {
        self.patches
            .iter()
            .find(|(r, _)| *r == receipt)
            .map(|(_, bytes)| bytes)
    }

    // Fold page numbers into 64 bits. A collision only causes another SQL check.
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) fn observe_read(&self, offset: u64, length: usize) {
        if length == 0 {
            return;
        }
        let first = offset / crate::patch::RANGE;
        let last = offset.saturating_add(length as u64 - 1) / crate::patch::RANGE;
        let mut pages = 0;
        for page in first..=last.min(first + 63) {
            pages |= 1 << (page % 64);
        }
        self.schema_pages.fetch_or(pages, Ordering::Relaxed);
    }

    pub(super) async fn verify_snapshot(
        &self,
        db: &Database,
        candidate: &mut History,
        previous_len: Option<u64>,
    ) -> Result<Option<u64>> {
        let record = candidate.last().expect("appended a revision");
        let len = match &record.payload {
            Payload::Patch(patch) => {
                let pages = self.schema_pages.load(Ordering::Relaxed);
                if pages != 0
                    && previous_len == Some(patch.len)
                    && patch.preserved == patch.len
                    && patch
                        .indices
                        .iter()
                        .all(|index| pages & (1 << (index % 64)) == 0)
                {
                    // The file length and every byte read by the last SQL probe
                    // are unchanged. This successor still needs its own valid manifest.
                    patch.verify(db, record)?;
                    return Ok(Some(patch.len));
                }
                Some(patch.len)
            }
            Payload::Checkpoint => None,
        };
        self.schema_pages.store(0, Ordering::Relaxed);
        db.verify_replica_snapshot(candidate).await?;
        Ok(len)
    }
}

const MAX_FAILED_RANGES: usize = 16;

#[derive(Clone, Default)]
struct Failures {
    generation: u64,
    metadata: bool,
    ranges: Vec<u64>,
    // Bound memory if readers encounter many damaged ranges before a probe.
    audit_all_ranges: bool,
}

impl Failures {
    fn is_empty(&self) -> bool {
        !self.metadata && self.ranges.is_empty() && !self.audit_all_ranges
    }
}

#[derive(Default)]
pub(crate) struct ReplicaReadiness {
    pub(crate) installed: AtomicBool,
    // A fenced restore can abandon commits that had reached this disk.
    pub(crate) history_unverified: AtomicBool,
    next_probe: AtomicU64,
    failures: Mutex<Failures>,
}

impl ReplicaReadiness {
    pub(crate) fn record_failure(&self) {
        let mut failures = self.failures.lock().unwrap();
        failures.generation += 1;
        failures.metadata = true;
    }

    pub(crate) fn record_range_failure(&self, range: u64) {
        let mut failures = self.failures.lock().unwrap();
        failures.generation += 1;
        if failures.ranges.contains(&range) {
            return;
        }
        if failures.ranges.len() < MAX_FAILED_RANGES {
            failures.ranges.push(range);
        } else {
            failures.audit_all_ranges = true;
        }
    }
}

impl Database {
    /// Whether a cluster replica has an installed snapshot and its local store
    /// has passed verification since its most recent read failure.
    pub fn replica_available(&self) -> bool {
        self.replica_ready.as_ref().is_some_and(|ready| {
            !ready.history_unverified.load(Ordering::Acquire)
                && ready.installed.load(Ordering::Acquire)
                && ready.failures.lock().unwrap().is_empty()
        })
    }

    pub(crate) fn pending_replica_history(&self) -> bool {
        self.replica_ready
            .as_ref()
            .is_some_and(|ready| ready.history_unverified.load(Ordering::Acquire))
    }

    /// Check the local files required by the published snapshot. Healthy
    /// probes check local metadata and rotate across compacted patch ranges.
    /// A reported failure must pass verification before readiness is restored.
    pub async fn check_replica_storage(&self, position: Receipt) -> Result<()> {
        let ready = self.replica_ready.as_ref().ok_or(Error::ReplicaWarming)?;
        #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
        let _opening = self.pin_snapshot_open().await?;
        let mut failures = ready.failures.lock().unwrap().clone();
        let history = match self
            .inspect_replica_storage(position, failures.metadata)
            .await
        {
            Ok(history) => history,
            Err(err) => {
                ready.record_failure();
                return Err(err);
            }
        };
        // The replay tail omits compacted patch records. Exercise one live
        // extent per check without fetching anything from the sparse seed.
        let cursor = ready.next_probe.load(Ordering::Relaxed);
        if let Some((index, extent)) = history.indexed_extent_for_probe(cursor) {
            ready.next_probe.store(index + 1, Ordering::Relaxed);
            if let Some(extent) = extent {
                self.verify_local_range(index, &extent.source()).await?;
            }
        }
        if (!failures.ranges.is_empty() || failures.audit_all_ranges)
            && let Some(checkpoint) = history.checkpoint_record()
            && let Some(map) = &checkpoint.ranges
        {
            // Resolve the actual source for each logical range at this tip.
            // A newer patch can replace the sole reference to a missing file.
            let sources = crate::patch::Sources::new(self, checkpoint, map, &history)?;
            if failures.audit_all_ranges {
                self.verify_local_ranges(
                    &sources,
                    0..sources.overlay.len.div_ceil(crate::patch::RANGE),
                )
                .await?;
            } else {
                failures.ranges.sort_unstable();
                self.verify_local_ranges(&sources, failures.ranges.iter().copied())
                    .await?;
            }
        }
        if !failures.is_empty() {
            let mut current = ready.failures.lock().unwrap();
            // Concurrent reads or probes can discover new damage during the audit.
            if current.generation == failures.generation {
                current.metadata = false;
                current.ranges.clear();
                current.audit_all_ranges = false;
            }
        }
        Ok(())
    }

    async fn verify_local_ranges(
        &self,
        sources: &crate::patch::Sources,
        indices: impl Iterator<Item = u64>,
    ) -> Result<()> {
        let mut checked_checkpoint = None;
        for index in indices {
            let Some(source) = sources.extent(self, index).await? else {
                continue;
            };
            // A single checkpoint block authenticates every inherited page it contains.
            if !source.patch && checked_checkpoint == Some(source.offset) {
                continue;
            }
            self.verify_local_range(index, &source).await?;
            if !source.patch {
                checked_checkpoint = Some(source.offset);
            }
        }
        Ok(())
    }

    async fn verify_local_range(
        &self,
        index: u64,
        source: &crate::patch::SourceRange,
    ) -> Result<()> {
        if !self
            .replica_base
            .get()
            .is_some_and(|base| base.is_sparse() && base.contains(source.receipt.revision))
        {
            self.read_checkpoint_range(index, source).await?;
        }
        Ok(())
    }

    async fn inspect_replica_storage(&self, position: Receipt, verify: bool) -> Result<History> {
        let mut history = self.read_cache.lock().unwrap().clone();
        if history.revision() < position.revision {
            (_, history) = self.scan_history(&self.read_cache).await?;
        }
        #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
        if self.refresh_live_history(&mut history).await? {
            self.read_cache.lock().unwrap().remember(history.clone());
        }
        if history.revision() < position.revision {
            return Err(Error::Invalid("missing local replica history".into()));
        }
        let mut checked_through = 0;
        for record in history.records() {
            let revision = record.receipt.revision;
            if revision > checked_through {
                checked_through = self.check_replica_slot(revision).await?;
            }
            if record.inline_payload().is_none()
                && !self.is_remote_replica_payload(record)
                && let Err(err) = self.store.head(&record.path(&self.prefix)).await
                && self.report_missing_payload(&history, record)
            {
                return Err(err.into());
            }
        }
        if verify {
            // A cached history may have compacted many patches into one range
            // map. Reopen the durable metadata to check the exact published tip.
            let (_, mut recovered) = self.scan_history(&Default::default()).await?;
            if recovered.revision() < position.revision
                || self.receipt_at(position.revision).await? != Some(position)
            {
                return Err(Error::Invalid(
                    "missing or mismatched local replica slot".into(),
                ));
            }
            self.verify_replica_snapshot(&mut recovered).await?;
        }
        Ok(history)
    }

    async fn check_replica_slot(&self, revision: u64) -> Result<u64> {
        let seeded = self
            .replica_base
            .get()
            .is_some_and(|b| b.contains(revision));
        let span = self.known_group(revision).0.filter(|_| !seeded);
        let (start, end) = span.unwrap_or((revision, revision));
        match self.store.head(&self.record_path(start)).await {
            Ok(_) => Ok(end),
            Err(err @ object_store::Error::NotFound { .. }) if span.is_none() && !seeded => {
                // The lookup cache is bounded. An interior revision may have
                // no physical object even though its whole group is healthy.
                Ok(self
                    .canonical_group(self.store.as_ref(), revision)
                    .await?
                    .ok_or(err)?
                    .end())
            }
            Err(err) => Err(err.into()),
        }
    }

    fn report_missing_payload(&self, history: &History, record: &Record) -> bool {
        // Keep the ordinary HEAD path cheap. Only consult the range map when a
        // local object is missing: a recent patch can still appear in the tail
        // after every one of its ranges has been replaced.
        #[cfg(not(target_arch = "wasm32"))]
        let paged = self.paged && crate::paged::supported();
        #[cfg(target_arch = "wasm32")]
        let paged = false;
        if paged && let Some(map) = history.checkpoint_record().and_then(|r| r.ranges.as_ref()) {
            let indices: Box<dyn Iterator<Item = u64> + '_> = match &record.payload {
                crate::storage::Payload::Patch(patch) => Box::new(patch.indices.iter().copied()),
                _ if record.is_checkpoint() => Box::new(0..map.len.div_ceil(crate::patch::RANGE)),
                _ => return true,
            };
            let mut missing = false;
            for index in indices
                .filter(|&i| history.range_owner(i) == Some(record.receipt))
                .take(MAX_FAILED_RANGES + 1)
            {
                if let Some(ready) = &self.replica_ready {
                    ready.record_range_failure(index);
                }
                missing = true;
            }
            return missing;
        }
        true
    }

    pub(crate) async fn verify_replica_snapshot(&self, history: &mut History) -> Result<()> {
        self.restore_transaction(history)
            .await?
            .run("SELECT count(*) FROM sqlite_schema", ())
            .await?;
        Ok(())
    }
}
