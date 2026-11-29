//! Opening private SQL snapshots from the durable commit log.

use std::sync::Mutex;

mod read_engine;
pub(crate) use read_engine::ReadCache;
pub(super) use read_engine::SnapshotEngine;

use object_store::path::Path;
use uuid::Uuid;

pub(super) const SCAN_WINDOW: u64 = 64;

#[cfg(not(target_arch = "wasm32"))]
#[derive(Clone)]
pub(crate) struct RoutedHead {
    receipt: Receipt,
    epoch: Option<Receipt>,
    source: std::sync::Weak<Mutex<History>>,
}

#[cfg(not(target_arch = "wasm32"))]
use crate::paged;
use crate::{
    Database, Error, Receipt, Result, Transaction,
    checkpoint_index::CheckpointIndex,
    commit_group::{self, Group},
    image,
    replica_seed::ReplicaBase,
    storage::{History, Record},
};

#[cfg(not(target_arch = "wasm32"))]
impl RoutedHead {
    pub(super) fn matches(&self, db: &Database, history: &History) -> bool {
        self.source
            .ptr_eq(&std::sync::Arc::downgrade(&db.read_cache))
            && self.epoch == db.writer_epoch
            && history
                .last()
                .is_some_and(|r| r.receipt == self.receipt && r.epoch == self.epoch)
    }
}

impl Database {
    pub(super) fn record_path(&self, revision: u64) -> Path {
        if let Some(base) = self.replica_base.get()
            && base.contains(revision)
        {
            return ReplicaBase::slot_path(self, revision);
        }
        self.canonical_record_path(revision)
    }

    pub(super) fn canonical_record_path(&self, revision: u64) -> Path {
        self.prefix
            .child("commits")
            .child(format!("{revision:020}"))
    }

    async fn record_group(&self, revision: u64) -> Result<Option<Group>> {
        if self
            .replica_ready
            .as_ref()
            .is_some_and(|ready| !ready.installed.load(std::sync::atomic::Ordering::Acquire))
        {
            return Err(Error::ReplicaWarming);
        }
        if self
            .replica_base
            .get()
            .is_some_and(|base| base.contains(revision))
        {
            let object = self.store.get(&self.record_path(revision)).await?;
            return Ok(Some(Group::single(revision, object.bytes().await?)));
        }
        self.canonical_group(self.store.as_ref(), revision).await
    }

    pub(super) async fn record_bytes(&self, revision: u64) -> Result<Option<bytes::Bytes>> {
        self.record_group(revision)
            .await?
            .map(|group| group.member(revision).cloned())
            .transpose()
    }

    pub(super) async fn record(&self, revision: u64) -> Result<Option<Record>> {
        let Some(bytes) = self.record_bytes(revision).await? else {
            return Ok(None);
        };
        Ok(Some(self.decode_record(&bytes, revision)?))
    }

    fn decode_record(&self, bytes: &[u8], revision: u64) -> Result<Record> {
        let record = Record::decode(bytes, revision)?;
        if let Some(base) = self.replica_base.get() {
            base.check_record(&record)?;
        }
        Ok(record)
    }

    /// Inspect an uncertain outcome. A vacant slot may still have a PUT in flight.
    pub async fn receipt_at(&self, revision: u64) -> Result<Option<Receipt>> {
        let Some(group) = self.record_group(revision).await? else {
            return Ok(None);
        };
        let record = self.decode_record(group.member(revision)?, revision)?;
        self.confirm_local_object(&self.record_path(group.start))
            .await?;
        Ok(Some(record.receipt))
    }

    /// Rebuild the latest published state into a new private Turso I/O backend.
    pub async fn begin(&self) -> Result<Transaction> {
        let permit = self.admission.clone().read_owned().await;
        self.open_snapshot(Some(permit)).await
    }

    /// Open a snapshot without waiting for transaction admission.
    /// Returns `Ok(None)` if a writer handoff has closed admission.
    pub async fn try_begin(&self) -> Result<Option<Transaction>> {
        let Ok(permit) = self.admission.clone().try_read_owned() else {
            return Ok(None);
        };
        self.open_snapshot(Some(permit)).await.map(Some)
    }

    pub(super) async fn open_snapshot(
        &self,
        permit: Option<tokio::sync::OwnedRwLockReadGuard<()>>,
    ) -> Result<Transaction> {
        self.open_with_cache(permit, None).await
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) async fn begin_cached_read(&self, cache: &ReadCache) -> Result<Transaction> {
        let permit = self.admission.clone().read_owned().await;
        self.open_with_cache(Some(permit), Some(cache)).await
    }

    #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
    pub(crate) async fn begin_verified_replica_read(
        &self,
        cache: &ReadCache,
        position: Receipt,
    ) -> Result<Transaction> {
        if !self.replica_available() {
            return Err(Error::ReplicaWarming);
        }
        // The mirror verifies and installs each revision before announcing its
        // receipt. At that exact position its history is already a pinned read.
        let mut reader = self.clone();
        {
            let history = self.read_cache.lock().unwrap();
            if history.last().is_some_and(|r| r.receipt == position) {
                reader.pinned_history = Some(std::sync::Arc::new(history.clone()));
            }
        }
        reader.begin_cached_read(cache).await
    }

    #[cfg(all(feature = "http", not(target_arch = "wasm32")))]
    pub(crate) fn routed_head(&self, receipt: Receipt) -> RoutedHead {
        RoutedHead {
            receipt,
            epoch: self.writer_epoch,
            source: std::sync::Arc::downgrade(&self.read_cache),
        }
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) async fn begin_routed_read(
        &self,
        cache: &ReadCache,
        head: &RoutedHead,
    ) -> Result<Transaction> {
        let permit = self.admission.clone().read_owned().await;
        let history = {
            let cursor = self.read_cache.lock().unwrap();
            head.matches(self, &cursor).then(|| cursor.clone())
        };
        // Routing already scanned the authority for this request. A lagging
        // or newly advanced SQL cursor still takes its usual authoritative scan.
        if let Some(mut history) = history {
            self.transaction_for(&mut history, Some(permit), Some(cache))
                .await
        } else {
            self.open_with_cache(Some(permit), Some(cache)).await
        }
    }

    async fn open_with_cache(
        &self,
        permit: Option<tokio::sync::OwnedRwLockReadGuard<()>>,
        cache: Option<&ReadCache>,
    ) -> Result<Transaction> {
        let result = self.load_snapshot(permit, cache).await;
        if let Some(ready) = &self.replica_ready
            && result
                .as_ref()
                .is_err_and(|err| !matches!(err, Error::ReplicaWarming))
        {
            ready.record_failure();
        }
        result
    }

    async fn load_snapshot(
        &self,
        permit: Option<tokio::sync::OwnedRwLockReadGuard<()>>,
        cache: Option<&ReadCache>,
    ) -> Result<Transaction> {
        if let Some(pinned) = &self.pinned_history {
            return self
                .transaction_for(&mut (**pinned).clone(), permit, cache)
                .await;
        }
        let (starting_checkpoint, mut history) = self.scan_history(&self.read_cache).await?;
        if self.replica_ready.is_some() && history.last().is_none() {
            return Err(Error::ReplicaWarming);
        }
        let tx = self.transaction_for(&mut history, permit, cache).await?;
        self.remember_snapshot(starting_checkpoint, history).await;
        Ok(tx)
    }

    pub(super) async fn remember_snapshot(
        &self,
        starting_checkpoint: Option<Receipt>,
        history: History,
    ) {
        let checkpoint = history.checkpoint_receipt();
        self.read_cache.lock().unwrap().remember(history);
        if let Some(index) = &self.checkpoint_index
            && let Some(new) = checkpoint.filter(|receipt| Some(*receipt) != starting_checkpoint)
        {
            index.save(new).await;
        }
    }

    pub(super) async fn scan_history(
        &self,
        cursor: &Mutex<History>,
    ) -> Result<(Option<Receipt>, History)> {
        let history = cursor.lock().unwrap().clone();
        self.scan_from(history).await
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub(super) async fn scan_writer_history(&self) -> Result<(Option<Receipt>, History)> {
        #[cfg(feature = "cluster")]
        if let Some(raft) = self
            .quorum_store
            .as_ref()
            .and_then(|(store, _)| store.active())
        {
            return raft
                .with_read_view(self.pinned_history_scan(&self.read_cache))
                .await;
        }
        self.scan_history(&self.read_cache).await
    }

    // Capture both caches synchronously, before opening the redb transaction.
    // A later confirmed receipt or group location can be absent at the pinned
    // index, including when a recovery-index lookup probes a noncontiguous slot.
    #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
    pub(super) fn pinned_history_scan(
        &self,
        cursor: &Mutex<History>,
    ) -> impl Future<Output = Result<(Option<Receipt>, History)>> + use<> {
        let history = cursor.lock().unwrap().clone();
        let db = Self {
            frozen_groups: Some(self.publications.groups.lock().unwrap().clone()),
            ..self.clone()
        };
        async move { db.scan_from(history).await }
    }

    pub(super) async fn scan_from(
        &self,
        mut history: History,
    ) -> Result<(Option<Receipt>, History)> {
        if history.last().is_none() {
            if let Some(base) = self.replica_base.get().filter(|b| b.indexed) {
                history = self.read_recovery_index(&base.index_path(self)).await?;
            } else if let Some(base) = self.replica_base.get() {
                let checkpoint = self
                    .record(base.checkpoint.revision)
                    .await?
                    .ok_or_else(|| Error::Invalid("missing replica checkpoint".into()))?;
                history.push(checkpoint)?;
            } else if self.paged
                && (!self.read_only
                    || (self.writer_cache.is_some() && self.replica_ready.is_none()))
                && let Some(indexed) = self.shared_recovery_index().await
            {
                history = indexed;
            } else if let Some(index) = &self.checkpoint_index
                && let Some(record) = index.checkpoint(self).await
            {
                history.push(record)?;
            } else if self.paged
                && self.replica_ready.is_none()
                && self.replica_source.is_none()
                && let Some(record) = CheckpointIndex::shared(self).checkpoint(self).await
            {
                history.push(record)?;
            }
        }
        let starting_checkpoint = history.checkpoint_receipt();
        // Short and warm histories need only their usual contiguous GETs. If
        // the reader is still behind after a window, pin a published revision
        // before the remaining walk so it cannot chase new commits forever.
        // Stop at a physical group boundary even when recovery starts inside one.
        let block = history.revision() - history.revision() % commit_group::WINDOW;
        let window_end = block.saturating_add(SCAN_WINDOW);
        self.scan_through(&mut history, window_end).await?;
        if history.revision() == window_end {
            let tip = self.published_tip_after(window_end).await?;
            self.scan_through(&mut history, tip).await?;
        }
        Ok((starting_checkpoint, history))
    }

    pub(super) async fn scan_through(&self, history: &mut History, end: u64) -> Result<()> {
        while history.revision() < end {
            let first = history.revision() + 1;
            let Some(group) = self.record_group(first).await? else {
                break;
            };
            for revision in first..=group.end().min(end) {
                history.push(self.decode_record(group.member(revision)?, revision)?)?;
                history.compact(self)?;
            }
        }
        Ok(())
    }

    // Exponential probes reach a vacant slot or the end of the revision
    // address space. Binary search pins a known occupied slot. The
    // sequential walk to that slot still checks every format, parent and epoch
    // and stops at the first gap. Probes alone never authorize a snapshot.
    pub(super) async fn published_tip_after(&self, start: u64) -> Result<u64> {
        let mut low = start;
        let mut step = 1u64;
        let mut high = loop {
            let probe = start.saturating_add(step).max(low.saturating_add(1));
            let Some(group) = self.record_group(probe).await? else {
                break probe;
            };
            low = group.end();
            if low == u64::MAX {
                return Err(Error::Invalid("revision overflow".into()));
            }
            step = step.saturating_mul(2);
        };
        // A publication can arrive across the previous upper bound. Its last
        // member is a valid finite target for the subsequent contiguous walk.
        while high.saturating_sub(low) > 1 {
            let middle = low + (high - low) / 2;
            if let Some(group) = self.record_group(middle).await? {
                low = group.end();
            } else {
                high = middle;
            }
        }
        Ok(low)
    }

    pub(super) async fn restore_transaction(
        &self,
        history: &mut History,
        permit: Option<tokio::sync::OwnedRwLockReadGuard<()>>,
    ) -> Result<Transaction> {
        self.transaction_for(history, permit, None).await
    }

    async fn transaction_for(
        &self,
        history: &mut History,
        permit: Option<tokio::sync::OwnedRwLockReadGuard<()>>,
        cache: Option<&ReadCache>,
    ) -> Result<Transaction> {
        #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
        self.check_writer_incarnation()?;
        let receipt = Receipt {
            revision: history
                .revision()
                .checked_add(1)
                .ok_or_else(|| Error::Invalid("revision overflow".into()))?,
            id: Uuid::new_v4(),
        };
        let mut db = self.clone();
        let snapshot =
            if let (Some(cache), Some(parent)) = (cache, history.last().map(|r| r.receipt)) {
                // Even an unexpected write-capable statement must never mutate a shared image.
                db.read_only = true;
                cache.engine(&db, history, parent, receipt.id).await?
            } else {
                SnapshotEngine::open(&db, history, receipt.id).await?
            };
        snapshot.transaction(db, history, receipt, permit).await
    }

    pub(super) fn working_image(
        &self,
        name: &str,
        history: &History,
    ) -> Result<image::WorkingImage> {
        #[cfg(not(target_arch = "wasm32"))]
        if self.paged
            && paged::supported()
            && let Some(record) = history.checkpoint_record()
            && let Some(map) = &record.ranges
        {
            return paged::open(name, self, record, map, history);
        }
        #[cfg(target_arch = "wasm32")]
        let _ = history;
        image::WorkingImage::new(name)
    }

    pub(super) async fn open_engine(
        &self,
        name: &str,
        image: &image::WorkingImage,
        passive_mvcc: bool,
    ) -> Result<turso::Database> {
        let db = turso::Builder::new_local(name)
            .read_only(self.read_only)
            .experimental_mvcc_passive_checkpoint(passive_mvcc)
            .with_io_impl(image.io.clone())
            .experimental_encryption(true)
            .with_encryption(turso::EncryptionOpts {
                cipher: "aes256gcm".into(),
                hexkey: hex::encode(self.key),
            })
            .build()
            .await?;
        Ok(db)
    }
}

impl SnapshotEngine {
    // Budget the whole logical image, including sparse pages. An old range
    // map can survive a shrink, so require its original checkpoint to fit too.
    // The exclusive writer has truncated its WAL before it can retain the image.
    #[cfg(not(target_arch = "wasm32"))]
    pub(super) fn fits_writer_cache(&self, db: &Database, history: &History) -> bool {
        let limit = db.read_cache_bytes.min(64 * 1024 * 1024) as u64;
        if limit == 0 || !self.image.file.size().is_ok_and(|size| size <= limit) {
            return false;
        }
        let ranges = history.checkpoint_record().and_then(|r| r.ranges.as_ref());
        if db.paged
            && paged::supported()
            && let Some(map) = ranges
        {
            self.image.paged && map.len <= limit
        } else {
            !self.image.paged
        }
    }

    pub(super) async fn transaction(
        &self,
        db: Database,
        history: &History,
        receipt: Receipt,
        permit: Option<tokio::sync::OwnedRwLockReadGuard<()>>,
    ) -> Result<Transaction> {
        // Turso serializes connect() and can fault an encrypted page while
        // opening the connection. Do not pin a runtime worker behind its lock.
        #[cfg(not(target_arch = "wasm32"))]
        let connection = if self.image.paged && paged::supported() {
            tokio::task::block_in_place(|| self.engine.connect())?
        } else {
            self.engine.connect()?
        };
        #[cfg(target_arch = "wasm32")]
        let connection = self.engine.connect()?;
        // Private SQL scratch data belongs to this connection, including temporary tables.
        connection.execute("PRAGMA temp_store = MEMORY", ()).await?;
        connection.execute("BEGIN", ()).await?;
        Ok(Transaction {
            db,
            permit,
            observed_epoch: history.last().and_then(|r| r.epoch),
            connection,
            #[cfg(not(target_arch = "wasm32"))]
            concurrent: None,
            image: self.image.clone(),
            parent: history.last().map(|record| record.receipt),
            receipt,
        })
    }
}
