//! Opening private SQL snapshots from the durable commit log.

use std::sync::Mutex;

mod read_engine;
pub(crate) use read_engine::ReadCache;
pub(super) use read_engine::SnapshotEngine;

use object_store::path::Path;
use uuid::Uuid;

pub(super) const SCAN_WINDOW: u64 = 64;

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

    pub(super) async fn record_group(&self, revision: u64) -> Result<Option<Group>> {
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

    pub(super) fn decode_record(&self, bytes: &[u8], revision: u64) -> Result<Record> {
        let record = Record::decode(bytes, revision)?;
        if let Some(base) = self.replica_base.get() {
            base.check_record(&record)?;
        }
        Ok(record)
    }

    /// Inspect an uncertain outcome. A vacant slot may still have a PUT in flight.
    pub async fn receipt_at(&self, revision: u64) -> Result<Option<Receipt>> {
        if self
            .offline_snapshot()
            .await?
            .pinned_history
            .as_ref()
            .is_some_and(|h| revision > h.revision())
        {
            return Ok(None);
        }
        self.stored_receipt_at(revision).await
    }

    pub(crate) async fn stored_receipt_at(&self, revision: u64) -> Result<Option<Receipt>> {
        // A segment can switch from live frames to a receipt index during
        // this lookup. Keep its representation stable until confirmation.
        #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
        let _slot =
            crate::local_publication::JournalPin::new(self, revision.saturating_sub(1), revision);
        #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
        if self.publications.journal_archive.get().is_some()
            && (self.retention_checkpoint.is_none()
                || self
                    .retention_receipt()
                    .await?
                    .is_some_and(|checkpoint| revision < checkpoint.revision))
            && let Some(receipt) = self.retired_journal_receipt(revision).await?
        {
            return Ok(Some(receipt));
        }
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
        self.open_with_cache(None, false).await
    }

    /// Protect selection of a live history until its engine has pinned the
    /// exact page sources. Segments below the current verified image can still
    /// be retired while SQL opens. Select or rebase the history *after* this pin.
    #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
    pub(crate) async fn pin_snapshot_open(
        &self,
    ) -> Result<Option<crate::local_publication::JournalPin>> {
        if self.retention_checkpoint.is_none() {
            return Ok(None);
        }
        let floor = self.retention_receipt().await?.map_or(0, |r| r.revision);
        Ok(crate::local_publication::JournalPin::new(
            self,
            floor,
            u64::MAX,
        ))
    }

    #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
    pub(crate) async fn committed_head(&self) -> Result<Option<Receipt>> {
        if self.read_only
            && let Some(history) = &self.offline_snapshot().await?.pinned_history
        {
            return Ok(history.last().map(|record| record.receipt));
        }
        let _opening = self.pin_snapshot_open().await?;
        let (_, history) = self.scan_history(&self.head_cache).await?;
        let head = history.last().map(|record| record.receipt);
        self.head_cache.lock().unwrap().remember(history);
        Ok(head)
    }

    #[cfg(all(any(feature = "cluster", test), not(target_arch = "wasm32")))]
    pub(crate) async fn begin_cached_read(&self, cache: &ReadCache) -> Result<Transaction> {
        self.open_with_cache(Some(cache), false).await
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
        let _opening = self.pin_snapshot_open().await?;
        let mut reader = self.clone();
        let mut history = self.read_cache.lock().unwrap().clone();
        if self.refresh_live_history(&mut history).await? {
            self.read_cache.lock().unwrap().remember(history.clone());
        }
        if history
            .last()
            .is_some_and(|r| r.receipt == position || r.receipt.revision > position.revision)
        {
            reader.pinned_history = Some(std::sync::Arc::new(history));
        }
        reader.open_sql_snapshot(Some(cache), false).await
    }

    #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
    pub(crate) async fn refresh_live_history(&self, history: &mut History) -> Result<bool> {
        let Some(base) = self.retention_base().await? else {
            return Ok(false);
        };
        if base.receipt.revision > history.revision() {
            // This node already verified a newer position than the caller sampled.
            *history = History::from_retention(base)?;
            return Ok(true);
        }
        self.rebase_from_checkpoint(history, base).await
    }

    /// Keep the reader's exact tip while switching its page sources to the
    /// verified image. An idle replica may never receive another publication.
    #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
    pub(crate) async fn rebase_retained_history(&self, history: &mut History) -> Result<bool> {
        let Some(base) = self.retention_base().await? else {
            return Ok(false);
        };
        self.rebase_from_checkpoint(history, base).await
    }

    #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
    async fn rebase_from_checkpoint(
        &self,
        history: &mut History,
        base: std::sync::Arc<Record>,
    ) -> Result<bool> {
        let tip = history.last().map(|r| r.receipt);
        if base.receipt.revision > history.revision()
            || history
                .checkpoint_receipt()
                .is_some_and(|old| old.revision >= base.receipt.revision)
        {
            return Ok(false);
        }
        let mut rebased = History::from_retention(base)?;
        self.scan_through(&mut rebased, history.revision()).await?;
        if rebased.last().map(|r| r.receipt) != tip {
            return Err(Error::Invalid(
                "checkpoint differs from the applied history".into(),
            ));
        }
        *history = rebased;
        Ok(true)
    }

    pub(crate) async fn open_with_cache(
        &self,
        cache: Option<&ReadCache>,
        foreign_keys: bool,
    ) -> Result<Transaction> {
        #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
        let _opening = if let Some(history) = self.pinned_history.as_ref() {
            crate::local_publication::JournalPin::new(
                self,
                history.checkpoint_receipt().map_or(0, |r| r.revision),
                history.revision(),
            )
        } else {
            self.pin_snapshot_open().await?
        };
        self.open_sql_snapshot(cache, foreign_keys).await
    }

    async fn open_sql_snapshot(
        &self,
        cache: Option<&ReadCache>,
        foreign_keys: bool,
    ) -> Result<Transaction> {
        if self.pending_replica_history() {
            return Err(Error::ReplicaWarming);
        }
        let source = self.offline_snapshot().await?;
        let result = source.load_snapshot(cache, foreign_keys).await;
        if self.pending_replica_history() {
            return Err(Error::ReplicaWarming);
        }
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
        cache: Option<&ReadCache>,
        foreign_keys: bool,
    ) -> Result<Transaction> {
        if let Some(pinned) = &self.pinned_history {
            let mut history = (**pinned).clone();
            let tx = self
                .transaction_for(&mut history, cache, foreign_keys)
                .await?;
            // A bucket-backed reader can reopen this verified snapshot during an outage.
            if self.read_only && self.writer_cache.is_some() && self.replica_ready.is_none() {
                self.read_cache.lock().unwrap().remember(history);
            }
            return Ok(tx);
        }
        let (starting_checkpoint, mut history) = self.scan_history(&self.read_cache).await?;
        if self.replica_ready.is_some() && history.last().is_none() {
            return Err(Error::ReplicaWarming);
        }
        let tx = self
            .transaction_for(&mut history, cache, foreign_keys)
            .await?;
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

    pub(super) async fn scan_from(
        &self,
        mut history: History,
    ) -> Result<(Option<Receipt>, History)> {
        #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
        if self.retention_checkpoint.is_some()
            && let Some(anchor) = self.retention_base().await?
            && history
                .checkpoint_receipt()
                .is_none_or(|old| old.revision < anchor.receipt.revision)
        {
            // The sealed tail from this physical image can be replayed wholly
            // from disk, even during an archive outage and with all hints lost.
            history = History::from_retention(anchor)?;
        }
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
    // sequential walk to that slot still checks every format and parent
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

    pub(super) async fn restore_transaction(&self, history: &mut History) -> Result<Transaction> {
        self.transaction_for(history, None, false).await
    }

    async fn transaction_for(
        &self,
        history: &mut History,
        cache: Option<&ReadCache>,
        foreign_keys: bool,
    ) -> Result<Transaction> {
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
        snapshot
            .transaction(db, history, receipt, foreign_keys)
            .await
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
        foreign_keys: bool,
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
        let tx = Transaction {
            db,
            connection,
            #[cfg(not(target_arch = "wasm32"))]
            concurrent: None,
            image: self.image.clone(),
            parent: history.last().map(|record| record.receipt),
            receipt,
        };
        // Each snapshot gets a fresh connection, even when its engine is cached.
        tx.connection
            .execute("PRAGMA temp_store = MEMORY", ())
            .await?;
        if foreign_keys {
            tx.enable_foreign_keys().await?;
        }
        tx.connection.execute("BEGIN", ()).await?;
        Ok(tx)
    }
}
