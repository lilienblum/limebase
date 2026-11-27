//! Opening private SQL snapshots from the durable commit log.

use std::sync::Mutex;

use object_store::path::Path;
use uuid::Uuid;

pub(super) const SCAN_WINDOW: u64 = 64;

#[cfg(not(target_arch = "wasm32"))]
use crate::paged;
use crate::{
    Database, Error, Receipt, Result, Transaction,
    checkpoint_index::CheckpointIndex,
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

    pub(super) async fn record_bytes(&self, revision: u64) -> Result<Option<bytes::Bytes>> {
        if self
            .replica_ready
            .as_ref()
            .is_some_and(|ready| !ready.installed.load(std::sync::atomic::Ordering::Acquire))
        {
            return Err(Error::ReplicaWarming);
        }
        let object = match self.store.get(&self.record_path(revision)).await {
            Ok(object) => object,
            Err(err @ object_store::Error::NotFound { .. })
                if self
                    .replica_base
                    .get()
                    .is_some_and(|base| base.contains(revision)) =>
            {
                return Err(err.into());
            }
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            Err(err) => return Err(err.into()),
        };
        Ok(Some(object.bytes().await?))
    }

    pub(super) async fn record(&self, revision: u64) -> Result<Option<Record>> {
        let Some(bytes) = self.record_bytes(revision).await? else {
            return Ok(None);
        };
        let record = Record::decode(&bytes, revision)?;
        if let Some(base) = self.replica_base.get() {
            base.check_record(&record)?;
        }
        Ok(Some(record))
    }

    /// Inspect an uncertain outcome. A vacant slot may still have a PUT in flight.
    pub async fn receipt_at(&self, revision: u64) -> Result<Option<Receipt>> {
        let receipt = self.record(revision).await?.map(|r| r.receipt);
        if receipt.is_some() {
            self.confirm_local_object(&self.record_path(revision))
                .await?;
        }
        Ok(receipt)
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
        let result = self.load_snapshot(permit).await;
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
    ) -> Result<Transaction> {
        if let Some(pinned) = &self.pinned_history {
            return self
                .restore_transaction(&mut (**pinned).clone(), permit)
                .await;
        }
        let (starting_checkpoint, mut history) = self.scan_history(&self.read_cache).await?;
        if self.replica_ready.is_some() && history.last().is_none() {
            return Err(Error::ReplicaWarming);
        }
        let tx = self.restore_transaction(&mut history, permit).await?;
        let checkpoint = history.checkpoint_receipt();
        self.read_cache.lock().unwrap().remember(history);
        if let Some(index) = &self.checkpoint_index
            && let Some(new) = checkpoint.filter(|receipt| Some(*receipt) != starting_checkpoint)
        {
            index.save(new).await;
        }
        Ok(tx)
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
        let window_end = history.revision().saturating_add(SCAN_WINDOW);
        self.scan_through(&mut history, window_end).await?;
        if history.revision() == window_end {
            let tip = self.published_tip_after(window_end).await?;
            self.scan_through(&mut history, tip).await?;
        }
        Ok((starting_checkpoint, history))
    }

    pub(super) async fn scan_through(&self, history: &mut History, end: u64) -> Result<()> {
        while history.revision() < end {
            let Some(record) = self.record(history.revision() + 1).await? else {
                break;
            };
            history.push(record)?;
            history.compact(self)?;
        }
        Ok(())
    }

    // Exponential probes reach a vacant slot or the end of the revision
    // address space. Binary search pins a known occupied slot. The
    // sequential walk to that slot still checks every format, parent and epoch
    // and stops at the first gap. Probes alone never authorize a snapshot.
    pub(super) async fn published_tip_after(&self, start: u64) -> Result<u64> {
        let occupied = async |revision| match self.store.head(&self.record_path(revision)).await {
            Ok(_) => Ok(true),
            Err(object_store::Error::NotFound { .. })
                if !self
                    .replica_base
                    .get()
                    .is_some_and(|base| base.contains(revision)) =>
            {
                Ok(false)
            }
            Err(err) => Err(Error::Storage(err)),
        };
        let mut low = start;
        let mut step = 1u64;
        let mut high = loop {
            let probe = start.saturating_add(step);
            if !occupied(probe).await? {
                break probe;
            }
            if probe == u64::MAX {
                return Err(Error::Invalid("revision overflow".into()));
            }
            low = probe;
            step = step.saturating_mul(2);
        };
        while high - low > 1 {
            let middle = low + (high - low) / 2;
            if occupied(middle).await? {
                low = middle;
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
        let receipt = Receipt {
            revision: history
                .revision()
                .checked_add(1)
                .ok_or_else(|| Error::Invalid("revision overflow".into()))?,
            id: Uuid::new_v4(),
        };
        let name = receipt.id.to_string();
        let image = self.working_image(&name, history)?;
        let observed_epoch = history.last().and_then(|r| r.epoch);
        history.restore(self, &image).await?;
        let connection = self.open_engine(&name, &image, false).await?.connect()?;
        // Private SQL scratch data belongs to this connection, including temporary tables.
        connection.execute("PRAGMA temp_store = MEMORY", ()).await?;
        connection.execute("BEGIN", ()).await?;
        Ok(Transaction {
            db: self.clone(),
            permit,
            observed_epoch,
            connection,
            #[cfg(not(target_arch = "wasm32"))]
            concurrent: None,
            image,
            parent: history.last().map(|record| record.receipt),
            receipt,
        })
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
