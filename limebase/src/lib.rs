//! Turso SQL databases with encrypted object-store persistence.
//!
//! Open a [`Database`] with an object store, a prefix, and a 32-byte key.
//! A transaction reads a pinned snapshot. [`Transaction::commit`] returns a
//! [`Receipt`] once the numbered commit record is durable in the store.
//!
//! ```
//! use std::sync::Arc;
//! use limebase::{Database, object_store::{memory::InMemory, path::Path}};
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() -> limebase::Result<()> {
//! let db = Database::new(Arc::new(InMemory::new()), Path::from("notes"), [42; 32]);
//! let tx = db.begin().await?;
//! tx.execute("CREATE TABLE notes(body TEXT)", ()).await?;
//! tx.execute("INSERT INTO notes VALUES (?)", ["first note"]).await?;
//! let receipt = tx.commit().await?;
//! assert_eq!(db.receipt_at(receipt.revision).await?, Some(receipt));
//! # Ok(())
//! # }
//! ```
//!
//! On native targets, use `Database::begin_concurrent` for overlapping writers.
//! Enable `http` to serve SQL from a Hyper or Axum host, or `cluster` to use the
//! cluster runtime with your own transport-facing API.

#[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
pub mod cluster;
#[cfg(all(feature = "http", not(target_arch = "wasm32")))]
pub mod http;
#[cfg(all(feature = "http", not(target_arch = "wasm32")))]
pub use http::{ClusterConfig, Limebase, LimebaseConfig};
#[cfg(not(target_arch = "wasm32"))]
pub mod sql;

mod checkpoint_blocks;
mod checkpoint_index;
mod cleanup;
mod cluster_election;
mod cluster_lease;
#[cfg(not(target_arch = "wasm32"))]
mod group_commit;
pub use cleanup::CleanupReport;
pub use cluster_election::{ElectionStatus, LeaderElection};
pub use cluster_lease::{
    ClusterDirectory, ClusterElection, ClusterElectionStatus, ClusterLeadership, ClusterMember,
};
#[cfg(not(target_arch = "wasm32"))]
pub use group_commit::GroupWriter;
mod image;
mod ownership;
#[cfg(not(target_arch = "wasm32"))]
mod paged;
mod patch;
mod replica;
mod replica_seed;
#[cfg(not(target_arch = "wasm32"))]
mod replica_warm;
#[cfg(not(target_arch = "wasm32"))]
pub use replica_warm::ReplicaWarmup;
#[cfg(feature = "s3")]
mod s3;
#[cfg(not(target_arch = "wasm32"))]
mod sqlite_file;
#[cfg(feature = "s3")]
pub use s3::{s3_store, s3_store_builder};
#[cfg(not(target_arch = "wasm32"))]
mod mvcc;
mod storage;
mod writer_cache;
pub use replica::{PublishedChange, ReadReplica};

use checkpoint_index::CheckpointIndex;
use storage::{Baseline, History, Payload, Record};

use replica_seed::ReplicaBase;
use std::sync::{
    Arc, Mutex, OnceLock,
    atomic::{AtomicU64, Ordering},
};

/// Object store types accepted by [`Database::new`].
pub use object_store;

use object_store::{ObjectStore, PutMode, path::Path};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use thiserror::Error;
use turso::{Connection, IntoParams, Row};
use uuid::Uuid;

#[derive(Debug, Error)]
pub enum Error {
    #[error("group writer interrupted during publication of {0:?}")]
    GroupInterrupted(Receipt),
    #[error("database is a read replica")]
    ReadOnly,
    #[error("the local replica has no verified snapshot yet")]
    ReplicaWarming,
    #[error(transparent)]
    Sql(#[from] turso::Error),
    #[error(transparent)]
    EngineIo(#[from] turso::core::LimboError),
    #[error(transparent)]
    Storage(#[from] object_store::Error),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error("invalid recovery data: {0}")]
    Invalid(String),
    #[error("writer fenced: expected epoch {expected:?}, current epoch {current:?}")]
    Fenced {
        expected: Option<Receipt>,
        current: Option<Receipt>,
    },
    #[error("another transaction committed revision {0}")]
    Conflict(u64),
    #[error("publication outcome unknown for {receipt:?}: {source}")]
    OutcomeUnknown {
        receipt: Receipt,
        source: object_store::Error,
    },
}

pub type Result<T> = std::result::Result<T, Error>;

/// Identifies a particular transaction's attempt to publish one revision.
#[derive(Debug, Copy, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct Receipt {
    pub revision: u64,
    pub id: Uuid,
}

struct PublicationProgress {
    changed: tokio::sync::watch::Sender<()>,
    attempted_revision: AtomicU64,
}

#[derive(Clone)]
pub struct Database {
    store: Arc<dyn ObjectStore>,
    #[cfg(not(target_arch = "wasm32"))]
    local_store: Option<Arc<object_store::local::LocalFileSystem>>,
    prefix: Path,
    key: [u8; 32],
    writer_epoch: Option<Receipt>,
    #[cfg(not(target_arch = "wasm32"))]
    mvcc: Arc<tokio::sync::Mutex<std::sync::Weak<mvcc::Writer>>>,
    cluster_leadership: Option<ClusterLeadership>,
    publications: Arc<PublicationProgress>,
    admission: Arc<tokio::sync::RwLock<()>>,
    read_only: bool,
    pinned_history: Option<Arc<History>>,
    replica_ready: Option<Arc<replica::ReplicaReadiness>>,
    replica_base: Arc<OnceLock<ReplicaBase>>,
    replica_source: Option<Arc<dyn ObjectStore>>,
    writer_cache: Option<Arc<writer_cache::WriterCache>>,
    track_uploads: bool,
    paged: bool,
    incremental: bool,
    read_cache: Arc<Mutex<History>>,
    epoch_cache: Arc<Mutex<History>>,
    read_cache_bytes: usize,
    index_blocks: Arc<Mutex<checkpoint_blocks::BlockCache>>,
    checkpoint_index: Option<Arc<CheckpointIndex>>,
}

impl Database {
    /// Object-store namespace containing this database's durable history.
    pub fn storage_prefix(&self) -> &Path {
        &self.prefix
    }

    /// Whether both handles use the same configured object-store instance.
    pub fn shares_store_with(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.store, &other.store)
    }

    /// Use one stable object prefix and one externally held key per database.
    /// The caller supplies the configured store and encryption key for this handle.
    /// The store must support strongly consistent reads and atomic create-only PUTs.
    pub fn new(store: Arc<dyn ObjectStore>, prefix: Path, key: [u8; 32]) -> Self {
        Self {
            store,
            #[cfg(not(target_arch = "wasm32"))]
            local_store: None,
            prefix,
            key,
            writer_epoch: None,
            #[cfg(not(target_arch = "wasm32"))]
            mvcc: Arc::default(),
            cluster_leadership: None,
            publications: Arc::new(PublicationProgress {
                changed: tokio::sync::watch::Sender::new(()),
                attempted_revision: AtomicU64::new(0),
            }),
            admission: Arc::default(),
            read_only: false,
            pinned_history: None,
            replica_ready: None,
            replica_base: Arc::default(),
            replica_source: None,
            writer_cache: None,
            track_uploads: false,
            paged: false,
            incremental: false,
            read_cache: Arc::default(),
            epoch_cache: Arc::default(),
            read_cache_bytes: 16 * 1024 * 1024,
            index_blocks: Arc::default(),
            checkpoint_index: None,
        }
    }

    /// Use an authoritative local directory. Shared cluster elections implement
    /// conditional lease updates with process-shared file locks and atomic rename.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn new_local(
        store: Arc<object_store::local::LocalFileSystem>,
        prefix: Path,
        key: [u8; 32],
    ) -> Self {
        let mut db = Self::new(store.clone(), prefix, key);
        db.local_store = Some(store);
        db
    }

    /// Set the maximum encrypted payload bytes retained between transactions
    /// (default 16 MiB). Zero keeps only commit metadata. This handle starts
    /// with an empty cache and subsequent clones share it.
    pub fn with_read_cache_bytes(mut self, bytes: usize) -> Self {
        self.read_cache = Arc::default();
        self.read_cache_bytes = bytes;
        self
    }

    /// Save a verified checkpoint receipt in a local directory to shorten the
    /// next process's scan. An unavailable index falls back to bucket recovery.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn with_checkpoint_index(mut self, directory: impl AsRef<std::path::Path>) -> Self {
        self.checkpoint_index = CheckpointIndex::new(directory.as_ref(), &self).map(Arc::new);
        self.read_cache = Arc::default();
        self
    }

    /// Publish range checksums on large checkpoints and fetch verified ranges on first read.
    /// Paged I/O uses [`tokio::task::block_in_place`] on multithreaded runtimes.
    /// Use ordinary Tokio tasks for paged transactions when embedding with a `LocalSet`.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn with_paged_checkpoints(mut self) -> Self {
        self.paged = true;
        self
    }

    fn record_path(&self, revision: u64) -> Path {
        if let Some(base) = self.replica_base.get()
            && base.contains(revision)
        {
            return ReplicaBase::slot_path(self, revision);
        }
        self.prefix
            .child("commits")
            .child(format!("{revision:020}"))
    }

    /// Opt into format 2 on the next commit. All readers should support it
    /// before enabling this on an existing prefix. It sticks across restarts.
    pub fn with_incremental_writes(mut self) -> Self {
        self.incremental = true;
        self
    }

    /// Wake a replication worker after a publication attempt through this handle or its clones.
    /// Notifications can coalesce. The numbered slots remain the durable cursor.
    pub fn subscribe_publications(&self) -> tokio::sync::watch::Receiver<()> {
        self.publications.changed.subscribe()
    }

    /// Highest slot whose publication has finished or has an uncertain outcome
    /// through this handle. A mirror caught up to this slot can sleep until notified.
    pub fn attempted_revision(&self) -> u64 {
        self.publications.attempted_revision.load(Ordering::Acquire)
    }

    async fn record_bytes(&self, revision: u64) -> Result<Option<bytes::Bytes>> {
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

    async fn record(&self, revision: u64) -> Result<Option<Record>> {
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
        Ok(self.record(revision).await?.map(|r| r.receipt))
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

    async fn open_snapshot(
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

    async fn scan_history(&self, cursor: &Mutex<History>) -> Result<(Option<Receipt>, History)> {
        let mut history = cursor.lock().unwrap().clone();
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
        let window_end = history.revision().saturating_add(64);
        self.scan_through(&mut history, window_end).await?;
        if history.revision() == window_end {
            let tip = self.published_tip_after(window_end).await?;
            self.scan_through(&mut history, tip).await?;
        }
        Ok((starting_checkpoint, history))
    }

    async fn scan_through(&self, history: &mut History, end: u64) -> Result<()> {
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
    async fn published_tip_after(&self, start: u64) -> Result<u64> {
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

    async fn restore_transaction(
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
        let incremental = self.incremental || history.last().is_some_and(|r| r.format >= 2);
        let baseline = history.restore(self, &image).await?;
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
            incremental,
            baseline,
            receipt,
        })
    }

    fn working_image(&self, name: &str, history: &History) -> Result<image::WorkingImage> {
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

    async fn open_engine(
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

    /// Execute one statement in a private snapshot, with the same publication
    /// semantics as [`Database::begin`].
    #[cfg_attr(
        not(target_arch = "wasm32"),
        doc = "Use [`Database::begin_concurrent`] for overlapping embedded writes. The HTTP SQL service uses MVCC for ordinary autocommit INSERT, UPDATE and DELETE."
    )]
    pub async fn execute(&self, sql: &str, params: impl IntoParams) -> Result<Receipt> {
        let tx = self.begin().await?;
        tx.execute(sql, params).await?;
        tx.commit().await
    }
}

/// A stable SQL snapshot. Dropping a transaction discards its unpublished work.
pub struct Transaction {
    permit: Option<tokio::sync::OwnedRwLockReadGuard<()>>,
    observed_epoch: Option<Receipt>,
    db: Database,
    connection: Connection,
    #[cfg(not(target_arch = "wasm32"))]
    concurrent: Option<Arc<mvcc::Writer>>,
    image: image::WorkingImage,
    incremental: bool,
    baseline: Option<Baseline>,
    receipt: Receipt,
}

impl Transaction {
    /// Execute one statement and collect its column metadata, rows and change count.
    pub async fn run(&self, sql: &str, params: impl IntoParams) -> Result<turso::BatchResult> {
        #[cfg(not(target_arch = "wasm32"))]
        self.check_concurrent_statement(sql)?;
        let mut results = self.connection.batch([(sql, params)]).await?;
        results
            .pop()
            .ok_or_else(|| Error::Invalid("missing statement result".into()))
    }

    pub fn is_active(&self) -> Result<bool> {
        Ok(!self.connection.is_autocommit()?)
    }

    pub async fn columns(&self, sql: &str) -> Result<Vec<turso::Column>> {
        #[cfg(not(target_arch = "wasm32"))]
        self.check_concurrent_statement(sql)?;
        Ok(self.connection.prepare(sql).await?.columns())
    }

    /// Candidate for the next publication when this transaction opened.
    /// With concurrent transactions, the UUID stays fixed and the final revision
    /// is assigned by [`Transaction::commit`] after preceding publications.
    pub fn receipt(&self) -> Receipt {
        self.receipt
    }

    pub async fn execute(&self, sql: &str, params: impl IntoParams) -> Result<u64> {
        #[cfg(not(target_arch = "wasm32"))]
        self.check_concurrent_statement(sql)?;
        Ok(self.connection.execute(sql, params).await?)
    }

    pub async fn query(&self, sql: &str, params: impl IntoParams) -> Result<Rows<'_>> {
        #[cfg(not(target_arch = "wasm32"))]
        self.check_concurrent_statement(sql)?;
        Ok(Rows {
            inner: self.connection.query(sql, params).await?,
            _transaction: self,
        })
    }

    pub async fn rollback(self) -> Result<()> {
        self.connection.execute("ROLLBACK", ()).await?;
        Ok(())
    }

    pub async fn commit(self) -> Result<Receipt> {
        #[cfg(not(target_arch = "wasm32"))]
        let tx = {
            let mut tx = self;
            if let Some(writer) = tx.concurrent.take() {
                return writer.commit(tx).await;
            }
            tx
        };
        #[cfg(target_arch = "wasm32")]
        let tx = self;
        tx.prepare().await?.publish().await
    }

    async fn prepare(self) -> Result<PreparedCommit> {
        if self.db.is_read_only() {
            return Err(Error::ReadOnly);
        }
        self.check_epoch(self.db.writer_epoch)?;
        let epoch = self.observed_epoch;
        self.prepare_for(epoch, false).await
    }

    fn check_epoch(&self, expected: Option<Receipt>) -> Result<()> {
        if self.observed_epoch != expected {
            return Err(Error::Fenced {
                expected,
                current: self.observed_epoch,
            });
        }
        Ok(())
    }

    async fn prepare_for(self, epoch: Option<Receipt>, transfer: bool) -> Result<PreparedCommit> {
        // Turso's COMMIT is private. The public commit point is the slot PUT below.
        self.connection.execute("COMMIT", ()).await?;
        #[cfg(not(target_arch = "wasm32"))]
        let patch = if let (Some(file), Some(base)) = (&self.image.patch_file, &self.baseline) {
            self.checkpoint_wal().await?;
            Some(file.patch(base.receipt, self.image.io.as_ref())?)
        } else {
            None
        };
        #[cfg(target_arch = "wasm32")]
        let patch: Option<(patch::Patch, Vec<u8>, Vec<u8>)> = None;
        let (payload, bytes, patch_hashes) = match patch {
            Some((patch, bytes, hashes)) => (Some(Payload::Patch(patch)), bytes, Some(hashes)),
            None => {
                let delta = match &self.baseline {
                    Some(base) if self.incremental && !transfer => {
                        base.appended_wal(&self.image)?
                    }
                    _ => None,
                };
                match delta {
                    Some((wal, bytes)) => (Some(wal), bytes, None),
                    None => {
                        self.checkpoint_wal().await?;
                        (
                            (self.incremental || transfer).then_some(Payload::Checkpoint),
                            self.image.bytes()?,
                            None,
                        )
                    }
                }
            }
        };
        self.prepare_payload(epoch, transfer, payload, bytes, patch_hashes)
            .await
    }

    async fn prepare_payload(
        self,
        epoch: Option<Receipt>,
        transfer: bool,
        payload: Option<Payload>,
        bytes: Vec<u8>,
        patch_hashes: Option<Vec<u8>>,
    ) -> Result<PreparedCommit> {
        let mut record = Record {
            cluster_epoch: if transfer {
                self.db
                    .cluster_leadership
                    .as_ref()
                    .map(ClusterLeadership::epoch)
            } else {
                None
            },
            format: if patch_hashes.is_some() {
                4
            } else if epoch.is_some() {
                3
            } else if self.incremental {
                2
            } else {
                1
            },
            epoch,
            ranges: None,
            payload,
            receipt: self.receipt,
            sha256: Sha256::digest(&bytes).into(),
        };
        if let Some(hashes) = patch_hashes {
            let Some(Payload::Patch(mut patch)) = record.payload.take() else {
                unreachable!()
            };
            patch.sign(&self.db, &record, &hashes);
            record.payload = Some(Payload::Patch(patch));
        }
        #[cfg(not(target_arch = "wasm32"))]
        let record = if self.db.paged && record.is_checkpoint() {
            Record {
                ranges: patch::manifest(&self.db, &record, &bytes),
                ..record
            }
        } else {
            record
        };
        if self.db.track_uploads {
            self.db.track_upload(&record).await?;
        }
        if let Err(upload_error) = self
            .db
            .store
            .put_opts(
                &record.path(&self.db.prefix),
                bytes.into(),
                PutMode::Create.into(),
            )
            .await
        {
            // The store may have persisted the payload before the reply was lost.
            // Publish only if the immutable object contains the intended bytes.
            match record.read_verified(&self.db).await {
                Ok(_) => {}
                Err(error @ Error::Invalid(_)) => return Err(error),
                Err(_) => return Err(upload_error.into()),
            }
        }
        Ok(PreparedCommit {
            db: self.db,
            _permit: self.permit,
            record,
        })
    }

    async fn checkpoint_wal(&self) -> Result<()> {
        let mut rows = self
            .connection
            .query("PRAGMA wal_checkpoint(TRUNCATE)", ())
            .await?;
        let row = rows
            .next()
            .await?
            .ok_or_else(|| Error::Invalid("missing checkpoint status".into()))?;
        if row.get::<i64>(0)? != 0 || row.get::<i64>(1)? != row.get::<i64>(2)? {
            return Err(Error::Invalid("incomplete WAL checkpoint".into()));
        }
        drop(rows);
        Ok(())
    }
}

/// A live SQL cursor borrows its transaction so it cannot run across publication.
pub struct Rows<'tx> {
    inner: turso::Rows,
    _transaction: &'tx Transaction,
}

impl Rows<'_> {
    pub async fn next(&mut self) -> Result<Option<Row>> {
        Ok(self.inner.next().await?)
    }
}

struct PreparedCommit {
    _permit: Option<tokio::sync::OwnedRwLockReadGuard<()>>,
    db: Database,
    record: Record,
}

// A cancelled PUT can still reach storage. Wake the mirror even if the
// publication future is dropped or its confirmation read fails.
struct PublicationAttempt<'a>(&'a PreparedCommit);

impl Drop for PublicationAttempt<'_> {
    fn drop(&mut self) {
        let db = &self.0.db;
        db.publications
            .attempted_revision
            .fetch_max(self.0.record.receipt.revision, Ordering::Release);
        db.publications.changed.send_replace(());
    }
}

impl PreparedCommit {
    async fn publish(&self) -> Result<Receipt> {
        let receipt = self.record.receipt;
        // Publish the immutable index blocks before exposing their signed root.
        let bytes = match self.db.external_checkpoint(&self.record).await? {
            Some(record) => record.encode()?,
            None => self.record.encode()?,
        };
        // A cached writer can outlive its cluster role, including while the
        // successor is still restoring this database. Check immediately before
        // the slot PUT. A racing takeover is ordered by the immutable slot.
        if let Some(grant) = &self.db.cluster_leadership {
            grant.verify().await?;
        }
        let _attempt = PublicationAttempt(self);
        match self
            .db
            .store
            .put_opts(
                &self.db.record_path(receipt.revision),
                bytes.into(),
                PutMode::Create.into(),
            )
            .await
        {
            Ok(_) => {}
            // A retry can observe a conflict after the original PUT succeeded.
            // Read the slot before deciding what happened to this transaction.
            Err(source) => match self.db.receipt_at(receipt.revision).await {
                Ok(Some(existing)) if existing == receipt => {}
                Ok(Some(_)) => return Err(Error::Conflict(receipt.revision)),
                _ => return Err(Error::OutcomeUnknown { receipt, source }),
            },
        }
        if self.db.paged && self.record.ranges.is_some() && self.record.is_checkpoint() {
            CheckpointIndex::shared(&self.db).save(receipt).await;
        }
        self.db.index_published_patch(&self.record).await;
        Ok(receipt)
    }
}

#[cfg(test)]
mod tests;
