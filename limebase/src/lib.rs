//! Turso SQL databases with encrypted object-store persistence.
//!
//! Open a [`Database`] with an object store, a prefix, and a 32-byte key.
//! A transaction reads a pinned snapshot. [`Transaction::commit`] returns a
//! [`Receipt`] once its publication is durable in the store.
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
#[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
mod quorum;
#[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
pub use cluster::ClusterConfig;
#[cfg(all(feature = "http", not(target_arch = "wasm32")))]
pub mod http;
#[cfg(all(feature = "http", not(target_arch = "wasm32")))]
pub use http::{Limebase, LimebaseConfig};
#[cfg(not(target_arch = "wasm32"))]
pub mod sql;

mod checkpoint_blocks;
mod checkpoint_index;
mod cleanup;
mod cluster_lease;
mod commit_group;
pub use cleanup::CleanupReport;
pub use cluster_lease::{
    ClusterDirectory, ClusterElection, ClusterElectionStatus, ClusterLeadership, ClusterMember,
};
mod image;
#[cfg(not(target_arch = "wasm32"))]
mod local_publication;
#[cfg(not(target_arch = "wasm32"))]
pub use local_publication::open_local_store;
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
mod publication;
mod snapshot;
mod storage;
mod storage_owner;
mod transaction;
pub use transaction::Rows;
mod writer_cache;
pub use replica::{PublishedChange, ReadReplica};

use checkpoint_index::CheckpointIndex;
#[cfg(test)]
use storage::Payload;
use storage::{History, Record};

use replica_seed::ReplicaBase;
use std::sync::{Arc, Mutex, OnceLock, atomic::AtomicU64};

/// Logging interface accepted by [`Database::with_logger`].
pub use log;

/// Object store types accepted by [`Database::new`].
pub use object_store;

use object_store::{ObjectStore, path::Path};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use turso::{Connection, IntoParams};
use uuid::Uuid;

#[derive(Debug, Error)]
pub enum Error {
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
    #[cfg(not(target_arch = "wasm32"))]
    journal: Mutex<local_publication::JournalIndex>,
    groups: Mutex<commit_group::Directory>,
    #[cfg(all(unix, not(target_arch = "wasm32")))]
    synced_directories: Mutex<local_publication::SyncedDirectories>,
    #[cfg(all(test, not(target_arch = "wasm32")))]
    local_sync_probe: Mutex<Option<local_publication::SyncProbe>>,
    #[cfg(not(target_arch = "wasm32"))]
    index: Mutex<checkpoint_index::IndexWork>,
    changed: tokio::sync::watch::Sender<()>,
    attempted_revision: AtomicU64,
    #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
    last_inline: Mutex<Option<replica::InlinePublication>>,
}

#[derive(Clone)]
pub struct Database {
    logger: Option<Arc<dyn log::Log>>,
    store: Arc<dyn ObjectStore>,
    #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
    quorum_store: Option<(Arc<cluster::QuorumStore>, Path)>,
    #[cfg(not(target_arch = "wasm32"))]
    local_store: Option<Arc<object_store::local::LocalFileSystem>>,
    #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
    fixed_disk_lock: Option<Arc<std::fs::File>>,
    prefix: Path,
    key: [u8; 32],
    direct_storage: Arc<tokio::sync::OnceCell<()>>,
    writer_epoch: Option<Receipt>,
    #[cfg(not(target_arch = "wasm32"))]
    mvcc: Arc<tokio::sync::Mutex<std::sync::Weak<mvcc::Writer>>>,
    cluster_leadership: Option<Arc<ClusterLeadership>>,
    // Only the exact database epoch restored from the archive may be superseded
    // by a fresh quorum's first lease, whose term counter starts over.
    restored_epoch: Arc<OnceLock<Option<Receipt>>>,
    publications: Arc<PublicationProgress>,
    #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
    frozen_groups: Option<commit_group::Directory>,
    admission: Arc<tokio::sync::RwLock<()>>,
    read_only: bool,
    pinned_history: Option<Arc<History>>,
    replica_ready: Option<Arc<replica::ReplicaReadiness>>,
    replica_base: Arc<OnceLock<ReplicaBase>>,
    replica_source: Option<Arc<dyn ObjectStore>>,
    writer_cache: Option<Arc<writer_cache::WriterCache>>,
    track_uploads: bool,
    paged: bool,
    read_cache: Arc<Mutex<History>>,
    epoch_cache: Arc<Mutex<History>>,
    read_cache_bytes: usize,
    index_blocks: Arc<Mutex<checkpoint_blocks::BlockCache>>,
    checkpoint_index: Option<Arc<CheckpointIndex>>,
}

impl Database {
    #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
    fn on_replicated_store(&self, store: &Arc<cluster::QuorumStore>, namespace: Path) -> Self {
        let view = object_store::prefix::PrefixStore::new(
            store.clone() as Arc<dyn ObjectStore>,
            namespace.clone(),
        );
        let mut db = Self::new(Arc::new(view), self.prefix.clone(), self.key)
            .with_read_cache_bytes(self.read_cache_bytes);
        db.quorum_store = Some((store.clone(), namespace));
        db.logger.clone_from(&self.logger);
        db.track_uploads = self.track_uploads;
        db.paged = self.paged;
        db.checkpoint_index = self.checkpoint_index.clone();
        db
    }

    /// Send Limebase diagnostics from this handle and its descendants to the
    /// supplied logger. Clones made before this call retain their own configuration.
    /// The logger can be called concurrently, including from background tasks.
    pub fn with_logger(mut self, logger: Arc<dyn log::Log>) -> Self {
        self.logger = Some(logger);
        self
    }

    #[cfg(not(target_arch = "wasm32"))]
    #[track_caller]
    fn warn(&self, target: &'static str, message: std::fmt::Arguments<'_>) {
        if let Some(logger) = &self.logger {
            let source = std::panic::Location::caller();
            let record = log::Record::builder()
                .level(log::Level::Warn)
                .target(target)
                .module_path_static(Some(target))
                .file(Some(source.file()))
                .line(Some(source.line()))
                .args(message)
                .build();
            if logger.enabled(record.metadata()) {
                logger.log(&record);
            }
        } else {
            eprintln!("{message}");
        }
    }

    /// Object-store namespace containing this database's durable history.
    pub fn storage_prefix(&self) -> &Path {
        &self.prefix
    }

    /// Whether both handles use the same configured object-store instance.
    pub fn shares_store_with(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.store, &other.store) || self.store_identity() == other.store_identity()
    }

    fn store_identity(&self) -> *const () {
        #[cfg(not(target_arch = "wasm32"))]
        if let Some(local) = &self.local_store {
            return Arc::as_ptr(local).cast::<()>();
        }
        Arc::as_ptr(&self.store).cast::<()>()
    }

    /// Use one stable object prefix and one externally held key per database.
    /// The caller supplies the configured store and encryption key for this handle.
    /// The store must support strongly consistent reads and durable, atomic create-only PUTs.
    #[cfg_attr(
        not(target_arch = "wasm32"),
        doc = "Use [`Database::new_local`] for authoritative filesystem storage."
    )]
    pub fn new(store: Arc<dyn ObjectStore>, prefix: Path, key: [u8; 32]) -> Self {
        Self {
            logger: None,
            store,
            #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
            quorum_store: None,
            #[cfg(not(target_arch = "wasm32"))]
            local_store: None,
            #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
            fixed_disk_lock: None,
            prefix,
            key,
            direct_storage: Default::default(),
            writer_epoch: None,
            #[cfg(not(target_arch = "wasm32"))]
            mvcc: Arc::default(),
            cluster_leadership: None,
            restored_epoch: Default::default(),
            #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
            frozen_groups: None,
            publications: Arc::new(PublicationProgress {
                #[cfg(not(target_arch = "wasm32"))]
                journal: Mutex::default(),
                groups: Mutex::default(),
                #[cfg(all(unix, not(target_arch = "wasm32")))]
                synced_directories: Mutex::default(),
                #[cfg(all(test, not(target_arch = "wasm32")))]
                local_sync_probe: Mutex::default(),
                #[cfg(not(target_arch = "wasm32"))]
                index: Mutex::default(),
                changed: tokio::sync::watch::Sender::new(()),
                attempted_revision: AtomicU64::new(0),
                #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
                last_inline: Mutex::default(),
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
            read_cache: Arc::default(),
            epoch_cache: Arc::default(),
            read_cache_bytes: 16 * 1024 * 1024,
            index_blocks: Arc::default(),
            checkpoint_index: None,
        }
    }

    /// Use an authoritative local directory on a filesystem supporting durable
    /// file and directory sync. [`open_local_store`] can provision its durable root.
    /// Keep its path, ancestors, and managed directories in place while open.
    /// After an offline move or restore, open a fresh store at its destination.
    /// Shared cluster elections implement conditional lease updates with
    /// process-shared file locks and atomic rename.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn new_local(
        store: Arc<object_store::local::LocalFileSystem>,
        prefix: Path,
        key: [u8; 32],
    ) -> Self {
        let mut db = Self::new(store.clone(), prefix, key);
        db.store = Arc::new(local_publication::JournalStore::new(
            store.clone(),
            db.prefix.clone(),
            db.publications.clone(),
        ));
        db.local_store = Some(store);
        db
    }

    /// Set the cache budget for external checkpoint payloads (default 16 MiB).
    /// The SQL service uses the same budget for its reusable read image per source.
    /// Zero disables both caches. The history cursor also retains recent commit
    /// records, including up to 64 KiB of inline data per small patch.
    /// This handle starts with an empty cache and subsequent clones share it.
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

    /// Publish range checksums on nonempty checkpoints and fetch verified ranges on first read.
    /// Paged I/O uses [`tokio::task::block_in_place`] on multithreaded runtimes.
    /// Use ordinary Tokio tasks for paged transactions when embedding with a `LocalSet`.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn with_paged_checkpoints(mut self) -> Self {
        self.paged = true;
        self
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
    parent: Option<Receipt>,
    receipt: Receipt,
}

struct PreparedCommit {
    _permit: Option<tokio::sync::OwnedRwLockReadGuard<()>>,
    db: Database,
    record: Record,
}

#[cfg(test)]
mod tests;
