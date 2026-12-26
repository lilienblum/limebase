//! Encrypted native MVCC storage. SQL and its public receipt share one engine
//! transaction. Readers enter at a flushed boundary and pin that SQL snapshot.
use crate::{Database, Error, Receipt, Result, Transaction};
#[cfg(test)]
use std::sync::atomic::AtomicBool;
use std::{
    fs::{File, OpenOptions},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::{
    runtime::Handle,
    sync::{RwLock, mpsc, oneshot},
};
use turso::{Builder, Connection, EncryptionOpts};
use uuid::Uuid;

mod read_pool;
#[cfg(feature = "cluster")]
mod receipts;
use read_pool::ReadPool;

const NATIVE_OWNER: Uuid = Uuid::from_u128(0x4c696d65_6261_5365_8000_000000000001);
const GROUP_SIZE: usize = 16;
#[cfg(feature = "ha")]
pub(crate) const RAFT_GROUP_SIZE: usize = 32;
const GROUP_LINGER: Duration = Duration::from_millis(3);
const RECENT_CONTENTION: Duration = Duration::from_millis(40);
const CHECKPOINT_BYTES: u64 = 16 * 1024 * 1024;

struct State {
    #[cfg(feature = "cluster")]
    draining: Option<tokio::sync::watch::Receiver<()>>,
    #[cfg(feature = "cluster")]
    copy_pressure: Option<tokio::sync::watch::Receiver<()>>,
    #[cfg(feature = "cluster")]
    checkpoint_retries: u32,
    #[cfg(feature = "cluster")]
    last_application_write: Option<u64>,
    #[cfg(feature = "cluster")]
    peer_checkpoint: Option<crate::native_archive::Capture>,
    head: Option<Receipt>,
    available: bool,
}

#[cfg(feature = "cluster")]
const DRAIN_BUDGET: Duration = Duration::from_millis(20);

#[cfg(feature = "cluster")]
impl State {
    // Only a holder of captures may initiate a drain.
    fn pause_admissions(&mut self) -> tokio::sync::watch::Sender<()> {
        let (tx, wait) = tokio::sync::watch::channel(());
        self.draining = Some(wait);
        tx
    }
}

#[derive(Clone, Copy)]
pub(super) enum Begin {
    Read,
    Deferred,
    Exclusive,
    Concurrent,
}

pub(super) struct NativePrimary {
    engine: turso::Database,
    flush: Connection,
    readers: ReadPool,
    state: RwLock<State>,
    #[cfg(feature = "cluster")]
    pub(crate) captures: Arc<tokio::sync::Mutex<()>>,
    #[cfg(all(test, feature = "cluster"))]
    pause_copy: Mutex<Option<(oneshot::Sender<()>, oneshot::Receiver<()>)>>,
    writer_starts: AtomicUsize,
    commits: Mutex<mpsc::Sender<Request>>,
    directory: PathBuf,
    #[cfg(feature = "cluster")]
    pub(super) backup_source: std::sync::OnceLock<Uuid>,
    // Release after every field that can still use the engine.
    _lock: PrimaryLock,
    #[cfg(feature = "ha")]
    pub(crate) quorum: std::sync::OnceLock<crate::ha::Feed>,
    #[cfg(test)]
    fail_next_group_flush: AtomicBool,
}

struct PrimaryLock(File);

impl Drop for PrimaryLock {
    fn drop(&mut self) {
        // On Unix a concurrent fork can retain the open file description
        // until exec. Closing our descriptor alone can delay an immediate reopen.
        let _ = self.0.unlock();
    }
}

type CommitReply = (oneshot::Sender<Result<Receipt>>, Result<Receipt>);

struct Request {
    db: Database,
    conn: Connection,
    id: Uuid,
    revision: Arc<AtomicU64>,
    done: oneshot::Sender<Result<Receipt>>,
}

fn unavailable() -> Error {
    Error::Invalid("native commit state is uncertain; reopen the database to recover".into())
}

fn uncertain(receipt: Receipt, message: impl ToString) -> Error {
    Error::OutcomeUnknown {
        receipt,
        source: object_store::Error::Generic {
            store: "Turso native log",
            source: std::io::Error::other(message.to_string()).into(),
        },
    }
}

async fn pragma(conn: &Connection, sql: &str) -> Result<()> {
    let mut rows = conn.query(sql, ()).await?;
    while rows.next().await?.is_some() {}
    Ok(())
}

/// Turso's disk-backed TEMP database does not inherit the main encryption key.
/// Set this on every application connection before any BEGIN or SQL preparation.
pub(crate) async fn connect_native_sql(engine: &turso::Database) -> Result<turso::Connection> {
    let connection = engine.connect()?;
    pragma(&connection, "PRAGMA temp_store=MEMORY").await?;
    Ok(connection)
}

impl Database {
    /// Open or create an encrypted Turso database in a dedicated directory.
    /// Only one process can open it at a time. Clones share one writer.
    /// Successful commits include a full log flush.
    pub async fn open(directory: impl AsRef<Path>, key: [u8; 32]) -> Result<Self> {
        Self::open_primary(directory.as_ref(), key, false, None).await
    }

    // Only an authenticated, privately staged archive restore contains
    // a legitimate image before the new disk has claimed its owner.
    #[cfg(feature = "cluster")]
    pub(crate) async fn open_restored(staged: &tempfile::TempDir, key: [u8; 32]) -> Result<Self> {
        Self::open_primary(staged.path(), key, true, None).await
    }

    #[cfg(feature = "ha")]
    pub(crate) async fn open_voter(
        directory: &Path,
        key: [u8; 32],
        io: Arc<dyn turso::core::IO>,
    ) -> Result<Self> {
        Self::open_primary(directory, key, true, Some(io)).await
    }

    async fn open_primary(
        directory: &Path,
        key: [u8; 32],
        restoring: bool,
        io: Option<Arc<dyn turso::core::IO>>,
    ) -> Result<Self> {
        let store = Arc::new(crate::open_local_store(directory)?);
        let mut db = Self::new(store.clone(), Default::default(), key);
        db.local_store = Some(store);
        if !restoring {
            crate::storage_owner::check_disk_format(directory)?;
        }
        db.open_native_directory(directory, io).await
    }

    #[cfg(feature = "cluster")]
    pub(crate) fn check_node_directory(directory: &Path) -> Result<()> {
        crate::storage_owner::check_disk_format(&directory.join("data"))?;
        for marker in [
            "commits",
            "journal",
            "main.db",
            "main.db-wal",
            "main.db-log",
            "storage-owner",
            ".limebase-native.lock",
            ".limebase-native-source",
        ] {
            if directory.join(marker).try_exists()? {
                return Err(Error::Invalid(
                    "node directory overlaps another database or backup".into(),
                ));
            }
        }
        Ok(())
    }

    /// Open a standalone primary's `data/` directory.
    /// The same files can seed a configured primary with an empty archive.
    #[cfg(feature = "http")]
    pub async fn open_node(directory: impl AsRef<Path>, key: [u8; 32]) -> Result<Self> {
        crate::open_local_store(&directory)?;
        let directory = directory.as_ref().canonicalize()?;
        Self::check_standalone_node_directory(&directory)?;
        Self::open(directory.join("data"), key).await
    }

    #[cfg(feature = "http")]
    pub(crate) fn check_standalone_node_directory(directory: &Path) -> Result<()> {
        Self::check_node_directory(directory)?;
        if crate::cluster::DatabaseName::retained(directory)? {
            return Err(Error::Invalid(
                "this disk belongs to a configured node; use its primary and archive settings"
                    .into(),
            ));
        }
        if directory.join("control").try_exists()? || directory.join("archive").try_exists()? {
            return Err(Error::Invalid(
                "configured node control or archive directory requires its role marker".into(),
            ));
        }
        Ok(())
    }

    /// Open the local storage for on-demand databases without opening a SQL database.
    #[cfg(feature = "http")]
    pub fn open_catalog(directory: impl AsRef<Path>, key: [u8; 32]) -> Result<Self> {
        let directory = directory.as_ref();
        let store = Arc::new(crate::open_local_store(directory)?);
        let mut db = Self::new_local(store, Default::default(), key);
        db.native_catalog_directory = Some(directory.canonicalize()?.into());
        Ok(db)
    }

    #[cfg(feature = "http")]
    pub(crate) async fn open_native_named(
        &self,
        root: &Path,
        name: &crate::cluster::DatabaseName,
    ) -> Result<Self> {
        let mut db = Self::open_node(name.replica_directory(root), self.key).await?;
        db.logger.clone_from(&self.logger);
        db.query_limits = self.query_limits;
        Ok(db.with_read_cache_bytes(self.read_cache_bytes))
    }

    async fn open_native_directory(
        mut self,
        directory: &Path,
        io: Option<Arc<dyn turso::core::IO>>,
    ) -> Result<Self> {
        let key = self.key;
        let directory = directory.canonicalize()?;
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(directory.join(".limebase-native.lock"))?;
        lock.try_lock().map_err(std::io::Error::from)?;
        // A journal or an archive must never be interpreted as an empty native primary.
        let mut stale_backup = None;
        for entry in std::fs::read_dir(&directory)? {
            let entry = entry?;
            if entry
                .file_name()
                .to_str()
                .is_some_and(|name| crate::storage_owner::CATALOG_DIRECTORIES.contains(&name))
                && entry.file_type()?.is_dir()
            {
                // The HTTP catalog owns the named databases below this directory.
                continue;
            }
            if entry.file_name() == ".limebase-native-backup" && entry.file_type()?.is_dir() {
                if self.read_owner().await? != Some(NATIVE_OWNER) {
                    return Err(Error::Invalid(
                        "unowned native backup staging directory".into(),
                    ));
                }
                stale_backup = Some(entry.path());
                continue;
            }
            // A terminated create-only object installation can leave its private
            // staging file. The object store also ignores this reserved suffix.
            if entry.file_type()?.is_file()
                && entry
                    .file_name()
                    .to_str()
                    .is_some_and(|s| s.starts_with(".tmp") && s.ends_with("#0"))
            {
                continue;
            }
            if !entry.file_type()?.is_file()
                || !matches!(
                    entry.file_name().to_str(),
                    Some(
                        "main.db"
                            | "main.db-log"
                            | "main.db-wal"
                            | "main.db-shm"
                            | "storage-owner"
                            | ".limebase-native.lock"
                            | ".limebase-native-source"
                            | ".limebase-snapshot"
                            | ".limebase-archive-import"
                    )
                )
            {
                return Err(Error::Invalid(
                    "native primary requires a dedicated database directory".into(),
                ));
            }
        }
        // Compete with a simultaneous journal/archive initializer at the same
        // immutable key. No engine file may be created before this claim.
        if self.claim_owner(NATIVE_OWNER).await? != NATIVE_OWNER {
            return Err(Error::Invalid(
                "directory belongs to another storage mode".into(),
            ));
        }
        let path = directory.join("main.db");
        if !path.try_exists()?
            && (directory.join("main.db-log").try_exists()?
                || directory.join("main.db-wal").try_exists()?
                || directory.join(".limebase-native-source").try_exists()?)
        {
            return Err(Error::Invalid(
                "native database is missing its checkpoint".into(),
            ));
        }
        let filename = path
            .to_str()
            .ok_or_else(|| Error::Invalid("invalid native database path".into()))?;
        let builder = || {
            let builder = Builder::new_local(filename);
            let builder = match &io {
                Some(io) => builder.with_io_impl(io.clone()),
                None => builder,
            };
            builder
                .experimental_encryption(true)
                .with_encryption(EncryptionOpts {
                    cipher: "aes256gcm".into(),
                    hexkey: hex::encode(key),
                })
        };
        // Opening for replication converts the file to MVCC. Validate existing
        // files first so rejecting a foreign database leaves its journal mode intact.
        const APPLICATION_ID: i64 = 0x4c696d65;
        let initialize = if path.try_exists()? {
            let engine = builder().build().await?;
            let flush = connect_native_sql(&engine).await?;
            let application_id: i64 = flush
                .query("PRAGMA application_id", ())
                .await?
                .next()
                .await?
                .ok_or_else(|| Error::Invalid("missing native application ID".into()))?
                .get(0)?;
            let initialize = application_id != APPLICATION_ID;
            if initialize {
                let mut schema = flush
                    .query("SELECT name FROM main.sqlite_schema", ())
                    .await?;
                let mut has_metadata = false;
                let mut has_user_schema = false;
                while let Some(row) = schema.next().await? {
                    if row.get::<String>(0)? == "__turso_internal_mvcc_meta" {
                        has_metadata = true;
                    } else {
                        has_user_schema = true;
                    }
                }
                drop(schema);
                if application_id != 0
                    || has_user_schema
                    || directory.join(".limebase-native-source").try_exists()?
                    || (has_metadata && flush.latest_mvcc_commit_receipt()?.is_some())
                {
                    return Err(Error::Invalid("unrecognized native database file".into()));
                }
            }
            initialize
        } else {
            true
        };
        let engine = turso::local::open_for_replication(builder()).await?;
        let flush = connect_native_sql(&engine).await?;
        pragma(&flush, "PRAGMA fullfsync=1").await?;
        pragma(&flush, "PRAGMA synchronous=FULL").await?;
        pragma(&flush, "PRAGMA mvcc_checkpoint_threshold=-1").await?;
        if initialize {
            pragma(&flush, &format!("PRAGMA application_id={APPLICATION_ID}")).await?;
        }
        let head = flush
            .latest_mvcc_commit_receipt()?
            .map(|(revision, id)| Receipt {
                revision,
                id: Uuid::from_bytes(id),
            });
        if head.is_some() {
            flush.sync_mvcc_commit_log()?;
        }
        if let Some(stale) = stale_backup {
            std::fs::remove_dir_all(stale)?;
        }
        crate::local_publication::open_directory(&directory)?.sync_all()?;
        let primary = Arc::new(NativePrimary {
            engine,
            flush,
            readers: ReadPool::new(),
            #[cfg(feature = "cluster")]
            captures: Default::default(),
            #[cfg(all(test, feature = "cluster"))]
            pause_copy: Default::default(),
            state: RwLock::new(State {
                #[cfg(feature = "cluster")]
                draining: None,
                #[cfg(feature = "cluster")]
                copy_pressure: None,
                #[cfg(feature = "cluster")]
                checkpoint_retries: 0,
                #[cfg(feature = "cluster")]
                last_application_write: None,
                #[cfg(feature = "cluster")]
                peer_checkpoint: None,
                head,
                available: true,
            }),
            writer_starts: AtomicUsize::new(0),
            commits: Mutex::new(NativePrimary::start_commit_worker(&Handle::current())),
            directory,
            #[cfg(feature = "cluster")]
            backup_source: Default::default(),
            _lock: PrimaryLock(lock),
            #[cfg(feature = "ha")]
            quorum: Default::default(),
            #[cfg(test)]
            fail_next_group_flush: AtomicBool::new(false),
        });
        self.publications
            .attempted_revision
            .store(head.map_or(0, |r| r.revision), Ordering::Release);
        self.native_primary = Some(primary);
        Ok(self)
    }
}

// Writers that pinned their snapshot before admission closed can finish
// during staging. Pick them up in FIFO order without waiting under the write
// lock. Keep the existing group size bound and the standalone policy.
#[cfg(feature = "ha")]
fn raft_commit_group<T>(
    group: Vec<T>,
    queue: &mut mpsc::Receiver<T>,
    replicated: bool,
) -> impl Iterator<Item = T> {
    let slots = if replicated {
        RAFT_GROUP_SIZE - group.len()
    } else {
        0
    };
    group
        .into_iter()
        .chain(std::iter::from_fn(|| queue.try_recv().ok()).take(slots))
}

impl NativePrimary {
    fn start_commit_worker(runtime: &Handle) -> mpsc::Sender<Request> {
        let (commits, mut queue) = mpsc::channel::<Request>(64);
        runtime.spawn(async move {
            let mut previous_wave = None::<(Instant, usize)>;
            let mut replies = Vec::new();
            while let Some(first) = queue.recv().await {
                let primary = first.db.native_primary.clone().expect("native request");
                let limit = GROUP_SIZE;
                #[cfg(feature = "ha")]
                let limit = if primary.quorum.get().is_some() {
                    RAFT_GROUP_SIZE
                } else {
                    limit
                };
                let mut group = vec![first];
                // Count fresh admissions since the previous wave was sealed. A
                // transaction that stays open contributes to one estimate only.
                let writers = primary.writer_starts.load(Ordering::Relaxed);
                let recent_target = previous_wave
                    .filter(|(at, _)| at.elapsed() < RECENT_CONTENTION)
                    .map_or(1, |(_, count)| count);
                let expected = writers.max(recent_target).min(limit);
                while group.len() < limit {
                    match queue.try_recv() {
                        Ok(request) => group.push(request),
                        Err(_) => break,
                    }
                }
                if group.len() < expected {
                    let deadline = futures_timer::Delay::new(GROUP_LINGER);
                    tokio::pin!(deadline);
                    while group.len() < expected {
                        tokio::select! {
                            biased;
                            _ = &mut deadline => break,
                            next = queue.recv() => match next {
                                Some(request) => group.push(request),
                                None => break,
                            },
                        }
                    }
                }
                primary.writer_starts.swap(0, Ordering::Relaxed);
                previous_wave = (group.len() > 1).then(|| (Instant::now(), group.len()));
                #[cfg(feature = "ha")]
                let group = raft_commit_group(group, &mut queue, primary.quorum.get().is_some());
                primary.finish(group, &mut replies).await;
                // A caller can drop its last handle and reopen this directory as soon
                // as it receives the receipt. Release the worker's ownership first.
                drop(primary);
                for (done, result) in replies.drain(..) {
                    let _ = done.send(result);
                }
            }
        });
        commits
    }

    fn commit_sender(&self) -> Result<mpsc::Sender<Request>> {
        let mut commits = self.commits.lock().unwrap();
        if commits.is_closed() {
            let runtime = Handle::try_current().map_err(|_| unavailable())?;
            *commits = Self::start_commit_worker(&runtime);
        }
        Ok(commits.clone())
    }
}

impl Transaction {
    /// Called only after a successful standalone SELECT on a native read handle.
    /// Cancellation or an unsuccessful reset drops the connection.
    pub(super) async fn finish_primary_read(self, foreign_keys: bool) -> Result<()> {
        if let Some(primary) = &self.db.native_primary {
            debug_assert!(self.db.is_read_only());
            self.connection
                .prepare_cached("ROLLBACK")
                .await?
                .execute(())
                .await?;
            if self.connection.is_autocommit()? {
                if foreign_keys {
                    pragma(&self.connection, "PRAGMA foreign_keys=OFF").await?;
                }
                primary.readers.put(self.connection);
            }
        }
        Ok(())
    }
}

impl NativePrimary {
    pub(super) fn directory(&self) -> &Path {
        &self.directory
    }

    #[cfg(feature = "cluster")]
    pub(super) async fn head(&self) -> Result<Option<Receipt>> {
        let state = self.state.read().await;
        if !state.available {
            return Err(unavailable());
        }
        Ok(state.head)
    }

    #[cfg(feature = "cluster")]
    /// Reopening a writer and pruning receipts do not start a new backup interval.
    pub(crate) async fn last_application_write(&self) -> Option<u64> {
        self.state.read().await.last_application_write
    }

    pub(super) async fn receipt_at(&self, revision: u64) -> Result<Option<Receipt>> {
        let state = self.state.read().await;
        if !state.available {
            return Err(unavailable());
        }
        if state.head.is_none_or(|r| r.revision < revision) {
            return Ok(None);
        }
        let conn = self.engine.connect()?;
        let receipt = conn.mvcc_commit_receipt(revision)?;
        if revision != 0 && receipt.is_none() {
            return Err(Error::ReceiptUnavailable(revision));
        }
        Ok(receipt.map(|id| Receipt {
            revision,
            id: Uuid::from_bytes(id),
        }))
    }

    pub(super) async fn begin(
        &self,
        db: &Database,
        mode: Begin,
        foreign_keys: bool,
    ) -> Result<Transaction> {
        // An exclusive BEGIN may race the engine finishing maintenance.
        // Retry only a definite Busy at admission, before any application
        // statement or KV expiry calculation. Drop the connection and all
        // locks between attempts. Never repeat a transaction or its COMMIT.
        let mut retries = 0;
        loop {
            match self.begin_once(db, mode, foreign_keys).await {
                Err(Error::Sql(turso::Error::Busy(_)))
                    if matches!(mode, Begin::Exclusive) && retries < 5 =>
                {
                    tokio::time::sleep(Duration::from_millis(1 << retries)).await;
                    retries += 1;
                }
                result => return result,
            }
        }
    }

    async fn begin_once(
        &self,
        db: &Database,
        mode: Begin,
        foreign_keys: bool,
    ) -> Result<Transaction> {
        let mut handle = db.clone();
        handle.read_only |= matches!(mode, Begin::Read);
        if !handle.is_read_only() {
            self.writer_starts.fetch_add(1, Ordering::Relaxed);
        }
        #[cfg(feature = "cluster")]
        let state = loop {
            let state = self.state.read().await;
            let wait = state
                .draining
                .as_ref()
                .filter(|gate| gate.has_changed().is_ok())
                .or_else(|| {
                    if handle.is_read_only() {
                        None
                    } else {
                        state.copy_pressure.as_ref()
                    }
                });
            let Some(wait) = wait else {
                break state;
            };
            if wait.has_changed().is_err() {
                // Capture was cancelled. Its sender was dropped.
                break state;
            }
            let mut wait = wait.clone();
            drop(state);
            let _ = wait.changed().await;
        };
        #[cfg(not(feature = "cluster"))]
        let state = self.state.read().await;
        if !state.available {
            return Err(unavailable());
        }
        // Connection setup executes SQL too. In particular, its PRAGMAs
        // must not race the exclusive checkpoint or a maintenance reservation.
        let idle = if matches!(mode, Begin::Read) {
            self.readers.take()
        } else {
            None
        };
        let conn = if let Some(conn) = idle {
            conn
        } else {
            let conn = connect_native_sql(&self.engine).await?;
            if handle.is_read_only() {
                pragma(&conn, "PRAGMA query_only=1").await?;
            } else {
                pragma(&conn, "PRAGMA fullfsync=1").await?;
                pragma(&conn, "PRAGMA synchronous=OFF").await?;
            }
            conn
        };
        if foreign_keys {
            pragma(&conn, "PRAGMA foreign_keys=ON").await?;
        }
        let revision = state
            .head
            .map_or(0, |r| r.revision)
            .checked_add(1)
            .ok_or_else(|| Error::Invalid("revision overflow".into()))?;
        match mode {
            Begin::Read => conn.prepare_cached("BEGIN").await?.execute(()).await?,
            Begin::Concurrent => conn.execute("BEGIN CONCURRENT", ()).await?,
            Begin::Exclusive => conn.execute("BEGIN IMMEDIATE", ()).await?,
            Begin::Deferred => conn.execute("BEGIN", ()).await?,
        };
        if !matches!(mode, Begin::Exclusive) {
            crate::mvcc::pin_snapshot(&conn).await?;
        }
        Ok(Transaction {
            db: handle,
            connection: conn,
            image: None,
            concurrent: None,
            parent: state.head,
            receipt: Receipt {
                revision,
                id: Uuid::new_v4(),
            },
        })
    }

    pub(super) fn can_resume(&self, error: &Error) -> bool {
        matches!(error, Error::Sql(turso::Error::Constraint(_)))
    }

    pub(super) async fn commit(&self, tx: &Transaction) -> Result<Receipt> {
        if tx.db.read_only {
            return Err(Error::ReadOnly);
        }
        if !tx.is_active()? {
            return Err(Error::Invalid("native transaction has ended".into()));
        }
        let (done, response) = oneshot::channel();
        let revision = Arc::new(AtomicU64::new(0));
        let request = Request {
            db: tx.db.clone(),
            conn: tx.connection.clone(),
            id: tx.receipt.id,
            revision: revision.clone(),
            done,
        };
        if let Err(unsent) = self.commit_sender()?.send(request).await {
            // Only a send rejected by a stopped worker can be submitted again.
            self.commit_sender()?
                .send(unsent.0)
                .await
                .map_err(|_| unavailable())?;
        }
        response.await.unwrap_or_else(|e| {
            let revision = revision.load(Ordering::Acquire);
            if revision == 0 {
                return Err(unavailable());
            }
            Err(uncertain(
                Receipt {
                    revision,
                    id: tx.receipt.id,
                },
                e,
            ))
        })
    }

    async fn finish(
        &self,
        requests: impl IntoIterator<Item = Request>,
        replies: &mut Vec<CommitReply>,
    ) {
        let mut state = self.state.write().await;
        if !state.available {
            for request in requests {
                replies.push((request.done, Err(unavailable())));
            }
            return;
        }
        // Cancellation or an ambiguous I/O failure leaves the handle closed.
        // No reader may acquire a snapshot between a private COMMIT and fsync.
        state.available = false;
        let previous = state.head.map_or(0, |r| r.revision);
        let mut next = previous;
        let mut pending = Vec::new();
        let mut failure = None;
        for request in requests {
            if failure.is_some() {
                replies.push((request.done, Err(unavailable())));
                continue;
            }
            let Some(revision) = next.checked_add(1) else {
                replies.push((
                    request.done,
                    Err(Error::Invalid("revision overflow".into())),
                ));
                continue;
            };
            let receipt = Receipt {
                revision,
                id: request.id,
            };
            request.revision.store(revision, Ordering::Release);
            match stage_and_commit(&request.conn, receipt).await {
                Ok(()) => {
                    next = revision;
                    pending.push((request, receipt));
                }
                Err(CommitFailure::Rejected(e)) => {
                    replies.push((request.done, Err(e)));
                }
                Err(CommitFailure::Unknown(e)) => {
                    failure = Some(e.to_string());
                    replies.push((request.done, Err(uncertain(receipt, e))));
                }
            }
        }
        if !pending.is_empty() && failure.is_none() {
            #[cfg(feature = "ha")]
            let started = Instant::now();
            failure = self.flush_group().err().map(|e| e.to_string());
            #[cfg(feature = "ha")]
            if let Some(feed) = self.quorum.get() {
                feed.timing().native_sync.record(started);
            }
            if previous == 0 && failure.is_none() {
                failure = crate::local_publication::open_directory(&self.directory)
                    .and_then(|f| f.sync_all())
                    .err()
                    .map(|e| e.to_string());
            }
        }
        // Under the admission barrier the private Turso result cannot be
        // read, archived, or acknowledged until a majority has persisted it.
        #[cfg(feature = "ha")]
        let mut rotate = false;
        #[cfg(feature = "ha")]
        if failure.is_none()
            && let Some(feed) = self.quorum.get()
            && let Some((_, receipt)) = pending.last()
        {
            let started = Instant::now();
            let result = feed.append(&self.flush, *receipt, true).await;
            feed.timing().replication.record(started);
            match result {
                Ok(due) => rotate = due,
                Err(e) => failure = Some(e.to_string()),
            }
        }
        if let Some(cause) = failure {
            #[cfg(feature = "ha")]
            if let Some(feed) = self.quorum.get() {
                feed.retire();
            }
            for (request, receipt) in pending {
                replies.push((request.done, Err(uncertain(receipt, &cause))));
            }
            return;
        }
        if let Some((request, receipt)) = pending.last() {
            #[cfg(feature = "cluster")]
            {
                state.last_application_write = Some(receipt.revision);
            }
            state.head = Some(*receipt);
            request
                .db
                .publications
                .attempted_revision
                .store(receipt.revision, Ordering::Release);
            request.db.publications.changed.send_replace(());
        }
        for (request, receipt) in pending {
            replies.push((request.done, Ok(receipt)));
        }
        #[cfg(feature = "ha")]
        if let Some(feed) = self.quorum.get() {
            if rotate {
                // The group is durable and the directory belongs to this
                // voter. Complete callers before checkpoint I/O. Keep the
                // gate closed until the new base is itself committed.
                for (done, result) in replies.drain(..) {
                    let _ = done.send(result);
                }
                if self.rotate_feed(feed, state.head, false).await.is_err() {
                    feed.retire();
                    return;
                }
            }
            state.available = true;
            return;
        }
        if next / 128 != previous / 128
            && std::fs::metadata(self.directory.join("main.db-log"))
                .is_ok_and(|m| m.len() >= CHECKPOINT_BYTES)
        {
            // Retry a busy checkpoint after the next interval. Report hard failures
            // on the next operation instead of extending an uncertain history.
            // Never wait on captures while holding state. A copy needs to
            // reacquire state to validate its generation and release the pin.
            #[cfg(feature = "cluster")]
            let checkpoint = match self.captures.try_lock() {
                Ok(_guard) => self.checkpoint().await,
                Err(_) => Ok(false),
            };
            #[cfg(not(feature = "cluster"))]
            let checkpoint = self.checkpoint().await;
            match checkpoint {
                Ok(_) | Err(Error::Sql(turso::Error::Busy(_) | turso::Error::BusySnapshot(_))) => {}
                Err(_) => return,
            }
        }
        state.available = true;
    }

    #[cfg(feature = "ha")]
    pub(crate) fn resume_feed(&self, m: &crate::ha::Meta) -> anyhow::Result<bool> {
        self.quorum
            .get()
            .expect("Raft writer")
            .resume(&self.flush, m)
    }

    #[cfg(feature = "ha")]
    pub(crate) async fn publish_image(self: &Arc<Self>, export: bool) -> anyhow::Result<u64> {
        // Completion belongs to the writer even if the HTTP caller goes away.
        let primary = self.clone();
        tokio::spawn(async move { primary.publish_image_inner(export).await }).await?
    }
    #[cfg(feature = "ha")]
    async fn publish_image_inner(&self, export: bool) -> anyhow::Result<u64> {
        let mut state = self.state.write().await;
        anyhow::ensure!(state.available, "unavailable writer");
        let feed = self.quorum.get().expect("Raft writer");
        state.available = false;
        let result = self.rotate_feed(feed, state.head, export).await;
        if result.is_ok() {
            state.available = true;
        } else {
            feed.retire();
        }
        result?.ok_or_else(|| anyhow::anyhow!("busy checkpoint"))
    }

    #[cfg(feature = "ha")]
    async fn rotate_feed(
        &self,
        feed: &crate::ha::Feed,
        head: Option<Receipt>,
        export: bool,
    ) -> anyhow::Result<Option<u64>> {
        match self.checkpoint().await {
            Ok(true) => {}
            Ok(false) | Err(Error::Sql(turso::Error::Busy(_) | turso::Error::BusySnapshot(_))) => {
                return Ok(None);
            }
            Err(e) => return Err(e.into()),
        }
        let end = self
            .flush
            .with_mvcc_replication_snapshot(|cursor| Ok(cursor.clone()))?;
        Ok(Some(feed.image(end, head, export).await?))
    }

    fn flush_group(&self) -> Result<()> {
        #[cfg(test)]
        if self.fail_next_group_flush.swap(false, Ordering::AcqRel) {
            return Err(std::io::Error::other("injected group flush failure").into());
        }
        self.flush.sync_mvcc_commit_log()?;
        Ok(())
    }

    async fn checkpoint(&self) -> Result<bool> {
        let mut rows = self
            .flush
            .query("PRAGMA wal_checkpoint(TRUNCATE)", ())
            .await?;
        let row = rows
            .next()
            .await?
            .ok_or_else(|| Error::Invalid("missing native checkpoint status".into()))?;
        Ok(row.get::<i64>(0)? == 0 && row.get::<i64>(1)? == row.get::<i64>(2)?)
    }

    // An in-flight transaction holds the engine checkpoint gate, but its
    // COMMIT needs state.write(). Close admissions only after a busy result,
    // then drop state between attempts so that existing commits can finish.
    // The sender belongs to this future. Cancellation always reopens the gate.
    #[cfg(feature = "cluster")]
    async fn checkpoint_for_capture<'a>(
        &'a self,
        mut state: tokio::sync::RwLockWriteGuard<'a, State>,
    ) -> anyhow::Result<tokio::sync::RwLockWriteGuard<'a, State>> {
        // Under churn an overlapping transaction can outlive the short
        // first attempt every time. Increase the window only after a busy
        // result. A parked reader must never block admission indefinitely.
        let budget =
            (DRAIN_BUDGET * (1 << state.checkpoint_retries.min(6))).min(Duration::from_secs(1));
        let deadline = tokio::time::Instant::now() + budget;
        let mut gate = None;
        loop {
            anyhow::ensure!(state.available, "native primary requires recovery");
            match self.checkpoint().await {
                Ok(true) => {
                    state.draining = None;
                    state.checkpoint_retries = 0;
                    return Ok(state);
                }
                Ok(false)
                | Err(Error::Sql(turso::Error::Busy(_) | turso::Error::BusySnapshot(_))) => {}
                Err(err) => return Err(err.into()),
            }
            if tokio::time::Instant::now() >= deadline {
                state.draining = None;
                state.checkpoint_retries = state.checkpoint_retries.saturating_add(1);
                return Err(Error::CheckpointBusy.into());
            }
            let first = gate.is_none();
            if first {
                gate = Some(state.pause_admissions());
            }
            drop(state);
            if first {
                tokio::task::yield_now().await;
            } else {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            state = self.state.write().await;
        }
    }

    #[cfg(feature = "cluster")]
    pub(super) fn verify_restored_position(
        &self,
        tip: &crate::native_archive::NativeTip,
    ) -> anyhow::Result<()> {
        tip.verify_position(&self.flush)
    }

    #[cfg(feature = "cluster")]
    pub(super) async fn capture_for_backup(
        &self,
        previous: Option<&crate::native_archive::NativeTip>,
        scratch: &Path,
    ) -> anyhow::Result<Option<crate::native_archive::Capture>> {
        self.capture(previous, scratch, false).await
    }

    #[cfg(all(feature = "cluster", any(feature = "http", test)))]
    pub(super) async fn capture_for_peer(
        &self,
        previous: Option<&crate::native_archive::NativeTip>,
        scratch: &Path,
    ) -> anyhow::Result<Option<crate::native_archive::Capture>> {
        self.capture(previous, scratch, true).await
    }

    #[cfg(feature = "cluster")]
    async fn capture(
        &self,
        previous: Option<&crate::native_archive::NativeTip>,
        scratch: &Path,
        peer: bool,
    ) -> anyhow::Result<Option<crate::native_archive::Capture>> {
        use crate::native_archive::{TailCapture, capture_tail, start_checkpoint};
        // Serialize competing snapshots without holding up admissions or commits.
        let _capture = self.captures.lock().await;
        let mut state = self.state.write().await;
        anyhow::ensure!(state.available, "native primary requires recovery");
        if let Some(previous) = previous {
            if let Some(old) = previous.receipt() {
                let exact = self.flush.mvcc_commit_receipt(old.revision)?;
                if peer
                    && exact.is_none()
                    && crate::native_archive::receipt_expired(&self.engine, old)?
                {
                    anyhow::bail!(crate::native_archive::NativeHistoryExpired);
                }
                anyhow::ensure!(
                    exact == Some(*old.id.as_bytes()),
                    crate::native_archive::NativeHistoryConflict
                );
            }
            match capture_tail(&self.flush, previous, scratch, state.head)? {
                TailCapture::CaughtUp => return Ok(None),
                TailCapture::Captured(capture) => return Ok(Some(*capture)),
                TailCapture::CheckpointRequired => {}
            }
        }
        if peer && let Some(seed) = &state.peer_checkpoint {
            let log_bytes = std::fs::metadata(self.directory.join("main.db-log"))?.len();
            if seed.reusable_seed(&self.flush, previous, log_bytes)? {
                return Ok(Some(seed.clone()));
            }
        }
        state = self.checkpoint_for_capture(state).await?;
        #[cfg(test)]
        let pause = self.pause_copy.lock().unwrap().take();
        #[cfg(test)]
        let force_copy = pause.is_some();
        #[cfg(not(test))]
        let force_copy = false;
        let mut snapshot = start_checkpoint(
            &self.flush,
            &self.directory.join("main.db"),
            scratch,
            state.head,
            force_copy,
        )?;
        let mut roots = Vec::new();
        if !peer && snapshot.size >= crate::native_archive::MIN_IMAGE {
            let mut rows = self
                .flush
                .query(
                    "SELECT rootpage FROM main.sqlite_schema WHERE rootpage > 0",
                    (),
                )
                .await?;
            while let Some(row) = rows.next().await? {
                roots.push(u32::try_from(row.get::<i64>(0)?)?);
            }
        }
        if snapshot.needs_copy() {
            let pin = {
                let conn = turso::local::connect(&self.engine)?;
                conn.execute("PRAGMA synchronous=FULL")?;
                conn.pin_mvcc_replication_snapshot(&snapshot.end)?
            };
            snapshot.check_generation(&self.flush, false)?;
            let log = File::open(self.directory.join("main.db-log"))?;
            drop(state);
            #[cfg(test)]
            if let Some((started, release)) = pause {
                let _ = started.send(());
                let _ = release.await;
            }
            // Prefer normal concurrency. Under sustained churn, hold only
            // new write transactions for the rest of the local copy. The
            // sender is scoped to this future, including on cancellation.
            let (pressure, threshold) = oneshot::channel();
            let copy = snapshot.copy(log, pressure);
            tokio::pin!(copy);
            let mut throttle = None;
            snapshot = tokio::select! {
                result = &mut copy => result?,
                Ok(()) = threshold => {
                    let (gate, wait) = tokio::sync::watch::channel(());
                    throttle = Some(gate);
                    self.state.write().await.copy_pressure = Some(wait);
                    copy.await?
                }
            };
            state = self.state.write().await;
            anyhow::ensure!(state.available, "native primary requires recovery");
            snapshot.check_generation(&self.flush, true)?;
            state.copy_pressure = None;
            drop(throttle);
            drop(pin);
        }
        let checkpoint = snapshot.finish(roots)?;
        if peer {
            state.peer_checkpoint = Some(checkpoint.clone());
        }
        Ok(Some(checkpoint))
    }
}

enum CommitFailure {
    Rejected(Error),
    Unknown(Error),
}

async fn stage_and_commit(
    conn: &Connection,
    receipt: Receipt,
) -> std::result::Result<(), CommitFailure> {
    use CommitFailure::{Rejected, Unknown};
    conn.execute("SAVEPOINT limebase_native_receipt", ())
        .await
        .map_err(|e| Rejected(e.into()))?;
    let rejected = match conn.stage_mvcc_commit_receipt(receipt.revision, *receipt.id.as_bytes()) {
        Err(e) => e,
        Ok(()) => match conn.execute("COMMIT", ()).await {
            Ok(_) => return Ok(()),
            Err(e)
                if crate::sql::is_write_conflict(&e)
                    || matches!(&e, turso::Error::Constraint(_))
                    || matches!(&e, turso::Error::Error(s) if s == &turso::core::LimboError::SchemaConflict.to_string()) =>
            {
                e
            }
            Err(e) => return Err(Unknown(e.into())),
        },
    };
    if !conn.is_autocommit().map_err(|e| Rejected(e.into()))? {
        for sql in [
            "ROLLBACK TO limebase_native_receipt",
            "RELEASE limebase_native_receipt",
        ] {
            conn.execute(sql, ()).await.map_err(|cleanup| {
                Rejected(Error::Invalid(format!(
                    "commit rejected ({rejected}) and receipt savepoint cleanup failed ({cleanup})"
                )))
            })?;
        }
    }
    Err(Rejected(rejected.into()))
}

#[cfg(test)]
mod tests;
