//! Concurrent transactions share a Turso MVStore. A durable publication can
//! expose several ordered commits. An uncertain publication retires the engine.
mod checkpoint;
mod group;
#[cfg(any(target_os = "linux", target_os = "macos"))]
mod native_writer;
use checkpoint::WalCursor;
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering},
};
use tokio::sync::{RwLock, Semaphore};
use turso::core::OpenFlags;
use turso::core::ast::{PragmaBody, Stmt};
use turso_parser::parser::Parser;

use crate::{Database, Error, History, Receipt, Result, Transaction, image::WorkingImage};

// A group of clients retrying the same row can otherwise collide again as
// soon as pacing expires. Bound the cost when the workload returns to disjoint keys.
const PACED_OPENS_AFTER_ROW_CONFLICT: u8 = 128;

pub(super) struct Writer {
    engine: turso::Database,
    log: Arc<dyn turso::core::File>,
    image: WorkingImage,
    output: WorkingImage,
    #[cfg(feature = "http")]
    pending_checkpoint: Option<(Database, crate::Record)>,

    published: RwLock<Option<Published>>,
    admissions: Semaphore,
    publishing_through: AtomicU64,
    paced_opens: AtomicU8,
    waiting_to_open: AtomicBool,
    commits: std::sync::Mutex<Option<group::Queue>>,
}

struct Published {
    history: History,
    wal: WalCursor,
}

impl Published {
    fn next_revision(&self) -> Result<u64> {
        self.history
            .revision()
            .checked_add(1)
            .ok_or_else(|| Error::Invalid("revision overflow".into()))
    }
}

impl Database {
    /// Open an optimistic write transaction on the shared Turso engine. Separate
    /// connections can update disjoint rows concurrently. Commit returns the
    /// actual durable revision after any intervening independent commits.
    pub async fn begin_concurrent(&self) -> Result<Transaction> {
        if self.is_read_only() {
            return Err(Error::ReadOnly);
        }
        if let Some(primary) = &self.native_primary {
            return primary
                .begin(self, crate::native_primary::Begin::Concurrent, false)
                .await;
        }
        // This is an explicit write transaction. Reserve the direct namespace
        // before the MVCC engine reads any slots that could belong to a backup.
        self.claim_direct_storage().await?;
        let mut cache = self.mvcc.lock().await;
        while let Some(writer) = cache.upgrade() {
            // Serialize fresh snapshots briefly after a row conflict. Independent
            // writers only need the cache lock to select their generation.
            let paced = writer
                .paced_opens
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_sub(1))
                .is_ok();
            let gate = paced.then_some(cache);
            if let Some(tx) = writer.open_current(self, paced).await? {
                return Ok(tx);
            }
            drop(gate);
            cache = self.mvcc.lock().await;
            if cache.ptr_eq(&Arc::downgrade(&writer)) {
                break;
            }
        }
        let cursor = self.read_cache.lock().unwrap().clone();
        // A busy writer can publish for hours without a SQL snapshot read.
        // After eviction, recover it from the same verified index as a cold
        // process when the local SQL cursor trails by more than a scan window.
        let indexed = if self.paged
            && cursor.revision() > 0
            && self.attempted_revision().saturating_sub(cursor.revision())
                > crate::snapshot::SCAN_WINDOW
        {
            self.shared_recovery_index()
                .await
                .filter(|history| history.revision() > cursor.revision())
        } else {
            None
        };
        let scanned_from_sql = indexed.is_none();
        let (_, mut history) = self.scan_from(indexed.unwrap_or(cursor)).await?;
        let name = format!("{}.db", uuid::Uuid::new_v4());
        let output_name = uuid::Uuid::new_v4().to_string();
        let output = self.working_image(&output_name, &history)?;
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        let (native, pending_checkpoint, bootstrap) =
            match if output.paged && self.local_store.is_some() {
                tokio::task::block_in_place(|| native_writer::open(self, &name, &history, &output))?
            } else {
                native_writer::Open::Sparse
            } {
                native_writer::Open::Sparse => (None, None, None),
                native_writer::Open::Verifying(base) => (None, Some(base.clone()), None),
                native_writer::Open::Native(image, file) => (Some(image), None, Some(file)),
            };
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        let (native, pending_checkpoint): (_, Option<crate::Record>) = (None, None);
        #[cfg(not(feature = "http"))]
        let _ = pending_checkpoint;
        let image = match native {
            Some(image) => image,
            None => {
                let image = self.working_image(&name, &history)?;
                history.restore(self, &image).await?;
                image
            }
        };
        let engine = self.open_engine(&name, &image, true).await?;
        let anchor = engine.connect()?;
        journal_mode(&anchor, "PRAGMA journal_mode = mvcc", "mvcc").await?;
        // Publication runs a native passive checkpoint under the commit mutex.
        // Disabling automatic ones gives the cursor exactly one checkpoint to
        // consume per commit (including a WAL restart after the last reader).
        anchor
            .execute("PRAGMA mvcc_checkpoint_threshold = -1", ())
            .await?;
        let tip = history.last().map(|r| r.receipt);
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        if let Some(bootstrap) = bootstrap {
            bootstrap.finish();
        }
        if !image.native_main {
            if let (Some(source), Some(parent)) = (&image.patch_file, tip) {
                let (patch, bytes, _) = source.patch(parent, image.io.as_ref())?;
                output.apply_patch(&patch, &bytes)?;
            } else {
                output.load(&image.bytes()?)?;
            }
        }
        let published = Published {
            // The live writer may advance for many commits without an ordinary SQL open.
            history: history.metadata_cursor(),
            wal: WalCursor::default(),
        };
        if scanned_from_sql {
            self.read_cache.lock().unwrap().remember(history);
        }
        let next = published.next_revision()?;
        let log = image
            .io
            .open_file(&format!("{name}-log"), OpenFlags::ReadOnly, false)?;
        let writer = Arc::new(Writer {
            engine,
            log,
            image,
            output,
            #[cfg(feature = "http")]
            pending_checkpoint: pending_checkpoint.map(|base| (self.clone(), base)),

            published: RwLock::new(Some(published)),
            admissions: Semaphore::new(8),
            publishing_through: AtomicU64::new(0),
            paced_opens: AtomicU8::new(0),
            waiting_to_open: AtomicBool::new(false),
            commits: Default::default(),
        });
        *cache = Arc::downgrade(&writer);
        writer.begin(self, next).await
    }
}

// Turso defers the snapshot for BEGIN and BEGIN CONCURRENT until the first
// database read. Do that read while admission still holds the publication gate.
pub(super) async fn pin_snapshot(connection: &turso::Connection) -> Result<()> {
    let mut rows = connection
        .prepare_cached("SELECT rootpage FROM main.sqlite_schema LIMIT 1")
        .await?
        .query(())
        .await?;
    rows.next().await?;
    Ok(())
}

async fn journal_mode(connection: &turso::Connection, sql: &str, expected: &str) -> Result<()> {
    let mut rows = connection.query(sql, ()).await?;
    let row = rows
        .next()
        .await?
        .ok_or_else(|| Error::Invalid("missing journal mode".into()))?;
    if !row.get::<String>(0)?.eq_ignore_ascii_case(expected) {
        return Err(Error::Invalid(format!(
            "could not activate {expected} journal mode"
        )));
    }
    if rows.next().await?.is_some() {
        return Err(Error::Invalid(
            "unexpected additional row from journal mode".into(),
        ));
    }
    Ok(())
}

impl Writer {
    async fn open_current(
        self: &Arc<Self>,
        db: &Database,
        paced: bool,
    ) -> Result<Option<Transaction>> {
        // Bound simultaneous opens, not active transactions. An interactive
        // writer releases this permit before it receives its first SQL statement.
        let _opening = self
            .admissions
            .acquire()
            .await
            .expect("writer admissions stay open");
        let hint = if self.published.try_read().is_err() {
            self.waiting_to_open.store(true, Ordering::Relaxed);
            match self.publishing_through.load(Ordering::Acquire) {
                0 if paced => db.attempted_revision().checked_add(2),
                0 => None,
                revision => revision.checked_add(1),
            }
        } else {
            None
        };
        // Start looking for an external successor while the journal flushes.
        // The probe only counts if its revision matches the confirmed cursor.
        let probe = match hint {
            Some(revision) => Some((revision, db.receipt_at(revision).await)),
            None => None,
        };
        let next = {
            let head = match self.published.try_read() {
                Ok(head) => head,
                Err(_) => {
                    self.waiting_to_open.store(true, Ordering::Relaxed);
                    self.published.read().await
                }
            };
            let Some(published) = head.as_ref() else {
                return Ok(None);
            };
            published.next_revision()?
        };
        let occupied = match probe {
            Some((candidate, record)) if candidate == next => record?.is_some(),
            _ => db.receipt_at(next).await?.is_some(),
        };
        {
            let head = self.published.read().await;
            let Some(published) = head.as_ref() else {
                return Ok(None);
            };
            let current = published.next_revision()?;
            if current != next || !occupied {
                return self.begin(db, current).await.map(Some);
            }
        }
        // Another handle owns our next slot. Recheck after upgrading the
        // guard: our own writer could have advanced while the probe was in flight.
        let mut head = self.published.write().await;
        if let Some(published) = head.as_ref() {
            let current = published.next_revision()?;
            if current != next {
                return self.begin(db, current).await.map(Some);
            }
            *head = None;
        }
        Ok(None)
    }

    pub(super) fn note_sql_error(&self, error: &turso::Error) {
        if crate::sql::is_row_conflict(error) {
            self.paced_opens
                .store(PACED_OPENS_AFTER_ROW_CONFLICT, Ordering::Relaxed);
        }
    }

    #[cfg(feature = "http")]
    pub(crate) fn native_checkpoint_ready(&self) -> bool {
        self.pending_checkpoint
            .as_ref()
            .is_some_and(|(db, record)| {
                record.ranges.as_ref().is_some_and(|map| {
                    db.warm_checkpoint(record, map.len)
                        .is_ok_and(|file| file.is_some())
                })
            })
    }

    #[cfg(feature = "http")]
    pub(crate) fn private_file_bytes(&self) -> Result<u64> {
        let wal = self
            .image
            .io
            .open_file(&self.image.wal_name, OpenFlags::ReadOnly, false)?;
        Ok(self
            .image
            .resident_bytes()?
            .saturating_add(self.output.resident_bytes()?)
            .saturating_add(wal.size()?)
            .saturating_add(self.log.size()?))
    }

    async fn begin(self: &Arc<Self>, db: &Database, next: u64) -> Result<Transaction> {
        let connection = if self.image.paged && crate::paged::supported() {
            tokio::task::block_in_place(|| self.engine.connect())?
        } else {
            self.engine.connect()?
        };
        connection.execute("PRAGMA temp_store = MEMORY", ()).await?;
        connection.execute("BEGIN CONCURRENT", ()).await?;
        pin_snapshot(&connection).await?;
        Ok(Transaction {
            db: db.clone(),

            receipt: Receipt {
                revision: next,
                id: uuid::Uuid::new_v4(),
            },
            concurrent: Some(self.clone()),
            selects: None,
            connection,
            image: Some(self.image.clone()),
            parent: None,
        })
    }

    // The private SQL COMMIT and checkpoint must stay ordered per member so
    // every receipt restores the exact SQL state at that logical revision.
    async fn checkpoint_member(
        &self,
        tx: Transaction,
        wal: &mut WalCursor,
        parent: Option<Receipt>,
    ) -> Result<crate::PreparedCommit> {
        let mut checkpoint = tx
            .connection
            .query("PRAGMA wal_checkpoint(PASSIVE)", ())
            .await?;
        let status = checkpoint
            .next()
            .await?
            .ok_or_else(|| Error::Invalid("missing passive checkpoint status".into()))?;
        let frames = u64::try_from(status.get::<i64>(1)?)
            .map_err(|_| Error::Invalid("invalid passive checkpoint frame count".into()))?;
        if status.get::<i64>(0)? != 0 || checkpoint.next().await?.is_some() || self.log.size()? != 0
        {
            return Err(Error::Invalid("incomplete MVCC checkpoint".into()));
        }
        wal.apply(&self.image, &self.output, frames)?;
        self.output.set_wal_header(&tx.db.key)?;
        let payload = self.output.commit_payload(parent)?;
        if let Some(file) = &self.output.patch_file {
            file.finish_patch()?;
        }
        tx.prepare_payload(payload).await
    }
}

// A caller may submit raw SQL to Transaction. Letting SQL itself commit,
// attach databases or change journal settings would bypass publication.
impl Transaction {
    pub(super) fn check_concurrent_statement(&self, sql: &str) -> Result<()> {
        if self.db.is_native() {
            return self.check_native_statement(sql, true).map(drop);
        }
        if self.concurrent.is_none() {
            return Ok(());
        }
        if !self.is_active()? {
            return Err(Error::Invalid("concurrent transaction has ended".into()));
        }
        let invalid = || Error::Invalid("unsupported statement in a concurrent transaction".into());
        let mut parser = Parser::new(sql.as_bytes());
        let cmd = parser
            .next_cmd()
            .map_err(|_| invalid())?
            .ok_or_else(invalid)?;
        let allowed = match cmd.stmt() {
            Stmt::Select(_)
            | Stmt::Insert { .. }
            | Stmt::Update(_)
            | Stmt::Delete { .. }
            | Stmt::Savepoint { .. }
            | Stmt::Release { .. }
            | Stmt::Rollback {
                savepoint_name: Some(_),
                ..
            } => true,
            Stmt::Pragma { name, body } => match name.name.as_str().to_ascii_lowercase().as_str() {
                "table_info" | "table_xinfo" | "index_info" | "index_list" | "foreign_key_list"
                | "integrity_check" => !matches!(body, Some(PragmaBody::Equals(_))),
                "schema_version" | "user_version" | "journal_mode" | "foreign_keys" => {
                    body.is_none()
                }
                _ => false,
            },
            _ => false,
        };
        if !allowed || parser.next_cmd().map_err(|_| invalid())?.is_some() {
            return Err(invalid());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
