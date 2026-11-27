//! Concurrent transactions use one Turso MVStore. Only the numbered bucket
//! slot makes a commit public. A failed publication retires the private engine.
mod checkpoint;
use checkpoint::WalCursor;
use std::sync::{
    Arc,
    atomic::{AtomicU8, Ordering},
};
use tokio::sync::{Mutex, OwnedRwLockReadGuard};
use turso::core::OpenFlags;
use turso_parser::{
    ast::{PragmaBody, Stmt},
    parser::Parser,
};

use crate::{Database, Error, History, Receipt, Result, Transaction, image::WorkingImage};

// A group of clients retrying the same row can otherwise collide again as
// soon as pacing expires. Bound the cost when the workload returns to disjoint keys.
const PACED_OPENS_AFTER_ROW_CONFLICT: u8 = 128;

pub(super) struct Writer {
    engine: turso::Database,
    log: Arc<dyn turso::core::File>,
    image: WorkingImage,
    output: WorkingImage,
    epoch: Option<Receipt>,
    published: Mutex<Option<Published>>,
    paced_opens: AtomicU8,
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
        self.open_concurrent(self.admission.clone().read_owned().await)
            .await
    }

    /// As above, returning None when a writer handoff has closed admission.
    pub async fn try_begin_concurrent(&self) -> Result<Option<Transaction>> {
        let Ok(permit) = self.admission.clone().try_read_owned() else {
            return Ok(None);
        };
        self.open_concurrent(permit).await.map(Some)
    }

    async fn open_concurrent(&self, permit: OwnedRwLockReadGuard<()>) -> Result<Transaction> {
        if self.is_read_only() {
            return Err(Error::ReadOnly);
        }
        let mut cache = self.mvcc.lock().await;
        while let Some(writer) = cache.upgrade()
            && writer.epoch == self.writer_epoch
        {
            // After a Turso write conflict, briefly space out new snapshots.
            // A probe can still overlap publication of the preceding write.
            let pace = writer
                .paced_opens
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_sub(1))
                .is_ok();
            // A pending local commit usually owns the publication mutex. Fetch
            // its likely successor while it publishes, using that read only
            // if the confirmed cursor identifies exactly the same slot.
            let probe = if pace
                && writer.published.try_lock().is_err()
                && let Some(candidate) = self.attempted_revision().checked_add(2)
            {
                Some((candidate, self.receipt_at(candidate).await))
            } else {
                None
            };
            let next = {
                let mut head = writer.published.lock().await;
                let Some(published) = head.as_ref() else {
                    break;
                };
                let next = published.next_revision()?;
                if let Some((candidate, receipt)) = probe
                    && candidate == next
                {
                    if receipt?.is_none() {
                        return writer.begin(self, next, permit).await;
                    }
                    *head = None;
                    break;
                }
                next
            };
            let gate = pace.then_some(cache);
            let occupied = self.receipt_at(next).await?.is_some();
            let mut head = writer.published.lock().await;
            if let Some(published) = head.as_ref() {
                let current = published.next_revision()?;
                // If this writer advanced during the probe, its own confirmed
                // commit supplies a newer snapshot within this open operation.
                if current != next || !occupied {
                    return writer.begin(self, current, permit).await;
                }
                // A separate handle won the slot. Its successor must reopen
                // from the canonical history before another transaction begins.
                *head = None;
            }
            drop(head);
            drop(gate);
            cache = self.mvcc.lock().await;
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
        let epoch = history.last().and_then(|record| record.epoch);
        if epoch != self.writer_epoch {
            return Err(Error::Fenced {
                expected: self.writer_epoch,
                current: epoch,
            });
        }
        let name = format!("{}.db", uuid::Uuid::new_v4());
        let image = self.working_image(&name, &history)?;
        history.restore(self, &image).await?;
        let engine = self.open_engine(&name, &image, true).await?;
        let anchor = engine.connect()?;
        journal_mode(&anchor, "PRAGMA journal_mode = mvcc", "mvcc").await?;
        // Publication runs a native passive checkpoint under the commit mutex.
        // Disabling automatic ones gives the cursor exactly one checkpoint to
        // consume per commit (including a WAL restart after the last reader).
        anchor
            .execute("PRAGMA mvcc_checkpoint_threshold = -1", ())
            .await?;
        let output_name = uuid::Uuid::new_v4().to_string();
        let output = self.working_image(&output_name, &history)?;
        let tip = history.last().map(|r| r.receipt);
        if let (Some(source), Some(parent)) = (&image.patch_file, tip) {
            let (patch, bytes, _) = source.patch(parent, image.io.as_ref())?;
            output.apply_patch(&patch, &bytes)?;
        } else {
            output.load(&image.bytes()?)?;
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
            epoch,
            published: Mutex::new(Some(published)),
            paced_opens: AtomicU8::new(0),
        });
        *cache = Arc::downgrade(&writer);
        writer.begin(self, next, permit).await
    }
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

#[cfg(feature = "http")]
impl WorkingImage {
    fn resident_bytes(&self) -> Result<u64> {
        let len = self.file.size()?;
        Ok(self
            .patch_file
            .as_ref()
            .map_or(len, |file| file.resident_bytes(len)))
    }
}

impl Writer {
    pub(super) fn note_sql_error(&self, error: &turso::Error) {
        if crate::sql::is_row_conflict(error) {
            self.paced_opens
                .store(PACED_OPENS_AFTER_ROW_CONFLICT, Ordering::Relaxed);
        }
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

    async fn begin(
        self: &Arc<Self>,
        db: &Database,
        next: u64,
        permit: OwnedRwLockReadGuard<()>,
    ) -> Result<Transaction> {
        let connection = self.engine.connect()?;
        connection.execute("PRAGMA temp_store = MEMORY", ()).await?;
        connection.execute("BEGIN CONCURRENT", ()).await?;
        Ok(Transaction {
            db: db.clone(),
            permit: Some(permit),
            observed_epoch: self.epoch,
            receipt: Receipt {
                revision: next,
                id: uuid::Uuid::new_v4(),
            },
            concurrent: Some(self.clone()),
            connection,
            image: self.image.clone(),
            parent: None,
        })
    }

    pub(super) async fn commit(self: &Arc<Self>, mut tx: Transaction) -> Result<Receipt> {
        if !tx.is_active()? {
            return Err(Error::Invalid("concurrent transaction has ended".into()));
        }
        let mut guard = self.published.lock().await;
        // Taking the cursor also invalidates the engine if this future is
        // cancelled anywhere between Turso COMMIT and bucket confirmation.
        let mut state = guard.take().ok_or(Error::Conflict(tx.receipt.revision))?;
        tx.receipt.revision = state.next_revision()?;
        if let Err(err) = tx.connection.execute("COMMIT", ()).await {
            self.note_sql_error(&err);
            if crate::sql::is_write_conflict(&err) {
                *guard = Some(state);
            }
            return Err(err.into());
        }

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
        state.wal.apply(&self.image, &self.output, frames)?;
        self.output.set_wal_header(&tx.db.key)?;
        let parent = state.history.last().map(|record| record.receipt);
        let payload = self.output.commit_payload(parent)?;
        if let Some(file) = &self.output.patch_file {
            file.finish_patch()?;
        }
        let prepared = tx.prepare_payload(self.epoch, false, payload).await?;
        let external = prepared.publish_slot().await?;
        let record = external.unwrap_or(prepared.record);
        let receipt = record.receipt;
        let db = &prepared.db;
        if let Some(index) = &db.publications.index.lock().unwrap().completed {
            state.history.adopt_recovery_index(index);
        }
        db.read_cache
            .lock()
            .unwrap()
            .follow_writer_parent(&state.history);
        let index_due = Database::index_due(&record);
        if state.history.push(record).is_err() {
            return Ok(receipt);
        }
        let compacted = if index_due {
            // Preserve the preceding interval in the worker's snapshot. Align
            // the writer's base with this job so late completion can replace it.
            db.schedule_recovery_index(&state.history);
            state.history.compact_to_tip(db)
        } else {
            state.history.compact(db)
        };
        if compacted.is_err() {
            // The slot is durable. Subsequent writers reopen the canonical log.
            return Ok(receipt);
        }
        *guard = Some(state);
        Ok(receipt)
    }
}

// A caller may submit raw SQL to Transaction. Letting SQL itself commit,
// attach databases or change journal settings would bypass publication.
impl Transaction {
    pub(super) fn check_concurrent_statement(&self, sql: &str) -> Result<()> {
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
                "schema_version" | "user_version" | "journal_mode" => body.is_none(),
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
