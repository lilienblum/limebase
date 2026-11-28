//! Concurrent transactions share a Turso MVStore. A durable publication can
//! expose several ordered commits. An uncertain publication retires the engine.
mod checkpoint;
mod group;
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
    cluster_grant: Option<Receipt>,
    published: Mutex<Option<Published>>,
    paced_opens: AtomicU8,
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
        #[cfg(feature = "cluster")]
        self.check_writer_incarnation()?;
        if self.is_read_only() {
            return Err(Error::ReadOnly);
        }
        let cluster_grant = self
            .cluster_leadership
            .as_deref()
            .map(crate::ClusterLeadership::epoch);
        let mut cache = self.mvcc.lock().await;
        while let Some(writer) = cache.upgrade()
            && writer.epoch == self.writer_epoch
            && writer.cluster_grant == cluster_grant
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
                Some((
                    candidate,
                    self.physical_group(self.store.as_ref(), candidate).await,
                ))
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
            cluster_grant,
            published: Mutex::new(Some(published)),
            paced_opens: AtomicU8::new(0),
            commits: Default::default(),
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
        tx.prepare_payload(self.epoch, false, payload).await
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
