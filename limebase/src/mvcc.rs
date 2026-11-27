//! Concurrent transactions use one Turso MVStore. Only the numbered bucket
//! slot makes a commit public. A failed publication retires the private engine.
mod checkpoint;
use checkpoint::WalCursor;
use std::sync::Arc;
use tokio::sync::{Mutex, OwnedRwLockReadGuard};
use turso::core::OpenFlags;
use turso_parser::{
    ast::{PragmaBody, Stmt},
    parser::Parser,
};

use crate::{Database, Error, Payload, Receipt, Result, Transaction, image::WorkingImage};

pub(super) struct Writer {
    engine: turso::Database,
    log: Arc<dyn turso::core::File>,
    image: WorkingImage,
    epoch: Option<Receipt>,
    published: Mutex<Option<Published>>,
}

struct Published {
    tip: Option<Receipt>,
    incremental: bool,
    image: WorkingImage,
    wal: WalCursor,
}

impl Published {
    fn next_revision(&self) -> Result<u64> {
        self.tip
            .map_or(0, |r| r.revision)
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
        if let Some(writer) = cache.upgrade()
            && writer.epoch == self.writer_epoch
        {
            let mut head = writer.published.lock().await;
            if let Some(published) = head.as_ref() {
                let next = published.next_revision()?;
                if self.receipt_at(next).await?.is_none() {
                    return writer.begin(self, next, permit).await;
                }
                // A separate handle published a new revision. Existing snapshots
                // may still finish reading but may no longer publish this image.
                *head = None;
            }
        }
        let (_, mut history) = self.scan_history(&self.read_cache).await?;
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
            tip,
            incremental: history.last().is_some_and(|r| r.format >= 2),
            image: output,
            wal: WalCursor::default(),
        };
        self.read_cache.lock().unwrap().remember(history);
        let next = published.next_revision()?;
        let log = image
            .io
            .open_file(&format!("{name}-log"), OpenFlags::ReadOnly, false)?;
        let writer = Arc::new(Writer {
            engine,
            log,
            image,
            epoch,
            published: Mutex::new(Some(published)),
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
            incremental: db.incremental,
            baseline: None,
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
        state.wal.apply(&self.image, &state.image, frames)?;
        state.image.set_wal_header(&tx.db.key)?;
        state.incremental |= tx.incremental;
        tx.incremental = state.incremental;
        let (payload, bytes, hashes) =
            if let (Some(file), Some(parent)) = (&state.image.patch_file, state.tip) {
                let (patch, bytes, hashes) = file.patch(parent, state.image.io.as_ref())?;
                file.finish_patch()?;
                (Some(Payload::Patch(patch)), bytes, Some(hashes))
            } else {
                let kind = (tx.incremental || self.epoch.is_some()).then_some(Payload::Checkpoint);
                (kind, state.image.bytes()?, None)
            };
        let prepared = tx
            .prepare_payload(self.epoch, false, payload, bytes, hashes)
            .await?;
        let receipt = prepared.publish().await?;
        state.tip = Some(receipt);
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
