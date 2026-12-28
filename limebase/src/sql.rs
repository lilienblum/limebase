use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use crate::{Database, Transaction};
use anyhow::{Result, anyhow, bail, ensure};
use libsql_hrana::proto as p;
pub use libsql_hrana::proto;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use turso::core::ast::{Cmd, Stmt, TransactionType};

pub mod hrana;
mod limits;
pub(crate) use limits::Budget;
pub use limits::{QueryError, QueryLimits};
mod ordered;
mod statement;
pub use statement::ResultRows;
pub(crate) use statement::parse_one;
use statement::{foreign_keys_assignment, parameters, run_statement, slots, statement_access};

#[cfg(test)]
mod tests;

#[cfg(feature = "cluster")]
pub(crate) fn validate_snapshot_query(sql: &str) -> Result<()> {
    let cmd = parse_one(sql)?;
    // Some PRAGMAs take effect at prepare time, even under EXPLAIN.
    let cmd = if cmd.is_explain() {
        Cmd::Stmt(cmd.stmt().clone())
    } else {
        cmd
    };
    ensure!(
        statement_access(&cmd)? == Access::Snapshot,
        "replica is read-only"
    );
    Ok(())
}

impl Transaction {
    /// Validate native SQL and identify a standalone SELECT eligible for reader reuse.
    pub(super) fn check_native_statement(&self, sql: &str, execute: bool) -> crate::Result<bool> {
        let cmd = parse_one(sql).map_err(|err| crate::Error::Invalid(err.to_string()))?;
        self.check_native_command(&cmd, execute)
    }

    pub(super) fn check_native_command(&self, cmd: &Cmd, execute: bool) -> crate::Result<bool> {
        if !self.is_active()? {
            return Err(crate::Error::Invalid("native transaction has ended".into()));
        }
        if matches!(
            cmd.stmt(),
            Stmt::Savepoint { .. }
                | Stmt::Release { .. }
                | Stmt::Rollback {
                    savepoint_name: Some(_),
                    ..
                }
        ) {
            return Ok(false);
        }
        let explained;
        let statement = if cmd.is_explain() {
            explained = Cmd::Stmt(cmd.stmt().clone());
            &explained
        } else {
            cmd
        };
        let access =
            statement_access(statement).map_err(|err| crate::Error::Invalid(err.to_string()))?;
        if execute && !cmd.is_explain() && access != Access::Snapshot && self.db.is_read_only() {
            return Err(crate::Error::ReadOnly);
        }
        Ok(matches!(cmd, Cmd::Stmt(Stmt::Select(_))))
    }
}

#[derive(Default)]
pub struct Session {
    pub(crate) closes_with_request: bool,
    transaction: Option<Transaction>,
    writer: Option<WriterPermit>,
    dirty: bool,
    foreign_keys: bool,
    rollback_policy: RollbackPolicy,
    pub committed_revision: Option<u64>,
    committed_id: Option<uuid::Uuid>,
    pub stored: HashMap<i32, String>,
}

#[derive(Default, PartialEq)]
enum RollbackPolicy {
    #[default]
    ResumeAutocommit,
    GuardTransaction,
    TransactionAborted,
}

#[derive(Debug, thiserror::Error)]
#[error("the transaction was automatically rolled back")]
struct TransactionAborted;

// BEGIN IMMEDIATE/EXCLUSIVE and schema changes reserve all writer permits.
const WRITE_PERMITS: u32 = 1024;
const MAX_WAITING_BATCHES: usize = 64;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Access {
    Snapshot,
    Deferred,
    Concurrent,
    Exclusive,
}

#[cfg(feature = "http")]
struct WarmWriterCache {
    writer: Option<Arc<crate::mvcc::Writer>>,
    used_since_sweep: bool,
    file_budget: u64,
}

#[cfg(feature = "http")]
impl WarmWriterCache {
    // Budget the two materialized database images and the private WAL/log
    // retained between requests. Live transactions own their working set.
    const MAX_FILE_BYTES: u64 = 64 * 1024 * 1024;

    fn discard_oversized(&mut self) {
        if self.writer.as_ref().is_some_and(|writer| {
            // Drop the idle keepalive when the verified file becomes available.
            // Active transactions still pin and finish on this generation.
            writer.native_checkpoint_ready()
                || !writer
                    .private_file_bytes()
                    .is_ok_and(|bytes| bytes <= self.file_budget)
        }) {
            self.writer = None;
        }
    }
}

struct WriterPermit {
    request_slot: Option<OwnedSemaphorePermit>,
    _permit: OwnedSemaphorePermit,
    #[cfg(feature = "http")]
    warm_writer: Option<Arc<Mutex<WarmWriterCache>>>,
}

#[cfg(feature = "http")]
impl Drop for WriterPermit {
    fn drop(&mut self) {
        // Commit, rollback and abandoned sessions can all leave larger
        // private files than this generation had when it was admitted.
        if let Some(cache) = &self.warm_writer {
            cache.lock().unwrap().discard_oversized();
        }
    }
}

pub struct Engine {
    pub db: Database,
    readers: crate::snapshot::ReadCache,
    writers: Arc<Semaphore>,
    request_writers: Arc<Semaphore>,
    exclusive_batches: Arc<tokio::sync::Mutex<()>>,
    batch_waiters: Semaphore,
    ordered_batches: Option<ordered::Queue>,
    first_read: Option<Mutex<Option<Transaction>>>,
    #[cfg(feature = "http")]
    warm_writer: Option<Arc<Mutex<WarmWriterCache>>>,
}

/// Execute one read-only statement against a pinned archive snapshot.
#[cfg(feature = "cluster")]
pub async fn query_archive(snapshot: &crate::ArchiveSnapshot, sql: &str) -> Result<p::StmtResult> {
    let mut budget = Budget::new(snapshot.limits);
    let mut cursor = snapshot.query(sql, ()).await.map_err(limits::classify)?;
    let mut result = p::StmtResult {
        cols: statement::columns(&cursor.columns()),
        ..Default::default()
    };
    budget.json(&result.cols)?;
    while let Some(row) = cursor.next().await.map_err(limits::classify)? {
        let row = statement::encode_row(row)?;
        budget.row(&row)?;
        result.rows.push(row);
    }
    Ok(result)
}

/// Execute one autocommit statement with the same rules as the HTTP endpoint.
pub async fn query_once(db: Database, sql: String) -> Result<p::StmtResult> {
    let engine = Engine::new(db);
    let mut session = Session::default();
    let result = session.execute(&engine, p::Stmt::new(sql, true)).await?;
    ensure!(
        session.autocommit(),
        "query expects one autocommit statement"
    );
    Ok(result)
}

impl Engine {
    pub fn new(db: Database) -> Self {
        Self::with_snapshot(db, None)
    }

    pub fn with_snapshot(db: Database, first: Option<Transaction>) -> Self {
        Self {
            db,
            readers: Default::default(),
            writers: Arc::new(Semaphore::new(WRITE_PERMITS as usize)),
            request_writers: Arc::new(Semaphore::new(crate::commit_group::WINDOW as usize)),
            exclusive_batches: Default::default(),
            batch_waiters: Semaphore::new(MAX_WAITING_BATCHES),
            ordered_batches: None,
            first_read: first.map(|tx| Mutex::new(Some(tx))),
            #[cfg(feature = "http")]
            warm_writer: None,
        }
    }

    #[cfg(feature = "http")]
    pub(crate) async fn read_snapshot(&self) -> crate::Result<Transaction> {
        self.db.begin_cached_read(&self.readers).await
    }

    #[cfg(feature = "http")]
    pub(crate) fn for_server(db: Database) -> Self {
        let cache_writes = !db.is_read_only();
        // Journal publications atomically create a
        // complete group. Concurrent clients can share that single durable commit.
        let ordered_writes = cache_writes && db.paged && db.native_primary.is_none();
        let mut engine = Self::new(db);
        // A server engine is permanently bound to this writable database handle.
        // Public Engine constructors allow its caller to replace the database.
        engine.ordered_batches = ordered_writes.then(ordered::Queue::default);
        // The object-store window is unrelated to native Raft commits.
        // Allow a second group of finite SQL requests to prepare while
        // the first waits to commit. The publication cap remains unchanged.
        #[cfg(feature = "ha")]
        if engine
            .db
            .native_primary
            .as_ref()
            .is_some_and(|p| p.quorum.get().is_some())
        {
            engine.request_writers =
                Arc::new(Semaphore::new(2 * crate::native_primary::RAFT_GROUP_SIZE));
        }
        engine.warm_writer = cache_writes.then(|| {
            Arc::new(Mutex::new(WarmWriterCache {
                writer: None,
                used_since_sweep: false,
                file_budget: WarmWriterCache::MAX_FILE_BYTES,
            }))
        });
        engine
    }

    #[cfg(feature = "http")]
    pub(crate) fn sweep_engines(&self) {
        self.readers.sweep();
        if let Some(cache) = &self.warm_writer {
            let mut cache = cache.lock().unwrap();
            if std::mem::take(&mut cache.used_since_sweep) {
                cache.discard_oversized();
            } else {
                cache.writer = None;
            }
        }
    }

    /// The native and HTTP entry points share one writer window per mount.
    /// Only ordinary DML is eligible for optimistic MVCC writes.
    #[cfg(feature = "ha")]
    pub(crate) async fn execute_cluster(
        &self,
        sql: &str,
        params: impl turso::IntoParams,
    ) -> Result<crate::Receipt> {
        let access = statement_access(&parse_one(sql)?)?;
        ensure!(
            matches!(access, Access::Concurrent | Access::Exclusive),
            "expected a write statement, use query for reads"
        );
        let (_permit, tx) = self.begin(access, false, true).await?;
        self.query_limits().apply(&tx.connection)?;
        tx.execute(sql, params).await?;
        // Keep user limits off the internal receipt and publication work.
        QueryLimits::reset(&tx.connection)?;
        Ok(tx.commit().await?)
    }

    fn reserve(&self, access: Access) -> Result<WriterPermit> {
        if self.db.is_read_only() {
            return Err(crate::Error::ReadOnly.into());
        }
        let permits = match access {
            Access::Concurrent => 1,
            Access::Exclusive => WRITE_PERMITS,
            Access::Snapshot | Access::Deferred => {
                unreachable!("readers do not reserve writer permits")
            }
        };
        let permit = self
            .writers
            .clone()
            .try_acquire_many_owned(permits)
            .map_err(|_| anyhow!("database is busy"))?;
        Ok(WriterPermit {
            request_slot: None,
            _permit: permit,
            #[cfg(feature = "http")]
            warm_writer: self.warm_writer.clone(),
        })
    }

    async fn begin(
        &self,
        access: Access,
        foreign_keys: bool,
        finishes_in_request: bool,
    ) -> Result<(Option<WriterPermit>, Transaction)> {
        // MVCC detects writes to the same row, but an FK check reads a different table.
        let access = if foreign_keys && access == Access::Concurrent {
            Access::Exclusive
        } else {
            access
        };
        if matches!(access, Access::Snapshot | Access::Deferred) {
            if let Some(tx) = self
                .first_read
                .as_ref()
                .and_then(|slot| slot.lock().unwrap().take())
            {
                if foreign_keys {
                    tx.enable_foreign_keys().await?;
                }
                return Ok((None, tx));
            }
            let cache =
                (access == Access::Snapshot || self.db.is_read_only()).then_some(&self.readers);
            let tx = self.db.open_with_cache(cache, foreign_keys).await?;
            return Ok((None, tx));
        }
        let mut writer = self.reserve(access)?;
        // Queue finite requests before opening their snapshots. A transaction
        // spanning client requests can hold a snapshot indefinitely and must
        // never occupy a slot needed by another client to make progress.
        if finishes_in_request && access == Access::Concurrent {
            let acquire = self.request_writers.clone().acquire_owned();
            let timeout = self.query_limits().statement_timeout;
            writer.request_slot = Some(if timeout.is_zero() {
                acquire.await?
            } else {
                tokio::time::timeout(timeout, acquire)
                    .await
                    .map_err(|_| QueryError::WriterBusy)??
            });
        }
        let tx = if access == Access::Concurrent {
            self.db.begin_concurrent().await?
        } else if let Some(primary) = &self.db.native_primary {
            primary
                .begin(
                    &self.db,
                    crate::native_primary::Begin::Exclusive,
                    foreign_keys,
                )
                .await?
        } else {
            self.db.open_with_cache(None, foreign_keys).await?
        };
        #[cfg(feature = "http")]
        if let (Some(cache), Some(generation)) = (&self.warm_writer, &tx.concurrent) {
            let mut cache = cache.lock().unwrap();
            cache.writer = Some(generation.clone());
            cache.used_since_sweep = true;
            cache.discard_oversized();
        }
        Ok((Some(writer), tx))
    }
}

struct PragmaInspection<'sql> {
    tx: Transaction,
    foreign_keys_sql: Option<&'sql str>,
}

impl PragmaInspection<'_> {
    async fn native_foreign_keys(
        &self,
        want_rows: bool,
    ) -> crate::Result<Option<(Vec<turso::Column>, Vec<turso::Row>)>> {
        let Some(sql) = self.foreign_keys_sql else {
            return Ok(None);
        };
        // Preparation can change foreign_keys on this connection. Only a
        // validated assignment reaches this path, on the inspection snapshot.
        let connection = self.tx.connection.clone();
        let sql = sql.to_owned();
        let inspect = async move {
            let mut statement = connection.prepare(sql).await?;
            let columns = statement.columns();
            let mut rows = Vec::new();
            if want_rows {
                let mut cursor = statement.query(()).await?;
                while let Some(row) = cursor.next().await? {
                    rows.push(row);
                }
            }
            Ok(Some((columns, rows)))
        };
        inspect.await
    }
}

impl Session {
    // A fresh connection isolates prepare-time changes from the live transaction.
    async fn pragma_inspection<'sql>(
        &self,
        engine: &Engine,
        sql: &'sql str,
        cmd: &Cmd,
    ) -> Result<Option<PragmaInspection<'sql>>> {
        if !statement::pragma_sets_value(cmd) {
            return Ok(None);
        }
        let assigns_foreign_keys = foreign_keys_assignment(cmd)?.is_some();
        let db = self.transaction.as_ref().map_or(&engine.db, |tx| &tx.db);
        Ok(Some(PragmaInspection {
            tx: db.open_with_cache(None, self.foreign_keys).await?,
            foreign_keys_sql: (db.is_native() && assigns_foreign_keys).then_some(sql),
        }))
    }

    async fn commit_dirty(&mut self, tx: Transaction, permit: Option<WriterPermit>) -> Result<()> {
        let receipt = if let Some(primary) = &tx.db.native_primary {
            match primary.commit(&tx).await {
                Ok(receipt) => receipt,
                Err(error) => {
                    if primary.can_resume(&error) && tx.is_active().unwrap_or(false) {
                        self.transaction = Some(tx);
                        self.writer = permit;
                        self.dirty = true;
                    }
                    return Err(error.into());
                }
            }
        } else if tx.concurrent.is_some() {
            tx.commit().await?
        } else {
            if let Err(error) = tx.commit_private_sql().await {
                // A deferred FK violation leaves the transaction open for a repair or ROLLBACK.
                if tx.is_active().unwrap_or(false) {
                    self.transaction = Some(tx);
                    self.writer = permit;
                    self.dirty = true;
                }
                return Err(error.into());
            }
            tx.prepare_committed().await?.publish().await?
        };
        self.record_commit(receipt);
        Ok(())
    }

    fn record_commit(&mut self, receipt: crate::Receipt) {
        self.committed_revision = Some(receipt.revision);
        self.committed_id = Some(receipt.id);
    }

    /// Take the exact last commit, including the identity needed to confirm it after failover.
    pub fn take_committed_receipt(&mut self) -> Option<crate::Receipt> {
        Some(crate::Receipt {
            revision: self.committed_revision.take()?,
            id: self.committed_id.take()?,
        })
    }

    pub fn snapshot_revision(&self) -> Option<u64> {
        self.snapshot().map(|(revision, _)| revision)
    }

    pub(crate) fn snapshot(&self) -> Option<(u64, &Database)> {
        self.transaction
            .as_ref()
            .map(|tx| (tx.receipt().revision - 1, &tx.db))
    }

    pub fn autocommit(&self) -> bool {
        self.transaction.is_none()
    }

    #[cfg(feature = "http")]
    pub(crate) fn needs_baton(&self) -> bool {
        !self.autocommit()
            || !self.stored.is_empty()
            || self.foreign_keys
            || self.transaction_aborted()
    }

    // Hrana v2 clients cannot guard their next statement with is_autocommit.
    #[cfg(feature = "http")]
    pub(crate) fn guard_automatic_rollback(&mut self) {
        if self.rollback_policy == RollbackPolicy::ResumeAutocommit {
            self.rollback_policy = RollbackPolicy::GuardTransaction;
        }
    }

    pub(crate) fn transaction_aborted(&self) -> bool {
        self.rollback_policy == RollbackPolicy::TransactionAborted
    }

    pub fn sql(&self, text: Option<String>, id: Option<i32>) -> Result<String> {
        match (text, id) {
            (Some(sql), None) => Ok(sql),
            (None, Some(id)) => self
                .stored
                .get(&id)
                .cloned()
                .ok_or_else(|| anyhow!("unknown SQL ID")),
            _ => bail!("expected exactly one of sql and sql_id"),
        }
    }

    pub async fn execute(&mut self, engine: &Engine, stmt: p::Stmt) -> Result<p::StmtResult> {
        self.collect(engine, stmt, &mut Budget::new(engine.query_limits()))
            .await
    }

    async fn collect(
        &mut self,
        engine: &Engine,
        stmt: p::Stmt,
        budget: &mut Budget,
    ) -> Result<p::StmtResult> {
        let mut rows = Vec::new();
        let mut result = self.stream(engine, stmt, &mut rows, budget).await?;
        result.rows = rows;
        Ok(result)
    }

    /// Stream one statement with backpressure. The returned result contains
    /// metadata only. Treat rows as provisional until this call succeeds.
    pub async fn execute_to(
        &mut self,
        engine: &Engine,
        stmt: p::Stmt,
        output: &mut impl ResultRows,
    ) -> Result<p::StmtResult> {
        self.stream(
            engine,
            stmt,
            output,
            &mut Budget::new(engine.query_limits()),
        )
        .await
    }

    pub(crate) async fn stream(
        &mut self,
        engine: &Engine,
        stmt: p::Stmt,
        sink: &mut impl ResultRows,
        budget: &mut Budget,
    ) -> Result<p::StmtResult> {
        let output = &mut limits::Output { budget, sink };
        self.execute_inner(engine, stmt, output)
            .await
            .map_err(limits::classify)
    }

    async fn execute_inner(
        &mut self,
        engine: &Engine,
        stmt: p::Stmt,
        output: &mut limits::Output<'_, impl ResultRows>,
    ) -> Result<p::StmtResult> {
        output.budget.limits.check_args(&stmt)?;
        let sql = self.sql(stmt.sql, stmt.sql_id)?;
        let cmd = parse_one(&sql)?;
        let bind = || parameters(&sql, &cmd, &stmt.args, &stmt.named_args);
        let params = bind()?;
        match &cmd {
            Cmd::Stmt(Stmt::Begin { typ, name, .. }) => {
                ensure!(self.autocommit(), "transaction already open");
                let access = match typ {
                    // libSQL sends BEGIN TRANSACTION READONLY for a read transaction.
                    // Turso parses the unquoted READONLY token as a transaction name.
                    None if name
                        .as_ref()
                        .is_some_and(|n| n.as_ident().eq_ignore_ascii_case("readonly")) =>
                    {
                        Access::Snapshot
                    }
                    Some(TransactionType::Concurrent) => Access::Concurrent,
                    Some(TransactionType::Immediate | TransactionType::Exclusive) => {
                        Access::Exclusive
                    }
                    _ => Access::Deferred,
                };
                let (writer, mut tx) = engine
                    .begin(access, self.foreign_keys, self.closes_with_request)
                    .await?;
                tx.db.read_only |= access == Access::Snapshot;
                self.transaction = Some(tx);
                self.writer = writer;
                if self.transaction_aborted() {
                    self.rollback_policy = RollbackPolicy::GuardTransaction;
                }
                return Ok(p::StmtResult::default());
            }
            Cmd::Stmt(Stmt::Rollback {
                savepoint_name: None,
                ..
            }) if self.transaction_aborted() => {
                self.rollback_policy = RollbackPolicy::GuardTransaction;
                return Ok(p::StmtResult::default());
            }
            _ if self.transaction_aborted() => return Err(TransactionAborted.into()),
            Cmd::Stmt(
                Stmt::Commit { .. }
                | Stmt::Rollback {
                    savepoint_name: None,
                    ..
                },
            ) => {
                let tx = self
                    .transaction
                    .take()
                    .ok_or_else(|| anyhow!("no transaction is active"))?;
                let permit = self.writer.take();
                let dirty = std::mem::take(&mut self.dirty);
                if matches!(cmd, Cmd::Stmt(Stmt::Commit { .. })) && dirty {
                    self.commit_dirty(tx, permit).await?;
                } else {
                    tx.rollback().await?;
                }
                return Ok(p::StmtResult::default());
            }
            _ => {}
        }

        let want_rows = stmt.want_rows.unwrap_or(true);
        if cmd.is_explain()
            && let Some(inspection) = self.pragma_inspection(engine, &sql, &cmd).await?
        {
            if let Some((columns, rows)) = inspection.native_foreign_keys(want_rows).await? {
                let cols = statement::columns(&columns);
                output.begin(&cols)?;
                for row in rows {
                    output.row(statement::encode_row(row)?).await?;
                }
                return Ok(p::StmtResult {
                    cols,
                    ..Default::default()
                });
            }
            return run_statement(&inspection.tx, &sql, &cmd, params, want_rows, output).await;
        }
        if let Some(enabled) = foreign_keys_assignment(&cmd)? {
            // Turso only changes enforcement between transactions.
            if self.autocommit() {
                self.foreign_keys = enabled;
            }
            return Ok(p::StmtResult::default());
        }
        let access = statement_access(&cmd)?;
        let write = access != Access::Snapshot;
        if let Some(tx) = &self.transaction {
            if write && self.writer.is_none() {
                if tx.db.is_read_only() {
                    return Err(crate::Error::ReadOnly.into());
                }
                self.writer = Some(engine.reserve(Access::Exclusive)?);
            }
            let result = run_statement(tx, &sql, &cmd, params, want_rows, output).await;
            // SQL conflict policies may roll back the whole transaction.
            if !tx.is_active()? {
                self.transaction = None;
                self.writer = None;
                self.dirty = false;
                if self.rollback_policy == RollbackPolicy::GuardTransaction {
                    self.rollback_policy = RollbackPolicy::TransactionAborted;
                }
            } else {
                self.dirty |= write;
            }
            return result;
        }

        let (mut permit, mut tx) = engine.begin(access, self.foreign_keys, true).await?;
        let mut result = run_statement(&tx, &sql, &cmd, params, want_rows, output).await;
        if access == Access::Concurrent && result.as_ref().is_err_and(missing_imported_sequence) {
            // A table imported from SQLite can have only sqlite_sequence. Turso
            // needs a backing sequence to prepare MVCC inserts on that table.
            // Abort before changing modes, keeping a single public commit.
            if tx.is_active()? {
                tx.rollback().await?;
            }
            drop(permit);
            (permit, tx) = engine
                .begin(Access::Exclusive, self.foreign_keys, true)
                .await?;
            result = run_statement(&tx, &sql, &cmd, bind()?, want_rows, output).await;
        }
        let result = result?;
        if write {
            self.record_commit(tx.commit().await?);
        } else if matches!(cmd, Cmd::Stmt(Stmt::Select(_))) {
            tx.finish_native_read(self.foreign_keys).await?;
        }
        drop(permit);
        Ok(result)
    }

    pub async fn describe(&self, engine: &Engine, sql: String) -> Result<p::DescribeResult> {
        let cmd = parse_one(&sql)?;
        let is_readonly = statement_access(&cmd)
            .map_or_else(|_| cmd.readonly(), |access| access == Access::Snapshot);
        let owned;
        let inspection = self.pragma_inspection(engine, &sql, &cmd).await?;
        let tx = if let Some(tx) = inspection
            .as_ref()
            .map(|inspection| &inspection.tx)
            .or(self.transaction.as_ref())
        {
            tx
        } else {
            // Turso enforces query_only during preparation. Inspect writes
            // on a private deferred transaction without executing the statement.
            owned = if engine.db.native_primary.is_some() && (!is_readonly || cmd.is_explain()) {
                engine.db.open_with_cache(None, self.foreign_keys).await?
            } else {
                engine
                    .begin(Access::Snapshot, self.foreign_keys, true)
                    .await?
                    .1
            };
            &owned
        };
        let columns = if let Some(inspection) = &inspection
            && let Some((columns, _)) = inspection.native_foreign_keys(false).await?
        {
            columns
        } else {
            tx.columns(&sql).await?
        };
        let cols = columns
            .iter()
            .map(|col| p::DescribeCol {
                name: col.name().into(),
                decltype: col.decl_type().map(str::to_owned),
            })
            .collect();
        Ok(p::DescribeResult {
            cols,
            params: slots(&sql)?
                .into_iter()
                .map(|name| p::DescribeParam { name })
                .collect(),
            is_readonly,
            is_explain: cmd.is_explain(),
        })
    }
}

fn missing_imported_sequence(error: &anyhow::Error) -> bool {
    let Some(crate::Error::Sql(error)) = error.downcast_ref::<crate::Error>() else {
        return false;
    };
    matches!(statement_error(error), turso::Error::Error(message) if message.starts_with(
        "Internal error: missing backing table for sequence \"__turso_internal_autoincrement_"
    ))
}

fn statement_error(mut err: &turso::Error) -> &turso::Error {
    while let turso::Error::BatchStatementFailed { error, .. } = err {
        err = error;
    }
    err
}

/// Turso exposes its row conflict through the generic SQL error variant.
pub(crate) fn is_write_conflict(error: &turso::Error) -> bool {
    match statement_error(error) {
        turso::Error::Busy(_) | turso::Error::BusySnapshot(_) => true,
        cause => is_row_conflict(cause),
    }
}

pub(crate) fn is_row_conflict(error: &turso::Error) -> bool {
    matches!(statement_error(error), turso::Error::Error(message)
        if message == &turso::core::LimboError::WriteWriteConflict.to_string())
}
