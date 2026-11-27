use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use crate::{Database, Transaction};
use anyhow::{Result, anyhow, bail, ensure};
use libsql_hrana::proto as p;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use turso_parser::ast::{Cmd, Stmt, TransactionType};

pub mod hrana;
mod statement;
use statement::{parameters, parse_one, run_statement, slots, statement_access};

#[cfg(test)]
mod tests;

#[derive(Default)]
pub struct Session {
    transaction: Option<Transaction>,
    writer: Option<OwnedSemaphorePermit>,
    dirty: bool,
    pub committed_revision: Option<u64>,
    pub stored: HashMap<i32, String>,
}

// BEGIN IMMEDIATE/EXCLUSIVE and schema changes reserve all writer permits.
const WRITE_PERMITS: u32 = 1024;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Access {
    Snapshot,
    Concurrent,
    Exclusive,
}

pub struct Engine {
    pub db: Database,
    writers: Arc<Semaphore>,
    first_read: Option<Mutex<Option<Transaction>>>,
}

/// Execute one autocommit statement directly against storage with the same
/// SQL rules, fencing and result types as the HTTP endpoint.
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
            writers: Arc::new(Semaphore::new(WRITE_PERMITS as usize)),
            first_read: first.map(|tx| Mutex::new(Some(tx))),
        }
    }

    fn reserve(&self, access: Access) -> Result<OwnedSemaphorePermit> {
        if self.db.is_read_only() {
            return Err(crate::Error::ReadOnly.into());
        }
        let permits = match access {
            Access::Concurrent => 1,
            Access::Exclusive => WRITE_PERMITS,
            Access::Snapshot => unreachable!("readers do not reserve writer permits"),
        };
        self.writers
            .clone()
            .try_acquire_many_owned(permits)
            .map_err(|_| anyhow!("database is busy"))
    }

    async fn begin(&self, access: Access) -> Result<(Option<OwnedSemaphorePermit>, Transaction)> {
        if access == Access::Snapshot {
            if let Some(tx) = self
                .first_read
                .as_ref()
                .and_then(|slot| slot.lock().unwrap().take())
            {
                return Ok((None, tx));
            }
            return Ok((None, self.db.begin().await?));
        }
        let writer = self.reserve(access)?;
        // Waiting here would stop an admitted deferred transaction from reserving the writer.
        let tx = if access == Access::Concurrent {
            self.db.try_begin_concurrent().await?
        } else {
            self.db.try_begin().await?
        }
        .ok_or_else(|| anyhow!("database is busy"))?;
        Ok((Some(writer), tx))
    }
}

impl Session {
    pub fn snapshot_revision(&self) -> Option<u64> {
        self.transaction
            .as_ref()
            .map(|tx| tx.receipt().revision - 1)
    }

    pub fn autocommit(&self) -> bool {
        self.transaction.is_none()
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
        let sql = self.sql(stmt.sql, stmt.sql_id)?;
        let cmd = parse_one(&sql)?;
        let bind = || parameters(&sql, &stmt.args, &stmt.named_args);
        let params = bind()?;
        match &cmd {
            Cmd::Stmt(Stmt::Begin { typ, .. }) => {
                ensure!(self.autocommit(), "transaction already open");
                let access = match typ {
                    Some(TransactionType::Concurrent) => Access::Concurrent,
                    Some(TransactionType::Immediate | TransactionType::Exclusive) => {
                        Access::Exclusive
                    }
                    _ => Access::Snapshot,
                };
                let (writer, tx) = engine.begin(access).await?;
                self.transaction = Some(tx);
                self.writer = writer;
                return Ok(p::StmtResult::default());
            }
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
                let _permit = self.writer.take();
                let dirty = std::mem::take(&mut self.dirty);
                if matches!(cmd, Cmd::Stmt(Stmt::Commit { .. })) && dirty {
                    self.committed_revision = Some(tx.commit().await?.revision);
                } else {
                    tx.rollback().await?;
                }
                return Ok(p::StmtResult::default());
            }
            _ => {}
        }

        let access = statement_access(&cmd)?;
        let write = access != Access::Snapshot;
        let want_rows = stmt.want_rows.unwrap_or(true);
        if let Some(tx) = &self.transaction {
            if write && self.writer.is_none() {
                self.writer = Some(engine.reserve(Access::Exclusive)?);
            }
            let result = run_statement(tx, &sql, &cmd, params, want_rows).await;
            // SQLite conflict policies may roll back the whole transaction.
            if !tx.is_active()? {
                self.transaction = None;
                self.writer = None;
                self.dirty = false;
            } else {
                self.dirty |= write;
            }
            return result;
        }

        let (mut permit, mut tx) = engine.begin(access).await?;
        let mut result = run_statement(&tx, &sql, &cmd, params, want_rows).await;
        if access == Access::Concurrent && result.as_ref().is_err_and(missing_imported_sequence) {
            // A table imported from SQLite can have only sqlite_sequence. Turso
            // needs a backing sequence to prepare MVCC inserts on that table.
            // Abort before changing modes, keeping a single public commit.
            if tx.is_active()? {
                tx.rollback().await?;
            }
            drop(permit);
            (permit, tx) = engine.begin(Access::Exclusive).await?;
            result = run_statement(&tx, &sql, &cmd, bind()?, want_rows).await;
        }
        let result = result?;
        if write {
            self.committed_revision = Some(tx.commit().await?.revision);
        }
        drop(permit);
        Ok(result)
    }

    pub async fn describe(&self, engine: &Engine, sql: String) -> Result<p::DescribeResult> {
        let cmd = parse_one(&sql)?;
        let owned;
        let tx = match &self.transaction {
            Some(tx) => tx,
            None => {
                owned = engine.begin(Access::Snapshot).await?.1;
                &owned
            }
        };
        let cols = tx
            .columns(&sql)
            .await?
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
            is_readonly: statement_access(&cmd)
                .map_or_else(|_| cmd.readonly(), |access| access == Access::Snapshot),
            is_explain: cmd.is_explain(),
        })
    }
}

fn missing_imported_sequence(error: &anyhow::Error) -> bool {
    let Some(crate::Error::Sql(error)) = error.downcast_ref::<crate::Error>() else {
        return false;
    };
    let mut cause = error;
    while let turso::Error::BatchStatementFailed { error, .. } = cause {
        cause = error;
    }
    matches!(cause, turso::Error::Error(message) if message.starts_with(
        "Internal error: missing backing table for sequence \"__turso_internal_autoincrement_"
    ))
}

/// Turso 0.8.4 exposes its row conflict through the generic SQL error variant.
pub(crate) fn is_write_conflict(error: &turso::Error) -> bool {
    match error {
        turso::Error::Busy(_) | turso::Error::BusySnapshot(_) => true,
        turso::Error::Error(message) => {
            message == &turso::core::LimboError::WriteWriteConflict.to_string()
        }
        turso::Error::BatchStatementFailed { error, .. } => is_write_conflict(error),
        _ => false,
    }
}
