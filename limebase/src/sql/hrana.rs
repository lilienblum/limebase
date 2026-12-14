//! Execute Hrana stream operations against a Limebase SQL session.

use crate::sql::{Budget, Engine, QueryError, Session};
use anyhow::{Result, bail, ensure};
use libsql_hrana::proto as p;
use turso::core::ast::{Cmd, Stmt, TransactionType};
use turso_parser::parser::Parser;

pub(super) const MAX_BATCH_WAIT: std::time::Duration = std::time::Duration::from_secs(5);

pub fn sql_error(err: anyhow::Error) -> p::Error {
    let code = match err.downcast_ref::<QueryError>() {
        Some(QueryError::WriterBusy) => "SQLITE_BUSY",
        Some(QueryError::Timeout) => "SQLITE_INTERRUPT",
        Some(QueryError::TooBig | QueryError::ResultTooBig) => "SQLITE_TOOBIG",
        None => match err.downcast_ref::<crate::Error>() {
            Some(crate::Error::ReadOnly) => "SQLITE_READONLY",
            Some(crate::Error::Conflict(_)) => "SQLITE_BUSY",
            Some(crate::Error::Sql(error)) if crate::sql::is_write_conflict(error) => "SQLITE_BUSY",
            Some(crate::Error::Sql(error))
                if matches!(super::statement_error(error), turso::Error::Constraint(_)) =>
            {
                "SQLITE_CONSTRAINT"
            }
            Some(crate::Error::OutcomeUnknown { .. }) => "COMMIT_OUTCOME_UNKNOWN",
            _ if err.is::<super::TransactionAborted>() => "TRANSACTION_CLOSED",
            _ if err.to_string() == "database is busy" => "SQLITE_BUSY",
            _ => "SQL_ERROR",
        },
    };
    p::Error {
        code: code.into(),
        message: err.to_string(),
    }
}

pub async fn dispatch(
    engine: &Engine,
    s: &mut Session,
    request: p::StreamRequest,
) -> Result<p::StreamResponse> {
    dispatch_with_budget(engine, s, request, &mut Budget::new(engine.query_limits())).await
}

pub(crate) async fn dispatch_with_budget(
    engine: &Engine,
    s: &mut Session,
    request: p::StreamRequest,
    budget: &mut Budget,
) -> Result<p::StreamResponse> {
    use p::{StreamRequest as Q, StreamResponse as R};
    Ok(match request {
        Q::Close(_) => R::Close(Default::default()),
        Q::GetAutocommit(_) => R::GetAutocommit(p::GetAutocommitStreamResp {
            is_autocommit: s.autocommit(),
        }),
        Q::Execute(q) => R::Execute(p::ExecuteStreamResp {
            result: s.collect(engine, q.stmt, budget).await?,
        }),
        Q::Batch(q) => {
            budget.reserve_steps(q.batch.steps.len())?;
            let batch = Batch::new(q.batch)?;
            R::Batch(p::BatchStreamResp {
                result: batch
                    .try_execute(engine, s, budget)
                    .await
                    .map_err(|failure| failure.error)?,
            })
        }
        Q::StoreSql(q) => {
            ensure!(!s.stored.contains_key(&q.sql_id), "duplicate SQL ID");
            s.stored.insert(q.sql_id, q.sql);
            R::StoreSql(Default::default())
        }
        Q::CloseSql(q) => {
            s.stored.remove(&q.sql_id);
            R::CloseSql(Default::default())
        }
        Q::Describe(q) => {
            let sql = s.sql(q.sql, q.sql_id)?;
            let result = s.describe(engine, sql).await?;
            budget.json(&result)?;
            R::Describe(p::DescribeStreamResp { result })
        }
        Q::Sequence(q) => {
            let sql = s.sql(q.sql, q.sql_id)?;
            let mut parser = Parser::new(sql.as_bytes());
            let mut start = 0;
            while parser.next_cmd()?.is_some() {
                let end = parser.offset();
                s.execute(engine, p::Stmt::new(&sql[start..end], false))
                    .await?;
                start = end;
            }
            R::Sequence(Default::default())
        }
        Q::None => bail!("unknown request type"),
    })
}

/// Batch conditions refer only to preceding steps. Validate before taking a session baton.
pub struct Batch(pub(super) p::Batch);

impl Batch {
    pub fn new(batch: p::Batch) -> Result<Self> {
        // Validate every reference before any step can change the database.
        fn validate(cond: &p::BatchCond, current: usize) -> Result<()> {
            use p::BatchCond as C;
            match cond {
                C::Ok { step } | C::Error { step } => {
                    ensure!((*step as usize) < current, "invalid batch step");
                }
                C::Not { cond } => validate(cond, current)?,
                C::And(list) | C::Or(list) => {
                    for cond in &list.conds {
                        validate(cond, current)?;
                    }
                }
                C::IsAutocommit {} => {}
                C::None => bail!("missing condition"),
            }
            Ok(())
        }

        for (index, step) in batch.steps.iter().enumerate() {
            if let Some(cond) = &step.condition {
                validate(cond, index)?;
            }
        }
        Ok(Self(batch))
    }
}

/// Skipped steps have neither outcome and satisfy neither kind of reference.
pub(crate) struct BatchSteps<'a> {
    steps: std::iter::Enumerate<std::vec::IntoIter<p::BatchStep>>,
    outcomes: Vec<Option<bool>>,
    admission: BatchAdmission<'a>,
}

enum BatchAdmission<'a> {
    Direct,
    Exclusive {
        _turn: tokio::sync::MutexGuard<'a, ()>,
    },
    Busy,
}

impl BatchSteps<'_> {
    pub(crate) fn next(&mut self, session: &Session) -> Option<(usize, Result<p::Stmt>)> {
        for (index, step) in &mut self.steps {
            if step
                .condition
                .as_ref()
                .is_none_or(|c| condition(c, &self.outcomes, session.autocommit()))
            {
                let stmt = if index == 0 && matches!(self.admission, BatchAdmission::Busy) {
                    Err(anyhow::anyhow!("database is busy"))
                } else {
                    Ok(step.stmt)
                };
                return Some((index, stmt));
            }
            self.outcomes.push(None);
        }
        None
    }

    pub(crate) fn record(&mut self, success: bool, session: &Session) {
        self.outcomes.push(Some(success));
        // A batch may run more SQL after COMMIT or a failed BEGIN. Only its
        // first transaction owns the turn, including during durable publication.
        if session.autocommit() {
            self.admission = BatchAdmission::Direct;
        }
    }
}

pub(super) fn condition(c: &p::BatchCond, outcomes: &[Option<bool>], autocommit: bool) -> bool {
    use p::BatchCond as C;
    match c {
        C::Ok { step } => outcomes[*step as usize] == Some(true),
        C::Error { step } => outcomes[*step as usize] == Some(false),
        C::Not { cond } => !condition(cond, outcomes, autocommit),
        C::And(list) => list
            .conds
            .iter()
            .all(|c| condition(c, outcomes, autocommit)),
        C::Or(list) => list
            .conds
            .iter()
            .any(|c| condition(c, outcomes, autocommit)),
        C::IsAutocommit {} => autocommit,
        C::None => unreachable!("validated batch condition"),
    }
}

impl Batch {
    fn is_exclusive_transaction(&self, session: &Session) -> bool {
        let [first, .., last] = self.0.steps.as_slice() else {
            return false;
        };
        let command = |step: &p::BatchStep| {
            let sql = match (step.stmt.sql.as_deref(), step.stmt.sql_id) {
                (Some(sql), None) => sql,
                (None, Some(id)) => session.stored.get(&id)?,
                _ => return None,
            };
            super::parse_one(sql).ok()
        };
        session.autocommit()
            && first.condition.is_none()
            && matches!(
                command(first),
                Some(Cmd::Stmt(Stmt::Begin {
                    typ: Some(TransactionType::Immediate | TransactionType::Exclusive),
                    ..
                }))
            )
            && matches!(
                command(last),
                Some(Cmd::Stmt(
                    Stmt::Commit { .. }
                        | Stmt::Rollback {
                            savepoint_name: None,
                            ..
                        }
                ))
            )
    }

    pub(crate) async fn into_steps<'a>(
        self,
        engine: &'a Engine,
        session: &Session,
    ) -> BatchSteps<'a> {
        // A skipped conditional COMMIT can leave the baton open. Dropping
        // BatchSteps releases the turn even then. Bound the number of waiting
        // requests and their wait when storage is slow.
        let admission = if !self.is_exclusive_transaction(session) {
            BatchAdmission::Direct
        } else if let Ok(turn) = engine.exclusive_batches.try_lock() {
            BatchAdmission::Exclusive { _turn: turn }
        } else if let Ok(_place) = engine.batch_waiters.try_acquire()
            && let Ok(turn) =
                tokio::time::timeout(MAX_BATCH_WAIT, engine.exclusive_batches.lock()).await
        {
            BatchAdmission::Exclusive { _turn: turn }
        } else {
            BatchAdmission::Busy
        };
        self.steps(admission)
    }

    fn steps(self, admission: BatchAdmission<'_>) -> BatchSteps<'_> {
        BatchSteps {
            outcomes: Vec::new(),
            steps: self.0.steps.into_iter().enumerate(),
            admission,
        }
    }

    /// A read-only autocommit batch acquires a fresh snapshot per statement.
    /// Keep the definitions it uses so the next request can change stored SQL
    /// as soon as it receives the rotated baton.
    #[cfg(feature = "http")]
    pub(crate) fn read_session(&self, session: &Session) -> Option<Session> {
        if !session.autocommit() || session.transaction_aborted() {
            return None;
        }
        let mut reader = Session {
            foreign_keys: session.foreign_keys,
            ..Session::default()
        };
        for step in &self.0.steps {
            let sql = match (step.stmt.sql.as_deref(), step.stmt.sql_id) {
                (Some(text), None) => text,
                (None, Some(id)) if reader.stored.contains_key(&id) => continue,
                (None, Some(id)) => session.stored.get(&id)?,
                _ => return None,
            };
            let cmd = super::parse_one(sql).ok()?;
            if super::statement_access(&cmd).ok()? != super::Access::Snapshot {
                return None;
            }
            if let Some(id) = step.stmt.sql_id {
                reader.stored.insert(id, sql.to_owned());
            }
        }
        Some(reader)
    }

    pub async fn execute(self, engine: &Engine, session: &mut Session) -> p::BatchResult {
        let mut budget = Budget::new(engine.query_limits());
        if let Err(err) = budget.reserve_steps(self.0.steps.len()) {
            return p::BatchResult {
                step_errors: vec![Some(sql_error(err))],
                step_results: vec![None],
                ..Default::default()
            };
        }
        self.try_execute(engine, session, &mut budget)
            .await
            .unwrap_or_else(|failure| failure.into_step_result())
    }

    // A staged member may have committed even if its provisional results have
    // been withheld. Hrana clients interpret absent results as skipped steps,
    // so report that uncertainty for the whole request, with the member's receipt.
    async fn try_execute(
        self,
        engine: &Engine,
        session: &mut Session,
        budget: &mut Budget,
    ) -> Result<p::BatchResult, Box<super::ordered::FailedCommit>> {
        let steps = if let Some(queue) = &engine.ordered_batches
            && session.autocommit()
            && !session.foreign_keys
            && !session.transaction_aborted()
            && let Some(commit) = self.groupable_commit()
        {
            match queue.execute(engine, self, commit).await {
                super::ordered::Outcome::Finished(result, receipt) => {
                    if let Some(receipt) = receipt {
                        session.record_commit(receipt);
                    }
                    return Ok(result);
                }
                super::ordered::Outcome::Unconfirmed(failure) => return Err(Box::new(failure)),
                super::ordered::Outcome::Direct(batch) => batch.into_steps(engine, session).await,
                super::ordered::Outcome::Busy(batch) => batch.steps(BatchAdmission::Busy),
            }
        } else {
            self.into_steps(engine, session).await
        };
        let mut result = p::BatchResult {
            step_results: vec![None; steps.steps.len()],
            step_errors: vec![None; steps.steps.len()],
            ..Default::default()
        };
        let mut steps = steps;
        while let Some((index, stmt)) = steps.next(session) {
            let value = match stmt {
                Ok(stmt) => session.collect(engine, stmt, budget).await,
                Err(error) => Err(error),
            };
            steps.record(value.is_ok(), session);
            match value {
                Ok(value) => result.step_results[index] = Some(value),
                Err(error) => result.step_errors[index] = Some(budget.error(error)),
            }
        }
        Ok(result)
    }
}
