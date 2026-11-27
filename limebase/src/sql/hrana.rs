//! Execute Hrana stream operations against a Limebase SQL session.
use crate::sql::{Engine, Session};
use anyhow::{Result, bail, ensure};
use libsql_hrana::proto as p;
use turso_parser::parser::Parser;

pub fn sql_error(err: anyhow::Error) -> p::Error {
    let code = match err.downcast_ref::<crate::Error>() {
        Some(crate::Error::ReadOnly) => "SQLITE_READONLY",
        Some(crate::Error::Conflict(_)) => "SQLITE_BUSY",
        Some(crate::Error::Sql(error)) if crate::sql::is_write_conflict(error) => "SQLITE_BUSY",
        Some(crate::Error::Fenced { .. }) => "WRITER_FENCED",
        Some(crate::Error::OutcomeUnknown { .. }) => "COMMIT_OUTCOME_UNKNOWN",
        _ if err.to_string() == "database is busy" => "SQLITE_BUSY",
        _ => "SQL_ERROR",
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
    use p::{StreamRequest as Q, StreamResponse as R};
    Ok(match request {
        Q::Close(_) => R::Close(Default::default()),
        Q::GetAutocommit(_) => R::GetAutocommit(p::GetAutocommitStreamResp {
            is_autocommit: s.autocommit(),
        }),
        Q::Execute(q) => R::Execute(p::ExecuteStreamResp {
            result: s.execute(engine, q.stmt).await?,
        }),
        Q::Batch(q) => {
            let batch = Batch::new(q.batch)?;
            R::Batch(p::BatchStreamResp {
                result: batch.execute(engine, s).await,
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
            R::Describe(p::DescribeStreamResp {
                result: s.describe(engine, sql).await?,
            })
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
pub struct Batch(p::Batch);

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

fn condition(c: &p::BatchCond, result: &p::BatchResult, autocommit: bool) -> bool {
    use p::BatchCond as C;
    match c {
        C::Ok { step } => result.step_results[*step as usize].is_some(),
        C::Error { step } => result.step_errors[*step as usize].is_some(),
        C::Not { cond } => !condition(cond, result, autocommit),
        C::And(list) => list.conds.iter().all(|c| condition(c, result, autocommit)),
        C::Or(list) => list.conds.iter().any(|c| condition(c, result, autocommit)),
        C::IsAutocommit {} => autocommit,
        C::None => unreachable!("validated batch condition"),
    }
}

impl Batch {
    pub async fn execute(self, engine: &Engine, session: &mut Session) -> p::BatchResult {
        let mut result = p::BatchResult::default();
        for step in self.0.steps {
            let run = match step.condition {
                Some(c) => condition(&c, &result, session.autocommit()),
                None => true,
            };
            let (value, error) = if run {
                match session.execute(engine, step.stmt).await {
                    Ok(value) => (Some(value), None),
                    Err(e) => (None, Some(sql_error(e))),
                }
            } else {
                (None, None)
            };
            result.step_results.push(value);
            result.step_errors.push(error);
        }
        result
    }
}
