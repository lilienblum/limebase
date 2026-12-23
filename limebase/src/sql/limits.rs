//! Per-statement VM limits and the shared Hrana response budget.
use std::{io, time::Duration};

use anyhow::Result;
use libsql_hrana::proto as p;

use super::{Engine, ResultRows};

/// Limits for the SQL service and embedded Hrana sessions. Each size defaults
/// to 64 MiB. The VM deadline defaults to 30 seconds. Zero disables the timer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct QueryLimits {
    /// Bytes in one TEXT or BLOB, before Hrana encoding.
    pub max_value_bytes: usize,
    /// Bytes in one raw row (numbers count as eight, NULL as one).
    pub max_row_bytes: usize,
    /// Shared by a buffered pipeline, batch or spool. For streaming sinks
    /// this bounds each encoded row independently.
    pub max_result_bytes: usize,
    /// Wall time from the first VM step. Streaming sinks exclude the interval
    /// between a returned row and the next fetch. All fetches share one timeout.
    /// A queued write gets a separate wait of this duration for a writer slot.
    pub statement_timeout: Duration,
}

impl Default for QueryLimits {
    fn default() -> Self {
        const SIZE: usize = 64 * 1024 * 1024;
        Self {
            max_value_bytes: SIZE,
            max_row_bytes: SIZE,
            max_result_bytes: SIZE,
            statement_timeout: Duration::from_secs(30),
        }
    }
}

impl crate::Database {
    /// Set the limits inherited by SQL engines and archive snapshots on this
    /// handle. Low-level transactions and KV operations keep their own policy.
    pub fn with_query_limits(mut self, limits: QueryLimits) -> Self {
        self.query_limits = limits;
        self
    }
}

impl Engine {
    /// Limits applied to every SQL session using this engine.
    pub fn query_limits(&self) -> QueryLimits {
        self.db.query_limits
    }
}

/// Resource errors returned by SQL sessions. Downcast the returned anyhow
/// error to distinguish these from SQL or storage errors.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum QueryError {
    #[error("SQL value or row exceeds the configured size limit")]
    TooBig,
    #[error("SQL result exceeds the configured byte limit")]
    ResultTooBig,
    #[error("timed out waiting for a SQL writer slot")]
    WriterBusy,
    #[error("SQL statement deadline exceeded")]
    Timeout,
}

pub(super) fn classify(error: anyhow::Error) -> anyhow::Error {
    let sql = match error.downcast_ref::<crate::Error>() {
        Some(crate::Error::Sql(err)) => Some(err),
        _ => error.downcast_ref::<turso::Error>(),
    };
    match sql.map(super::statement_error) {
        Some(turso::Error::TooBig(_)) => QueryError::TooBig.into(),
        Some(turso::Error::Interrupt(_)) => QueryError::Timeout.into(),
        _ => error,
    }
}

impl QueryLimits {
    pub(crate) fn apply(self, connection: &turso::Connection) -> turso::Result<()> {
        // The pinned VM treats u64::MAX as permission to skip the statement
        // journal. Keep a finite RETURNING cap even for an unlimited result
        // budget. An INSERT ... SELECT can hit a value limit mid-write.
        connection.set_sql_limits(
            self.max_value_bytes,
            self.max_row_bytes.min(self.max_result_bytes),
            self.max_result_bytes.min(usize::MAX - 1),
        )?;
        let timeout = match self.statement_timeout {
            Duration::ZERO => Duration::ZERO,
            d => d.max(Duration::from_millis(1)),
        };
        connection.set_query_timeout(timeout)
    }

    pub(super) fn check_args(self, stmt: &p::Stmt) -> Result<()> {
        for arg in stmt
            .args
            .iter()
            .chain(stmt.named_args.iter().map(|a| &a.value))
        {
            let len = match arg {
                p::Value::Text { value } => value.len(),
                p::Value::Blob { value } => value.len(),
                _ => continue,
            };
            if len > self.max_value_bytes {
                return Err(QueryError::TooBig.into());
            }
        }
        Ok(())
    }
}

// A connection can be reused for a different handle or internal publication.
// Never let a user's small cap or deadline affect that work.
pub(super) struct Reset<'a>(pub &'a turso::Connection);

impl Drop for Reset<'_> {
    fn drop(&mut self) {
        let _ = self.0.set_query_timeout(Duration::ZERO);
        let _ = self.0.set_sql_limits(usize::MAX, usize::MAX, usize::MAX);
    }
}

pub(crate) struct Budget {
    pub limits: QueryLimits,
    remaining: usize,
}

impl Budget {
    pub fn new(limits: QueryLimits) -> Self {
        Self {
            limits,
            remaining: limits.max_result_bytes,
        }
    }

    // Reserve the fixed Hrana fields, counters and space for a terminal
    // error before executing any writes or allocating step result arrays.
    pub fn reserve_steps(&mut self, count: usize) -> Result<()> {
        self.charge(count.saturating_mul(256))
    }

    pub fn charge(&mut self, size: usize) -> Result<()> {
        self.remaining = self
            .remaining
            .checked_sub(size)
            .ok_or(QueryError::ResultTooBig)?;
        Ok(())
    }

    pub fn json(&mut self, value: &impl serde::Serialize) -> Result<()> {
        serde_json::to_writer(&mut *self, value).map_err(|_| QueryError::ResultTooBig)?;
        Ok(())
    }

    pub fn error(&mut self, error: anyhow::Error) -> p::Error {
        let mut error = super::hrana::sql_error(error);
        if self.json(&error).is_err() {
            // Use the terminal error space reserved per step. In particular,
            // callers must still see COMMIT_OUTCOME_UNKNOWN before retrying.
            error.message = "Error details exceeded the SQL response budget".into();
        }
        error
    }

    pub fn row(&mut self, row: &p::Row) -> Result<()> {
        // Include the cursor entry wrapper and newline even for pipeline rows.
        self.charge(24)?;
        for value in &row.values {
            self.charge(1)?;
            match value {
                // Hrana serializes integers as decimal strings. Count digits
                // without allocating a temporary String for every integer.
                p::Value::Integer { value } => {
                    let digits = value.unsigned_abs().checked_ilog10().unwrap_or(0) as usize + 1;
                    self.charge(
                        r#"{"type":"integer","value":""}"#.len() + digits + usize::from(*value < 0),
                    )?;
                }
                p::Value::Null => self.charge(r#"{"type":"null"}"#.len())?,
                p::Value::Blob { value } => {
                    // Reject over-budget blobs before allocating a base64 string.
                    self.charge(27 + value.len().saturating_mul(4).div_ceil(3))?;
                }
                _ => self.json(value)?,
            }
        }
        Ok(())
    }
}

impl io::Write for Budget {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.charge(buf.len()).map_err(io::Error::other)?;
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub(super) struct Output<'a, R> {
    pub budget: &'a mut Budget,
    pub sink: &'a mut R,
}

impl<R: ResultRows> Output<'_, R> {
    pub fn begin(&mut self, cols: &[p::Col]) -> Result<()> {
        self.budget.json(&cols)?;
        self.sink.begin(cols)
    }

    pub async fn row(&mut self, row: p::Row) -> Result<()> {
        let budget = if self.sink.streams_rows() {
            &mut Budget::new(self.budget.limits)
        } else {
            &mut *self.budget
        };
        let before = budget.remaining;
        budget.row(&row)?;
        self.sink.row(row, before - budget.remaining).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn integer_and_null_row_charges_match_hrana_json() {
        let mut values = vec![p::Value::Null];
        for value in [i64::MIN, i64::MAX, 0, -1, 1, -10, 10, 99, 100, -100] {
            values.push(p::Value::Integer { value });
        }
        for value in values {
            let bytes = 24 + 1 + serde_json::to_vec(&value).unwrap().len();
            let row = p::Row {
                values: vec![value],
            };
            let mut budget = Budget::new(QueryLimits {
                max_result_bytes: bytes,
                ..Default::default()
            });
            budget.row(&row).unwrap();
            assert_eq!(budget.remaining, 0);
            budget.remaining = bytes - 1;
            assert_eq!(
                budget.row(&row).unwrap_err().downcast_ref(),
                Some(&QueryError::ResultTooBig)
            );
        }
    }
}
