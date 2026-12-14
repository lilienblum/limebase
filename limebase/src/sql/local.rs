//! Blocking access to a standalone Turso WAL file for embedded hosts.
//!
//! Use this on blocking workers. Unlike a native primary, this mode needs
//! neither a key nor a private directory. The host owns backup and recovery.
//! All processes accessing a live file must use Turso's WAL coordination.
use std::{path::Path, time::Duration};

use anyhow::{Context, Result, ensure};
use futures_executor::block_on;
use turso::{Builder, IntoParams, Row};
use turso_parser::{
    ast::{Cmd, Stmt},
    parser::Parser,
};

use super::{Access, proto, statement};

pub use turso::Error as LocalError;

/// A blocking connection to a standalone Turso WAL file.
///
/// Hosts own encryption, backup, and lifecycle. Use Turso for every live
/// connection to the file. SQLite uses different locks. The direct SQL
/// methods are for trusted callers. For client SQL, configure limits with
/// [`Self::set_limits`] and use [`LocalStatement`] to enforce the SQL policy.
pub struct LocalConnection(turso::Connection);

impl LocalConnection {
    /// Open or create a file, or use `:memory:` for a private database.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        Self::connect(path.as_ref(), false)
    }

    /// Open an existing file without initializing a missing database.
    pub fn open_existing(path: impl AsRef<Path>) -> Result<Self> {
        std::fs::metadata(path.as_ref())?;
        Self::open(path)
    }

    pub fn open_read_only(path: impl AsRef<Path>) -> Result<Self> {
        Self::connect(path.as_ref(), true)
    }

    fn connect(path: &Path, read_only: bool) -> Result<Self> {
        if path != Path::new(":memory:") {
            // SQLite uses a separate lock domain from Turso's -tshm file.
            // Fail closed when a SQLite WAL index is already present.
            let mut index = path.as_os_str().to_owned();
            index.push("-shm");
            ensure!(
                !Path::new(&index).try_exists()?,
                "SQLite WAL index present for {}",
                path.display()
            );
        }
        let path = path.to_str().context("database path must be UTF-8")?;
        let db = block_on(
            Builder::new_local(path)
                .experimental_multiprocess_wal(path != ":memory:")
                .experimental_without_rowid(true)
                .experimental_generated_columns(true)
                .experimental_vacuum(true)
                .read_only(read_only)
                .build(),
        )?;
        let connection = Self(db.connect()?);
        connection.execute_batch("PRAGMA temp_store=MEMORY")?;
        Ok(connection)
    }

    pub fn busy_timeout(&self, duration: Duration) -> Result<()> {
        Ok(self.0.busy_timeout(duration)?)
    }

    pub fn set_limits(&self, limits: super::QueryLimits) -> Result<()> {
        Ok(limits.apply(&self.0)?)
    }

    pub fn is_autocommit(&self) -> Result<bool> {
        Ok(self.0.is_autocommit()?)
    }

    pub fn execute_batch(&self, sql: &str) -> Result<()> {
        Ok(block_on(self.0.execute_batch(sql))?)
    }

    pub fn execute(&self, sql: &str, params: impl IntoParams) -> Result<u64> {
        Ok(block_on(self.0.execute(sql, params))?)
    }

    pub fn query_row(&self, sql: &str, params: impl IntoParams) -> Result<Row> {
        let mut statement = block_on(self.0.prepare(sql))?;
        Ok(block_on(statement.query_row(params))?)
    }

    /// Collect a bounded administrative query. For streaming client queries
    /// use [`LocalStatement::query`].
    pub fn query(&self, sql: &str, params: impl IntoParams) -> Result<Vec<Row>> {
        let mut rows = block_on(self.0.query(sql, params))?;
        let mut result = Vec::new();
        while let Some(row) = block_on(rows.next())? {
            result.push(row);
        }
        Ok(result)
    }

    /// Flush the file before moving it without its sidecars.
    pub fn checkpoint(&self) -> Result<()> {
        let row = self.query_row("PRAGMA wal_checkpoint(TRUNCATE)", ())?;
        ensure!(
            row.get::<i64>(0)? == 0,
            "checkpoint blocked by another connection"
        );
        Ok(())
    }
}

/// Effects a host needs to track when pooling connections or running migrations.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LocalEffect {
    Read,
    Rows,
    Schema,
    Session,
    Transaction,
    Savepoint,
}

#[derive(Debug, thiserror::Error)]
pub enum StatementError {
    #[error("expected a single SQL statement")]
    Multiple,
    #[error("not authorized to execute this statement")]
    Denied,
    #[error("invalid arguments: {0}")]
    Arguments(#[source] anyhow::Error),
}

/// A single client statement, classified before Turso can apply any
/// prepare-time pragmas. Its SQL and classification cannot be changed separately.
pub struct LocalStatement<'a> {
    sql: &'a str,
    cmd: Cmd,
    effect: LocalEffect,
}

impl<'a> LocalStatement<'a> {
    pub fn parse(sql: &'a str) -> Result<Self> {
        let mut rest = sql;
        let stmt = Self::parse_next(&mut rest)?.context("empty SQL statement")?;
        ensure!(
            Parser::new(rest.as_bytes()).next_cmd()?.is_none(),
            StatementError::Multiple
        );
        Ok(stmt)
    }

    /// Consume one complete statement, including trigger bodies, from a script.
    pub fn parse_next(rest: &mut &'a str) -> Result<Option<Self>> {
        let mut parser = Parser::new(rest.as_bytes());
        let Some(cmd) = parser.next_cmd()? else {
            return Ok(None);
        };
        let (sql, tail) = rest.split_at(parser.offset());
        *rest = tail;
        // Inspect EXPLAIN's underlying statement too. Preparation alone can
        // change connection state.
        let effect = match cmd.stmt() {
            // A schema qualifier can put objects in temp even without TEMP.
            Stmt::CreateTable { tbl_name: name, .. }
            | Stmt::CreateTrigger {
                trigger_name: name, ..
            }
            | Stmt::CreateIndex { idx_name: name, .. }
            | Stmt::CreateView {
                view_name: name, ..
            } if name
                .db_name
                .as_ref()
                .is_some_and(|db| !db.as_ident().eq_ignore_ascii_case("main")) =>
            {
                return Err(StatementError::Denied.into());
            }
            Stmt::Begin { .. }
            | Stmt::Commit { .. }
            | Stmt::Rollback {
                savepoint_name: None,
                ..
            } => LocalEffect::Transaction,
            Stmt::Rollback {
                savepoint_name: Some(_),
                ..
            }
            | Stmt::Savepoint { .. }
            | Stmt::Release { .. } => LocalEffect::Savepoint,
            Stmt::Pragma {
                name,
                body: Some(_),
            } if name.name.as_str().eq_ignore_ascii_case("auto_vacuum") => {
                return Err(StatementError::Denied.into());
            }
            Stmt::Pragma { name, body: None }
                if matches!(
                    name.name.as_str().to_ascii_lowercase().as_str(),
                    "journal_mode" | "cache_size" | "page_size" | "page_count" | "synchronous"
                ) =>
            {
                LocalEffect::Read
            }
            _ if statement::foreign_keys_assignment(&cmd)?.is_some() => LocalEffect::Session,
            _ => {
                let inner;
                let checked = if cmd.is_explain() {
                    inner = Cmd::Stmt(cmd.stmt().clone());
                    &inner
                } else {
                    &cmd
                };
                match statement::statement_access(checked).map_err(|_| StatementError::Denied)? {
                    Access::Snapshot => LocalEffect::Read,
                    Access::Concurrent => LocalEffect::Rows,
                    _ => LocalEffect::Schema,
                }
            }
        };
        let effect = if cmd.is_explain() {
            ensure!(
                !matches!(cmd.stmt(), Stmt::Pragma { body: Some(_), .. }),
                StatementError::Denied
            );
            LocalEffect::Read
        } else {
            effect
        };
        Ok(Some(Self { sql, cmd, effect }))
    }

    /// The table named by a CREATE TRIGGER statement, for hosts validating
    /// an imported schema before performing administrative writes.
    pub fn trigger_target(&self) -> Option<&str> {
        match self.cmd.stmt() {
            Stmt::CreateTrigger { tbl_name, .. } => Some(tbl_name.name.as_str()),
            _ => None,
        }
    }

    pub fn effect(&self) -> LocalEffect {
        self.effect
    }

    pub fn is_explain(&self) -> bool {
        self.cmd.is_explain()
    }

    pub fn parameters(&self) -> Result<Vec<Option<String>>> {
        statement::slots(self.sql)
    }

    fn prepare(&self, connection: &LocalConnection) -> Result<turso::Statement> {
        // The SDK statement cache retains every distinct SQL string.
        // Clients can send arbitrarily many different statements.
        Ok(block_on(connection.0.prepare(self.sql))?)
    }

    pub fn columns(&self, connection: &LocalConnection) -> Result<Vec<turso::Column>> {
        // Turso applies foreign_keys while preparing. Describe has no effects.
        if self.effect == LocalEffect::Session {
            return Ok(Vec::new());
        }
        Ok(self.prepare(connection)?.columns())
    }

    /// Bind Hrana arguments and return a streaming cursor. Drain a write
    /// through the end of its results to ensure it commits.
    pub fn query(
        &self,
        connection: &LocalConnection,
        args: &[proto::Value],
        named: &[proto::NamedArg],
    ) -> Result<LocalRows> {
        let params = statement::parameters(self.sql, &self.cmd, args, named)
            .map_err(StatementError::Arguments)?;
        if self.effect == LocalEffect::Session && !connection.is_autocommit()? {
            // As in Hrana, foreign_keys is a no-op inside a transaction.
            return Ok(LocalRows(None));
        }
        let mut statement = self.prepare(connection)?;
        let rows = block_on(statement.query(params))?;
        Ok(LocalRows(Some(Cursor {
            statement,
            rows,
            dml: self.effect == LocalEffect::Rows,
        })))
    }
}

/// Streaming result of an embedded client statement.
pub struct LocalRows(Option<Cursor>);

struct Cursor {
    rows: turso::Rows,
    statement: turso::Statement,
    dml: bool,
}

impl LocalRows {
    pub fn columns(&self) -> Vec<turso::Column> {
        self.0.as_ref().map_or_else(Vec::new, |c| c.rows.columns())
    }

    pub fn next_row(&mut self) -> Result<Option<Row>> {
        match &mut self.0 {
            Some(c) => Ok(block_on(c.rows.next())?),
            None => Ok(None),
        }
    }

    pub fn affected_rows(&self) -> u64 {
        if let Some(c) = &self.0
            && c.dml
        {
            c.statement.n_change()
        } else {
            0
        }
    }

    pub fn last_insert_rowid(&self) -> Option<i64> {
        self.0.as_ref().and_then(|c| c.rows.last_insert_rowid())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn client_policy_applies_before_preparing_or_explaining() -> Result<()> {
        for sql in [
            "ATTACH 'other' AS db",
            "CREATE TABLE temp.scratch(x)",
            r#"CREATE VIEW "TeMp".recent AS SELECT 1"#,
            "CREATE INDEX [temp].idx ON t(x)",
            "VACUUM INTO 'other'",
            "PRAGMA journal_mode=DELETE",
            "EXPLAIN PRAGMA synchronous=OFF",
            "EXPLAIN ATTACH ? AS db",
            "SELECT 1; DELETE FROM t",
        ] {
            assert!(LocalStatement::parse(sql).is_err(), "{sql}");
        }
        let mut script =
            "CREATE TRIGGER tr AFTER INSERT ON t BEGIN SELECT ';'; SELECT 2; END; END;";
        let trigger = LocalStatement::parse_next(&mut script)?.unwrap();
        assert_eq!(trigger.trigger_target(), Some("t"));
        assert_eq!(trigger.effect(), LocalEffect::Schema);
        assert_eq!(
            LocalStatement::parse_next(&mut script)?.unwrap().effect(),
            LocalEffect::Transaction
        );
        assert!(LocalStatement::parse_next(&mut script)?.is_none());
        for sql in ["SAVEPOINT a", "ROLLBACK TO a", "RELEASE a"] {
            assert_eq!(LocalStatement::parse(sql)?.effect(), LocalEffect::Savepoint);
        }
        Ok(())
    }

    #[test]
    fn foreign_key_assignment_only_takes_effect_outside_a_transaction() -> Result<()> {
        let conn = LocalConnection::open(":memory:")?;
        conn.execute_batch("PRAGMA foreign_keys=ON")?;
        let off = LocalStatement::parse("PRAGMA foreign_keys=OFF")?;
        assert!(off.columns(&conn)?.is_empty());
        conn.execute_batch("BEGIN")?;
        assert!(off.query(&conn, &[], &[])?.next_row()?.is_none());
        conn.execute_batch("COMMIT")?;
        assert_eq!(conn.query_row("PRAGMA foreign_keys", ())?.get::<i64>(0)?, 1);
        assert!(off.query(&conn, &[], &[])?.next_row()?.is_none());
        assert_eq!(conn.query_row("PRAGMA foreign_keys", ())?.get::<i64>(0)?, 0);
        Ok(())
    }

    #[test]
    fn hrana_bindings_and_streaming_writes() -> Result<()> {
        let conn = LocalConnection::open(":memory:")?;
        conn.execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, value TEXT)")?;
        let insert = LocalStatement::parse("INSERT INTO t(value) VALUES(:v) RETURNING id")?;
        assert!(insert.query(&conn, &[], &[]).is_err());
        let args = [proto::NamedArg {
            name: "v".into(),
            value: proto::Value::Text {
                value: "hello".into(),
            },
        }];
        let mut rows = insert.query(&conn, &[], &args)?;
        assert_eq!(rows.next_row()?.unwrap().get::<i64>(0)?, 1);
        assert!(rows.next_row()?.is_none());
        assert_eq!(rows.last_insert_rowid(), Some(1));
        assert_eq!(rows.affected_rows(), 1);
        Ok(())
    }

    #[test]
    fn file_reopens_after_checkpoint() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("test.db");
        assert!(LocalConnection::open_existing(&path).is_err());
        let index = dir.path().join("test.db-shm");
        std::fs::write(&index, [])?;
        assert!(LocalConnection::open(&path).is_err());
        std::fs::remove_file(index)?;
        let writer = LocalConnection::open(&path)?;
        writer.execute_batch("CREATE TABLE t(x); INSERT INTO t VALUES(42)")?;
        let reader = LocalConnection::open_existing(&path)?;
        assert_eq!(reader.query_row("SELECT x FROM t", ())?.get::<i64>(0)?, 42);
        drop(reader);
        writer.checkpoint()?;
        drop(writer);
        let copy = dir.path().join("copy.db");
        std::fs::copy(path, &copy)?;
        let reader = LocalConnection::open_read_only(&copy)?;
        assert_eq!(reader.query_row("SELECT x FROM t", ())?.get::<i64>(0)?, 42);
        assert!(reader.execute("DELETE FROM t", ()).is_err());
        Ok(())
    }
}
