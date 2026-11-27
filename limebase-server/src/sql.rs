use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use anyhow::{Result, anyhow, bail, ensure};
use libsql_hrana::proto as p;
use limebase::{Database, Transaction};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use turso::{Value, params::Params};
use turso_parser::{
    ast::{Cmd, PragmaBody, Stmt, TransactionType},
    lexer::Lexer,
    parser::Parser,
    token::TokenType,
};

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

pub struct Engine {
    pub db: Database,
    pub writer: Arc<Semaphore>,
    pub(crate) first_read: Option<Mutex<Option<Transaction>>>,
}

/// Execute one autocommit statement directly against storage with the same
/// SQL rules, fencing and result types as the HTTP endpoint.
pub async fn query_once(db: Database, sql: String) -> Result<p::StmtResult> {
    let engine = Engine {
        db,
        writer: Arc::new(Semaphore::new(1)),
        first_read: None,
    };
    let mut session = Session::default();
    let result = session.execute(&engine, p::Stmt::new(sql, true)).await?;
    ensure!(
        session.autocommit(),
        "query expects one autocommit statement"
    );
    Ok(result)
}

impl Engine {
    fn reserve(&self) -> Result<OwnedSemaphorePermit> {
        if self.db.is_read_only() {
            return Err(limebase::Error::ReadOnly.into());
        }
        self.writer
            .clone()
            .try_acquire_owned()
            .map_err(|_| anyhow!("database is busy"))
    }

    async fn begin(&self, write: bool) -> Result<(Option<OwnedSemaphorePermit>, Transaction)> {
        if !write {
            if let Some(tx) = self
                .first_read
                .as_ref()
                .and_then(|slot| slot.lock().unwrap().take())
            {
                return Ok((None, tx));
            }
            return Ok((None, self.db.begin().await?));
        }
        let writer = self.reserve()?;
        // Waiting here would stop an admitted deferred transaction from reserving the writer.
        let tx = self
            .db
            .try_begin()
            .await?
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
        let params = parameters(&sql, stmt.args, stmt.named_args)?;
        match &cmd {
            Cmd::Stmt(Stmt::Begin { typ, .. }) => {
                ensure!(self.autocommit(), "transaction already open");
                let write = matches!(
                    typ,
                    Some(TransactionType::Immediate | TransactionType::Exclusive)
                );
                let (writer, tx) = engine.begin(write).await?;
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

        let write = writes_database(&cmd)?;
        let want_rows = stmt.want_rows.unwrap_or(true);
        if let Some(tx) = &self.transaction {
            if write && self.writer.is_none() {
                self.writer = Some(engine.reserve()?);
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

        let (_permit, tx) = engine.begin(write).await?;
        let result = run_statement(&tx, &sql, &cmd, params, want_rows).await?;
        if write {
            self.committed_revision = Some(tx.commit().await?.revision);
        }
        Ok(result)
    }

    pub async fn describe(&self, engine: &Engine, sql: String) -> Result<p::DescribeResult> {
        let cmd = parse_one(&sql)?;
        let owned;
        let tx = match &self.transaction {
            Some(tx) => tx,
            None => {
                owned = engine.begin(false).await?.1;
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
            is_readonly: writes_database(&cmd).map_or_else(|_| cmd.readonly(), |write| !write),
            is_explain: cmd.is_explain(),
        })
    }
}

fn parse_one(sql: &str) -> Result<Cmd> {
    let mut parser = Parser::new(sql.as_bytes());
    let cmd = parser
        .next_cmd()?
        .ok_or_else(|| anyhow!("empty SQL statement"))?;
    ensure!(
        parser.next_cmd()?.is_none(),
        "expected a single SQL statement"
    );
    Ok(cmd)
}

fn writes_database(cmd: &Cmd) -> Result<bool> {
    if cmd.is_explain() {
        return Ok(false);
    }
    match cmd.stmt() {
        Stmt::Select(_) => Ok(false),
        Stmt::Pragma { name, body }
            if !matches!(body, Some(PragmaBody::Equals(_)))
                && matches!(
                    name.name.as_str().to_ascii_lowercase().as_str(),
                    "table_info"
                        | "table_xinfo"
                        | "index_info"
                        | "index_list"
                        | "foreign_key_list"
                        | "integrity_check"
                ) =>
        {
            Ok(false)
        }
        Stmt::Pragma { name, body } if name.name.as_str().eq_ignore_ascii_case("user_version") => {
            Ok(body.is_some())
        }
        Stmt::Pragma { name, body: None }
            if name.name.as_str().eq_ignore_ascii_case("schema_version") =>
        {
            Ok(false)
        }
        Stmt::Insert { .. }
        | Stmt::Update(_)
        | Stmt::Delete { .. }
        | Stmt::CreateTable {
            temporary: false, ..
        }
        | Stmt::CreateView {
            temporary: false, ..
        }
        | Stmt::CreateTrigger {
            temporary: false, ..
        }
        | Stmt::CreateIndex { .. }
        | Stmt::AlterTable(_)
        | Stmt::DropTable { .. }
        | Stmt::DropView { .. }
        | Stmt::DropIndex { .. }
        | Stmt::DropTrigger { .. } => Ok(true),
        _ => bail!("this statement is unsupported by the v0 HTTP server"),
    }
}

// SQLite numbers each distinct named parameter once. The lexer skips parameter-like text in literals and comments.
fn slots(sql: &str) -> Result<Vec<Option<String>>> {
    let mut slots = Vec::new();
    for token in Lexer::new(sql.as_bytes()) {
        let token = token?;
        if token.token_type != TokenType::TK_VARIABLE {
            continue;
        }
        let name = token.to_utf8();
        if name == "?" {
            slots.push(None);
        } else if let Some(index) = name.strip_prefix('?') {
            let index: usize = index.parse()?;
            ensure!((1..=32766).contains(&index), "invalid parameter index");
            slots.resize(slots.len().max(index), None);
            if slots[index - 1].is_none() {
                slots[index - 1] = Some(name);
            }
        } else if !slots.contains(&Some(name.clone())) {
            slots.push(Some(name));
        }
    }
    Ok(slots)
}

fn parameters(sql: &str, args: Vec<p::Value>, named: Vec<p::NamedArg>) -> Result<Params> {
    let slots = slots(sql)?;
    ensure!(
        args.len() + named.len() == slots.len(),
        "incorrect number of bound arguments"
    );
    let mut values: Vec<Option<Value>> = args
        .into_iter()
        .map(|v| value(v).map(Some))
        .collect::<Result<_>>()?;
    values.resize(slots.len(), None);
    for arg in named {
        let i = slots
            .iter()
            .position(|s| {
                s.as_deref().is_some_and(|s| {
                    s == arg.name || s.strip_prefix([':', '@', '$']) == Some(&arg.name)
                })
            })
            .ok_or_else(|| anyhow!("unknown named argument"))?;
        ensure!(values[i].is_none(), "duplicate bound argument");
        values[i] = Some(value(arg.value)?);
    }
    Ok(Params::Positional(
        values
            .into_iter()
            .collect::<Option<_>>()
            .ok_or_else(|| anyhow!("missing argument"))?,
    ))
}

fn value(value: p::Value) -> Result<Value> {
    Ok(match value {
        p::Value::Null => Value::Null,
        p::Value::Integer { value } => Value::Integer(value),
        p::Value::Float { value } => Value::Real(value),
        p::Value::Text { value } => Value::Text(value.to_string()),
        p::Value::Blob { value } => Value::Blob(value.to_vec()),
        p::Value::None => bail!("missing value"),
    })
}

async fn run_statement(
    tx: &Transaction,
    sql: &str,
    cmd: &Cmd,
    params: Params,
    want_rows: bool,
) -> Result<p::StmtResult> {
    let returning = match cmd {
        Cmd::Stmt(Stmt::Insert { returning, .. } | Stmt::Delete { returning, .. }) => {
            !returning.is_empty()
        }
        Cmd::Stmt(Stmt::Update(update)) => !update.returning.is_empty(),
        _ => false,
    };
    let savepoint = returning && want_rows;
    if savepoint {
        tx.execute("SAVEPOINT limebase_returning", ()).await?;
    }

    let result = tx.run(sql, params).await;
    let executed = result.is_ok();
    let response = match result {
        Ok(result) => format_result(tx, result, returning, want_rows).await,
        Err(err) => Err(err.into()),
    };
    if savepoint && tx.is_active()? {
        // Undo a successful write if its result cannot be encoded. Preserve SQL conflict policies.
        if executed && response.is_err() {
            tx.execute("ROLLBACK TO limebase_returning", ()).await?;
        }
        tx.execute("RELEASE limebase_returning", ()).await?;
    }
    response
}

async fn format_result(
    tx: &Transaction,
    result: turso::BatchResult,
    returning: bool,
    want_rows: bool,
) -> Result<p::StmtResult> {
    let affected_row_count = if returning {
        // Turso's batch API reports zero changes for every statement with result columns.
        let changes = tx.run("SELECT changes()", ()).await?;
        let row = changes
            .rows()
            .first()
            .ok_or_else(|| anyhow!("missing statement change count"))?;
        u64::try_from(row.get::<i64>(0)?)?
    } else {
        result.rows_affected()
    };

    let cols: Vec<_> = result
        .columns()
        .iter()
        .map(|c| p::Col {
            name: Some(c.name().into()),
            decltype: c.decl_type().map(str::to_owned),
        })
        .collect();
    let mut rows = Vec::new();
    if want_rows {
        for row in result.rows() {
            let mut values = Vec::with_capacity(cols.len());
            for i in 0..cols.len() {
                values.push(match row.get_value(i)? {
                    Value::Null => p::Value::Null,
                    Value::Integer(value) => p::Value::Integer { value },
                    Value::Real(value) => {
                        ensure!(value.is_finite(), "non-finite floating-point result");
                        p::Value::Float { value }
                    }
                    Value::Text(value) => p::Value::Text {
                        value: value.into(),
                    },
                    Value::Blob(value) => p::Value::Blob {
                        value: value.into(),
                    },
                });
            }
            rows.push(p::Row { values });
        }
    }
    Ok(p::StmtResult {
        cols,
        rows,
        affected_row_count,
        last_insert_rowid: result.last_insert_rowid(),
        ..Default::default()
    })
}
