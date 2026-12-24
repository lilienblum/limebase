//! SQL statement classification, parameter binding and result conversion.

use std::collections::HashMap;

use anyhow::{Result, anyhow, bail, ensure};
use libsql_hrana::proto as p;
use turso::core::ast::{Cmd, Expr, Literal, PragmaBody, Stmt};
use turso::{Value, params::Params};
use turso_parser::{lexer::Lexer, parser::Parser, token::TokenType};

use super::Access;
use crate::Transaction;

pub(crate) fn parse_one(sql: &str) -> Result<Cmd> {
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

pub(super) fn statement_access(cmd: &Cmd) -> Result<Access> {
    if cmd.is_explain() {
        return Ok(Access::Snapshot);
    }
    match cmd.stmt() {
        Stmt::Select(_) => Ok(Access::Snapshot),
        Stmt::Pragma { name, body }
            if !matches!(body, Some(PragmaBody::Equals(_)))
                && matches!(
                    name.name.as_str().to_ascii_lowercase().as_str(),
                    "table_info"
                        | "table_xinfo"
                        | "index_info"
                        | "index_list"
                        | "foreign_key_list"
                        | "foreign_key_check"
                        | "integrity_check"
                ) =>
        {
            Ok(Access::Snapshot)
        }
        Stmt::Pragma { name, body }
            if matches!(
                name.name.as_str().to_ascii_lowercase().as_str(),
                "user_version" | "auto_vacuum"
            ) =>
        {
            Ok(if body.is_some() {
                Access::Exclusive
            } else {
                Access::Snapshot
            })
        }
        Stmt::Pragma { name, body: None }
            if name.name.as_str().eq_ignore_ascii_case("application_id")
                || name.name.as_str().eq_ignore_ascii_case("schema_version")
                || name.name.as_str().eq_ignore_ascii_case("foreign_keys") =>
        {
            Ok(Access::Snapshot)
        }
        Stmt::Insert { .. } | Stmt::Update(_) | Stmt::Delete { .. } => Ok(Access::Concurrent),
        Stmt::CreateTable {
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
        | Stmt::DropTrigger { .. } => Ok(Access::Exclusive),
        _ => bail!("this statement is unsupported by the Limebase SQL service"),
    }
}

pub(super) fn foreign_keys_assignment(cmd: &Cmd) -> Result<Option<bool>> {
    let Stmt::Pragma {
        name,
        body: Some(PragmaBody::Equals(expr) | PragmaBody::Call(expr)),
    } = cmd.stmt()
    else {
        return Ok(None);
    };
    if !name.name.as_str().eq_ignore_ascii_case("foreign_keys") {
        return Ok(None);
    }
    ensure!(
        name.namespace
            .as_ref()
            .is_none_or(|db| db.as_str().eq_ignore_ascii_case("main")),
        "unknown database for PRAGMA foreign_keys"
    );
    let value = match expr.as_ref() {
        Expr::Name(name) | Expr::Id(name) => name.as_str(),
        Expr::Literal(Literal::Keyword(s) | Literal::Numeric(s)) => s,
        Expr::Literal(Literal::String(s)) => s.trim_matches('\''),
        Expr::Literal(Literal::True) => return Ok(Some(true)),
        Expr::Literal(Literal::False) => return Ok(Some(false)),
        _ => bail!("expected a boolean for PRAGMA foreign_keys"),
    };
    match value.to_ascii_lowercase().as_str() {
        "on" | "true" | "yes" | "1" => Ok(Some(true)),
        "off" | "false" | "no" | "0" => Ok(Some(false)),
        _ => bail!("expected a boolean for PRAGMA foreign_keys"),
    }
}

/// Turso applies some settings during preparation, even for EXPLAIN. These
/// introspection pragmas take a query argument and can use the transaction's schema.
pub(super) fn pragma_sets_value(cmd: &Cmd) -> bool {
    let Stmt::Pragma {
        name,
        body: Some(_),
    } = cmd.stmt()
    else {
        return false;
    };
    !matches!(
        name.name.as_str().to_ascii_lowercase().as_str(),
        "index_info"
            | "index_xinfo"
            | "index_list"
            | "foreign_key_list"
            | "foreign_key_check"
            | "table_list"
            | "table_info"
            | "table_xinfo"
            | "integrity_check"
            | "database_list"
            | "quick_check"
    )
}

// Turso numbers each distinct named parameter once. The lexer skips parameter-like text in literals and comments.
pub(super) fn slots(sql: &str) -> Result<Vec<Option<String>>> {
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

pub(super) fn parameters(
    sql: &str,
    cmd: &Cmd,
    args: &[p::Value],
    named: &[p::NamedArg],
) -> Result<Params> {
    let slots = slots(sql)?;
    ensure!(
        args.len() + named.len() <= slots.len(),
        "incorrect number of bound arguments"
    );
    let mut values = args.iter().map(value).collect::<Result<Vec<_>>>()?;
    values.resize(slots.len(), Value::Null);
    let mut bound = args.len();
    if !named.is_empty() {
        let mut bindings = HashMap::with_capacity(named.len());
        for arg in named {
            ensure!(
                bindings
                    .insert(arg.name.as_str(), (&arg.value, false))
                    .is_none(),
                "duplicate bound argument"
            );
        }
        for (index, name) in slots.iter().enumerate() {
            let Some(name) = name.as_deref() else {
                continue;
            };
            // A bare Hrana name can bind several parameter slots. An explicit prefix
            // overrides that fallback only for the matching slot.
            let key = if bindings.contains_key(name) {
                Some(name)
            } else {
                name.strip_prefix([':', '@', '$'])
            };
            if let Some((arg, used)) = key.and_then(|key| bindings.get_mut(key)) {
                ensure!(index >= args.len(), "duplicate bound argument");
                values[index] = value(arg)?;
                *used = true;
                bound += 1;
            }
        }
        ensure!(
            bindings.values().all(|(_, used)| *used),
            "unknown named argument"
        );
    }
    // EXPLAIN prepares a program without executing it; its unbound slots remain NULL.
    ensure!(
        bound == slots.len() || cmd.is_explain(),
        "incorrect number of bound arguments"
    );
    Ok(Params::Positional(values))
}

fn value(value: &p::Value) -> Result<Value> {
    Ok(match value {
        p::Value::Null => Value::Null,
        p::Value::Integer { value } => Value::Integer(*value),
        p::Value::Float { value } => Value::Real(*value),
        p::Value::Text { value } => Value::Text(value.to_string()),
        p::Value::Blob { value } => Value::Blob(value.to_vec()),
        p::Value::None => bail!("missing value"),
    })
}

/// A pipeline collects its rows. A cursor encodes each row as Turso produces it.
pub trait ResultRows {
    /// Return true only when the consumer applies backpressure and releases
    /// delivered rows. Such a sink is charged per row. Time spent consuming
    /// each row is excluded from the statement timeout.
    fn streams_rows(&self) -> bool {
        false
    }

    fn begin(&mut self, cols: &[p::Col]) -> Result<()>;

    /// The size includes a conservative allowance for the NDJSON envelope.
    fn row(&mut self, row: p::Row, encoded_bytes: usize)
    -> impl Future<Output = Result<()>> + Send;
}

impl ResultRows for Vec<p::Row> {
    fn begin(&mut self, _: &[p::Col]) -> Result<()> {
        Ok(())
    }

    async fn row(&mut self, row: p::Row, _: usize) -> Result<()> {
        self.push(row);
        Ok(())
    }
}

pub(super) async fn run_statement(
    tx: &Transaction,
    sql: &str,
    cmd: &Cmd,
    params: Params,
    want_rows: bool,
    output: &mut super::limits::Output<'_, impl ResultRows>,
) -> Result<p::StmtResult> {
    let _reset = super::limits::Reset(&tx.connection);
    output.budget.limits.apply(&tx.connection)?;
    let returning = match cmd {
        Cmd::Stmt(Stmt::Insert { returning, .. } | Stmt::Delete { returning, .. }) => {
            !returning.is_empty()
        }
        Cmd::Stmt(Stmt::Update(update)) => !update.returning.is_empty(),
        _ => false,
    };
    let access = statement_access(cmd)?;
    if !returning && access != Access::Snapshot {
        // Non-returning writes have an empty column list. Reserve it before
        // changing a caller-owned transaction that may later be committed.
        output.budget.charge(b"[]".len())?;
        let result = tx.run(sql, params).await?;
        // The native engine counts internal catalog writes during DDL. Hrana
        // exposes rows changed by INSERT, UPDATE and DELETE in user tables.
        let affected = if access == Access::Concurrent {
            result.rows_affected()
        } else {
            0
        };
        let cols = columns(result.columns());
        return Ok(p::StmtResult {
            cols,
            affected_row_count: affected,
            last_insert_rowid: result.last_insert_rowid(),
            ..Default::default()
        });
    }

    let savepoint = returning;
    if savepoint {
        tx.execute("SAVEPOINT limebase_returning", ()).await?;
    }
    let mut delivering = false;
    let response = async {
        let streams_rows = want_rows && output.sink.streams_rows();
        let mut rows = tx
            .query_for_sink(sql, Some(cmd), params, streams_rows)
            .await?;
        let cols = columns(&rows.columns());
        // Step once before exposing metadata. A preparation/initial step error
        // (including the imported-sequence retry) emits no partial step.
        let mut next = rows.next().await?;
        delivering = true;
        output.begin(&cols)?;
        delivering = false;
        while let Some(row) = next {
            if want_rows {
                delivering = true;
                output.row(encode_row(row)?).await?;
                delivering = false;
            }
            // Large want_rows=false scans must also allow cancellation and peers to run.
            tokio::task::consume_budget().await;
            next = rows.next().await?;
        }
        let last_insert_rowid = rows.last_insert_rowid();
        drop(rows);
        delivering = true;
        let affected_row_count = if returning {
            // Turso reports zero changes for a statement with result columns.
            let result = tx.run("SELECT changes()", ()).await?;
            let row = result
                .rows()
                .first()
                .ok_or_else(|| anyhow!("missing statement change count"))?;
            u64::try_from(row.get::<i64>(0)?)?
        } else {
            0
        };
        Ok(p::StmtResult {
            cols,
            affected_row_count,
            last_insert_rowid,
            ..Default::default()
        })
    }
    .await;
    drop(_reset);
    if savepoint && tx.is_active()? {
        // A SQL error preserves its conflict policy. A conversion failure rolls
        // back the successful write, even inside a caller-owned transaction.
        if delivering && response.is_err() {
            tx.execute("ROLLBACK TO limebase_returning", ()).await?;
        }
        tx.execute("RELEASE limebase_returning", ()).await?;
    }
    response
}

pub(super) fn columns(cols: &[turso::Column]) -> Vec<p::Col> {
    cols.iter()
        .map(|c| p::Col {
            name: Some(c.name().into()),
            decltype: c.decl_type().map(str::to_owned),
        })
        .collect()
}

pub(super) fn encode_row(row: turso::Row) -> Result<p::Row> {
    let mut values = Vec::with_capacity(row.column_count());
    for i in 0..row.column_count() {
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
    Ok(p::Row { values })
}
