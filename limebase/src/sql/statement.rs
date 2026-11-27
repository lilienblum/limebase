//! SQL statement classification, parameter binding and result conversion.

use anyhow::{Result, anyhow, bail, ensure};
use libsql_hrana::proto as p;
use turso::{Value, params::Params};
use turso_parser::{
    ast::{Cmd, PragmaBody, Stmt},
    lexer::Lexer,
    parser::Parser,
    token::TokenType,
};

use super::Access;
use crate::Transaction;

pub(super) fn parse_one(sql: &str) -> Result<Cmd> {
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
                        | "integrity_check"
                ) =>
        {
            Ok(Access::Snapshot)
        }
        Stmt::Pragma { name, body } if name.name.as_str().eq_ignore_ascii_case("user_version") => {
            Ok(if body.is_some() {
                Access::Exclusive
            } else {
                Access::Snapshot
            })
        }
        Stmt::Pragma { name, body: None }
            if name.name.as_str().eq_ignore_ascii_case("schema_version") =>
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

// SQLite numbers each distinct named parameter once. The lexer skips parameter-like text in literals and comments.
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

pub(super) fn parameters(sql: &str, args: &[p::Value], named: &[p::NamedArg]) -> Result<Params> {
    let slots = slots(sql)?;
    ensure!(
        args.len() + named.len() == slots.len(),
        "incorrect number of bound arguments"
    );
    let mut values: Vec<Option<Value>> = args
        .iter()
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
        values[i] = Some(value(&arg.value)?);
    }
    Ok(Params::Positional(
        values
            .into_iter()
            .collect::<Option<_>>()
            .ok_or_else(|| anyhow!("missing argument"))?,
    ))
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

pub(super) async fn run_statement(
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
