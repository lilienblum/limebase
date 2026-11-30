//! The Turso sync client marks a push as applied by writing a per-client
//! watermark inside the same transaction as the replayed SQL.
use super::{Batch, Engine, Session, p, sql_error};
use anyhow::{Result, anyhow, bail, ensure};
use std::collections::{HashMap, VecDeque};
use turso_parser::ast::{Cmd, ColumnDefinition, CreateTableBody, Stmt};
use turso_sync_engine::database_sync_operations::{
    TURSO_SYNC_CREATE_TABLE, TURSO_SYNC_TABLE_NAME, TURSO_SYNC_UPSERT_LAST_CHANGE_ID,
};

impl Batch {
    pub(super) fn is_sync_push(&self) -> bool {
        let [begin, create, rest @ ..] = self.0.steps.as_slice() else {
            return false;
        };
        begin.stmt.sql.as_deref() == Some("BEGIN IMMEDIATE")
            && begin.condition.is_none()
            && create.stmt.sql.as_deref() == Some(TURSO_SYNC_CREATE_TABLE)
            && rest.last().is_some_and(|end| end.stmt.sql.as_deref() == Some("COMMIT"))
            && self.0.steps.iter().skip(1).all(|s| {
                matches!(&s.condition, Some(p::BatchCond::Not { cond }) if matches!(**cond, p::BatchCond::IsAutocommit {}))
            })
    }

    pub(super) async fn execute_sync_push(
        self,
        engine: &Engine,
        session: &mut Session,
    ) -> p::BatchResult {
        let len = self.0.steps.len();
        let commit = len - 1;
        let mut result = p::BatchResult {
            step_results: vec![None; len],
            step_errors: vec![None; len],
            ..Default::default()
        };
        let progress = match watermark(&self.0.steps) {
            Ok(progress) => progress,
            Err(error) => {
                result.step_errors[commit] = Some(sql_error(error));
                return result;
            }
        };
        let mut steps = self.into_steps(engine, session).await;
        let mut applied = false;
        let mut pending_columns = HashMap::new();
        while let Some((i, stmt)) = steps.next(session) {
            if applied && (2..commit).contains(&i) {
                continue;
            }
            let outcome = async {
                let stmt = stmt?;
                let value = if (2..commit).contains(&i) {
                    replay_statement(engine, session, stmt, &mut pending_columns).await?
                } else {
                    if i == commit
                        && let Some(name) = pending_columns.keys().next()
                    {
                        bail!("conflicting sync schema for table {name}");
                    }
                    session.execute(engine, stmt).await?
                };
                if i == 1
                    && let Some(progress) = &progress
                {
                    applied = progress.already_applied(engine, session).await?;
                }
                Ok::<_, anyhow::Error>(value)
            }
            .await;
            steps.record(outcome.is_ok(), session);
            match outcome {
                Ok(value) => result.step_results[i] = Some(value),
                Err(error) => {
                    result.step_errors[i] = Some(sql_error(error));
                    if !session.autocommit() {
                        let rollback = session
                            .execute(engine, p::Stmt::new("ROLLBACK", false))
                            .await;
                        if let Err(error) = rollback {
                            result.step_errors[commit] = Some(sql_error(error));
                        }
                    }
                    if result.step_errors[commit].is_none() {
                        // The client ignores errors on ALTER ADD COLUMN. An explicit
                        // COMMIT error tells it this whole push must be retried.
                        result.step_errors[commit] =
                            Some(sql_error(anyhow!("sync push was not committed")));
                    }
                    break;
                }
            }
        }
        result
    }
}

async fn replay_statement(
    engine: &Engine,
    session: &mut Session,
    mut stmt: p::Stmt,
    pending_columns: &mut HashMap<String, VecDeque<ColumnDefinition>>,
) -> Result<p::StmtResult> {
    use turso_parser::ast::{AlterTable, AlterTableBody};

    // A user transform can supply SQL. Reject transaction control before it can
    // commit a prefix of the outer transaction or discard the writer permit.
    let mut cmd = super::super::parse_one(
        stmt.sql
            .as_deref()
            .ok_or_else(|| anyhow!("sync push requires SQL text"))?,
    )?;
    super::super::statement_access(&cmd)?;
    // The SDK rewrites CREATE to IF NOT EXISTS. Verify a pre-existing
    // definition before that clause can silently accept a different schema.
    if let Some((kind, name, true)) = normalize_create(&mut cmd) {
        if let Some(mut existing) = stored_schema(engine, session, kind, &name).await? {
            normalize_create(&mut existing);
            // Another device may already have pushed this CREATE followed by
            // several ADD COLUMNs. Compare the shared columns and all table
            // constraints/options. Ordinary nullable additions may arrive in a
            // later SDK batch. Require constrained additions in this one.
            if let (Some((stored, strict)), Some((initial, _))) =
                (table_columns(&mut existing), table_columns(&mut cmd))
                && stored.len() > initial.len()
            {
                let extras = stored.split_off(initial.len());
                if !extras.iter().all(|c| optional_column(c, strict)) {
                    ensure!(
                        pending_columns
                            .insert(name.to_ascii_lowercase(), extras.into())
                            .is_none(),
                        "conflicting sync schema for table {name}"
                    );
                }
            }
            ensure!(existing == cmd, "conflicting sync schema for {kind} {name}");
        } else {
            // Another object kind can occupy the same name. An unconditional
            // CREATE makes SQLite report the collision instead of ignoring it.
            stmt.sql = Some(cmd.to_string());
        }
    }
    if let Cmd::Stmt(Stmt::AlterTable(AlterTable { name, body })) = &cmd {
        let name = name.name.as_str().to_ascii_lowercase();
        if let Some(columns) = pending_columns.get_mut(&name) {
            ensure!(
                matches!(body, AlterTableBody::AddColumn(column) if columns.front() == Some(column)),
                "conflicting sync schema for table {name}"
            );
            columns.pop_front();
            if columns.is_empty() {
                pending_columns.remove(&name);
            }
        }
    }
    let error = match session.execute(engine, stmt).await {
        Ok(value) => return Ok(value),
        Err(error) => error,
    };
    let Cmd::Stmt(Stmt::AlterTable(AlterTable {
        name,
        body: AlterTableBody::AddColumn(column),
    })) = cmd
    else {
        return Err(error);
    };
    if !error.to_string().contains("duplicate column name:") {
        return Err(error);
    }
    // Different clients may push the same migration. Only accept the duplicate
    // if the stored column has the same type, default, and constraints.
    if let Some(Cmd::Stmt(Stmt::CreateTable {
        body: CreateTableBody::ColumnsAndConstraints { columns, .. },
        ..
    })) = stored_schema(engine, session, "table", name.name.as_str()).await?
        && columns.contains(&column)
    {
        return Ok(p::StmtResult::default());
    }
    Err(error)
}

fn table_columns(cmd: &mut Cmd) -> Option<(&mut Vec<ColumnDefinition>, bool)> {
    match cmd {
        Cmd::Stmt(Stmt::CreateTable {
            body:
                CreateTableBody::ColumnsAndConstraints {
                    columns, options, ..
                },
            ..
        }) => Some((columns, options.strict_text.is_some())),
        _ => None,
    }
}

fn optional_column(column: &ColumnDefinition, strict: bool) -> bool {
    use turso_parser::ast::{ColumnConstraint, Expr, Literal};
    column.constraints.iter().all(|c| match &c.constraint {
        ColumnConstraint::NotNull { nullable: true, .. } => true,
        ColumnConstraint::Default(value) => match value.as_ref() {
            Expr::Literal(Literal::Null) => true,
            Expr::Literal(
                Literal::Numeric(_)
                | Literal::String(_)
                | Literal::Blob(_)
                | Literal::True
                | Literal::False,
            ) => !strict,
            _ => false,
        },
        _ => false,
    })
}

async fn stored_schema(
    engine: &Engine,
    session: &mut Session,
    kind: &str,
    name: &str,
) -> Result<Option<turso_parser::ast::Cmd>> {
    let mut query = p::Stmt::new(
        "SELECT sql FROM main.sqlite_schema WHERE type=? AND name=? COLLATE NOCASE",
        true,
    );
    query.args.extend([kind, name].map(|value| p::Value::Text {
        value: value.into(),
    }));
    let result = session.execute(engine, query).await?;
    match result.rows.as_slice() {
        [] => Ok(None),
        [row] => match row.values.as_slice() {
            [p::Value::Text { value }] => Ok(Some(super::super::parse_one(value)?)),
            _ => bail!("missing sync schema definition for {kind} {name}"),
        },
        _ => bail!("ambiguous sync schema definition for {kind} {name}"),
    }
}

// SQLite removes IF NOT EXISTS and the main database qualifier in sqlite_schema.
fn normalize_create(cmd: &mut turso_parser::ast::Cmd) -> Option<(&'static str, String, bool)> {
    use turso_parser::ast::{Cmd, Stmt};
    let Cmd::Stmt(stmt) = cmd else { return None };
    let (kind, name, conditional) = match stmt {
        Stmt::CreateTable {
            tbl_name,
            if_not_exists,
            ..
        } => ("table", tbl_name, if_not_exists),
        Stmt::CreateIndex {
            idx_name,
            if_not_exists,
            ..
        } => ("index", idx_name, if_not_exists),
        Stmt::CreateView {
            view_name,
            if_not_exists,
            ..
        } => ("view", view_name, if_not_exists),
        Stmt::CreateTrigger {
            trigger_name,
            if_not_exists,
            ..
        } => ("trigger", trigger_name, if_not_exists),
        _ => return None,
    };
    if name
        .db_name
        .as_ref()
        .is_some_and(|db| db.as_str().eq_ignore_ascii_case("main"))
    {
        name.db_name = None;
    }
    Some((
        kind,
        name.name.as_str().to_owned(),
        std::mem::take(conditional),
    ))
}

struct Watermark {
    client: p::Value,
    generation: i64,
    change: i64,
}

fn watermark(steps: &[p::BatchStep]) -> Result<Option<Watermark>> {
    if steps.len() == 3 {
        return Ok(None); // An empty push only ensures the bookkeeping table exists.
    }
    let stmt = &steps[steps.len() - 2].stmt;
    ensure!(
        stmt.sql.as_deref() == Some(TURSO_SYNC_UPSERT_LAST_CHANGE_ID),
        "sync push requires a final watermark"
    );
    let [
        client @ p::Value::Text { .. },
        p::Value::Integer { value: generation },
        p::Value::Integer { value: change },
    ] = stmt.args.as_slice()
    else {
        bail!("invalid sync push watermark");
    };
    ensure!(
        *generation >= 0 && *change >= 0,
        "negative sync push watermark"
    );
    Ok(Some(Watermark {
        client: client.clone(),
        generation: *generation,
        change: *change,
    }))
}

impl Watermark {
    async fn already_applied(&self, engine: &Engine, session: &mut Session) -> Result<bool> {
        let mut stmt = p::Stmt::new(
            format!("SELECT pull_gen, change_id FROM {TURSO_SYNC_TABLE_NAME} WHERE client_id = ?"),
            true,
        );
        stmt.args.push(self.client.clone());
        let result = session.execute(engine, stmt).await?;
        match result.rows.as_slice() {
            [] => Ok(false),
            [row] => {
                let [
                    p::Value::Integer { value: generation },
                    p::Value::Integer { value: change },
                ] = row.values.as_slice()
                else {
                    bail!("invalid stored sync push watermark");
                };
                ensure!(*generation <= self.generation, "stale sync push generation");
                Ok(*generation == self.generation && *change >= self.change)
            }
            _ => bail!("duplicate stored sync push watermark"),
        }
    }
}
