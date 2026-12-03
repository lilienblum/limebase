//! Parse stored DDL before replaying it. The stock SQLite catalog supplies
//! accurate rowid aliases, including INTEGER PRIMARY KEY DESC and shadowing.
use anyhow::{Result, anyhow, bail, ensure};
use rusqlite::Connection;
use turso_parser::{
    ast::{Cmd, ColumnConstraint, CreateTableBody, Stmt, TableConstraint, TriggerEvent},
    parser::Parser,
};

pub(super) const CATALOG: &str = "SELECT type, name, sql FROM main.sqlite_schema ORDER BY rowid";
const BACKING: &str = "__turso_internal_seq___turso_internal_autoincrement_";

pub(super) struct Entry {
    pub kind: String,
    pub name: String,
    pub sql: Option<String>,
}

#[derive(Default)]
pub(super) struct Schema {
    pub tables: Vec<(String, String)>,
    pub autoincrement: Vec<String>,
    pub objects: Vec<String>,
    pub sequence: bool,
    programs: Vec<String>,
    updates: Vec<(String, Option<String>)>,
}

impl Schema {
    pub fn parse(entries: Vec<Entry>, native: bool) -> Result<Self> {
        let mut schema = Schema::default();
        let mut backing = Vec::new();
        for Entry { kind, name, sql } in entries {
            let lower = name.to_ascii_lowercase();
            if lower == "sqlite_sequence" && kind == "table" {
                schema.sequence = true;
                continue;
            }
            if sql.is_none() && lower.starts_with("sqlite_autoindex_") && kind == "index" {
                continue;
            }
            if native && kind == "table" {
                if lower == "__turso_internal_mvcc_meta" {
                    continue;
                }
                if let Some(owner) = lower.strip_prefix(BACKING) {
                    backing.push(owner.to_owned());
                    continue;
                }
            }
            ensure!(
                !lower.starts_with("__turso_internal_") && !lower.starts_with("sqlite_"),
                "unsupported internal schema object {name}"
            );
            let sql = sql.ok_or_else(|| anyhow!("missing definition of {name}"))?;
            let mut parser = Parser::new(sql.as_bytes());
            let Some(Cmd::Stmt(stmt)) = parser.next_cmd()? else {
                bail!("expected a schema definition for {name}");
            };
            ensure!(
                parser.next_cmd()?.is_none(),
                "multiple statements in definition of {name}"
            );
            let target = match &stmt {
                Stmt::CreateTable {
                    tbl_name,
                    temporary: false,
                    body:
                        CreateTableBody::ColumnsAndConstraints {
                            columns,
                            constraints,
                            ..
                        },
                    ..
                } if kind == "table" => {
                    if columns
                        .iter()
                        .flat_map(|column| &column.constraints)
                        .any(|c| {
                            matches!(
                                c.constraint,
                                ColumnConstraint::PrimaryKey {
                                    auto_increment: true,
                                    ..
                                }
                            )
                        })
                        || constraints.iter().any(|c| {
                            matches!(
                                c.constraint,
                                TableConstraint::PrimaryKey {
                                    auto_increment: true,
                                    ..
                                }
                            )
                        })
                    {
                        schema.autoincrement.push(tbl_name.name.as_str().to_owned());
                    }
                    tbl_name
                }
                Stmt::CreateIndex {
                    idx_name,
                    using: None,
                    with_clause,
                    ..
                } if kind == "index" && with_clause.is_empty() => idx_name,
                Stmt::CreateView {
                    view_name,
                    temporary: false,
                    ..
                } if kind == "view" => {
                    schema
                        .programs
                        .push(format!("SELECT * FROM main.{} LIMIT 0", ident(&name)));
                    view_name
                }
                Stmt::CreateTrigger {
                    trigger_name,
                    tbl_name,
                    event,
                    temporary: false,
                    ..
                } if kind == "trigger" => {
                    let target = tbl_name.name.as_str();
                    match event {
                        TriggerEvent::Insert => schema.programs.push(format!(
                            "EXPLAIN INSERT INTO main.{} DEFAULT VALUES",
                            ident(target)
                        )),
                        TriggerEvent::Delete => schema
                            .programs
                            .push(format!("EXPLAIN DELETE FROM main.{}", ident(target))),
                        TriggerEvent::Update => schema.updates.push((target.to_owned(), None)),
                        TriggerEvent::UpdateOf(cols) => schema.updates.push((
                            target.to_owned(),
                            cols.first().map(|n| n.as_str().to_owned()),
                        )),
                    }
                    trigger_name
                }
                _ => bail!("unsupported SQLite {kind} definition for {name}"),
            };
            ensure!(
                target
                    .db_name
                    .as_ref()
                    .is_none_or(|n| n.as_str().eq_ignore_ascii_case("main"))
                    && target.name.as_str().eq_ignore_ascii_case(&name),
                "catalog definition does not match {name}"
            );
            if kind == "table" {
                schema.tables.push((name, sql));
            } else {
                schema.objects.push(sql);
            }
        }
        ensure!(
            backing.iter().all(|owner| schema
                .autoincrement
                .iter()
                .any(|t| t.eq_ignore_ascii_case(owner))),
            "unrecognized Turso sequence backing table"
        );
        Ok(schema)
    }

    // SQLite defers name and function resolution inside views and triggers.
    // Compile their bodies on both engines before accepting the transfer.
    pub async fn verify_programs(
        &self,
        stock: &Connection,
        native: Option<&turso::Connection>,
    ) -> Result<()> {
        let mut probes = self.programs.clone();
        for (table, col) in &self.updates {
            let col = match col {
                Some(col) => col.clone(),
                None => stock.query_row(
                    "SELECT name FROM pragma_table_info(?1) ORDER BY cid LIMIT 1",
                    [table],
                    |r| r.get(0),
                )?,
            };
            probes.push(format!(
                "EXPLAIN UPDATE main.{} SET {}={}",
                ident(table),
                ident(&col),
                ident(&col)
            ));
        }
        for sql in probes {
            stock.prepare(&sql)?;
            if let Some(native) = native {
                native.prepare(&sql).await?;
            }
        }
        Ok(())
    }
}

pub(super) fn ident(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
}

pub(super) struct Table {
    pub select: String,
    pub native_select: String,
    pub insert: String,
}

impl Table {
    pub fn open(stock: &Connection, name: &str) -> Result<Self> {
        let (kind, without_rowid): (String, bool) = stock.query_row(
            "SELECT type,wr FROM pragma_table_list WHERE schema='main' AND name=?1 COLLATE NOCASE",
            [name],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        ensure!(
            kind == "table" && !without_rowid,
            "unsupported {kind} or WITHOUT ROWID table {name}"
        );
        let mut info = stock
            .prepare("SELECT name, type, pk, hidden FROM pragma_table_xinfo(?1) ORDER BY cid")?;
        let mut info = info.query([name])?;
        let mut cols = Vec::<String>::new();
        let mut ipk = None;
        while let Some(row) = info.next()? {
            let col: String = row.get(0)?;
            let ty: String = row.get(1)?;
            ensure!(
                row.get::<_, i64>(3)? == 0,
                "unsupported generated or hidden column in {name}"
            );
            if row.get::<_, i64>(2)? == 1 && ty.eq_ignore_ascii_case("INTEGER") {
                ipk = Some(col.clone());
            }
            cols.push(col);
        }
        let has_pk_index: bool = stock.query_row(
            "SELECT EXISTS (SELECT 1 FROM pragma_index_list(?1) WHERE origin='pk')",
            [name],
            |r| r.get(0),
        )?;
        let rowid = if let Some(alias) = ipk.filter(|_| !has_pk_index) {
            alias
        } else {
            let alias = ["rowid", "_rowid_", "oid"]
                .into_iter()
                .find(|a| !cols.iter().any(|c| c.eq_ignore_ascii_case(a)))
                .ok_or_else(|| anyhow!("hidden rowid of {name} is inaccessible"))?
                .to_owned();
            cols.insert(0, alias.clone());
            alias
        };
        let quoted = cols.iter().map(|c| ident(c)).collect::<Vec<_>>().join(",");
        // The Turso client exposes TEXT as a Rust String. Read its bytes first
        // so malformed UTF-8 can be rejected before any lossy conversion.
        let native_fields = cols.iter().map(|c| {
            let c = ident(c);
            format!("typeof({c})='text', CASE WHEN typeof({c})='text' THEN CAST({c} AS BLOB) ELSE {c} END")
        }).collect::<Vec<_>>().join(",");
        let table = ident(name);
        let vars = vec!["?"; cols.len()].join(",");
        Ok(Self {
            select: format!(
                "SELECT {quoted} FROM main.{table} ORDER BY {}",
                ident(&rowid)
            ),
            native_select: format!(
                "SELECT {native_fields} FROM main.{table} ORDER BY {}",
                ident(&rowid)
            ),
            insert: format!("INSERT OR ABORT INTO main.{table}({quoted}) VALUES({vars})"),
        })
    }
}
