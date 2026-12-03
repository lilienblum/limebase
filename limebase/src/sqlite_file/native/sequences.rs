//! Stock SQLite stores the declared case of an AUTOINCREMENT owner. Turso's
//! backing sequence uses the ASCII-folded table identifier.
use super::schema::{Schema, ident};
use anyhow::{Result, anyhow, ensure};
use rusqlite::Connection as Stock;
use std::collections::BTreeMap;
use turso::Connection as Native;

const SELECT: &str = "SELECT rowid,name,seq FROM main.sqlite_sequence ORDER BY rowid";
const INSERT: &str = "INSERT INTO main.sqlite_sequence(rowid,name,seq) VALUES(?1,?2,?3)";

// Keyed by the original CREATE TABLE name, with the visible sequence rowid
// and high-water mark. Reject unknown or duplicate owners on either side.
type Sequences = BTreeMap<String, (i64, i64)>;

fn stock_rows(stock: &Stock, schema: &Schema) -> Result<Sequences> {
    let mut found = Sequences::new();
    let mut select = stock.prepare(SELECT)?;
    let mut rows = select.query([])?;
    while let Some(row) = rows.next()? {
        let name: String = row.get(1)?;
        let value: i64 = row.get(2)?;
        ensure!(
            schema.autoincrement.contains(&name)
                && value >= 0
                && found.insert(name.clone(), (row.get(0)?, value)).is_none(),
            "invalid or ambiguous sqlite_sequence owner {name}"
        );
    }
    for name in &schema.autoincrement {
        let col: String = stock.query_row(
            "SELECT name FROM pragma_table_info(?1) WHERE pk=1",
            [name],
            |r| r.get(0),
        )?;
        let max: Option<i64> = stock.query_row(
            &format!("SELECT MAX({}) FROM {}", ident(&col), ident(name)),
            [],
            |r| r.get(0),
        )?;
        if let Some(max) = max {
            ensure!(
                found.get(name).is_some_and(|(_, seq)| *seq >= max),
                "missing or stale AUTOINCREMENT watermark for {name}"
            );
        }
    }
    Ok(found)
}

async fn native_rows(native: &Native, schema: &Schema) -> Result<Sequences> {
    ensure!(
        !schema.autoincrement.is_empty(),
        "unsupported orphan sqlite_sequence"
    );
    let mut found = Sequences::new();
    let mut rows = native.query(SELECT, ()).await?;
    while let Some(row) = rows.next().await? {
        let name: String = row.get(1)?;
        let original = schema
            .autoincrement
            .iter()
            .find(|t| t.to_ascii_lowercase() == name)
            .ok_or_else(|| anyhow!("unrecognized native sqlite_sequence owner {name}"))?;
        let seq: i64 = row.get(2)?;
        ensure!(
            seq >= 0 && found.insert(original.clone(), (row.get(0)?, seq)).is_none(),
            "invalid or ambiguous native watermark for {name}"
        );
    }
    drop(rows);
    for name in &schema.autoincrement {
        let backing = ident(&format!(
            "__turso_internal_seq___turso_internal_autoincrement_{}",
            name.to_ascii_lowercase()
        ));
        let mut rows = native
            .query(
                format!("SELECT value,is_called FROM main.{backing} ORDER BY value DESC LIMIT 1"),
                (),
            )
            .await?;
        let row = rows
            .next()
            .await?
            .ok_or_else(|| anyhow!("missing native sequence for {name}"))?;
        let watermark = if row.get::<i64>(1)? == 0 {
            0
        } else {
            row.get::<i64>(0)?
        };
        ensure!(
            watermark == found.get(name).map_or(0, |(_, seq)| *seq),
            "native sequence and sqlite_sequence disagree for {name}"
        );
    }
    Ok(found)
}

pub(super) async fn export(stock: &Stock, native: &Native, schema: &Schema) -> Result<()> {
    let found = native_rows(native, schema).await?;
    stock.execute("DELETE FROM main.sqlite_sequence", [])?;
    for (name, (rowid, seq)) in &found {
        stock.execute(INSERT, (rowid, name, seq))?;
    }
    ensure!(
        stock_rows(stock, schema)? == found,
        "stock sequence restoration failed"
    );
    Ok(())
}

pub(super) async fn import(stock: &Stock, native: &Native, schema: &Schema) -> Result<()> {
    let found = stock_rows(stock, schema)?;
    for (name, (_, seq)) in &found {
        if *seq > 0 {
            let owner = name.to_ascii_lowercase().replace('\'', "''");
            let mut result = native
                .query(
                    format!("SELECT setval('main.__turso_internal_autoincrement_{owner}', ?1)"),
                    [*seq],
                )
                .await?;
            ensure!(
                result.next().await?.is_some() && result.next().await?.is_none(),
                "failed to restore {name} sequence"
            );
        }
    }
    native
        .execute("DELETE FROM main.sqlite_sequence", ())
        .await?;
    for (name, (rowid, seq)) in &found {
        native
            .execute(INSERT, (*rowid, name.to_ascii_lowercase(), *seq))
            .await?;
    }
    ensure!(
        native_rows(native, schema).await? == found,
        "native sequence restoration failed"
    );
    Ok(())
}
