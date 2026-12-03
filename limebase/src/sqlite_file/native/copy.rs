//! Copy tables before installing triggers, indexes and views. Verify each row
//! with both engines so affinity changes cannot turn a lossy copy into success.
use super::schema::{CATALOG, Entry, Schema, Table};
use super::sequences;
use anyhow::{Result, anyhow, bail, ensure};
use rusqlite::{
    Connection as Stock, OpenFlags, params_from_iter, types::Value as StockValue, types::ValueRef,
};
use std::path::Path;
use turso::{Connection as Native, Value};

fn stock_value(row: &rusqlite::Row<'_>, i: usize) -> Result<Value> {
    Ok(match row.get_ref(i)? {
        ValueRef::Null => Value::Null,
        ValueRef::Integer(n) => Value::Integer(n),
        ValueRef::Real(x) => Value::Real(x),
        ValueRef::Text(s) => Value::Text(std::str::from_utf8(s)?.to_owned()),
        ValueRef::Blob(b) => Value::Blob(b.to_owned()),
    })
}

fn native_value(row: &turso::Row, i: usize) -> Result<Value> {
    let value = row.get_value(i * 2 + 1)?;
    if row.get::<i64>(i * 2)? != 0 {
        let Value::Blob(bytes) = value else {
            bail!("expected encoded text");
        };
        return Ok(Value::Text(String::from_utf8(bytes)?));
    }
    Ok(value)
}

fn from_native(row: &turso::Row, i: usize) -> Result<StockValue> {
    Ok(match native_value(row, i)? {
        Value::Null => StockValue::Null,
        Value::Integer(n) => StockValue::Integer(n),
        Value::Real(x) => StockValue::Real(x),
        Value::Text(s) => StockValue::Text(s),
        Value::Blob(b) => StockValue::Blob(b),
    })
}

async fn verify_table(stock: &Stock, native: &Native, table: &Table) -> Result<()> {
    let mut src = stock.prepare(&table.select)?;
    let columns = src.column_count();
    let mut rows = src.query([])?;
    let mut other = native.query(&table.native_select, ()).await?;
    while let Some(row) = rows.next()? {
        let peer = other
            .next()
            .await?
            .ok_or_else(|| anyhow!("missing row after copy"))?;
        for i in 0..columns {
            ensure!(
                stock_value(row, i)? == native_value(&peer, i)?,
                "SQLite engines disagree on stored row values"
            );
        }
    }
    ensure!(other.next().await?.is_none(), "extra row after copy");
    Ok(())
}

fn integrity(stock: &Stock) -> Result<()> {
    let msg: String = stock.query_row("PRAGMA integrity_check", [], |r| r.get(0))?;
    ensure!(msg == "ok", "SQLite integrity check failed: {msg}");
    Ok(())
}

async fn native_number(native: &Native, sql: &str) -> Result<i64> {
    Ok(native
        .query(sql, ())
        .await?
        .next()
        .await?
        .ok_or_else(|| anyhow!("missing result for {sql}"))?
        .get(0)?)
}

pub(super) async fn export(native: &Native, path: &Path) -> Result<()> {
    let mut rows = native.query(CATALOG, ()).await?;
    let mut entries = Vec::new();
    while let Some(row) = rows.next().await? {
        entries.push(Entry {
            kind: row.get(0)?,
            name: row.get(1)?,
            sql: row.get(2)?,
        });
    }
    drop(rows);
    let schema = Schema::parse(entries, true)?;
    let stock = Stock::open(path)?;
    stock.execute_batch("PRAGMA trusted_schema=OFF; PRAGMA foreign_keys=OFF; BEGIN")?;
    for (_, sql) in &schema.tables {
        stock.execute(sql, [])?;
    }
    for (name, _) in &schema.tables {
        let table = Table::open(&stock, name)?;
        let mut rows = native.query(&table.native_select, ()).await?;
        let mut insert = stock.prepare(&table.insert)?;
        while let Some(row) = rows.next().await? {
            let values = (0..row.column_count() / 2)
                .map(|i| from_native(&row, i))
                .collect::<Result<Vec<_>>>()?;
            ensure!(
                insert.execute(params_from_iter(values))? == 1,
                "row was not inserted"
            );
        }
        drop(rows);
        verify_table(&stock, native, &table).await?;
    }
    if schema.sequence {
        sequences::export(&stock, native, &schema).await?;
    }
    for sql in &schema.objects {
        stock.execute(sql, [])?;
    }
    schema.verify_programs(&stock, None).await?;
    for name in ["user_version", "application_id"] {
        let value = native_number(native, &format!("PRAGMA {name}")).await?;
        stock.pragma_update(None, name, value)?;
    }
    integrity(&stock)?;
    stock.execute_batch("COMMIT")?;
    Ok(())
}

pub(super) async fn import(path: &Path, native: &Native) -> Result<()> {
    let stock = Stock::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    stock.execute_batch("PRAGMA trusted_schema=OFF; BEGIN")?;
    let encoding: String = stock.query_row("PRAGMA encoding", [], |row| row.get(0))?;
    ensure!(
        encoding.eq_ignore_ascii_case("UTF-8"),
        "unsupported SQLite text encoding {encoding}"
    );
    integrity(&stock)?;
    let mut stmt = stock.prepare(CATALOG)?;
    let entries = stmt
        .query_map([], |r| {
            Ok(Entry {
                kind: r.get(0)?,
                name: r.get(1)?,
                sql: r.get(2)?,
            })
        })?
        .collect::<rusqlite::Result<_>>()?;
    let schema = Schema::parse(entries, false)?;
    let tables = schema
        .tables
        .iter()
        .map(|(name, _)| Table::open(&stock, name))
        .collect::<Result<Vec<_>>>()?;
    for (_, sql) in &schema.tables {
        native.execute(sql, ()).await?;
    }
    for table in tables {
        let mut select = stock.prepare(&table.select)?;
        let columns = select.column_count();
        let mut rows = select.query([])?;
        let mut insert = native.prepare(&table.insert).await?;
        while let Some(row) = rows.next()? {
            let values = (0..columns)
                .map(|i| stock_value(row, i))
                .collect::<Result<Vec<_>>>()?;
            ensure!(insert.execute(values).await? == 1, "row was not inserted");
        }
        verify_table(&stock, native, &table).await?;
    }
    if schema.sequence {
        sequences::import(&stock, native, &schema).await?;
    }
    for sql in &schema.objects {
        native.execute(sql, ()).await?;
    }
    schema.verify_programs(&stock, Some(native)).await?;
    for name in ["user_version", "application_id"] {
        let value: i64 = stock.query_row(&format!("PRAGMA {name}"), [], |r| r.get(0))?;
        native.execute(format!("PRAGMA {name}={value}"), ()).await?;
    }
    Ok(())
}
