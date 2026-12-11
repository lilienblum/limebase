//! Import a stock SQLite file into an empty native primary.
use std::{collections::HashMap, path::Path};

use turso::{Builder, Connection, IntoParams, Value, params};

use crate::{Database, Error, Receipt, Result};

/// Identifies a first receipt created by importing a stock SQLite file.
pub(crate) fn is_native_import_id(id: uuid::Uuid) -> bool {
    id.get_version_num() == 8
}

struct Table {
    select: String,
    insert: String,
    rowid: String,
    width: usize,
}

impl Database {
    /// Copy one stock SQLite database into this empty native primary.
    ///
    /// Tables, ordinary indexes, views, triggers, hidden rowids and
    /// `sqlite_sequence` are preserved. Virtual tables, generated columns and
    /// WITHOUT ROWID tables are rejected before the transaction commits, as
    /// are AUTOINCREMENT sequences that the native engine cannot preserve.
    pub async fn import_sqlite_file(&self, path: &Path) -> Result<Receipt> {
        self.check_import_destination().await?;
        let source = open_source(path).await?;

        let integrity: String = text(&source, "PRAGMA integrity_check").await?;
        if !integrity.eq_ignore_ascii_case("ok") {
            return Err(Error::Invalid(format!(
                "SQLite integrity check failed: {integrity}"
            )));
        }
        let encoding: String = text(&source, "PRAGMA encoding").await?;
        if !encoding.eq_ignore_ascii_case("UTF-8") {
            return Err(Error::Invalid(format!(
                "unsupported SQLite text encoding {encoding}"
            )));
        }

        let (tables, objects) = catalog(&source).await?;
        validate_tables(&source, &tables).await?;
        let mut plans = Vec::with_capacity(tables.len());
        for (name, _) in &tables {
            plans.push(plan(&source, name).await?);
        }
        let sequences = sequences(&source).await?;
        let user_version = number(&source, "PRAGMA user_version", ()).await?;
        let application_id = number(&source, "PRAGMA application_id", ()).await?;

        let mut tx = self.begin().await?;
        if tx.parent.is_some() {
            tx.rollback().await?;
            return Err(Error::Conflict(1));
        }
        let conn = tx.connection.clone();
        let copied = async {
            for (_, sql) in &tables {
                conn.execute(sql, ()).await?;
            }
            for (name, plan) in tables.iter().map(|(name, _)| name).zip(&plans) {
                copy_rows(&source, &conn, name, plan).await?;
            }
            for sql in &objects {
                conn.execute(sql, ()).await?;
            }
            restore_sequences(&conn, &tables, &plans, &sequences).await?;
            conn.execute(format!("PRAGMA user_version={user_version}"), ())
                .await?;
            conn.execute(format!("PRAGMA application_id={application_id}"), ())
                .await?;
            Ok(())
        }
        .await;
        drop(source);
        if let Err(error) = copied {
            tx.rollback().await?;
            return Err(error);
        }
        // A native import preserves the source application_id. Its first
        // receipt carries a version-8 UUID so reopening accepts the file.
        tx.receipt = Receipt {
            revision: 1,
            id: uuid::Builder::from_custom_bytes(uuid::Uuid::new_v4().into_bytes()).into_uuid(),
        };
        tx.commit().await
    }
}

async fn open_source(path: &Path) -> Result<Connection> {
    if !path.is_file() {
        return Err(Error::Invalid(format!(
            "expected a SQLite database at {}",
            path.display()
        )));
    }
    reject_native_image(path)?;
    let path = path
        .to_str()
        .ok_or_else(|| Error::Invalid("invalid SQLite database path".into()))?;
    let source = Builder::new_local(path)
        .read_only(true)
        .build()
        .await
        .map_err(|error| Error::Invalid(format!("open SQLite source: {error}")))?
        .connect()?;
    // Read the schema, metadata, and every table from one SQLite snapshot.
    source.execute("BEGIN", ()).await?;
    Ok(source)
}

fn reject_native_image(path: &Path) -> Result<()> {
    use std::io::Read;
    let mut header = [0_u8; 16];
    let read = std::fs::File::open(path)?.read(&mut header)?;
    if read == header.len() && header.starts_with(b"Turso\0") {
        return Err(Error::Invalid(
            "this is a native main.db; import its snapshot directory instead".into(),
        ));
    }
    Ok(())
}

async fn catalog(source: &Connection) -> Result<(Vec<(String, String)>, Vec<String>)> {
    let mut rows = source
        .query(
            "SELECT type, name, ifnull(sql, '') FROM main.sqlite_schema ORDER BY rowid",
            (),
        )
        .await?;
    let mut tables = Vec::new();
    let mut objects = Vec::new();
    while let Some(row) = rows.next().await? {
        let kind: String = row.get(0)?;
        let name: String = row.get(1)?;
        let sql: String = row.get(2)?;
        let lower = name.to_ascii_lowercase();
        if lower.starts_with("__turso_internal_") {
            return Err(Error::Invalid(format!(
                "unsupported internal schema object {name}"
            )));
        }
        if lower.starts_with("sqlite_") || sql.is_empty() {
            continue;
        }
        match kind.as_str() {
            "table" => {
                if sql
                    .trim_start()
                    .to_ascii_lowercase()
                    .starts_with("create virtual")
                {
                    return Err(Error::Invalid(format!("unsupported virtual table {name}")));
                }
                tables.push((name, sql));
            }
            "index" | "view" | "trigger" => objects.push(sql),
            _ => {}
        }
    }
    Ok((tables, objects))
}

async fn validate_tables(source: &Connection, tables: &[(String, String)]) -> Result<()> {
    let mut list = source.query("PRAGMA table_list", ()).await?;
    let mut metadata = HashMap::new();
    while let Some(row) = list.next().await? {
        let schema: String = row.get(0)?;
        if schema.eq_ignore_ascii_case("main") {
            let table: String = row.get(1)?;
            let kind: String = row.get(2)?;
            let without_rowid: i64 = row.get(4)?;
            metadata.insert(table.to_ascii_lowercase(), (kind, without_rowid));
        }
    }
    for (name, _) in tables {
        match metadata.get(&name.to_ascii_lowercase()) {
            Some((kind, 0)) if kind == "table" => {}
            Some((kind, _)) => {
                return Err(Error::Invalid(format!(
                    "unsupported {kind} or WITHOUT ROWID table {name}"
                )));
            }
            None => return Err(Error::Invalid(format!("missing SQLite table {name}"))),
        }
    }
    Ok(())
}

async fn plan(source: &Connection, name: &str) -> Result<Table> {
    let mut columns = Vec::new();
    let mut ipk = None;
    let mut info = source
        .query(
            "SELECT name, type, pk, hidden FROM pragma_table_xinfo(?1) ORDER BY cid",
            params![name],
        )
        .await?;
    while let Some(row) = info.next().await? {
        let column: String = row.get(0)?;
        let kind: String = row.get(1)?;
        let pk: i64 = row.get(2)?;
        let hidden: i64 = row.get(3)?;
        if hidden != 0 {
            return Err(Error::Invalid(format!(
                "unsupported generated or hidden column in {name}"
            )));
        }
        if pk == 1 && kind.eq_ignore_ascii_case("INTEGER") {
            ipk = Some(column.clone());
        }
        columns.push(column);
    }
    drop(info);
    if columns.is_empty() {
        return Err(Error::Invalid(format!(
            "missing columns for SQLite table {name}"
        )));
    }

    let rowid = if let Some(alias) = ipk
        && number(
            source,
            "SELECT EXISTS(SELECT 1 FROM pragma_index_list(?1) WHERE origin='pk')",
            params![name],
        )
        .await?
            == 0
    {
        alias
    } else {
        let alias = ["rowid", "_rowid_", "oid"]
            .into_iter()
            .find(|alias| !columns.iter().any(|c| c.eq_ignore_ascii_case(alias)))
            .ok_or_else(|| Error::Invalid(format!("hidden rowid of {name} is inaccessible")))?
            .to_owned();
        columns.insert(0, alias.clone());
        alias
    };
    let quoted = columns
        .iter()
        .map(|column| ident(column))
        .collect::<Vec<_>>()
        .join(",");
    let vars = std::iter::repeat_n("?", columns.len())
        .collect::<Vec<_>>()
        .join(",");
    Ok(Table {
        select: format!(
            "SELECT {quoted} FROM main.{} ORDER BY {}",
            ident(name),
            ident(&rowid)
        ),
        insert: format!(
            "INSERT OR ABORT INTO main.{}({quoted}) VALUES({vars})",
            ident(name)
        ),
        rowid,
        width: columns.len(),
    })
}

async fn copy_rows(
    source: &Connection,
    destination: &Connection,
    name: &str,
    plan: &Table,
) -> Result<()> {
    let mut rows = source.query(&plan.select, ()).await?;
    let mut insert = destination.prepare(&plan.insert).await?;
    while let Some(row) = rows.next().await? {
        let values = (0..plan.width)
            .map(|i| row.get_value(i))
            .collect::<std::result::Result<Vec<Value>, _>>()?;
        if insert.execute(values).await? != 1 {
            return Err(Error::Invalid(format!("row in {name} was not inserted")));
        }
    }
    Ok(())
}

async fn sequences(source: &Connection) -> Result<Vec<(String, i64)>> {
    let has_sequence = number(
        source,
        "SELECT EXISTS(SELECT 1 FROM main.sqlite_schema WHERE name='sqlite_sequence')",
        (),
    )
    .await?;
    if has_sequence == 0 {
        return Ok(Vec::new());
    }
    let mut rows = source
        .query("SELECT name, seq FROM main.sqlite_sequence", ())
        .await?;
    let mut sequences = Vec::new();
    while let Some(row) = rows.next().await? {
        sequences.push((row.get(0)?, row.get(1)?));
    }
    Ok(sequences)
}

const BACKING: &str = "__turso_internal_seq___turso_internal_autoincrement_";

async fn restore_sequences(
    destination: &Connection,
    tables: &[(String, String)],
    plans: &[Table],
    sequence: &[(String, i64)],
) -> Result<()> {
    let mut backing = std::collections::BTreeSet::new();
    let mut rows = destination.query("PRAGMA table_list", ()).await?;
    while let Some(row) = rows.next().await? {
        let schema: String = row.get(0)?;
        let name: String = row.get(1)?;
        if schema.eq_ignore_ascii_case("main")
            && let Some(owner) = name.strip_prefix(BACKING)
        {
            backing.insert(owner.to_owned());
        }
    }
    drop(rows);
    let mut restored = Vec::new();
    for ((name, _), plan) in tables.iter().zip(plans) {
        let owner = name.to_ascii_lowercase();
        if !backing.contains(&owner) {
            continue;
        }
        if owner.contains('.') {
            return Err(Error::Invalid(format!(
                "unsupported AUTOINCREMENT table name {name}: the native engine treats dots as schema separators"
            )));
        }
        let largest = number(
            destination,
            &format!(
                "SELECT coalesce(max({}), 0) FROM main.{}",
                ident(&plan.rowid),
                ident(name)
            ),
            (),
        )
        .await?;
        let seq = sequence
            .iter()
            .find(|(other, _)| other.eq_ignore_ascii_case(name))
            .map_or(0, |(_, seq)| *seq)
            .max(largest)
            .max(0);
        if seq == 0 {
            continue;
        }
        // Copying an explicit rowid advances the native watermark. Only a
        // source watermark above the largest surviving row needs setval.
        if seq > largest {
            if owner.contains('\'') {
                return Err(Error::Invalid(format!(
                    "cannot restore the AUTOINCREMENT watermark for {name}: the native engine cannot set a sequence with an apostrophe in its name"
                )));
            }
            let sql = format!("SELECT setval('main.__turso_internal_autoincrement_{owner}', ?1)");
            let mut rows = destination.query(&sql, params![seq]).await?;
            if rows.next().await?.is_none() {
                return Err(Error::Invalid(format!("failed to restore {name} sequence")));
            }
            while rows.next().await?.is_some() {}
        }
        restored.push((owner, seq));
    }
    if restored.is_empty() {
        return Ok(());
    }
    destination
        .execute("DELETE FROM main.sqlite_sequence", ())
        .await?;
    for (owner, seq) in restored {
        destination
            .execute(
                "INSERT INTO main.sqlite_sequence(name, seq) VALUES(?1, ?2)",
                params![owner, seq],
            )
            .await?;
    }
    Ok(())
}

async fn text(source: &Connection, sql: &str) -> Result<String> {
    let mut rows = source.query(sql, ()).await?;
    Ok(rows
        .next()
        .await?
        .ok_or_else(|| Error::Invalid(format!("missing result for {sql}")))?
        .get(0)?)
}

async fn number(source: &Connection, sql: &str, params: impl IntoParams) -> Result<i64> {
    let mut rows = source.query(sql, params).await?;
    Ok(rows
        .next()
        .await?
        .ok_or_else(|| Error::Invalid(format!("missing result for {sql}")))?
        .get(0)?)
}

fn ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

#[cfg(test)]
mod tests {
    use super::*;
    use turso::Builder;

    async fn drain(conn: &Connection, sql: &str) -> Result<()> {
        let mut rows = conn.query(sql, ()).await?;
        while rows.next().await?.is_some() {}
        Ok(())
    }

    #[tokio::test]
    async fn import_source_reads_one_snapshot_across_a_concurrent_commit() -> anyhow::Result<()> {
        let root = tempfile::tempdir()?;
        let path = root.path().join("source.sqlite");
        let db = Builder::new_local(path.to_str().unwrap()).build().await?;
        let writer = db.connect()?;
        drain(&writer, "PRAGMA journal_mode=WAL").await?;
        for sql in [
            "CREATE TABLE first(n INTEGER)",
            "CREATE TABLE second(n INTEGER)",
            "INSERT INTO first VALUES (1)",
            "INSERT INTO second VALUES (1)",
        ] {
            writer.execute(sql, ()).await?;
        }

        let reader = open_source(&path).await?;
        assert_eq!(number(&reader, "SELECT n FROM first", ()).await?, 1);
        writer.execute("BEGIN", ()).await?;
        writer.execute("UPDATE first SET n = 2", ()).await?;
        writer.execute("UPDATE second SET n = 2", ()).await?;
        writer.execute("COMMIT", ()).await?;

        assert_eq!(number(&writer, "SELECT n FROM second", ()).await?, 2);
        assert_eq!(number(&reader, "SELECT n FROM second", ()).await?, 1);
        Ok(())
    }

    #[tokio::test]
    async fn imports_schema_rows_and_objects() -> anyhow::Result<()> {
        let root = tempfile::tempdir()?;
        let source = root.path().join("source.sqlite");
        {
            let db = Builder::new_local(source.to_str().unwrap()).build().await?;
            let conn = db.connect()?;
            for sql in [
                "CREATE TABLE ids(id INTEGER PRIMARY KEY, v TEXT)",
                "CREATE TABLE plain(a TEXT, b INTEGER)",
                "INSERT INTO ids(v) VALUES('a'),('b'),('removed')",
                "DELETE FROM ids WHERE id=3",
                "INSERT INTO plain VALUES('x',1),('y',2)",
                "CREATE INDEX by_v ON plain(a)",
                "CREATE VIEW labels AS SELECT id,v FROM ids",
                "CREATE TRIGGER log_ins AFTER INSERT ON plain BEGIN INSERT INTO ids(v) VALUES(new.a); END",
                "PRAGMA user_version=31",
            ] {
                conn.execute(sql, ()).await?;
            }
            drain(&conn, "PRAGMA journal_mode=DELETE").await?;
        }

        let key_parts = [
            uuid::Uuid::new_v4().into_bytes(),
            uuid::Uuid::new_v4().into_bytes(),
        ];
        let key = key_parts.as_flattened().try_into()?;
        let dest = Database::open_native_local(root.path().join("dest"), key).await?;
        let receipt = dest.import_sqlite_file(&source).await?;
        assert_eq!(receipt.revision, 1);

        let mut rows = dest.query("SELECT id,v FROM ids ORDER BY id", ()).await?;
        assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 1);
        assert_eq!(rows.next().await?.unwrap().get::<String>(1)?, "b");
        assert!(rows.next().await?.is_none());

        let mut labels = dest
            .query("SELECT id,v FROM labels ORDER BY id", ())
            .await?;
        assert_eq!(labels.next().await?.unwrap().get::<String>(1)?, "a");

        let index: String = {
            let mut rows = dest
                .query(
                    "SELECT name FROM sqlite_schema WHERE type='index' AND name='by_v'",
                    (),
                )
                .await?;
            rows.next().await?.unwrap().get(0)?
        };
        assert_eq!(index, "by_v");

        let version: i64 = {
            let mut rows = dest.query("PRAGMA user_version", ()).await?;
            rows.next().await?.unwrap().get(0)?
        };
        assert_eq!(version, 31);

        dest.execute("INSERT INTO ids(v) VALUES('next')", ())
            .await?;
        let next: i64 = {
            let mut rows = dest.query("SELECT max(id) FROM ids", ()).await?;
            rows.next().await?.unwrap().get(0)?
        };
        assert_eq!(next, 3);

        // The trigger was installed after the copy and now fires.
        dest.execute("INSERT INTO plain VALUES('z',3)", ()).await?;
        let after: i64 = {
            let mut rows = dest.query("SELECT max(id) FROM ids", ()).await?;
            rows.next().await?.unwrap().get(0)?
        };
        assert_eq!(after, 4);
        Ok(())
    }
}
