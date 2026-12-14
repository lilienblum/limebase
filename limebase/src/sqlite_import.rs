//! Logical copies between stock SQLite files and native primaries.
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

        let plan = CopyPlan::read(&source, CopyMode::Import).await?;
        let mut tx = self.begin().await?;
        if tx.parent.is_some() {
            tx.rollback().await?;
            return Err(Error::Conflict(1));
        }
        if let Err(error) = plan.copy(&source, &tx.connection).await {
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

    /// Write a single unencrypted SQLite file from a pinned read. The destination
    /// must not exist. Schema restrictions are the same as for `import_sqlite_file`.
    pub async fn export_sqlite_file(&self, dest: &Path) -> Result<()> {
        if dest.try_exists()? {
            return Err(Error::Invalid(format!(
                "destination already exists: {}",
                dest.display()
            )));
        }
        let parent = dest
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        // Stage in a private directory so failures never publish a partial
        // database and WAL sidecars cannot collide with existing files.
        let stage = tempfile::tempdir_in(parent)?;
        let file = tempfile::NamedTempFile::new_in(stage.path())?;
        {
            let source = self
                .open_with_cache(Some(&Default::default()), false)
                .await?;
            let plan = CopyPlan::read(&source.connection, CopyMode::Export).await?;
            let path = file
                .path()
                .to_str()
                .ok_or_else(|| Error::Invalid("invalid SQLite database path".into()))?;
            let db = Builder::new_local(path).build().await?;
            let out = db.connect()?;
            out.execute("BEGIN IMMEDIATE", ()).await?;
            plan.copy(&source.connection, &out).await?;
            out.execute("COMMIT", ()).await?;
            if number(&out, "PRAGMA wal_checkpoint(TRUNCATE)", ()).await? != 0 {
                return Err(Error::Invalid("SQLite export checkpoint busy".into()));
            }
        }
        file.persist_noclobber(dest).map_err(|e| e.error)?;
        Ok(())
    }

    /// Replace this native primary's user schema and rows in one commit.
    /// The source is read at one snapshot. This primary keeps its identity,
    /// application ID, receipt history and native archive lineage.
    pub async fn replace_from(&self, source: &Database) -> Result<Receipt> {
        if self.native_primary.is_none() {
            return Err(Error::Invalid("expected a native primary".into()));
        }
        let source = source
            .open_with_cache(Some(&Default::default()), false)
            .await?;
        let plan = CopyPlan::read(&source.connection, CopyMode::Replace).await?;
        let tx = self.begin().await?;
        let copied = async {
            let (tables, objects) = catalog(&tx.connection, CopyMode::Replace).await?;
            for kind in ["trigger", "view"] {
                for obj in objects.iter().filter(|obj| obj.kind == kind) {
                    tx.connection
                        .execute(format!("DROP {kind} main.{}", ident(&obj.name)), ())
                        .await?;
                }
            }
            // DROP TABLE also removes its indexes and implicit sequences.
            for (name, _) in tables {
                tx.connection
                    .execute(format!("DROP TABLE main.{}", ident(&name)), ())
                    .await?;
            }
            plan.copy(&source.connection, &tx.connection).await
        }
        .await;
        if let Err(error) = copied {
            tx.rollback().await?;
            return Err(error);
        }
        tx.commit().await
    }
}

struct Object {
    kind: String,
    name: String,
    sql: String,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum CopyMode {
    Import,
    Export,
    Replace,
}

struct CopyPlan {
    mode: CopyMode,
    tables: Vec<(String, String)>,
    plans: Vec<Table>,
    objects: Vec<Object>,
    sequences: Vec<(String, i64)>,
    user_version: i64,
    application_id: i64,
}

impl CopyPlan {
    async fn read(source: &Connection, mode: CopyMode) -> Result<Self> {
        let (tables, objects) = catalog(source, mode).await?;
        validate_tables(source, &tables).await?;
        let mut plans = Vec::with_capacity(tables.len());
        for (name, _) in &tables {
            plans.push(plan(source, name).await?);
        }
        Ok(Self {
            mode,
            tables,
            plans,
            objects,
            sequences: sequences(source).await?,
            user_version: number(source, "PRAGMA user_version", ()).await?,
            application_id: number(source, "PRAGMA application_id", ()).await?,
        })
    }

    async fn copy(&self, source: &Connection, conn: &Connection) -> Result<()> {
        for (_, sql) in &self.tables {
            conn.execute(sql, ()).await?;
        }
        for ((name, _), plan) in self.tables.iter().zip(&self.plans) {
            copy_rows(source, conn, name, plan).await?;
        }
        for object in &self.objects {
            conn.execute(&object.sql, ()).await?;
        }
        restore_sequences(conn, &self.tables, &self.plans, &self.sequences, self.mode).await?;
        conn.execute(format!("PRAGMA user_version={}", self.user_version), ())
            .await?;
        if self.mode != CopyMode::Replace {
            let id = if self.mode == CopyMode::Export
                && self.application_id == crate::native_primary::APPLICATION_ID
            {
                0
            } else {
                self.application_id
            };
            conn.execute(format!("PRAGMA application_id={id}"), ())
                .await?;
        }
        Ok(())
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

async fn catalog(
    source: &Connection,
    mode: CopyMode,
) -> Result<(Vec<(String, String)>, Vec<Object>)> {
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
            if mode != CopyMode::Import {
                continue;
            }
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
            "index" | "view" | "trigger" => objects.push(Object { kind, name, sql }),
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
    mode: CopyMode,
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
        if mode == CopyMode::Export {
            // Turso creates private backing tables for AUTOINCREMENT. Stock
            // SQLite only needs the public sqlite_sequence watermark.
            let sequence = ident(&format!("__turso_internal_autoincrement_{owner}"));
            destination
                .execute(format!("DROP SEQUENCE {sequence}"), ())
                .await?;
            if seq != 0 {
                restored.push((name.clone(), seq));
            }
            continue;
        }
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

    const KEY: [u8; 32] = [0x35; 32];

    #[tokio::test]
    async fn exports_a_standalone_sqlite_file_without_engine_metadata() -> anyhow::Result<()> {
        let root = tempfile::tempdir()?;
        let db = Database::open_native_local(root.path().join("src"), KEY).await?;
        for sql in [
            "CREATE TABLE items(id INTEGER PRIMARY KEY AUTOINCREMENT, v BLOB)",
            "INSERT INTO items VALUES (1, x'00FF'), (8, NULL)",
            "DELETE FROM items WHERE id = 8",
            "CREATE TABLE log(message TEXT)",
            "INSERT INTO log(rowid,message) VALUES(29, 'first')",
            "CREATE INDEX log_idx ON log(message)",
            "CREATE VIEW messages AS SELECT message FROM log",
            "CREATE TRIGGER on_item AFTER INSERT ON items BEGIN INSERT INTO log VALUES('new'); END",
            "PRAGMA user_version=17",
        ] {
            db.execute(sql, ()).await?;
        }
        let dest = root.path().join("portable.sqlite");
        db.export_sqlite_file(&dest).await?;
        let data = std::fs::read(&dest)?;
        assert!(data.starts_with(b"SQLite format 3\0"));
        assert!(db.export_sqlite_file(&dest).await.is_err());
        assert_eq!(std::fs::read(&dest)?, data);

        let file = open_source(&dest).await?;
        assert_eq!(
            number(
                &file,
                "SELECT count(*) FROM sqlite_schema WHERE name GLOB '__turso_internal_*'",
                ()
            )
            .await?,
            0
        );
        assert_eq!(number(&file, "SELECT rowid FROM log", ()).await?, 29);
        assert_eq!(text(&file, "SELECT hex(v) FROM items").await?, "00FF");
        assert_eq!(number(&file, "PRAGMA user_version", ()).await?, 17);
        assert_eq!(
            number(
                &file,
                "SELECT seq FROM sqlite_sequence WHERE name='items'",
                ()
            )
            .await?,
            8
        );
        drop(file);
        let target = Database::open_native_local(root.path().join("dest"), KEY).await?;
        target.import_sqlite_file(&dest).await?;
        target
            .execute("INSERT INTO items(v) VALUES(NULL)", ())
            .await?;
        let tx = target.begin().await?;
        assert_eq!(
            number(&tx.connection, "SELECT max(id) FROM items", ()).await?,
            9
        );
        assert_eq!(
            number(&tx.connection, "SELECT count(*) FROM messages", ()).await?,
            2
        );
        Ok(())
    }

    #[cfg(feature = "cluster")]
    #[tokio::test]
    async fn replacement_continues_the_destination_archive() -> anyhow::Result<()> {
        use object_store::memory::InMemory;
        use std::sync::Arc;

        let root = tempfile::tempdir()?;
        let archive = Database::new(Arc::new(InMemory::new()), "archive".into(), KEY);
        let dest = Database::open_native_local(root.path().join("dest"), KEY).await?;
        let src = Database::open_native_local(root.path().join("src"), [0x36; 32]).await?;
        for db in [&src, &dest] {
            db.execute(
                "CREATE TABLE items(id INTEGER PRIMARY KEY AUTOINCREMENT, value)",
                (),
            )
            .await?;
            db.execute("CREATE VIEW labels AS SELECT value FROM items", ())
                .await?;
            db.execute("CREATE INDEX idx ON items(value)", ()).await?;
            db.execute("CREATE TRIGGER echo AFTER INSERT ON items BEGIN UPDATE items SET value=upper(value) WHERE id=new.id; END", ()).await?;
        }
        dest.execute("CREATE TABLE obsolete(k)", ()).await?;
        let prev = dest
            .execute("INSERT INTO items VALUES(99,'old')", ())
            .await?;
        assert_eq!(dest.backup_native(&archive).await?, Some(prev));
        src.execute("INSERT INTO items VALUES(3,'new')", ()).await?;
        let next = dest.replace_from(&src).await?;
        assert_eq!(next.revision, prev.revision + 1);
        assert_eq!(dest.backup_native(&archive).await?, Some(next));
        let restored = archive
            .restore_native_local(&root.path().join("restored"))
            .await?;
        assert_eq!(restored.latest_receipt().await?, Some(next));
        let tx = restored.begin().await?;
        assert_eq!(
            text(&tx.connection, "SELECT value FROM labels").await?,
            "NEW"
        );
        assert_eq!(
            number(
                &tx.connection,
                "SELECT count(*) FROM sqlite_schema WHERE name='obsolete'",
                ()
            )
            .await?,
            0
        );
        tx.rollback().await?;
        restored
            .execute("INSERT INTO items(value) VALUES('after')", ())
            .await?;
        let tx = restored.begin().await?;
        assert_eq!(
            number(&tx.connection, "SELECT max(id) FROM items", ()).await?,
            4
        );
        Ok(())
    }

    #[tokio::test]
    async fn empty_export_and_replace_clear_user_state() -> anyhow::Result<()> {
        let root = tempfile::tempdir()?;
        let empty = Database::open_native_local(root.path().join("empty"), KEY).await?;
        let file = root.path().join("empty.sqlite");
        empty.export_sqlite_file(&file).await?;
        assert!(std::fs::read(&file)?.starts_with(b"SQLite format 3\0"));
        let conn = open_source(&file).await?;
        assert_eq!(number(&conn, "PRAGMA application_id", ()).await?, 0);
        assert_eq!(
            number(&conn, "SELECT count(*) FROM sqlite_schema", ()).await?,
            0
        );
        let dest = Database::open_native_local(root.path().join("dest"), KEY).await?;
        dest.execute("CREATE TABLE obsolete(n)", ()).await?;
        dest.replace_from(&empty).await?;
        let tx = dest.begin().await?;
        assert!(
            catalog(&tx.connection, CopyMode::Replace)
                .await?
                .0
                .is_empty()
        );
        Ok(())
    }

    #[tokio::test]
    async fn failed_copy_rolls_back_schema_and_keeps_export_unpublished() -> anyhow::Result<()> {
        let root = tempfile::tempdir()?;
        let src = Database::open_native_local(root.path().join("src"), KEY).await?;
        // The watermark check runs after the old tables have been dropped.
        src.execute(
            "CREATE TABLE \"bad.name\"(id INTEGER PRIMARY KEY AUTOINCREMENT)",
            (),
        )
        .await?;
        let dest = Database::open_native_local(root.path().join("dest"), KEY).await?;
        dest.execute("CREATE TABLE keep(n)", ()).await?;
        let before = dest.execute("INSERT INTO keep VALUES(123)", ()).await?;
        assert!(dest.replace_from(&src).await.is_err());
        let tx = dest.begin().await?;
        assert_eq!(tx.parent, Some(before));
        assert_eq!(number(&tx.connection, "SELECT n FROM keep", ()).await?, 123);
        let file = root.path().join("failed.sqlite");
        assert!(src.export_sqlite_file(&file).await.is_err());
        assert!(!file.exists());
        Ok(())
    }
}
