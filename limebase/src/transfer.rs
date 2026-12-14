//! Transactional transfers between Turso databases.
use std::{collections::HashMap, path::Path};

use turso::{Builder, Connection, IntoParams, Value, params};

use crate::{Database, Error, Receipt, Result};

struct Table {
    select: String,
    insert: String,
    rowid: String,
    width: usize,
}

// A newly published main file must never pick up a stale log from a
// previously deleted database at the same path.
fn check_destination(destination: &Path) -> Result<()> {
    for suffix in ["", "-wal", "-shm", "-journal", "-log"] {
        let mut path = destination.as_os_str().to_owned();
        path.push(suffix);
        match std::fs::symlink_metadata(&path) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
            Ok(_) => {
                return Err(Error::Invalid(format!(
                    "destination already exists: {}",
                    Path::new(&path).display()
                )));
            }
        }
    }
    Ok(())
}

impl Database {
    /// Write one consistent, unencrypted Turso file, returning the pinned receipt.
    /// A new database has no receipt but can still be dumped. The destination
    /// must not already exist. Keep the file private.
    pub async fn dump(&self, destination: &Path) -> Result<Option<Receipt>> {
        check_destination(destination)?;
        let parent = destination
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."))
            .canonicalize()?;
        if self
            .native_primary
            .as_ref()
            .is_some_and(|p| parent.starts_with(p.directory()))
        {
            return Err(Error::Invalid(
                "dump destination is inside the database".into(),
            ));
        }
        let source = self
            .open_with_cache(Some(&Default::default()), false)
            .await?;
        let plan = CopyPlan::read(&source.connection).await?;
        // An isolated directory keeps the temporary WAL beside the output.
        let stage = tempfile::tempdir_in(parent)?;
        let file = tempfile::NamedTempFile::new_in(stage.path())?;
        {
            let db = Builder::new_local(
                file.path()
                    .to_str()
                    .ok_or_else(|| Error::Invalid("invalid dump path".into()))?,
            )
            .build()
            .await?;
            let out = db.connect()?;
            out.execute("BEGIN IMMEDIATE", ()).await?;
            plan.copy(&source.connection, &out).await?;
            out.execute("COMMIT", ()).await?;
            if number(&out, "PRAGMA wal_checkpoint(TRUNCATE)", ()).await? != 0 {
                return Err(Error::Invalid("dump checkpoint busy".into()));
            }
        }
        file.as_file().sync_all()?;
        check_destination(destination)?;
        file.persist_noclobber(destination).map_err(|e| e.error)?;
        Ok(source.parent)
    }

    /// Import a Turso file or a stopped encrypted Limebase directory.
    /// Pass the source key for encrypted data and None for a plain file.
    /// Open the destination with its own key first. Its schema and rows are
    /// replaced in one commit, retaining its identity and backup history.
    pub async fn import(&self, source: &Path, source_key: Option<[u8; 32]>) -> Result<Receipt> {
        let snapshot;
        let file;
        let source = if source.is_dir() {
            let key = source_key.ok_or_else(|| {
                Error::Invalid("encrypted database requires its source key".into())
            })?;
            if !source.join("main.db").is_file() || !source.join("storage-owner").is_file() {
                return Err(Error::Invalid("not a Limebase database directory".into()));
            }
            if !source.join("main.db-log").is_file() && !source.join(".limebase-snapshot").is_file()
            {
                return Err(Error::Invalid("database is missing its commit log".into()));
            }
            let db = Self::open_local(source, key).await?;
            snapshot = db.open_with_cache(Some(&Default::default()), false).await?;
            #[cfg(feature = "cluster")]
            if let Some(expected) = crate::native_snapshot::read_receipt(source, &key)?
                && snapshot.parent != Some(expected)
            {
                return Err(Error::Invalid(
                    "snapshot receipt does not match its manifest".into(),
                ));
            }
            &snapshot.connection
        } else {
            file = open_source(source, source_key).await?;
            &file
        };
        let plan = CopyPlan::read(source).await?;
        let tx = self.begin().await?;
        let copied = async {
            let (tables, objects) = catalog(&tx.connection).await?;
            for kind in ["trigger", "view"] {
                for obj in objects.iter().filter(|obj| obj.kind == kind) {
                    tx.connection
                        .execute(format!("DROP {kind} main.{}", ident(&obj.name)), ())
                        .await?;
                }
            }
            // DROP TABLE removes the old indexes and implicit sequences.
            for (name, _) in tables {
                tx.connection
                    .execute(format!("DROP TABLE main.{}", ident(&name)), ())
                    .await?;
            }
            plan.copy(source, &tx.connection).await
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

struct CopyPlan {
    tables: Vec<(String, String)>,
    plans: Vec<Table>,
    objects: Vec<Object>,
    sequences: Vec<(String, i64)>,
    user_version: i64,
}

impl CopyPlan {
    async fn read(source: &Connection) -> Result<Self> {
        let (tables, objects) = catalog(source).await?;
        validate_tables(source, &tables).await?;
        let mut plans = Vec::with_capacity(tables.len());
        for (name, _) in &tables {
            plans.push(plan(source, name).await?);
        }
        Ok(Self {
            tables,
            plans,
            objects,
            sequences: sequences(source).await?,
            user_version: number(source, "PRAGMA user_version", ()).await?,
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
        restore_sequences(conn, &self.tables, &self.plans, &self.sequences).await?;
        conn.execute(format!("PRAGMA user_version={}", self.user_version), ())
            .await?;
        Ok(())
    }
}

async fn open_source(path: &Path, key: Option<[u8; 32]>) -> Result<Connection> {
    let metadata = path.metadata()?;
    if !metadata.is_file() || metadata.len() == 0 {
        return Err(Error::Invalid(format!(
            "expected a Turso database at {}",
            path.display()
        )));
    }
    if path.file_name().is_some_and(|n| n == "main.db")
        && path.with_file_name("storage-owner").try_exists()?
    {
        return Err(Error::Invalid(
            "import the encrypted database directory, not its main.db".into(),
        ));
    }
    let mut builder = Builder::new_local(
        path.to_str()
            .ok_or_else(|| Error::Invalid("invalid Turso database path".into()))?,
    )
    .read_only(true);
    if let Some(key) = key {
        builder = builder
            .experimental_encryption(true)
            .with_encryption(turso::EncryptionOpts {
                cipher: "aes256gcm".into(),
                hexkey: hex::encode(key),
            });
    }
    let source = builder.build().await?.connect()?;
    source.execute("BEGIN", ()).await?;
    let integrity = text(&source, "PRAGMA integrity_check").await?;
    if !integrity.eq_ignore_ascii_case("ok") {
        return Err(Error::Invalid(format!(
            "Turso integrity check failed: {integrity}"
        )));
    }
    Ok(source)
}

async fn catalog(source: &Connection) -> Result<(Vec<(String, String)>, Vec<Object>)> {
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
        if lower.starts_with("__turso_internal_") || lower.starts_with("sqlite_") || sql.is_empty()
        {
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
            None => return Err(Error::Invalid(format!("missing Turso table {name}"))),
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
            "missing columns for Turso table {name}"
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
        let path = root.path().join("source.db");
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

        let reader = open_source(&path, None).await?;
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
        let source = root.path().join("source.db");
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
        let dest = Database::open_local(root.path().join("dest"), key).await?;
        let receipt = dest.import(&source, None).await?;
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

    fn test_key() -> [u8; 32] {
        let parts = [
            uuid::Uuid::new_v4().into_bytes(),
            uuid::Uuid::new_v4().into_bytes(),
        ];
        parts.as_flattened().try_into().unwrap()
    }

    #[tokio::test]
    async fn encrypted_source_dumps_to_one_plain_file_and_reimports_with_a_new_key()
    -> anyhow::Result<()> {
        let root = tempfile::tempdir()?;
        let source_key = test_key();
        let source_file = root.path().join("encrypted.db");
        {
            let db = Builder::new_local(source_file.to_str().unwrap())
                .experimental_encryption(true)
                .with_encryption(turso::EncryptionOpts {
                    cipher: "aes256gcm".into(),
                    hexkey: hex::encode(source_key),
                })
                .build()
                .await?;
            let conn = db.connect()?;
            conn.execute(
                "CREATE TABLE notes(id INTEGER PRIMARY KEY AUTOINCREMENT, body BLOB)",
                (),
            )
            .await?;
            conn.execute("INSERT INTO notes VALUES(1,x'00ff'),(2,x'11')", ())
                .await?;
            conn.execute("DELETE FROM notes WHERE id=2", ()).await?;
            drain(&conn, "PRAGMA wal_checkpoint(TRUNCATE)").await?;
        }
        let primary = Database::open_local(root.path().join("primary"), test_key()).await?;
        assert!(primary.import(&source_file, None).await.is_err());
        assert!(
            primary
                .import(&source_file, Some(test_key()))
                .await
                .is_err()
        );
        assert_eq!(primary.latest_receipt().await?, None);
        let receipt = primary.import(&source_file, Some(source_key)).await?;
        let plain = root.path().join("plain.db");
        assert_eq!(primary.dump(&plain).await?, Some(receipt));
        assert!(primary.dump(&plain).await.is_err());
        assert!(
            primary
                .dump(&root.path().join("primary/inside.db"))
                .await
                .is_err()
        );
        let plain = {
            let moved = root.path().join("moved.db");
            std::fs::rename(plain, &moved)?;
            moved
        };
        let reader = open_source(&plain, None).await?;
        assert_eq!(text(&reader, "SELECT hex(body) FROM notes").await?, "00FF");
        drop(reader);
        let key = test_key();
        let dest_path = root.path().join("dest");
        let dest = Database::open_local(&dest_path, key).await?;
        dest.execute("CREATE TABLE old(x)", ()).await?;
        let imported = dest.import(&plain, None).await?;
        drop(dest);
        let dest = Database::open_local(&dest_path, key).await?;
        assert_eq!(dest.latest_receipt().await?, Some(imported));
        dest.execute("INSERT INTO notes(body) VALUES(x'33')", ())
            .await?;
        let tx = dest.begin().await?;
        assert_eq!(
            number(&tx.connection, "SELECT max(id) FROM notes", ()).await?,
            3
        );
        assert_eq!(
            text(&tx.connection, "SELECT hex(body) FROM notes WHERE id=1").await?,
            "00FF"
        );
        Ok(())
    }

    #[cfg(feature = "cluster")]
    #[tokio::test]
    async fn replacement_continues_the_destination_archive() -> anyhow::Result<()> {
        use object_store::memory::InMemory;
        use std::sync::Arc;

        let root = tempfile::tempdir()?;
        let key = test_key();
        let src_key = test_key();
        let archive = Database::new(Arc::new(InMemory::new()), "archive".into(), key);
        let dest = Database::open_local(root.path().join("dest"), key).await?;
        let src = Database::open_local(root.path().join("src"), src_key).await?;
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
        assert_eq!(dest.backup(&archive).await?, Some(prev));
        src.execute("INSERT INTO items VALUES(3,'new')", ()).await?;
        drop(src);
        let next = dest.import(&root.path().join("src"), Some(src_key)).await?;
        assert_eq!(next.revision, prev.revision + 1);
        assert_eq!(dest.backup(&archive).await?, Some(next));
        let restored = archive.restore_local(&root.path().join("restored")).await?;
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
        drop(tx);
        let empty = Database::open_local(root.path().join("empty"), test_key()).await?;
        let dump = root.path().join("reset.db");
        empty.dump(&dump).await?;
        let reset = dest.import(&dump, None).await?;
        assert_eq!(reset.revision, next.revision + 1);
        assert_eq!(dest.backup(&archive).await?, Some(reset));
        let reset_db = archive.restore_local(&root.path().join("reset")).await?;
        assert_eq!(reset_db.latest_receipt().await?, Some(reset));
        let tx = reset_db.begin().await?;
        assert!(catalog(&tx.connection).await?.0.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn rejects_orphan_logs_and_incomplete_sources_before_replacement() -> anyhow::Result<()> {
        let root = tempfile::tempdir()?;
        let db = Database::open_local(root.path().join("dest"), test_key()).await?;
        let before = db.execute("CREATE TABLE keep(n)", ()).await?;
        let file = root.path().join("file.db");
        std::fs::write(root.path().join("file.db-wal"), "old")?;
        assert!(db.dump(&file).await.is_err());
        assert!(!file.exists());

        let key = test_key();
        let dir = root.path().join("source");
        let src = Database::open_local(&dir, key).await?;
        src.execute("CREATE TABLE other(n)", ()).await?;
        drop(src);
        std::fs::remove_file(dir.join("main.db-log"))?;
        assert!(db.import(&dir, Some(key)).await.is_err());
        assert_eq!(db.latest_receipt().await?, Some(before));
        assert!(!dir.join("main.db-log").exists());
        Ok(())
    }

    #[tokio::test]
    async fn empty_replacement_clears_user_state() -> anyhow::Result<()> {
        let root = tempfile::tempdir()?;
        let empty = Database::open_local(root.path().join("empty"), test_key()).await?;
        let file = root.path().join("empty.db");
        assert_eq!(empty.dump(&file).await?, None);
        let dest = Database::open_local(root.path().join("dest"), test_key()).await?;
        dest.execute("CREATE TABLE obsolete(n)", ()).await?;
        dest.import(&file, None).await?;
        let key = test_key();
        let empty_dir = root.path().join("empty-encrypted");
        drop(Database::open_local(&empty_dir, key).await?);
        dest.import(&empty_dir, Some(key)).await?;
        let tx = dest.begin().await?;
        assert!(catalog(&tx.connection).await?.0.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn failed_replacement_rolls_back_schema() -> anyhow::Result<()> {
        let root = tempfile::tempdir()?;
        let key = test_key();
        let src = Database::open_local(root.path().join("src"), key).await?;
        // The watermark check runs after the old tables have been dropped.
        src.execute(
            "CREATE TABLE \"bad.name\"(id INTEGER PRIMARY KEY AUTOINCREMENT)",
            (),
        )
        .await?;
        let dest = Database::open_local(root.path().join("dest"), test_key()).await?;
        dest.execute("CREATE TABLE keep(n)", ()).await?;
        let before = dest.execute("INSERT INTO keep VALUES(123)", ()).await?;
        drop(src);
        assert!(
            dest.import(&root.path().join("src"), Some(key))
                .await
                .is_err()
        );
        let tx = dest.begin().await?;
        assert_eq!(tx.parent, Some(before));
        assert_eq!(number(&tx.connection, "SELECT n FROM keep", ()).await?, 123);
        Ok(())
    }
}
