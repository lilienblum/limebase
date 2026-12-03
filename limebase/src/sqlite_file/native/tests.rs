use super::*;
use rusqlite::Connection as Stock;
use tempfile::tempdir;

const KEY: [u8; 32] = [0x35; 32];

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stock_wal_roundtrip_preserves_rows_schema_sequences_and_future_commits()
-> anyhow::Result<()> {
    let files = tempdir()?;
    let storage = tempdir()?;
    let input = files.path().join("stock.sqlite");
    let stock = Stock::open(&input)?;
    stock.execute_batch("
        PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0;
        PRAGMA user_version=31; PRAGMA application_id=1234;
        CREATE TABLE ids(id INTEGER PRIMARY KEY AUTOINCREMENT, note TEXT UNIQUE);
        CREATE TABLE child(ref INTEGER REFERENCES ids(id), _rowid_ TEXT, body BLOB, score REAL);
        CREATE TABLE audit(entry TEXT);
        CREATE VIEW labels AS SELECT note FROM ids;
        CREATE INDEX partial ON child(score) WHERE score IS NOT NULL;
        CREATE TRIGGER inserted AFTER INSERT ON ids BEGIN INSERT INTO audit VALUES(new.note); END;
        INSERT INTO ids VALUES(2,'first'),(101,'removed'); DELETE FROM ids WHERE id=101;
        INSERT INTO child(rowid,ref,_rowid_,body,score) VALUES (-99,2,'shadow',x'ff0080',2.125),(918,NULL,'empty',x'',NULL);
        INSERT INTO audit(rowid,entry) VALUES(980,'explicit');
        BEGIN; INSERT INTO ids(note) VALUES('not committed');
    ")?;
    let db = Database::open_native_local(storage.path(), KEY).await?;
    let imported = db.import_sqlite_file(&input, &[4; 32], None).await?;
    assert_eq!(imported.revision, 1);
    assert!(db.check_import_destination().await.is_err());
    let inserted = db
        .execute("INSERT INTO ids(note) VALUES('after import')", ())
        .await?;
    let stage = tempdir()?;
    let dump = stage.path().join("dump.sqlite");
    assert_eq!(db.dump_sqlite_resumable(stage.path()).await?, inserted);
    let exported = Stock::open_with_flags(&dump, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let scalar = |sql| -> rusqlite::Result<i64> { exported.query_row(sql, [], |r| r.get(0)) };
    assert_eq!(scalar("PRAGMA user_version")?, 31);
    assert_eq!(scalar("PRAGMA application_id")?, 1234);
    assert_eq!(scalar("SELECT count(*) FROM pragma_foreign_key_check")?, 0);
    assert_eq!(
        scalar("SELECT count(*) FROM pragma_foreign_key_list('child')")?,
        1
    );
    assert_eq!(scalar("SELECT count(*) FROM labels")?, 2);
    assert_eq!(
        scalar("SELECT count(*) FROM sqlite_schema WHERE name GLOB '__turso_internal_*'")?,
        0
    );
    assert_eq!(
        scalar("SELECT seq FROM sqlite_sequence WHERE name='ids'")?,
        102
    );
    assert_eq!(
        scalar("SELECT rowid FROM audit WHERE entry='after import'")?,
        981
    );
    assert_eq!(
        scalar("SELECT rowid FROM child INDEXED BY partial WHERE score IS NOT NULL")?,
        -99
    );
    assert_eq!(
        scalar(
            "SELECT count(*) FROM child WHERE rowid=-99 AND _rowid_='shadow' AND body=x'ff0080' AND score=2.125"
        )?,
        1
    );
    assert_eq!(
        scalar(
            "SELECT count(*) FROM child WHERE rowid=918 AND typeof(body)='blob' AND length(body)=0 AND score IS NULL"
        )?,
        1
    );
    drop(exported);
    let after = db
        .execute("INSERT INTO ids(note) VALUES('after dump')", ())
        .await?;
    fs::write(&dump, b"damaged")?;
    assert_eq!(db.dump_sqlite_resumable(stage.path()).await?, inserted);
    assert_eq!(
        Stock::open(&dump)?.query_row("SELECT count(*) FROM ids", [], |r| r.get::<_, i64>(0))?,
        2
    );
    drop(db);
    let reopened = Database::open_native_local(storage.path(), KEY).await?;
    assert_eq!(reopened.receipt_at(after.revision).await?, Some(after));
    let mut rows = reopened
        .query("SELECT id FROM ids WHERE note='after dump'", ())
        .await?;
    assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 103);
    drop(rows);
    let next = reopened
        .execute("INSERT INTO ids(note) VALUES('after restart')", ())
        .await?;
    let mut output = Vec::new();
    assert_eq!(reopened.dump_sqlite(&mut output).await?, next);
    fs::write(files.path().join("latest.sqlite"), output)?;
    let latest = Stock::open(files.path().join("latest.sqlite"))?;
    assert_eq!(
        latest.query_row("SELECT seq FROM sqlite_sequence", [], |r| r
            .get::<_, i64>(0))?,
        104
    );
    assert_eq!(
        latest.query_row("PRAGMA integrity_check", [], |r| r.get::<_, String>(0))?,
        "ok"
    );
    Ok(())
}

#[tokio::test]
async fn rejected_schema_and_invalid_text_leave_the_destination_empty() -> anyhow::Result<()> {
    let files = tempdir()?;
    let db = Database::open_native_local(files.path().join("native"), KEY).await?;
    for (i, sql) in [
        "CREATE TABLE hidden(rowid,_rowid_,oid); INSERT INTO hidden VALUES(1,2,3)",
        "CREATE TABLE data(x); INSERT INTO data VALUES(CAST(x'ff' AS TEXT))",
        "CREATE TABLE __turso_internal_custom(x)",
        "PRAGMA encoding='UTF-16le'; CREATE TABLE labels(word TEXT); INSERT INTO labels VALUES('text')",
        "CREATE VIEW broken AS SELECT * FROM absent",
        "CREATE TABLE MiXeD(id INTEGER PRIMARY KEY AUTOINCREMENT); INSERT INTO MiXeD VALUES(1); INSERT INTO sqlite_sequence VALUES('mixed',2)",
        "CREATE TABLE sink(x); CREATE TRIGGER broken AFTER INSERT ON sink BEGIN INSERT INTO missing VALUES(new.x); END",
    ]
    .into_iter()
    .enumerate()
    {
        let input = files.path().join(i.to_string());
        Stock::open(&input)?.execute_batch(sql)?;
        assert!(db.import_sqlite_snapshot(&input).await.is_err(), "{sql}");
        assert_eq!(db.receipt_at(1).await?, None);
    }
    db.execute("CREATE TABLE clean(x)", ()).await?;
    Ok(())
}

#[tokio::test]
async fn acknowledged_import_can_be_recovered_after_later_commits() -> anyhow::Result<()> {
    let files = tempdir()?;
    let state = tempdir()?;
    let db = Database::open_native_local(files.path().join("native"), KEY).await?;
    let input = files.path().join("source.sqlite");
    Stock::open(&input)?.execute_batch("CREATE TABLE t(x); INSERT INTO t VALUES(7)")?;
    let first = db
        .import_sqlite_resumable(&input, state.path(), None)
        .await?;
    db.execute("INSERT INTO t VALUES(8)", ()).await?;
    fs::remove_file(&input)?;
    assert_eq!(
        db.import_sqlite_resumable(&input, state.path(), None)
            .await?,
        first
    );
    assert_eq!(db.receipt_at(3).await?, None);
    Ok(())
}

#[tokio::test]
async fn retry_after_archive_failure_confirms_the_original_import() -> anyhow::Result<()> {
    let files = tempdir()?;
    let storage = tempdir()?;
    let input = files.path().join("source.sqlite");
    Stock::open(&input)?.execute_batch("PRAGMA user_version=98")?;
    let db = Database::open_native_local(storage.path(), KEY).await?;
    let err = db
        .import_sqlite_file_then(&input, &[9; 32], None, |_| async {
            anyhow::bail!("unavailable archive")
        })
        .await
        .unwrap_err();
    assert!(err.to_string().contains("confirmation pending"));
    let first = db.receipt_at(1).await?.unwrap();
    fs::remove_file(&input)?;
    drop(db);
    let reopened = Database::open_native_local(storage.path(), KEY).await?;
    let resumed = reopened
        .import_sqlite_file_then(&input, &[9; 32], None, |receipt| async move {
            assert_eq!(receipt, first);
            Ok(())
        })
        .await?;
    assert_eq!(resumed, first);
    assert_eq!(reopened.receipt_at(2).await?, None);
    Ok(())
}

#[tokio::test]
async fn mixed_case_autoincrement_owner_keeps_the_declared_stock_name() -> anyhow::Result<()> {
    let files = tempdir()?;
    let input = files.path().join("source.sqlite");
    let output = files.path().join("out.sqlite");
    Stock::open(&input)?.execute_batch("CREATE TABLE \"MiXeD ids\"(id INTEGER PRIMARY KEY AUTOINCREMENT); INSERT INTO \"MiXeD ids\" VALUES(20); DELETE FROM \"MiXeD ids\"")?;
    let db = Database::open_native_local(files.path().join("native"), KEY).await?;
    db.import_sqlite_snapshot(&input).await?;
    db.execute("INSERT INTO \"MiXeD ids\" DEFAULT VALUES", ())
        .await?;
    db.dump_sqlite_file(&output, &[14; 32]).await?;
    let exported = Stock::open(output)?;
    assert_eq!(
        exported.query_row("SELECT count(*),name,seq FROM sqlite_sequence", [], |r| Ok(
            (
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, i64>(2)?
            )
        ))?,
        (1, "MiXeD ids".into(), 21)
    );
    exported.execute("INSERT INTO \"MiXeD ids\" DEFAULT VALUES", [])?;
    assert_eq!(exported.last_insert_rowid(), 22);
    Ok(())
}

#[cfg(feature = "cluster")]
#[tokio::test]
async fn occupied_archive_rejects_the_import_before_publishing_on_a_new_disk() -> anyhow::Result<()>
{
    let files = tempdir()?;
    let input = files.path().join("stock.sqlite");
    Stock::open(&input)?.execute_batch(
        "CREATE TABLE reports(id INTEGER PRIMARY KEY); INSERT INTO reports VALUES(42)",
    )?;
    let archive = Database::new(
        std::sync::Arc::new(object_store::memory::InMemory::new()),
        "archive".into(),
        KEY,
    );
    let first = crate::cluster::Cluster::import_sqlite_archive(
        &archive,
        None,
        &files.path().join("first"),
        &input,
        &[1; 32],
    )
    .await?;
    let other = files.path().join("other");
    let rejected =
        crate::cluster::Cluster::import_sqlite_archive(&archive, None, &other, &input, &[2; 32])
            .await;
    assert!(rejected.is_err());
    let disk = Database::open_native_local(other.join("data"), KEY).await?;
    assert_eq!(disk.receipt_at(1).await?, None);
    let restored = archive
        .restore_native_local(&files.path().join("restored"))
        .await?;
    assert_eq!(restored.receipt_at(1).await?, Some(first));
    Ok(())
}
