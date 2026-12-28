use super::*;
use crate::tests::test_key;
use std::process::Command;
use tempfile::tempdir;

#[test]
fn native_writes_survive_replacement_of_the_opening_runtime() -> anyhow::Result<()> {
    let key = test_key();
    let dir = tempdir()?;
    let first = tokio::runtime::Builder::new_current_thread().build()?;
    let db = first.block_on(async {
        let db = Database::open(dir.path(), key).await?;
        db.execute("CREATE TABLE ledger(id INTEGER PRIMARY KEY)", ())
            .await?;
        Ok::<_, crate::Error>(db)
    })?;
    drop(first);

    let second = tokio::runtime::Builder::new_current_thread().build()?;
    second.block_on(async {
        let receipt = db.execute("INSERT INTO ledger VALUES (7)", ()).await?;
        assert_eq!(receipt.revision, 2);
        assert_eq!(ledger(&db).await?, [7]);
        Ok(())
    })
}

#[tokio::test]
async fn native_root_opens_beside_named_catalogs_but_rejects_unknown_directories()
-> anyhow::Result<()> {
    let key = test_key();
    let root = tempdir()?;
    for catalog in ["sql", "kv"] {
        std::fs::create_dir_all(root.path().join(catalog).join("shop"))?;
    }
    let db = Database::open(root.path(), key).await?;
    drop(db);
    std::fs::create_dir(root.path().join("unexpected"))?;
    assert!(Database::open(root.path(), key).await.is_err());
    Ok(())
}

#[tokio::test]
async fn backup_staging_is_only_reclaimed_by_its_authenticated_owner() -> anyhow::Result<()> {
    let key = test_key();
    let directory = tempdir()?;
    let scratch = directory.path().join(".limebase-native-backup");
    std::fs::create_dir(&scratch)?;
    let file = scratch.join("in-use");
    std::fs::write(&file, b"preserve")?;
    assert!(Database::open(directory.path(), key).await.is_err());
    assert_eq!(std::fs::read(&file)?, b"preserve");
    std::fs::remove_file(&file)?;
    std::fs::remove_dir(&scratch)?;
    drop(Database::open(directory.path(), key).await?);
    std::fs::create_dir(&scratch)?;
    std::fs::write(&file, b"abandoned")?;
    let mut wrong = key;
    wrong[0] ^= 0xff;
    assert!(Database::open(directory.path(), wrong).await.is_err());
    assert!(file.exists());
    drop(Database::open(directory.path(), key).await?);
    assert!(!scratch.exists());
    Ok(())
}

#[tokio::test]
async fn parked_concurrent_writer_pins_its_snapshot_without_delaying_other_commits()
-> anyhow::Result<()> {
    let key = test_key();
    let dir = tempdir()?;
    let db = Database::open(dir.path(), key).await?;
    db.execute("CREATE TABLE ledger(id INTEGER PRIMARY KEY)", ())
        .await?;
    let parked = db.begin_concurrent().await?;
    let active = db.begin_concurrent().await?;
    active.execute("INSERT INTO ledger VALUES(9)", ()).await?;
    let committed =
        tokio::time::timeout(std::time::Duration::from_secs(2), active.commit()).await??;
    assert_eq!(db.receipt_at(committed.revision).await?, Some(committed));
    // This transaction had not issued any user SQL before the other writer committed.
    let mut old = parked.query("SELECT id FROM ledger", ()).await?;
    assert!(old.next().await?.is_none());
    drop(old);
    parked.rollback().await?;
    assert_eq!(ledger(&db).await?, [9]);
    Ok(())
}

#[tokio::test]
async fn kv_live_reads_evaluate_expiry_after_snapshot_admission() -> anyhow::Result<()> {
    let key = test_key();
    let dir = tempdir()?;
    let db = Database::open(dir.path(), key).await?;
    let kv = crate::Kv::new(db.clone(), Arc::default());
    let expires = crate::kv::now_ms()? + 100;
    let mut write = kv.begin_write_at(0).await?;
    write.set_until("session", vec![1], Some(expires)).await?;
    write.commit().await?;

    let gate = db.native_primary.as_ref().unwrap().state.write().await;
    let mut read = Box::pin(kv.get("session"));
    let mut snapshot = Box::pin(kv.snapshot());
    assert!(futures_util::poll!(&mut read).is_pending());
    assert!(futures_util::poll!(&mut snapshot).is_pending());
    let remaining = (expires - crate::kv::now_ms()?).max(0) as u64;
    tokio::time::sleep(Duration::from_millis(remaining + 1)).await;
    drop(gate);
    let (value, pinned) = tokio::join!(read, snapshot);
    assert_eq!(value?, None);
    assert_eq!(pinned?.get("session").await?, None);
    assert_eq!(kv.get_at("session", expires - 1).await?, Some(vec![1]));
    Ok(())
}

#[tokio::test]
async fn canceling_a_waiting_admission_leaves_checkpoint_and_writes_available() -> anyhow::Result<()>
{
    let key = test_key();
    let dir = tempdir()?;
    let db = Database::open(dir.path(), key).await?;
    db.execute("CREATE TABLE ledger(id INTEGER PRIMARY KEY)", ())
        .await?;
    let primary = db.native_primary.as_ref().unwrap();
    let gate = primary.state.write().await;
    let mut waiting = Box::pin(db.begin_concurrent());
    assert!(futures_util::poll!(&mut waiting).is_pending());
    assert!(primary.checkpoint().await?);
    drop(waiting);
    drop(gate);
    let committed = db.execute("INSERT INTO ledger VALUES(1)", ()).await?;
    assert_eq!(db.receipt_at(committed.revision).await?, Some(committed));
    Ok(())
}

#[tokio::test]
async fn admission_queued_behind_ddl_and_checkpoint_pins_the_new_schema() -> anyhow::Result<()> {
    let key = test_key();
    let dir = tempdir()?;
    let db = Database::open(dir.path(), key).await?;
    db.execute("CREATE TABLE ledger(id INTEGER PRIMARY KEY)", ())
        .await?;
    db.execute("INSERT INTO ledger VALUES(7)", ()).await?;
    // Warm the pooled reader and its schema pin before changing the catalog.
    assert_eq!(ledger(&db).await?, [7]);
    let ddl = db.begin().await?;
    ddl.execute(
        "ALTER TABLE ledger ADD COLUMN label TEXT DEFAULT 'published'",
        (),
    )
    .await?;
    let primary = db.native_primary.as_ref().unwrap();
    let hold = primary.state.read().await;
    let commit = tokio::spawn(async move { ddl.commit().await });
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        while primary.state.try_read().is_ok() {
            tokio::task::yield_now().await;
        }
    })
    .await?;
    // Register a checkpoint behind the DDL, then an admission behind both.
    let mut checkpoint = Box::pin(primary.state.write());
    assert!(futures_util::poll!(&mut checkpoint).is_pending());
    let mut waiting = Box::pin(db.begin_concurrent());
    assert!(futures_util::poll!(&mut waiting).is_pending());
    let mut reader = Box::pin(db.query("SELECT label FROM ledger WHERE id = 7", ()));
    assert!(futures_util::poll!(&mut reader).is_pending());
    drop(hold);
    let checkpoint = checkpoint.await;
    let receipt = commit.await??;
    assert_eq!(checkpoint.head, Some(receipt));
    assert!(primary.checkpoint().await?);
    drop(checkpoint);
    let admitted = waiting.await?;
    assert_eq!(admitted.parent, Some(receipt));
    let mut rows = admitted
        .query("SELECT label FROM ledger WHERE id = 7", ())
        .await?;
    assert_eq!(rows.next().await?.unwrap().get::<String>(0)?, "published");
    drop(rows);
    admitted.rollback().await?;
    let mut rows = reader.await?;
    assert_eq!(rows.next().await?.unwrap().get::<String>(0)?, "published");
    assert!(rows.next().await?.is_none());
    Ok(())
}

async fn ledger(db: &Database) -> Result<Vec<i64>> {
    let mut cursor = db.query("SELECT id FROM ledger ORDER BY id", ()).await?;
    let mut ids = Vec::new();
    while let Some(row) = cursor.next().await? {
        ids.push(row.get(0)?);
    }
    Ok(ids)
}

#[tokio::test]
async fn native_commits_preserve_receipts_and_pin_readers() -> anyhow::Result<()> {
    let key = test_key();
    let dir = tempdir()?;
    let db = Database::open(dir.path(), key).await?;
    assert!(Database::open(dir.path(), key).await.is_err());
    let ddl = db
        .execute("CREATE TABLE ledger(id INTEGER PRIMARY KEY)", ())
        .await?;
    let old = db.query("SELECT count(*) FROM ledger", ()).await?;
    let left = db.begin_concurrent().await?;
    let right = db.begin_concurrent().await?;
    left.execute("INSERT INTO ledger VALUES (11)", ()).await?;
    right.execute("INSERT INTO ledger VALUES (22)", ()).await?;
    let bad = db.begin_concurrent().await?;
    assert!(bad.execute("COMMIT", ()).await.is_err());
    assert!(bad.execute("PRAGMA synchronous=OFF", ()).await.is_err());
    bad.rollback().await?;
    let (left, right) = tokio::join!(left.commit(), right.commit());
    let receipts = [ddl, left?, right?];
    let mut old = old;
    assert_eq!(old.next().await?.unwrap().get::<i64>(0)?, 0);
    drop(old);
    assert_eq!(ledger(&db).await?, [11, 22]);
    for r in receipts {
        assert_eq!(db.receipt_at(r.revision).await?, Some(r));
    }
    assert!(
        db.query("INSERT INTO ledger VALUES (77) RETURNING id", ())
            .await
            .is_err()
    );
    drop(db);
    let db = Database::open(dir.path(), key).await?;
    assert_eq!(ledger(&db).await?, [11, 22]);
    for r in receipts {
        assert_eq!(db.receipt_at(r.revision).await?, Some(r));
    }
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn inherited_descriptor_does_not_keep_a_closed_primary_locked() -> anyhow::Result<()> {
    let dir = tempdir()?;
    let key = test_key();
    let db = Database::open(dir.path(), key).await?;
    // dup and fork retain the same open file description.
    let inherited = db.native_primary.as_ref().unwrap()._lock.0.try_clone()?;
    let active = db.clone();
    drop(db);
    assert!(Database::open(dir.path(), key).await.is_err());
    drop(active);
    let reopened = Database::open(dir.path(), key).await?;
    drop(inherited);
    assert!(Database::open(dir.path(), key).await.is_err());
    drop(reopened);
    Ok(())
}

const CHILD_DIR: &str = "LIMEBASE_NATIVE_CRASH_TEST_DIR";
const CHILD_KEY: &str = "LIMEBASE_NATIVE_CRASH_TEST_KEY";

fn key_from_hex(encoded: &str) -> anyhow::Result<[u8; 32]> {
    let bytes = hex::decode(encoded)?;
    bytes
        .try_into()
        .map_err(|_| anyhow::anyhow!("test key must be 32 bytes"))
}

#[tokio::test]
async fn native_process_crash_keeps_success_and_excludes_open_transaction() -> anyhow::Result<()> {
    if let Some(path) = std::env::var_os(CHILD_DIR) {
        let key = key_from_hex(&std::env::var(CHILD_KEY)?)?;
        let db = Database::open(&path, key).await?;
        db.execute("CREATE TABLE ledger(id INTEGER PRIMARY KEY)", ())
            .await?;
        let receipt = db.execute("INSERT INTO ledger VALUES (99)", ()).await?;
        let pending = db.begin_concurrent().await?;
        pending
            .execute("INSERT INTO ledger VALUES (33)", ())
            .await?;
        println!("acknowledged {} {}", receipt.revision, receipt.id);
        // Bypass all Rust destructors, Turso close hooks, and Tokio shutdown.
        std::process::exit(71);
    }
    let key = test_key();
    let dir = tempdir()?;
    let out = Command::new(std::env::current_exe()?)
        .args(["--exact","native_primary::tests::native_process_crash_keeps_success_and_excludes_open_transaction","--nocapture"])
        .env(CHILD_DIR, dir.path())
        .env(CHILD_KEY, hex::encode(key))
        .output()?;
    anyhow::ensure!(
        out.status.code() == Some(71),
        "child failed: {} {}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8(out.stdout)?;
    let mut fields = stdout
        .lines()
        .find_map(|s| s.strip_prefix("acknowledged "))
        .ok_or_else(|| anyhow::anyhow!("no receipt"))?
        .split_whitespace();
    let receipt = Receipt {
        revision: fields.next().unwrap().parse()?,
        id: fields.next().unwrap().parse()?,
    };
    let db = Database::open(dir.path(), key).await?;
    assert_eq!(db.receipt_at(receipt.revision).await?, Some(receipt));
    assert_eq!(db.receipt_at(receipt.revision + 1).await?, None);
    assert_eq!(ledger(&db).await?, [99]);
    Ok(())
}

#[tokio::test]
async fn journal_and_native_openers_cannot_claim_the_same_directory() -> anyhow::Result<()> {
    let key = test_key();
    let dir = tempdir()?;
    let journal = Database::new_local(
        Arc::new(crate::open_local_store(dir.path())?),
        Default::default(),
        key,
    );
    let (journal, native) = tokio::join!(
        journal.execute("CREATE TABLE orders(id)", ()),
        Database::open(dir.path(), key)
    );
    assert_ne!(journal.is_ok(), native.is_ok());
    if let Ok(native) = native {
        native.execute("CREATE TABLE ledger(id)", ()).await?;
        let journal = Database::new_local(
            Arc::new(crate::open_local_store(dir.path())?),
            Default::default(),
            key,
        );
        assert!(journal.execute("CREATE TABLE wrong(id)", ()).await.is_err());
    }
    Ok(())
}

async fn open_engine_file(dir: &Path, key: [u8; 32]) -> anyhow::Result<turso::Database> {
    Ok(Builder::new_local(dir.join("main.db").to_str().unwrap())
        .experimental_encryption(true)
        .with_encryption(EncryptionOpts {
            cipher: "aes256gcm".into(),
            hexkey: hex::encode(key),
        })
        .build()
        .await?)
}

#[tokio::test]
async fn interrupted_native_initialization_can_resume() -> anyhow::Result<()> {
    let key = test_key();
    let dir = tempdir()?;
    // The native owner is always durable before the first engine write.
    let store = Database::new_local(
        Arc::new(crate::open_local_store(dir.path())?),
        Default::default(),
        key,
    );
    store.claim_owner(NATIVE_OWNER).await?;
    {
        let engine = open_engine_file(dir.path(), key).await?;
        let conn = engine.connect()?;
        pragma(&conn, "PRAGMA journal_mode=mvcc").await?;
    }
    let db = Database::open(dir.path(), key).await?;
    let first = db.execute("CREATE TABLE ledger(id)", ()).await?;
    assert_eq!(first.revision, 1);
    drop(db);
    let reopened = Database::open(dir.path(), key).await?;
    assert_eq!(reopened.receipt_at(1).await?, Some(first));
    Ok(())
}

#[tokio::test]
async fn rejected_existing_schema_keeps_its_journal_mode() -> anyhow::Result<()> {
    let key = test_key();
    let dir = tempdir()?;
    {
        let engine = open_engine_file(dir.path(), key).await?;
        let conn = engine.connect()?;
        pragma(&conn, "PRAGMA journal_mode=wal").await?;
        conn.execute("CREATE TABLE existing(data)", ()).await?;
    }
    assert!(Database::open(dir.path(), key).await.is_err());
    let engine = open_engine_file(dir.path(), key).await?;
    let conn = engine.connect()?;
    let mode = conn
        .query("PRAGMA journal_mode", ())
        .await?
        .next()
        .await?
        .unwrap()
        .get::<String>(0)?;
    assert_eq!(mode.to_ascii_lowercase(), "wal");
    assert!(
        conn.query("SELECT data FROM existing", ())
            .await?
            .next()
            .await?
            .is_none()
    );
    Ok(())
}

#[tokio::test]
async fn failed_group_flush_hides_writes_until_recovery() -> anyhow::Result<()> {
    let key = test_key();
    let dir = tempdir()?;
    let db = Database::open(dir.path(), key).await?;
    let seed = db
        .execute("CREATE TABLE ledger(id INTEGER PRIMARY KEY)", ())
        .await?;
    let mut old = db.query("SELECT id FROM ledger", ()).await?;
    let left = db.begin_concurrent().await?;
    let right = db.begin_concurrent().await?;
    left.execute("INSERT INTO ledger VALUES (10)", ()).await?;
    right.execute("INSERT INTO ledger VALUES (20)", ()).await?;
    let ids = [left.receipt().id, right.receipt().id];
    db.native_primary
        .as_ref()
        .unwrap()
        .fail_next_group_flush
        .store(true, Ordering::Release);
    let (left, right) = tokio::join!(biased; left.commit(), right.commit());
    let mut attempted = vec![];
    for (slot, result) in [left, right].into_iter().enumerate() {
        let Error::OutcomeUnknown { receipt, .. } = result.unwrap_err() else {
            anyhow::bail!("failed flush must report the attempted receipt");
        };
        assert_eq!(receipt.revision, seed.revision + slot as u64 + 1);
        assert_eq!(receipt.id, ids[slot]);
        attempted.push(receipt);
    }
    assert!(old.next().await?.is_none());
    assert_eq!(db.native_primary.as_ref().unwrap().readers.len(), 1);
    assert!(db.begin_concurrent().await.is_err());
    assert!(db.query("SELECT id FROM ledger", ()).await.is_err());
    assert!(db.receipt_at(seed.revision).await.is_err());
    drop((old, db));
    let reopened = Database::open(dir.path(), key).await?;
    assert_eq!(reopened.receipt_at(seed.revision).await?, Some(seed));
    let rows = ledger(&reopened).await?;
    assert_eq!(rows, [10, 20][..rows.len()]);
    for (index, receipt) in attempted.iter().enumerate() {
        assert_eq!(
            reopened.receipt_at(receipt.revision).await?,
            (index < rows.len()).then_some(*receipt)
        );
    }
    let next = reopened
        .execute("INSERT INTO ledger VALUES(30)", ())
        .await?;
    assert_eq!(next.revision, seed.revision + rows.len() as u64 + 1);
    Ok(())
}

#[tokio::test]
async fn native_sql_sessions_repair_deferred_constraints_and_reject_unsafe_sql()
-> anyhow::Result<()> {
    use crate::sql::{Engine, Session};
    use libsql_hrana::proto::Stmt;

    let key = test_key();
    let dir = tempdir()?;
    let db = Database::open(dir.path(), key).await?;
    let engine = Engine::new(db.clone());
    let stmt = |text: &str| Stmt::new(text, true);
    let mut writer = Session::default();
    let mut reader = Session::default();
    for text in [
        "CREATE TABLE ledger(id INTEGER PRIMARY KEY)",
        "CREATE TABLE child(id REFERENCES ledger(id) DEFERRABLE INITIALLY DEFERRED)",
        "PRAGMA foreign_keys=ON",
        "BEGIN",
        "INSERT INTO child VALUES(17)",
    ] {
        writer.execute(&engine, stmt(text)).await?;
    }
    writer.take_committed_receipt();
    let err = writer.execute(&engine, stmt("COMMIT")).await.unwrap_err();
    assert!(
        err.to_string().contains("FOREIGN KEY constraint failed"),
        "{err}"
    );
    assert!(!writer.autocommit());
    assert_eq!(writer.take_committed_receipt(), None);
    assert!(
        reader
            .execute(&engine, stmt("SELECT id FROM child"))
            .await?
            .rows
            .is_empty()
    );
    writer
        .execute(&engine, stmt("INSERT INTO ledger VALUES(17)"))
        .await?;
    writer.execute(&engine, stmt("COMMIT")).await?;
    let receipt = writer.take_committed_receipt().unwrap();
    assert_eq!(receipt.revision, 3);
    assert_eq!(db.receipt_at(3).await?, Some(receipt));
    assert_eq!(
        reader
            .execute(&engine, stmt("SELECT id FROM child"))
            .await?
            .rows
            .len(),
        1
    );

    for text in [
        "PRAGMA synchronous=OFF",
        "PRAGMA journal_mode=wal",
        "VACUUM INTO ':memory:'",
        "DELETE FROM main.__turso_internal_mvcc_meta",
        "INSERT INTO ledger VALUES(23); COMMIT",
    ] {
        assert!(writer.execute(&engine, stmt(text)).await.is_err(), "{text}");
        assert!(writer.take_committed_receipt().is_none());
    }
    assert_eq!(db.receipt_at(4).await?, None);
    let primary = db.native_primary.as_ref().unwrap();
    let snapshot = primary.begin(&db, Begin::Read, false).await?;
    let setting = snapshot
        .connection
        .query("PRAGMA query_only", ())
        .await?
        .next()
        .await?
        .unwrap()
        .get::<i64>(0)?;
    assert_eq!(setting, 1);
    assert!(
        snapshot
            .connection
            .execute("INSERT INTO ledger VALUES(23)", ())
            .await
            .is_err()
    );
    assert_eq!(ledger(&db).await?, [17]);
    Ok(())
}

#[tokio::test]
async fn rejected_native_write_conflict_leaves_the_primary_available() -> anyhow::Result<()> {
    let key = test_key();
    let dir = tempdir()?;
    let db = Database::open(dir.path(), key).await?;
    db.execute("CREATE TABLE ledger(id INTEGER PRIMARY KEY)", ())
        .await?;
    let first = db.begin_concurrent().await?;
    let second = db.begin_concurrent().await?;
    first.execute("INSERT INTO ledger VALUES(1)", ()).await?;
    second.execute("INSERT INTO ledger VALUES(1)", ()).await?;
    let winner = first.commit().await?;
    let loser = second.commit().await.unwrap_err();
    assert_eq!(
        crate::sql::hrana::sql_error(loser.into()).code,
        "SQLITE_BUSY"
    );
    let next = db.execute("INSERT INTO ledger VALUES(2)", ()).await?;
    assert_eq!(next.revision, winner.revision + 1);
    assert_eq!(ledger(&db).await?, [1, 2]);
    Ok(())
}

#[tokio::test]
async fn completed_reads_release_snapshots_but_incomplete_reads_discard_the_connection()
-> anyhow::Result<()> {
    let key = test_key();
    let dir = tempdir()?;
    let db = Database::open(dir.path(), key).await?;
    let primary = db.native_primary.as_ref().unwrap();
    let pool = &primary.readers;
    db.execute("CREATE TABLE ledger(id INTEGER PRIMARY KEY)", ())
        .await?;
    db.execute("INSERT INTO ledger VALUES (1), (2)", ()).await?;
    assert_eq!(ledger(&db).await?, [1, 2]);
    assert_eq!(pool.len(), 1);
    let mut pinned = db.query("SELECT id FROM ledger ORDER BY id", ()).await?;
    assert_eq!(pool.len(), 0);
    assert_eq!(pinned.next().await?.unwrap().get::<i64>(0)?, 1);
    db.execute("INSERT INTO ledger VALUES (3)", ()).await?;
    assert_eq!(ledger(&db).await?, [1, 2, 3]);
    assert_eq!(pinned.next().await?.unwrap().get::<i64>(0)?, 2);
    assert!(pinned.next().await?.is_none());
    assert!(pinned.next().await?.is_none());
    assert_eq!(pinned.columns()[0].name(), "id");
    assert_eq!(pool.len(), 2);
    drop(db.query("SELECT id FROM ledger", ()).await?);
    assert_eq!(pool.len(), 1);
    assert!(db.query("SELECT missing FROM ledger", ()).await.is_err());
    assert_eq!(pool.len(), 0);
    let mut cursors = Vec::new();
    for _ in 0..read_pool::MAX_IDLE + 2 {
        cursors.push(db.query("SELECT id FROM ledger", ()).await?);
    }
    for mut cursor in cursors {
        while cursor.next().await?.is_some() {}
    }
    assert_eq!(pool.len(), read_pool::MAX_IDLE);
    drop(db);
    drop(Database::open(dir.path(), key).await?);
    Ok(())
}

#[tokio::test]
async fn session_settings_and_explicit_transactions_stay_private() -> anyhow::Result<()> {
    use crate::sql::{Engine, Session};
    use libsql_hrana::proto::{Stmt, Value};
    let key = test_key();
    let dir = tempdir()?;
    let db = Database::open(dir.path(), key).await?;
    let engine = Engine::new(db.clone());
    let mut first = Session::default();
    let mut other = Session::default();
    let q = |sql| Stmt::new(sql, true);
    let pool = &db.native_primary.as_ref().unwrap().readers;
    first.execute(&engine, q("SELECT 1")).await?;
    assert_eq!(pool.len(), 1);
    other.execute(&engine, q("PRAGMA foreign_keys=ON")).await?;
    other.execute(&engine, q("SELECT 2")).await?;
    assert_eq!(pool.len(), 1);
    let fk = first.execute(&engine, q("PRAGMA foreign_keys")).await?;
    assert!(matches!(fk.rows[0].values[0], Value::Integer { value: 0 }));
    assert_eq!(pool.len(), 0);
    first.execute(&engine, q("SELECT 1")).await?;
    first
        .execute(&engine, q("BEGIN TRANSACTION READONLY"))
        .await?;
    assert_eq!(pool.len(), 0);
    first.execute(&engine, q("SELECT 1")).await?;
    first.execute(&engine, q("ROLLBACK")).await?;
    assert_eq!(pool.len(), 0);
    Ok(())
}

#[tokio::test]
async fn final_commit_notification_releases_the_writer_for_immediate_reopen() -> anyhow::Result<()>
{
    use std::task::{Context, Wake, Waker};

    struct OnReply(PathBuf, mpsc::Sender<std::io::Result<()>>);
    impl Wake for OnReply {
        fn wake(self: Arc<Self>) {
            // Probe the writer lock synchronously, at the instant of acknowledgment.
            let result = OpenOptions::new()
                .read(true)
                .write(true)
                .open(&self.0)
                .and_then(|lock| lock.try_lock().map_err(std::io::Error::from));
            let _ = self.1.try_send(result);
        }
    }

    let key = test_key();
    let directory = tempdir()?;
    let db = Database::open(directory.path(), key).await?;
    let tx = db.begin().await?;
    tx.execute("CREATE TABLE ledger(id INTEGER PRIMARY KEY)", ())
        .await?;
    let primary = db.native_primary.as_ref().unwrap();
    let (observed, mut at_reply) = mpsc::channel(1);
    let (done, mut response) = oneshot::channel();
    let waker = Waker::from(Arc::new(OnReply(
        directory.path().join(".limebase-native.lock"),
        observed,
    )));
    assert!(
        std::pin::Pin::new(&mut response)
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    primary
        .commit_sender()?
        .try_send(Request {
            db: tx.db,
            #[cfg(feature = "ha")]
            pending: None,
            conn: tx.connection,
            id: tx.receipt.id,
            revision: Arc::new(AtomicU64::new(0)),
            done,
        })
        .expect("empty commit queue");
    drop(db);
    tokio::time::timeout(Duration::from_secs(5), at_reply.recv())
        .await?
        .expect("commit notification channel closed")?;
    let receipt = response.await??;
    let reopened = Database::open(directory.path(), key).await?;
    assert_eq!(reopened.receipt_at(receipt.revision).await?, Some(receipt));
    Ok(())
}

#[tokio::test]
async fn repeated_selects_rebind_parameters_and_follow_schema_changes() -> anyhow::Result<()> {
    let dir = tempdir()?;
    let db = Database::open(dir.path(), test_key()).await?;
    db.execute("CREATE TABLE notes(id INTEGER PRIMARY KEY)", ())
        .await?;
    db.execute("INSERT INTO notes VALUES (1), (2)", ()).await?;
    let sql = "SELECT * FROM notes WHERE id=?";
    for id in [1_i64, 2, 1] {
        let mut rows = db.query(sql, [id]).await?;
        assert_eq!(rows.columns().len(), 1);
        assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, id);
        assert!(rows.next().await?.is_none());
    }

    db.execute("ALTER TABLE notes ADD COLUMN body TEXT", ())
        .await?;
    db.execute("UPDATE notes SET body='new' WHERE id=1", ())
        .await?;
    let mut rows = db.query(sql, [1]).await?;
    assert_eq!(rows.columns()[1].name(), "body");
    assert_eq!(rows.next().await?.unwrap().get::<String>(1)?, "new");
    assert!(rows.next().await?.is_none());
    db.execute("DROP TABLE notes", ()).await?;
    assert!(db.query(sql, [1]).await.is_err());
    Ok(())
}

#[tokio::test]
async fn cached_select_obeys_current_query_limits_and_exact_sql() -> anyhow::Result<()> {
    use crate::sql::{Engine, QueryError, QueryLimits, Session, proto::Stmt};

    let dir = tempdir()?;
    let db = Database::open(dir.path(), test_key()).await?;
    let sql = "SELECT zeroblob(128)";
    for _ in 0..2 {
        let mut rows = db.query(sql, ()).await?;
        assert!(rows.next().await?.is_some());
        assert!(rows.next().await?.is_none());
    }
    assert!(db.query(&format!("{sql}; COMMIT"), ()).await.is_err());

    // Invalid SQL discards its reader. Warm the replacement before changing limits.
    for _ in 0..2 {
        let mut rows = db.query(sql, ()).await?;
        while rows.next().await?.is_some() {}
    }
    let engine = Engine::new(db.clone().with_query_limits(QueryLimits {
        max_value_bytes: 64,
        ..Default::default()
    }));
    let err = Session::default()
        .execute(&engine, Stmt::new(sql, true))
        .await
        .unwrap_err();
    assert_eq!(err.downcast_ref(), Some(&QueryError::TooBig));

    Ok(())
}

#[cfg(feature = "cluster")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pinned_checkpoint_copy_allows_commits_but_rejects_rotation() -> anyhow::Result<()> {
    use object_store::memory::InMemory;
    let dir = tempdir()?;
    let key = test_key();
    let db = Database::open(dir.path().join("primary"), key).await?;
    db.execute("CREATE TABLE ledger(id INTEGER PRIMARY KEY)", ())
        .await?;
    let before = db.execute("INSERT INTO ledger VALUES(7)", ()).await?;
    let primary = db.native_primary.as_ref().unwrap();
    let archive = Database::new(Arc::new(InMemory::new()), "copy".into(), key);
    let (started, wait) = oneshot::channel();
    let (release, go) = oneshot::channel();
    *primary.pause_copy.lock().unwrap() = Some((started, go));
    let job = tokio::spawn({
        let db = db.clone();
        let archive = archive.clone();
        async move { db.backup(&archive).await }
    });
    tokio::time::timeout(Duration::from_secs(5), wait).await??;
    let base = std::fs::read(primary.directory().join("main.db"))?;
    let after = tokio::time::timeout(Duration::from_secs(5), async {
        db.execute("ALTER TABLE ledger ADD COLUMN note TEXT", ())
            .await?;
        db.execute("INSERT INTO ledger VALUES(9,'new')", ()).await
    })
    .await??;
    {
        let _barrier = primary.state.write().await;
        assert!(matches!(
            primary.checkpoint().await,
            Ok(false)
                | Err(Error::Sql(
                    turso::Error::Busy(_) | turso::Error::BusySnapshot(_)
                ))
        ));
    }
    assert_eq!(base, std::fs::read(primary.directory().join("main.db"))?);
    release.send(()).unwrap();
    assert_eq!(job.await??, Some(before));
    let old = archive.restore(&dir.path().join("before")).await?;
    assert_eq!(old.committed_head().await?, Some(before));
    assert_eq!(ledger(&old).await?, [7]);
    assert_eq!(db.backup(&archive).await?, Some(after));
    let updated = archive.restore(&dir.path().join("after")).await?;
    assert_eq!(updated.committed_head().await?, Some(after));
    assert_eq!(updated.receipt_at(before.revision).await?, Some(before));
    assert_eq!(ledger(&updated).await?, [7, 9]);
    Ok(())
}

#[cfg(feature = "cluster")]
#[tokio::test]
async fn cancelling_pinned_copy_releases_engine_and_primary_guards() -> anyhow::Result<()> {
    let dir = tempdir()?;
    let db = Database::open(dir.path().join("primary"), test_key()).await?;
    db.execute("CREATE TABLE ledger(id INTEGER PRIMARY KEY)", ())
        .await?;
    let primary = db.native_primary.as_ref().unwrap();
    let (started, wait) = oneshot::channel();
    let (_release, go) = oneshot::channel();
    *primary.pause_copy.lock().unwrap() = Some((started, go));
    let scratch = tempdir()?;
    let mut copy = Box::pin(primary.capture_for_backup(None, scratch.path()));
    tokio::select! {started=wait=>started?, result=&mut copy=>panic!("unexpected early completion: {:?}",result.err())}
    drop(copy);
    assert!(std::fs::read_dir(scratch.path())?.next().is_none());
    assert!(primary.checkpoint().await?);
    db.execute("INSERT INTO ledger VALUES(1)", ()).await?;
    assert!(
        primary
            .capture_for_backup(None, scratch.path())
            .await?
            .is_some()
    );
    Ok(())
}

#[cfg(feature = "cluster")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "stress test stages over 64 MiB of encrypted transaction data"]
async fn saturated_pinned_copy_completes_without_restarting() -> anyhow::Result<()> {
    use object_store::memory::InMemory;
    let dir = tempdir()?;
    let key = test_key();
    let db = Database::open(dir.path().join("primary"), key).await?;
    let archive = Database::new(Arc::new(InMemory::new()), "queue".into(), key);
    let first = db
        .execute("CREATE TABLE events(id INTEGER PRIMARY KEY, body BLOB)", ())
        .await?;
    assert_eq!(db.backup(&archive).await?, Some(first));
    let primary = db.native_primary.as_ref().unwrap();
    let (started, wait) = oneshot::channel();
    let (release, go) = oneshot::channel();
    *primary.pause_copy.lock().unwrap() = Some((started, go));
    let job = tokio::spawn({
        let db = db.clone();
        let archive = archive.clone();
        async move { db.backup_full(&archive).await }
    });
    tokio::time::timeout(Duration::from_secs(5), wait).await??;
    // Cross the automatic checkpoint interval too. The pin must keep
    // main.db unchanged while the log crosses the soft admission limit.
    let mut last = first;
    for i in 1..=128 {
        last = db
            .execute("INSERT INTO events VALUES(?,zeroblob(524288))", [i])
            .await?;
    }
    release.send(()).unwrap();
    assert_eq!(job.await??, Some(first));
    assert!(primary.state.read().await.copy_pressure.is_none());
    let original = archive.restore(&dir.path().join("old")).await?;
    assert_eq!(original.committed_head().await?, Some(first));
    assert_eq!(db.committed_head().await?, Some(last));
    assert_eq!(db.backup_full(&archive).await?, Some(last));
    let restored = archive.restore(&dir.path().join("new")).await?;
    assert_eq!(restored.committed_head().await?, Some(last));
    assert_eq!(restored.receipt_at(first.revision).await?, Some(first));
    assert_eq!(
        restored
            .query("SELECT sum(length(body)) FROM events", ())
            .await?
            .next()
            .await?
            .unwrap()
            .get::<i64>(0)?,
        64 * 1024 * 1024
    );
    Ok(())
}

#[cfg(feature = "cluster")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn prune_receipts_fences_an_uncertain_flush_until_reopen() -> anyhow::Result<()> {
    let dir = tempdir()?;
    let key = test_key();
    let path = dir.path().join("data");
    let db = Database::open(&path, key).await?;
    let archive = Database::new(
        Arc::new(object_store::memory::InMemory::new()),
        "archive".into(),
        key,
    );
    let first = db
        .execute("CREATE TABLE ledger(id INTEGER PRIMARY KEY)", ())
        .await?;
    let protected = db.execute("INSERT INTO ledger VALUES(1)", ()).await?;
    db.backup_full(&archive).await?;
    let head = db.execute("INSERT INTO ledger VALUES(2)", ()).await?;
    db.backup_full(&archive).await?;
    db.native_primary
        .as_ref()
        .unwrap()
        .fail_next_group_flush
        .store(true, Ordering::Release);
    let failure = db.prune_commit_receipts(&archive, true).await.unwrap_err();
    let Some(Error::OutcomeUnknown { receipt, .. }) = failure.downcast_ref::<Error>() else {
        anyhow::bail!("missing uncertain receipt: {failure}");
    };
    assert_eq!(receipt.revision, head.revision + 1);
    assert!(db.latest_receipt().await.is_err());
    assert!(db.backup(&archive).await.is_err());
    assert!(db.begin_concurrent().await.is_err());
    drop(db);
    let db = Database::open(&path, key).await?;
    assert_eq!(db.receipt_at(protected.revision).await?, Some(protected));
    // Both the maintenance receipt and the deletion survive, or neither does.
    if db.latest_receipt().await? == Some(*receipt) {
        assert!(matches!(
            db.receipt_at(1).await,
            Err(Error::ReceiptUnavailable(1))
        ));
    } else {
        assert_eq!(db.latest_receipt().await?, Some(head));
        assert_eq!(db.receipt_at(1).await?, Some(first));
    }
    let last = db.backup(&archive).await?;
    let recovered = archive.restore(&dir.path().join("recover")).await?;
    assert_eq!(recovered.latest_receipt().await?, last);
    assert_eq!(ledger(&recovered).await?, [1, 2]);
    Ok(())
}

#[cfg(feature = "cluster")]
#[tokio::test]
async fn checkpoint_drain_allows_inflight_commit_and_releases_admissions_on_cancel()
-> anyhow::Result<()> {
    let dir = tempdir()?;
    let key = test_key();
    let db = Database::open(dir.path().join("db"), key).await?;
    let archive = Database::new(
        Arc::new(object_store::memory::InMemory::new()),
        "jobs".into(),
        key,
    );
    db.execute("CREATE TABLE ledger(id INTEGER PRIMARY KEY)", ())
        .await?;
    db.backup_full(&archive).await?;
    let primary = db.native_primary.as_ref().unwrap();
    let tx = db.begin().await?;
    tx.execute("INSERT INTO ledger VALUES(1)", ()).await?;
    tokio::time::pause();
    let mut copy = Box::pin(db.backup_full(&archive));
    assert!(futures_util::poll!(&mut copy).is_pending());
    assert!(primary.state.read().await.draining.is_some());
    let mut queued = Box::pin(db.begin_concurrent());
    assert!(futures_util::poll!(&mut queued).is_pending());
    drop(copy);
    queued.await?.rollback().await?;
    let mut copy = Box::pin(db.backup_full(&archive));
    assert!(futures_util::poll!(&mut copy).is_pending());
    let last = tx.commit().await?;
    assert_eq!(copy.await?, Some(last));
    let read = db.begin_concurrent().await?;
    let busy = db.backup_full(&archive).await.unwrap_err();
    assert!(matches!(
        busy.downcast_ref::<Error>(),
        Some(Error::CheckpointBusy)
    ));
    read.rollback().await?;
    assert_eq!(db.backup_full(&archive).await?, Some(last));
    tokio::time::resume();
    let next = db.execute("INSERT INTO ledger VALUES(2)", ()).await?;
    assert_eq!(db.backup(&archive).await?, Some(next));
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn workflow_workers_fence_late_completion_after_process_crash() -> anyhow::Result<()> {
    const CHILD: &str = "LIMEBASE_TEST_CRASHED_JOB_DIR";
    const CHILD_KEY: &str = "LIMEBASE_TEST_CRASHED_JOB_KEY";
    // Logical times make expiry independent of CI scheduling. Each claim
    // increments a fencing token. Only its owner can commit the result.
    const CLAIM: &str = "UPDATE jobs SET lease=?1, attempt=attempt+1
        WHERE id=?2 AND done=0 AND lease<=?3";
    const FINISH: &str = "UPDATE jobs SET done=1 WHERE id=?1 AND attempt=?2 AND done=0";
    if let Some(path) = std::env::var_os(CHILD) {
        let key = hex::FromHex::from_hex(std::env::var(CHILD_KEY)?)?;
        let db = Database::open(path, key).await?;
        db.execute(
            "CREATE TABLE jobs(id INTEGER PRIMARY KEY, lease INT, attempt INT, done INT)",
            (),
        )
        .await?;
        db.execute(
            "CREATE TABLE results(job INTEGER PRIMARY KEY, token INT)",
            (),
        )
        .await?;
        let seed = db.begin().await?;
        for id in 1..=24_i64 {
            seed.execute("INSERT INTO jobs VALUES(?,0,0,0)", [id])
                .await?;
        }
        seed.commit().await?;
        db.execute(CLAIM, [10_i64, 1, 0]).await?;
        let pending = db.begin().await?;
        assert_eq!(pending.execute(FINISH, [1_i64, 1]).await?, 1);
        pending
            .execute("INSERT INTO results VALUES(1,1)", ())
            .await?;
        std::process::exit(73);
    }

    let root = tempdir()?;
    let key = test_key();
    let output = Command::new(std::env::current_exe()?)
        .args([
            "--exact",
            "native_primary::tests::workflow_workers_fence_late_completion_after_process_crash",
            "--nocapture",
        ])
        .env(CHILD, root.path())
        .env(CHILD_KEY, hex::encode(key))
        .output()?;
    anyhow::ensure!(
        output.status.code() == Some(73),
        "worker crash failed: {:?} {:?}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let db = Database::open(root.path(), key).await?;
    let early = db.begin().await?;
    assert_eq!(early.execute(CLAIM, [20_i64, 1, 9]).await?, 0);
    drop(early);
    let barrier = Arc::new(tokio::sync::Barrier::new(4));
    let mut workers = tokio::task::JoinSet::new();
    for _ in 0..4 {
        let db = db.clone();
        let barrier = barrier.clone();
        workers.spawn(async move {
            let mut wins = 0;
            let mut retries = 0;
            for id in 1..=24_i64 {
                let mut initial = true;
                loop {
                    let claim = db.begin_concurrent().await?;
                    let changed = claim.execute(CLAIM, [30, id, 10]).await;
                    if id == 1 && initial {
                        initial = false;
                        barrier.wait().await;
                    }
                    let attempt = async {
                        if changed? == 0 {
                            return crate::Result::Ok(false);
                        }
                        claim.commit().await?;
                        Ok(true)
                    }
                    .await;
                    match attempt {
                        Ok(false) => break,
                        Err(Error::Sql(e)) if crate::sql::is_write_conflict(&e) => {
                            retries += 1;
                            tokio::task::yield_now().await;
                            continue;
                        }
                        Err(e) => return Err(e),
                        Ok(true) => {}
                    }
                    let token = if id == 1 { 2 } else { 1 };
                    let finish = db.begin_concurrent().await?;
                    if id == 1 {
                        assert_eq!(finish.execute(FINISH, [1_i64, 1]).await?, 0);
                    }
                    assert_eq!(finish.execute(FINISH, [id, token]).await?, 1);
                    finish
                        .execute("INSERT INTO results VALUES(?,?)", [id, token])
                        .await?;
                    finish.commit().await?;
                    // Losing the response and retrying cannot execute completion twice.
                    let retry = db.begin_concurrent().await?;
                    assert_eq!(retry.execute(FINISH, [id, token]).await?, 0);
                    wins += 1;
                    break;
                }
            }
            crate::Result::Ok((wins, retries))
        });
    }
    let (mut wins, mut retries) = (0, 0);
    while let Some(result) =
        tokio::time::timeout(Duration::from_secs(30), workers.join_next()).await?
    {
        let (won, retried) = result??;
        wins += won;
        retries += retried;
    }
    assert_eq!(wins, 24);
    assert!(retries >= 3);
    let mut check = db.query("SELECT count(*),sum(attempt) FROM jobs JOIN results ON jobs.id=results.job AND attempt=token WHERE done=1", ()).await?;
    let row = check.next().await?.unwrap();
    assert_eq!((row.get::<i64>(0)?, row.get::<i64>(1)?), (24, 25));
    Ok(())
}

#[cfg(feature = "cluster")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn receipt_cleanup_retries_a_busy_reservation_without_replaying_a_commit()
-> anyhow::Result<()> {
    let root = tempdir()?;
    let key = test_key();
    let db = Database::open(root.path().join("db"), key).await?;
    let archive = Database::new(
        Arc::new(object_store::memory::InMemory::new()),
        "retry".into(),
        key,
    );
    db.execute("CREATE TABLE jobs(id INTEGER PRIMARY KEY)", ())
        .await?;
    let anchor = db.execute("INSERT INTO jobs VALUES(1)", ()).await?;
    db.backup_full(&archive).await?;
    db.execute("INSERT INTO jobs VALUES(2)", ()).await?;
    db.backup_full(&archive).await?;
    let held = db.begin().await?;
    held.execute("INSERT INTO jobs VALUES(3)", ()).await?;
    let cleanup = tokio::spawn({
        let db = db.clone();
        let archive = archive.clone();
        async move { db.prune_commit_receipts(&archive, true).await }
    });
    // First force a whole 20 ms admission window to time out. Observe
    // its gate closing rather than sleeping for an estimated duration.
    let primary = db.native_primary.as_ref().unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let gate = primary.state.read().await.draining.clone();
            if let Some(mut wait) = gate {
                assert!(wait.changed().await.is_err());
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await?;
    let write = held.commit().await?;
    let batch = cleanup.await??;
    assert_eq!(batch.count, 1);
    assert_eq!(batch.retained, Some(anchor));
    assert_eq!(batch.maintenance.unwrap().revision, write.revision + 1);
    assert_eq!(db.receipt_at(write.revision).await?, Some(write));
    assert_eq!(db.prune_commit_receipts(&archive, false).await?.count, 0);
    Ok(())
}

#[tokio::test]
async fn unversioned_and_future_primaries_are_untouched() -> anyhow::Result<()> {
    let key = test_key();
    for version in [None, Some(vec![0; 48]), Some(vec![255; 52])] {
        let dir = tempdir()?;
        let path = dir.path();
        if let Some(marker) = &version {
            std::fs::write(path.join("storage-owner"), marker)?;
        }
        std::fs::write(path.join("main.db"), b"existing primary")?;
        std::fs::write(path.join("main.db-log"), b"durable records")?;
        assert!(matches!(
            Database::open(path, key).await,
            Err(Error::Invalid(_))
        ));
        assert!(!path.join(".limebase-native.lock").exists());
        assert_eq!(std::fs::read(path.join("storage-owner")).ok(), version);
        assert_eq!(std::fs::read(path.join("main.db"))?, b"existing primary");
        assert_eq!(std::fs::read(path.join("main.db-log"))?, b"durable records");
    }
    Ok(())
}

#[cfg(feature = "ha")]
#[test]
fn raft_group_accepts_late_commits_without_waiting_or_exceeding_its_limit() {
    let (tx, mut rx) = mpsc::channel(RAFT_GROUP_SIZE);
    let mut group = raft_commit_group(vec![0], &mut rx, true);
    assert_eq!(group.next(), Some(0));
    for id in 1..=RAFT_GROUP_SIZE {
        tx.try_send(id).unwrap();
    }
    assert!(group.eq(1..RAFT_GROUP_SIZE));
    // The next group owns the overflow. Standalone commits never drain it.
    assert!(raft_commit_group(vec![0], &mut rx, false).eq([0]));
    assert_eq!(rx.try_recv().unwrap(), RAFT_GROUP_SIZE);
    assert!(raft_commit_group(vec![0], &mut rx, true).eq([0]));
}

#[cfg(feature = "cluster")]
#[tokio::test]
async fn installed_views_never_share_readers_or_recycle_incomplete_reads() -> anyhow::Result<()> {
    async fn view(dir: &Path, value: i64) -> anyhow::Result<(Database, Database)> {
        let source = Database::open(dir, test_key()).await?;
        source
            .execute("CREATE TABLE ledger(id INTEGER PRIMARY KEY)", ())
            .await?;
        let head = source
            .execute("INSERT INTO ledger VALUES (?)", [value])
            .await?;
        let mut reader = source.clone();
        let engine = reader.native_primary.take().unwrap().engine.clone();
        reader.native_reader = Some(Arc::new(crate::cluster::NativeRead::installed(
            engine,
            Some(head),
        )));
        reader.read_only = true;
        Ok((source, reader))
    }

    let first = tempdir()?;
    let second = tempdir()?;
    let (_source1, old) = view(first.path(), 11).await?;
    let (_source2, current) = view(second.path(), 22).await?;
    let previous = &old.native_reader.as_ref().unwrap().readers;
    let active = &current.native_reader.as_ref().unwrap().readers;
    assert_eq!(ledger(&old).await?, [11]);
    assert_eq!(previous.len(), 1);
    let mut pinned = old.query("SELECT id FROM ledger ORDER BY id", ()).await?;
    assert_eq!(previous.len(), 0);
    assert_eq!(ledger(&current).await?, [22]);
    assert_eq!(pinned.next().await?.unwrap().get::<i64>(0)?, 11);
    assert!(pinned.next().await?.is_none());
    assert_eq!(previous.len(), 1);
    assert_eq!(active.len(), 1);
    assert_eq!(ledger(&current).await?, [22]);
    drop(current.query("SELECT id FROM ledger", ()).await?);
    assert_eq!(active.len(), 0);
    assert_eq!(ledger(&current).await?, [22]);
    assert!(
        current
            .query("SELECT missing FROM ledger", ())
            .await
            .is_err()
    );
    assert_eq!(active.len(), 0);

    let tx = current.open_with_cache(None, true).await?;
    tx.finish_native_read(true).await?;
    let conn = active.take().unwrap();
    assert!(conn.is_autocommit()?);
    for (sql, expected) in [("PRAGMA query_only", 1), ("PRAGMA foreign_keys", 0)] {
        assert_eq!(
            conn.query(sql, ())
                .await?
                .next()
                .await?
                .unwrap()
                .get::<i64>(0)?,
            expected
        );
    }
    assert!(conn.execute("DELETE FROM ledger", ()).await.is_err());
    Ok(())
}
