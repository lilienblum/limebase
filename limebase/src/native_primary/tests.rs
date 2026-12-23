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
