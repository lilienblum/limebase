use super::*;
use object_store::memory::InMemory;

fn database(store: Arc<InMemory>) -> Database {
    Database::new(store, "mvcc-orders".into(), [0x68; 32]).with_paged_checkpoints()
}

async fn seed(db: &Database, blob: usize) -> Result<()> {
    let seed = db.begin().await?;
    seed.execute(
        "CREATE TABLE accounts(id INTEGER PRIMARY KEY, value INTEGER, payload BLOB)",
        (),
    )
    .await?;
    seed.execute(
        "INSERT INTO accounts VALUES (1, 0, zeroblob(?)), (2, 0, zeroblob(?))",
        [blob as i64; 2],
    )
    .await?;
    seed.commit().await?;
    Ok(())
}

async fn values(db: &Database) -> Result<Vec<i64>> {
    let tx = db.begin().await?;
    let mut rows = tx
        .query("SELECT value FROM accounts ORDER BY id", ())
        .await?;
    let mut values = vec![];
    while let Some(row) = rows.next().await? {
        values.push(row.get(0)?);
    }
    Ok(values)
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_writer_replays_its_inline_tail_and_discards_a_failed_publication() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let disk = Arc::new(crate::open_local_store(directory.path())?);
    let open =
        || Database::new_local(disk.clone(), "shop".into(), [91; 32]).with_paged_checkpoints();
    let db = open();
    let seed = db.begin().await?;
    seed.execute(
        "CREATE TABLE accounts(id INTEGER PRIMARY KEY, value INTEGER)",
        (),
    )
    .await?;
    seed.execute("INSERT INTO accounts VALUES (1,0),(2,0)", ())
        .await?;
    let marker = format!("private-order-{}", uuid::Uuid::new_v4()).repeat(4);
    seed.execute(
        "CREATE TABLE catalog AS SELECT zeroblob(524288) AS body, ? AS marker",
        [marker.as_str()],
    )
    .await?;
    seed.commit().await?;
    let base = db.record(1).await?.unwrap();
    let source = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            if let Some(source) = db.verified_local_checkpoint(&base)? {
                return Ok::<_, Error>(source);
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("local checkpoint verification must finish")?;
    let probe = directory.path().join("clone-probe");
    let supported = crate::native_file::clone_open(&source, &probe)?;
    if supported {
        std::fs::remove_file(probe)?;
    }
    let object = db.local_object(&base.path(&db.prefix))?.unwrap().path;
    let original = std::fs::read(&object)?;
    let abandoned = object.with_file_name(".limebase-writer#0");
    std::fs::write(&abandoned, b"interrupted private clone")?;
    let first = db.begin_concurrent().await?;
    assert_eq!(first.journal_image()?.native_main, supported);
    assert!(!abandoned.exists());
    assert_eq!(
        first.run("SELECT marker FROM catalog", ()).await?.rows()[0].get::<String>(0)?,
        marker
    );
    if supported {
        let encrypted = first.journal_image()?.bytes()?;
        // Bootstrap can allocate metadata pages before any user statement.
        // They must be in the output that prepares the first receipt as well.
        assert!(
            encrypted == first.concurrent.as_ref().unwrap().output.bytes()?,
            "published image omitted native bootstrap changes"
        );
        assert!(
            !encrypted
                .windows(marker.len())
                .any(|window| window == marker.as_bytes())
        );
    }
    assert!(first.execute("PRAGMA synchronous = OFF", ()).await.is_err());
    first
        .execute("UPDATE accounts SET value=11 WHERE id=1", ())
        .await?;
    let receipt = first.commit().await?;
    assert!(
        db.record(receipt.revision)
            .await?
            .unwrap()
            .inline_payload()
            .is_some()
    );

    // No reference keeps the first private engine alive. Start from the same
    // encrypted checkpoint again with revision 2 available only in the journal.
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while db.mvcc.lock().await.upgrade().is_some() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("completed generation must become idle");
    let second = db.begin_concurrent().await?;
    assert_eq!(second.journal_image()?.native_main, supported);
    let current = second
        .run("SELECT value FROM accounts WHERE id=1", ())
        .await?;
    assert_eq!(current.rows()[0].get::<i64>(0)?, 11);
    second
        .execute("UPDATE accounts SET value=99 WHERE id=2", ())
        .await?;
    let attempt = second.receipt();
    let segment = db
        .local_object(&db.record_path(attempt.revision))?
        .unwrap()
        .path;
    *db.publications.local_sync_probe.lock().unwrap() = Some(Arc::new(move |path, _| {
        if path == segment {
            return Err(std::io::Error::other("data barrier unavailable"));
        }
        Ok(())
    }));
    assert!(
        matches!(second.commit().await, Err(Error::OutcomeUnknown { receipt, .. }) if receipt == attempt)
    );
    assert_eq!(std::fs::read(object)?, original);
    let recovered = open();
    assert_eq!(recovered.receipt_at(receipt.revision).await?, Some(receipt));
    assert_eq!(recovered.receipt_at(attempt.revision).await?, None);
    assert_eq!(values(&recovered).await?, [11, 0]);
    let mut check = recovered.query("PRAGMA integrity_check", ()).await?;
    assert_eq!(check.next().await?.unwrap().get::<String>(0)?, "ok");
    assert!(check.next().await?.is_none());
    Ok(())
}

#[cfg(all(feature = "http", any(target_os = "linux", target_os = "macos")))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cached_sparse_writer_retires_after_verification_and_the_last_session() -> Result<()> {
    use crate::sql::{Engine, Session};
    use libsql_hrana::proto::Stmt;
    let dir = tempfile::tempdir()?;
    let disk = Arc::new(crate::open_local_store(dir.path())?);
    let open =
        || Database::new_local(disk.clone(), "cash".into(), [17; 32]).with_paged_checkpoints();
    let setup = open();
    let seed = setup.begin().await?;
    seed.execute(
        "CREATE TABLE accounts(id INTEGER PRIMARY KEY,value INTEGER)",
        (),
    )
    .await?;
    seed.execute("INSERT INTO accounts VALUES(1,0),(2,0)", ())
        .await?;
    seed.execute(
        "CREATE TABLE catalog AS SELECT zeroblob(524288) AS body",
        (),
    )
    .await?;
    seed.commit().await?;
    let engine = Engine::for_server(open());
    let mut first = Session::default();
    first
        .execute(&engine, Stmt::new("BEGIN CONCURRENT", false))
        .await
        .unwrap();
    let sparse = engine.db.mvcc.lock().await.clone();
    assert!(!sparse.upgrade().unwrap().image.native_main);
    let base = engine.db.record(1).await?.unwrap();
    let source = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            if let Some(file) = engine.db.verified_local_checkpoint(&base)? {
                return Ok::<_, Error>(file);
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("checkpoint must become eligible")?;
    let supported = crate::native_file::clone_open(&source, &dir.path().join("probe"))?;
    let mut joined = Session::default();
    joined
        .execute(&engine, Stmt::new("BEGIN CONCURRENT", false))
        .await
        .unwrap();
    assert!(engine.db.mvcc.lock().await.ptr_eq(&sparse));
    joined
        .execute(&engine, Stmt::new("ROLLBACK", false))
        .await
        .unwrap();
    first
        .execute(
            &engine,
            Stmt::new("UPDATE accounts SET value=8 WHERE id=1", false),
        )
        .await
        .unwrap();
    first
        .execute(&engine, Stmt::new("COMMIT", false))
        .await
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while sparse.upgrade().is_some() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("active sparse generation must be released once idle");
    let mut next = Session::default();
    next.execute(&engine, Stmt::new("BEGIN CONCURRENT", false))
        .await
        .unwrap();
    assert_eq!(
        engine
            .db
            .mvcc
            .lock()
            .await
            .upgrade()
            .unwrap()
            .image
            .native_main,
        supported
    );
    next.execute(&engine, Stmt::new("ROLLBACK", false))
        .await
        .unwrap();
    assert_eq!(values(&engine.db).await?, [8, 0]);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn medium_patches_share_the_local_journal_flush() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let disk = Arc::new(crate::open_local_store(temp.path())?);
    for local in [true, false] {
        let remote = Arc::new(InMemory::new());
        let open = || {
            if local {
                Database::new_local(disk.clone(), "orders".into(), [17; 32])
                    .with_paged_checkpoints()
            } else {
                database(remote.clone())
            }
        };
        let db = open();
        seed(&db, 0).await?;
        // Keep both updates small relative to the base so they produce patches.
        let base = db.begin().await?;
        base.execute(
            "CREATE TABLE catalog AS SELECT zeroblob(1048576) AS data",
            (),
        )
        .await?;
        base.commit().await?;
        for (id, size) in [(1, 72 * 1024), (2, 128 * 1024)] {
            let tx = db.begin_concurrent().await?;
            tx.execute(
                "UPDATE accounts SET payload=zeroblob(?) WHERE id=?",
                [size, id],
            )
            .await?;
            let receipt = tx.commit().await?;
            let record = db.record(receipt.revision).await?.unwrap();
            assert!(record.is_patch());
            assert!(record.payload_len_hint().unwrap() > crate::Record::OBJECT_INLINE_BYTES as u64);
            assert_eq!(
                record.inline_payload().is_some(),
                local && size == 72 * 1024
            );
            let recovered = open().begin().await?;
            let mut rows = recovered
                .query("SELECT length(payload) FROM accounts WHERE id=?", [id])
                .await?;
            assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, size);
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disjoint_writes_recover_in_order_on_both_image_types() -> Result<()> {
    for blob in [8, 128 * 1024] {
        let store = Arc::new(InMemory::new());
        let db = database(store.clone());
        seed(&db, blob).await?;
        let first = db.begin_concurrent().await?;
        let second = db.begin_concurrent().await?;
        first
            .execute("UPDATE accounts SET value = 20 WHERE id = 1", ())
            .await?;
        second
            .execute("UPDATE accounts SET value = 30 WHERE id = 2", ())
            .await?;
        assert_eq!(values(&database(store.clone())).await?, [0, 0]);
        assert_eq!(first.commit().await?.revision, 2);
        assert_eq!(values(&database(store.clone())).await?, [20, 0]);
        assert_eq!(second.commit().await?.revision, 3);
        let restarted = database(store);
        assert_eq!(values(&restarted).await?, [20, 30]);
        let third = restarted.begin_concurrent().await?;
        assert!(third.execute("COMMIT", ()).await.is_err());
        third
            .execute("UPDATE accounts SET value = value + 1", ())
            .await?;
        third.commit().await?;
        assert_eq!(values(&db).await?, [21, 31]);
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_writer_advances_recovery_index_without_sql_reads() -> Result<()> {
    use object_store::ObjectStore;
    use std::collections::BTreeSet;
    let store = Arc::new(InMemory::new());
    let db = database(store.clone()).with_read_cache_bytes(0);
    let seed = db.begin().await?;
    seed.execute(
        "CREATE TABLE accounts(id INTEGER PRIMARY KEY, value INTEGER)",
        (),
    )
    .await?;
    seed.execute("INSERT INTO accounts VALUES (1, 0), (2, 0)", ())
        .await?;
    seed.execute("CREATE TABLE padding(data BLOB)", ()).await?;
    seed.commit().await?;
    let pinned = db.begin_concurrent().await?;
    // The live writer creates a checkpoint with a separate signed range-index pack,
    // then a patch large enough to span several recovery-index groups.
    for mib in [9, 3] {
        let writer = db.begin_concurrent().await?;
        writer
            .execute(
                "INSERT INTO padding VALUES (zeroblob(?))",
                [mib * 1024 * 1024],
            )
            .await?;
        writer.commit().await?;
    }
    let mut packs = BTreeSet::new();
    for revision in 4..=65 {
        let writer = db.begin_concurrent().await?;
        writer
            .execute(
                "UPDATE accounts SET value=value+1 WHERE id=?",
                [1 + revision % 2],
            )
            .await?;
        let receipt = writer.commit().await?;
        assert_eq!(receipt.revision, revision as u64);
        if revision % 32 == 0 {
            db.wait_for_index_worker().await;
            let cold = database(store.clone());
            let bytes = cold
                .store
                .get(&cold.recovery_index_path())
                .await?
                .bytes()
                .await?;
            let indexed = crate::patch::RecoveryIndex::decode(bytes, &cold)?;
            assert_eq!(indexed.receipts().1, receipt);
            assert_eq!(indexed.receipts().0.revision, 2);
            let checkpoint = cold.record(2).await?.unwrap();
            assert!(!checkpoint.ranges.as_ref().unwrap().blocks.is_empty());
            let next: BTreeSet<_> = indexed.pack_digests().map(<[u8]>::to_vec).collect();
            if revision == 32 {
                assert_eq!(next.len(), 1);
            } else {
                // The accounts rows change again. Other groups still point at the original pack.
                assert_eq!(next.len(), 2);
                assert!(packs.is_subset(&next));
            }
            packs = next;
            assert_eq!(values(&cold).await?, [revision / 2 - 1, revision / 2 - 2]);
        }
    }
    drop(pinned);
    let cold = database(store.clone());
    assert_eq!(values(&cold).await?, [31, 31]);
    let tx = cold.begin().await?;
    let mut rows = tx
        .query("SELECT sum(length(data)) FROM padding", ())
        .await?;
    assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 12 * 1024 * 1024);
    // SQL still verifies canonical slots independently of the live writer's private cursor.
    store.put(&db.record_path(65), vec![0].into()).await?;
    assert!(matches!(db.begin().await, Err(Error::Invalid(_))));
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_recovery_index_refresh_preserves_confirmed_writes() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let store = Arc::new(object_store::local::LocalFileSystem::new_with_prefix(
        directory.path(),
    )?);
    let db = Database::new(store, "orders".into(), [5; 32]).with_paged_checkpoints();
    seed(&db, 8).await?;
    let pinned = db.begin_concurrent().await?;
    // A directory at the hint's path makes replacement fail while immutable slots remain writable.
    let obstacle = directory.path().join(db.recovery_index_path().as_ref());
    std::fs::create_dir(&obstacle)?;
    for revision in 2..=64 {
        let writer = db.begin_concurrent().await?;
        assert!(Arc::ptr_eq(
            writer.concurrent.as_ref().unwrap(),
            pinned.concurrent.as_ref().unwrap()
        ));
        writer
            .execute("UPDATE accounts SET value=value+1 WHERE id=1", ())
            .await?;
        let receipt = writer.commit().await?;
        assert_eq!(receipt.revision, revision);
        if revision == 32 {
            db.wait_for_index_worker().await;
            assert!(db.shared_recovery_index().await.is_none());
            std::fs::remove_dir(&obstacle)?;
        }
    }
    db.wait_for_index_worker().await;
    assert_eq!(db.shared_recovery_index().await.unwrap().revision(), 64);
    assert_eq!(values(&db).await?, [63, 0]);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn published_ranges_stay_bounded_while_an_old_snapshot_reads() -> Result<()> {
    let store = Arc::new(InMemory::new());
    let db = database(store.clone());
    let initial = db.begin().await?;
    initial
        .execute("CREATE TABLE blobs(id INTEGER PRIMARY KEY, v BLOB)", ())
        .await?;
    initial.execute("WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<16) INSERT INTO blobs SELECT i,zeroblob(65536) FROM n",()).await?;
    initial.commit().await?;
    let pinned = db.begin_concurrent().await?;
    for id in 1..=16_u8 {
        let writer = db.begin_concurrent().await?;
        writer
            .execute(
                "UPDATE blobs SET v=? WHERE id=?",
                turso::params![vec![id; 65536], i64::from(id)],
            )
            .await?;
        let receipt = writer.commit().await?;
        let record = db.record(receipt.revision).await?.unwrap();
        let crate::Payload::Patch(patch) = record.payload else {
            panic!("expected range patch")
        };
        assert!(
            patch.indices.len() as u64 * crate::patch::RANGE <= 128 * 1024,
            "commit {id} uploaded {} ranges",
            patch.indices.len()
        );
    }
    assert_eq!(
        pinned
            .query("SELECT count(*) FROM blobs WHERE v=zeroblob(65536)", ())
            .await?
            .next()
            .await?
            .unwrap()
            .get::<i64>(0)?,
        16
    );
    pinned.rollback().await?;
    let reader = database(store).begin().await?;
    let mut rows = reader
        .query("SELECT id,v FROM blobs ORDER BY id", ())
        .await?;
    for id in 1..=16_u8 {
        let row = rows.next().await?.unwrap();
        assert_eq!(row.get::<i64>(0)?, i64::from(id));
        assert_eq!(row.get::<Vec<u8>>(1)?, vec![id; 65536]);
    }
    Ok(())
}

#[tokio::test]
async fn checkpoint_cursor_resumes_after_native_wal_restart() -> Result<()> {
    let store = Arc::new(InMemory::new());
    let db = database(store.clone());
    seed(&db, 32).await?;
    let first = db.begin_concurrent().await?;
    let generation = first.concurrent.as_ref().unwrap().clone();
    first
        .execute("UPDATE accounts SET value=11 WHERE id=1", ())
        .await?;
    first.commit().await?;
    let before = generation
        .published
        .read()
        .await
        .as_ref()
        .unwrap()
        .wal
        .header
        .clone();
    // Force the reset that normally happens when the last WAL reader
    // releases its snapshot and the pager reuses the file.
    let checkpoint = generation.engine.connect()?;
    let mut result = checkpoint
        .query("PRAGMA wal_checkpoint(TRUNCATE)", ())
        .await?;
    assert_eq!(result.next().await?.unwrap().get::<i64>(0)?, 0);
    assert!(result.next().await?.is_none());
    drop(result);
    drop(checkpoint);
    let second = db.begin_concurrent().await?;
    second
        .execute("UPDATE accounts SET value=22 WHERE id=2", ())
        .await?;
    second.commit().await?;
    let after = generation
        .published
        .read()
        .await
        .as_ref()
        .unwrap()
        .wal
        .header
        .clone();
    assert_ne!(before, after);
    assert_eq!(values(&database(store)).await?, [11, 22]);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shared_writer_accepts_mixed_paging_handles() -> Result<()> {
    let db = Database::new(Arc::new(InMemory::new()), "mixed".into(), [2; 32]);
    let paged = db.clone().with_paged_checkpoints();
    seed(&paged, 512 * 1024).await?;
    let pin = db.begin_concurrent().await?;
    let upgraded = paged.clone().begin_concurrent().await?;
    upgraded
        .execute("UPDATE accounts SET value=10 WHERE id=1", ())
        .await?;
    let first = upgraded.commit().await?;
    assert!(db.record(first.revision).await?.unwrap().is_checkpoint());
    pin.execute("UPDATE accounts SET value=20 WHERE id=2", ())
        .await?;
    let last = pin.commit().await?;
    assert!(db.record(last.revision).await?.unwrap().is_checkpoint());
    assert_eq!(values(&db).await?, [10, 20]);
    Ok(())
}

#[tokio::test]
async fn insert_and_delete_autoincrement_rows() -> Result<()> {
    let db = database(Arc::new(InMemory::new()));
    db.execute(
        "CREATE TABLE t(id INTEGER PRIMARY KEY AUTOINCREMENT, val TEXT)",
        (),
    )
    .await?;
    let first = db.begin_concurrent().await?;
    first.execute("INSERT INTO t(val) VALUES ('a')", ()).await?;
    first
        .execute("INSERT INTO t(id, val) VALUES (41, 'b')", ())
        .await?;
    first.commit().await?;
    let second = db.begin_concurrent().await?;
    second.execute("DELETE FROM t", ()).await?;
    second.commit().await?;
    let third = db.begin_concurrent().await?;
    third.execute("INSERT INTO t(val) VALUES ('c')", ()).await?;
    third.commit().await?;
    let reader = db.begin().await?;
    assert_eq!(
        reader
            .query("SELECT id FROM t", ())
            .await?
            .next()
            .await?
            .unwrap()
            .get::<i64>(0)?,
        42
    );
    Ok(())
}

#[tokio::test]
async fn empty_write_leaves_the_next_transaction_usable() -> Result<()> {
    let db = database(Arc::new(InMemory::new()));
    seed(&db, 8).await?;
    let empty = db.begin_concurrent().await?;
    assert_eq!(
        empty
            .execute("UPDATE accounts SET value=10 WHERE id=3", ())
            .await?,
        0
    );
    empty.commit().await?;
    let tx = db.begin_concurrent().await?;
    tx.execute("UPDATE accounts SET value=5 WHERE id=1", ())
        .await?;
    tx.commit().await?;
    assert_eq!(values(&db).await?, [5, 0]);
    Ok(())
}

#[tokio::test]
async fn cancellation_after_engine_commit_discards_unpublished_rows() -> Result<()> {
    use object_store::throttle::{ThrottleConfig, ThrottledStore};
    use std::time::Duration;
    let store = Arc::new(ThrottledStore::new(
        InMemory::new(),
        ThrottleConfig::default(),
    ));
    let db = Database::new(store.clone(), "cancelled-mvcc".into(), [1; 32]);
    seed(&db, 8).await?;
    let first = db.begin_concurrent().await?;
    let other = db.begin_concurrent().await?;
    first
        .execute("UPDATE accounts SET value=99 WHERE id=1", ())
        .await?;
    store.config_mut(|cfg| cfg.wait_put_per_call = Duration::from_secs(60));
    assert!(
        tokio::time::timeout(Duration::from_millis(100), first.commit())
            .await
            .is_err()
    );
    store.config_mut(|cfg| cfg.wait_put_per_call = Duration::ZERO);
    assert!(matches!(other.commit().await, Err(Error::Conflict(2))));
    let next = db.begin_concurrent().await?;
    next.execute("UPDATE accounts SET value=7 WHERE id=2", ())
        .await?;
    next.commit().await?;
    assert_eq!(values(&db).await?, [0, 7]);
    Ok(())
}

#[tokio::test]
async fn a_row_conflict_temporarily_paces_opens_while_publication_remains_available() -> Result<()>
{
    use object_store::throttle::{ThrottleConfig, ThrottledStore};
    use std::time::Duration;

    let store = Arc::new(ThrottledStore::new(
        InMemory::new(),
        ThrottleConfig::default(),
    ));
    let db = Database::new(store.clone(), "contended".into(), [1; 32]);
    seed(&db, 8).await?;
    let first = db.begin_concurrent().await?;
    let generation = first.concurrent.as_ref().unwrap().clone();
    let second = db.begin_concurrent().await?;
    let sql = "UPDATE accounts SET value=value+1 WHERE id=1";
    first.execute(sql, ()).await?;
    let err = second.run(sql, ()).await.unwrap_err();
    assert!(matches!(err, Error::Sql(ref e) if crate::sql::is_row_conflict(e)));
    drop(second);
    let paced = generation.paced_opens.load(Ordering::Relaxed);
    assert!(paced > 0);

    store.config_mut(|cfg| cfg.wait_get_per_call = Duration::from_millis(100));
    let opening = db.begin_concurrent();
    tokio::pin!(opening);
    assert!(futures_util::poll!(&mut opening).is_pending());
    assert!(db.mvcc.try_lock().is_err());
    assert!(generation.published.try_write().is_ok());
    store.config_mut(|cfg| cfg.wait_get_per_call = Duration::ZERO);
    first.commit().await?;
    opening.await?.rollback().await?;
    for _ in 1..paced {
        db.begin_concurrent().await?.rollback().await?;
    }
    assert_eq!(generation.paced_opens.load(Ordering::Relaxed), 0);
    assert_eq!(values(&db).await?, [1, 0]);
    Ok(())
}

#[tokio::test]
async fn independent_openers_can_wait_for_publication_without_holding_the_writer_cache()
-> Result<()> {
    let store = Arc::new(InMemory::new());
    let db = database(store.clone());
    seed(&db, 8).await?;
    let pin = db.begin_concurrent().await?;
    let writer = pin.concurrent.as_ref().unwrap();
    let held = writer.published.write().await;
    let first = db.begin_concurrent();
    let second = db.begin_concurrent();
    tokio::pin!(first, second);
    for mut opening in [first.as_mut(), second.as_mut()] {
        assert!(futures_util::poll!(&mut opening).is_pending());
        assert!(writer.waiting_to_open.swap(false, Ordering::Relaxed));
        assert!(db.mvcc.try_lock().is_ok());
    }
    // A separate handle can take this generation's next slot while both wait.
    let committed = database(store)
        .execute("UPDATE accounts SET value=70 WHERE id=1", ())
        .await?;
    drop(held);
    let (a, b) = tokio::try_join!(first, second)?;
    for tx in [a, b] {
        assert_eq!(tx.receipt().revision, committed.revision + 1);
        let mut rows = tx
            .query("SELECT value FROM accounts WHERE id=1", ())
            .await?;
        assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 70);
    }
    Ok(())
}

#[tokio::test]
async fn pending_slot_probe_allows_publication_and_observes_the_new_snapshot() -> Result<()> {
    use object_store::throttle::{ThrottleConfig, ThrottledStore};
    use std::time::Duration;

    let store = Arc::new(ThrottledStore::new(
        InMemory::new(),
        ThrottleConfig::default(),
    ));
    let db = Database::new(store.clone(), "overlap".into(), [1; 32]);
    seed(&db, 8).await?;
    let first = db.begin_concurrent().await?;
    first
        .execute("UPDATE accounts SET value=10 WHERE id=1", ())
        .await?;
    let generation = first.concurrent.as_ref().unwrap().clone();

    store.config_mut(|cfg| cfg.wait_get_per_call = Duration::from_millis(100));
    let opening = db.begin_concurrent();
    tokio::pin!(opening);
    assert!(futures_util::poll!(&mut opening).is_pending());
    assert!(generation.published.try_write().is_ok());
    assert!(db.mvcc.try_lock().is_ok());
    store.config_mut(|cfg| cfg.wait_get_per_call = Duration::ZERO);
    first.commit().await?;

    let second = opening.await?;
    assert!(Arc::ptr_eq(
        second.concurrent.as_ref().unwrap(),
        &generation
    ));
    let mut row = second
        .query("SELECT value FROM accounts WHERE id=1", ())
        .await?;
    assert_eq!(row.next().await?.unwrap().get::<i64>(0)?, 10);
    drop(row);
    second
        .execute("UPDATE accounts SET value=20 WHERE id=2", ())
        .await?;
    assert_eq!(second.commit().await?.revision, 3);
    assert_eq!(values(&db).await?, [10, 20]);
    Ok(())
}

#[tokio::test]
async fn paced_open_can_probe_the_exact_successor_of_an_in_flight_publication() -> Result<()> {
    use object_store::throttle::{ThrottleConfig, ThrottledStore};
    use std::time::Duration;

    let store = Arc::new(ThrottledStore::new(
        InMemory::new(),
        ThrottleConfig::default(),
    ));
    let db = Database::new(store.clone(), "paced-overlap".into(), [1; 32]);
    seed(&db, 8).await?;
    let first = db.begin_concurrent().await?;
    let writer = first.concurrent.as_ref().unwrap().clone();
    first
        .execute("UPDATE accounts SET value=10 WHERE id=1", ())
        .await?;
    writer.paced_opens.store(1, Ordering::Relaxed);
    store.config_mut(|cfg| cfg.wait_put_per_call = Duration::from_millis(100));
    let publishing = first.commit();
    tokio::pin!(publishing);
    assert!(futures_util::poll!(&mut publishing).is_pending());
    tokio::time::timeout(Duration::from_secs(5), async {
        while writer.published.try_write().is_ok() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("commit never acquired the publication lock");
    let opening = db.begin_concurrent();
    tokio::pin!(opening);
    assert!(futures_util::poll!(&mut opening).is_pending());
    store.config_mut(|cfg| cfg.wait_get_per_call = Duration::from_secs(60));
    assert_eq!(publishing.await?.revision, 2);
    let opened = tokio::time::timeout(Duration::from_secs(1), opening)
        .await
        .unwrap()?;
    assert_eq!(opened.receipt().revision, 3);
    Ok(())
}

#[tokio::test]
async fn a_mismatched_paced_probe_checks_the_actual_slot_and_reopens_an_external_commit()
-> Result<()> {
    let store = Arc::new(InMemory::new());
    let open = || Database::new(store.clone(), "paced-external".into(), [1; 32]);
    let db = open();
    seed(&db, 8).await?;
    let first = db.begin_concurrent().await?;
    let writer = first.concurrent.as_ref().unwrap();
    writer.paced_opens.store(1, Ordering::Relaxed);
    let held = writer.published.write().await;
    let opening = db.begin_concurrent();
    tokio::pin!(opening);
    assert!(futures_util::poll!(&mut opening).is_pending());
    open()
        .execute("UPDATE accounts SET value=70 WHERE id=1", ())
        .await?;
    drop(held);
    let reopened = opening.await?;
    assert!(!Arc::ptr_eq(reopened.concurrent.as_ref().unwrap(), writer));
    let mut rows = reopened
        .query("SELECT value FROM accounts WHERE id=1", ())
        .await?;
    assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 70);
    Ok(())
}

#[tokio::test]
async fn concurrent_slot_probes_share_the_replacement_for_a_stale_writer() -> Result<()> {
    use object_store::throttle::{ThrottleConfig, ThrottledStore};
    use std::time::Duration;

    let store = Arc::new(ThrottledStore::new(
        InMemory::new(),
        ThrottleConfig::default(),
    ));
    let open = || Database::new(store.clone(), "replace".into(), [1; 32]);
    let db = open();
    seed(&db, 8).await?;
    let stale = db.begin_concurrent().await?;
    open()
        .execute("UPDATE accounts SET value=10 WHERE id=1", ())
        .await?;

    store.config_mut(|cfg| cfg.wait_get_per_call = Duration::from_millis(100));
    let first = db.begin_concurrent();
    let second = db.begin_concurrent();
    tokio::pin!(first, second);
    assert!(futures_util::poll!(&mut first).is_pending());
    assert!(futures_util::poll!(&mut second).is_pending());
    store.config_mut(|cfg| cfg.wait_get_per_call = Duration::ZERO);

    let first = first.await?;
    let second = second.await?;
    assert!(Arc::ptr_eq(
        first.concurrent.as_ref().unwrap(),
        second.concurrent.as_ref().unwrap()
    ));
    assert!(!Arc::ptr_eq(
        first.concurrent.as_ref().unwrap(),
        stale.concurrent.as_ref().unwrap()
    ));
    first
        .execute("UPDATE accounts SET value=value+1 WHERE id=1", ())
        .await?;
    second
        .execute("UPDATE accounts SET value=20 WHERE id=2", ())
        .await?;
    first.commit().await?;
    second.commit().await?;
    assert!(matches!(stale.commit().await, Err(Error::Conflict(2))));
    assert_eq!(values(&open()).await?, [11, 20]);
    Ok(())
}

#[tokio::test]
async fn independently_published_slot_retires_speculative_writers() -> Result<()> {
    let store = Arc::new(InMemory::new());
    let db = database(store.clone());
    seed(&db, 8).await?;
    let stale = db.begin_concurrent().await?;
    let also_stale = db.begin_concurrent().await?;
    stale
        .execute("UPDATE accounts SET value = 101 WHERE id=1", ())
        .await?;
    also_stale
        .execute("UPDATE accounts SET value = 999 WHERE id=2", ())
        .await?;
    database(store.clone())
        .execute("UPDATE accounts SET value = 77 WHERE id=1", ())
        .await?;
    assert!(matches!(stale.commit().await, Err(Error::Conflict(2))));
    assert!(also_stale.commit().await.is_err());
    let next = db.begin_concurrent().await?;
    next.execute("UPDATE accounts SET value = 3 WHERE id=2", ())
        .await?;
    next.commit().await?;
    assert_eq!(values(&database(store)).await?, [77, 3]);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn grouped_publication_is_one_object_with_independently_recoverable_receipts() -> Result<()> {
    use crate::ReadReplica;
    use object_store::ObjectStore;

    let store = Arc::new(InMemory::new());
    let db = database(store.clone());
    seed(&db, 8).await?;
    let first = db.begin_concurrent().await?;
    let second = db.begin_concurrent().await?;
    first
        .execute("UPDATE accounts SET value=11 WHERE id=1", ())
        .await?;
    second
        .execute("UPDATE accounts SET value=22 WHERE id=2", ())
        .await?;
    let outsider = database(store.clone()).begin().await?;
    outsider.execute("UPDATE accounts SET value=99", ()).await?;

    // Both application commits arrive while publication is occupied.
    let writer = first.concurrent.clone().unwrap();
    let guard = writer.published.write().await;
    let mut a = std::pin::pin!(first.commit());
    let mut b = std::pin::pin!(second.commit());
    assert!(futures_util::poll!(&mut a).is_pending());
    assert!(futures_util::poll!(&mut b).is_pending());
    drop(guard);
    let (a, b) = tokio::try_join!(a, b)?;
    let mut receipts = [a, b];
    receipts.sort_by_key(|r| r.revision);
    assert_eq!(receipts.map(|r| r.revision), [2, 3]);
    assert!(store.head(&db.record_path(2)).await.is_ok());
    assert!(matches!(
        store.head(&db.record_path(3)).await,
        Err(object_store::Error::NotFound { .. })
    ));
    assert!(matches!(outsider.commit().await, Err(Error::Conflict(2))));

    // Start with a random access to the interior, without any cached start.
    let cold = database(store.clone());
    assert_eq!(cold.receipt_at(3).await?, Some(receipts[1]));
    assert_eq!(cold.receipt_at(2).await?, Some(receipts[0]));
    assert_eq!(values(&cold).await?, [11, 22]);
    let mut replica = ReadReplica::open_for(&cold, Arc::new(InMemory::new())).await?;
    for expected in 1..=3 {
        let change = cold.change_after(replica.position()).await?.unwrap();
        assert_eq!(replica.apply_change(change).await?.revision, expected);
        if expected == 2 {
            assert!(matches!(
                values(replica.database()).await?.as_slice(),
                [11, 0] | [0, 22]
            ));
        }
    }
    assert_eq!(values(replica.database()).await?, [11, 22]);
    // A dump or index can stop inside the physical publication. Its next scan
    // and each receipt lookup must read the group from storage again.
    let mut partial = History::default();
    db.scan_through(&mut partial, 2).await?;
    assert_eq!(partial.last().unwrap().receipt, receipts[0]);
    let path = db.record_path(2);
    let mut bytes = store.get(&path).await?.bytes().await?.to_vec();
    *bytes.last_mut().unwrap() ^= 1;
    store.put(&path, bytes.into()).await?;
    for handle in [&db, &cold, &database(store.clone())] {
        assert!(matches!(handle.receipt_at(3).await, Err(Error::Invalid(_))));
    }
    assert!(matches!(
        db.scan_through(&mut partial, 3).await,
        Err(Error::Invalid(_))
    ));
    store.delete(&path).await?;
    for handle in [&db, &cold] {
        for receipt in receipts {
            assert!(matches!(
                handle.receipt_at(receipt.revision).await,
                Err(Error::Invalid(_))
            ));
        }
    }
    assert!(matches!(
        db.scan_through(&mut partial, 3).await,
        Err(Error::Invalid(_))
    ));
    assert_eq!(partial.last().unwrap().receipt, receipts[0]);
    Ok(())
}

#[test]
fn live_writer_survives_replacement_of_the_submitters_runtime() -> Result<()> {
    let db = database(Arc::new(InMemory::new()));
    let rt = || tokio::runtime::Builder::new_current_thread().build();
    let pending = rt()?.block_on(async {
        seed(&db, 8).await?;
        let tx = db.begin_concurrent().await?;
        let later = db.begin_concurrent().await?;
        tx.execute("UPDATE accounts SET value=1 WHERE id=1", ())
            .await?;
        tx.commit().await?;
        Ok::<_, Error>(later)
    })?;
    rt()?.block_on(async {
        let other = db.begin_concurrent().await?;
        pending
            .execute("UPDATE accounts SET value=2 WHERE id=2", ())
            .await?;
        other
            .execute("UPDATE accounts SET value=3 WHERE id=1", ())
            .await?;
        // Both submits are ready before this timerless runtime polls its commit worker.
        let (a, b) = tokio::try_join!(pending.commit(), other.commit())?;
        let mut revisions = [a.revision, b.revision];
        revisions.sort_unstable();
        assert_eq!(revisions, [3, 4]);
        assert_eq!(values(&db).await?, [3, 2]);
        Ok(())
    })
}
