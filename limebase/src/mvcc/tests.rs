use super::*;
use object_store::memory::InMemory;

fn database(store: Arc<InMemory>) -> Database {
    Database::new(store, "mvcc-orders".into(), [0x68; 32])
        .with_paged_checkpoints()
        .with_incremental_writes()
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
        let Some(Payload::Patch(patch)) = record.payload else {
            panic!("expected range patch")
        };
        assert!(
            patch.indices.len() <= 8,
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
        .lock()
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
        .lock()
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
async fn shared_writer_preserves_format_and_accepts_mixed_paging_handles() -> Result<()> {
    let db = Database::new(Arc::new(InMemory::new()), "mixed".into(), [2; 32]);
    let paged = db.clone().with_paged_checkpoints();
    seed(&paged, 512 * 1024).await?;
    let pin = db.begin_concurrent().await?;
    let upgraded = paged
        .clone()
        .with_incremental_writes()
        .begin_concurrent()
        .await?;
    upgraded
        .execute("UPDATE accounts SET value=10 WHERE id=1", ())
        .await?;
    let first = upgraded.commit().await?;
    assert_eq!(db.record(first.revision).await?.unwrap().format, 2);
    pin.execute("UPDATE accounts SET value=20 WHERE id=2", ())
        .await?;
    let last = pin.commit().await?;
    assert_eq!(db.record(last.revision).await?.unwrap().format, 2);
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
