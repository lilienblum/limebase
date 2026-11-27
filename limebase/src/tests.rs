mod ownership;
#[cfg(feature = "s3")]
mod s3_faults;

use super::*;
#[cfg(feature = "s3")]
use object_store::aws::AmazonS3Builder;
use object_store::{local::LocalFileSystem, memory::InMemory};
use std::process::Command;

const KEY: [u8; 32] = [0x5a; 32];

#[cfg(feature = "s3")]
fn s3_test_builder() -> AmazonS3Builder {
    use object_store::aws::AmazonS3ConfigKey as Key;
    let mut builder = AmazonS3Builder::new();
    for (name, key) in [
        ("LIMEBASE_STORAGE_BUCKET", Key::Bucket),
        ("LIMEBASE_STORAGE_REGION", Key::Region),
        ("LIMEBASE_STORAGE_ENDPOINT", Key::Endpoint),
        ("LIMEBASE_STORAGE_ACCESS_KEY_ID", Key::AccessKeyId),
        ("LIMEBASE_STORAGE_SECRET_ACCESS_KEY", Key::SecretAccessKey),
        ("LIMEBASE_STORAGE_SESSION_TOKEN", Key::Token),
        (
            "LIMEBASE_STORAGE_VIRTUAL_HOSTED_STYLE_REQUEST",
            Key::VirtualHostedStyleRequest,
        ),
        (
            "LIMEBASE_STORAGE_ALLOW_HTTP",
            Key::Client(object_store::ClientConfigKey::AllowHttp),
        ),
    ] {
        if let Ok(value) = std::env::var(name) {
            builder = builder.with_config(key, value);
        }
    }
    builder
}

#[cfg(feature = "s3")]
fn s3_test_prefix() -> Path {
    let root = std::env::var("LIMEBASE_S3_TEST_PREFIX").unwrap_or_default();
    Path::from(root)
        .child("limebase-tests")
        .child(Uuid::new_v4().to_string())
}

fn database(store: Arc<dyn ObjectStore>) -> Database {
    Database::new(store, Path::from("orders"), KEY)
}

async fn balance(db: &Database) -> Result<i64> {
    let tx = db.begin().await?;
    let mut rows = tx.query("SELECT balance FROM accounts", ()).await?;
    Ok(rows.next().await?.unwrap().get(0)?)
}

async fn seed(db: &Database) -> Result<Receipt> {
    let tx = db.begin().await?;
    tx.execute("CREATE TABLE accounts(balance INTEGER, name TEXT)", ())
        .await?;
    tx.execute(
        "INSERT INTO accounts VALUES (10, ?)",
        ["private-account-name"],
    )
    .await?;
    tx.commit().await
}

#[tokio::test]
async fn round_trip_rollback_and_key() -> Result<()> {
    let store = Arc::new(InMemory::new());
    let db = database(store.clone());
    let first = seed(&db).await?;
    let image = store
        .get(&db.prefix.child("images").child(first.id.to_string()))
        .await?
        .bytes()
        .await?;
    assert!(
        !image
            .windows(b"private-account-name".len())
            .any(|w| w == b"private-account-name")
    );

    let tx = db.begin().await?;
    tx.execute("UPDATE accounts SET balance = 0", ()).await?;
    assert_eq!(balance(&db).await?, 10);
    tx.rollback().await?;
    assert!(
        db.execute("UPDATE missing_table SET x = 0", ())
            .await
            .is_err()
    );
    assert_eq!(db.receipt_at(2).await?, None);

    let receipt = db
        .execute("UPDATE accounts SET balance = balance + ?", [5])
        .await?;
    assert_eq!(receipt.revision, 2);
    let reopened = database(store.clone());
    assert_eq!(balance(&reopened).await?, 15);
    assert_eq!(reopened.receipt_at(2).await?, Some(receipt));
    let wrong_key = Database::new(store, db.prefix.clone(), [0; 32]);
    assert!(balance(&wrong_key).await.is_err());
    Ok(())
}

#[tokio::test]
async fn cancelled_slot_put_wakes_the_replica_for_that_revision() -> Result<()> {
    use object_store::throttle::{ThrottleConfig, ThrottledStore};
    use std::time::Duration;

    let store = Arc::new(ThrottledStore::new(
        InMemory::new(),
        ThrottleConfig::default(),
    ));
    let db = database(store.clone());
    let tx = db.begin().await?;
    tx.execute("CREATE TABLE docs(id INTEGER)", ()).await?;
    let revision = tx.receipt().revision;
    let prepared = tx.prepare().await?;
    let publications = db.subscribe_publications();
    store.config_mut(|cfg| cfg.wait_put_per_call = Duration::from_secs(60));
    assert!(
        tokio::time::timeout(Duration::from_millis(20), prepared.publish())
            .await
            .is_err()
    );
    assert!(publications.has_changed().unwrap());
    assert_eq!(db.attempted_revision(), revision);
    Ok(())
}

#[tokio::test]
async fn repeating_publication_recovers_the_same_receipt() -> Result<()> {
    let db = database(Arc::new(InMemory::new()));
    let blob = vec![42_u8; 1024 * 1024 + 17];
    let tx = db.begin().await?;
    tx.execute("CREATE TABLE docs(body BLOB)", ()).await?;
    tx.execute("INSERT INTO docs VALUES (?)", [blob.clone()])
        .await?;
    let receipt = tx.receipt();
    let prepared = tx.prepare().await?;
    assert_eq!(prepared.publish().await?, receipt);
    assert_eq!(prepared.publish().await?, receipt);
    assert_eq!(db.receipt_at(2).await?, None);
    let tx = db.begin().await?;
    let mut rows = tx.query("SELECT body FROM docs", ()).await?;
    assert_eq!(rows.next().await?.unwrap().get::<Vec<u8>>(0)?, blob);
    Ok(())
}

#[tokio::test]
async fn different_payload_at_receipt_key_prevents_publication() -> Result<()> {
    for incremental in [false, true] {
        let store = Arc::new(InMemory::new());
        let db = database(store.clone());
        let db = if incremental {
            db.with_incremental_writes()
        } else {
            db
        };
        seed(&db).await?;
        let tx = db.begin().await?;
        tx.execute("UPDATE accounts SET balance = 42", ()).await?;
        let receipt = tx.receipt();
        let dir = if incremental { "wal" } else { "images" };
        let path = db.prefix.child(dir).child(receipt.id.to_string());
        store
            .put(&path, b"different bytes".as_slice().into())
            .await?;
        assert!(matches!(tx.commit().await, Err(Error::Invalid(_))));
        assert_eq!(db.receipt_at(receipt.revision).await?, None);
        assert_eq!(balance(&db).await?, 10);
    }
    Ok(())
}

#[tokio::test]
async fn concurrent_updates_from_one_revision_have_one_winner() -> Result<()> {
    for incremental in [false, true] {
        let db = database(Arc::new(InMemory::new()));
        let db = if incremental {
            db.with_incremental_writes()
        } else {
            db
        };
        seed(&db).await?;
        let a = db.begin().await?;
        let b = db.begin().await?;
        a.execute("UPDATE accounts SET balance = 20", ()).await?;
        b.execute("UPDATE accounts SET balance = 30", ()).await?;
        let (a, b) = tokio::join!(a.commit(), b.commit());
        let expected = match (a, b) {
            (Ok(_), Err(Error::Conflict(2))) => 20,
            (Err(Error::Conflict(2)), Ok(_)) => 30,
            other => panic!("unexpected outcomes: {other:?}"),
        };
        assert_eq!(balance(&db).await?, expected);
    }
    Ok(())
}

#[tokio::test]
async fn warm_readers_follow_upgrades_and_keep_open_transactions_pinned() -> Result<()> {
    let store = Arc::new(InMemory::new());
    let writer = database(store.clone());
    seed(&writer).await?;
    let reader = database(store);
    let pinned = reader.begin().await?;
    let old_history = reader.read_cache.lock().unwrap().clone();
    writer
        .with_incremental_writes()
        .execute("UPDATE accounts SET balance = 20", ())
        .await?;
    assert_eq!(balance(&reader.clone()).await?, 20);
    // A slower open of revision 1 finishing after revision 2 cannot rewind the cache.
    reader.read_cache.lock().unwrap().remember(old_history);
    assert_eq!(reader.read_cache.lock().unwrap().revision(), 2);
    let mut rows = pinned.query("SELECT balance FROM accounts", ()).await?;
    assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 10);
    drop(rows);
    pinned
        .execute("UPDATE accounts SET balance = 0", ())
        .await?;
    assert!(matches!(pinned.commit().await, Err(Error::Conflict(2))));
    assert_eq!(balance(&reader).await?, 20);
    Ok(())
}

#[tokio::test]
async fn invalid_new_wal_never_advances_a_warm_cache() -> Result<()> {
    let store = Arc::new(InMemory::new());
    let writer = database(store.clone()).with_incremental_writes();
    seed(&writer).await?;
    let reader = database(store.clone());
    assert_eq!(balance(&reader).await?, 10);
    let receipt = writer
        .execute("UPDATE accounts SET balance = 12", ())
        .await?;
    let path = writer.prefix.child("wal").child(receipt.id.to_string());
    let bytes = store.get(&path).await?.bytes().await?;
    store.put(&path, b"corrupt".as_slice().into()).await?;
    assert!(matches!(reader.begin().await, Err(Error::Invalid(_))));
    assert_eq!(reader.read_cache.lock().unwrap().revision(), 1);
    store.put(&path, bytes.into()).await?;
    assert_eq!(balance(&reader).await?, 12);
    Ok(())
}

#[tokio::test]
async fn damaged_or_missing_published_image_fails_recovery() -> Result<()> {
    let store = Arc::new(InMemory::new());
    let db = database(store.clone());
    let receipt = seed(&db).await?;
    let path = db.prefix.child("images").child(receipt.id.to_string());
    store.put(&path, vec![0; 512].into()).await?;
    assert!(matches!(db.begin().await, Err(Error::Invalid(_))));
    store.delete(&path).await?;
    assert!(matches!(db.begin().await, Err(Error::Storage(_))));
    Ok(())
}

fn file_store(root: &std::path::Path) -> Arc<dyn ObjectStore> {
    Arc::new(LocalFileSystem::new_with_prefix(root).unwrap())
}

#[tokio::test]
async fn disposable_checkpoint_index_survives_restarts_and_cache_loss() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let store = Arc::new(InMemory::new());
    let open = || database(store.clone()).with_checkpoint_index(dir.path());
    let writer = database(store.clone());
    seed(&writer).await?;
    writer
        .execute("UPDATE accounts SET balance = 20", ())
        .await?;
    assert_eq!(balance(&open()).await?, 20);
    let file = std::fs::read_dir(dir.path())?.next().unwrap()?.path();
    let saved = std::fs::read(&file)?;

    // Another process upgrades the prefix and appends a WAL after the saved checkpoint.
    writer
        .with_incremental_writes()
        .execute("UPDATE accounts SET balance = 30", ())
        .await?;
    assert_eq!(balance(&open()).await?, 30);
    assert_eq!(std::fs::read(&file)?, saved);
    let other = database(Arc::new(InMemory::new())).with_checkpoint_index(dir.path());
    seed(&other).await?;
    other
        .execute("UPDATE accounts SET balance = 70", ())
        .await?;
    assert_eq!(balance(&other).await?, 70);
    // Same prefix, key and checkpoint revision, different bucket and UUID.
    assert_ne!(std::fs::read(&file)?, saved);
    assert_eq!(balance(&open()).await?, 30);
    assert_eq!(std::fs::read(&file)?, saved);

    let mut bad_tag = saved.clone();
    *bad_tag.last_mut().unwrap() ^= 1;
    for damaged in [bad_tag, saved[..8].to_vec(), vec![0; 8192]] {
        std::fs::write(&file, damaged)?;
        assert_eq!(balance(&open()).await?, 30);
        assert_eq!(std::fs::read(&file)?, saved);
    }
    std::fs::remove_file(&file)?;
    assert_eq!(balance(&open()).await?, 30);
    assert_eq!(std::fs::read(&file)?, saved);
    // A failed atomic replacement (destination is a directory) cannot block recovery or writes.
    std::fs::remove_file(&file)?;
    std::fs::create_dir(&file)?;
    open()
        .execute("UPDATE accounts SET balance = 40", ())
        .await?;
    assert_eq!(balance(&open()).await?, 40);
    Ok(())
}

#[tokio::test]
async fn indexed_restart_rejects_unreadable_history_and_wrong_key() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let store = Arc::new(InMemory::new());
    let db = database(store.clone()).with_checkpoint_index(dir.path());
    let receipt = seed(&db).await?;
    assert_eq!(balance(&db).await?, 10);
    let reopen = || database(store.clone()).with_checkpoint_index(dir.path());
    let wrong_key =
        Database::new(store.clone(), db.prefix.clone(), [0; 32]).with_checkpoint_index(dir.path());
    assert!(balance(&wrong_key).await.is_err());
    let slot = db.record_path(2);
    let mut future = db.record(1).await?.unwrap();
    future.format = 3;
    future.receipt.revision = 2;
    store.put(&slot, future.encode()?.into()).await?;
    assert!(matches!(reopen().begin().await, Err(Error::Invalid(_))));
    store.delete(&slot).await?;
    let path = db.prefix.child("images").child(receipt.id.to_string());
    store.put(&path, vec![0; 512].into()).await?;
    assert!(matches!(reopen().begin().await, Err(Error::Invalid(_))));
    store.delete(&path).await?;
    assert!(matches!(reopen().begin().await, Err(Error::Storage(_))));
    Ok(())
}

#[tokio::test]
async fn recovery_after_writer_process_loss() -> Result<()> {
    for mode in ["image", "wal"] {
        for (point, expected, published) in [("before", 10, false), ("after", 42, true)] {
            let bucket = tempfile::tempdir()?;
            seed(&database(file_store(bucket.path()))).await?;
            let cache = tempfile::tempdir()?;
            let status = Command::new(std::env::current_exe()?)
                .args([
                    "--exact",
                    "tests::crashing_writer",
                    "--ignored",
                    "--nocapture",
                ])
                .env("LIMEBASE_TEST_BUCKET", bucket.path())
                .env("LIMEBASE_TEST_CRASH", point)
                .env("LIMEBASE_TEST_FORMAT", mode)
                .env("TMPDIR", cache.path())
                .status()?;
            assert_eq!(status.code(), Some(86));
            cache.close()?;
            let replacement = database(file_store(bucket.path()));
            assert_eq!(balance(&replacement).await?, expected);
            assert_eq!(replacement.receipt_at(2).await?.is_some(), published);
        }
    }
    Ok(())
}

#[tokio::test]
#[ignore = "child process of recovery_after_writer_process_loss"]
async fn crashing_writer() -> Result<()> {
    let root = std::env::var_os("LIMEBASE_TEST_BUCKET").expect("test bucket");
    let db = database(file_store(std::path::Path::new(&root)));
    let incremental = std::env::var("LIMEBASE_TEST_FORMAT").as_deref() == Ok("wal");
    let db = if incremental {
        db.with_incremental_writes()
    } else {
        db
    };
    let tx = db.begin().await?;
    tx.execute("UPDATE accounts SET balance = 42", ()).await?;
    let prepared = tx.prepare().await?;
    assert_eq!(
        matches!(prepared.record.payload, Some(Payload::Wal { .. })),
        incremental
    );
    match std::env::var("LIMEBASE_TEST_CRASH").as_deref() {
        Ok("before") => {}
        Ok("after") => {
            prepared.publish().await?;
        }
        other => panic!("invalid crash point: {other:?}"),
    }
    std::process::exit(86);
}

#[cfg(feature = "s3")]
#[tokio::test]
#[ignore = "writes to the configured S3-compatible test bucket"]
async fn s3_round_trip() -> Result<()> {
    for incremental in [false, true] {
        let prefix = s3_test_prefix();
        let open = || -> Result<Database> {
            let store = s3_test_builder().build()?;
            let db = Database::new(Arc::new(store), prefix.clone(), KEY);
            Ok(if incremental {
                db.with_incremental_writes()
            } else {
                db
            })
        };
        let receipt = seed(&open()?).await?;
        let a = open()?.begin().await?;
        let b = open()?.begin().await?;
        a.execute("UPDATE accounts SET balance = 20", ()).await?;
        b.execute("UPDATE accounts SET balance = 30", ()).await?;
        let a = a.prepare().await?;
        let b = b.prepare().await?;
        let (a, b) = tokio::join!(a.publish(), b.publish());
        let (winner, expected) = match (a, b) {
            (Ok(winner), Err(Error::Conflict(2))) => (winner, 20),
            (Err(Error::Conflict(2)), Ok(winner)) => (winner, 30),
            other => panic!("unexpected outcomes: {other:?}"),
        };
        let replacement = open()?;
        let record = replacement.record(2).await?.unwrap();
        assert_eq!(
            matches!(record.payload, Some(Payload::Wal { .. })),
            incremental
        );
        assert_eq!(replacement.receipt_at(1).await?, Some(receipt));
        assert_eq!(record.receipt, winner);
        assert_eq!(balance(&replacement).await?, expected);
    }
    Ok(())
}

#[tokio::test]
async fn incremental_writes_recover_and_checkpoint() -> Result<()> {
    let store = Arc::new(InMemory::new());
    let db = database(store.clone()).with_incremental_writes();
    let tx = db.begin().await?;
    tx.execute("CREATE TABLE accounts(balance INTEGER, name TEXT)", ())
        .await?;
    tx.execute("INSERT INTO accounts VALUES (10, 'secret-note')", ())
        .await?;
    tx.execute("CREATE TABLE padding(body BLOB)", ()).await?;
    tx.execute("INSERT INTO padding VALUES (zeroblob(1048576))", ())
        .await?;
    tx.commit().await?;
    let first = db.record(1).await?.unwrap();
    let base_len = store.head(&first.path(&db.prefix)).await?.size;
    let mut last_wal_bytes = 0;
    for revision in 2..=18 {
        // A new handle reads format 2 automatically even without the opt-in.
        let replacement = database(store.clone());
        replacement
            .execute("UPDATE accounts SET balance = balance + 1", ())
            .await?;
        assert_eq!(balance(&replacement).await?, 9 + revision as i64);
        let record = replacement.record(revision).await?.unwrap();
        let data = store.get(&record.path(&db.prefix)).await?.bytes().await?;
        if revision == 17 {
            assert!(matches!(record.payload, Some(Payload::Checkpoint)));
            last_wal_bytes = 0;
        } else {
            let Some(Payload::Wal { offset, .. }) = record.payload else {
                panic!(
                    "expected a WAL segment at revision {revision}, payload bytes {}",
                    data.len()
                );
            };
            assert!(data.len() as u64 * 20 < base_len);
            assert_eq!(offset, last_wal_bytes);
            last_wal_bytes += data.len() as u64;
            assert!(!data.windows(11).any(|w| w == b"secret-note"));
        }
    }
    Ok(())
}

#[tokio::test]
async fn large_write_checkpoints_and_starts_a_fresh_wal() -> Result<()> {
    let store = Arc::new(InMemory::new());
    let db = database(store.clone()).with_incremental_writes();
    seed(&db).await?;
    db.execute("UPDATE accounts SET balance = 42", ()).await?;
    let tx = db.begin().await?;
    tx.execute("CREATE TABLE docs(body BLOB)", ()).await?;
    tx.execute("INSERT INTO docs VALUES (zeroblob(1048576))", ())
        .await?;
    tx.commit().await?;
    assert!(matches!(
        db.record(3).await?.unwrap().payload,
        Some(Payload::Checkpoint)
    ));
    let reopened = database(store);
    let tx = reopened.begin().await?;
    let mut rows = tx
        .query("SELECT balance, length(body) FROM accounts, docs", ())
        .await?;
    let row = rows.next().await?.unwrap();
    assert_eq!((row.get::<i64>(0)?, row.get::<i64>(1)?), (42, 1048576));
    drop(rows);
    tx.execute("UPDATE accounts SET balance = 43", ()).await?;
    tx.commit().await?;
    assert!(matches!(
        reopened.record(4).await?.unwrap().payload,
        Some(Payload::Wal { offset: 0, .. })
    ));
    assert_eq!(balance(&reopened).await?, 43);
    Ok(())
}

// Publish a syntactically intact SHA-verified object with deliberately broken
// WAL bytes. Recovery must reject it instead of accepting Turso's last good frame.
#[tokio::test]
async fn recovery_rejects_torn_wal_and_incorrect_linkage() -> Result<()> {
    let store = Arc::new(InMemory::new());
    let db = database(store.clone()).with_incremental_writes();
    seed(&db).await?;
    db.execute("UPDATE accounts SET balance = 20", ()).await?;
    let mut record = db.record(2).await?.unwrap();
    assert!(matches!(record.payload, Some(Payload::Wal { .. })));
    let path = record.path(&db.prefix);
    let original = store.get(&path).await?.bytes().await?;
    let mut corrupt = original.to_vec();
    *corrupt.last_mut().unwrap() ^= 1;
    store.put(&path, corrupt.clone().into()).await?;
    record.sha256 = Sha256::digest(&corrupt).into();
    store
        .put(&db.record_path(2), record.encode()?.into())
        .await?;
    assert!(matches!(db.begin().await, Err(Error::Invalid(_))));
    let mut bad = original.to_vec();
    bad.pop();
    store.put(&path, bad.clone().into()).await?;
    assert!(matches!(db.begin().await, Err(Error::Invalid(_))));
    record.sha256 = Sha256::digest(&bad).into();
    store
        .put(&db.record_path(2), record.encode()?.into())
        .await?;
    assert!(matches!(db.begin().await, Err(Error::Invalid(_))));
    store.put(&path, original.clone().into()).await?;
    record.sha256 = Sha256::digest(&original).into();
    if let Some(Payload::Wal { offset, .. }) = &mut record.payload {
        *offset = 1;
    }
    store
        .put(&db.record_path(2), record.encode()?.into())
        .await?;
    assert!(matches!(db.begin().await, Err(Error::Invalid(_))));
    if let Some(Payload::Wal { offset, parent }) = &mut record.payload {
        *offset = 0;
        parent.id = Uuid::new_v4();
    }
    store
        .put(&db.record_path(2), record.encode()?.into())
        .await?;
    assert!(matches!(db.begin().await, Err(Error::Invalid(_))));
    Ok(())
}

#[cfg(not(target_arch = "wasm32"))]
async fn paged_checkpoint_round_trip(store: Arc<dyn ObjectStore>, prefix: Path) -> Result<()> {
    let open = || Database::new(store.clone(), prefix.clone(), KEY).with_paged_checkpoints();
    let writer = open().with_incremental_writes();
    let tx = writer.begin().await?;
    tx.execute("CREATE TABLE blobs(id INTEGER PRIMARY KEY, body BLOB)", ())
        .await?;
    tx.execute("INSERT INTO blobs VALUES (1, zeroblob(1048576))", ())
        .await?;
    tx.commit().await?;
    let record = writer.record(1).await?.unwrap();
    let path = record.path(&prefix);
    let mut forged = record
        .ranges
        .clone()
        .expect("large checkpoint has a range map");
    forged.mac = bytes::Bytes::from_static(&[0; 32]);
    assert!(matches!(
        crate::paged::open("tampered", &writer, &record, &forged, &History::default()),
        Err(Error::Invalid(_))
    ));
    let original = store.get(&path).await?.bytes().await?;
    let mut damaged = original.to_vec();
    *damaged.last_mut().unwrap() ^= 1;
    store.put(&path, damaged.into()).await?;
    let read = open().begin().await?;
    let mut rows = read.query("SELECT id FROM blobs WHERE id=1", ()).await?;
    assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 1);
    drop(rows);
    assert!(read.run("SELECT body FROM blobs", ()).await.is_err());
    drop(read);
    store.put(&path, original.into()).await?;
    open()
        .with_incremental_writes()
        .execute("UPDATE blobs SET id=2", ())
        .await?;
    let eager = Database::new(store, prefix, KEY).begin().await?;
    let mut rows = eager
        .query("SELECT id, length(body) FROM blobs", ())
        .await?;
    let row = rows.next().await?.unwrap();
    assert_eq!((row.get::<i64>(0)?, row.get::<i64>(1)?), (2, 1048576));
    Ok(())
}

#[cfg(not(target_arch = "wasm32"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn paged_reads_verify_only_requested_ranges() -> Result<()> {
    paged_checkpoint_round_trip(Arc::new(InMemory::new()), Path::from("paged")).await
}

#[cfg(not(target_arch = "wasm32"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn local_set_can_delegate_paged_io_to_a_runtime_worker() -> Result<()> {
    tokio::task::LocalSet::new()
        .run_until(async {
            tokio::spawn(paged_checkpoint_round_trip(
                Arc::new(InMemory::new()),
                Path::from("paged-local-set"),
            ))
            .await
            .expect("paged transaction task failed")
        })
        .await
}

#[cfg(all(feature = "s3", not(target_arch = "wasm32")))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "writes to the configured S3-compatible test bucket"]
async fn s3_paged_checkpoint() -> Result<()> {
    paged_checkpoint_round_trip(Arc::new(s3_test_builder().build()?), s3_test_prefix()).await
}

#[cfg(not(target_arch = "wasm32"))]
#[tokio::test]
async fn zero_group_window_publishes_each_submission_separately() -> Result<()> {
    use std::{num::NonZeroUsize, time::Duration};

    let db = database(Arc::new(InMemory::new()));
    seed(&db).await?;
    let groups = GroupWriter::new(db.clone(), NonZeroUsize::new(2).unwrap(), Duration::ZERO)?;
    let (first, second) = tokio::join!(
        groups.execute("UPDATE accounts SET balance = balance + 2", ()),
        groups.execute("UPDATE accounts SET balance = balance + 3", ()),
    );
    assert_eq!((first.unwrap().revision, second.unwrap().revision), (2, 3));
    assert_eq!(balance(&db).await?, 15);
    Ok(())
}

#[cfg(not(target_arch = "wasm32"))]
#[tokio::test]
async fn group_commit_survives_loss_of_all_nodes_and_cleanup() -> Result<()> {
    use std::{num::NonZeroUsize, time::Duration};

    let bucket = tempfile::tempdir()?;
    let open = || {
        database(file_store(bucket.path()))
            .with_cleanup_tracking()
            .with_incremental_writes()
    };
    let primary = open();
    seed(&primary).await?;
    let pinned = open().begin().await?;
    let loser = primary.begin().await?;
    loser
        .execute("UPDATE accounts SET balance = 999", ())
        .await?;
    let loser = loser.prepare().await?;
    let orphan = loser.record.path(&primary.prefix);
    let report = primary.cleanup_uploads(true).await?;
    assert_eq!(
        (report.published, report.unresolved, report.unreachable),
        (1, 1, 0)
    );
    assert!(primary.store.head(&orphan).await.is_ok());

    let groups = GroupWriter::new(
        primary.clone(),
        NonZeroUsize::new(2).unwrap(),
        Duration::from_secs(5),
    )?;
    let (a, b) = tokio::join!(
        groups.execute("UPDATE accounts SET balance = balance + ?", [2]),
        groups.execute("UPDATE accounts SET balance = balance + ?", [3])
    );
    let winner = a.unwrap();
    assert_eq!(b.unwrap(), winner);
    assert_eq!(winner.revision, 2);
    let (a, b) = tokio::join!(
        groups.execute("UPDATE accounts SET balance = 0", ()),
        groups.execute("UPDATE missing SET x = 1", ())
    );
    assert!(a.is_err() && b.is_err());
    assert!(groups.execute("COMMIT; BEGIN", ()).await.is_err());
    assert!(matches!(loser.publish().await, Err(Error::Conflict(2))));
    let report = primary.cleanup_uploads(false).await?;
    assert_eq!((report.unreachable, report.published), (1, 1));
    assert!(primary.store.head(&orphan).await.is_ok());
    let mut rows = pinned.query("SELECT balance FROM accounts", ()).await?;
    assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 10);
    drop(rows);
    drop((groups, primary, pinned, loser));

    // All runtime state is gone. Verify bucket-only recovery before deleting anything.
    let replacement = open();
    assert_eq!(balance(&replacement).await?, 15);
    assert_eq!(replacement.receipt_at(2).await?, Some(winner));
    assert_eq!(replacement.receipt_at(3).await?, None);
    assert_eq!(replacement.cleanup_uploads(true).await?.unreachable, 1);
    assert!(matches!(
        replacement.store.head(&orphan).await,
        Err(object_store::Error::NotFound { .. })
    ));
    assert_eq!(replacement.cleanup_uploads(true).await?.unreachable, 0);
    // A delayed PUT can arrive even after a successful delete.
    replacement
        .store
        .put(&orphan, b"late upload".as_slice().into())
        .await?;
    assert_eq!(replacement.cleanup_uploads(true).await?.unreachable, 1);
    assert_eq!(balance(&open()).await?, 15);
    Ok(())
}

#[cfg(all(feature = "s3", not(target_arch = "wasm32")))]
#[tokio::test]
#[ignore = "writes and deletes synthetic losing uploads in a fresh test prefix"]
async fn s3_cluster_loss_and_cleanup() -> std::result::Result<(), Box<dyn std::error::Error>> {
    let prefix = s3_test_prefix();
    let open = || -> Result<Database> {
        Ok(
            Database::new(Arc::new(s3_test_builder().build()?), prefix.clone(), KEY)
                .with_incremental_writes()
                .with_cleanup_tracking(),
        )
    };
    let fresh_replica = || {
        ReadReplica::open(Database::new(
            Arc::new(InMemory::new()),
            prefix.clone(),
            KEY,
        ))
    };
    let owner = open()?;
    seed(&owner).await?;
    let epoch = owner.promote(None).await?;
    let owner = owner.with_primary_epoch(epoch);
    let tx = owner.begin().await?;
    tx.execute("UPDATE accounts SET balance = 0", ()).await?;
    let losing = tx.prepare().await?;
    let groups = GroupWriter::new(
        owner.clone(),
        2.try_into()?,
        std::time::Duration::from_secs(2),
    )?;
    let (a, b) = tokio::join!(
        groups.execute("UPDATE accounts SET balance = balance + 1", ()),
        groups.execute("UPDATE accounts SET balance = balance + 2", ())
    );
    let receipt = a?;
    assert_eq!(receipt, b?);
    assert!(matches!(losing.publish().await, Err(Error::Conflict(_))));
    let mut replica = fresh_replica().await?;
    while let Some(change) = owner.change_after(replica.position()).await? {
        replica.apply(change.into_chunks().concat().into()).await?;
    }
    assert_eq!(replica.position(), Some(receipt));
    assert_eq!(balance(replica.database()).await?, 13);
    drop((replica, losing, groups, owner));

    // The only surviving state is in the remote prefix. Start both nodes from scratch.
    let recovered = open()?;
    assert_eq!(balance(&recovered).await?, 13);
    let successor = recovered.promote(Some(epoch)).await?;
    let recovered = recovered.with_primary_epoch(successor);
    assert_eq!(recovered.cleanup_uploads(false).await?.unreachable, 1);
    assert_eq!(recovered.cleanup_uploads(true).await?.unreachable, 1);
    let mut rebuilt = fresh_replica().await?;
    while let Some(change) = recovered.change_after(rebuilt.position()).await? {
        rebuilt.apply(change.into_chunks().concat().into()).await?;
    }
    assert_eq!(rebuilt.position(), Some(successor));
    assert_eq!(balance(rebuilt.database()).await?, 13);
    assert_eq!(
        rebuilt.database().receipt_at(receipt.revision).await?,
        Some(receipt)
    );
    Ok(())
}

#[cfg(not(target_arch = "wasm32"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sparse_writes_and_takeovers_do_not_read_cold_ranges_or_rewrite_the_base() -> Result<()> {
    let store = Arc::new(InMemory::new());
    let fresh = || {
        database(store.clone())
            .with_paged_checkpoints()
            .with_incremental_writes()
    };
    let tx = fresh().begin().await?;
    tx.execute(
        "CREATE TABLE accounts(id INTEGER PRIMARY KEY, balance INTEGER)",
        (),
    )
    .await?;
    tx.execute("INSERT INTO accounts VALUES(7,0)", ()).await?;
    tx.execute("CREATE TABLE padding(payload BLOB)", ()).await?;
    tx.execute("INSERT INTO padding VALUES(zeroblob(4194304))", ())
        .await?;
    let checkpoint = tx.commit().await?;
    let base = fresh().record(checkpoint.revision).await?.unwrap();
    let path = base.path(&fresh().prefix);
    let good = store.get(&path).await?.bytes().await?;
    let mut damaged = good.to_vec();
    *damaged.last_mut().unwrap() ^= 1;
    store.put(&path, damaged.into()).await?;
    let old = fresh().promote(None).await?;
    let writer = fresh().with_primary_epoch(old);
    for _ in 0..21 {
        let update = writer
            .execute("UPDATE accounts SET balance=balance+1 WHERE id=7", ())
            .await?;
        let record = writer.record(update.revision).await?.unwrap();
        assert!(record.is_patch());
        assert!(record.payload_len_hint().unwrap() < 256 * 1024);
    }
    let pending = writer.begin().await?;
    pending
        .execute("UPDATE accounts SET balance=-10 WHERE id=7", ())
        .await?;
    let successor = fresh().promote(Some(old)).await?;
    assert!(matches!(pending.commit().await, Err(Error::Conflict(_))));
    assert!(matches!(
        writer.execute("UPDATE accounts SET balance=-2", ()).await,
        Err(Error::Fenced { .. })
    ));
    let correct = fresh().with_primary_epoch(successor);
    assert_eq!(balance(&correct).await?, 21);
    assert!(
        correct
            .begin()
            .await?
            .run("SELECT hex(substr(payload,-8)) FROM padding", ())
            .await
            .is_err()
    );
    store.put(&path, good.into()).await?;
    // Eager readers can independently restore the same history and data.
    let eager = database(store.clone()).with_primary_epoch(successor);
    assert_eq!(balance(&eager).await?, 21);

    let (_, history) = correct.scan_history(&correct.read_cache).await?;
    let tip = history.last().unwrap();
    let bytes = history
        .encode_recovery_index(&correct, &correct)
        .await?
        .unwrap();
    assert_eq!(
        crate::patch::RecoveryIndex::decode(bytes.clone(), &correct)?.receipts(),
        (checkpoint, successor)
    );
    let restore =
        |bytes: &[u8], db: &Database| {
            crate::patch::RecoveryIndex::decode(bytes::Bytes::copy_from_slice(bytes), db)?
                .into_history(tip, base.clone(), db)
        };
    let mut indexed = restore(&bytes, &correct)?;
    let tx = eager.restore_transaction(&mut indexed, None).await?;
    assert_eq!(
        tx.query("SELECT balance FROM accounts WHERE id=7", ())
            .await?
            .next()
            .await?
            .unwrap()
            .get::<i64>(0)?,
        21
    );
    let mut wrong_tag = bytes.to_vec();
    *wrong_tag.last_mut().unwrap() ^= 1;
    assert!(restore(&wrong_tag, &correct).is_err());
    let mut wrong_offset = bytes.to_vec();
    wrong_offset[72 + 32] ^= 1;
    assert!(restore(&wrong_offset, &correct).is_err());
    let other = Database::new(store.clone(), Path::from("other"), KEY);
    assert!(restore(&bytes, &other).is_err());
    assert!(
        crate::patch::RecoveryIndex::decode(bytes, &correct)?
            .into_history(&writer.record(old.revision).await?.unwrap(), base, &correct)
            .is_err()
    );
    Ok(())
}
