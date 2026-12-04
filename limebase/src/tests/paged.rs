use super::*;
use object_store::ObjectStoreExt;

#[test]
fn concurrent_sql_reads_can_fault_pages_on_one_runtime_worker() -> Result<()> {
    use std::{sync::mpsc, time::Duration};

    use object_store::throttle::{ThrottleConfig, ThrottledStore};
    use tokio::{runtime::Builder, sync::Barrier, task::JoinSet};

    let runtime = Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()?;
    let (tx, rx) = mpsc::channel();
    runtime.spawn(async move {
        let result: Result<()> = async {
            let store = Arc::new(ThrottledStore::new(
                InMemory::new(),
                ThrottleConfig::default(),
            ));
            let db = database(store.clone()).with_paged_checkpoints();
            let write = db.begin().await?;
            write.execute("CREATE TABLE blobs(body BLOB)", ()).await?;
            write
                .execute("INSERT INTO blobs VALUES (zeroblob(262144))", ())
                .await?;
            write.commit().await?;
            let cache = crate::snapshot::ReadCache::default();
            let barrier = Arc::new(Barrier::new(9));
            let mut tasks = JoinSet::new();
            for _ in 0..8 {
                let reader = db.begin_cached_read(&cache).await?;
                let barrier = barrier.clone();
                tasks.spawn(async move {
                    barrier.wait().await;
                    let mut rows = reader
                        .query("SELECT hex(substr(body, -1)) FROM blobs", ())
                        .await?;
                    assert_eq!(rows.next().await?.unwrap().get::<String>(0)?, "00");
                    Ok::<_, Error>(())
                });
            }
            // The executor must drive the page fetch timer even while seven
            // other SQL calls need the same page in the shared snapshot.
            store.config_mut(|config| config.wait_get_per_call = Duration::from_millis(5));
            barrier.wait().await;
            while let Some(result) = tasks.join_next().await {
                result.expect("reader task panicked")?;
            }
            Ok(())
        }
        .await;
        let _ = tx.send(result);
    });
    // A blocked sole runtime worker cannot fire a Tokio timeout of its own.
    let result = rx.recv_timeout(Duration::from_secs(10));
    runtime.shutdown_background();
    result.expect("concurrent SQL readers stalled the only I/O worker")
}

#[cfg(not(target_arch = "wasm32"))]
pub(super) async fn paged_checkpoint_round_trip(
    store: Arc<dyn ObjectStore>,
    prefix: Path,
) -> Result<()> {
    let open = || Database::new(store.clone(), prefix.clone(), KEY).with_paged_checkpoints();
    let writer = open();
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
    open().execute("UPDATE blobs SET id=2", ()).await?;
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
async fn initial_bulk_load_keeps_existing_rows_and_small_commits_inline() -> Result<()> {
    let store = Arc::new(InMemory::new());
    let open = || database(store.clone()).with_paged_checkpoints();
    seed(&open()).await?;
    open()
        .execute("CREATE TABLE padding(body BLOB)", ())
        .await?;
    let load = open().begin_concurrent().await?;
    load.execute("INSERT INTO padding VALUES (zeroblob(1048576))", ())
        .await?;
    let receipt = load.commit().await?;
    let db = open();
    assert!(db.record(receipt.revision).await?.unwrap().is_checkpoint());
    assert_eq!(balance(&db).await?, 10);
    let read = db.begin().await?;
    let row = read
        .query("SELECT length(body) FROM padding", ())
        .await?
        .next()
        .await?
        .unwrap();
    assert_eq!(row.get::<i64>(0)?, 1048576);
    let update = open()
        .execute("UPDATE accounts SET balance = 11", ())
        .await?;
    let record = open().record(update.revision).await?.unwrap();
    assert!(record.inline_payload().is_some());
    assert_eq!(balance(&open()).await?, 11);
    Ok(())
}

#[cfg(not(target_arch = "wasm32"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn incremental_growth_across_a_checkpoint_block_stays_patched() -> Result<()> {
    let db = database(Arc::new(InMemory::new())).with_paged_checkpoints();
    db.execute("CREATE TABLE blocks(body BLOB)", ()).await?;
    for _ in 0..32 {
        let receipt = db
            .execute("INSERT INTO blocks VALUES (zeroblob(3000))", ())
            .await?;
        let record = db.record(receipt.revision).await?.unwrap();
        let Payload::Patch(patch) = record.payload else {
            panic!("a single small insert rewrote the checkpoint");
        };
        if patch.len > crate::patch::CHECKPOINT_RANGE {
            assert!(patch.preserved <= crate::patch::CHECKPOINT_RANGE);
            return Ok(());
        }
    }
    panic!("fixture never crossed a checkpoint block");
}

#[cfg(not(target_arch = "wasm32"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn export_crosses_page_patches_inside_verified_checkpoint_blocks() -> Result<()> {
    let eager = database(Arc::new(InMemory::new()));
    let writer = eager.clone().with_paged_checkpoints();
    let tx = writer.begin().await?;
    tx.execute("CREATE TABLE items(id INTEGER PRIMARY KEY, body BLOB)", ())
        .await?;
    tx.execute(
        "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<100)
        INSERT INTO items SELECT i, randomblob(3200) FROM n",
        (),
    )
    .await?;
    tx.commit().await?;
    let commit = writer
        .execute("UPDATE items SET body=randomblob(3200) WHERE id=38", ())
        .await?;
    let record = writer.record(commit.revision).await?.unwrap();
    assert!(record.is_patch());
    assert!(record.payload_len_hint().unwrap() < crate::patch::CHECKPOINT_RANGE);
    let expected = eager.begin().await?.journal_image()?.bytes()?;
    let tx = writer.begin().await?;
    let file = tx.journal_image()?.patch_file.as_ref().unwrap();
    for (start, end) in [(0, expected.len()), (317, expected.len() - 101)] {
        let chunk = file
            .export_chunk(tx.journal_image()?, start as u64, end - start)
            .await?;
        assert_eq!(&chunk[..], &expected[start..end]);
    }
    // Hydrating a base block around a replaced page must preserve the replacement.
    assert_eq!(tx.journal_image()?.bytes()?, expected);
    let reader = writer.begin_cached_read(&Default::default()).await?;
    let image = reader.journal_image()?;
    let unaligned = image.read_range(&image.file, 317, (expected.len() - 418) as u64)?;
    assert_eq!(unaligned, expected[317..expected.len() - 101]);
    assert!(
        image
            .read_chunk(&image.file, expected.len() as u64 - 3, 4)
            .is_err()
    );
    assert!(image.write_range(317, &[0; 8]).is_err());
    assert!(image.resize(0).is_err());
    assert_eq!(image.bytes()?, expected);
    Ok(())
}

#[cfg(not(target_arch = "wasm32"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn interleaved_pages_reuse_each_authenticated_checkpoint_block() -> Result<()> {
    use crate::patch::{CHECKPOINT_RANGE, RANGE};
    let store = Arc::new(InMemory::new());
    let writer = database(store.clone()).with_paged_checkpoints();
    let tx = writer.begin().await?;
    tx.execute("CREATE TABLE blobs(body BLOB)", ()).await?;
    tx.execute("INSERT INTO blobs VALUES (randomblob(1048576))", ())
        .await?;
    let receipt = tx.commit().await?;
    let path = writer
        .record(receipt.revision)
        .await?
        .unwrap()
        .path(&writer.prefix);
    let original = store.get(&path).await?.bytes().await?;
    let tx = writer.begin().await?;
    let check_page = |block: u64, page: u64| -> Result<()> {
        let offset = block * CHECKPOINT_RANGE + page * RANGE;
        let actual =
            tx.journal_image()?
                .read_chunk(&tx.journal_image()?.file, offset, RANGE as usize)?;
        assert_eq!(
            actual.as_slice(),
            &original[offset as usize..(offset + RANGE) as usize]
        );
        Ok(())
    };
    check_page(2, 0)?;
    check_page(5, 0)?;
    store.delete(&path).await?;
    // All 32 pages are served by the first two authenticated object reads.
    for page in 1..CHECKPOINT_RANGE / RANGE {
        check_page(2, page)?;
        check_page(5, page)?;
    }
    assert!(
        tx.journal_image()?
            .read_chunk(
                &tx.journal_image()?.file,
                7 * CHECKPOINT_RANGE,
                RANGE as usize
            )
            .is_err()
    );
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

#[cfg(not(target_arch = "wasm32"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sparse_writes_and_conflicts_do_not_read_cold_ranges_or_rewrite_the_base() -> Result<()> {
    let store = Arc::new(InMemory::new());
    let fresh = || database(store.clone()).with_paged_checkpoints();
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
    let writer = fresh();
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
    let successor = fresh()
        .execute("UPDATE accounts SET balance=balance WHERE id=7", ())
        .await?;
    assert!(matches!(pending.commit().await, Err(Error::Conflict(_))));
    let correct = fresh();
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
    let eager = database(store.clone());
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
    let tx = eager.restore_transaction(&mut indexed).await?;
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
            .into_history(
                &writer.record(checkpoint.revision + 1).await?.unwrap(),
                base,
                &correct
            )
            .is_err()
    );
    Ok(())
}
