use super::*;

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
async fn sparse_writes_and_takeovers_do_not_read_cold_ranges_or_rewrite_the_base() -> Result<()> {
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
