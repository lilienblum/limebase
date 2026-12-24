use super::*;
use object_store::ObjectStoreExt;
use object_store::memory::InMemory;
use std::sync::Arc;

fn db(prefix: &str, key: u8) -> Database {
    Database::new(Arc::new(InMemory::new()), Path::from(prefix), [key; 32])
}

async fn frame(source: &Database, after: Option<Receipt>) -> Result<Bytes> {
    let [_, header, payload] = source
        .change_after(after)
        .await?
        .expect("published change")
        .into_stream_chunks();
    Ok([header, payload].concat().into())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn authenticated_changes_resume_after_partial_delivery() -> Result<()> {
    let source = db("notes", 3).with_paged_checkpoints();
    let tx = source.begin().await?;
    tx.execute("CREATE TABLE notes(body TEXT)", ()).await?;
    tx.execute(
        "CREATE TABLE padding AS SELECT zeroblob(524288) AS body",
        (),
    )
    .await?;
    let first = tx.commit().await?;
    let second = source
        .execute("INSERT INTO notes VALUES ('restored')", ())
        .await?;
    let initial = frame(&source, None).await?;
    let update = frame(&source, Some(first)).await?;
    // Keeping the decoded checkpoint in history must release the large frame.
    let checkpoint = VerifiedChange::from_frame(&source, None, initial.clone())?.record;
    assert!(checkpoint.ranges.is_some());
    assert!(initial.is_unique());
    let patch = VerifiedChange::from_frame(&source, Some(first), update.clone())?.record;
    let inline = patch.inline_payload().expect("inline patch");
    assert!(update.as_ptr_range().contains(&inline.as_ptr()));

    let destination = db("notes", 3).with_paged_checkpoints();
    let mut follower = ReadReplica::open(destination.clone()).await?;
    let empty = follower.database().begin().await?;
    assert!(empty.execute("CREATE TABLE local(x)", ()).await.is_err());
    drop(empty);
    assert!(follower.apply(update.clone()).await.is_err());
    assert!(follower.apply(initial.slice(..HEADER - 1)).await.is_err());
    let mut corrupt = initial.to_vec();
    *corrupt.last_mut().unwrap() ^= 1;
    assert!(follower.apply(corrupt.into()).await.is_err());
    assert_eq!(follower.position(), None);
    assert_eq!(destination.receipt_at(1).await?, None);
    for wrong in [db("another", 3), db("notes", 4)] {
        assert!(
            ReadReplica::open(wrong)
                .await?
                .apply(initial.clone())
                .await
                .is_err()
        );
    }
    assert_eq!(follower.apply(initial).await?, first);
    // The primary's slot can be corrupt even when the payload hash is valid.
    // A signed frame must pass the same patch validation as cold recovery.
    let slot = source.record_path(2);
    let valid = source.store.get(&slot).await?.bytes().await?;
    let mut invalid = Record::decode(&valid, 2)?;
    let crate::storage::Payload::Patch(patch) = &mut invalid.payload else {
        panic!("expected a patch");
    };
    patch.parent.id = uuid::Uuid::new_v4();
    source.store.put(&slot, invalid.encode()?.into()).await?;
    let invalid = frame(&source, Some(first)).await?;
    assert!(follower.apply(invalid).await.is_err());
    assert_eq!(destination.receipt_at(2).await?, None);
    assert_eq!(follower.position(), Some(first));
    source.store.put(&slot, valid.into()).await?;

    let record = source.record(2).await?.unwrap();
    assert!(record.inline_payload().is_some());
    assert_eq!(update.len(), HEADER + record.encode()?.len());
    let with_trailing_bytes = [update.as_ref(), &[0]].concat().into();
    assert!(follower.apply(with_trailing_bytes).await.is_err());
    let mut follower = ReadReplica::open(destination.clone()).await?;
    assert_eq!(follower.position(), Some(first));
    assert_eq!(follower.apply(update).await?, second);
    assert!(
        destination
            .store
            .head(&record.path(&destination.prefix))
            .await
            .is_err()
    );
    let follower = ReadReplica::open(destination).await?;
    let snapshot = follower.database().begin().await?;
    let mut rows = snapshot.query("SELECT body FROM notes", ()).await?;
    assert_eq!(rows.next().await?.unwrap().get::<String>(0)?, "restored");
    drop(rows);
    drop(snapshot);
    assert!(source.change_after(Some(second)).await?.is_none());
    assert!(matches!(
        source
            .change_after(Some(Receipt {
                revision: 1,
                id: second.id
            }))
            .await,
        Err(Error::Conflict(1))
    ));
    let tx = follower.database().begin().await?;
    assert!(
        tx.execute("UPDATE notes SET body = 'local'", ())
            .await
            .is_err()
    );
    assert!(matches!(tx.commit().await, Err(Error::ReadOnly)));
    Ok(())
}

#[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
#[tokio::test]
async fn regrouped_retries_keep_every_verified_receipt() -> Result<()> {
    let source = db("regroup", 3).with_paged_checkpoints();
    let first = source.execute("CREATE TABLE counts(n INTEGER)", ()).await?;
    let disk = db("regroup", 3).with_paged_checkpoints();
    let mut installed = ReadReplica::open(disk.clone()).await?;
    installed.apply(frame(&source, None).await?).await?;
    // The second handle represents a caller cancelled just before a group
    // append completed. Its transport still starts from the previous receipt.
    let mut retry = ReadReplica::open(disk.clone()).await?;
    let mut receipts = vec![first];
    let mut frames = Vec::new();
    for n in 1..=6 {
        let after = receipts.last().copied();
        receipts.push(source.execute("INSERT INTO counts VALUES (?)", [n]).await?);
        frames.push(frame(&source, after).await?);
    }
    // A concurrently installed group can contain the retrying receiver's next slot.
    let slots: Vec<Bytes> = frames[..4]
        .iter()
        .zip(&receipts)
        .map(|(frame, receipt)| {
            VerifiedChange::from_frame(&disk, Some(*receipt), frame.clone())
                .map(|change| change.slot)
        })
        .collect::<Result<_>>()?;
    disk.create_immutable(
        &disk.record_path(receipts[1].revision),
        crate::commit_group::encode(&disk, receipts[1].revision, &slots)?,
    )
    .await?;
    for (frame, receipt) in frames.into_iter().zip(&receipts[1..]) {
        assert_eq!(retry.apply(frame).await?, *receipt);
    }
    let reopened = ReadReplica::open(disk.clone()).await?;
    assert_eq!(reopened.position(), Some(receipts[6]));
    let first_group = disk
        .physical_group(disk.store.as_ref(), receipts[1].revision)
        .await?
        .unwrap();
    let second_group = disk
        .physical_group(disk.store.as_ref(), receipts[5].revision)
        .await?
        .unwrap();
    assert_eq!(first_group.end(), receipts[4].revision);
    assert_eq!(second_group.end(), receipts[5].revision);
    let local = ReadReplica::local_handle(&source, disk.store.clone()).with_paged_checkpoints();
    let _ = ReadReplica::resume_for(&source, local.clone()).await?;
    local.check_replica_storage(receipts[6]).await?;
    for receipt in receipts {
        assert_eq!(disk.receipt_at(receipt.revision).await?, Some(receipt));
    }
    Ok(())
}

#[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn post_seed_group_survives_directory_eviction_and_reopen() -> Result<()> {
    let source = db("seed-window", 3).with_paged_checkpoints();
    source.execute("CREATE TABLE notes(n INTEGER)", ()).await?;
    let seed = source
        .execute("CREATE TABLE counter(n INTEGER)", ())
        .await?;
    let store = Arc::new(InMemory::new());
    let local = || ReadReplica::on_demand_handle(&source, store.clone()).with_read_cache_bytes(0);
    let mut replica = ReadReplica::resume_for(&source, local()).await?;
    assert_eq!(replica.seed_from(&source).await?, Some(seed));

    let mut after = seed;
    let mut batch = Vec::new();
    let mut receipts = Vec::new();
    for sql in [
        "INSERT INTO notes VALUES (1)",
        "INSERT INTO notes VALUES (2)",
        "INSERT INTO counter VALUES (0)",
    ] {
        let tip = source.execute(sql, ()).await?;
        batch.push(VerifiedChange::from_frame(
            replica.database(),
            Some(after),
            frame(&source, Some(after)).await?,
        )?);
        receipts.push(tip);
        after = tip;
    }
    let slots: Vec<_> = batch.into_iter().map(|change| change.slot).collect();
    let db = replica.database();
    db.create_immutable(
        &db.record_path(receipts[0].revision),
        crate::commit_group::encode(db, receipts[0].revision, &slots)?,
    )
    .await?;
    let mut replica = ReadReplica::resume_for(&source, local()).await?;
    let interior = receipts[1];
    // Single publications in the same local journal evict its early group.
    for _ in 0..=crate::commit_group::WINDOW * 2 {
        let tip = source.execute("UPDATE counter SET n=n+1", ()).await?;
        replica.apply(frame(&source, Some(after)).await?).await?;
        after = tip;
    }
    assert!(
        replica
            .database()
            .known_group(interior.revision)
            .0
            .is_none()
    );
    assert_eq!(
        replica.database().receipt_at(interior.revision).await?,
        Some(interior)
    );
    drop(replica);

    let replica = ReadReplica::resume_for(&source, local()).await?;
    assert_eq!(replica.position(), Some(after));
    let cached = source.clone().with_replica_cache(replica.database())?;
    let group = cached
        .canonical_group(replica.database().store.as_ref(), interior.revision)
        .await?
        .unwrap();
    assert_eq!(
        (group.start, group.end()),
        (receipts[0].revision, receipts[2].revision)
    );
    assert_eq!(cached.receipt_at(interior.revision).await?, Some(interior));
    let tx = replica.database().begin().await?;
    let mut rows = tx.query("SELECT sum(n) FROM notes", ()).await?;
    assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 3);
    Ok(())
}
