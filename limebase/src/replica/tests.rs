use super::*;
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

#[cfg(feature = "cluster")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cold_repair_verifies_the_whole_lineage_before_replacing_a_slot() -> Result<()> {
    use object_store::throttle::{ThrottleConfig, ThrottledStore};
    use std::time::Duration;

    let source = db("data", 3).with_paged_checkpoints();
    let first = source
        .execute("CREATE TABLE counter(n INTEGER)", ())
        .await?;
    let disk = Arc::new(ThrottledStore::new(
        InMemory::new(),
        ThrottleConfig::default(),
    ));
    let local = || ReadReplica::on_demand_handle(&source, disk.clone());
    let mut mirror = ReadReplica::resume_for(&source, local()).await?;
    mirror.seed_from(&source).await?;
    let tip = source.execute("INSERT INTO counter VALUES (6)", ()).await?;
    mirror.catch_up_from(&source).await?;
    drop(mirror);
    let seed_path = crate::ReplicaBase::slot_path(&source, first.revision);
    let tip_path = source.record_path(tip.revision);
    let damaged = Bytes::from_static(b"bad");
    disk.put(&seed_path, damaged.clone().into()).await?;

    // A valid signed seed can still have a later slot on a different lineage.
    let other = db("data", 3);
    other.execute("CREATE TABLE counter(n INTEGER)", ()).await?;
    let fork = other.execute("INSERT INTO counter VALUES (9)", ()).await?;
    let fork_bytes = other.record_bytes(fork.revision).await?.unwrap();
    disk.put(&tip_path, fork_bytes.clone().into()).await?;
    let reader = local();
    assert!(
        ReadReplica::resume_cluster(&source, reader.clone())
            .await
            .is_err()
    );
    assert_eq!(disk.get(&seed_path).await?.bytes().await?, damaged);
    assert_eq!(disk.get(&tip_path).await?.bytes().await?, fork_bytes);
    assert!(matches!(reader.begin().await, Err(Error::ReplicaWarming)));

    disk.put(&tip_path, damaged.clone().into()).await?;
    let image = source
        .record(first.revision)
        .await?
        .unwrap()
        .path(&source.prefix);
    let original = source.store.get(&image).await?.bytes().await?;
    source.store.put(&image, damaged.clone().into()).await?;
    assert!(
        ReadReplica::resume_cluster(&source, reader.clone())
            .await
            .is_err()
    );
    assert_eq!(disk.get(&seed_path).await?.bytes().await?, damaged);
    assert_eq!(disk.get(&tip_path).await?.bytes().await?, damaged);
    source.store.put(&image, original.into()).await?;

    // An interrupted replacement has no public cursor. A new start can repair
    // both a staged checkpoint slot and the live tail from the same anchor.
    disk.config_mut(|cfg| cfg.wait_put_per_call = Duration::from_secs(30));
    assert!(
        tokio::time::timeout(
            Duration::from_millis(100),
            ReadReplica::resume_cluster(&source, reader.clone())
        )
        .await
        .is_err()
    );
    assert!(!reader.replica_available());
    disk.config_mut(|cfg| *cfg = ThrottleConfig::default());
    let repaired = ReadReplica::resume_cluster(&source, reader.clone()).await?;
    assert_eq!(repaired.position(), Some(tip));
    assert!(reader.replica_available());
    assert_eq!(
        disk.get(&seed_path).await?.bytes().await?,
        source.record_bytes(first.revision).await?.unwrap()
    );
    assert_eq!(
        disk.get(&tip_path).await?.bytes().await?,
        source.record_bytes(tip.revision).await?.unwrap()
    );
    assert_eq!(
        ReadReplica::resume_for(&source, local()).await?.position(),
        Some(tip)
    );

    let last = source.execute("UPDATE counter SET n=7", ()).await?;
    let mut mirror = ReadReplica::resume_for(&source, local()).await?;
    mirror.catch_up_from(&source).await?;
    let last_path = source.record_path(last.revision);
    disk.delete(&tip_path).await?;
    // A gap followed by a genuinely different slot must not release readers.
    let fork_tail = other.execute("UPDATE counter SET n=8", ()).await?;
    disk.put(
        &last_path,
        other
            .record_bytes(fork_tail.revision)
            .await?
            .unwrap()
            .into(),
    )
    .await?;
    let reader = local();
    assert!(
        ReadReplica::resume_cluster(&source, reader.clone())
            .await
            .is_err()
    );
    assert!(!reader.replica_available());
    assert!(matches!(
        disk.head(&tip_path).await,
        Err(object_store::Error::NotFound { .. })
    ));

    // The same gap followed by a bit flip in a signed receipt is repairable.
    let mut torn = source.record(last.revision).await?.unwrap();
    assert!(torn.is_patch());
    torn.receipt.id = uuid::Uuid::from_u128(torn.receipt.id.as_u128() ^ 1);
    disk.put(&last_path, torn.encode()?.into()).await?;
    let repaired = ReadReplica::resume_cluster(&source, reader.clone()).await?;
    assert_eq!(repaired.position(), Some(last));
    assert!(reader.replica_available());
    Ok(())
}

#[cfg(feature = "cluster")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn local_mirror_reuses_only_a_confirmed_inline_successor() -> Result<()> {
    use object_store::throttle::{ThrottleConfig, ThrottledStore};
    use std::time::Duration;

    let store = Arc::new(ThrottledStore::new(
        InMemory::new(),
        ThrottleConfig::default(),
    ));
    let db = Database::new(store.clone(), Path::from("data"), [3; 32]).with_paged_checkpoints();
    let mut election = crate::ClusterElection::new(
        &db,
        Path::from("cluster"),
        "writer".into(),
        Duration::from_secs(30),
    )?;
    let grant = election.tick(true).await?.leadership.unwrap();
    let (writer, _) = grant.adopt(&db).await?;
    let before = writer.execute("CREATE TABLE notes(body TEXT)", ()).await?;
    let tx = writer.begin().await?;
    tx.execute("INSERT INTO notes VALUES ('durable')", ())
        .await?;
    let prepared = tx.prepare().await?;
    assert!(
        writer
            .change_for_local_mirror(Some(before))
            .await?
            .is_none()
    );
    let committed = prepared.publish().await?;
    let expected = writer
        .change_after(Some(before))
        .await?
        .unwrap()
        .into_stream_chunks();

    store.config_mut(|cfg| cfg.wait_get_per_call = Duration::from_secs(30));
    let frame = tokio::time::timeout(
        Duration::from_secs(1),
        writer.change_for_local_mirror(Some(before)),
    )
    .await
    .unwrap()?
    .unwrap();
    assert_eq!(frame.receipt(), committed);
    assert_eq!(frame.into_stream_chunks(), expected);
    store.config_mut(|cfg| cfg.wait_get_per_call = Duration::ZERO);

    let other = Receipt {
        id: uuid::Uuid::new_v4(),
        ..before
    };
    assert!(matches!(
        writer.change_for_local_mirror(Some(other)).await,
        Err(Error::Conflict(_))
    ));
    let later = writer
        .execute("INSERT INTO notes VALUES ('later')", ())
        .await?;
    assert_eq!(
        writer
            .change_for_local_mirror(Some(before))
            .await?
            .unwrap()
            .receipt(),
        committed
    );
    assert_eq!(
        writer
            .change_for_local_mirror(Some(committed))
            .await?
            .unwrap()
            .receipt(),
        later
    );
    Ok(())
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
