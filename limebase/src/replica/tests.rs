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
