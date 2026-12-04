use super::*;
use object_store::ObjectStoreExt;

#[tokio::test]
async fn warm_readers_follow_commits_and_keep_open_transactions_pinned() -> Result<()> {
    let store = Arc::new(InMemory::new());
    let writer = database(store.clone());
    seed(&writer).await?;
    let reader = database(store);
    let pinned = reader.begin().await?;
    let old_history = reader.read_cache.lock().unwrap().clone();
    writer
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn invalid_new_patch_never_advances_a_warm_cache() -> Result<()> {
    let store = Arc::new(InMemory::new());
    let writer = database(store.clone()).with_paged_checkpoints();
    seed_accounts(&writer, true).await?;
    let reader = database(store.clone());
    assert_eq!(balance(&reader).await?, 10);
    let receipt = writer
        .execute("UPDATE accounts SET balance = 12", ())
        .await?;
    let path = writer.record_path(receipt.revision);
    let bytes = store.get(&path).await?.bytes().await?;
    let mut record = Record::decode(&bytes, receipt.revision)?;
    let Payload::Patch(patch) = &mut record.payload else {
        panic!("expected a patch")
    };
    let mut damaged = patch.inline.as_ref().expect("inline update").to_vec();
    damaged[0] ^= 1;
    patch.inline = Some(damaged.into());
    store.put(&path, record.encode()?.into()).await?;
    assert!(matches!(reader.begin().await, Err(Error::Invalid(_))));
    assert_eq!(reader.read_cache.lock().unwrap().revision(), 1);
    store.put(&path, bytes.into()).await?;
    assert_eq!(balance(&reader).await?, 12);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disposable_checkpoint_index_survives_restarts_and_cache_loss() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let store = Arc::new(InMemory::new());
    let open = || database(store.clone()).with_checkpoint_index(dir.path());
    let writer = database(store.clone()).with_paged_checkpoints();
    seed_accounts(&writer, true).await?;
    assert_eq!(balance(&open()).await?, 10);
    let file = std::fs::read_dir(dir.path())?.next().unwrap()?.path();
    let saved = std::fs::read(&file)?;

    // Another process appends a patch after the saved checkpoint.
    writer
        .execute("UPDATE accounts SET balance = 30", ())
        .await?;
    assert_eq!(balance(&open()).await?, 30);
    assert_eq!(std::fs::read(&file)?, saved);
    let other = database(Arc::new(InMemory::new())).with_checkpoint_index(dir.path());
    other
        .execute("CREATE TABLE accounts AS SELECT 70 AS balance", ())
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
    let mut record = db.record(1).await?.unwrap();
    record.receipt.revision = 2;
    let encoded = record.encode()?;
    let (body, payload) = encoded.split_last_chunk::<2>().unwrap();
    assert_eq!(*payload, [0x52, 0]);
    // A checkpoint at old tag 4 is an unknown field in the current schema.
    let old_checkpoint = [0x08, 1, 0x22, 0];
    let versioned_checkpoint = [0x48, 1, 0x22, 0];
    for malformed in [&[][..], &old_checkpoint, &versioned_checkpoint] {
        store.put(&slot, [body, malformed].concat().into()).await?;
        assert!(
            matches!(reopen().begin().await, Err(Error::Invalid(message)) if message.contains("missing payload"))
        );
    }
    store.delete(&slot).await?;
    let path = db
        .prefix
        .clone()
        .join("images")
        .join(receipt.id.to_string());
    store.put(&path, vec![0; 512].into()).await?;
    assert!(matches!(reopen().begin().await, Err(Error::Invalid(_))));
    store.delete(&path).await?;
    assert!(matches!(reopen().begin().await, Err(Error::Storage(_))));
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn recovery_rejects_incorrect_patch_linkage() -> Result<()> {
    let store = Arc::new(InMemory::new());
    let db = database(store.clone()).with_paged_checkpoints();
    seed_accounts(&db, true).await?;
    db.execute("UPDATE accounts SET balance = 20", ()).await?;
    let mut record = db.record(2).await?.unwrap();
    let Payload::Patch(patch) = &mut record.payload else {
        panic!("expected a patch");
    };
    patch.parent.id = Uuid::new_v4();
    store
        .put(&db.record_path(2), record.encode()?.into())
        .await?;
    assert!(
        matches!(db.begin().await, Err(Error::Invalid(message)) if message.contains("wrong patch parent"))
    );
    Ok(())
}

#[cfg(not(target_arch = "wasm32"))]
#[tokio::test]
async fn concurrent_commit_survives_loss_of_all_nodes_and_cleanup() -> Result<()> {
    let bucket = tempfile::tempdir()?;
    let open = || database(file_store(bucket.path())).with_cleanup_tracking();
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

    let tx = primary.begin_concurrent().await?;
    tx.execute("UPDATE accounts SET balance = balance + 2", ())
        .await?;
    tx.execute("UPDATE accounts SET balance = balance + 3", ())
        .await?;
    let winner = tx.commit().await?;
    assert_eq!(winner.revision, 2);
    assert!(matches!(loser.publish().await, Err(Error::Conflict(2))));
    let report = primary.cleanup_uploads(false).await?;
    assert_eq!((report.unreachable, report.published), (1, 1));
    assert!(primary.store.head(&orphan).await.is_ok());
    let mut rows = pinned.query("SELECT balance FROM accounts", ()).await?;
    assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 10);
    drop(rows);
    drop((primary, pinned, loser));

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
