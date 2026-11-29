use super::{balance, database, seed};
use crate::Error;
use object_store::memory::InMemory;
use std::{sync::Arc, time::Duration};

#[tokio::test]
async fn crashed_owner_and_prepared_write_are_fenced_across_restarts() -> crate::Result<()> {
    let store = Arc::new(InMemory::new());
    let open = || database(store.clone());
    let standalone = open();
    seed(&standalone).await?;
    let old_tx = standalone.begin().await?;
    old_tx.execute("UPDATE accounts SET balance=99", ()).await?;
    let prepared = old_tx.prepare().await?;
    let first = open().promote(None).await?;
    assert!(matches!(prepared.publish().await, Err(Error::Conflict(2))));
    assert!(matches!(
        standalone
            .execute("UPDATE accounts SET balance=99", ())
            .await,
        Err(Error::Fenced { .. })
    ));
    let a = open().with_primary_epoch(first);
    a.execute("UPDATE accounts SET balance=20", ()).await?;
    let dir = tempfile::tempdir()?;
    let indexed = open()
        .with_checkpoint_index(dir.path())
        .with_primary_epoch(first);
    assert_eq!(balance(&indexed).await?, 20);
    let next = open().promote(Some(first)).await?;
    assert!(matches!(
        open().promote(Some(first)).await,
        Err(Error::Fenced { .. })
    ));
    assert!(matches!(
        indexed.execute("UPDATE accounts SET balance=99", ()).await,
        Err(Error::Fenced { .. })
    ));
    let b = open()
        .with_checkpoint_index(dir.path())
        .with_primary_epoch(next);
    assert_eq!(balance(&b).await?, 20);
    b.execute("UPDATE accounts SET balance=30", ()).await?;
    assert_eq!(open().primary_epoch().await?, Some(next));
    assert_eq!(balance(&open()).await?, 30);
    Ok(())
}

#[tokio::test]
async fn handoff_drains_admitted_writes_before_publishing_successor() -> crate::Result<()> {
    let db = database(Arc::new(InMemory::new()));
    let epoch = db.promote(None).await?;
    let owner = db.clone().with_primary_epoch(epoch);
    seed(&owner).await?;
    let tx = owner.begin().await?;
    tx.execute("UPDATE accounts SET balance=42", ()).await?;
    let mut handoff = Box::pin(owner.handoff());
    assert!(
        tokio::time::timeout(Duration::from_millis(20), &mut handoff)
            .await
            .is_err()
    );
    let current = tokio::time::timeout(Duration::from_secs(2), owner.primary_epoch())
        .await
        .expect("epoch lookup should finish while handoff drains")?;
    assert_eq!(current, Some(epoch));
    let last = tx.commit().await?;
    let successor = handoff.await?;
    assert_eq!(successor.revision, last.revision + 1);
    assert!(matches!(
        owner.execute("UPDATE accounts SET balance=0", ()).await,
        Err(Error::Fenced { .. })
    ));
    let replacement = db.with_primary_epoch(successor);
    assert_eq!(balance(&replacement).await?, 42);
    Ok(())
}

#[tokio::test]
async fn metadata_epoch_checks_preserve_verified_snapshot_caching() -> crate::Result<()> {
    use object_store::ObjectStore;

    let store = Arc::new(InMemory::new());
    let writer = database(store.clone());
    seed(&writer).await?;
    let epoch = writer.promote(None).await?;
    let checkpoint = writer.prefix.child("images").child(epoch.id.to_string());
    let bytes = store.get(&checkpoint).await?.bytes().await?;
    store.put(&checkpoint, b"corrupt".as_slice().into()).await?;

    let reader = database(store.clone());
    assert_eq!(reader.cluster_epoch().await?, Some(epoch));
    assert!(matches!(
        reader.primary_epoch().await,
        Err(Error::Invalid(_))
    ));

    store.put(&checkpoint, bytes.into()).await?;
    assert_eq!(balance(&reader).await?, 10);
    // This warm read must use the encrypted bytes verified by the first SQL open.
    store.delete(&checkpoint).await?;
    assert_eq!(balance(&reader).await?, 10);
    Ok(())
}

#[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
#[tokio::test]
async fn pinned_sql_and_ownership_scans_ignore_caches_advanced_after_the_pin() -> crate::Result<()>
{
    use crate::{Database, History};
    use std::sync::Mutex;

    let store = Arc::new(InMemory::new());
    let hints = tempfile::tempdir()?;
    let db = database(store.clone())
        .with_paged_checkpoints()
        .with_checkpoint_index(hints.path());
    seed(&db).await?;
    let (_, base) = db.scan_history(&db.read_cache).await?;
    let revision = base.revision();
    db.read_cache.lock().unwrap().remember(base.clone());
    db.epoch_cache.lock().unwrap().remember(base.clone());

    // A redb read transaction retains the old objects while these live caches
    // are shared by all requests. Fork the objects at exactly this revision so
    // the writer can finish before the pinned reader gets to poll either scan.
    let pinned = Database {
        store: Arc::new(store.fork()),
        ..db.clone()
    };
    let sql = pinned.pinned_history_scan(&pinned.read_cache);
    let ownership = pinned.pinned_history_scan(&pinned.epoch_cache);
    let cold = pinned.pinned_history_scan(&Mutex::new(History::default()));
    let mut group = db.try_publication_group(None, None).await?.unwrap();
    for _ in 0..2 {
        let tx = group.begin_next().await?;
        tx.execute("UPDATE accounts SET balance=balance+1", ())
            .await?;
        group.stage(tx).await?;
    }
    group.publish().await?;
    db.begin().await?;
    let (tip, _) = db.ownership_head().await?.unwrap();
    // The disk hint is mutable independently of the pinned quorum objects.
    db.checkpoint_index.as_ref().unwrap().save(tip).await;
    assert_eq!(db.read_cache.lock().unwrap().revision(), revision + 2);
    assert_eq!(db.epoch_cache.lock().unwrap().revision(), revision + 2);
    for scan in [sql, ownership, cold] {
        assert_eq!(scan.await?.1.revision(), revision);
    }

    // A group already known *before* a pin must still be present there. A
    // missing acknowledged group is corruption, even on the scoped path.
    let missing = pinned.pinned_history_scan(&Mutex::new(base)).await;
    assert!(
        matches!(missing, Err(Error::Invalid(reason)) if reason.contains("missing or changed publication group"))
    );
    Ok(())
}
