use super::*;
use crate::ClusterElection;
use object_store::{memory::InMemory, throttle::ThrottledStore};
use std::{sync::atomic::AtomicBool, time::Duration};

async fn grant(db: &Database, allowed: Arc<AtomicBool>) -> Result<ClusterLeadership> {
    let mut election =
        ClusterElection::new(db, "deploy".into(), "one".into(), Duration::from_secs(30))?;
    Ok(election
        .tick(true)
        .await?
        .leadership
        .unwrap()
        .with_local_admission(Arc::new(move || allowed.load(Ordering::Acquire))))
}

async fn count(db: &Database) -> Result<i64> {
    let tx = db.begin().await?;
    let mut rows = tx.query("SELECT count(*) FROM items", ()).await?;
    Ok(rows.next().await?.unwrap().get(0)?)
}

#[tokio::test]
async fn live_upload_uses_the_renewed_grant_and_expiry_requires_a_bucket_check() -> Result<()> {
    let store = Arc::new(ThrottledStore::new(InMemory::new(), Default::default()));
    let authority = Database::new(store.clone(), "orders".into(), [42; 32]);
    let disk = tempfile::tempdir()?;
    let allowed = Arc::new(AtomicBool::new(true));
    let lease = grant(&authority, allowed.clone()).await?;
    let (writer, _) = lease.adopt_local(&authority, disk.path()).await?;
    let schema = writer.execute("CREATE TABLE items(n)", ()).await?;
    store.config_mut(|c| c.wait_get_per_call = Duration::from_secs(60));
    let synced = tokio::time::timeout(Duration::from_secs(2), writer.flush_local_commits())
        .await
        .expect("a warm inline commit issued a bucket GET")?;
    assert_eq!(synced, schema);
    let order = writer.execute("INSERT INTO items VALUES (1)", ()).await?;
    allowed.store(false, Ordering::Release);
    assert!(
        tokio::time::timeout(Duration::from_millis(100), writer.flush_local_commits())
            .await
            .is_err()
    );
    assert_eq!(writer.synced_local_position(), Some(schema));
    store.config_mut(|c| *c = Default::default());
    assert_eq!(authority.receipt_at(order.revision).await?, None);
    assert_eq!(writer.flush_local_commits().await?, order);
    assert_eq!(authority.receipt_at(order.revision).await?, Some(order));
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn local_acknowledgment_survives_stalled_bucket_and_restart() -> Result<()> {
    let remote = Arc::new(ThrottledStore::new(InMemory::new(), Default::default()));
    let authority =
        Database::new(remote.clone(), "notes".into(), [42; 32]).with_paged_checkpoints();
    let dir = tempfile::tempdir()?;
    let allowed = Arc::new(AtomicBool::new(true));
    let grant = grant(&authority, allowed.clone()).await?;
    let (writer, epoch) = grant.adopt_local(&authority, dir.path()).await?;
    let schema = writer.execute("CREATE TABLE items(data BLOB)", ()).await?;
    let mut notices = authority.subscribe_publications();
    assert_eq!(authority.receipt_at(schema.revision).await?, None);
    assert_eq!(writer.flush_local_commits().await?, schema);
    assert!(notices.has_changed().unwrap());
    notices.borrow_and_update();

    remote.config_mut(|c| {
        c.wait_get_per_call = Duration::from_secs(60);
        c.wait_put_per_call = Duration::from_secs(60);
    });
    let pending = tokio::time::timeout(Duration::from_secs(4), async {
        assert_eq!(writer.flush_local_commits().await?, schema);
        let tx = writer.begin_concurrent().await?;
        tx.execute("INSERT INTO items VALUES (randomblob(262144))", ())
            .await?;
        let pending = tx.commit().await?;
        assert_eq!(count(&writer).await?, 1);
        assert_eq!(writer.synced_local_position(), Some(schema));
        Ok::<_, Error>(pending)
    })
    .await
    .expect("a warm local writer waited for the bucket")?;
    remote.config_mut(|c| *c = Default::default());
    assert_eq!(authority.receipt_at(pending.revision).await?, None);
    allowed.store(false, Ordering::Release);
    assert!(matches!(
        writer.begin_concurrent().await,
        Err(Error::Fenced { .. })
    ));
    drop(writer);

    // Simulate same-term re-adoption after a transient election error.
    allowed.store(true, Ordering::Release);
    let (reopened, adopted) = grant.adopt_local(&authority, dir.path()).await?;
    assert_eq!(adopted, epoch);
    assert_eq!(reopened.synced_local_position(), Some(pending));
    assert_eq!(authority.receipt_at(pending.revision).await?, Some(pending));
    assert_eq!(count(&authority).await?, 1);
    let later = reopened
        .execute("INSERT INTO items VALUES ('after restart')", ())
        .await?;
    assert_eq!(reopened.flush_local_commits().await?, later);
    assert_eq!(count(&authority).await?, 2);
    Ok(())
}

async fn successor(authority: &Database) -> Result<ClusterLeadership> {
    let mut election = ClusterElection::new(
        authority,
        "deploy".into(),
        "two".into(),
        Duration::from_millis(10),
    )?;
    election.tick(false).await?;
    tokio::time::sleep(Duration::from_millis(15)).await;
    Ok(election
        .tick(true)
        .await?
        .leadership
        .unwrap()
        .with_local_admission(Arc::new(|| true)))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bucket_mode_drains_the_prior_epoch_and_pruning_waits_for_local_readers() -> Result<()> {
    let authority =
        Database::new(Arc::new(InMemory::new()), "notes".into(), [37; 32]).with_paged_checkpoints();
    let dir = tempfile::tempdir()?;
    let allowed = Arc::new(AtomicBool::new(true));
    let (writer, epoch) = grant(&authority, allowed.clone())
        .await?
        .adopt_local(&authority, dir.path())
        .await?;
    writer.execute("CREATE TABLE items(data)", ()).await?;
    let pending = writer
        .execute("INSERT INTO items VALUES ('preserved')", ())
        .await?;
    let old_dir = epoch_directory(&authority, dir.path(), epoch);
    assert_eq!(authority.receipt_at(pending.revision).await?, None);
    allowed.store(false, Ordering::Release);
    let new = successor(&authority).await?;
    let (bucket, next_epoch) = new.adopt_after_draining(&authority, dir.path()).await?;
    assert_eq!(authority.receipt_at(pending.revision).await?, Some(pending));
    assert_eq!(count(&bucket).await?, 1);
    assert_eq!(next_epoch.revision, pending.revision + 1);
    let namespace = old_dir.parent().unwrap();
    prune::prune(&authority, namespace, next_epoch).await?;
    assert!(old_dir.try_exists()?);
    drop(writer);
    prune::prune(&authority, namespace, next_epoch).await?;
    assert!(!old_dir.try_exists()?);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn returning_writer_cannot_upload_over_a_successor_and_retains_divergent_tail() -> Result<()>
{
    let authority = Database::new(Arc::new(InMemory::new()), "notes".into(), [21; 32]);
    let old_disk = tempfile::tempdir()?;
    let new_disk = tempfile::tempdir()?;
    let allowed = Arc::new(AtomicBool::new(true));
    let (writer, epoch) = grant(&authority, allowed.clone())
        .await?
        .adopt_local(&authority, old_disk.path())
        .await?;
    let old_receipt = writer.execute("CREATE TABLE local_only(value)", ()).await?;
    let old_dir = epoch_directory(&authority, old_disk.path(), epoch);
    allowed.store(false, Ordering::Release);
    let new = successor(&authority).await?;
    let (next_writer, next_epoch) = new.adopt_local(&authority, new_disk.path()).await?;
    assert_eq!(next_epoch.revision, old_receipt.revision);
    assert!(matches!(
        writer.flush_local_commits().await,
        Err(Error::Fenced { .. })
    ));
    // Even a grant that still appears live cannot publish through the
    // successor's immutable transfer slot or confirm the abandoned write.
    allowed.store(true, Ordering::Release);
    assert!(writer.flush_local_commits().await.is_err());
    assert_eq!(writer.synced_local_position(), Some(epoch));
    assert!(matches!(writer.begin().await, Err(Error::Fenced { .. })));
    assert_eq!(
        authority.receipt_at(old_receipt.revision).await?,
        Some(next_epoch)
    );
    drop(writer);
    prune::prune(&authority, old_dir.parent().unwrap(), next_epoch).await?;
    assert!(old_dir.try_exists()?);
    assert!(
        next_writer
            .begin()
            .await?
            .query("SELECT * FROM local_only", ())
            .await
            .is_err()
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn expired_during_local_fsync_returns_an_uncertain_outcome() -> Result<()> {
    let authority = Database::new(Arc::new(InMemory::new()), "notes".into(), [21; 32]);
    let disk = tempfile::tempdir()?;
    let allowed = Arc::new(AtomicBool::new(true));
    let (writer, _) = grant(&authority, allowed.clone())
        .await?
        .adopt_local(&authority, disk.path())
        .await?;
    *writer.publications.local_sync_probe.lock().unwrap() = Some(Arc::new(move |path, _file| {
        if path.extension().is_some_and(|ext| ext == "log") {
            allowed.store(false, Ordering::Release);
        }
        Ok(())
    }));
    let err = writer.execute("CREATE TABLE t(n)", ()).await.unwrap_err();
    let Error::OutcomeUnknown { receipt, .. } = err else {
        panic!("expected an uncertain outcome, got {err}")
    };
    assert_eq!(writer.receipt_at(receipt.revision).await?, Some(receipt));
    assert!(matches!(writer.begin().await, Err(Error::Fenced { .. })));
    Ok(())
}

fn pause_next_bucket_append(
    authority: &Database,
) -> (
    tokio::sync::oneshot::Receiver<()>,
    std::sync::mpsc::Sender<()>,
) {
    let (started, waiting) = tokio::sync::oneshot::channel();
    let started = std::sync::Mutex::new(Some(started));
    let (release, released) = std::sync::mpsc::channel();
    let released = std::sync::Mutex::new(released);
    *authority.publications.local_sync_probe.lock().unwrap() = Some(Arc::new(move |path, _| {
        if path.extension().is_some_and(|ext| ext == "log")
            && let Some(started) = started.lock().unwrap().take()
        {
            let _ = started.send(());
            released
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(10))
                .unwrap();
        }
        Ok(())
    }));
    (waiting, release)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn next_bucket_group_includes_orders_committed_during_an_earlier_put() -> Result<()> {
    let bucket = tempfile::tempdir()?;
    let authority = Database::new_local(
        Arc::new(crate::open_local_store(bucket.path())?),
        "orders".into(),
        [13; 32],
    )
    .with_paged_checkpoints();
    let disk = tempfile::tempdir()?;
    let lease = grant(&authority, Arc::new(AtomicBool::new(true))).await?;
    let (writer, _) = lease.adopt_local(&authority, disk.path()).await?;
    writer.execute("CREATE TABLE items(n)", ()).await?;
    while writer.attempted_revision() < commit_group::WINDOW + 1 {
        writer.execute("INSERT INTO items VALUES (0)", ()).await?;
    }
    let (started, release) = pause_next_bucket_append(&authority);
    let flush = {
        let writer = writer.clone();
        tokio::spawn(async move { writer.flush_local_commits().await })
    };
    tokio::time::timeout(Duration::from_secs(10), started)
        .await
        .unwrap()
        .unwrap();
    let paid = writer.execute("INSERT INTO items VALUES (1)", ()).await?;
    release.send(()).unwrap();
    assert_eq!(flush.await.unwrap()?, paid);
    let group = authority
        .physical_group(authority.store.as_ref(), commit_group::WINDOW + 1)
        .await?
        .unwrap();
    assert_eq!(group.end(), paid.revision);
    assert_eq!(authority.receipt_at(paid.revision).await?, Some(paid));
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bucket_packs_whole_windows_and_reconciles_a_cancelled_put_of_another_size() -> Result<()> {
    let bucket = tempfile::tempdir()?;
    let authority = Database::new_local(
        Arc::new(crate::open_local_store(bucket.path())?),
        "orders".into(),
        [13; 32],
    )
    .with_paged_checkpoints();
    let disk = tempfile::tempdir()?;
    let lease = grant(&authority, Arc::new(AtomicBool::new(true))).await?;
    let (writer, epoch) = lease.adopt_local(&authority, disk.path()).await?;
    let dir = epoch_directory(&authority, disk.path(), epoch);
    let (_, base) = authority.scan_history(&authority.epoch_cache).await?;
    let alternate = lease.open_journal(&authority, &dir, epoch, base).await?;
    let mut receipts = vec![writer.execute("CREATE TABLE items(data)", ()).await?];
    for n in 1..40 {
        receipts.push(writer.execute("INSERT INTO items VALUES (?)", [n]).await?);
    }
    let (waiting, release) = pause_next_bucket_append(&authority);
    let interrupted = {
        let writer = writer.clone();
        tokio::spawn(async move { writer.upload_through(6).await })
    };
    tokio::time::timeout(Duration::from_secs(10), waiting)
        .await
        .unwrap()
        .unwrap();
    interrupted.abort();
    assert!(interrupted.await.unwrap_err().is_cancelled());
    release.send(()).unwrap();
    // The blocking append finishes after its caller has gone. Neither handle
    // advanced its upload cursor, and their new requested batch sizes differ.
    assert_eq!(authority.receipt_at(6).await?, Some(receipts[4]));
    assert_eq!(alternate.upload_through(3).await?, receipts[4]);
    let last = *receipts.last().unwrap();
    assert_eq!(writer.flush_local_commits().await?, last);
    assert_eq!(
        authority
            .physical_group(authority.store.as_ref(), 7)
            .await?
            .unwrap()
            .end(),
        16
    );
    assert_eq!(
        authority
            .physical_group(authority.store.as_ref(), 17)
            .await?
            .unwrap()
            .end(),
        32
    );
    assert_eq!(
        authority
            .physical_group(authority.store.as_ref(), 33)
            .await?
            .unwrap()
            .end(),
        last.revision
    );
    for receipt in receipts {
        assert_eq!(authority.receipt_at(receipt.revision).await?, Some(receipt));
    }
    drop(writer);
    drop(alternate);
    let (resumed, same_epoch) = lease.adopt_local(&authority, disk.path()).await?;
    assert_eq!(same_epoch, epoch);
    assert_eq!(resumed.synced_local_position(), Some(last));
    assert_eq!(count(&resumed).await?, 39);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn differing_bucket_winner_fences_the_local_writer_without_skipping_a_slot() -> Result<()> {
    let authority = Database::new(Arc::new(InMemory::new()), "notes".into(), [29; 32]);
    let disk = tempfile::tempdir()?;
    let (writer, epoch) = grant(&authority, Arc::new(AtomicBool::new(true)))
        .await?
        .adopt_local(&authority, disk.path())
        .await?;
    let pending = writer
        .execute("CREATE TABLE locally_acknowledged(n)", ())
        .await?;
    let other = authority
        .clone()
        .with_primary_epoch(epoch)
        .execute("CREATE TABLE other(n)", ())
        .await?;
    assert_eq!(pending.revision, other.revision);
    assert_ne!(pending.id, other.id);
    assert!(writer.flush_local_commits().await.is_err());
    assert_eq!(writer.synced_local_position(), Some(epoch));
    assert_eq!(writer.receipt_at(pending.revision).await?, Some(pending));
    assert_eq!(authority.receipt_at(pending.revision).await?, Some(other));
    assert!(matches!(writer.begin().await, Err(Error::Fenced { .. })));
    Ok(())
}

#[tokio::test]
async fn explicit_push_syncs_the_requested_receipt_and_retries_an_interrupted_upload()
-> anyhow::Result<()> {
    let remote = Arc::new(ThrottledStore::new(InMemory::new(), Default::default()));
    let authority = Database::new(remote.clone(), "sync".into(), [42; 32]).with_paged_checkpoints();
    let dir = tempfile::tempdir()?;
    let grant = grant(&authority, Arc::new(AtomicBool::new(true))).await?;
    let (writer, _) = grant.adopt_local(&authority, dir.path()).await?;
    let target = writer.execute("CREATE TABLE items(n INTEGER)", ()).await?;
    let later = writer.execute("INSERT INTO items VALUES (1)", ()).await?;
    remote.config_mut(|c| c.wait_put_per_call = Duration::from_secs(60));
    {
        let mut stalled = Box::pin(writer.push_through(target));
        tokio::select! {
            biased;
            result = &mut stalled => panic!("premature push result: {result:?}"),
            _ = tokio::time::sleep(Duration::from_millis(20)) => (),
        }
        let error = writer.push().await.unwrap_err();
        assert!(matches!(
            error.downcast_ref(),
            Some(crate::cluster::SyncError::Throttled)
        ));
    }
    assert_eq!(authority.receipt_at(target.revision).await?, None);
    remote.config_mut(|c| *c = Default::default());
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(writer.push_through(target).await?, target);
    assert_eq!(authority.receipt_at(target.revision).await?, Some(target));
    assert_eq!(authority.receipt_at(later.revision).await?, None);
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(writer.push().await?, Some(later));
    assert_eq!(authority.pull().await?, Some(later));
    Ok(())
}
