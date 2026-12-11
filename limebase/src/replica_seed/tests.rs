use super::*;
use object_store::{ObjectStore, ObjectStoreExt, local::LocalFileSystem, memory::InMemory};
use std::sync::Arc;

fn authority() -> Database {
    Database::new(Arc::new(InMemory::new()), Path::from("notes"), [41; 32])
}

async fn count(db: &Database) -> Result<i64> {
    let tx = db.begin().await?;
    let mut rows = tx.query("SELECT n FROM counter", ()).await?;
    Ok(rows.next().await?.unwrap().get(0)?)
}

#[tokio::test]
async fn signed_replica_base_requires_seed_mode_fields() -> Result<()> {
    let db = authority();
    let checkpoint = Receipt {
        revision: 1,
        id: Uuid::new_v4(),
    };
    let base = ReplicaBase {
        checkpoint,
        tip: checkpoint,
        sparse: false,
        indexed: false,
    };
    let path = ReplicaBase::root(&db).join("base");
    db.store.put(&path, base.encode(&db)?.into()).await?;
    assert_eq!(
        ReplicaBase::load(&db).await?.unwrap().checkpoint,
        checkpoint
    );
    for field in ["sparse", "indexed"] {
        let mut body = serde_json::to_value(base).unwrap();
        body.as_object_mut().unwrap().remove(field);
        let mut bytes = serde_json::to_vec(&body).unwrap();
        let mut mac = ReplicaBase::signer(&db);
        mac.update(&bytes);
        bytes.extend_from_slice(&mac.finalize().into_bytes());
        db.store.put(&path, bytes.into()).await?;
        assert!(matches!(
            ReplicaBase::load(&db).await,
            Err(Error::Invalid(_))
        ));
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn compacted_range_readiness_tracks_disk_repairs_and_replacements() -> Result<()> {
    let writer = authority().with_paged_checkpoints();
    let tx = writer.begin().await?;
    tx.execute("CREATE TABLE counter AS SELECT 0 AS n", ())
        .await?;
    tx.execute("CREATE TABLE padding(data BLOB)", ()).await?;
    tx.execute("INSERT INTO padding VALUES (randomblob(1245184))", ())
        .await?;
    let base = tx.commit().await?;
    let disk = Arc::new(InMemory::new());
    let local = ReadReplica::on_demand_handle(&writer, disk.clone());
    let mut replica = ReadReplica::resume_for(&writer, local.clone()).await?;
    replica.seed_from(&writer).await?;
    assert!(local.replica_available());
    assert_eq!(count(&local).await?, 0);

    async fn last_byte(db: &Database) -> Result<String> {
        last_byte_in(&db.begin().await?).await
    }
    async fn last_byte_in(tx: &crate::Transaction) -> Result<String> {
        let mut rows = tx
            .query("SELECT hex(substr(data,-1)) FROM padding", ())
            .await?;
        Ok(rows.next().await?.unwrap().get(0)?)
    }

    // A cache miss against a temporarily unavailable sparse seed must leave
    // the installed snapshot available to queries hitting its cached ranges.
    let base_path = writer
        .record(base.revision)
        .await?
        .unwrap()
        .path(&writer.prefix);
    let image = writer.store.get(&base_path).await?.bytes().await?;
    writer.store.delete(&base_path).await?;
    assert!(last_byte(&local).await.is_err());
    assert!(local.replica_available());
    assert_eq!(count(&local).await?, 0);
    writer.store.put(&base_path, image.into()).await?;

    let touched = writer
        .execute("UPDATE padding SET data=zeroblob(1245184)", ())
        .await?;
    let change = writer.change_after(replica.position()).await?.unwrap();
    replica.apply_change(change).await?;
    for _ in 0..33 {
        writer.execute("UPDATE counter SET n=n+1", ()).await?;
        let change = writer.change_after(replica.position()).await?.unwrap();
        replica.apply_change(change).await?;
    }
    let position = replica.position().unwrap();
    assert!(replica.history.records().all(|r| r.receipt != touched));
    assert_eq!(last_byte(&local).await?, "00");
    let path = writer
        .record(touched.revision)
        .await?
        .unwrap()
        .path(&writer.prefix);
    let correct = disk.get(&path).await?.bytes().await?;
    let mut damaged = correct.to_vec();
    // Preserve the first range so the schema, counter and HEADs still pass.
    for byte in damaged[crate::patch::RANGE as usize..]
        .iter_mut()
        .step_by(crate::patch::RANGE as usize)
    {
        *byte ^= 1;
    }
    disk.put(&path, damaged.into()).await?;
    assert!(last_byte(&local).await.is_err());
    assert!(!local.replica_available());
    for _ in 0..8 {
        assert!(local.check_replica_storage(position).await.is_err());
        assert!(!local.replica_available());
    }
    disk.put(&path, correct.clone().into()).await?;
    local.check_replica_storage(position).await?;
    assert!(local.replica_available());
    assert_eq!(last_byte(&local).await?, "00");

    // Idle health checks rotate over the compacted index, so deleting the
    // same intermediate payload is detected without a foreground request.
    disk.delete(&path).await?;
    for _ in 0..16 {
        if local.check_replica_storage(position).await.is_err() {
            break;
        }
    }
    assert!(!local.replica_available());
    assert!(local.check_replica_storage(position).await.is_err());
    disk.put(&path, correct.into()).await?;
    local.check_replica_storage(position).await?;
    assert!(local.replica_available());
    // Saturate the bounded failure set while an older transaction is
    // pinned, then overwrite the missing ranges with a new publication.
    let pinned = local.begin().await?;
    disk.delete(&path).await?;
    let checkpoint = replica.history.checkpoint_record().unwrap();
    let sources = crate::patch::Sources::new(
        &local,
        checkpoint,
        checkpoint.ranges.as_ref().unwrap(),
        &replica.history,
    )?;
    let mut failed = 0;
    for index in 0..sources.overlay.len.div_ceil(crate::patch::RANGE) {
        if let Some(source) = sources.extent(&local, index).await?
            && source.receipt == touched
        {
            assert!(local.read_checkpoint_range(index, &source).await.is_err());
            failed += 1;
        }
    }
    assert!(failed > 16);
    assert!(local.check_replica_storage(position).await.is_err());
    writer
        .execute("UPDATE padding SET data=randomblob(1245184)", ())
        .await?;
    let change = writer.change_after(replica.position()).await?.unwrap();
    let partial = replica.apply_change(change).await?;
    // Turso reuses the first allocation while this older extent is on
    // its freelist. The second replacement overwrites that extent too.
    assert!(local.check_replica_storage(partial).await.is_err());
    writer
        .execute("UPDATE padding SET data=randomblob(1245184)", ())
        .await?;
    let change = writer.change_after(replica.position()).await?.unwrap();
    let replacement = replica.apply_change(change).await?;
    let retained: Vec<_> = (0..sources.overlay.len.div_ceil(crate::patch::RANGE))
        .filter(|index| replica.history.range_owner(*index) == Some(touched))
        .collect();
    assert!(
        retained.is_empty(),
        "obsolete extent still live at {retained:?}"
    );
    local
        .check_replica_storage(replacement)
        .await
        .expect("probe latest replacements");
    assert_eq!(last_byte(&local).await?, last_byte(&writer).await?);
    assert!(local.replica_available());
    assert!(last_byte_in(&pinned).await.is_err());
    assert!(local.replica_available());

    // A superseded patch can also still be described by the replay tail.
    // Spread the counters over several pages so both updates have an external payload.
    let tx = writer.begin().await?;
    tx.execute("CREATE TABLE more_counts(n INTEGER, body BLOB)", ())
        .await?;
    let pages = crate::storage::Record::MAX_INLINE_BYTES as u64 / crate::patch::RANGE + 2;
    tx.execute(
        "WITH RECURSIVE t(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM t WHERE n<?)
         INSERT INTO more_counts SELECT 10, zeroblob(3700) FROM t",
        [pages as i64],
    )
    .await?;
    tx.commit().await?;
    replica
        .apply_change(writer.change_after(replica.position()).await?.unwrap())
        .await?;
    let update = async |replica: &mut ReadReplica| -> Result<Receipt> {
        writer.execute("UPDATE more_counts SET n=n+1", ()).await?;
        let change = writer.change_after(replica.position()).await?.unwrap();
        replica.apply_change(change).await
    };
    let first = update(&mut replica).await?;
    let current = update(&mut replica).await?;
    assert!(replica.history.records().any(|r| r.receipt == first));
    let record = writer.record(first.revision).await?.unwrap();
    assert!(record.is_patch() && record.inline_payload().is_none());
    let path = record.path(&writer.prefix);
    assert!(disk.head(&path).await?.size > 0);
    disk.delete(&path).await?;
    local.check_replica_storage(current).await?;
    assert!(local.replica_available());
    assert_eq!(count(&local).await?, 33);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn indexed_sparse_replica_resumes_after_many_range_updates() -> Result<()> {
    let store = Arc::new(InMemory::new());
    let empty_handle =
        || Database::new(store.clone(), "notes".into(), [41; 32]).with_paged_checkpoints();
    let writer = empty_handle();
    writer
        .execute("CREATE TABLE counter(n INTEGER)", ())
        .await?;
    writer.execute("INSERT INTO counter VALUES (0)", ()).await?;
    writer
        .execute("CREATE TABLE padding(data BLOB)", ())
        .await?;
    writer
        .execute("INSERT INTO padding VALUES (randomblob(262144))", ())
        .await?;
    writer
        .execute("CREATE TABLE marker AS SELECT 0 AS value", ())
        .await?;
    let marker = writer.execute("UPDATE marker SET value=29", ()).await?;
    assert!(
        writer
            .record(marker.revision)
            .await?
            .unwrap()
            .inline_payload()
            .is_some()
    );
    let mut last = None;
    for _ in 0..36 {
        last = Some(writer.execute("UPDATE counter SET n=n+1", ()).await?);
    }
    writer.wait_for_index_worker().await;
    let fresh = empty_handle();
    let index = fresh
        .shared_recovery_index()
        .await
        .expect("periodic index published");
    assert!(last.unwrap().revision - index.revision() < 32);
    assert_eq!(count(&fresh).await?, 36);

    let disk = Arc::new(InMemory::new());
    let local = || ReadReplica::on_demand_handle(&fresh, disk.clone());
    let mut replica = ReadReplica::resume_for(&fresh, local()).await?;
    assert_eq!(replica.seed_from(&fresh).await?, last);
    assert!(replica.db.replica_base.get().unwrap().indexed);
    assert_eq!(count(&replica.db).await?, 36);
    let staged = ReplicaBase::root(&replica.db).join("commits");
    assert_eq!(
        disk.list(Some(&staged))
            .try_collect::<Vec<_>>()
            .await?
            .len(),
        2
    );
    drop(replica);
    let resumed = ReadReplica::resume_for(&fresh, local()).await?;
    assert_eq!(resumed.position(), last);
    assert_eq!(count(&resumed.db).await?, 36);
    // The compact seed stages only the base and tip slots. This live page is
    // inside an older slot, and its verified local range must survive an outage.
    let read_marker = async || -> Result<i64> {
        let tx = resumed.db.begin().await?;
        let mut rows = tx.query("SELECT value FROM marker", ()).await?;
        Ok(rows.next().await?.unwrap().get(0)?)
    };
    assert_eq!(read_marker().await?, 29);
    let slot = writer.record_path(marker.revision);
    let saved = store.get(&slot).await?.bytes().await?;
    store.delete(&slot).await?;
    assert_eq!(read_marker().await?, 29);
    store.put(&slot, saved.into()).await?;

    // Corrupting a disposable shared index falls back to the canonical log.
    store
        .put(
            &fresh.recovery_index_path(),
            Bytes::from_static(b"torn").into(),
        )
        .await?;
    assert_eq!(count(&empty_handle()).await?, 36);
    Ok(())
}

#[tokio::test]
async fn seed_reaches_a_finite_tip_while_the_writer_keeps_publishing() -> Result<()> {
    use futures_util::FutureExt;
    use object_store::throttle::{ThrottleConfig, ThrottledStore};
    use std::time::Duration;

    let source = authority();
    let first = source
        .execute("CREATE TABLE counter AS SELECT 1 AS n", ())
        .await?;
    let mut record = source.record(first.revision).await?.unwrap();
    let image = record.read_verified(&source).await?;
    let delayed = Database::new(
        Arc::new(ThrottledStore::new(
            source.store.clone(),
            ThrottleConfig {
                wait_get_per_call: Duration::from_millis(1),
                ..Default::default()
            },
        )),
        source.prefix.clone(),
        source.key,
    );
    let mut mirror = ReadReplica::open_for(&delayed, Arc::new(InMemory::new())).await?;
    let seeded = {
        let mut future = std::pin::pin!(mirror.seed_from(&delayed));
        loop {
            if let Some(result) = future.as_mut().now_or_never() {
                break result?.unwrap();
            }
            // A poll can complete at most one delayed GET. Publish another
            // real slot before the next poll, so an open-ended scan could
            // never observe a vacant successor.
            record.receipt = Receipt {
                revision: record.receipt.revision + 1,
                id: Uuid::new_v4(),
            };
            assert!(
                record.receipt.revision < 512,
                "seed kept chasing the writer"
            );
            source
                .store
                .put(&record.path(&source.prefix), image.clone().into())
                .await?;
            source
                .store
                .put(
                    &source.record_path(record.receipt.revision),
                    record.encode()?.into(),
                )
                .await?;
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    };
    assert!(seeded.revision < record.receipt.revision);
    assert_eq!(count(mirror.database()).await?, 1);
    let next = source.change_after(Some(seeded)).await?.unwrap();
    assert_eq!(
        mirror.apply_change(next).await?.revision,
        seeded.revision + 1
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cold_seed_skips_obsolete_payloads_and_recovers_its_patch_tail() -> Result<()> {
    let source = authority();
    let first = source
        .execute("CREATE TABLE counter AS SELECT 1 AS n", ())
        .await?;
    let source = source.with_paged_checkpoints();
    let tx = source.begin().await?;
    tx.execute(
        "CREATE TABLE padding AS SELECT zeroblob(524288) AS body",
        (),
    )
    .await?;
    tx.execute("UPDATE counter SET n=2", ()).await?;
    let checkpoint = tx.commit().await?;
    let tip = source.execute("UPDATE counter SET n=3", ()).await?;
    assert!(!source.record(tip.revision).await?.unwrap().is_checkpoint());
    // The canonical history stays contiguous, but no copy of the obsolete
    // image exists to download. The checkpoint and patch suffice for recovery.
    let obsolete = source
        .record(first.revision)
        .await?
        .unwrap()
        .path(&source.prefix);
    source.store.delete(&obsolete).await?;

    let dir = tempfile::tempdir()?;
    let local = || -> Result<Arc<dyn ObjectStore>> {
        Ok(Arc::new(LocalFileSystem::new_with_prefix(dir.path())?))
    };
    let handle = ReadReplica::local_handle(&source, local()?);
    let mut mirror = ReadReplica::resume_for(&source, handle.clone()).await?;
    // Simulate a worker which missed completion of the marker PUT.
    let mut interrupted = ReadReplica::open_for(&source, local()?).await?;
    assert!(matches!(handle.begin().await, Err(Error::ReplicaWarming)));
    assert_eq!(mirror.seed_from(&source).await?, Some(tip));
    assert_eq!(count(&handle).await?, 3);
    assert!(matches!(
        handle.change_after(None).await,
        Err(Error::Conflict(0))
    ));
    assert_eq!(
        handle
            .change_after(Some(checkpoint))
            .await?
            .unwrap()
            .into_stream_chunks(),
        source
            .change_after(Some(checkpoint))
            .await?
            .unwrap()
            .into_stream_chunks()
    );
    assert!(local()?.head(&obsolete).await.is_err());

    let next = source.execute("UPDATE counter SET n=4", ()).await?;
    assert_eq!(interrupted.seed_from(&source).await?, Some(tip));
    let pinned = handle.begin().await?;
    let change = source.change_after(Some(tip)).await?.unwrap();
    assert_eq!(mirror.apply_change(change).await?, next);
    let mut rows = pinned.query("SELECT n FROM counter", ()).await?;
    assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 3);
    assert_eq!(count(&handle).await?, 4);

    let restarted = ReadReplica::local_handle(&source, local()?);
    assert!(matches!(
        restarted.begin().await,
        Err(Error::ReplicaWarming)
    ));
    let wrong = authority();
    assert!(
        ReadReplica::resume_for(&wrong, restarted.clone())
            .await
            .is_err()
    );
    assert!(matches!(
        restarted.begin().await,
        Err(Error::ReplicaWarming)
    ));
    assert_eq!(
        ReadReplica::resume_for(&source, restarted.clone())
            .await?
            .position(),
        Some(next)
    );
    assert_eq!(count(&restarted).await?, 4);

    // A missing slot below the marker tip must never silently truncate
    // this mirror at the older checkpoint.
    local()?
        .delete(&ReplicaBase::slot_path(&handle, tip.revision))
        .await?;
    let damaged = ReadReplica::local_handle(&source, local()?);
    assert!(
        ReadReplica::resume_for(&source, damaged.clone())
            .await
            .is_err()
    );
    assert!(matches!(damaged.begin().await, Err(Error::ReplicaWarming)));
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn catch_up_advances_past_a_previously_installed_seed() -> Result<()> {
    let source = authority();
    let initial = source
        .execute("CREATE TABLE counter AS SELECT 1 AS n", ())
        .await?;
    let local = Arc::new(InMemory::new());
    let mut installer = ReadReplica::open_for(&source, local.clone()).await?;
    let mut interrupted = ReadReplica::open_for(&source, local).await?;
    assert_eq!(installer.seed_from(&source).await?, Some(initial));

    let next = source.execute("UPDATE counter SET n=2", ()).await?;
    assert_eq!(interrupted.catch_up_from(&source).await?, Some(next));
    assert_eq!(count(interrupted.database()).await?, 2);
    Ok(())
}

#[tokio::test]
async fn local_seed_requires_durable_payload_slots_and_marker() -> Result<()> {
    let source = authority();
    let receipt = source
        .execute("CREATE TABLE counter AS SELECT 1 AS n", ())
        .await?;
    let record = source.record(receipt.revision).await?.unwrap();
    for failed_key in [
        record.path(&source.prefix),
        ReplicaBase::slot_path(&source, 1),
        ReplicaBase::root(&source),
    ] {
        let root = tempfile::tempdir()?;
        let store = Arc::new(crate::open_local_store(root.path())?);
        let db = Database::new_local(store.clone(), source.prefix.clone(), source.key);
        let mut replica = ReadReplica::open(db.clone()).await?;
        let marker = ReplicaBase::root(&db).join("base");
        let marker_path = store.path_to_filesystem(&marker)?;
        let fail_marker = failed_key == ReplicaBase::root(&db);
        let failed_path = store.path_to_filesystem(&failed_key)?;
        *db.publications.local_sync_probe.lock().unwrap() = Some(Arc::new(move |path, _| {
            if path == failed_path && (!fail_marker || marker_path.is_file()) {
                return Err(std::io::Error::other("seed sync failed"));
            }
            Ok(())
        }));

        assert!(replica.seed_from(&source).await.is_err(), "{failed_key}");
        assert_eq!(replica.position(), None);
        assert_eq!(store.head(&marker).await.is_ok(), fail_marker);
        assert!(
            replica.seed_from(&source).await.is_err(),
            "retry {failed_key}"
        );
        assert_eq!(replica.position(), None);

        *db.publications.local_sync_probe.lock().unwrap() = None;
        assert_eq!(replica.seed_from(&source).await?, Some(receipt));
        assert_eq!(count(replica.database()).await?, 1);
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn empty_authority_and_invalid_tail_do_not_publish_partial_snapshots() -> Result<()> {
    let source = authority().with_paged_checkpoints();
    let local = Arc::new(InMemory::new());
    let mut mirror = ReadReplica::open_for(&source, local.clone()).await?;
    assert_eq!(mirror.seed_from(&source).await?, None);
    let reader = mirror.database().clone();
    assert!(matches!(reader.begin().await, Err(Error::ReplicaWarming)));
    let tx = source.begin().await?;
    tx.execute("CREATE TABLE counter AS SELECT 1 AS n", ())
        .await?;
    tx.execute(
        "CREATE TABLE padding AS SELECT zeroblob(524288) AS body",
        (),
    )
    .await?;
    tx.commit().await?;
    let tip = source.execute("UPDATE counter SET n=2", ()).await?;
    let slot = source.record_path(tip.revision);
    let valid = source.store.get(&slot).await?.bytes().await?;
    let mut broken = Record::decode(&valid, tip.revision)?;
    let crate::storage::Payload::Patch(patch) = &mut broken.payload else {
        panic!("expected a patch");
    };
    patch.parent.id = uuid::Uuid::new_v4();
    source.store.put(&slot, broken.encode()?.into()).await?;
    assert!(matches!(
        mirror.seed_from(&source).await,
        Err(Error::Invalid(_))
    ));
    assert_eq!(mirror.position(), None);
    assert!(matches!(reader.begin().await, Err(Error::ReplicaWarming)));
    assert_eq!(
        ReadReplica::open_for(&source, local.clone())
            .await?
            .position(),
        None
    );
    assert!(
        local
            .head(&ReplicaBase::root(&reader).join("base"))
            .await
            .is_err()
    );
    source.store.put(&slot, valid.into()).await?;
    // An interrupted attempt has staged both payloads without publishing
    // the marker. Damage to one of them can be repaired from the source.
    let checkpoint = source.record(1).await?.unwrap();
    let path = checkpoint.path(&reader.prefix);
    let image = checkpoint.read_verified(&source).await?;
    let damaged_payload = Bytes::from_static(b"damaged local file");
    local.put(&path, damaged_payload.clone().into()).await?;
    let staged_slot = ReplicaBase::slot_path(&reader, tip.revision);
    local
        .put(&staged_slot, Bytes::from_static(b"truncated slot").into())
        .await?;
    source
        .store
        .put(&path, Bytes::from_static(b"damaged upstream file").into())
        .await?;
    assert!(matches!(
        mirror.seed_from(&source).await,
        Err(Error::Invalid(_))
    ));
    assert_eq!(local.get(&path).await?.bytes().await?, damaged_payload);
    assert!(matches!(reader.begin().await, Err(Error::ReplicaWarming)));
    source.store.put(&path, image.clone().into()).await?;
    assert_eq!(mirror.seed_from(&source).await?, Some(tip));
    assert_eq!(
        local.get(&staged_slot).await?.bytes().await?,
        source.record_bytes(tip.revision).await?.unwrap()
    );
    assert_eq!(local.get(&path).await?.bytes().await?, image);
    assert_eq!(count(&reader).await?, 2);
    // A corrupt marker in an otherwise complete directory is a failed
    // restore, rather than permission to serve an empty database.
    let marker = ReplicaBase::root(&reader).join("base");
    let mut bytes = local.get(&marker).await?.bytes().await?.to_vec();
    *bytes.last_mut().unwrap() ^= 1;
    local.put(&marker, bytes.into()).await?;
    let damaged = ReadReplica::local_handle(&source, local);
    assert!(
        ReadReplica::resume_for(&source, damaged.clone())
            .await
            .is_err()
    );
    assert!(matches!(damaged.begin().await, Err(Error::ReplicaWarming)));
    Ok(())
}
