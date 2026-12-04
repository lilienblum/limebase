use super::*;
use crate::ReadReplica;
use bytes::Bytes;
use futures_util::TryStreamExt;
use object_store::{ObjectStore, ObjectStoreExt, memory::InMemory};
use std::sync::Arc;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn installed_patch_seed_warms_without_an_in_memory_history() -> Result<()> {
    use object_store::throttle::{ThrottleConfig, ThrottledStore};
    let bucket = Arc::new(ThrottledStore::new(
        InMemory::new(),
        ThrottleConfig::default(),
    ));
    let db = Database::new(bucket.clone(), "main".into(), [5; 32]);
    let writer = db.clone().with_paged_checkpoints();
    let tx = writer.begin().await?;
    tx.execute("CREATE TABLE counter(n)", ()).await?;
    tx.execute("INSERT INTO counter VALUES(0)", ()).await?;
    tx.execute(
        "CREATE TABLE notes AS SELECT randomblob(524288) AS body",
        (),
    )
    .await?;
    let base = tx.commit().await?;
    let tip = writer.execute("UPDATE counter SET n=16", ()).await?;
    assert!(writer.record(tip.revision).await?.unwrap().is_patch());

    let local = ReadReplica::on_demand_handle(&writer, Arc::new(InMemory::new()));
    let mut replica = ReadReplica::resume_for(&writer, local.clone()).await?;
    assert_eq!(replica.seed_from(&writer).await?, Some(tip));
    assert!(local.replica_available());
    *local.read_cache.lock().unwrap() = Default::default();
    let mut warming = ReplicaWarmup::new(&local);
    bucket.config_mut(|config| config.wait_get_per_call = Duration::from_secs(120));
    assert!(
        matches!(warming.download_with_timeout(Duration::from_millis(40)).await,
        Err(Error::Io(err)) if err.kind() == std::io::ErrorKind::TimedOut)
    );
    assert!(local.replica_available());
    bucket.config_mut(|config| config.wait_get_per_call = Duration::ZERO);
    warming.download().await?;
    let image = db.record(base.revision).await?.unwrap().path(&db.prefix);
    db.store.delete(&image).await?;
    let tx = local.begin().await?;
    let mut rows = tx
        .query("SELECT n,length(hex(body)) FROM counter,notes", ())
        .await?;
    let row = rows.next().await?.unwrap();
    assert_eq!(row.get::<i64>(0)?, 16);
    assert_eq!(row.get::<i64>(1)?, 1048576);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unreadable_and_unwritable_sparse_cache_allows_verified_foreground_reads() -> Result<()> {
    let bucket = Arc::new(InMemory::new());
    let writer = Database::new(bucket.clone(), "notes".into(), [1; 32]).with_paged_checkpoints();
    let receipt = writer
        .execute(
            "CREATE TABLE notes AS SELECT randomblob(262144) AS body",
            (),
        )
        .await?;
    let temp = tempfile::tempdir()?;
    let disk = Arc::new(object_store::local::LocalFileSystem::new_with_prefix(
        temp.path(),
    )?);
    let local = ReadReplica::on_demand_handle(&writer, disk.clone());
    let mut replica = ReadReplica::resume_for(&writer, local.clone()).await?;
    replica.seed_from(&writer).await?;
    let mut warm = ReplicaWarmup::new(&local);

    // Block just the optional range directory. The durable seed marker
    // and commit records remain installed and readable throughout.
    let cache = temp.path().join("notes/replica-ranges-v1");
    let saved = temp.path().join("saved-cache");
    std::fs::rename(&cache, &saved)?;
    std::fs::write(&cache, b"cannot open children")?;
    let key = range_cache_key(
        &writer.prefix,
        &WarmPlan::new(&local)
            .await?
            .unwrap()
            .sources
            .extent(&local, 0)
            .await?
            .unwrap(),
    );
    assert!(disk.get(&key).await.is_err());
    assert!(
        disk.put(&key, Bytes::from_static(b"probe").into())
            .await
            .is_err()
    );
    assert!(warm.download().await.is_err());
    assert!(local.replica_available());

    let read = async || -> Result<i64> {
        let tx = local.begin().await?;
        let mut rows = tx.query("SELECT length(hex(body)) FROM notes", ()).await?;
        Ok(rows.next().await?.unwrap().get(0)?)
    };
    assert_eq!(read().await?, 524288);
    // When the fallback itself is damaged, its bytes cannot reach SQL.
    let payload = writer
        .record(receipt.revision)
        .await?
        .unwrap()
        .path(&writer.prefix);
    let valid = bucket.get(&payload).await?.bytes().await?;
    let mut damaged = valid.to_vec();
    damaged[0] ^= 1;
    bucket.put(&payload, damaged.into()).await?;
    assert!(read().await.is_err());
    bucket.put(&payload, valid.into()).await?;
    std::fs::remove_file(&cache)?;
    std::fs::rename(saved, cache)?;
    warm.download().await?;
    bucket.delete(&payload).await?;
    assert_eq!(read().await?, 524288);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn streamed_checkpoint_supersedes_an_unfinished_sparse_download() -> Result<()> {
    let bucket = Arc::new(InMemory::new());
    let db = Database::new(bucket.clone(), "main".into(), [2; 32]);
    let writer = db.clone().with_paged_checkpoints();
    let first = writer
        .execute(
            "CREATE TABLE records AS SELECT randomblob(2097152) AS body",
            (),
        )
        .await?;
    let old = writer
        .record(first.revision)
        .await?
        .unwrap()
        .path(&writer.prefix);
    let local = ReadReplica::on_demand_handle(&writer, Arc::new(InMemory::new()));
    let mut replica = ReadReplica::resume_for(&writer, local.clone()).await?;
    replica.seed_from(&writer).await?;
    let mut warm = WarmPlan::new(&local).await?.unwrap();
    assert!(!warm.warm_next_batch().await?);

    // A writer using full checkpoints replaces every prior sparse range.
    db.execute("CREATE TABLE refresh(id INTEGER)", ()).await?;
    let change = db.change_after(replica.position()).await?.unwrap();
    replica.apply_change(change).await?;
    bucket.delete(&old).await?;
    assert!(warm.warm_next_batch().await?);
    assert!(WarmPlan::new(&local).await?.is_none());
    let read = local.begin().await?;
    let mut rows = read
        .query("SELECT length(hex(body)) FROM records", ())
        .await?;
    assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 2 * 2097152);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn warmup_repairs_damage_and_resumes_without_refetching_verified_ranges() -> Result<()> {
    let bucket = Arc::new(InMemory::new());
    let writer = Database::new(bucket.clone(), "main".into(), [3; 32]).with_paged_checkpoints();
    let tx = writer.begin().await?;
    tx.execute(
        "CREATE TABLE records(id INTEGER PRIMARY KEY, body BLOB)",
        (),
    )
    .await?;
    tx.execute("INSERT INTO records VALUES(1,randomblob(4194304))", ())
        .await?;
    tx.execute("CREATE TABLE meta(n)", ()).await?;
    tx.execute("INSERT INTO meta VALUES(1)", ()).await?;
    let base = tx.commit().await?;
    writer.execute("UPDATE meta SET n=2", ()).await?;
    let disk = Arc::new(InMemory::new());
    let local = || ReadReplica::on_demand_handle(&writer, disk.clone());
    let mut replica = ReadReplica::resume_for(&writer, local()).await?;
    assert!(WarmPlan::new(replica.database()).await?.is_none());
    replica.seed_from(&writer).await?;
    let mut warm = WarmPlan::new(replica.database()).await?.unwrap();
    // An indexed seed can have most of its live bytes in the base and its
    // schema or last page in patches. Warm only sources at the live tip.
    assert!(!warm.warm_next_batch().await?);
    let mut source = None;
    for i in 2 * BATCH_RANGES..warm.sources.overlay.len.div_ceil(RANGE) {
        if let Some(extent) = warm.sources.extent(&warm.db, i).await?
            && extent.receipt == base
            && extent.visible == RANGE
        {
            source = Some(extent);
            break;
        }
    }
    let source = source.unwrap();
    let saved_key = range_cache_key(&writer.prefix, &source);
    let saved_offset = source.offset;
    let base_path = source.path(&writer.prefix);
    while disk.head(&saved_key).await.is_err() {
        assert!(!warm.warm_next_batch().await?);
    }
    let image = bucket.get(&base_path).await?.bytes().await?;
    drop(warm);
    drop(replica);

    let resumed = ReadReplica::resume_for(&writer, local()).await?;
    // A restart would fail if it tried to redownload this already valid
    // range. The missing remainder is still available in the same object.
    let mut changed = image.to_vec();
    changed[saved_offset as usize] ^= 1;
    bucket.put(&base_path, changed.into()).await?;
    ReplicaWarmup::new(resumed.database()).download().await?;
    let mut warm = ReplicaWarmup::new(resumed.database());
    disk.put(&saved_key, Bytes::from_static(b"damaged").into())
        .await?;
    assert!(matches!(warm.download().await,
        Err(Error::Invalid(why)) if why.contains("checksum")));
    assert!(
        warm.next >= BATCH_RANGES,
        "retry lost completed batch progress"
    );
    assert!(resumed.database().replica_available());
    bucket.put(&base_path, image.into()).await?;
    warm.download().await?;
    // Retain only local bytes. The whole seeded snapshot, including the
    // overlay, should serve SQL and pass another background scan.
    let objects: Vec<_> = bucket.list(Some(&writer.prefix)).try_collect().await?;
    for object in objects {
        bucket.delete(&object.location).await?;
    }
    ReplicaWarmup::new(resumed.database()).download().await?;
    let tx = resumed.database().begin().await?;
    let mut rows = tx
        .query("SELECT n, length(hex(body)) FROM meta, records", ())
        .await?;
    let row = rows.next().await?.unwrap();
    assert_eq!(row.get::<i64>(0)?, 2);
    assert_eq!(row.get::<i64>(1)?, 2 * 4194304);
    Ok(())
}
