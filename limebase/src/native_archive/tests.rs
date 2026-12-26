use super::*;
use futures_util::stream::BoxStream;
use object_store::{
    CopyOptions, ListResult, MultipartUpload, ObjectMeta, ObjectStore, ObjectStoreExt,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, memory::InMemory,
};
use std::{fmt, sync::Arc, time::Duration};
use tokio::sync::Notify;
use turso::{Builder, Connection, EncryptionOpts};

const KEY: [u8; 32] = [0x35; 32];

#[tokio::test]
async fn archived_reader_reopens_without_storage_and_keeps_its_last_snapshot() -> Result<()> {
    let root = tempfile::tempdir()?;
    let disk = root.path().join("reader");
    let primary = Database::open(root.path().join("writer"), KEY).await?;
    let archive = Database::new(Arc::new(InMemory::new()), "shop".into(), KEY);
    let created = primary
        .execute("CREATE TABLE ledger(id INTEGER PRIMARY KEY)", ())
        .await?;
    primary.backup(&archive).await?;
    let replica = archive.open_archive_replica(&disk).await?;
    assert_eq!(replica.snapshot().await?.unwrap().receipt(), Some(created));
    assert_eq!(replica.refresh().await?, Some(created));
    let old = replica.snapshot().await?.unwrap();
    let paid = primary.execute("INSERT INTO ledger VALUES(23)", ()).await?;
    primary.backup(&archive).await?;
    assert_eq!(replica.refresh().await?, Some(paid));
    assert!(
        old.query("SELECT id FROM ledger", ())
            .await?
            .next()
            .await?
            .is_none()
    );
    drop((old, replica, primary));

    // A fresh object store has no owner, manifests or payloads. Every successful
    // read below must come entirely from the authenticated local generation.
    let unreachable = Database::new(Arc::new(InMemory::new()), "shop".into(), KEY);
    let replica = unreachable.open_archive_replica(&disk).await?;
    assert!(replica.refresh().await.is_err());
    let snapshot = replica.snapshot().await?.unwrap();
    assert_eq!(snapshot.receipt(), Some(paid));
    assert_eq!(
        snapshot
            .query("SELECT id FROM ledger", ())
            .await?
            .next()
            .await?
            .unwrap()
            .get::<i64>(0)?,
        23
    );
    for sql in [
        "DELETE FROM ledger",
        "PRAGMA query_only=0",
        "SELECT 1; DELETE FROM ledger",
    ] {
        assert!(snapshot.query(sql, ()).await.is_err(), "{sql}");
    }
    Ok(())
}

async fn native(path: &Path) -> Result<(turso::Database, Connection)> {
    let db = turso::local::open_for_replication(
        Builder::new_local(path.to_str().context("invalid test path")?)
            .experimental_encryption(true)
            .with_encryption(EncryptionOpts {
                cipher: "aes256gcm".into(),
                hexkey: hex::encode(KEY),
            }),
    )
    .await?;
    let conn = db.connect()?;
    for sql in ["PRAGMA synchronous=FULL", "PRAGMA fullfsync=1"] {
        pragma(&conn, sql).await?;
    }
    Ok((db, conn))
}

async fn pragma(conn: &Connection, sql: &str) -> Result<()> {
    let mut rows = conn.query(sql, ()).await?;
    while rows.next().await?.is_some() {}
    Ok(())
}

fn receipt(revision: u64) -> Option<Receipt> {
    Some(Receipt {
        revision,
        id: Uuid::new_v4(),
    })
}

async fn publish_tail(
    conn: &Connection,
    archive: &NativeArchive,
    previous: &NativeTip,
    root: &Path,
    revision: u64,
) -> Result<NativeTip> {
    let result = capture_tail(conn, previous, root, receipt(revision))?;
    let TailCapture::Captured(tail) = result else {
        anyhow::bail!("expected native log data")
    };
    archive.publish(Some(previous), *tail).await
}

async fn count(path: &Path) -> Result<i64> {
    let (_db, conn) = native(path).await?;
    let mut rows = conn.query("SELECT count(*) FROM orders", ()).await?;
    Ok(rows.next().await?.context("missing row")?.get(0)?)
}

#[derive(Debug)]
struct GatedStore {
    store: Arc<dyn ObjectStore>,
    gate: Gate,
    started: Notify,
}

#[derive(Debug)]
enum Gate {
    ReadAfter { first: Key, second: Key },
    PausePut(Key),
}

impl fmt::Display for GatedStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("GatedStore")
    }
}

#[async_trait::async_trait]
impl ObjectStore for GatedStore {
    async fn get_opts(&self, key: &Key, options: GetOptions) -> object_store::Result<GetResult> {
        if let Gate::ReadAfter { first, second } = &self.gate {
            if key == first {
                self.started.notified().await;
            } else if key == second {
                self.started.notify_one();
            }
        }
        self.store.get_opts(key, options).await
    }

    async fn put_opts(
        &self,
        key: &Key,
        payload: PutPayload,
        options: PutOptions,
    ) -> object_store::Result<PutResult> {
        if matches!(&self.gate,Gate::PausePut(paused) if key==paused) {
            self.started.notify_one();
            return std::future::pending().await;
        }
        self.store.put_opts(key, payload, options).await
    }

    async fn put_multipart_opts(
        &self,
        key: &Key,
        options: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.store.put_multipart_opts(key, options).await
    }

    fn delete_stream(
        &self,
        keys: BoxStream<'static, object_store::Result<Key>>,
    ) -> BoxStream<'static, object_store::Result<Key>> {
        self.store.delete_stream(keys)
    }

    fn list(&self, prefix: Option<&Key>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.store.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Key>) -> object_store::Result<ListResult> {
        self.store.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Key,
        to: &Key,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.store.copy_opts(from, to, options).await
    }
}

#[tokio::test]
async fn signed_native_checkpoint_and_log_recover_and_reject_incomplete_or_diverging_history()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let path = root.path().join("writer.db");
    let (_engine, conn) = native(&path).await?;
    pragma(&conn, "PRAGMA journal_mode=mvcc").await?;
    pragma(&conn, "PRAGMA mvcc_checkpoint_threshold=-1").await?;
    conn.execute("CREATE TABLE orders(id INTEGER PRIMARY KEY, note)", ())
        .await?;
    conn.execute("INSERT INTO orders VALUES(1, 'a secret order note')", ())
        .await?;
    pragma(&conn, "PRAGMA wal_checkpoint(TRUNCATE)").await?;

    let db = Database::new(Arc::new(InMemory::new()), "orders".into(), KEY);
    let owner = db.claim_fixed_archive().await?;
    let archive = NativeArchive::new(&db, owner);
    assert!(archive.tip().await?.is_none());
    let base = archive
        .publish(
            None,
            capture_checkpoint(&conn, &path, root.path(), receipt(2))?,
        )
        .await?;
    assert_eq!(Some(base.clone()), archive.tip().await?);
    let marker = archive.marker(base.manifest.sequence);
    let marker_body = archive.body(&marker, MAX_CONFIRMATION).await?;
    db.store.delete(&marker).await?;
    assert!(archive.tip().await.is_err());
    db.store.put(&marker, marker_body.into()).await?;
    assert!(matches!(
        capture_tail(&conn, &base, root.path(), base.receipt())?,
        TailCapture::CaughtUp
    ));
    assert!(capture_tail(&conn, &base, root.path(), receipt(3)).is_err());
    conn.execute("INSERT INTO orders VALUES(2, 'a secret order note')", ())
        .await?;
    let first = publish_tail(&conn, &archive, &base, root.path(), 3).await?;
    conn.execute("INSERT INTO orders VALUES(3, 'a secret order note')", ())
        .await?;
    let second = publish_tail(&conn, &archive, &first, root.path(), 4).await?;
    let target = tempfile::tempdir()?;

    // A marker at the tip cannot conceal a missing intermediate confirmation.
    let marker = archive.marker(first.manifest.sequence);
    let saved = archive.body(&marker, MAX_CONFIRMATION).await?;
    db.store.delete(&marker).await?;
    assert!(archive.restore(&second, target.path()).await.is_err());
    assert_eq!(std::fs::read_dir(target.path())?.count(), 0);
    db.store.put(&marker, saved.into()).await?;

    // A validly signed marker cannot authorize altered native log bytes.
    assert_ne!(second.manifest.inline_len(), 0);
    let key = archive.marker(second.manifest.sequence);
    let payload = archive.body(&key, MAX_CONFIRMATION).await?;
    assert!(!payload.windows(19).any(|w| w == b"a secret order note"));
    let mut forged = payload.to_vec();
    *forged.last_mut().unwrap() ^= 1;
    db.store.put(&key, forged.into()).await?;
    assert!(archive.restore(&second, target.path()).await.is_err());
    assert_eq!(std::fs::read_dir(target.path())?.count(), 0);
    db.store.put(&key, payload.into()).await?;
    let replica = archive.restore(&second, target.path()).await?;
    assert_eq!(count(&replica.path().join(DATABASE_FILE)).await?, 3);

    // A writer that confirmed this position detects a disappearing marker.
    // A cold reader sees only the surviving confirmations.
    let confirmation = archive.marker(second.manifest.sequence);
    let tag = archive.body(&confirmation, MAX_CONFIRMATION).await?;
    db.store.delete(&confirmation).await?;
    assert!(archive.tip().await.is_err());
    let cold = Database::new(db.store.clone(), db.prefix.clone(), KEY);
    assert_eq!(
        Some(first.clone()),
        NativeArchive::new(&cold, owner).tip().await?
    );
    assert!(archive.restore(&second, target.path()).await.is_err());
    db.store.put(&confirmation, tag.into()).await?;

    pragma(&conn, "PRAGMA wal_checkpoint(TRUNCATE)").await?;
    assert!(matches!(
        capture_tail(&conn, &second, root.path(), second.receipt())?,
        TailCapture::CheckpointRequired
    ));
    let old = capture_checkpoint(&conn, &path, root.path(), base.receipt())?;
    assert!(archive.publish(Some(&second), old).await.is_err());
    let fork = capture_checkpoint(&conn, &path, root.path(), receipt(4))?;
    assert!(archive.publish(Some(&second), fork).await.is_err());
    let rotated = archive
        .publish(
            Some(&second),
            capture_checkpoint(&conn, &path, root.path(), second.receipt())?,
        )
        .await?;
    let restored = archive.restore(&rotated, target.path()).await?;
    assert_eq!(count(&restored.path().join(DATABASE_FILE)).await?, 3);
    assert!(
        NativeArchive::new(&db, Uuid::new_v4())
            .restore(&rotated, target.path())
            .await
            .is_err()
    );
    Ok(())
}

#[tokio::test]
async fn oversized_transaction_rotates_and_partial_checkpoint_upload_can_resume() -> Result<()> {
    let disk = tempfile::tempdir()?;
    let path = disk.path().join("writer.db");
    let (_engine, conn) = native(&path).await?;
    pragma(&conn, "PRAGMA journal_mode=mvcc").await?;
    pragma(&conn, "PRAGMA mvcc_checkpoint_threshold=-1").await?;
    conn.execute("CREATE TABLE orders(id INTEGER PRIMARY KEY, note BLOB)", ())
        .await?;
    pragma(&conn, "PRAGMA wal_checkpoint(TRUNCATE)").await?;

    let db = Database::new(Arc::new(InMemory::new()), "orders".into(), KEY);
    let archive = NativeArchive::new(&db, db.claim_fixed_archive().await?);
    let base = archive
        .publish(
            None,
            capture_checkpoint(&conn, &path, disk.path(), receipt(1))?,
        )
        .await?;
    conn.execute("INSERT INTO orders VALUES (1, zeroblob(5242880))", ())
        .await?;
    let head = receipt(2);
    assert!(matches!(
        capture_tail(&conn, &base, disk.path(), head)?,
        TailCapture::CheckpointRequired
    ));
    pragma(&conn, "PRAGMA wal_checkpoint(TRUNCATE)").await?;

    let snapshot = || capture_checkpoint(&conn, &path, disk.path(), head);
    let candidate = snapshot()?;
    let (size, digest) = candidate.payload.digest().await?;
    assert!(size > PART_SIZE as u64);
    let second = archive.part(base.manifest.sequence + 1, &digest, 1);
    db.store.put(&second, vec![0].into()).await?;
    assert!(archive.publish(Some(&base), candidate).await.is_err());
    assert!(
        db.store
            .head(&archive.part(base.manifest.sequence + 1, &digest, 0))
            .await
            .is_ok()
    );
    assert_eq!(archive.tip().await?, Some(base.clone()));

    db.store.delete(&second).await?;
    let next = archive.publish(Some(&base), snapshot()?).await?;
    let image = std::fs::read(&path)?;
    let target = tempfile::tempdir_in(disk.path())?;
    for range in [
        0,
        1,
        (PART_SIZE / NATIVE_RANGE) as u64,
        (image.len() as u64 - 1) / NATIVE_RANGE as u64,
    ] {
        let offset = range as usize * NATIVE_RANGE;
        assert_eq!(
            archive.checkpoint_range(&next, range).await?.as_ref(),
            &image[offset..(offset + NATIVE_RANGE).min(image.len())]
        );
    }
    assert!(archive.checkpoint_range(&next, u64::MAX).await.is_err());
    let saved_second = db.store.get(&second).await?.bytes().await?;
    db.store.delete(&second).await?;
    assert!(archive.restore(&next, target.path()).await.is_err());
    assert_eq!(std::fs::read_dir(target.path())?.count(), 0);
    db.store.put(&second, saved_second.into()).await?;

    let key = archive.part(base.manifest.sequence + 1, &digest, 0);
    let width = NATIVE_RANGE + TAG_SIZE;
    let saved = archive
        .body(&key, PART_SIZE + PART_SIZE / NATIVE_RANGE * TAG_SIZE)
        .await?;
    let mut shifted = saved.to_vec();
    shifted[..width].copy_from_slice(&saved[width..2 * width]);
    db.store.put(&key, shifted.into()).await?;
    assert!(archive.checkpoint_range(&next, 0).await.is_err());
    assert!(archive.checkpoint_range(&next, 1).await.is_ok());
    assert!(archive.restore(&next, target.path()).await.is_err());
    assert_eq!(std::fs::read_dir(target.path())?.count(), 0);
    db.store.put(&key, saved.into()).await?;

    // The first part cannot be read until the second GET starts.
    let reader = Database::new(
        Arc::new(GatedStore {
            store: db.store.clone(),
            gate: Gate::ReadAfter { first: key, second },
            started: Notify::new(),
        }),
        db.prefix.clone(),
        KEY,
    );
    let reader = NativeArchive::new(&reader, archive.owner);
    let restored = tokio::time::timeout(
        Duration::from_secs(10),
        reader.restore(&next, target.path()),
    )
    .await
    .context("second part GET did not start while the first was pending")??;
    assert_eq!(std::fs::read(restored.path().join(DATABASE_FILE))?, image);
    let (_db, conn) = native(&restored.path().join(DATABASE_FILE)).await?;
    let mut rows = conn
        .query("SELECT length(note) FROM orders WHERE id=1", ())
        .await?;
    assert_eq!(
        rows.next()
            .await?
            .context("missing large order")?
            .get::<i64>(0)?,
        5242880
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn embedded_archive_binds_the_source_and_restores_exact_receipts_before_install() -> Result<()>
{
    let root = tempfile::tempdir()?;
    let archive = Database::new(Arc::new(InMemory::new()), "orders".into(), KEY);
    let directory = root.path().join("primary");
    let source = Database::open(&directory, KEY).await?;

    let nested = Database::new_local(
        Arc::new(crate::open_local_store(&directory)?),
        "nested".into(),
        KEY,
    );
    assert!(source.backup(&nested).await.is_err());
    assert!(!directory.join("nested").exists());
    let schema = source
        .execute("CREATE TABLE orders(id INTEGER PRIMARY KEY, note)", ())
        .await?;
    let one = source
        .execute("INSERT INTO orders VALUES(1,'only once')", ())
        .await?;
    assert_eq!(source.backup(&archive).await?, Some(one));
    let stale = archive.restore(&root.path().join("stale")).await?;
    let two = source
        .execute("INSERT INTO orders VALUES(2,'second')", ())
        .await?;
    let owner_key = archive.storage_owner_path();
    let binding = archive.store.get(&owner_key).await?.bytes().await?;
    archive.store.delete(&owner_key).await?;
    assert!(source.backup(&archive).await.is_err());
    archive.store.put(&owner_key, binding.into()).await?;
    drop(source);
    let source = Database::open(&directory, KEY).await?;
    assert_eq!(source.backup(&archive).await?, Some(two));
    let (revision, bytes) = archive.backup_info().await?.unwrap();
    assert_eq!(revision, two.revision);
    assert!(bytes > 0);
    // A copy can still have the correct source identity and a different commit
    // at exactly the same revision. It cannot append to the original archive.
    let fork = stale
        .execute("INSERT INTO orders VALUES(99,'fork')", ())
        .await?;
    assert_eq!(fork.revision, two.revision);
    assert_ne!(fork, two);
    assert!(stale.backup(&archive).await.is_err());
    let wrong_key = Database::new(archive.store.clone(), "orders".into(), [0; 32]);
    assert!(
        wrong_key
            .restore(&root.path().join("wrong-key"))
            .await
            .is_err()
    );

    let foreign = Database::open(root.path().join("another"), KEY).await?;
    foreign.execute("CREATE TABLE unrelated(id)", ()).await?;
    assert!(foreign.backup(&archive).await.is_err());
    assert!(archive.restore(&directory).await.is_err());
    let owner = archive.read_owner().await?.unwrap();
    let native = NativeArchive::new(&archive, owner);
    let tip = native.tip().await?.unwrap();
    let slot = native.marker(tip.manifest.sequence);
    let saved = native.body(&slot, MAX_CONFIRMATION).await?;
    let mut altered = saved.to_vec();
    altered[0] ^= 1;
    archive.store.put(&slot, altered.into()).await?;
    let destination = root.path().join("restored");
    assert!(archive.restore(&destination).await.is_err());
    assert!(!destination.exists());
    archive.store.put(&slot, saved.into()).await?;
    drop(source);
    let restored = archive.restore(&destination).await?;
    assert_eq!(restored.committed_head().await?, Some(two));
    for r in [schema, one, two] {
        assert_eq!(restored.receipt_at(r.revision).await?, Some(r));
    }
    let read = restored.begin().await?;
    let mut rows = read.query("SELECT count(*) FROM orders", ()).await?;
    assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 2);
    drop(rows);
    drop(read);
    let next = restored
        .execute("INSERT INTO orders VALUES(3,'after restore')", ())
        .await?;
    assert_eq!(restored.backup(&archive).await?, Some(next));
    Ok(())
}

#[tokio::test]
async fn an_empty_embedded_database_has_a_restorable_checkpoint() -> Result<()> {
    let root = tempfile::tempdir()?;
    let archive = Database::new(Arc::new(InMemory::new()), "empty".into(), KEY);
    let source = Database::open(root.path().join("primary"), KEY).await?;
    // A genuinely empty database has a restorable authenticated checkpoint.
    assert_eq!(archive.backup_info().await?, None);
    assert_eq!(source.backup(&archive).await?, None);
    assert!(matches!(archive.backup_info().await?, Some((0, 1..))));
    let empty = archive.restore(&root.path().join("empty")).await?;
    assert!(empty.committed_head().await?.is_none());
    drop(empty);

    Ok(())
}

#[tokio::test]
async fn inline_tail_confirms_one_object_and_large_tail_requires_verified_external_data()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let primary = Database::open(root.path().join("primary"), KEY).await?;
    let objects = Database::new(Arc::new(InMemory::new()), "orders".into(), KEY);
    primary
        .execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body BLOB)", ())
        .await?;
    primary.backup(&objects).await?;
    let archive = NativeArchive::new(&objects, objects.read_owner().await?.unwrap());
    let base = archive.tip().await?.unwrap();
    let directory = root.path().join("replica");
    let receiver = replica::NativeReplica::open(&directory, &archive).await?;
    receiver.advance(&archive, &base).await?;
    primary
        .execute("INSERT INTO docs VALUES(1,zeroblob(8192))", ())
        .await?;
    primary.backup(&objects).await?;
    let small = archive.tip().await?.unwrap();
    assert!(small.manifest.inline_len() > MAX_HEADER);
    assert!(matches!(
        objects
            .store
            .head(&archive.part(small.manifest.sequence, &small.manifest.digest, 0))
            .await,
        Err(object_store::Error::NotFound { .. })
    ));
    let slot = archive.marker(small.manifest.sequence);
    let bytes = archive.body(&slot, MAX_CONFIRMATION).await?;
    let header = archive.confirmation(small.manifest.sequence, false).await?;
    assert!(header.inline.is_empty());
    assert_eq!(
        bytes.len(),
        CONFIRMATION_HEADER + header.metadata.len() + small.manifest.inline_len()
    );
    let mut wrong = bytes.to_vec();
    *wrong.last_mut().unwrap() ^= 1;
    objects.store.put(&slot, wrong.into()).await?;
    assert!(receiver.advance(&archive, &small).await.is_err());
    assert_eq!(receiver.tip(), Some(base.clone()));
    objects
        .store
        .put(&slot, bytes.slice(..bytes.len() - 1).into())
        .await?;
    assert!(archive.tip().await.is_err());
    let mut extra = bytes.to_vec();
    extra.push(0);
    objects.store.put(&slot, extra.into()).await?;
    assert!(archive.tip().await.is_err());
    objects.store.put(&slot, bytes.into()).await?;
    receiver.advance(&archive, &small).await?;
    assert_eq!(
        std::fs::metadata(directory.join("current-v1"))?.len(),
        8 + header.metadata.len() as u64
    );

    primary
        .execute("INSERT INTO docs VALUES(2,zeroblob(524288))", ())
        .await?;
    primary.backup(&objects).await?;
    let large = archive.tip().await?.unwrap();
    assert!(large.manifest.after.is_some() && large.manifest.size > INLINE_LOG as u64);
    let header = archive.confirmation(large.manifest.sequence, true).await?;
    assert!(header.inline.is_empty());
    let part = archive.part(large.manifest.sequence, &large.manifest.digest, 0);
    let data = archive.body(&part, PART_SIZE).await?;
    objects.store.delete(&part).await?;
    assert!(receiver.advance(&archive, &large).await.is_err());
    assert_eq!(receiver.tip(), Some(small));
    let mut corrupt = data.to_vec();
    corrupt[0] ^= 1;
    objects.store.put(&part, corrupt.into()).await?;
    assert!(archive.restore(&large, root.path()).await.is_err());
    objects.store.put(&part, data.into()).await?;
    receiver.advance(&archive, &large).await?;
    assert_eq!(receiver.tip(), Some(large));
    let (conn, _) = receiver.read().await?.unwrap();
    let row = conn
        .query("SELECT sum(length(body)) FROM docs", ())
        .await?
        .next()
        .await?
        .unwrap();
    assert_eq!(row.get::<i64>(0)?, 8192 + 524288);
    Ok(())
}

#[tokio::test]
async fn import_restores_a_snapshot_into_an_empty_archive() -> Result<()> {
    let root = tempfile::tempdir()?;
    let source = Database::open(root.path().join("prod"), KEY).await?;
    source.execute("CREATE TABLE notes(body TEXT)", ()).await?;
    let dumped = source
        .execute("INSERT INTO notes VALUES('kept')", ())
        .await?;
    drop(source);
    let snapshot = root.path().join("prod");
    let destination = Database::new(Arc::new(InMemory::new()), "dev".into(), KEY);
    let disk = root.path().join("dev-disk");
    let receipt = crate::cluster::Cluster::import(&destination, None, &disk, &snapshot).await?;
    assert_eq!(receipt, dumped);

    let clone = Database::open(disk.join("data"), KEY).await?;
    let mut rows = clone.query("SELECT body FROM notes", ()).await?;
    assert_eq!(rows.next().await?.unwrap().get::<String>(0)?, "kept");
    assert_eq!(clone.latest_receipt().await?, Some(receipt));

    assert!(
        crate::cluster::Cluster::import(&destination, None, &disk.join("second"), &snapshot)
            .await
            .is_err()
    );
    Ok(())
}

#[tokio::test]
async fn an_incomplete_snapshot_does_not_install_or_activate_an_archive() -> Result<()> {
    use crate::cluster::Cluster;

    let root = tempfile::tempdir()?;
    let source = Database::open(root.path().join("source"), KEY).await?;
    source.execute("CREATE TABLE events(v)", ()).await?;
    let archive = Database::new(Arc::new(InMemory::new()), "source".into(), KEY);
    source.backup(&archive).await?;
    let expected = source.execute("INSERT INTO events VALUES(42)", ()).await?;
    drop(source);
    let snapshot = root.path().join("source");
    crate::native_snapshot::write_receipt(&snapshot, &KEY, expected)?;

    let log = snapshot.join("main.db-log");
    let saved_log = root.path().join("saved-log");
    std::fs::rename(&log, &saved_log)?;
    let destination = Database::new(Arc::new(InMemory::new()), "destination".into(), KEY);
    let disk = root.path().join("disk");
    let standalone = Database::open(root.path().join("standalone"), KEY).await?;
    let empty = root.path().join("empty");
    let empty_db = Database::open(&empty, KEY).await?;
    drop(empty_db);
    assert!(
        Cluster::import(&destination, None, &disk, &empty)
            .await
            .is_err()
    );
    assert!(standalone.import(&snapshot, Some(KEY)).await.is_err());
    assert_eq!(standalone.latest_receipt().await?, None);
    assert!(
        Cluster::import(&destination, None, &disk, &snapshot)
            .await
            .is_err()
    );
    assert!(!disk.join("data").exists());
    assert_eq!(destination.read_owner().await?, None);

    std::fs::rename(saved_log, &log)?;
    assert_eq!(
        Cluster::import(&destination, None, &disk, &snapshot).await?,
        expected
    );

    std::fs::remove_file(snapshot.join(".limebase-snapshot"))?;
    let imported = standalone.import(&snapshot, Some(KEY)).await?;
    assert_eq!(imported.revision, 1);
    let mut rows = standalone.query("SELECT v FROM events", ()).await?;
    assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 42);
    Ok(())
}

#[tokio::test]
async fn hosted_archive_queries_bound_cold_and_installed_rows() -> Result<()> {
    use crate::sql::{QueryError, QueryLimits, query_archive};
    let root = tempfile::tempdir()?;
    let primary = Database::open(root.path().join("primary"), KEY).await?;
    let archive = Database::new(Arc::new(InMemory::new()), "limits".into(), KEY).with_query_limits(
        QueryLimits {
            max_result_bytes: 1024,
            ..Default::default()
        },
    );
    let receipt = primary
        .execute("CREATE TABLE ledger(id INTEGER PRIMARY KEY)", ())
        .await?;
    assert_eq!(primary.backup(&archive).await?, Some(receipt));
    let replica = archive
        .open_archive_replica(root.path().join("reader"))
        .await?;
    for installed in [false, true] {
        if installed {
            assert_eq!(replica.refresh().await?, Some(receipt));
        }
        let snapshot = replica.snapshot().await?.unwrap();
        let err = query_archive(
            &snapshot,
            "SELECT zeroblob(500) UNION ALL SELECT zeroblob(500)",
        )
        .await
        .unwrap_err();
        assert_eq!(
            err.downcast_ref::<QueryError>(),
            Some(&QueryError::ResultTooBig)
        );
        assert_eq!(query_archive(&snapshot, "SELECT 1").await?.rows.len(), 1);
    }
    let restored = archive.restore(&root.path().join("replacement")).await?;
    assert_eq!(restored.committed_head().await?, Some(receipt));
    let new_head = restored.execute("INSERT INTO ledger VALUES(1)", ()).await?;
    assert_eq!(restored.backup(&archive).await?, Some(new_head));
    primary.execute("INSERT INTO ledger VALUES(2)", ()).await?;
    assert!(primary.backup(&archive).await.is_err());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn packed_checkpoint_replays_schema_and_rows_and_restores_offline() -> Result<()> {
    let root = tempfile::tempdir()?;
    let source = Database::open(root.path().join("source"), KEY).await?;
    let db = Database::new(Arc::new(InMemory::new()), "jobs".into(), KEY);
    let first = source
        .execute(
            "CREATE TABLE jobs(id INTEGER PRIMARY KEY, code INTEGER UNIQUE, body BLOB)",
            (),
        )
        .await?;
    source
        .execute(
            "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<1024)
        INSERT INTO jobs SELECT i, i+1000, randomblob(940) FROM n",
            (),
        )
        .await?;
    // Force actual materialization before scattering holes across leaf pages.
    let dense = Database::new(Arc::new(InMemory::new()), "dense".into(), KEY);
    source.backup(&dense).await?;
    let owner = source.native_source_id()?;
    assert!(
        NativeArchive::new(&dense, owner)
            .tip()
            .await?
            .unwrap()
            .manifest
            .packed_v1
            .is_none()
    );
    let deleted = source
        .execute("DELETE FROM jobs WHERE id % 3=0", ())
        .await?;
    source.backup(&db).await?;
    let archive = NativeArchive::new(&db, owner);
    let base = archive.tip().await?.unwrap();
    let m = &base.manifest;
    assert!(m.packed_v1.is_some());
    let part = archive.part(m.sequence, &m.part_id(), 0);
    let bytes = db.store.head(&part).await?.size;
    eprintln!("fragmented checkpoint {} -> {bytes} bytes", m.size);
    assert!(bytes < m.size * 4 / 5);
    assert_eq!(db.cleanup_archive(false).await?.published, 1);
    let replica = db.open_archive_replica(root.path().join("replica")).await?;
    assert_eq!(replica.refresh().await?, Some(deleted));
    source
        .execute("ALTER TABLE jobs ADD COLUMN status INTEGER", ())
        .await?;
    source
        .execute("UPDATE jobs SET status=1 WHERE code=1001", ())
        .await?;
    let last = source
        .execute(
            "INSERT INTO jobs VALUES(2000,5000,randomblob(300000),2)",
            (),
        )
        .await?;
    source.backup(&db).await?;
    let tail = archive.tip().await?.unwrap();
    assert!(tail.manifest.after.is_some());
    assert_eq!(tail.manifest.packed_v1, m.packed_v1);
    assert!(tail.manifest.size > INLINE_LOG as u64);
    let cold = db.open_archive_replica(root.path().join("cold")).await?;
    let snap = cold.snapshot().await?.unwrap();
    assert_eq!(snap.receipt(), Some(last));
    let sql = "SELECT sum(status),sum(length(body)),count(*) FROM jobs";
    let row = snap.query(sql, ()).await?.next().await?.unwrap();
    assert_eq!(
        (row.get::<i64>(0)?, row.get::<i64>(1)?, row.get::<i64>(2)?),
        (3, 683 * 940 + 300000, 684)
    );
    assert_eq!(replica.refresh().await?, Some(last));
    let online = db.restore(&root.path().join("online")).await?;
    db.store.delete(&part).await?;
    let local = replica.restore(&root.path().join("offline")).await?;
    for restored in [online, local] {
        assert_eq!(restored.committed_head().await?, Some(last));
        for r in [first, deleted, last] {
            assert_eq!(restored.receipt_at(r.revision).await?, Some(r));
        }
        let tx = restored.begin().await?;
        let row = tx.query(sql, ()).await?.next().await?.unwrap();
        assert_eq!(
            (row.get::<i64>(0)?, row.get::<i64>(1)?, row.get::<i64>(2)?),
            (3, 683 * 940 + 300000, 684)
        );
        drop(tx);
        restored
            .execute("DELETE FROM jobs WHERE code=5000", ())
            .await?;
    }
    Ok(())
}

#[tokio::test]
async fn packed_freelist_rejects_corrupt_directory_body_and_truncation() -> Result<()> {
    let root = tempfile::tempdir()?;
    let source = Database::open(root.path().join("source"), KEY).await?;
    let db = Database::new(Arc::new(InMemory::new()), "jobs".into(), KEY);
    source
        .execute("CREATE TABLE jobs(id INTEGER PRIMARY KEY, data BLOB)", ())
        .await?;
    for _ in 0..5 {
        source
            .execute("INSERT INTO jobs(data) VALUES(randomblob(1048576))", ())
            .await?;
    }
    source
        .backup(&Database::new(
            Arc::new(InMemory::new()),
            "initial".into(),
            KEY,
        ))
        .await?;
    let head = source.execute("DELETE FROM jobs WHERE id>1", ()).await?;
    source.backup(&db).await?;
    let archive = NativeArchive::new(&db, source.native_source_id()?);
    let base = archive.tip().await?.unwrap();
    let m = &base.manifest;
    assert!(m.packed_v1.is_some());
    assert!(m.size > PART_SIZE as u64);
    let part = archive.part(m.sequence, &m.part_id(), 1);
    let saved = db.store.get(&part).await?.bytes().await?;
    let last = m.size.div_ceil(NATIVE_RANGE as u64) - 1;
    let destination = root.path().join("restored");
    for i in [0, saved.len() - 1, saved.len()] {
        let mut corrupt = saved.to_vec();
        if i < corrupt.len() {
            corrupt[i] ^= 1;
        } else {
            corrupt.pop();
        }
        db.store.put(&part, corrupt.into()).await?;
        assert!(archive.checkpoint_range(&base, last).await.is_err());
        assert!(db.restore(&destination).await.is_err());
        assert!(!destination.exists());
    }
    db.store.put(&part, saved.into()).await?;
    assert_eq!(
        archive.checkpoint_range(&base, last).await?.len() as u64,
        m.size - last * NATIVE_RANGE as u64
    );
    let restored = db.restore(&destination).await?;
    assert_eq!(restored.committed_head().await?, Some(head));
    restored
        .execute("INSERT INTO jobs(data) VALUES(randomblob(1048576))", ())
        .await?;
    Ok(())
}

#[tokio::test]
async fn cancelled_packed_publication_keeps_the_old_tip_and_retry_can_win() -> Result<()> {
    let root = tempfile::tempdir()?;
    let source = Database::open(root.path().join("source"), KEY).await?;
    let objects = Database::new(Arc::new(InMemory::new()), "jobs".into(), KEY);
    source
        .execute("CREATE TABLE jobs(id INTEGER PRIMARY KEY, data BLOB)", ())
        .await?;
    let first = source
        .execute("INSERT INTO jobs VALUES(1,randomblob(524288))", ())
        .await?;
    source.backup(&objects).await?;
    let archive = NativeArchive::new(&objects, source.native_source_id()?);
    let old = archive.tip().await?.unwrap();
    assert!(old.manifest.packed_v1.is_none());
    source.execute("DELETE FROM jobs", ()).await?;
    // Rotate the source so that the next archive position needs a new image.
    let other = Database::new(Arc::new(InMemory::new()), "other".into(), KEY);
    source.backup(&other).await?;
    let gate = Arc::new(GatedStore {
        store: objects.store.clone(),
        gate: Gate::PausePut(archive.marker(2)),
        started: Notify::new(),
    });
    let blocked = Database::new(gate.clone(), objects.prefix.clone(), KEY);
    let latest;
    {
        let pending = source.backup(&blocked);
        tokio::pin!(pending);
        tokio::select! {
            result=&mut pending=>anyhow::bail!("unexpected upload result {result:?}"),
            result=tokio::time::timeout(Duration::from_secs(10),gate.started.notified())=>result?,
        }
        // A paused object store must not retain the writer barrier.
        latest = tokio::time::timeout(
            Duration::from_secs(3),
            source.execute("INSERT INTO jobs VALUES(2,x'ffee')", ()),
        )
        .await??;
        assert_eq!(archive.tip().await?, Some(old.clone()));
        assert_eq!(objects.cleanup_archive(true).await?.unresolved, 1);
    }
    let recovered = objects.restore(&root.path().join("previous")).await?;
    assert_eq!(recovered.committed_head().await?, Some(first));
    assert_eq!(source.backup(&objects).await?, Some(latest));
    let winner = archive.tip().await?.unwrap();
    assert!(winner.manifest.packed_checkpoint().is_some());
    let report = objects.cleanup_archive(true).await?;
    assert_eq!(
        (report.published, report.unreachable, report.unresolved),
        (2, 1, 0)
    );
    let restored = objects.restore(&root.path().join("current")).await?;
    assert_eq!(restored.committed_head().await?, Some(latest));
    assert_eq!(restored.receipt_at(first.revision).await?, Some(first));
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scheduled_backups_skip_idle_preserve_fallback_and_retire_old_parts() -> Result<()> {
    use crate::cluster::{BackupSchedule, Cluster, ClusterConfig, Route};
    use tokio::time::{sleep, timeout};

    assert!(BackupSchedule::new(Duration::ZERO).is_err());
    assert!(BackupSchedule::new(Duration::MAX).is_err());
    let root = tempfile::tempdir()?;
    let store = Arc::new(InMemory::new());
    let db = Database::new(store.clone(), "scheduled".into(), KEY);
    let config = ClusterConfig::fixed(root.path().join("writer"), "peers")?
        .with_backup_schedule(BackupSchedule::new(Duration::from_millis(80))?.with_pruning());
    let cluster = Cluster::open_configured(db.clone(), config)?;
    let source = timeout(Duration::from_secs(15), async {
        loop {
            if let Ok(Route::Local { db }) = cluster.route() {
                break db;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    let archive = NativeArchive::new(&db, source.native_source_id()?);
    let initial = archive.tip().await?.unwrap();
    assert_eq!(initial.manifest.checkpoint, 1);
    let first_part = archive.part(1, &initial.manifest.part_id(), 0);
    store.head(&first_part).await?;
    let wait_full = |receipt: Receipt| {
        let archive = &archive;
        timeout(Duration::from_secs(15), async move {
            loop {
                let tip = archive.tip().await?.unwrap();
                if tip.receipt() == Some(receipt) && tip.manifest.after.is_none() {
                    return Ok::<_, anyhow::Error>(tip);
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
    };
    let first = source
        .execute("CREATE TABLE jobs(id INTEGER PRIMARY KEY)", ())
        .await?;
    wait_full(first).await??;
    let last = source.execute("INSERT INTO jobs VALUES(1)", ()).await?;
    let tip = wait_full(last).await??;
    timeout(Duration::from_secs(15), async {
        while store.head(&first_part).await.is_ok() {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    sleep(Duration::from_millis(250)).await;
    assert_eq!(archive.tip().await?.unwrap().tag, tip.tag);
    assert_eq!(
        db.restore(&root.path().join("latest"))
            .await?
            .latest_receipt()
            .await?,
        Some(last)
    );
    assert_eq!(
        db.restore_previous_backup(&root.path().join("prior"))
            .await?
            .latest_receipt()
            .await?,
        Some(first)
    );
    Ok(())
}

#[tokio::test]
async fn scheduled_checkpoint_reconciles_existing_stream_after_restart() -> Result<()> {
    let root = tempfile::tempdir()?;
    let db = Database::new(Arc::new(InMemory::new()), "scheduled".into(), KEY);
    let path = root.path().join("writer");
    let source = Database::open(&path, KEY).await?;
    let archive = NativeArchive::new(&db, source.native_source_id()?);
    source.backup(&db).await?;
    assert_eq!(source.scheduled_checkpoint(&db).await?, None);
    assert_eq!(archive.tip().await?.unwrap().manifest.sequence, 1);
    let last = source
        .execute("CREATE TABLE jobs(id INTEGER PRIMARY KEY)", ())
        .await?;
    source.backup(&db).await?;
    assert!(archive.tip().await?.unwrap().manifest.after.is_some());
    drop(source);
    let reopened = Database::open(&path, KEY).await?;
    assert_eq!(reopened.scheduled_checkpoint(&db).await?, Some(last));
    let full = archive.tip().await?.unwrap();
    assert!(full.manifest.after.is_none());
    assert_eq!(reopened.scheduled_checkpoint(&db).await?, Some(last));
    assert_eq!(archive.tip().await?.unwrap().tag, full.tag);
    Ok(())
}

#[cfg(feature = "ha")]
#[tokio::test]
async fn bundles_survive_interrupted_collection_and_respect_floor_and_pins() -> Result<()> {
    let root = tempfile::tempdir()?;
    let path = root.path().join("writer.db");
    let (_engine, conn) = native(&path).await?;
    pragma(&conn, "PRAGMA journal_mode=mvcc").await?;
    conn.execute("CREATE TABLE jobs(id INTEGER PRIMARY KEY)", ())
        .await?;
    pragma(&conn, "PRAGMA wal_checkpoint(TRUNCATE)").await?;
    let db = Database::new(Arc::new(InMemory::new()), "bundles".into(), KEY);
    let recent = RecentPoints::default();
    let archive = NativeArchive::new(&db, db.claim_fixed_archive().await?);
    let capture = capture_checkpoint(&conn, &path, root.path(), None)?;
    // An unchanged private checkpoint is a valid interval with no frames.
    let dir = Arc::new(tempfile::tempdir()?);
    std::fs::copy(&path, dir.path().join(DATABASE_FILE))?;
    let stage = tempfile::tempdir()?;
    let delta = incremental::encode::patch(
        &mut crate::ha::projection::Image::open(dir.clone())?,
        &mut crate::ha::projection::Image::open(dir)?,
        &KEY,
        File::create(stage.path().join("payload"))?,
    )?;
    let interval = Capture {
        payload: Payload::staged(stage),
        ..capture.clone()
    };
    let mut history = Vec::new();
    for index in 1..=65 {
        let full = matches!(index, 1 | 65);
        let point = Point {
            sql: true,
            index,
            micros: 100 * index,
            delta: (!full).then_some(delta),
        };
        let source = if full { &capture } else { &interval };
        let (tip, _) = archive
            .publish_point(history.last(), source.clone(), Some(point))
            .await?;
        history.push(tip);
        if index == 64 {
            assert_eq!(db.closed_intervals(), 0);
            assert!(db.compact_intervals(0, 64, &recent).await.is_err());
        }
    }
    let key = archive.bundle_key(1);
    let loose = archive.marker(10);
    let original = archive.body(&loose, MAX_CONFIRMATION).await?;
    let mut bad = original.to_vec();
    bad[4] ^= 1;
    db.store.put(&loose, bad.into()).await?;
    assert!(db.compact_intervals(0, 64, &recent).await.is_err());
    assert!(db.store.head(&key).await.is_err());
    assert!(db.store.head(&archive.marker(1)).await.is_ok());
    db.store.put(&loose, original.clone().into()).await?;
    // A bad staged copy cannot authorize deletion, even if its remote
    // counterpart is intact. A retry can rebuild from the durable originals.
    recent.remember(archive.owner, 10, Bytes::from_static(b"bad"));
    assert!(db.compact_intervals(0, 64, &recent).await.is_err());
    assert!(db.store.head(&key).await.is_err());
    assert!(db.store.head(&loose).await.is_ok());
    let pin = archive.pin(&history[9]).await?;
    assert_eq!(db.compact_intervals(0, 64, &recent).await?, 64);
    assert!(db.store.head(&loose).await.is_err());
    assert_eq!(archive.tip().await?.as_ref(), history.last());
    // A delayed loser must not shadow a bundle. A corrupt stored bundle
    // must not authorize cleanup of any surviving loose marker either.
    db.store.put(&loose, vec![0; 64].into()).await?;
    assert_eq!(archive.read(10).await?, history[9]);
    let packed = archive.body(&key, 1 << 20).await?;
    db.store
        .put(&key, packed.slice(..packed.len() - 1).into())
        .await?;
    assert!(db.compact_intervals(0, 64, &recent).await.is_err());
    assert!(db.store.head(&loose).await.is_ok());
    db.store.put(&key, packed.into()).await?;
    assert_eq!(db.compact_intervals(0, 64, &recent).await?, 64);
    assert!(db.store.head(&loose).await.is_err());
    archive.restore(&history[62], root.path()).await?;
    for index in 66..=67 {
        if index == 67 {
            // Floor 65 keeps its predecessor inside this bundle.
            db.prune_backups(root.path(), true).await?;
            assert_eq!(archive.read(64).await?, history[63]);
        }
        let point = Point {
            sql: true,
            index,
            micros: 100 * index,
            delta: None,
        };
        let (tip, _) = archive
            .publish_point(history.last(), capture.clone(), Some(point))
            .await?;
        history.push(tip);
    }
    let report = db.prune_backups(root.path(), true).await?;
    assert_eq!(report.pinned, 1);
    assert_eq!(archive.read(10).await?, history[9]);
    pin.release().await;
    let preview = db.prune_backups(root.path(), false).await?;
    assert_eq!(preview.confirmations, 64);
    assert_eq!(db.prune_backups(root.path(), true).await?, preview);
    assert!(db.store.head(&key).await.is_err());
    assert_eq!(archive.read(65).await?, history[64]);
    // A run with a new full image in the middle must stay entirely loose.
    for index in 68..=193 {
        let point = Point {
            sql: true,
            index,
            micros: 100 * index,
            delta: if index == 150 { None } else { Some(delta) },
        };
        let source = if index == 150 { &capture } else { &interval };
        let (tip, _) = archive
            .publish_point(history.last(), source.clone(), Some(point))
            .await?;
        history.push(tip);
    }
    assert_eq!(db.compact_intervals(64, 192, &recent).await?, 192);
    assert!(db.store.head(&archive.bundle_key(129)).await.is_err());
    assert!(db.store.head(&archive.marker(149)).await.is_ok());
    assert!(db.store.head(&archive.marker(150)).await.is_ok());
    assert_eq!(archive.read(192).await?, history[191]);
    Ok(())
}
