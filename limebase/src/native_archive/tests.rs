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
    let primary = Database::open_native_local(root.path().join("writer"), KEY).await?;
    let archive = Database::new(Arc::new(InMemory::new()), "shop".into(), KEY);
    let created = primary
        .execute("CREATE TABLE ledger(id INTEGER PRIMARY KEY)", ())
        .await?;
    primary.backup_native(&archive).await?;
    let replica = archive.open_archive_replica(&disk).await?;
    assert_eq!(replica.snapshot().await?.unwrap().receipt(), Some(created));
    assert_eq!(replica.refresh().await?, Some(created));
    let old = replica.snapshot().await?.unwrap();
    let paid = primary.execute("INSERT INTO ledger VALUES(23)", ()).await?;
    primary.backup_native(&archive).await?;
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
    let db = Builder::new_local(path.to_str().context("invalid test path")?)
        .experimental_encryption(true)
        .with_encryption(EncryptionOpts {
            cipher: "aes256gcm".into(),
            hexkey: hex::encode(KEY),
        })
        .build()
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
struct GatedPartReads {
    store: Arc<dyn ObjectStore>,
    first: Key,
    second: Key,
    second_started: Notify,
}

impl fmt::Display for GatedPartReads {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("GatedPartReads")
    }
}

#[async_trait::async_trait]
impl ObjectStore for GatedPartReads {
    async fn get_opts(&self, key: &Key, options: GetOptions) -> object_store::Result<GetResult> {
        if key == &self.first {
            self.second_started.notified().await;
        } else if key == &self.second {
            self.second_started.notify_one();
        }
        self.store.get_opts(key, options).await
    }

    async fn put_opts(
        &self,
        key: &Key,
        payload: PutPayload,
        options: PutOptions,
    ) -> object_store::Result<PutResult> {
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
        Arc::new(GatedPartReads {
            store: db.store.clone(),
            first: key,
            second,
            second_started: Notify::new(),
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
    let source = Database::open_native_local(&directory, KEY).await?;

    let nested = Database::new_local(
        Arc::new(crate::open_local_store(&directory)?),
        "nested".into(),
        KEY,
    );
    assert!(source.backup_native(&nested).await.is_err());
    assert!(!directory.join("nested").exists());
    let schema = source
        .execute("CREATE TABLE orders(id INTEGER PRIMARY KEY, note)", ())
        .await?;
    let one = source
        .execute("INSERT INTO orders VALUES(1,'only once')", ())
        .await?;
    assert_eq!(source.backup_native(&archive).await?, Some(one));
    let stale = archive
        .restore_native_local(&root.path().join("stale"))
        .await?;
    let two = source
        .execute("INSERT INTO orders VALUES(2,'second')", ())
        .await?;
    let owner_key = archive.storage_owner_path();
    let binding = archive.store.get(&owner_key).await?.bytes().await?;
    archive.store.delete(&owner_key).await?;
    assert!(source.backup_native(&archive).await.is_err());
    archive.store.put(&owner_key, binding.into()).await?;
    drop(source);
    let source = Database::open_native_local(&directory, KEY).await?;
    assert_eq!(source.backup_native(&archive).await?, Some(two));
    let (revision, bytes) = archive.native_backup_info().await?.unwrap();
    assert_eq!(revision, two.revision);
    assert!(bytes > 0);
    // A copy can still have the correct source identity and a different commit
    // at exactly the same revision. It cannot append to the original archive.
    let fork = stale
        .execute("INSERT INTO orders VALUES(99,'fork')", ())
        .await?;
    assert_eq!(fork.revision, two.revision);
    assert_ne!(fork, two);
    assert!(stale.backup_native(&archive).await.is_err());
    let wrong_key = Database::new(archive.store.clone(), "orders".into(), [0; 32]);
    assert!(
        wrong_key
            .restore_native_local(&root.path().join("wrong-key"))
            .await
            .is_err()
    );

    let foreign = Database::open_native_local(root.path().join("another"), KEY).await?;
    foreign.execute("CREATE TABLE unrelated(id)", ()).await?;
    assert!(foreign.backup_native(&archive).await.is_err());
    assert!(archive.restore_native_local(&directory).await.is_err());
    let owner = archive.read_owner().await?.unwrap();
    let native = NativeArchive::new(&archive, owner);
    let tip = native.tip().await?.unwrap();
    let slot = native.marker(tip.manifest.sequence);
    let saved = native.body(&slot, MAX_CONFIRMATION).await?;
    let mut altered = saved.to_vec();
    altered[0] ^= 1;
    archive.store.put(&slot, altered.into()).await?;
    let destination = root.path().join("restored");
    assert!(archive.restore_native_local(&destination).await.is_err());
    assert!(!destination.exists());
    archive.store.put(&slot, saved.into()).await?;
    drop(source);
    let restored = archive.restore_native_local(&destination).await?;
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
    assert_eq!(restored.backup_native(&archive).await?, Some(next));
    Ok(())
}

#[tokio::test]
async fn an_empty_embedded_database_has_a_restorable_checkpoint() -> Result<()> {
    let root = tempfile::tempdir()?;
    let archive = Database::new(Arc::new(InMemory::new()), "empty".into(), KEY);
    let source = Database::open_native_local(root.path().join("primary"), KEY).await?;
    // A genuinely empty database has a restorable authenticated checkpoint.
    assert_eq!(archive.native_backup_info().await?, None);
    assert_eq!(source.backup_native(&archive).await?, None);
    assert!(matches!(
        archive.native_backup_info().await?,
        Some((0, 1..))
    ));
    let empty = archive
        .restore_native_local(&root.path().join("empty"))
        .await?;
    assert!(empty.committed_head().await?.is_none());
    drop(empty);

    Ok(())
}

#[tokio::test]
async fn inline_tail_confirms_one_object_and_large_tail_requires_verified_external_data()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let primary = Database::open_native_local(root.path().join("primary"), KEY).await?;
    let objects = Database::new(Arc::new(InMemory::new()), "orders".into(), KEY);
    primary
        .execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body BLOB)", ())
        .await?;
    primary.backup_native(&objects).await?;
    let archive = NativeArchive::new(&objects, objects.read_owner().await?.unwrap());
    let base = archive.tip().await?.unwrap();
    let directory = root.path().join("replica");
    let receiver = replica::NativeReplica::open(&directory, &archive).await?;
    receiver.advance(&archive, &base).await?;
    primary
        .execute("INSERT INTO docs VALUES(1,zeroblob(8192))", ())
        .await?;
    primary.backup_native(&objects).await?;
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
        std::fs::metadata(directory.join("current"))?.len(),
        8 + header.metadata.len() as u64
    );

    primary
        .execute("INSERT INTO docs VALUES(2,zeroblob(524288))", ())
        .await?;
    primary.backup_native(&objects).await?;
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
    let source = Database::open_native_local(root.path().join("prod"), KEY).await?;
    source.execute("CREATE TABLE notes(body TEXT)", ()).await?;
    source
        .execute("INSERT INTO notes VALUES('kept')", ())
        .await?;
    let snapshot = root.path().join("snapshot");
    let dumped = source.dump(&snapshot).await?;
    assert!(source.dump(&snapshot).await.is_err());
    assert!(source.dump(&root.path().join("prod/nested")).await.is_err());
    let readable = Database::open_native_local(&snapshot, KEY).await?;
    assert_eq!(readable.latest_receipt().await?, Some(dumped));

    let destination = Database::new(Arc::new(InMemory::new()), "dev".into(), KEY);
    let disk = root.path().join("dev-disk");
    let receipt = crate::cluster::Cluster::import(&destination, None, &disk, &snapshot).await?;
    assert_eq!(receipt, dumped);

    let clone = Database::open_native_local(disk.join("data"), KEY).await?;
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
    let source = Database::open_native_local(root.path().join("source"), KEY).await?;
    source.execute("CREATE TABLE events(v)", ()).await?;
    let archive = Database::new(Arc::new(InMemory::new()), "source".into(), KEY);
    source.backup_native(&archive).await?;
    let expected = source.execute("INSERT INTO events VALUES(42)", ()).await?;
    let snapshot = root.path().join("snapshot");
    assert_eq!(source.dump(&snapshot).await?, expected);

    let log = snapshot.join("main.db-log");
    let saved_log = root.path().join("saved-log");
    std::fs::rename(&log, &saved_log)?;
    let destination = Database::new(Arc::new(InMemory::new()), "destination".into(), KEY);
    let disk = root.path().join("disk");
    let standalone = root.path().join("standalone");
    let empty = root.path().join("empty");
    let empty_db = Database::open_native_local(&empty, KEY).await?;
    let empty_dump = root.path().join("empty-dump");
    assert!(empty_db.dump(&empty_dump).await.is_err());
    assert!(!empty_dump.exists());
    drop(empty_db);
    assert!(
        Cluster::import(&destination, None, &disk, &empty)
            .await
            .is_err()
    );
    assert!(Database::import(&snapshot, &standalone, KEY).await.is_err());
    assert!(!standalone.exists());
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
    assert_eq!(
        Database::import(&snapshot, &standalone, KEY).await?,
        expected
    );
    Ok(())
}

#[tokio::test]
async fn hosted_archive_queries_bound_cold_and_installed_rows() -> Result<()> {
    use crate::sql::{QueryError, QueryLimits, query_archive};
    let root = tempfile::tempdir()?;
    let primary = Database::open_native_local(root.path().join("primary"), KEY).await?;
    let archive = Database::new(Arc::new(InMemory::new()), "limits".into(), KEY).with_query_limits(
        QueryLimits {
            max_result_bytes: 1024,
            ..Default::default()
        },
    );
    let receipt = primary
        .execute("CREATE TABLE ledger(id INTEGER PRIMARY KEY)", ())
        .await?;
    assert_eq!(primary.backup_native(&archive).await?, Some(receipt));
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
    let restored = archive
        .restore_native_local(&root.path().join("replacement"))
        .await?;
    assert_eq!(restored.committed_head().await?, Some(receipt));
    let new_head = restored.execute("INSERT INTO ledger VALUES(1)", ()).await?;
    assert_eq!(restored.backup_native(&archive).await?, Some(new_head));
    primary.execute("INSERT INTO ledger VALUES(2)", ()).await?;
    assert!(primary.backup_native(&archive).await.is_err());
    Ok(())
}
