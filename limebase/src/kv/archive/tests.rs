use super::*;
use crate::kv::Reply;
use object_store::{local::LocalFileSystem, memory::InMemory};

const KEY: [u8; 32] = [11; 32];
const ID: &str = "sessions";

fn memory_archive() -> Database {
    Database::new(
        Arc::new(InMemory::new()),
        Path::from("kv/memory/sessions"),
        KEY,
    )
}

fn source(mode: KvMode, path: &std::path::Path) -> Result<Arc<KvStore>> {
    Ok(Arc::new(KvStore::open(mode, path, KEY, ID)?))
}

fn command(store: &KvStore, args: &[&str]) -> Result<Reply> {
    store.command(
        &args
            .iter()
            .map(|s| s.as_bytes().to_vec())
            .collect::<Vec<_>>(),
    )
}

fn assert_value(store: &KvStore, key: &str, value: Option<&str>) -> Result<()> {
    assert_eq!(
        command(store, &["GET", key])?,
        Reply::Value(value.map(|s| s.as_bytes().to_vec()))
    );
    Ok(())
}

fn publisher(db: &Database) -> Publisher {
    Publisher {
        db: db.clone(),
        cursor: Cursor::Verified(None),
        pending: None,
    }
}

#[tokio::test]
async fn reopens_an_intact_disk_at_a_single_relative_component() -> Result<()> {
    let directory = tempfile::tempdir_in(".")?;
    let name = directory.path().file_name().unwrap();
    let original = source(KvMode::Disk, directory.path())?;
    command(&original, &["SET", "key", "retained"])?;
    drop(original);
    let reopened = open(KvMode::Disk, name.into(), KEY, ID.into(), None).await?;
    assert_value(&reopened, "key", Some("retained"))?;
    Ok(())
}

#[tokio::test]
async fn cold_restore_confirms_a_visible_local_manifest_before_serving() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let backend = Arc::new(crate::open_local_store(dir.path().join("archive"))?);
    let db = Database::new_local(backend, Path::from("kv/memory/sessions"), KEY);
    let store = source(KvMode::Memory, dir.path())?;
    command(&store, &["SET", "key", "value"])?;
    let mut worker = publisher(&db);
    // Both the initial link and its ambiguous-result retry get as far as
    // installing the manifest, then fail the directory durability barrier.
    *db.publications.local_sync_probe.lock().unwrap() = Some(Arc::new(|path, _| {
        if path.ends_with("manifests") {
            return Err(std::io::Error::other(
                "injected manifest directory sync failure",
            ));
        }
        Ok(())
    }));
    assert!(worker.publish(&store).await.is_err());
    assert_eq!(store.confirmed_sequence(), 0);
    assert!(db.store.head(&manifest_path(&db, 1)).await.is_ok());
    let cold_open = || {
        open(
            KvMode::Memory,
            dir.path().into(),
            KEY,
            ID.into(),
            Some(db.clone()),
        )
    };
    assert!(cold_open().await.is_err());
    *db.publications.local_sync_probe.lock().unwrap() = None;
    let restored = cold_open().await?;
    assert_value(&restored, "key", Some("value"))?;
    Ok(())
}

#[tokio::test]
async fn checkpoint_wal_restore_keeps_absolute_expiry_and_overwrites() -> Result<()> {
    for mode in [KvMode::Disk, KvMode::Memory] {
        let dir = tempfile::tempdir()?;
        let db = memory_archive();
        let mut uploader = publisher(&db);
        let store = source(mode, &dir.path().join("writer"))?;
        command(&store, &["SET", "before", "one"])?;
        command(&store, &["SET", "persistent", "old", "PX", "1"])?;
        uploader.publish(&store).await?;
        command(&store, &["SET", "after", "two"])?;
        command(&store, &["SET", "short", "three", "PX", "1"])?;
        command(&store, &["SET", "persistent", "new"])?;
        uploader.publish(&store).await?;
        let head = latest(&db).await?.unwrap();
        assert_eq!(head.segments.len(), 1);
        assert_eq!(head.end(), store.sequence());
        tokio::time::sleep(Duration::from_millis(5)).await;
        let target = dir.path().join("restored");
        let recovered = open(mode, target.clone(), KEY, ID.into(), Some(db.clone())).await?;
        assert_value(&recovered, "before", Some("one"))?;
        assert_value(&recovered, "after", Some("two"))?;
        assert_value(&recovered, "short", None)?;
        assert_value(&recovered, "persistent", Some("new"))?;
        if mode == KvMode::Disk {
            drop(recovered);
            command(&store, &["SET", "local", "ack"])?;
            // Confirm an intact primary can restart with its unpublished WAL.
            let original = dir.path().join("writer");
            drop(store);
            let reopened = open(mode, original, KEY, ID.into(), None).await?;
            assert_value(&reopened, "local", Some("ack"))?;
        }
    }
    Ok(())
}

#[tokio::test]
async fn interrupted_upload_is_invisible_and_missing_wal_fails_cold_open() -> Result<()> {
    let db = memory_archive();
    let temp = tempfile::tempdir()?;
    let mode = KvMode::Disk;
    let store = source(mode, &temp.path().join("writer"))?;
    let mut worker = publisher(&db);
    command(&store, &["SET", "x", "old"])?;
    worker.publish(&store).await?;
    command(&store, &["SET", "x", "new"])?;
    let head = latest(&db).await?.unwrap();
    let unpublished = worker.prepare(&store, Some(&head)).await?;
    assert_eq!(unpublished.end(), store.sequence());
    let recovered = restore(
        &db,
        &latest(&db).await?.unwrap(),
        mode,
        temp.path().join("v1"),
        KEY,
        ID.into(),
    )
    .await?;
    assert_value(&recovered, "x", Some("old"))?;
    worker.publish(&store).await?;
    let head = latest(&db).await?.unwrap();
    db.store
        .delete(&blob_path(&db, head.segments[0].blob))
        .await?;
    let target = temp.path().join("v2");
    assert!(
        open(mode, target.clone(), KEY, ID.into(), Some(db))
            .await
            .is_err()
    );
    assert!(!target.exists());
    Ok(())
}

#[tokio::test]
async fn bucket_failure_does_not_advance_confirmation_and_retry_catches_up() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let backend = Arc::new(LocalFileSystem::new_with_prefix(tmp.path())?);
    let db = Database::new(backend.clone(), Path::from("kv"), KEY);
    let store = source(KvMode::Memory, tmp.path())?;
    let mut worker = publisher(&db);
    command(&store, &["SET", "one", "before"])?;
    worker.publish(&store).await?;
    let first = store.confirmed_sequence();
    let blobs = backend.path_to_filesystem(&db.prefix.clone().join("blobs"))?;
    let aside = blobs.with_extension("offline");
    fs::rename(&blobs, &aside)?;
    fs::write(&blobs, [])?;
    command(&store, &["SET", "two", "during outage"])?;
    assert!(worker.publish(&store).await.is_err());
    assert_eq!(store.confirmed_sequence(), first);
    assert_eq!(latest(&db).await?.unwrap().end(), first);
    command(&store, &["SET", "one", "still available"])?;
    assert_value(&store, "two", Some("during outage"))?;
    fs::remove_file(&blobs)?;
    fs::rename(&aside, &blobs)?;
    worker.publish(&store).await?;
    let head = latest(&db).await?.unwrap();
    assert_eq!(head.end(), store.sequence());
    let restored = restore(
        &db,
        &head,
        KvMode::Memory,
        tmp.path().into(),
        KEY,
        ID.into(),
    )
    .await?;
    assert_value(&restored, "one", Some("still available"))?;
    assert_value(&restored, "two", Some("during outage"))?;
    Ok(())
}

#[tokio::test]
async fn lagging_publisher_replaces_unavailable_wal_with_complete_checkpoint() -> Result<()> {
    let db = memory_archive();
    let temp = tempfile::tempdir()?;
    let mode = KvMode::Memory;
    let store = source(mode, temp.path())?;
    let mut worker = publisher(&db);
    command(&store, &["SET", "key", "old"])?;
    worker.publish(&store).await?;
    // A later local checkpoint contains writes the uploader hasn't seen.
    // Reopening that snapshot discards those native WALs, reproducing a
    // retention gap without depending on RocksDB's timed log scavenger.
    for n in 0..20 {
        command(&store, &["SET", "key", &n.to_string()])?;
    }
    let (base, files) = store.checkpoint()?;
    drop(store);
    let reopened = Arc::new(KvStore::from_checkpoint(
        mode,
        temp.path(),
        KEY,
        ID,
        base,
        files,
    )?);
    command(&reopened, &["SET", "tail", "ok"])?;
    worker.publish(&reopened).await?;
    let head = latest(&db).await?.unwrap();
    assert!(head.segments.is_empty());
    assert_eq!(head.checkpoint, reopened.sequence());
    let restored = restore(&db, &head, mode, temp.path().into(), KEY, ID.into()).await?;
    assert_value(&restored, "key", Some("19"))?;
    assert_value(&restored, "tail", Some("ok"))?;
    Ok(())
}

#[tokio::test]
async fn fully_confirmed_intact_disk_resumes_without_uploading_another_checkpoint() -> Result<()> {
    let db = memory_archive();
    let root = tempfile::tempdir()?;
    let path = root.path().join("writer");
    let store = source(KvMode::Disk, &path)?;
    command(&store, &["SET", "key", "first"])?;
    let mut uploader = publisher(&db);
    uploader.publish(&store).await?;
    command(&store, &["SET", "key", "second"])?;
    uploader.publish(&store).await?;
    let confirmed = latest(&db).await?.unwrap();
    assert_eq!(confirmed.segments.len(), 1);
    drop(store);

    let reopened = source(KvMode::Disk, &path)?;
    let mut resumed = Publisher {
        db: db.clone(),
        cursor: Cursor::IntactDisk(reopened.sequence()),
        pending: None,
    };
    resumed.publish(&reopened).await?;
    assert_eq!(latest(&db).await?.unwrap().generation, confirmed.generation);
    assert_eq!(reopened.confirmed_sequence(), confirmed.end());
    command(&reopened, &["SET", "key", "third"])?;
    resumed.publish(&reopened).await?;
    let head = latest(&db).await?.unwrap();
    assert_eq!(head.generation, confirmed.generation + 1);
    assert_eq!(head.checkpoint, confirmed.checkpoint);
    assert_eq!(head.segments.len(), 2);
    let cold = restore(
        &db,
        &head,
        KvMode::Disk,
        root.path().join("cold"),
        KEY,
        ID.into(),
    )
    .await?;
    assert_value(&cold, "key", Some("third"))?;
    Ok(())
}

#[tokio::test]
async fn intact_disk_never_appends_to_an_unverified_prefix() -> Result<()> {
    let db = memory_archive();
    let temp = tempfile::tempdir()?;
    let mode = KvMode::Disk;
    let original = source(mode, &temp.path().join("original"))?;
    let mut worker = publisher(&db);
    command(&original, &["SET", "original", "one"])?;
    worker.publish(&original).await?;
    let other = source(mode, &temp.path().join("other"))?;
    let stale = other.sequence();
    command(&other, &["SET", "branch", "two"])?;
    command(&other, &["SET", "tail", "three"])?;
    let mut resumed = Publisher {
        db: db.clone(),
        cursor: Cursor::IntactDisk(stale),
        pending: None,
    };
    assert!(resumed.publish(&original).await.is_err());
    assert!(resumed.publish(&other).await.is_err());
    assert_eq!(latest(&db).await?.unwrap().end(), original.sequence());
    resumed.cursor = Cursor::IntactDisk(other.sequence());
    assert!(resumed.publish(&other).await.is_err());
    assert_eq!(latest(&db).await?.unwrap().end(), original.sequence());

    command(&original, &["SET", "local", "ack"])?;
    resumed.cursor = Cursor::IntactDisk(original.sequence());
    resumed.publish(&original).await?;
    let head = latest(&db).await?.unwrap();
    assert_eq!(head.checkpoint, original.sequence());
    assert!(head.segments.is_empty());
    let recovered = restore(
        &db,
        &head,
        mode,
        temp.path().join("recovered"),
        KEY,
        ID.into(),
    )
    .await?;
    assert_value(&recovered, "original", Some("one"))?;
    assert_value(&recovered, "local", Some("ack"))?;
    assert_value(&recovered, "branch", None)?;
    Ok(())
}

#[tokio::test]
async fn returning_old_disk_cannot_erase_a_replacements_confirmed_writes() -> Result<()> {
    let db = memory_archive();
    let root = tempfile::tempdir()?;
    let mode = KvMode::Disk;
    let disk = root.path().join("original");
    let original = source(mode, &disk)?;
    command(&original, &["SET", "shared", "checkpoint"])?;
    publisher(&db).publish(&original).await?;
    // The old writer continues offline; it is fully stopped before replacement.
    for i in 0..8 {
        command(&original, &["SET", "local-only", &i.to_string()])?;
    }
    drop(original);

    let replacement = open(
        mode,
        root.path().join("new"),
        KEY,
        ID.into(),
        Some(db.clone()),
    )
    .await?;
    command(&replacement, &["SET", "replacement", "confirmed"])?;
    tokio::time::timeout(Duration::from_secs(10), async {
        while replacement.confirmed_sequence() != replacement.sequence() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await?;
    drop(replacement);
    let head = latest(&db).await?.unwrap();

    let original = source(mode, &disk)?;
    assert!(original.sequence() > head.end());
    let mut returning = Publisher {
        db: db.clone(),
        cursor: Cursor::IntactDisk(original.sequence()),
        pending: None,
    };
    assert!(returning.publish(&original).await.is_err());
    assert_eq!(latest(&db).await?.unwrap().generation, head.generation);
    let cold = restore(&db, &head, mode, root.path().join("cold"), KEY, ID.into()).await?;
    assert_value(&cold, "replacement", Some("confirmed"))?;
    Ok(())
}

#[tokio::test]
async fn interrupted_disk_takeover_can_only_succeed_from_its_exact_parent() -> Result<()> {
    let db = memory_archive();
    let root = tempfile::tempdir()?;
    let mode = KvMode::Disk;
    let original = source(mode, &root.path().join("original"))?;
    command(&original, &["SET", "shared", "checkpoint"])?;
    publisher(&db).publish(&original).await?;
    drop(original);
    let parent = latest(&db).await?.unwrap();

    // Simulate stopping a fully installed replacement before its first upload.
    for name in ["replacement", "stale"] {
        let path = root.path().join(name);
        drop(restore(&db, &parent, mode, path, KEY, ID.into()).await?);
    }
    for (name, allowed) in [("replacement", true), ("stale", false)] {
        let recovered = source(mode, &root.path().join(name))?;
        let mut worker = Publisher {
            db: db.clone(),
            cursor: Cursor::IntactDisk(recovered.sequence()),
            pending: None,
        };
        assert_eq!(worker.publish(&recovered).await.is_ok(), allowed);
    }
    assert_eq!(
        latest(&db).await?.unwrap().generation,
        parent.generation + 1
    );
    Ok(())
}

#[tokio::test]
async fn retry_after_lost_confirmation_reply_recognizes_exact_manifest() -> Result<()> {
    let db = memory_archive();
    let temp = tempfile::tempdir()?;
    let store = source(KvMode::Memory, temp.path())?;
    command(&store, &["SET", "key", "value"])?;
    let mut worker = publisher(&db);
    worker.publish(&store).await?;
    let original = latest(&db).await?.unwrap();
    // The store accepted the create-only manifest but the uploader received
    // no reply. Reissue the exact same publication after a transport retry.
    let mut retry = Publisher {
        db: db.clone(),
        cursor: Cursor::Verified(None),
        pending: Some(original.clone()),
    };
    retry.publish(&store).await?;
    assert_eq!(latest(&db).await?.unwrap().generation, original.generation);
    assert_eq!(store.confirmed_sequence(), store.sequence());

    let (_, parts) = original.files.first().unwrap();
    let path = blob_path(&db, parts[0]);
    let mut bytes = db.store.get(&path).await?.bytes().await?.to_vec();
    bytes[0] ^= 1;
    db.store.put(&path, bytes.into()).await?;
    assert!(
        restore(
            &db,
            &original,
            KvMode::Memory,
            temp.path().into(),
            KEY,
            ID.into()
        )
        .await
        .is_err()
    );
    Ok(())
}

#[tokio::test]
async fn a_chunked_checkpoint_requires_every_authenticated_part() -> Result<()> {
    let db = memory_archive();
    let root = tempfile::tempdir()?;
    let mode = KvMode::Memory;
    let store = source(mode, root.path())?;
    command(&store, &["SET", "key", "value"])?;
    let (checkpoint, mut snapshot) = store.checkpoint()?;
    let (name, records) = snapshot.pop().unwrap();
    let parts = put_checkpoint_file(&db, records, 32).await?;
    assert!(parts.len() > 2);
    let middle = parts[parts.len() / 2];
    let head = Manifest {
        generation: 1,
        disk_lineage: None,
        checkpoint,
        files: vec![(name, parts)],
        segments: vec![],
    };
    let recover = || restore(&db, &head, mode, root.path().into(), KEY, ID.into());
    let recovered = recover().await?;
    assert_value(&recovered, "key", Some("value"))?;
    db.store.delete(&blob_path(&db, middle)).await?;
    assert!(recover().await.is_err());
    Ok(())
}
