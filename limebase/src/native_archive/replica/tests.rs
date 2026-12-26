use super::*;
use crate::Database;
use object_store::ObjectStoreExt;
use object_store::memory::InMemory;

const KEY: [u8; 32] = [0x63; 32];

async fn scalar(conn: &turso::Connection, sql: &str) -> Result<i64> {
    Ok(conn
        .query(sql, ())
        .await?
        .next()
        .await?
        .context("missing test row")?
        .get(0)?)
}

#[tokio::test]
async fn offline_replica_restores_only_its_signed_prefix_and_continues_the_source_archive()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let primary = Database::open(root.path().join("original"), KEY).await?;
    let objects = Database::new(Arc::new(InMemory::new()), "shop".into(), KEY);
    let schema = primary
        .execute(
            "CREATE TABLE orders(id INTEGER PRIMARY KEY, payload BLOB)",
            (),
        )
        .await?;
    primary
        .execute("INSERT INTO orders VALUES (1, zeroblob(131072))", ())
        .await?;
    primary.backup(&objects).await?;
    let two = primary
        .execute("INSERT INTO orders VALUES (2, NULL)", ())
        .await?;
    primary.backup(&objects).await?;
    let directory = root.path().join("replica");
    let installed = objects.open_archive_replica(&directory).await?;
    let destination = root.path().join("replacement");
    assert!(installed.restore(&destination).await.is_err());
    assert!(!destination.exists());
    assert_eq!(installed.refresh().await?, Some(two));
    drop(installed);

    // Valid, durable frame bytes can be present before the local publication
    // marker. Opening the complete raw log would resurrect this transaction.
    let archive = NativeArchive::new(&objects, objects.read_owner().await?.unwrap());
    let tip = archive.tip().await?.unwrap();
    assert!(tip.manifest.after.is_some());
    let generation = generation(&directory, tip.manifest.checkpoint);
    let third = primary
        .execute("INSERT INTO orders VALUES (3, NULL)", ())
        .await?;
    let suffix = primary
        .native_primary
        .as_ref()
        .unwrap()
        .capture_for_backup(Some(&tip), root.path())
        .await?
        .unwrap();
    assert!(suffix.after.is_some());
    let log_file = generation.join(LOG_FILE);
    let mut log = File::options().append(true).open(&log_file)?;
    let mut bytes = Vec::new();
    tokio::io::AsyncReadExt::read_to_end(&mut suffix.payload.into_reader()?, &mut bytes).await?;
    log.write_all(&bytes)?;
    log.sync_all()?;
    assert!(log.metadata()?.len() > tip.manifest.end.offset);
    drop((log, primary));

    let offline = Database::new(Arc::new(InMemory::new()), "shop".into(), KEY);
    let reader = offline.open_archive_replica(&directory).await?;
    assert!(reader.refresh().await.is_err());
    assert!(
        reader
            .restore(&directory.join("replacement"))
            .await
            .is_err()
    );
    assert!(!directory.join("replacement").exists());
    let pin = reader.snapshot().await?.unwrap();

    let image = generation.join(DATABASE_FILE);
    let mut bytes = fs::read(&image)?;
    *bytes.last_mut().unwrap() ^= 1;
    fs::write(&image, &bytes)?;
    assert!(reader.restore(&destination).await.is_err());
    assert!(!destination.exists());
    *bytes.last_mut().unwrap() ^= 1;
    fs::write(&image, bytes)?;

    let log = fs::read(&log_file)?;
    fs::write(&log_file, &log[..tip.manifest.end.offset as usize - 1])?;
    assert!(reader.restore(&destination).await.is_err());
    assert!(!destination.exists());
    let mut damaged = log.clone();
    let first = tip.manifest.after.as_ref().unwrap().offset;
    damaged[((first + tip.manifest.end.offset) / 2) as usize] ^= 1;
    fs::write(&log_file, damaged)?;
    assert!(reader.restore(&destination).await.is_err());
    assert!(!destination.exists());
    fs::write(&log_file, &log)?;
    #[cfg(unix)]
    fs::set_permissions(&image, std::os::unix::fs::PermissionsExt::from_mode(0o400))?;
    let recovered = reader.restore(&destination).await?;
    assert_eq!(recovered.committed_head().await?, Some(two));
    assert_eq!(recovered.receipt_at(schema.revision).await?, Some(schema));
    assert_eq!(recovered.receipt_at(third.revision).await?, None);
    assert_eq!(
        recovered
            .begin()
            .await?
            .query("SELECT sum(id) FROM orders", ())
            .await?
            .next()
            .await?
            .unwrap()
            .get::<i64>(0)?,
        3
    );
    let next = recovered
        .execute("INSERT INTO orders VALUES(4, NULL)", ())
        .await?;
    assert_eq!(next.revision, third.revision);
    assert_ne!(next.id, third.id);
    assert_eq!(recovered.backup(&objects).await?, Some(next));
    let newer = archive.tip().await?.unwrap();
    assert_eq!(newer.manifest.parent, Some(tip.tag));
    assert_eq!(pin.receipt(), Some(two));
    assert_eq!(fs::read(&log_file)?, log);
    Ok(())
}

#[tokio::test]
async fn encrypted_native_replica_pins_schema_and_rows_across_verified_updates_and_restart()
-> Result<()> {
    let primary_dir = tempfile::tempdir()?;
    let replica_dir = tempfile::tempdir()?;
    let primary = Database::open(primary_dir.path(), KEY).await?;
    primary
        .execute("CREATE TABLE orders(id INTEGER PRIMARY KEY)", ())
        .await?;
    primary.execute("INSERT INTO orders VALUES (1)", ()).await?;
    let objects = Database::new(Arc::new(InMemory::new()), "orders".into(), KEY);
    primary.backup(&objects).await?;
    let archive = NativeArchive::new(&objects, objects.read_owner().await?.unwrap());
    let base = archive.tip().await?.unwrap();
    let receiver = NativeReplica::open(replica_dir.path(), &archive).await?;
    assert!(
        NativeReplica::open(replica_dir.path(), &archive)
            .await
            .is_err()
    );
    assert!(receiver.read().await?.is_none());
    receiver.advance(&archive, &base).await?;
    let (old, initial) = receiver.read().await?.unwrap();
    assert_eq!(initial, base.receipt());
    old.execute("BEGIN", ()).await?;
    assert_eq!(scalar(&old, "SELECT count(*) FROM orders").await?, 1);
    primary
        .execute("INSERT INTO orders VALUES (2), (3)", ())
        .await?;
    primary
        .execute("ALTER TABLE orders RENAME TO sales", ())
        .await?;
    primary
        .execute("CREATE INDEX idx_sales ON sales(id)", ())
        .await?;
    primary.backup(&objects).await?;
    let tip = archive.tip().await?.unwrap();
    assert!(tip.manifest.after.is_some());
    let dir = generation(replica_dir.path(), tip.manifest.checkpoint);
    #[cfg(unix)]
    let inode = std::os::unix::fs::MetadataExt::ino(&fs::metadata(dir.join(DATABASE_FILE))?);
    receiver.advance(&archive, &tip).await?;
    receiver.advance(&archive, &tip).await?;
    #[cfg(unix)]
    assert_eq!(
        inode,
        std::os::unix::fs::MetadataExt::ino(&fs::metadata(dir.join(DATABASE_FILE))?)
    );
    {
        let (new, receipt) = receiver.read().await?.unwrap();
        assert_eq!(receipt, tip.receipt());
        assert_eq!(
            scalar(&new, "SELECT sum(id) FROM sales INDEXED BY idx_sales").await?,
            6
        );
        assert!(new.query("SELECT * FROM orders", ()).await.is_err());
        assert!(
            new.execute("INSERT INTO sales VALUES(4)", ())
                .await
                .is_err()
        );
    }
    assert_eq!(scalar(&old, "SELECT sum(id) FROM orders").await?, 1);
    assert!(old.query("SELECT * FROM sales", ()).await.is_err());
    old.execute("ROLLBACK", ()).await?;
    drop(old);
    assert!(receiver.advance(&archive, &base).await.is_err());
    let mut fork = tip.clone();
    fork.tag[0] ^= 1;
    assert!(receiver.advance(&archive, &fork).await.is_err());
    drop(receiver);
    // Crash window after a suffix write and before publishing its verified marker.
    let log_path = dir.join(LOG_FILE);
    let mut file = File::options().append(true).open(&log_path)?;
    file.write_all(b"uncommitted tail")?;
    file.sync_all()?;
    drop(file);
    let recovered = NativeReplica::open(replica_dir.path(), &archive).await?;
    let (db, receipt) = recovered.read().await?.unwrap();
    assert_eq!(receipt, tip.receipt());
    assert_eq!(scalar(&db, "SELECT sum(id) FROM sales").await?, 6);
    primary.execute("INSERT INTO sales VALUES (4)", ()).await?;
    primary.backup(&objects).await?;
    let next = archive.tip().await?.unwrap();
    recovered.advance(&archive, &next).await?;
    assert_eq!(fs::metadata(log_path)?.len(), next.manifest.end.offset);
    assert_eq!(scalar(&db, "SELECT sum(id) FROM sales").await?, 6);
    let (new, _) = recovered.read().await?.unwrap();
    assert_eq!(scalar(&new, "SELECT sum(id) FROM sales").await?, 10);
    let staged = primary
        .native_primary
        .as_ref()
        .unwrap()
        .capture_for_backup(None, primary_dir.path())
        .await?
        .unwrap();
    let rotated = archive.publish(Some(&next), staged).await?;
    recovered.advance(&archive, &rotated).await?;
    assert!(!dir.exists());
    assert_eq!(scalar(&db, "SELECT sum(id) FROM sales").await?, 6);
    assert_eq!(scalar(&new, "SELECT sum(id) FROM sales").await?, 10);

    // A request cancelled in the queue submits no background writes.
    primary.execute("INSERT INTO sales VALUES (5)", ()).await?;
    primary.backup(&objects).await?;
    let final_tip = archive.tip().await?.unwrap();
    let guard = recovered.applying.lock().await;
    let owners = Arc::strong_count(&recovered.applying);
    let request = tokio::spawn({
        let recovered = recovered.clone();
        let tip = final_tip.clone();
        let archive = archive.clone();
        async move { recovered.advance(&archive, &tip).await }
    });
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while Arc::strong_count(&recovered.applying) == owners {
            tokio::task::yield_now().await;
        }
    })
    .await?;
    request.abort();
    assert!(request.await.unwrap_err().is_cancelled());
    drop(guard);
    assert_eq!(recovered.tip().as_ref(), Some(&rotated));
    recovered.advance(&archive, &final_tip).await?;
    let (view, _) = recovered.read().await?.unwrap();
    assert_eq!(scalar(&view, "SELECT sum(id) FROM sales").await?, 15);

    // Model a stale in-memory predecessor following a successful durable
    // marker installation. No shorter retry can truncate the durable prefix.
    let latest = recovered.published().unwrap();
    let log = generation(replica_dir.path(), final_tip.manifest.checkpoint).join(LOG_FILE);
    let bytes = fs::read(&log)?;
    *recovered.published.write().unwrap() = Some(Arc::new(Published {
        engine: latest.engine.clone(),
        tip: rotated,
    }));
    assert!(recovered.advance(&archive, &final_tip).await.is_err());
    assert_eq!(fs::read(&log)?, bytes);
    drop(recovered);
    let recovered = NativeReplica::open(replica_dir.path(), &archive).await?;
    assert_eq!(recovered.tip(), Some(final_tip));
    Ok(())
}

#[tokio::test]
async fn only_reclaim_an_authenticated_native_replica_directory() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let objects = Database::new(Arc::new(InMemory::new()), "first".into(), KEY);
    let archive = NativeArchive::new(&objects, Uuid::new_v4());
    let sentinel = generation(dir.path(), 7);
    fs::create_dir(&sentinel)?;
    fs::write(sentinel.join("sentinel"), b"belongs to someone else")?;
    assert!(NativeReplica::open(dir.path(), &archive).await.is_err());
    assert!(sentinel.join("sentinel").is_file());
    assert!(!dir.path().join(LOCK).exists());

    let owned = tempfile::tempdir()?;
    let receiver = NativeReplica::open(owned.path(), &archive).await?;
    assert_eq!(
        NativeReplica::local_owner(owned.path(), &objects)?,
        Some(archive.owner)
    );
    drop(receiver);
    let foreign = Database::new(Arc::new(InMemory::new()), "another-prefix".into(), KEY);
    let wrong = NativeArchive::new(&foreign, archive.owner);
    let sentinel = generation(owned.path(), 9);
    fs::create_dir(&sentinel)?;
    assert!(NativeReplica::local_owner(owned.path(), &foreign).is_err());
    assert!(NativeReplica::open(owned.path(), &wrong).await.is_err());
    assert!(sentinel.is_dir());
    let wrong = NativeArchive::new(&objects, Uuid::new_v4());
    assert!(NativeReplica::open(owned.path(), &wrong).await.is_err());
    assert!(sentinel.is_dir());
    Ok(())
}

#[tokio::test]
async fn abrupt_exit_after_durable_suffix_preserves_last_published_snapshot() -> Result<()> {
    const CHILD: &str = "LIMEBASE_NATIVE_REPLICA_CRASH_DIR";
    fn store(root: &Path) -> Result<Database> {
        Ok(Database::new_local(
            Arc::new(crate::open_local_store(root.join("archive"))?),
            "orders".into(),
            KEY,
        ))
    }
    if let Some(directory) = std::env::var_os(CHILD) {
        let root = Path::new(&directory);
        let objects = store(root)?;
        let archive = NativeArchive::new(&objects, objects.read_owner().await?.unwrap());
        let receiver = NativeReplica::open(&root.join("replica"), &archive).await?;
        *receiver.before_publish.lock().unwrap() = Some(Box::new(|| std::process::exit(73)));
        receiver
            .advance(&archive, &archive.tip().await?.unwrap())
            .await?;
        anyhow::bail!("process survived injected exit");
    }
    let root = tempfile::tempdir()?;
    let path = root.path().join("replica");
    let primary = Database::open(root.path().join("writer"), KEY).await?;
    primary
        .execute("CREATE TABLE orders(id INTEGER PRIMARY KEY)", ())
        .await?;
    let first = primary.execute("INSERT INTO orders VALUES (1)", ()).await?;
    let objects = store(root.path())?;
    primary.backup(&objects).await?;
    let archive = NativeArchive::new(&objects, objects.read_owner().await?.unwrap());
    let receiver = NativeReplica::open(&path, &archive).await?;
    receiver
        .advance(&archive, &archive.tip().await?.unwrap())
        .await?;
    drop(receiver);
    let latest = primary.execute("INSERT INTO orders VALUES (2)", ()).await?;
    primary.backup(&objects).await?;
    let out = std::process::Command::new(std::env::current_exe()?)
        .args(["--exact", "native_archive::replica::tests::abrupt_exit_after_durable_suffix_preserves_last_published_snapshot", "--nocapture"])
        .env(CHILD, root.path()).output()?;
    ensure!(
        out.status.code() == Some(73),
        "child failed: {} {}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let receiver = NativeReplica::open(&path, &archive).await?;
    let (old, receipt) = receiver.read().await?.unwrap();
    assert_eq!(receipt, Some(first));
    assert_eq!(scalar(&old, "SELECT sum(id) FROM orders").await?, 1);
    receiver
        .advance(&archive, &archive.tip().await?.unwrap())
        .await?;
    let (new, receipt) = receiver.read().await?.unwrap();
    assert_eq!(receipt, Some(latest));
    assert_eq!(scalar(&new, "SELECT sum(id) FROM orders").await?, 3);
    assert_eq!(scalar(&old, "SELECT sum(id) FROM orders").await?, 1);
    Ok(())
}

#[tokio::test]
async fn damaged_local_replica_repairs_its_signed_floor_before_following_newer_backups()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let directory = root.path().join("replica");
    let primary = Database::open(root.path().join("primary"), KEY).await?;
    let objects = Database::new(Arc::new(InMemory::new()), "ledger".into(), KEY);
    primary
        .execute("CREATE TABLE t(id INTEGER PRIMARY KEY, data BLOB)", ())
        .await?;
    primary
        .execute("INSERT INTO t VALUES(1, zeroblob(262144))", ())
        .await?;
    primary.backup(&objects).await?;
    let archive = NativeArchive::new(&objects, objects.read_owner().await?.unwrap());
    primary.execute("INSERT INTO t VALUES(2, NULL)", ()).await?;
    primary.backup(&objects).await?;
    let floor = archive.tip().await?.unwrap();
    ensure!(floor.manifest.after.is_some(), "expected signed tail");
    let receiver = NativeReplica::open(&directory, &archive).await?;
    receiver.advance(&archive, &floor).await?;
    drop(receiver);
    primary.execute("INSERT INTO t VALUES(3, NULL)", ()).await?;
    primary.backup(&objects).await?;
    let newer = archive.tip().await?.unwrap();
    let generation = generation(&directory, floor.manifest.checkpoint);
    let image = generation.join(DATABASE_FILE);
    let log = generation.join(LOG_FILE);
    let marker = fs::read(directory.join(CURRENT))?;
    let image_bytes = fs::read(&image)?;
    let log_bytes = fs::read(&log)?;
    let unrelated = generation.join("keep");
    fs::write(&unrelated, b"unrelated")?;
    File::options().write(true).open(&log)?.set_len(0)?;

    // The archive has a newer signed tip, but cannot supply this floor.
    // Failed repair must leave the local files, marker and unrelated file intact.
    let key = archive.marker(floor.manifest.sequence);
    let remote_marker = objects.store.get(&key).await?.bytes().await?;
    objects.store.delete(&key).await?;
    assert!(NativeReplica::open(&directory, &archive).await.is_err());
    assert_eq!(fs::read(&image)?, image_bytes);
    assert_eq!(fs::metadata(&log)?.len(), 0);
    assert_eq!(fs::read(directory.join(CURRENT))?, marker);
    assert_eq!(fs::read(&unrelated)?, b"unrelated");
    objects.store.put(&key, remote_marker.into()).await?;

    // Model the crash boundary between the two independent file renames.
    let staged = archive.restore(&floor, root.path()).await?;
    std::fs::rename(staged.path().join(DATABASE_FILE), &image)?;
    drop(staged);
    let receiver = NativeReplica::open(&directory, &archive).await?;
    assert_eq!(receiver.tip().as_ref(), Some(&floor));
    let (old, _) = receiver.read().await?.unwrap();
    assert_eq!(scalar(&old, "SELECT sum(id) FROM t").await?, 3);
    assert_eq!(fs::read(&log)?, log_bytes);
    assert_eq!(fs::read(directory.join(CURRENT))?, marker);
    drop((old, receiver));

    // Truncate whole pages beyond startup's working set, leaving the header and log.
    let page_size = crate::page_header::page_size(&image_bytes)? as u64;
    File::options()
        .write(true)
        .open(&image)?
        .set_len(image_bytes.len() as u64 - page_size)?;
    let receiver = NativeReplica::open(&directory, &archive).await?;
    assert_eq!(fs::read(&image)?, image_bytes);
    assert_eq!(receiver.tip().as_ref(), Some(&floor));
    receiver.advance(&archive, &newer).await?;
    let (new, receipt) = receiver.read().await?.unwrap();
    assert_eq!(receipt, newer.receipt());
    assert_eq!(scalar(&new, "SELECT sum(id) FROM t").await?, 6);
    assert_eq!(fs::read(unrelated)?, b"unrelated");
    Ok(())
}

async fn peer_bytes(primary: &Database, binding: &NativeArchive, cursor: &[u8]) -> Result<Vec<u8>> {
    use futures_util::TryStreamExt;
    let transfer = primary
        .native_peer_transfer(&binding.db, cursor)
        .await?
        .context("missing transfer")?;
    let chunks: Vec<_> = transfer.into_stream().try_collect().await?;
    Ok(chunks.concat())
}

#[tokio::test]
async fn peer_pull_bootstraps_offline_retries_corruption_and_rejects_forks() -> Result<()> {
    let root = tempfile::tempdir()?;
    let primary = Database::open(root.path().join("primary"), KEY).await?;
    let binding = Database::new(Arc::new(InMemory::new()), "north".into(), KEY);
    let archive = NativeArchive::new(&binding, primary.native_source_id()?);
    let replica_dir = root.path().join("replica");
    let receiver = NativeReplica::open(&replica_dir, &archive).await?;
    let initial = primary
        .execute("CREATE TABLE users(id INTEGER PRIMARY KEY)", ())
        .await?;
    let seed = peer_bytes(&primary, &archive, &[]).await?;
    assert_eq!(
        receiver
            .apply_peer(&archive, futures_util::io::Cursor::new(seed))
            .await?,
        Some(initial)
    );
    let old = receiver.read().await?.unwrap().0;
    let first = receiver.peer_cursor(&archive)?;
    let fork = receiver
        .restore(&archive, &root.path().join("fork"))
        .await?;
    let advanced = primary.execute("INSERT INTO users VALUES(1)", ()).await?;
    let delta = peer_bytes(&primary, &archive, &first).await?;
    let len = usize::from(u16::from_be_bytes(delta[..2].try_into()?));
    let tip = crate::native_archive::peer::decode_cursor(&archive, &delta[2..2 + len])?;
    assert!(tip.manifest.after.is_some());
    assert_eq!(
        tip.manifest.after.as_ref().unwrap().offset + tip.manifest.size,
        tip.manifest.end.offset
    );
    for damaged in [
        delta[..delta.len() - 1].to_vec(),
        {
            let mut b = delta.clone();
            *b.last_mut().unwrap() ^= 1;
            b
        },
        {
            let mut b = delta.clone();
            b.push(0);
            b
        },
    ] {
        assert!(
            receiver
                .apply_peer(&archive, futures_util::io::Cursor::new(damaged))
                .await
                .is_err()
        );
        assert_eq!(receiver.peer_cursor(&archive)?, first);
    }
    let other = Database::new(Arc::new(InMemory::new()), "south".into(), KEY);
    assert!(primary.native_peer_transfer(&other, &first).await.is_err());
    let another_owner = NativeArchive::new(&binding, Uuid::new_v4());
    assert!(crate::native_archive::peer::decode_cursor(&another_owner, &first).is_err());
    assert_eq!(
        receiver
            .apply_peer(&archive, futures_util::io::Cursor::new(delta.clone()))
            .await?,
        Some(advanced)
    );
    assert!(
        receiver
            .apply_peer(&archive, futures_util::io::Cursor::new(delta))
            .await
            .is_err()
    );
    assert_eq!(scalar(&old, "SELECT count(*) FROM users").await?, 0);
    let cursor = receiver.peer_cursor(&archive)?;
    assert!(
        primary
            .native_peer_transfer(&binding, &cursor)
            .await?
            .is_none()
    );
    assert!(
        fork.native_peer_transfer(&binding, &cursor)
            .await
            .is_err_and(|e| e.is::<crate::native_archive::NativeHistoryConflict>())
    );
    let other = fork.execute("INSERT INTO users VALUES(17)", ()).await?;
    assert_eq!(other.revision, advanced.revision);
    assert!(
        fork.native_peer_transfer(&binding, &cursor)
            .await
            .is_err_and(|e| e.is::<crate::native_archive::NativeHistoryConflict>())
    );
    drop(receiver);
    let receiver = NativeReplica::open(&replica_dir, &archive).await?;
    assert_eq!(receiver.peer_cursor(&archive)?, cursor);
    assert_eq!(
        scalar(
            &receiver.read().await?.unwrap().0,
            "SELECT sum(id) FROM users"
        )
        .await?,
        1
    );
    assert_eq!(binding.read_owner().await?, None);
    Ok(())
}

#[tokio::test]
async fn peer_and_archive_switch_by_native_ancestry_across_independent_sequences() -> Result<()> {
    let root = tempfile::tempdir()?;
    let local = root.path().join("receiver");
    let primary = Database::open(root.path().join("primary"), KEY).await?;
    let binding = Database::new(Arc::new(InMemory::new()), "orders".into(), KEY);
    let archive = NativeArchive::new(&binding, primary.native_source_id()?);
    let receiver = NativeReplica::open(&local, &archive).await?;
    primary
        .execute("CREATE TABLE orders(id INTEGER PRIMARY KEY)", ())
        .await?;
    primary.backup(&binding).await?;
    let seed = archive.tip().await?.unwrap();
    receiver.advance(&archive, &seed).await?;
    let old_cursor = receiver.peer_cursor(&archive)?;
    let second = primary.execute("INSERT INTO orders VALUES(2)", ()).await?;
    let wire = peer_bytes(&primary, &archive, &old_cursor).await?;
    receiver
        .apply_peer(&archive, futures_util::io::Cursor::new(wire))
        .await?;
    receiver.advance(&archive, &seed).await?;
    assert_eq!(receiver.tip().unwrap().receipt(), Some(second));
    let pinned = receiver.read().await?.unwrap().0;
    let fork = receiver
        .restore(&archive, &root.path().join("fork"))
        .await?;
    let third = primary.execute("INSERT INTO orders VALUES(3)", ()).await?;
    primary.backup(&binding).await?;
    let catchup = archive.tip().await?.unwrap();
    assert_eq!(
        catchup.manifest.sequence,
        receiver.tip().unwrap().manifest.sequence
    );
    receiver.advance(&archive, &catchup).await?;
    assert_eq!(receiver.tip().unwrap().receipt(), Some(third));
    assert_eq!(scalar(&pinned, "SELECT sum(id) FROM orders").await?, 2);
    let fourth = primary.execute("INSERT INTO orders VALUES(4)", ()).await?;
    let wire = peer_bytes(&primary, &archive, &receiver.peer_cursor(&archive)?).await?;
    receiver
        .apply_peer(&archive, futures_util::io::Cursor::new(wire))
        .await?;
    // An independently published archive from the same source ID may fork after restore.
    // Its signed sequence and higher logical revision do not authorize this switch.
    let fork_binding = Database::new(Arc::new(InMemory::new()), "orders".into(), KEY);
    let fork_archive = NativeArchive::new(&fork_binding, fork.native_source_id()?);
    for id in [13, 14, 15] {
        fork.execute(&format!("INSERT INTO orders VALUES({id})"), ())
            .await?;
    }
    fork.backup(&fork_binding).await?;
    let divergent = fork_archive.tip().await?.unwrap();
    assert!(
        receiver
            .advance(&fork_archive, &divergent)
            .await
            .is_err_and(|e| e.is::<crate::native_archive::NativeHistoryConflict>())
    );
    drop(receiver);
    let receiver = NativeReplica::open(&local, &archive).await?;
    assert_eq!(receiver.tip().unwrap().receipt(), Some(fourth));
    assert_eq!(
        scalar(
            &receiver.read().await?.unwrap().0,
            "SELECT sum(id) FROM orders"
        )
        .await?,
        9
    );
    Ok(())
}

#[tokio::test]
async fn stalled_archive_bootstrap_cannot_delay_a_returned_primary() -> Result<()> {
    use object_store::throttle::{ThrottleConfig, ThrottledStore};
    use std::time::Duration;
    let root = tempfile::tempdir()?;
    let primary = Database::open(root.path().join("primary"), KEY).await?;
    let store: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
    let objects = Database::new(store.clone(), "orders".into(), KEY);
    primary.execute("CREATE TABLE t(n)", ()).await?;
    primary.backup(&objects).await?;
    let owner = primary.native_source_id()?;
    let archive = NativeArchive::new(&objects, owner);
    let tip = archive.tip().await?.unwrap();
    let slow = Database::new(
        Arc::new(ThrottledStore::new(
            store,
            ThrottleConfig {
                wait_get_per_call: Duration::from_secs(60),
                ..Default::default()
            },
        )),
        "orders".into(),
        KEY,
    );
    let slow = NativeArchive::new(&slow, owner);
    let disk = root.path().join("replica");
    let receiver = NativeReplica::open(&disk, &archive).await?;
    let fallback = receiver.advance(&slow, &tip);
    tokio::pin!(fallback);
    assert!(
        tokio::time::timeout(Duration::from_millis(20), &mut fallback)
            .await
            .is_err()
    );
    let receipt = primary.execute("INSERT INTO t VALUES(1)", ()).await?;
    let seed = peer_bytes(&primary, &archive, &[]).await?;
    assert_eq!(
        tokio::time::timeout(
            Duration::from_secs(3),
            receiver.apply_peer(&archive, futures_util::io::Cursor::new(seed))
        )
        .await??,
        Some(receipt)
    );
    let check = || {
        let archive = archive.clone();
        let receiver = receiver.clone();
        tokio::task::spawn_blocking(move || receiver.check_local(&archive))
    };
    check().await??;
    let current = receiver.tip().unwrap();
    fs::remove_file(installed_generation(&disk, &current).join(LOG_FILE))?;
    assert!(check().await?.is_err());
    Ok(())
}

#[tokio::test]
async fn joining_replicas_share_a_checkpoint_while_the_primary_keeps_writing() -> Result<()> {
    let root = tempfile::tempdir()?;
    let primary = Database::open(root.path().join("primary"), KEY).await?;
    let db = Database::new(Arc::new(InMemory::new()), "orders".into(), KEY);
    let archive = NativeArchive::new(&db, primary.native_source_id()?);
    primary.execute("CREATE TABLE x(n)", ()).await?;
    let origin = peer_bytes(&primary, &archive, &[]).await?;
    let latest = primary.execute("INSERT INTO x VALUES(113)", ()).await?;
    let copy = peer_bytes(&primary, &archive, &[]).await?;
    assert_eq!(copy, origin);
    let receiver = NativeReplica::open(&root.path().join("replica"), &archive).await?;
    receiver
        .apply_peer(&archive, futures_util::io::Cursor::new(copy))
        .await?;
    let cursor = receiver.peer_cursor(&archive)?;
    let suffix = peer_bytes(&primary, &archive, &cursor).await?;
    receiver
        .apply_peer(&archive, futures_util::io::Cursor::new(suffix))
        .await?;
    assert_eq!(receiver.tip().unwrap().receipt(), Some(latest));
    Ok(())
}

#[tokio::test]
async fn packed_archive_accepts_peer_suffix_and_checks_local_pages_on_promotion() -> Result<()> {
    let root = tempfile::tempdir()?;
    let primary = Database::open(root.path().join("primary"), KEY).await?;
    let objects = Database::new(Arc::new(InMemory::new()), "tenant".into(), KEY);
    let archive = NativeArchive::new(&objects, primary.native_source_id()?);
    primary
        .execute("CREATE TABLE jobs(id INTEGER PRIMARY KEY, data BLOB)", ())
        .await?;
    primary
        .execute("INSERT INTO jobs VALUES(1,randomblob(524288))", ())
        .await?;
    // A direct seed is always an ordinary Turso file.
    let bytes = peer_bytes(&primary, &archive, &[]).await?;
    let len = u16::from_be_bytes(bytes[..2].try_into()?) as usize;
    let seed = crate::native_archive::peer::decode_cursor(&archive, &bytes[2..2 + len])?;
    assert!(seed.manifest.packed_v1.is_none());
    primary.execute("DELETE FROM jobs", ()).await?;
    primary.backup(&objects).await?;
    let tip = archive.tip().await?.unwrap();
    assert!(tip.manifest.packed_v1.is_some());
    let disk = root.path().join("replica");
    let receiver = NativeReplica::open(&disk, &archive).await?;
    receiver.advance(&archive, &tip).await?;
    let commit = primary
        .execute("INSERT INTO jobs VALUES(2, x'ff')", ())
        .await?;
    let delta = peer_bytes(&primary, &archive, &receiver.peer_cursor(&archive)?).await?;
    assert_eq!(
        receiver
            .apply_peer(&archive, futures_util::io::Cursor::new(delta))
            .await?,
        Some(commit)
    );
    let next = receiver.tip().unwrap();
    assert!(next.manifest.after.is_some());
    assert_eq!(next.manifest.packed_v1, tip.manifest.packed_v1);
    let promoted = receiver
        .restore(&archive, &root.path().join("promoted"))
        .await?;
    assert_eq!(promoted.committed_head().await?, Some(commit));
    // A valid encrypted page in the wrong slot must fail the image MAC.
    let path = installed_generation(&disk, &next).join(DATABASE_FILE);
    let original = fs::read(&path)?;
    let size = next.manifest.packed_v1.unwrap().page_size();
    let mut swapped = original.clone();
    swapped.copy_within(size..2 * size, 2 * size);
    assert_ne!(original, swapped);
    fs::write(&path, swapped)?;
    let destination = root.path().join("corrupted");
    assert!(receiver.restore(&archive, &destination).await.is_err());
    assert!(!destination.exists());
    Ok(())
}
