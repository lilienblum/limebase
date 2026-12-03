use super::*;
use crate::Receipt;
use std::{
    collections::HashMap,
    ffi::OsString,
    os::unix::fs::{DirEntryExt, FileExt, MetadataExt},
};

// All inodes live on one temporary filesystem. A file barrier saves its bytes.
// A directory barrier saves only the names and inodes linked at that instant.
#[derive(Default)]
struct Disk {
    bytes: HashMap<u64, Vec<u8>>,
    directories: HashMap<u64, Vec<(OsString, u64, bool)>>,
    cut_at: Option<PathBuf>,
    offline: bool,
}

impl Disk {
    fn barrier(&mut self, path: &Path, file: &File) -> io::Result<()> {
        if self.offline || self.cut_at.as_deref() == Some(path) {
            self.offline = true;
            return Err(io::Error::other("simulated power cut"));
        }
        let metadata = file.metadata()?;
        if metadata.is_dir() {
            let mut entries = Vec::new();
            for entry in fs::read_dir(path)? {
                let entry = entry?;
                entries.push((entry.file_name(), entry.ino(), entry.file_type()?.is_dir()));
            }
            self.directories.insert(metadata.ino(), entries);
        } else {
            let mut bytes = vec![0; metadata.len() as usize];
            file.read_exact_at(&mut bytes, 0)?;
            self.bytes.insert(metadata.ino(), bytes);
        }
        Ok(())
    }

    // Rebuild from barrier snapshots alone. Entries without synced data can
    // recover empty, and inodes absent from the last directory sync disappear.
    fn restore_directory(&self, inode: u64, destination: &Path) -> io::Result<()> {
        fs::create_dir_all(destination)?;
        if let Some(entries) = self.directories.get(&inode) {
            for (name, inode, is_dir) in entries {
                let path = destination.join(name);
                if *is_dir {
                    self.restore_directory(*inode, &path)?;
                } else {
                    let bytes = self.bytes.get(inode).map_or(&[][..], Vec::as_slice);
                    fs::write(path, bytes)?;
                }
            }
        }
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn power_cut_at_each_preparation_and_rollover_barrier_preserves_acknowledged_frames()
-> Result<()> {
    use object_store::ObjectStore;
    use std::sync::atomic::{AtomicUsize, Ordering};
    // Empty staging inode, directory, frame, watermark.
    for interrupted in 1..=5 {
        let live = tempfile::tempdir()?;
        let root_inode = fs::metadata(live.path())?.ino();
        let db = Database::new_local(
            Arc::new(open_local_store(live.path())?),
            "orders".into(),
            [5; 32],
        );
        let disk = Arc::new(Mutex::new(Disk::default()));
        let probe: SyncProbe = Arc::new({
            let disk = disk.clone();
            move |path, file| disk.lock().unwrap().barrier(path, file)
        });
        *db.publications.local_sync_probe.lock().unwrap() = Some(probe);
        db.create_immutable(&db.record_path(128), "128".into())
            .await?;

        let next = db.local_object(&db.record_path(257))?.unwrap().path;
        let barriers = Arc::new(AtomicUsize::new(0));
        *db.publications.local_sync_probe.lock().unwrap() = Some(Arc::new({
            let disk = disk.clone();
            let barriers = barriers.clone();
            move |path, file| {
                let mut disk = disk.lock().unwrap();
                if (path == next || Some(path) == next.parent())
                    && barriers.fetch_add(1, Ordering::Relaxed) + 1 == interrupted
                {
                    disk.offline = true;
                }
                disk.barrier(path, file)
            }
        }));
        db.create_immutable(&db.record_path(129), "129".into())
            .await?;
        wait_for_preparation(&db).await;
        let ack = db
            .create_immutable(&db.record_path(257), "257".into())
            .await
            .is_ok();
        assert_eq!(ack, interrupted == 5, "cut {interrupted}");
        if ack {
            assert_eq!(barriers.load(Ordering::Relaxed), 4);
        }
        let recovered = tempfile::tempdir()?;
        disk.lock()
            .unwrap()
            .restore_directory(root_inode, recovered.path())?;
        let cold = Database::new_local(
            Arc::new(open_local_store(recovered.path())?),
            "orders".into(),
            [5; 32],
        );
        for revision in [128, 129, 257] {
            let key = cold.record_path(revision);
            let result = cold.store.get(&key).await;
            if revision != 257 || ack {
                assert_eq!(
                    result?.bytes().await?,
                    revision.to_string(),
                    "cut {interrupted}"
                );
            } else {
                assert!(
                    matches!(result, Err(object_store::Error::NotFound { .. })),
                    "cut {interrupted}"
                );
                cold.create_immutable(&key, "retried".into()).await?;
                assert_eq!(cold.store.get(&key).await?.bytes().await?, "retried");
            }
        }
    }
    Ok(())
}

async fn reopen(
    disk: &Mutex<Disk>,
    root_inode: u64,
    receipts: &[Receipt],
    expected: &[&str],
) -> Result<()> {
    let recovered = tempfile::tempdir()?;
    disk.lock()
        .unwrap()
        .restore_directory(root_inode, recovered.path())?;
    assert_eq!(fs::read(recovered.path().join("unsynced-control"))?, b"");
    let db = Database::new_local(
        Arc::new(open_local_store(recovered.path())?),
        "nested/db".into(),
        [3; 32],
    )
    .with_paged_checkpoints();
    for receipt in receipts {
        assert_eq!(db.receipt_at(receipt.revision).await?, Some(*receipt));
    }
    assert_eq!(
        db.receipt_at(receipts.last().unwrap().revision + 1).await?,
        None
    );
    let tx = db.begin().await?;
    let mut rows = tx.query("SELECT value FROM events ORDER BY id", ()).await?;
    for value in expected {
        assert_eq!(rows.next().await?.unwrap().get::<String>(0)?, *value);
    }
    assert!(rows.next().await?.is_none());
    Ok(())
}

fn power_cut_store(root: &Path) -> Result<(Database, Arc<Mutex<Disk>>)> {
    let store = Arc::new(open_local_store(root)?);
    let db = Database::new_local(store, "nested/db".into(), [3; 32]).with_paged_checkpoints();
    let disk = Arc::new(Mutex::new(Disk::default()));
    *db.publications.local_sync_probe.lock().unwrap() = Some(Arc::new({
        let disk = disk.clone();
        move |path, file| disk.lock().unwrap().barrier(path, file)
    }));
    // This name will be linked by a root directory sync, but its unflushed
    // bytes must never be copied into the reconstructed filesystem.
    fs::write(root.join("unsynced-control"), b"volatile")?;
    Ok((db, disk))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn power_cut_recovers_every_acknowledged_row_from_synced_inodes_and_links() -> Result<()> {
    let live = tempfile::tempdir()?;
    let root_inode = fs::metadata(live.path())?.ino();
    let (db, disk) = power_cut_store(live.path())?;
    let seed = db.begin().await?;
    seed.execute(
        "CREATE TABLE events(id INTEGER PRIMARY KEY, value TEXT)",
        (),
    )
    .await?;
    seed.execute("INSERT INTO events VALUES (1, 'checkpoint')", ())
        .await?;
    seed.execute(
        "CREATE TABLE padding AS SELECT zeroblob(131072) AS body",
        (),
    )
    .await?;
    let mut receipts = vec![seed.commit().await?];
    let mut expected = vec!["checkpoint"];
    assert!(db.record(1).await?.unwrap().is_checkpoint());
    reopen(&disk, root_inode, &receipts, &expected).await?;

    let large = "external patch ".repeat(8000);
    for value in ["inline", large.as_str(), "warm inline"] {
        let receipt = db
            .execute("INSERT INTO events(value) VALUES (?)", [value])
            .await?;
        let record = db.record(receipt.revision).await?.unwrap();
        assert!(record.is_patch());
        assert_eq!(record.inline_payload().is_some(), value != large);
        receipts.push(receipt);
        expected.push(value);
        reopen(&disk, root_inode, &receipts, &expected).await?;
    }

    // Cut after writing the next frame, before flushing its contents.
    // Reconciliation cannot flush anything else once this simulated disk is off.
    disk.lock().unwrap().cut_at = Some(db.local_object(&db.record_path(5))?.unwrap().path);
    let err = db
        .execute("INSERT INTO events(value) VALUES ('interrupted')", ())
        .await
        .unwrap_err();
    assert!(matches!(err, Error::OutcomeUnknown { receipt, .. } if receipt.revision == 5));
    assert!(db.record(5).await?.is_none());
    reopen(&disk, root_inode, &receipts, &expected).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn writer_arriving_during_a_failed_flush_never_observes_the_private_commit() -> Result<()> {
    let live = tempfile::tempdir()?;
    let root_inode = fs::metadata(live.path())?.ino();
    let (db, disk) = power_cut_store(live.path())?;
    let seed = db.begin().await?;
    seed.execute(
        "CREATE TABLE events(id INTEGER PRIMARY KEY, value TEXT)",
        (),
    )
    .await?;
    seed.execute("INSERT INTO events VALUES (1, 'checkpoint')", ())
        .await?;
    let ack = seed.commit().await?;
    // Stop after the private engine has committed, before the new journal
    // watermark. Let a second writer try to read and copy that transaction.
    let pending = db.begin_concurrent().await?;
    pending
        .execute("UPDATE events SET value='interrupted' WHERE id=1", ())
        .await?;
    let segment = db.local_object(&db.record_path(2))?.unwrap().path;
    let (entered, at_barrier) = tokio::sync::oneshot::channel();
    let (cut, release) = std::sync::mpsc::channel();
    let limit = std::time::Duration::from_secs(10);
    *db.publications.local_sync_probe.lock().unwrap() = Some(Arc::new({
        let disk = disk.clone();
        let gate = Mutex::new(Some((entered, release)));
        move |path, file| {
            if path == segment
                && let Some((entered, release)) = gate.lock().unwrap().take()
            {
                let _ = entered.send(());
                release.recv_timeout(limit).map_err(io::Error::other)?;
                disk.lock().unwrap().offline = true;
            }
            disk.lock().unwrap().barrier(path, file)
        }
    }));
    let publishing = tokio::spawn(pending.commit());
    tokio::time::timeout(limit, at_barrier)
        .await
        .unwrap()
        .unwrap();
    assert!(!publishing.is_finished());
    let observer = async {
        let tx = db.begin_concurrent().await?;
        for sql in [
            "SELECT value FROM events WHERE id=1",
            "INSERT INTO events(value) SELECT value FROM events WHERE id=1 RETURNING value",
        ] {
            let mut rows = tx.query(sql, ()).await?;
            assert_eq!(rows.next().await?.unwrap().get::<String>(0)?, "checkpoint");
            assert!(rows.next().await?.is_none());
        }
        tx.commit().await
    };
    tokio::pin!(observer);
    // Admission may wait for the journal or use an already confirmed snapshot.
    // Either way this writer must never see or acknowledge the interrupted value.
    let early = tokio::time::timeout(std::time::Duration::from_millis(50), &mut observer).await;
    cut.send(()).unwrap();
    let err = tokio::time::timeout(limit, publishing)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert!(matches!(err, Error::OutcomeUnknown { receipt, .. } if receipt.revision == 2));
    let observed = match early {
        Ok(result) => result,
        Err(_) => tokio::time::timeout(limit, observer).await.unwrap(),
    };
    assert!(
        matches!(
            observed,
            Err(Error::Conflict(_) | Error::OutcomeUnknown { .. } | Error::Storage(_))
        ),
        "dependent transaction returned {observed:?}"
    );
    assert!(db.record(2).await?.is_none());
    reopen(&disk, root_inode, &[ack], &["checkpoint"]).await
}
