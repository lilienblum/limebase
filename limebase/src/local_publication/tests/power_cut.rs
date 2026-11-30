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

#[cfg(feature = "cluster")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retired_segment_survives_power_cuts_at_both_replacement_barriers() -> Result<()> {
    use crate::{Record, commit_group};
    use futures_util::TryStreamExt;
    use object_store::{ObjectStore, memory::InMemory};
    use uuid::Uuid;

    let archive = Database::new(Arc::new(InMemory::new()), "orders".into(), [8; 32]);
    let slots: Vec<_> = (1..=257)
        .map(|revision| {
            let record = Record {
                receipt: Receipt {
                    revision,
                    id: Uuid::new_v4(),
                },
                ranges: None,
                payload: crate::storage::Payload::Checkpoint,
                sha256: [7; 32],
            };
            Ok((record.receipt, Bytes::from(record.encode()?)))
        })
        .collect::<Result<_>>()?;
    for window in slots[..256].chunks(16) {
        let start = window[0].0.revision;
        let group: Vec<_> = window.iter().map(|(_, b)| b.clone()).collect();
        archive
            .create_immutable(
                &archive.record_path(start),
                commit_group::encode(&archive, start, &group)?,
            )
            .await?;
    }
    let open = |path: &Path| -> Result<Database> {
        let db = Database::new_local(
            Arc::new(open_local_store(path)?),
            archive.prefix.clone(),
            archive.key,
        );
        db.set_journal_archive(&archive)?;
        Ok(db)
    };
    for cut in ["staged inode", "segment directory", "after cleanup"] {
        let live = tempfile::tempdir()?;
        let root = live.path().canonicalize()?;
        let inode = fs::metadata(&root)?.ino();
        let db = open(&root)?;
        let disk = Arc::new(Mutex::new(Disk::default()));
        *db.publications.local_sync_probe.lock().unwrap() = Some(Arc::new({
            let disk = disk.clone();
            move |p, f| disk.lock().unwrap().barrier(p, f)
        }));
        // Local and archive pack the same receipts at different boundaries.
        for group in slots.chunks(8) {
            let start = group[0].0.revision;
            let entries: Vec<_> = group.iter().map(|(_, b)| b.clone()).collect();
            let frame = if entries.len() == 1 {
                entries[0].clone()
            } else {
                commit_group::encode(&db, start, &entries)?
            };
            db.create_immutable(&db.record_path(start), frame).await?;
        }
        wait_for_preparation(&db).await;
        let first = db.local_object(&db.record_path(1))?.unwrap().path;
        let first_size = fs::metadata(&first)?.len();
        let original = db.store.get(&db.record_path(9)).await?.bytes().await?;
        let before: Vec<_> = db
            .store
            .list(Some(&db.prefix.child("commits")))
            .try_collect()
            .await?;
        disk.lock().unwrap().cut_at = match cut {
            "staged inode" => Some(first.clone()),
            "segment directory" => first.parent().map(Path::to_owned),
            _ => None,
        };
        let compacted = db.reclaim_journal_segment(1, slots[256].0).await.is_ok();
        assert_eq!(compacted, cut == "after cleanup");
        let recovered = tempfile::tempdir()?;
        disk.lock()
            .unwrap()
            .restore_directory(inode, recovered.path())?;
        let cold = open(recovered.path())?;
        let size = fs::metadata(cold.local_object(&cold.record_path(1))?.unwrap().path)?.len();
        if compacted {
            assert!(size < first_size / 8);
        } else {
            assert_eq!(size, first_size);
        }
        assert_eq!(
            cold.store.get(&cold.record_path(9)).await?.bytes().await?,
            original
        );
        assert_eq!(cold.stored_receipt_at(256).await?, Some(slots[255].0));
        assert_eq!(cold.stored_receipt_at(257).await?, Some(slots[256].0));
        cold.reclaim_journal_segment(1, slots[256].0).await?;
        assert_eq!(cold.first_live_journal_segment().await?, Some(257));
        let mut positions: Vec<_> = cold
            .store
            .list(Some(&cold.prefix.child("commits")))
            .try_collect()
            .await?;
        positions.sort_by(|a, b| a.location.cmp(&b.location));
        let mut expected = before;
        expected.sort_by(|a, b| a.location.cmp(&b.location));
        assert_eq!(positions, expected);
        assert!(matches!(
            cold.create_immutable(&cold.record_path(255), slots[254].1.clone())
                .await,
            Err(object_store::Error::AlreadyExists { .. })
        ));

        // A missing archived group is a storage fault. The local index can
        // still resolve all receipt IDs, including members inside a group.
        if compacted {
            archive.store.delete(&archive.record_path(1)).await?;
            assert_eq!(cold.stored_receipt_at(13).await?, Some(slots[12].0));
            assert!(matches!(
                cold.store.get(&cold.record_path(9)).await,
                Err(object_store::Error::Generic { .. })
            ));
            assert!(cold.store.head(&cold.record_path(9)).await.is_ok());
            let mut fork: Vec<_> = slots[..16].iter().map(|(_, bytes)| bytes.clone()).collect();
            let mut other = Record::decode(&fork[12], 13)?;
            other.receipt.id = Uuid::new_v4();
            fork[12] = other.encode()?.into();
            archive
                .create_immutable(
                    &archive.record_path(1),
                    commit_group::encode(&archive, 1, &fork)?,
                )
                .await?;
            let error = cold.store.get(&cold.record_path(9)).await.unwrap_err();
            assert!(error.to_string().contains("disagrees at revision 9"));
            assert_eq!(cold.stored_receipt_at(13).await?, Some(slots[12].0));
        }
    }
    Ok(())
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn power_cut_recovers_every_acknowledged_row_from_synced_inodes_and_links() -> Result<()> {
    let live = tempfile::tempdir()?;
    let root_inode = fs::metadata(live.path())?.ino();
    let store = Arc::new(open_local_store(live.path())?);
    let db =
        Database::new_local(store.clone(), "nested/db".into(), [3; 32]).with_paged_checkpoints();
    let disk = Arc::new(Mutex::new(Disk::default()));
    *db.publications.local_sync_probe.lock().unwrap() = Some(Arc::new({
        let disk = disk.clone();
        move |path, file| disk.lock().unwrap().barrier(path, file)
    }));
    // This name will be linked by a root directory sync, but its unflushed
    // bytes must never be copied into the reconstructed filesystem.
    fs::write(live.path().join("unsynced-control"), b"volatile")?;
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
