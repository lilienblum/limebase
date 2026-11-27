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

    // Cut after linking the next slot, before persisting its directory.
    // Reconciliation cannot flush anything else once this simulated disk is off.
    disk.lock().unwrap().cut_at = Some(store.path_to_filesystem(&db.prefix.child("commits"))?);
    let err = db
        .execute("INSERT INTO events(value) VALUES ('interrupted')", ())
        .await
        .unwrap_err();
    assert!(matches!(err, Error::OutcomeUnknown { receipt, .. } if receipt.revision == 5));
    assert!(db.record(5).await?.is_some());
    reopen(&disk, root_inode, &receipts, &expected).await
}
