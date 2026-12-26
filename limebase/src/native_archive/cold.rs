//! Open an archived native checkpoint without first downloading its main file.
//! The verified native tail is small and must be replayed before SQL can see it.
use super::{MAX_REPLAY, NATIVE_RANGE, NativeArchive, NativeTip, replica};
use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use sha2::{Digest, Sha256};
use std::sync::Arc;
use tokio::io::AsyncWriteExt;
use turso::core::{self, Buffer, Completion, File, io::FileSyncType};

struct CheckpointFile {
    archive: NativeArchive,
    checkpoint: NativeTip,
    _pin: super::retention::Pin,
}

// Offset directories and encrypted ranges share the same per-database budget.
pub(super) fn remember(archive: &NativeArchive, key: [u8; 32], bytes: Bytes) {
    archive.db.index_blocks.lock().unwrap().remember(
        key,
        bytes,
        archive.db.read_cache_bytes.min(8 * 1024 * 1024),
        128,
    );
}

impl CheckpointFile {
    fn range(&self, index: u64) -> Result<Bytes> {
        // The signed checkpoint binds the owner, archive prefix and image digest.
        let cache_key: [u8; 32] = Sha256::new_with_prefix(b"limebase/native-cold-range\0")
            .chain_update(self.checkpoint.tag)
            .chain_update(index.to_le_bytes())
            .finalize()
            .into();
        let cache = &self.archive.db.index_blocks;
        if let Some(bytes) = cache.lock().unwrap().get(&cache_key) {
            return Ok(bytes);
        }
        // SQL is running on a dedicated blocking thread. The runtime that
        // owns the storage client remains free to drive the actual request.
        let archive = self.archive.clone();
        let checkpoint = self.checkpoint.clone();
        let (sender, result) = std::sync::mpsc::sync_channel(1);
        tokio::runtime::Handle::current().spawn(async move {
            let _ = sender.send(archive.checkpoint_range(&checkpoint, index).await);
        });
        let bytes = result.recv().context("native range driver stopped")??;
        remember(&self.archive, cache_key, bytes.clone());
        Ok(bytes)
    }

    fn fill(&self, offset: u64, dest: &mut [u8]) -> Result<usize> {
        let size = self.checkpoint.manifest.size;
        let n = size.saturating_sub(offset).min(dest.len() as u64) as usize;
        let mut filled = 0;
        while filled < n {
            let pos = offset + filled as u64;
            let bytes = self.range(pos / NATIVE_RANGE as u64)?;
            let start = (pos % NATIVE_RANGE as u64) as usize;
            ensure!(
                start < bytes.len(),
                "short verified native checkpoint range"
            );
            let count = (n - filled).min(bytes.len() - start);
            dest[filled..filled + count].copy_from_slice(&bytes[start..start + count]);
            filled += count;
        }
        Ok(n)
    }
}

impl File for CheckpointFile {
    fn lock_file(&self, _: bool) -> core::Result<()> {
        Ok(())
    }
    fn unlock_file(&self) -> core::Result<()> {
        Ok(())
    }
    fn size(&self) -> core::Result<u64> {
        Ok(self.checkpoint.manifest.size)
    }
    fn pread(&self, offset: u64, callback: Completion) -> core::Result<Completion> {
        let n = self
            .fill(offset, callback.as_read().buf().as_mut_slice())
            .map_err(|err| core::LimboError::InternalError(err.to_string()))?;
        callback.complete(n as i32);
        Ok(callback)
    }
    fn pwrite(&self, _: u64, _: Arc<Buffer>, _: Completion) -> core::Result<Completion> {
        Err(core::LimboError::ReadOnly)
    }
    fn truncate(&self, _: u64, _: Completion) -> core::Result<Completion> {
        Err(core::LimboError::ReadOnly)
    }
    fn sync(&self, callback: Completion, _: FileSyncType) -> core::Result<Completion> {
        callback.complete(0);
        Ok(callback)
    }
}

pub(crate) async fn snapshot(archive: &NativeArchive, tip: &NativeTip) -> Result<turso::Database> {
    ensure!(
        tip.manifest.end.offset <= MAX_REPLAY,
        "cold replica requires a newer native checkpoint"
    );
    if tip.manifest.image_id() != tip.manifest.checkpoint {
        // A sparse range in the original base may have been replaced.
        // Materialize the generation rather than reading stale ranges.
        let scratch = tempfile::tempdir()?;
        let staged = archive.restore(tip, scratch.path()).await?;
        return replica::io::open(staged.path(), tip, &archive.db.key).await;
    }
    let pin = archive.pin(tip).await?;
    let checkpoint = if tip.manifest.checkpoint == tip.manifest.sequence {
        tip.clone()
    } else {
        archive.read(tip.manifest.checkpoint).await?
    };
    ensure!(
        checkpoint.manifest.after.is_none(),
        "missing native range-readable checkpoint"
    );
    let mut log = tokio::fs::File::from_std(tempfile::tempfile()?);
    log.write_all(&checkpoint.manifest.end.header).await?;
    let mut previous = checkpoint.clone();
    while previous.manifest.sequence < tip.manifest.sequence {
        previous = archive.receive_successor(&previous, &mut log).await?;
    }
    ensure!(&previous == tip, "cold native archive tip changed");
    log.flush().await?;
    let main = Arc::new(CheckpointFile {
        archive: archive.clone(),
        checkpoint,
        _pin: pin,
    });
    let log = log.into_std().await;
    let tip = tip.clone();
    let key = archive.db.key;
    super::reader::cold_sql(async move { replica::io::open_with_main(main, log, &tip, &key).await })
        .await
        .context("verifying cold native replica")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Database;
    use object_store::{ObjectStoreExt, memory::InMemory};

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn indexed_cold_read_needs_only_touched_pages_and_replays_verified_schema_and_rows()
    -> Result<()> {
        let root = tempfile::tempdir()?;
        let key = crate::tests::test_key();
        let primary = Database::open(root.path(), key).await?;
        primary
            .execute(
                "CREATE TABLE orders(id INTEGER PRIMARY KEY, code INTEGER)",
                (),
            )
            .await?;
        primary
            .execute("CREATE UNIQUE INDEX order_code ON orders(code)", ())
            .await?;
        primary
            .execute("INSERT INTO orders VALUES (1, 700)", ())
            .await?;
        primary
            .execute(
                "CREATE TABLE pictures(id INTEGER PRIMARY KEY, data BLOB)",
                (),
            )
            .await?;
        for _ in 0..9 {
            primary
                .execute("INSERT INTO pictures(data) VALUES(zeroblob(1048576))", ())
                .await?;
        }
        let objects = Database::new(Arc::new(InMemory::new()), "shop".into(), key);
        primary.backup(&objects).await?;
        let archive = NativeArchive::new(&objects, objects.read_owner().await?.unwrap());
        let base = archive.tip().await?.unwrap();
        assert!(base.manifest.size >= 2 * super::super::PART_SIZE as u64);
        let readers = tempfile::tempdir()?;
        let first = objects
            .open_archive_replica(readers.path().join("first"))
            .await?;
        let old = first.snapshot().await?.unwrap();
        assert_eq!(old.receipt(), base.receipt());
        primary
            .execute("ALTER TABLE orders ADD COLUMN total INTEGER", ())
            .await?;
        primary
            .execute("UPDATE orders SET total=91 WHERE code=700", ())
            .await?;
        let stored = primary
            .execute("INSERT INTO orders VALUES(2,701,10)", ())
            .await?;
        primary.backup(&objects).await?;
        let tail = archive.tip().await?.unwrap();
        assert!(tail.manifest.after.is_some());
        let unavailable = archive.part(base.manifest.sequence, &base.manifest.digest, 1);
        let saved = objects.store.get(&unavailable).await?.bytes().await?;
        objects.store.delete(&unavailable).await?;
        // This immutable part contains unrelated blob pages. A whole-file
        // restore fails, but both indexed snapshots can prove their results.
        assert!(archive.restore(&tail, root.path()).await.is_err());
        let current = objects
            .open_archive_replica(readers.path().join("current"))
            .await?;
        let conn = current.snapshot().await?.unwrap();
        assert_eq!(conn.receipt(), Some(stored));
        let row = conn
            .query(
                "SELECT id, total FROM orders INDEXED BY order_code WHERE code=700",
                (),
            )
            .await?
            .next()
            .await?
            .unwrap();
        assert_eq!((row.get::<i64>(0)?, row.get::<i64>(1)?), (1, 91));
        let row = old
            .query(
                "SELECT count(*) FROM orders INDEXED BY order_code WHERE code=701",
                (),
            )
            .await?
            .next()
            .await?
            .unwrap();
        assert_eq!(row.get::<i64>(0)?, 0);
        assert!(old.query("SELECT total FROM orders", ()).await.is_err());
        // The same range is still unavailable to a later query. A failing
        // cold fetch must not silently substitute zero-filled pages.
        let mut scan = conn
            .query("SELECT hex(substr(data,131072,1)) FROM pictures", ())
            .await?;
        let mut failed = false;
        loop {
            match scan.next().await {
                Ok(Some(_)) => {}
                Ok(None) => break,
                Err(_) => {
                    failed = true;
                    break;
                }
            }
        }
        assert!(failed);
        drop(scan);
        // A second application process starts with its own empty range cache.
        // An object with matching length but an altered authenticated page fails.
        let fresh = Database::new(objects.store.clone(), "shop".into(), key);
        let fresh = fresh
            .open_archive_replica(readers.path().join("fresh"))
            .await?;
        let head_part = archive.part(base.manifest.sequence, &base.manifest.digest, 0);
        let original = objects.store.get(&head_part).await?.bytes().await?;
        let mut corrupt = original.to_vec();
        corrupt[0] ^= 1;
        objects.store.put(&head_part, corrupt.into()).await?;
        assert!(fresh.snapshot().await.is_err());
        objects.store.put(&head_part, original.into()).await?;
        assert_eq!(fresh.snapshot().await?.unwrap().receipt(), Some(stored));
        objects.store.put(&unavailable, saved.into()).await?;
        assert_eq!(first.refresh().await?, Some(stored));
        assert_eq!(first.snapshot().await?.unwrap().receipt(), Some(stored));
        assert_eq!(old.receipt(), base.receipt());
        assert!(old.query("SELECT total FROM orders", ()).await.is_err());
        Ok(())
    }

    #[tokio::test]
    async fn current_thread_reads_ranges_and_reopens_installed_view_with_blocked_archive()
    -> Result<()> {
        use object_store::throttle::{ThrottleConfig, ThrottledStore};
        use std::time::Duration;
        let root = tempfile::tempdir()?;
        let key = crate::tests::test_key();
        let writer = Database::open(root.path().join("primary"), key).await?;
        let objects = Database::new(Arc::new(InMemory::new()), "shop".into(), key);
        let database = root.path().join("replica");
        let receipt = writer.execute("CREATE TABLE orders(n INTEGER)", ()).await?;
        writer.backup(&objects).await?;
        let replica = objects.open_archive_replica(&database).await?;
        assert_eq!(replica.snapshot().await?.unwrap().receipt(), Some(receipt));
        assert!(!database.join("current-v1").exists());
        assert_eq!(replica.refresh().await?, Some(receipt));
        drop(replica);
        let store = ThrottledStore::new(
            InMemory::new(),
            ThrottleConfig {
                wait_get_per_call: Duration::from_secs(60),
                wait_list_per_call: Duration::from_secs(60),
                wait_list_with_delimiter_per_call: Duration::from_secs(60),
                ..Default::default()
            },
        );
        let offline = Database::new(Arc::new(store), "shop".into(), key);
        tokio::time::timeout(Duration::from_secs(5), async {
            let local = offline.open_archive_replica(&database).await?;
            let view = local.snapshot().await?.unwrap();
            ensure!(view.receipt() == Some(receipt));
            let row = view
                .query("SELECT count(*) FROM orders", ())
                .await?
                .next()
                .await?
                .unwrap();
            ensure!(row.get::<i64>(0)? == 0);
            anyhow::Ok(())
        })
        .await??;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn pending_remote_range_on_local_set_uses_shared_driver() -> Result<()> {
        use object_store::throttle::{ThrottleConfig, ThrottledStore};
        use std::time::Duration;
        let root = tempfile::tempdir()?;
        let key = crate::tests::test_key();
        let writer = Database::open(root.path().join("primary"), key).await?;
        let storage: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let objects = Database::new(storage.clone(), "orders".into(), key);
        writer
            .execute("CREATE TABLE orders(id INTEGER PRIMARY KEY)", ())
            .await?;
        let receipt = writer.execute("INSERT INTO orders VALUES(13)", ()).await?;
        writer.backup(&objects).await?;
        let slow = Database::new(
            Arc::new(ThrottledStore::new(
                storage,
                ThrottleConfig {
                    wait_get_per_call: Duration::from_millis(10),
                    ..Default::default()
                },
            )),
            "orders".into(),
            key,
        );
        let path = root.path().join("reader");
        tokio::task::LocalSet::new()
            .run_until(async {
                let reader = slow.open_archive_replica(&path).await?;
                let cold = reader.snapshot().await?.unwrap();
                ensure!(cold.receipt() == Some(receipt));
                let row = cold
                    .query("SELECT id FROM orders", ())
                    .await?
                    .next()
                    .await?
                    .unwrap();
                ensure!(row.get::<i64>(0)? == 13);
                ensure!(
                    !path.join("current-v1").exists(),
                    "local-set read unexpectedly installed full archive"
                );
                anyhow::Ok(())
            })
            .await?;
        Ok(())
    }

    #[test]
    fn blocked_range_does_not_starve_the_task_that_releases_its_transport() -> Result<()> {
        // No spare runtime or filesystem workers. A wall-clock watchdog remains
        // independent even if the application runtime stops making progress.
        let (done, result) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .max_blocking_threads(1)
                .enable_all()
                .build()
                .unwrap();
            let _ = done.send(runtime.block_on(read_with_one_storage_connection()));
        });
        result.recv_timeout(std::time::Duration::from_secs(15))?
    }

    async fn read_with_one_storage_connection() -> Result<()> {
        use object_store::limit::LimitStore;
        let root = tempfile::tempdir()?;
        let key = crate::tests::test_key();
        let writer = Database::open(root.path().join("writer"), key).await?;
        writer.execute("CREATE TABLE photos(data BLOB)", ()).await?;
        writer
            .execute("INSERT INTO photos VALUES(zeroblob(1048576))", ())
            .await?;
        let store = Arc::new(LimitStore::new(InMemory::new(), 1));
        let archive = Database::new(store.clone(), "photos".into(), key);
        writer.backup(&archive).await?;
        let reader = archive
            .open_archive_replica(root.path().join("reader"))
            .await?;
        let snapshot = reader.snapshot().await?.unwrap();
        // Keep the only storage connection occupied until this same task can
        // poll its second branch. The first poll may need an uncached blob page.
        let held = store.get(&archive.storage_owner_path()).await?;
        let read = async {
            let mut rows = snapshot
                .query("SELECT hex(substr(data, 819201, 1)) FROM photos", ())
                .await?;
            rows.next().await
        };
        let (row, _) = tokio::join!(biased; read, async { drop(held); });
        assert_eq!(row?.unwrap().get::<String>(0)?, "00");
        Ok(())
    }
}
