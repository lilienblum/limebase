//! One immutable Turso engine per verified read source. Each reader has its own SQL connection.
use std::sync::{Arc, Mutex, Weak};

use tokio::sync::OnceCell;
use uuid::Uuid;

use crate::{Database, History, Receipt, Result, image::WorkingImage};

#[derive(Clone)]
pub(crate) struct SnapshotEngine {
    pub(super) engine: turso::Database,
    pub(super) image: WorkingImage,
}

impl SnapshotEngine {
    pub(crate) async fn open(db: &Database, history: &mut History, id: Uuid) -> Result<Self> {
        let name = id.to_string();
        let image = db.working_image(&name, history)?;
        history.restore(db, &image).await?;
        let engine = db.open_engine(&name, &image, false).await?;
        Ok(Self { engine, image })
    }
}

#[derive(Default)]
pub(crate) struct ReadCache {
    current: Mutex<Option<Entry>>,
}

struct Entry {
    receipt: Receipt,
    checkpoint: Option<Receipt>,
    source: Weak<Mutex<History>>,
    snapshot: Arc<OnceCell<SnapshotEngine>>,
    ranges: Arc<Mutex<crate::checkpoint_blocks::BlockCache>>,
    budget: u64,
    used_since_sweep: bool,
}

impl Entry {
    fn fits(&self) -> bool {
        self.snapshot.get().is_none_or(|snapshot| {
            snapshot
                .image
                .resident_bytes()
                .is_ok_and(|size| size <= self.budget)
        })
    }
}

impl ReadCache {
    pub(super) async fn engine(
        &self,
        db: &Database,
        history: &mut History,
        parent: Receipt,
        id: Uuid,
    ) -> Result<SnapshotEngine> {
        if db.read_cache_bytes == 0 {
            return SnapshotEngine::open(db, history, id).await;
        }
        // Engine::db may be replaced by its caller. Independently opened handles
        // can see the same published UUID while using different keys or stores.
        let source = Arc::downgrade(&db.read_cache);
        let checkpoint = history.checkpoint_receipt();
        let (slot, ranges) = {
            let mut current = self.current.lock().unwrap();
            match &mut *current {
                Some(entry)
                    if entry.source.ptr_eq(&source)
                        && entry.receipt == parent
                        && entry.checkpoint == checkpoint =>
                {
                    entry.used_since_sweep = true;
                    let slot = (entry.snapshot.clone(), entry.ranges.clone());
                    if !entry.fits() {
                        *current = None;
                    }
                    slot
                }
                // An older pinned read never displaces a more recent snapshot.
                Some(entry)
                    if entry.source.ptr_eq(&source)
                        && (entry.receipt.revision > parent.revision
                            || (entry.receipt == parent
                                && entry.checkpoint.map(|r| r.revision)
                                    > checkpoint.map(|r| r.revision))) =>
                {
                    (Arc::default(), entry.ranges.clone())
                }
                _ => {
                    let snapshot = Arc::new(OnceCell::new());
                    let ranges = current
                        .as_ref()
                        .filter(|entry| entry.source.ptr_eq(&source))
                        .map(|entry| entry.ranges.clone())
                        .unwrap_or_default();
                    *current = Some(Entry {
                        receipt: parent,
                        checkpoint,
                        source,
                        ranges: ranges.clone(),
                        snapshot: snapshot.clone(),
                        budget: db.read_cache_bytes as u64,
                        used_since_sweep: true,
                    });
                    (snapshot, ranges)
                }
            }
        };
        if let Some(engine) = slot.get() {
            return Ok(engine.clone());
        }
        // Only opens of this receipt wait on its storage I/O. Cancellation or
        // failure leaves the cell available for a fresh attempt.
        let engine = slot
            .get_or_try_init(|| async {
                let mut reader = db.clone();
                reader.snapshot_ranges = Some(ranges);
                SnapshotEngine::open(&reader, history, id).await
            })
            .await?;
        let mut current = self.current.lock().unwrap();
        if current
            .as_ref()
            .is_some_and(|entry| Arc::ptr_eq(&entry.snapshot, &slot) && !entry.fits())
        {
            *current = None;
        }
        Ok(engine.clone())
    }

    #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
    pub(crate) fn sweep(&self) {
        let mut current = self.current.lock().unwrap();
        if let Some(entry) = &mut *current
            && (!std::mem::take(&mut entry.used_since_sweep) || !entry.fits())
        {
            *current = None;
        }
    }
}

#[cfg(all(test, feature = "cluster", not(target_arch = "wasm32")))]
mod tests {
    use super::*;
    use crate::{Database, object_store::memory::InMemory};

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn checkpoint_switch_during_same_tip_engine_open_preserves_both_snapshots()
    -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let files = Arc::new(crate::open_local_store(dir.path())?);
        let archive = Database::new(Arc::new(InMemory::new()), "pin".into(), [7; 32]);
        let open = || -> crate::Result<Database> {
            let mut db = Database::new_local(files.clone(), archive.prefix.clone(), archive.key)
                .with_paged_checkpoints();
            db.retention_checkpoint = Some(Arc::default());
            db.set_journal_archive(&archive)?;
            Ok(db)
        };
        let writer = open()?;
        writer
            .execute(
                "CREATE TABLE count AS SELECT 1 n, zeroblob(98304) payload",
                (),
            )
            .await?;
        for _ in 2..=257 {
            writer.execute("UPDATE count SET n=n+1", ()).await?;
        }
        drop(writer);
        let db = open()?;
        let tip = db.committed_head().await?.unwrap();
        let cache = Arc::new(ReadCache::default());
        drop(db.begin_cached_read(&cache).await?);

        // A second cache miss for this receipt pauses after choosing its history
        // and before constructing the paged image. No production failpoint.
        let cell = Arc::new(OnceCell::new());
        cache.current.lock().unwrap().as_mut().unwrap().snapshot = cell.clone();
        let mut blocked = Box::pin(cell.get_or_init(std::future::pending::<SnapshotEngine>));
        assert!(futures_util::poll!(&mut blocked).is_pending());
        let opening = {
            let db = db.clone();
            let cache = cache.clone();
            tokio::spawn(async move { db.begin_cached_read(&cache).await })
        };
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while Arc::strong_count(&cell) < 3 {
                tokio::task::yield_now().await;
            }
        })
        .await?;
        db.install_retention_checkpoint(tip).await?;
        // The archive is empty. Getting as far as archive verification here
        // would mean cleanup missed the reader between selection and page pin.
        assert!(!db.reclaim_journal_segment(1, tip).await?);
        drop(blocked);
        let old = opening.await??;
        drop(cell);
        let new = db.begin_cached_read(&cache).await?;
        assert_eq!(
            cache.current.lock().unwrap().as_ref().unwrap().checkpoint,
            Some(tip)
        );
        assert!(!db.reclaim_journal_segment(1, tip).await?);
        for tx in [&old, &new] {
            let mut rows = tx.query("SELECT n,length(payload) FROM count", ()).await?;
            let row = rows.next().await?.unwrap();
            assert_eq!((row.get::<i64>(0)?, row.get::<i64>(1)?), (257, 98304));
        }
        drop(old);
        // The active cache and the new reader both use the verified image.
        assert!(
            db.reclaim_journal_segment(1, tip)
                .await
                .unwrap_err()
                .to_string()
                .contains("missing archive publication")
        );
        Ok(())
    }
}
