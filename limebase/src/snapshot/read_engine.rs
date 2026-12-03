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

    #[cfg(feature = "http")]
    pub(crate) fn sweep(&self) {
        let mut current = self.current.lock().unwrap();
        if let Some(entry) = &mut *current
            && (!std::mem::take(&mut entry.used_since_sweep) || !entry.fits())
        {
            *current = None;
        }
    }
}
