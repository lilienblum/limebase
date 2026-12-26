//! Observe writes on the private voter's main file, including those made
//! during open/recovery. The underlying Turso file still owns all actual I/O.
//! Record before submission: a failed or canceled operation may cause an
//! extra page to be sent, but cannot make us miss a partially completed write.
use super::*;
use crate::native_archive::incremental::PAGE;
use std::{collections::BTreeSet, sync::Mutex};
use turso::core::{
    self, Buffer, Completion, File, IO, OpenFlags, PlatformIO,
    io::{
        Clock, FileSyncType,
        clock::{MonotonicInstant, WallClockInstant},
    },
};

#[derive(Default)]
struct Changes {
    pages: BTreeSet<u64>,
    truncated: Option<u64>,
}

impl Changes {
    fn record(&mut self, pos: u64, len: usize) {
        if len != 0 {
            let last = pos.saturating_add(len as u64 - 1);
            self.pages.extend(pos / PAGE as u64..=last / PAGE as u64);
        }
    }

    fn truncate(&mut self, len: u64) {
        // A shrink followed by regrowth can expose zeroes without pwrite.
        let first = len / PAGE as u64;
        self.truncated = Some(self.truncated.map_or(first, |old| old.min(first)));
    }
}

pub(crate) struct Tracking {
    path: PathBuf,
    real: PlatformIO,
    changes: Arc<Mutex<Changes>>,
    opened: std::sync::atomic::AtomicBool,
}

impl Tracking {
    pub fn new(dir: &Path) -> Result<Arc<Self>> {
        Ok(Arc::new(Self {
            path: dir.canonicalize()?.join("main.db"),
            real: PlatformIO::new()?,
            changes: Default::default(),
            opened: Default::default(),
        }))
    }

    // Called under the writer admission barrier after a successful native
    // checkpoint. An unsuccessful publication retires the writer permanently.
    pub fn take(&self, prior: u32, total: u32) -> Result<(u32, impl Iterator<Item = u32> + use<>)> {
        ensure!(self.opened.load(Ordering::Acquire), "unobserved voter file");
        let mut dirty = std::mem::take(&mut *self.changes.lock().unwrap());
        let start = dirty
            .truncated
            .unwrap_or(u64::MAX)
            .min(prior as u64)
            .min(total as u64);
        dirty.pages.retain(|&i| i < start);
        // The seed and file growth are contiguous. Avoid storing a page
        // number for every page in a new large file.
        let prefix = dirty.pages.into_iter().map(|i| i as u32);
        let tail = start as u32..total;
        Ok(((prefix.len() + tail.len()) as u32, prefix.chain(tail)))
    }
}

impl Clock for Tracking {
    fn current_time_monotonic(&self) -> MonotonicInstant {
        self.real.current_time_monotonic()
    }
    fn current_time_wall_clock(&self) -> WallClockInstant {
        self.real.current_time_wall_clock()
    }
}

impl IO for Tracking {
    fn open_file(&self, path: &str, flags: OpenFlags, direct: bool) -> core::Result<Arc<dyn File>> {
        let file = self.real.open_file(path, flags, direct)?;
        if Path::new(path) == self.path {
            self.opened.store(true, Ordering::Release);
            Ok(Arc::new(Observed {
                file,
                changes: self.changes.clone(),
            }))
        } else {
            Ok(file)
        }
    }
    fn remove_file(&self, path: &str) -> core::Result<()> {
        if Path::new(path) == self.path {
            return Err(core::LimboError::ReadOnly);
        }
        self.real.remove_file(path)
    }
    fn supports_shared_wal_coordination(&self) -> bool {
        self.real.supports_shared_wal_coordination()
    }
    fn step(&self) -> core::Result<()> {
        self.real.step()
    }
    fn cancel(&self, c: &[Completion]) -> core::Result<()> {
        self.real.cancel(c)
    }
}

struct Observed {
    file: Arc<dyn File>,
    changes: Arc<Mutex<Changes>>,
}
impl File for Observed {
    fn lock_file(&self, exclusive: bool) -> core::Result<()> {
        self.file.lock_file(exclusive)
    }
    fn unlock_file(&self) -> core::Result<()> {
        self.file.unlock_file()
    }
    fn size(&self) -> core::Result<u64> {
        self.file.size()
    }
    fn pread(&self, pos: u64, c: Completion) -> core::Result<Completion> {
        self.file.pread(pos, c)
    }
    fn pwrite(&self, pos: u64, b: Arc<Buffer>, c: Completion) -> core::Result<Completion> {
        self.changes.lock().unwrap().record(pos, b.len());
        self.file.pwrite(pos, b, c)
    }
    fn pwritev(
        &self,
        pos: u64,
        buffers: Vec<Arc<Buffer>>,
        c: Completion,
    ) -> core::Result<Completion> {
        self.changes
            .lock()
            .unwrap()
            .record(pos, buffers.iter().map(|b| b.len()).sum());
        self.file.pwritev(pos, buffers, c)
    }
    fn sync(&self, c: Completion, kind: FileSyncType) -> core::Result<Completion> {
        self.file.sync(c, kind)
    }
    fn truncate(&self, len: u64, c: Completion) -> core::Result<Completion> {
        self.changes.lock().unwrap().truncate(len);
        self.file.truncate(len, c)
    }
    fn has_hole(&self, pos: usize, len: usize) -> core::Result<bool> {
        self.file.has_hole(pos, len)
    }
    fn punch_hole(&self, pos: usize, len: usize) -> core::Result<()> {
        self.changes.lock().unwrap().record(pos as u64, len);
        self.file.punch_hole(pos, len)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn observe_partial_vectored_writes_and_regrowth() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let tracker = Tracking::new(dir.path())?;
        assert!(tracker.take(0, 1).is_err());
        let file = tracker.open_file(tracker.path.to_str().unwrap(), OpenFlags::Create, false)?;
        let page = Arc::new(Buffer::new_temporary(PAGE));
        let c = file.pwritev(
            (PAGE - 1) as u64,
            vec![page.clone(), page.clone()],
            Completion::new_write(|_| {}),
        )?;
        tracker.wait_for_completion(c)?;
        let c = file.pwrite((PAGE * 2) as u64, page, Completion::new_write(|_| {}))?;
        tracker.wait_for_completion(c)?;
        let (n, dirty) = tracker.take(6, 6)?;
        assert_eq!(n, 3);
        assert_eq!(dirty.collect::<Vec<_>>(), [0, 1, 2]);
        assert_eq!(tracker.take(6, 6)?.0, 0);
        let c = file.truncate((PAGE * 2) as u64, Completion::new_trunc(|_| {}))?;
        tracker.wait_for_completion(c)?;
        let c = file.truncate((PAGE * 5) as u64, Completion::new_trunc(|_| {}))?;
        tracker.wait_for_completion(c)?;
        assert_eq!(tracker.take(6, 5)?.1.collect::<Vec<_>>(), [2, 3, 4]);
        assert_eq!(tracker.take(5, 7)?.1.collect::<Vec<_>>(), [5, 6]);
        Ok(())
    }
}
