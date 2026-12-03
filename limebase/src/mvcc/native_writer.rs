//! A private, writable clone of a verified local SQL checkpoint. The journal
//! still owns each receipt. Dropping the engine discards its file and sidecars.
use std::{
    fs::{self, File, TryLockError},
    io,
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};

use turso::core::{
    self, Buffer, Completion, File as EngineFile, IO, MemoryIO, OpenFlags, PlatformIO,
    io::FileSyncType,
};

use crate::{Database, History, Record, Result, image::WorkingImage, storage::Payload};

pub(super) enum Open<'a> {
    Sparse,
    Verifying(&'a Record),
    Native(WorkingImage, Arc<BootstrapFile>),
}

pub(super) fn open<'a>(
    db: &Database,
    name: &str,
    history: &'a History,
    output: &WorkingImage,
) -> Result<Open<'a>> {
    let Some(base) = history.checkpoint_record() else {
        return Ok(Open::Sparse);
    };
    // Indexed or external changes remain lazy on the ordinary paged backend.
    // A complete inline tail is already authenticated and resident in the journal cursor.
    let mut parent = base.receipt;
    for record in history.records().skip(1) {
        let Payload::Patch(patch) = &record.payload else {
            return Ok(Open::Sparse);
        };
        if patch.parent != parent || patch.inline.is_none() {
            return Ok(Open::Sparse);
        }
        parent = record.receipt;
    }
    let Some(source) = db.verified_local_checkpoint(base)? else {
        return Ok(Open::Verifying(base));
    };
    let Some(object) = db.local_object(&base.path(&db.prefix))? else {
        return Ok(Open::Sparse);
    };
    let directory = object.path.parent().expect("checkpoint directory");
    let Some(file) = clone_private(&source, directory)? else {
        return Ok(Open::Sparse);
    };
    // If the verified source was mutated during the clone, use page verification.
    if !db
        .verified_local_checkpoint(base)?
        .is_some_and(|current| Arc::ptr_eq(&source, &current))
    {
        return Ok(Open::Sparse);
    }
    let file = Arc::new(BootstrapFile {
        inner: file,
        copying: AtomicBool::new(false),
        output: Mutex::new(Some(output.clone())),
    });
    let image = crate::paged::with_main_file(name, MemoryIO::new(), file.clone(), None);
    for record in history.records().skip(1) {
        if let Payload::Patch(patch) = &record.payload {
            patch.verify(db, record)?;
            image.apply_patch(patch, patch.inline.as_ref().expect("checked inline tail"))?;
        }
    }
    file.copying.store(true, Ordering::Release);
    Ok(Open::Native(image, file))
}

fn clone_private(source: &File, directory: &Path) -> Result<Option<Arc<dyn turso::core::File>>> {
    // Share one transient name across processes. If a process dies between
    // cloning and unlinking, the next opener reclaims the abandoned clone.
    let lock = File::open(directory)?;
    match lock.try_lock() {
        Ok(()) => {}
        Err(TryLockError::WouldBlock) => return Ok(None),
        Err(TryLockError::Error(err)) if err.kind() == io::ErrorKind::Unsupported => {
            return Ok(None);
        }
        Err(TryLockError::Error(err)) => return Err(err.into()),
    }
    // The local object store excludes staging names ending in '#' and digits.
    let path = directory.join(".limebase-writer#0");
    match fs::remove_file(&path) {
        Ok(()) => {}
        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
        Err(err) => return Err(err.into()),
    }
    let Some(name) = path.to_str() else {
        return Ok(None);
    };
    if !crate::native_file::clone_open(source, &path)? {
        return Ok(None);
    }
    let cleanup = tempfile::TempPath::try_from_path(&path)?;
    let file = PlatformIO::new()?.open_file(name, OpenFlags::NoLock, false)?;
    cleanup.close()?;
    Ok(Some(file))
}

// Switching WAL to MVCC may create the internal metadata table and update
// sequences before the first user commit. Capture those main-file writes in
// the sparse output image just as the paged engine's dirty ranges do.
pub(super) struct BootstrapFile {
    inner: Arc<dyn EngineFile>,
    copying: AtomicBool,
    output: Mutex<Option<WorkingImage>>,
}

impl BootstrapFile {
    pub(super) fn finish(&self) {
        self.copying.store(false, Ordering::Release);
        self.output.lock().unwrap().take();
    }

    fn mirror(&self, apply: impl FnOnce(&WorkingImage) -> Result<()>) -> core::Result<()> {
        if self.copying.load(Ordering::Acquire)
            && let Some(output) = &*self.output.lock().unwrap()
        {
            apply(output).map_err(|e| core::LimboError::InternalError(e.to_string()))?;
        }
        Ok(())
    }
}

impl EngineFile for BootstrapFile {
    fn lock_file(&self, exclusive: bool) -> core::Result<()> {
        self.inner.lock_file(exclusive)
    }
    fn unlock_file(&self) -> core::Result<()> {
        self.inner.unlock_file()
    }
    fn pread(&self, offset: u64, callback: Completion) -> core::Result<Completion> {
        self.inner.pread(offset, callback)
    }
    fn pwrite(
        &self,
        offset: u64,
        buffer: Arc<Buffer>,
        callback: Completion,
    ) -> core::Result<Completion> {
        self.mirror(|output| output.write_range(offset, buffer.as_slice()))?;
        self.inner.pwrite(offset, buffer, callback)
    }
    fn pwritev(
        &self,
        offset: u64,
        buffers: Vec<Arc<Buffer>>,
        callback: Completion,
    ) -> core::Result<Completion> {
        self.mirror(|output| {
            let mut position = offset;
            for buffer in &buffers {
                output.write_range(position, buffer.as_slice())?;
                position += buffer.len() as u64;
            }
            Ok(())
        })?;
        self.inner.pwritev(offset, buffers, callback)
    }
    fn size(&self) -> core::Result<u64> {
        self.inner.size()
    }
    fn truncate(&self, len: u64, callback: Completion) -> core::Result<Completion> {
        self.mirror(|output| output.resize(len))?;
        self.inner.truncate(len, callback)
    }
    fn sync(&self, callback: Completion, _: FileSyncType) -> core::Result<Completion> {
        // This inode has no pathname. Only the independent journal's flush
        // may acknowledge SQL, irrespective of the pager's synchronous mode.
        callback.complete(0);
        Ok(callback)
    }
}
