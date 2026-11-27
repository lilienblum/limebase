//! Verified range reads for immutable encrypted checkpoints. WAL files stay private.
use std::collections::{BTreeSet, HashSet};
use std::sync::{Arc, Mutex};

use core::io::{
    Clock, FileId, FileSyncType,
    clock::{MonotonicInstant, WallClockInstant},
};
use sha2::{Digest, Sha256};
use turso::core::{self, Buffer, Completion, File, IO, MemoryIO, OpenFlags};

use crate::{
    Database, Error, History, Record, Result,
    image::WorkingImage,
    patch::{Patch, RANGE, Sources},
    storage::RangeMap,
};

pub fn supported() -> bool {
    tokio::runtime::Handle::try_current()
        .is_ok_and(|rt| rt.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread)
}

pub fn open(
    name: &str,
    db: &Database,
    record: &Record,
    map: &RangeMap,
    history: &History,
) -> Result<WorkingImage> {
    let sources = Sources::new(db, record, map, history)?;
    let memory = MemoryIO::new();
    let inner = memory.open_file(name, OpenFlags::Create, false)?;
    memory
        .wait_for_completion(inner.truncate(sources.overlay.len, Completion::new_trunc(|_| {}))?)?;
    let file = Arc::new(PagedFile {
        inner,
        db: db.clone(),
        state: Mutex::new(PageState {
            preserved: sources.overlay.len,
            patch_preserved: sources.overlay.len,
            ..Default::default()
        }),
        sources,
    });
    Ok(WorkingImage {
        io: Arc::new(PagedIo {
            name: name.to_owned(),
            file: file.clone(),
            memory,
        }),
        patch_file: Some(file.clone()),
        file,
        paged: true,
        wal_name: format!("{name}-wal"),
    })
}

struct PagedIo {
    name: String,
    file: Arc<PagedFile>,
    memory: MemoryIO,
}
impl Clock for PagedIo {
    fn current_time_monotonic(&self) -> MonotonicInstant {
        self.memory.current_time_monotonic()
    }
    fn current_time_wall_clock(&self) -> WallClockInstant {
        self.memory.current_time_wall_clock()
    }
}
impl IO for PagedIo {
    fn open_file(&self, path: &str, flags: OpenFlags, direct: bool) -> core::Result<Arc<dyn File>> {
        if path == self.name {
            Ok(self.file.clone())
        } else {
            self.memory.open_file(path, flags, direct)
        }
    }
    fn remove_file(&self, path: &str) -> core::Result<()> {
        self.memory.remove_file(path)
    }
    fn file_id(&self, path: &str) -> core::Result<FileId> {
        self.memory.file_id(path)
    }
}

#[derive(Default)]
struct PageState {
    loaded: HashSet<u64>,
    dirty: BTreeSet<u64>,
    preserved: u64,
    patch_preserved: u64,
}

pub(crate) struct PagedFile {
    inner: Arc<dyn File>,
    db: Database,
    sources: Sources,
    state: Mutex<PageState>,
}

impl PagedFile {
    async fn source_bytes(&self, index: u64, preserved: u64) -> Result<Option<bytes::Bytes>> {
        let start = index * RANGE;
        if start >= preserved {
            return Ok(None);
        }
        let Some(source) = self.sources.extent(&self.db, index).await? else {
            return Ok(None);
        };
        let bytes = self.db.read_checkpoint_range(index, &source).await?;
        let visible = source.visible.min(preserved - start) as usize;
        Ok(Some(bytes.slice(..visible)))
    }

    /// Return the next chunk of a sequential dump without retaining it in
    /// MemoryIO. Coalesce adjacent extents of an immutable object in one GET.
    pub(crate) async fn export_chunk(
        &self,
        image: &WorkingImage,
        pos: u64,
        limit: usize,
    ) -> Result<Vec<u8>> {
        let index = pos / RANGE;
        let len = limit.min(RANGE as usize);
        let (preserved, next_dirty) = {
            let state = self.state.lock().unwrap();
            if state.loaded.contains(&index) || state.dirty.contains(&index) {
                return Ok(image.read_chunk(&self.inner, pos, len)?.as_slice().to_vec());
            }
            (state.preserved, state.dirty.range(index..).next().copied())
        };
        // Replicas can have verified ranges locally while the bucket is offline.
        // Keep their normal local-first path. For direct storage, group whole
        // ranges, stopping before a truncation, WAL write, or change of object.
        if self.db.replica_source.is_none()
            && self.db.writer_cache.is_none()
            && let Some(first) = self.sources.extent(&self.db, index).await?
        {
            let end = (pos + limit as u64).min(preserved) / RANGE;
            let end = next_dirty.map_or(end, |dirty| end.min(dirty));
            let mut hashes = Vec::new();
            for i in index..end {
                let Some(extent) = self.sources.extent(&self.db, i).await? else {
                    break;
                };
                if extent.receipt != first.receipt
                    || extent.patch != first.patch
                    || extent.visible != RANGE
                    || extent.end - extent.offset != RANGE
                    || extent.offset != first.offset + (i - index) * RANGE
                {
                    break;
                }
                hashes.push(extent.hash);
            }
            if hashes.len() > 1 {
                let length = hashes.len() * RANGE as usize;
                let bytes = self
                    .db
                    .store
                    .get_range(
                        &first.path(&self.db.prefix),
                        first.offset..first.offset + length as u64,
                    )
                    .await?;
                if bytes.len() != length
                    || bytes
                        .chunks_exact(RANGE as usize)
                        .zip(hashes)
                        .any(|(part, hash)| Sha256::digest(part).as_slice() != hash)
                {
                    return Err(Error::Invalid(format!(
                        "checkpoint range checksum mismatch at byte {pos}"
                    )));
                }
                return Ok(bytes.to_vec());
            }
        }
        let mut out = vec![0; len];
        if let Some(bytes) = self.source_bytes(index, preserved).await? {
            let n = bytes.len().min(len);
            out[..n].copy_from_slice(&bytes[..n]);
        }
        Ok(out)
    }

    fn hydrate(&self, state: &mut PageState, pos: u64, end: u64) -> core::Result<()> {
        for index in pos / RANGE..end.min(state.preserved).div_ceil(RANGE) {
            if state.loaded.contains(&index) {
                continue;
            }
            let runtime = tokio::runtime::Handle::try_current()
                .map_err(|err| core::LimboError::InternalError(err.to_string()))?;
            if runtime.runtime_flavor() != tokio::runtime::RuntimeFlavor::MultiThread {
                return Err(core::LimboError::InternalError(
                    "paged reads require a multithreaded Tokio runtime".into(),
                ));
            }
            let bytes = tokio::task::block_in_place(|| {
                runtime.block_on(self.source_bytes(index, state.preserved))
            })
            .map_err(|err| core::LimboError::InternalError(err.to_string()))?;
            if let Some(bytes) = bytes {
                let start = index * RANGE;
                let _completed = self.inner.pwrite(
                    start,
                    Arc::new(Buffer::new(bytes.to_vec())),
                    Completion::new_write(|_| {}),
                )?;
            }
            state.loaded.insert(index);
        }
        Ok(())
    }

    // The file remains based on its original immutable image. Start a fresh
    // write set for the next patch. A publication failure discards this image.
    pub(crate) fn finish_patch(&self) -> Result<()> {
        let mut state = self.state.lock().unwrap();
        state.patch_preserved = self.inner.size()?;
        state.dirty.clear();
        Ok(())
    }

    pub(crate) fn patch(
        &self,
        parent: crate::Receipt,
        io: &dyn IO,
    ) -> Result<(Patch, Vec<u8>, Vec<u8>)> {
        let state = self.state.lock().unwrap();
        let len = self.inner.size()?;
        let count = state.dirty.range(..len.div_ceil(RANGE)).count();
        let mut indices = Vec::with_capacity(count);
        let mut bytes = Vec::new();
        bytes
            .try_reserve_exact(
                count
                    .checked_mul(RANGE as usize)
                    .ok_or_else(|| Error::Invalid("patch size overflow".into()))?,
            )
            .map_err(std::io::Error::other)?;
        let mut hashes = Vec::with_capacity(count * 32);
        for &index in state.dirty.range(..len.div_ceil(RANGE)) {
            let start = index * RANGE;
            let extent_len = RANGE.min(len - start) as usize;
            let buffer = Arc::new(Buffer::new_temporary(extent_len));
            let read = self.inner.pread(
                start,
                Completion::new_read(buffer.clone(), |res| match res {
                    Ok((buf, n)) if n == buf.len() as i32 => None,
                    Ok(_) => Some(core::CompletionError::IOError(
                        std::io::ErrorKind::UnexpectedEof,
                        "patch export",
                    )),
                    Err(e) => Some(e),
                }),
            )?;
            io.wait_for_completion(read)?;
            indices.push(index);
            let offset = bytes.len();
            bytes.extend_from_slice(buffer.as_slice());
            bytes.resize(offset + RANGE as usize, 0);
            hashes.extend_from_slice(&Sha256::digest(&bytes[offset..]));
        }
        Ok((
            Patch {
                parent,
                preserved: state.patch_preserved,
                len,
                indices,
                hashes: Default::default(),
                mac: Default::default(),
            },
            bytes,
            hashes,
        ))
    }
}

impl File for PagedFile {
    fn lock_file(&self, exclusive: bool) -> core::Result<()> {
        self.inner.lock_file(exclusive)
    }
    fn unlock_file(&self) -> core::Result<()> {
        self.inner.unlock_file()
    }
    fn size(&self) -> core::Result<u64> {
        self.inner.size()
    }
    fn sync(&self, c: Completion, ty: FileSyncType) -> core::Result<Completion> {
        self.inner.sync(c, ty)
    }
    fn pread(&self, pos: u64, c: Completion) -> core::Result<Completion> {
        let mut state = self.state.lock().unwrap();
        self.hydrate(
            &mut state,
            pos,
            pos.saturating_add(c.as_read().buf().len() as u64),
        )?;
        self.inner.pread(pos, c)
    }
    fn pwrite(&self, pos: u64, buf: Arc<Buffer>, c: Completion) -> core::Result<Completion> {
        let mut state = self.state.lock().unwrap();
        let end = pos.saturating_add(buf.len() as u64);
        self.hydrate(&mut state, pos, end)?;
        state.dirty.extend(pos / RANGE..end.div_ceil(RANGE));
        self.inner.pwrite(pos, buf, c)
    }
    fn truncate(&self, len: u64, c: Completion) -> core::Result<Completion> {
        let mut state = self.state.lock().unwrap();
        if len < self.inner.size()? {
            // MemoryIO retains the tail of its last allocated page on truncate.
            // Clear it so shrinking and extending a dirty range cannot reveal
            // bytes from an older snapshot.
            if !len.is_multiple_of(RANGE)
                && (state.loaded.contains(&(len / RANGE)) || state.dirty.contains(&(len / RANGE)))
            {
                let zeros = vec![0; (RANGE - len % RANGE) as usize];
                let _completed_memory_write = self.inner.pwrite(
                    len,
                    Arc::new(Buffer::new(zeros)),
                    Completion::new_write(|_| {}),
                )?;
            }
            state.preserved = state.preserved.min(len);
            state.patch_preserved = state.patch_preserved.min(len);
            state.loaded.retain(|i| *i < len.div_ceil(RANGE));
            state.dirty.split_off(&len.div_ceil(RANGE));
        }
        self.inner.truncate(len, c)
    }
}
