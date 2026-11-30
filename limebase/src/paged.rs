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
    patch::{CHECKPOINT_RANGE, Patch, RANGE, SourceRange, Sources},
    storage::RangeMap,
};

#[cfg(test)]
mod tests;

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
    #[cfg(feature = "cluster")]
    let mut loaded = HashSet::new();
    #[cfg(feature = "cluster")]
    if db.snapshot_ranges.is_none()
        && let Some(pages) = &history.read_pages
    {
        // The ordinary paged file can subsequently take private writes or truncate.
        // Install these bytes exactly like pages hydrated from the verified map.
        for (&index, bytes) in pages.iter() {
            memory.wait_for_completion(inner.pwrite(
                index * RANGE,
                Arc::new(Buffer::new(bytes.to_vec())),
                Completion::new_write(|_| {}),
            )?)?;
            loaded.insert(index);
        }
    }
    let file = Arc::new(PagedFile {
        inner,
        db: db.clone(),
        #[cfg(feature = "cluster")]
        _retained: history.retained.clone(),
        #[cfg(feature = "cluster")]
        read_pages: db.snapshot_ranges.as_ref().and(history.read_pages.clone()),
        inline_tip: history.last().and_then(|tip| {
            tip.inline_payload()
                .map(|payload| (tip.receipt, payload.clone()))
        }),
        state: Mutex::new(PageState {
            #[cfg(feature = "cluster")]
            loaded,
            preserved: sources.overlay.len,
            patch_preserved: sources.overlay.len,
            #[cfg(feature = "cluster")]
            journal_pin: crate::local_publication::JournalPin::new(
                db,
                record.receipt.revision,
                history.revision(),
            ),
            ..Default::default()
        }),
        sources,
        checkpoint_block: Mutex::new(None),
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
    #[cfg(feature = "cluster")]
    journal_pin: Option<crate::local_publication::JournalPin>,
    loaded: HashSet<u64>,
    dirty: BTreeSet<u64>,
    preserved: u64,
    patch_preserved: u64,
}

pub(crate) struct PagedFile {
    #[cfg(feature = "cluster")]
    _retained: Option<Arc<Record>>,
    #[cfg(feature = "cluster")]
    read_pages: Option<Arc<std::collections::BTreeMap<u64, bytes::Bytes>>>,
    inner: Arc<dyn File>,
    db: Database,
    // A replica authenticates and opens its candidate snapshot before installing the tip slot.
    inline_tip: Option<(crate::Receipt, bytes::Bytes)>,
    sources: Sources,
    state: Mutex<PageState>,
    // A checkpoint GET authenticates 16 logical pages. Reuse it for sequential
    // reads even if a subsequent write overlays one of its pages.
    checkpoint_block: Mutex<Option<(u64, bytes::Bytes)>>,
}

/// Private to one fixed-disk checkpoint export. Four inline publications hold
/// at most 256 KiB, even when the image spans many thousands of receipts.
#[derive(Default)]
pub(crate) struct ExportInlineCache {
    entries: std::collections::VecDeque<(crate::Receipt, bytes::Bytes)>,
    #[cfg(test)]
    pub(crate) record_reads: usize,
}

impl ExportInlineCache {
    async fn page(&mut self, db: &Database, source: &SourceRange) -> Result<bytes::Bytes> {
        if let Some((_, bytes)) = self.entries.iter().find(|(r, _)| *r == source.receipt) {
            return source.inline_slice(bytes);
        }
        #[cfg(test)]
        {
            self.record_reads += 1;
        }
        let record = db.record(source.receipt.revision).await?;
        let payload = record
            .as_ref()
            .filter(|r| r.receipt == source.receipt)
            .and_then(Record::inline_payload)
            .ok_or_else(|| Error::Invalid("missing inline checkpoint source".into()))?;
        let page = source.inline_slice(payload)?;
        if self.entries.len() == 4 {
            self.entries.pop_front();
        }
        self.entries.push_back((source.receipt, payload.clone()));
        Ok(page)
    }
}

impl PagedFile {
    fn locked_state(&self) -> std::sync::MutexGuard<'_, PageState> {
        // A cold page read holds this lock while awaiting storage. A contending
        // SQL caller must leave the executor free to drive the storage request.
        self.state.try_lock().unwrap_or_else(|_| {
            if supported() {
                tokio::task::block_in_place(|| self.state.lock().unwrap())
            } else {
                self.state.lock().unwrap()
            }
        })
    }

    pub(crate) fn resident_bytes(&self, len: u64) -> u64 {
        // Inherited pages enter MemoryIO only after hydration. Pages beyond
        // the preserved prefix may all have been written since this file opened.
        // Use the full size when another task holds the range lock during I/O.
        self.state.try_lock().map_or(len, |state| {
            let grown = len.div_ceil(RANGE).saturating_sub(state.preserved / RANGE);
            (state.loaded.len() as u64 + grown).saturating_mul(RANGE)
        })
    }

    async fn source_bytes(&self, index: u64, preserved: u64) -> Result<Option<bytes::Bytes>> {
        let start = index * RANGE;
        if start >= preserved {
            return Ok(None);
        }
        #[cfg(feature = "cluster")]
        if let Some(bytes) = self.read_pages.as_ref().and_then(|p| p.get(&index)) {
            return Ok(Some(bytes.slice(..(preserved - start).min(RANGE) as usize)));
        }
        let extent = self.sources.extent(&self.db, index);
        tokio::pin!(extent);
        let (source, ahead) = match futures_util::poll!(extent.as_mut()) {
            std::task::Poll::Ready(source) => (source?, None),
            std::task::Poll::Pending => tokio::try_join!(extent, self.fetch_ahead(index))?,
        };
        let Some(source) = source else {
            return Ok(None);
        };
        let bytes = if let Some((key, candidate)) = ahead {
            // Only the digest from the authenticated extent can admit these
            // bytes to a client or either cache.
            let bytes = source.verify_bytes(candidate)?;
            if let Some(cache) = &self.db.writer_cache {
                let _ = cache.disk.put(&key, bytes.clone().into()).await;
            }
            self.remember_range(&source, &bytes);
            bytes
        } else {
            self.verified_bytes(index, &source).await?
        };
        let first = source.page_offset(index);
        let visible = source.visible.min(preserved - start) as usize;
        Ok(Some(bytes.slice(first..first + visible)))
    }

    // The first cold bucket read can start fetching an immutable image range
    // while its checksum block is in flight. A warm reader with content-hash
    // cache entries must wait for the digest since another checkpoint can
    // already have supplied identical ciphertext.
    async fn fetch_ahead(
        &self,
        index: u64,
    ) -> Result<Option<(object_store::path::Path, bytes::Bytes)>> {
        let Some(cache) = &self.db.writer_cache else {
            return Ok(None);
        };
        if !self.db.read_only
            || self.db.replica_source.is_some()
            || !self
                .db
                .snapshot_ranges
                .as_ref()
                .is_some_and(|r| r.lock().unwrap().is_empty())
        {
            return Ok(None);
        }
        let Some((receipt, range)) = self.sources.cold_checkpoint_range(index) else {
            return Ok(None);
        };
        let path = self.db.prefix.child("images").child(receipt.id.to_string());
        let key = crate::replica_seed::range_cache_path(&self.db.prefix, receipt, range.start);
        let (image, cached) = tokio::join!(cache.disk.head(&path), cache.disk.head(&key));
        if !matches!(image, Err(object_store::Error::NotFound { .. }))
            || !matches!(cached, Err(object_store::Error::NotFound { .. }))
        {
            // Preserve normal verification and repair for retained disks.
            return Ok(None);
        }
        Ok(Some((key, cache.bucket.get_range(&path, range).await?)))
    }

    fn remember_range(&self, source: &SourceRange, bytes: &bytes::Bytes) {
        let budget = self.db.read_cache_bytes;
        if let Some(cache) = &self.db.snapshot_ranges
            && bytes.len() <= budget
        {
            // A slice of an inline patch can retain the whole journal group.
            let owned = bytes::Bytes::copy_from_slice(bytes);
            cache.lock().unwrap().remember(
                source.hash,
                owned,
                budget,
                (budget / RANGE as usize).max(1),
            );
        }
    }

    async fn verified_bytes(&self, index: u64, source: &SourceRange) -> Result<bytes::Bytes> {
        if let Some(cache) = &self.db.snapshot_ranges {
            // Each snapshot authenticates its own range map first. Only identical
            // encrypted bytes can be shared, even if a page changed location.
            if let Some(bytes) = cache.lock().unwrap().get(&source.hash)
                && source.end.checked_sub(source.offset) == Some(bytes.len() as u64)
            {
                return Ok(bytes);
            }
            let bytes = self.fetch_range(index, source).await?;
            self.remember_range(source, &bytes);
            return Ok(bytes);
        }
        if !source.patch
            && let Some((offset, bytes)) = &*self.checkpoint_block.lock().unwrap()
            && source.offset == *offset
        {
            return Ok(bytes.clone());
        }
        let bytes = self.fetch_range(index, source).await?;
        if !source.patch {
            *self.checkpoint_block.lock().unwrap() = Some((source.offset, bytes.clone()));
        }
        Ok(bytes)
    }

    async fn fetch_range(&self, index: u64, source: &SourceRange) -> Result<bytes::Bytes> {
        if source.inline {
            if let Some((receipt, bytes)) = &self.inline_tip
                && *receipt == source.receipt
            {
                return source.inline_slice(bytes);
            }
            // A recent group can change several different pages. Its records
            // may already be in the SQL cursor even after a newer tip arrives.
            if self.db.snapshot_ranges.is_some() {
                let payload = self
                    .db
                    .read_cache
                    .lock()
                    .unwrap()
                    .records()
                    .find(|record| record.receipt == source.receipt)
                    .and_then(|record| record.inline_payload().cloned());
                if let Some(bytes) = payload {
                    return source.inline_slice(&bytes);
                }
            }
        }
        self.db.read_checkpoint_range(index, source).await
    }

    /// Assemble a bounded dump chunk, including SQLite pages larger than a patch page.
    /// Keep streamed bytes out of MemoryIO.
    pub(crate) async fn export_chunk(
        &self,
        image: &WorkingImage,
        pos: u64,
        limit: usize,
        mut inline: Option<&mut ExportInlineCache>,
    ) -> Result<Vec<u8>> {
        let mut out = Vec::with_capacity(limit);
        while out.len() < limit {
            let offset = pos + out.len() as u64;
            let index = offset / RANGE;
            let remaining = limit - out.len();
            let len = remaining.min((RANGE - offset % RANGE) as usize);
            let (local, preserved, next_dirty) = {
                let state = self.locked_state();
                (
                    state.loaded.contains(&index) || state.dirty.contains(&index),
                    state.preserved,
                    state.dirty.range(index..).next().copied(),
                )
            };
            if local {
                out.extend_from_slice(image.read_chunk(&self.inner, offset, len)?.as_slice());
                continue;
            }
            // Sparse replicas can serve a fully cached dump while the bucket is
            // offline. Only direct storage reads may bypass their cache.
            if self.db.replica_source.is_none()
                && self.db.writer_cache.is_none()
                && offset.is_multiple_of(RANGE)
                && remaining >= RANGE as usize
            {
                let end = (pos + limit as u64).min(preserved) / RANGE;
                let end = next_dirty.map_or(end, |dirty| end.min(dirty));
                if let Some(bytes) = self
                    .export_contiguous(index, end, inline.as_deref_mut())
                    .await?
                {
                    out.extend_from_slice(&bytes);
                    continue;
                }
            }
            let begin = out.len();
            out.resize(begin + len, 0);
            if let Some(bytes) = self.source_bytes(index, preserved).await? {
                let start = (offset % RANGE) as usize;
                if start < bytes.len() {
                    let n = len.min(bytes.len() - start);
                    out[begin..begin + n].copy_from_slice(&bytes[start..start + n]);
                }
            }
        }
        Ok(out)
    }

    // Coalesce adjacent pages from an immutable object. A checkpoint GET can
    // start before the first requested page and end after the last so that each
    // complete 64 KiB block is verifiable even beside a patched or truncated page.
    async fn export_contiguous(
        &self,
        index: u64,
        end: u64,
        inline: Option<&mut ExportInlineCache>,
    ) -> Result<Option<bytes::Bytes>> {
        let mut ranges: Vec<SourceRange> = Vec::new();
        let mut length = 0usize;
        for i in index..end {
            let Some(source) = self.sources.extent(&self.db, i).await? else {
                break;
            };
            if source.visible != RANGE {
                break;
            }
            if source.inline {
                if i == index
                    && let Some(cache) = inline
                {
                    if let Some((tip, payload)) = &self.inline_tip
                        && *tip == source.receipt
                    {
                        return Ok(Some(source.inline_slice(payload)?));
                    }
                    return Ok(Some(cache.page(&self.db, &source).await?));
                }
                break;
            }
            if let Some(last) = ranges.last() {
                if source.receipt != last.receipt || source.patch != last.patch {
                    break;
                }
                if !source.patch && source.offset == last.offset {
                    length += RANGE as usize;
                    continue;
                }
                if source.offset != last.end {
                    break;
                }
            }
            ranges.push(source);
            length += RANGE as usize;
        }
        let Some(first) = ranges.first() else {
            return Ok(None);
        };
        let bytes = if ranges.len() == 1 {
            self.verified_bytes(index, first).await?
        } else {
            let last = ranges.last().unwrap();
            let bytes = self
                .db
                .store
                .get_range(&first.path(&self.db.prefix), first.offset..last.end)
                .await?;
            if bytes.len() as u64 != last.end - first.offset
                || ranges.iter().any(|s| {
                    !s.verifies(
                        &bytes[(s.offset - first.offset) as usize..(s.end - first.offset) as usize],
                    )
                })
            {
                return Err(Error::Invalid(format!(
                    "checkpoint range checksum mismatch at byte {}",
                    index * RANGE
                )));
            }
            bytes
        };
        let start = first.page_offset(index);
        Ok(Some(bytes.slice(start..start + length)))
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
            tokio::task::block_in_place(|| runtime.block_on(self.hydrate_page(state, index)))
                .map_err(|err| core::LimboError::InternalError(err.to_string()))?;
        }
        #[cfg(feature = "cluster")]
        state.release_materialized_pin();
        Ok(())
    }

    async fn hydrate_page(&self, state: &mut PageState, index: u64) -> Result<()> {
        let Some(source) = self.sources.extent(&self.db, index).await? else {
            state.loaded.insert(index);
            return Ok(());
        };
        let bytes = self.verified_bytes(index, &source).await?;
        // Install the inherited siblings of a checkpoint read too. Interleaved
        // B-tree walks then fetch each block once. Private writes, patched pages
        // and tails discarded by a prior truncate retain their own contents.
        let (first, end) = if source.patch {
            (index, state.preserved.min(index * RANGE + source.visible))
        } else {
            (
                source.offset / RANGE,
                source
                    .end
                    .min(state.preserved)
                    .min(self.sources.overlay.preserved),
            )
        };
        for page in first..end.div_ceil(RANGE) {
            if page != index
                && (state.loaded.contains(&page)
                    || state.dirty.contains(&page)
                    || self.sources.overlay.cached_owner(page) != Some(None))
            {
                continue;
            }
            let pos = page * RANGE;
            let from = source.page_offset(page);
            let n = RANGE.min(end - pos) as usize;
            let _completed_memory_write = self.inner.pwrite(
                pos,
                Arc::new(Buffer::new(bytes[from..from + n].to_vec())),
                Completion::new_write(|_| {}),
            )?;
            state.loaded.insert(page);
        }
        Ok(())
    }

    // Cached read engines have no private writes. Read from their pinned range
    // map directly, without holding a file mutex while another page is fetched.
    async fn read_immutable(&self, pos: u64, dst: &mut [u8]) -> Result<usize> {
        let len = self.sources.overlay.len;
        let n = (dst.len() as u64).min(len.saturating_sub(pos)) as usize;
        if let Some(group) = &self.db.verification_group {
            group.observe_read(pos, n);
        }
        let mut copied = 0;
        while copied < n {
            let offset = pos + copied as u64;
            let start = (offset % RANGE) as usize;
            let count = (RANGE as usize - start).min(n - copied);
            let target = &mut dst[copied..copied + count];
            let source = self.source_bytes(offset / RANGE, len).await?;
            let visible = source
                .as_ref()
                .map_or(0, |bytes| bytes.len().saturating_sub(start).min(count));
            if let Some(bytes) = source
                && visible != 0
            {
                target[..visible].copy_from_slice(&bytes[start..start + visible]);
            }
            target[visible..].fill(0);
            copied += count;
        }
        Ok(n)
    }

    // The file remains based on its original immutable image. Start a fresh
    // write set for the next patch. A publication failure discards this image.
    pub(crate) fn finish_patch(&self) -> Result<()> {
        let mut state = self.locked_state();
        state.patch_preserved = self.inner.size()?;
        state.dirty.clear();
        Ok(())
    }

    // A bulk insert into a new database should establish a ranged checkpoint.
    // Bound the inherited bytes a writer may need to fetch to produce it.
    pub(super) fn is_initial_bulk_load(&self) -> Result<bool> {
        let state = self.locked_state();
        let len = self.inner.size()?;
        let dirty_pages = state.dirty.len() as u64;
        Ok(state.patch_preserved <= CHECKPOINT_RANGE
            && dirty_pages > CHECKPOINT_RANGE / RANGE
            && dirty_pages >= len.div_ceil(RANGE).div_ceil(2))
    }

    pub(crate) fn patch(
        &self,
        parent: crate::Receipt,
        io: &dyn IO,
    ) -> Result<(Patch, Vec<u8>, Vec<u8>)> {
        let state = self.locked_state();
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
                inline: None,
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
        if self.db.snapshot_ranges.is_some() {
            use futures_util::FutureExt;
            let result = {
                let mut read =
                    std::pin::pin!(self.read_immutable(pos, c.as_read().buf().as_mut_slice()));
                match read.as_mut().now_or_never() {
                    Some(result) => result,
                    None if supported() => tokio::task::block_in_place(|| {
                        tokio::runtime::Handle::current().block_on(read)
                    }),
                    None => {
                        return Err(core::LimboError::InternalError(
                            "paged reads require a multithreaded Tokio runtime".into(),
                        ));
                    }
                }
            };
            let n = result.map_err(|e| core::LimboError::InternalError(e.to_string()))?;
            c.complete(n as i32);
            return Ok(c);
        }
        let mut state = self.locked_state();
        self.hydrate(
            &mut state,
            pos,
            pos.saturating_add(c.as_read().buf().len() as u64),
        )?;
        // The completion callback decrypts the page synchronously. Once the
        // immutable image is hydrated, other readers can decrypt in parallel.
        if self.db.is_read_only() {
            drop(state);
        }
        self.inner.pread(pos, c)
    }
    fn pwrite(&self, pos: u64, buf: Arc<Buffer>, c: Completion) -> core::Result<Completion> {
        if self.db.snapshot_ranges.is_some() {
            return Err(core::LimboError::ReadOnly);
        }
        let mut state = self.locked_state();
        let end = pos.saturating_add(buf.len() as u64);
        self.hydrate(&mut state, pos, end)?;
        state.dirty.extend(pos / RANGE..end.div_ceil(RANGE));
        self.inner.pwrite(pos, buf, c)
    }
    fn truncate(&self, len: u64, c: Completion) -> core::Result<Completion> {
        if self.db.snapshot_ranges.is_some() {
            return Err(core::LimboError::ReadOnly);
        }
        let mut state = self.locked_state();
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
            #[cfg(feature = "cluster")]
            state.release_materialized_pin();
        }
        self.inner.truncate(len, c)
    }
}

#[cfg(feature = "cluster")]
impl PageState {
    fn release_materialized_pin(&mut self) {
        // hydrate_page only inserts inherited pages. truncate also clips this
        // set, so the count covers the entire preserved prefix.
        if self.loaded.len() as u64 == self.preserved.div_ceil(RANGE) {
            self.journal_pin.take();
        }
    }
}
