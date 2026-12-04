//! Import and export database files in Turso's private memory I/O.
//! Turso owns the WAL, checkpointing and encryption on this same backend.

use std::io::ErrorKind;
use std::sync::Arc;

use turso::core::{Buffer, Completion, CompletionError, File, IO, MemoryIO, OpenFlags};

use crate::{Error, Result};

const CHUNK: usize = 1024 * 1024;

pub(super) struct CommitPayload {
    pub bytes: Vec<u8>,
    pub patch: Option<(crate::patch::Patch, Vec<u8>)>,
}

#[derive(Clone)]
pub(crate) struct WorkingImage {
    pub io: Arc<dyn IO>,
    pub paged: bool,
    #[cfg(not(target_arch = "wasm32"))]
    pub patch_file: Option<Arc<crate::paged::PagedFile>>,
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) native_main: bool,
    pub(crate) file: Arc<dyn File>,
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) wal_name: String,
}

impl WorkingImage {
    pub fn new(name: &str) -> Result<Self> {
        let io = Arc::new(MemoryIO::new());
        let file = io.open_file(name, OpenFlags::Create, false)?;
        Ok(Self {
            paged: false,
            #[cfg(not(target_arch = "wasm32"))]
            patch_file: None,
            #[cfg(not(target_arch = "wasm32"))]
            native_main: false,
            io,
            file,
            #[cfg(not(target_arch = "wasm32"))]
            wal_name: format!("{name}-wal"),
        })
    }

    pub fn load(&self, bytes: &[u8]) -> Result<()> {
        let mut offset = 0;
        for chunk in bytes.chunks(CHUNK) {
            let buffer = Arc::new(Buffer::new(chunk.to_vec()));
            let written = self
                .file
                .pwrite(offset, buffer, Completion::new_write(|_| {}))?;
            self.io.wait_for_completion(written)?;
            offset += chunk.len() as u64;
            if self.file.size()? != offset {
                return Err(Error::Invalid("incomplete image import".into()));
            }
        }
        Ok(())
    }

    pub fn resize(&self, len: u64) -> Result<()> {
        if len < self.file.size()? && !len.is_multiple_of(crate::patch::RANGE) {
            self.write_range(
                len,
                &vec![0; (crate::patch::RANGE - len % crate::patch::RANGE) as usize],
            )?;
        }
        self.io
            .wait_for_completion(self.file.truncate(len, Completion::new_trunc(|_| {}))?)?;
        Ok(())
    }

    pub fn write_range(&self, offset: u64, bytes: &[u8]) -> Result<()> {
        self.io.wait_for_completion(self.file.pwrite(
            offset,
            Arc::new(Buffer::new(bytes.to_vec())),
            Completion::new_write(|_| {}),
        )?)?;
        Ok(())
    }

    pub fn apply_patch(&self, patch: &crate::patch::Patch, bytes: &[u8]) -> Result<()> {
        use crate::patch::RANGE;
        if patch.indices.len().checked_mul(RANGE as usize) != Some(bytes.len())
            || patch.preserved > self.file.size()?
        {
            return Err(Error::Invalid("invalid checkpoint patch payload".into()));
        }
        self.resize(patch.preserved)?;
        self.resize(patch.len)?;
        let (chunks, _) = bytes.as_chunks::<{ RANGE as usize }>();
        for (&index, chunk) in patch.indices.iter().zip(chunks) {
            let offset = index * RANGE;
            let len = RANGE.min(patch.len - offset) as usize;
            self.write_range(offset, &chunk[..len])?;
        }
        Ok(())
    }

    pub(super) fn commit_payload(&self, _parent: Option<crate::Receipt>) -> Result<CommitPayload> {
        #[cfg(not(target_arch = "wasm32"))]
        if let (Some(file), Some(parent)) = (&self.patch_file, _parent)
            && !file.is_initial_bulk_load()?
        {
            let (patch, bytes, hashes) = file.patch(parent, self.io.as_ref())?;
            return Ok(CommitPayload {
                bytes,
                patch: Some((patch, hashes)),
            });
        }
        Ok(CommitPayload {
            bytes: self.bytes()?,
            patch: None,
        })
    }

    pub(crate) fn resident_bytes(&self) -> Result<u64> {
        #[cfg(not(target_arch = "wasm32"))]
        if self.native_main {
            // The database pages are in an unlinked copy-on-write file. The
            // writer separately budgets its memory-backed WAL, log and output.
            return Ok(0);
        }
        let len = self.file.size()?;
        #[cfg(not(target_arch = "wasm32"))]
        if let Some(file) = &self.patch_file {
            return Ok(file.resident_bytes(len));
        }
        Ok(len)
    }

    pub fn bytes(&self) -> Result<Vec<u8>> {
        self.read_range(&self.file, 0, self.file.size()?)
    }

    pub(crate) fn read_range(&self, file: &Arc<dyn File>, start: u64, len: u64) -> Result<Vec<u8>> {
        let size = usize::try_from(len)
            .map_err(|_| Error::Invalid("image exceeds the address space".into()))?;
        let mut image = Vec::new();
        image
            .try_reserve_exact(size)
            .map_err(std::io::Error::other)?;
        while image.len() < size {
            let len = CHUNK.min(size - image.len());
            let buffer = self.read_chunk(file, start + image.len() as u64, len)?;
            image.extend_from_slice(buffer.as_slice());
        }
        Ok(image)
    }

    pub(crate) fn read_chunk(
        &self,
        file: &Arc<dyn File>,
        offset: u64,
        len: usize,
    ) -> Result<Arc<Buffer>> {
        let buffer = Arc::new(Buffer::new_temporary(len));
        let read = Completion::new_read(buffer.clone(), move |res| match res {
            Ok((_, n)) if n == len as i32 => None,
            Ok(_) => Some(CompletionError::IOError(
                ErrorKind::UnexpectedEof,
                "image export",
            )),
            Err(err) => Some(err),
        });
        self.io.wait_for_completion(file.pread(offset, read)?)?;
        Ok(buffer)
    }
}
