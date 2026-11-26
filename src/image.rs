//! Import and export one encrypted database file in Turso's private memory I/O.
//! Turso owns the WAL, checkpointing and encryption on this same backend.

use std::io::ErrorKind;
use std::sync::Arc;

use turso::core::{Buffer, Completion, CompletionError, File, IO, MemoryIO, OpenFlags};

use crate::{Error, Result};

const CHUNK: usize = 1024 * 1024;

pub(crate) struct WorkingImage {
    pub io: Arc<MemoryIO>,
    file: Arc<dyn File>,
}

impl WorkingImage {
    pub fn new(name: &str) -> Result<Self> {
        let io = Arc::new(MemoryIO::new());
        let file = io.open_file(name, OpenFlags::Create, false)?;
        Ok(Self { io, file })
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

    pub fn bytes(&self) -> Result<Vec<u8>> {
        let size = usize::try_from(self.file.size()?)
            .map_err(|_| Error::Invalid("image exceeds the address space".into()))?;
        let mut image = Vec::new();
        image
            .try_reserve_exact(size)
            .map_err(std::io::Error::other)?;
        while image.len() < size {
            let len = CHUNK.min(size - image.len());
            let buffer = Arc::new(Buffer::new_temporary(len));
            let read = Completion::new_read(buffer.clone(), move |res| match res {
                Ok((_, n)) if n == len as i32 => None,
                Ok(_) => Some(CompletionError::IOError(
                    ErrorKind::UnexpectedEof,
                    "image export",
                )),
                Err(err) => Some(err),
            });
            self.io
                .wait_for_completion(self.file.pread(image.len() as u64, read)?)?;
            image.extend_from_slice(buffer.as_slice());
        }
        Ok(image)
    }
}
