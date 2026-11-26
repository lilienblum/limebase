//! Import and export the database and WAL files in Turso's private memory I/O.
//! Turso owns the WAL, checkpointing and encryption on this same backend.

use std::io::ErrorKind;
use std::sync::Arc;

use turso::core::{Buffer, Completion, CompletionError, File, IO, MemoryIO, OpenFlags};

use crate::{Error, Result};

const CHUNK: usize = 1024 * 1024;

pub(crate) struct WorkingImage {
    pub io: Arc<dyn IO>,
    pub paged: bool,
    pub(crate) file: Arc<dyn File>,
    pub(crate) wal_name: String,
}

impl WorkingImage {
    pub fn new(name: &str) -> Result<Self> {
        let io = Arc::new(MemoryIO::new());
        let file = io.open_file(name, OpenFlags::Create, false)?;
        Ok(Self {
            paged: false,
            io,
            file,
            wal_name: format!("{name}-wal"),
        })
    }

    pub fn load(&self, bytes: &[u8]) -> Result<()> {
        self.load_file(&self.file, bytes)
    }

    pub fn load_wal(&self, bytes: &[u8]) -> Result<()> {
        let wal = self
            .io
            .open_file(&self.wal_name, OpenFlags::Create, false)?;
        self.load_file(&wal, bytes)
    }

    fn load_file(&self, file: &Arc<dyn File>, bytes: &[u8]) -> Result<()> {
        let mut offset = 0;
        for chunk in bytes.chunks(CHUNK) {
            let buffer = Arc::new(Buffer::new(chunk.to_vec()));
            let written = file.pwrite(offset, buffer, Completion::new_write(|_| {}))?;
            self.io.wait_for_completion(written)?;
            offset += chunk.len() as u64;
            if file.size()? != offset {
                return Err(Error::Invalid("incomplete image import".into()));
            }
        }
        Ok(())
    }

    pub fn bytes(&self) -> Result<Vec<u8>> {
        self.read_file(&self.file)
    }

    pub fn wal_bytes(&self) -> Result<Vec<u8>> {
        let wal = self
            .io
            .open_file(&self.wal_name, OpenFlags::Create, false)?;
        self.read_file(&wal)
    }

    fn read_file(&self, file: &Arc<dyn File>) -> Result<Vec<u8>> {
        let size = usize::try_from(file.size()?)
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
                .wait_for_completion(file.pread(image.len() as u64, read)?)?;
            image.extend_from_slice(buffer.as_slice());
        }
        Ok(image)
    }
}
