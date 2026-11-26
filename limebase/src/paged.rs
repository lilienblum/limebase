//! Verified range reads for immutable encrypted checkpoints. WAL files stay private.
use std::collections::HashSet;
use std::sync::{Arc, Mutex};

use base64::prelude::{BASE64_STANDARD, Engine as _};
use core::io::{
    Clock, FileId, FileSyncType,
    clock::{MonotonicInstant, WallClockInstant},
};
use hmac::{Hmac, Mac};
use object_store::{ObjectStore, path::Path};
use sha2::{Digest, Sha256};
use turso::core::{self, Buffer, Completion, File, IO, MemoryIO, OpenFlags};

use crate::{Database, Error, Record, Result, image::WorkingImage, storage::RangeMap};

const RANGE: u64 = 64 * 1024;

fn signer(db: &Database, record: &Record, len: u64, hashes: &[u8]) -> Hmac<Sha256> {
    let mut mac = Hmac::new_from_slice(&db.key).expect("32-byte key");
    mac.update(b"limebase/checkpoint-ranges/v1\0");
    mac.update(&record.sha256);
    mac.update(&len.to_be_bytes());
    mac.update(hashes);
    mac
}

pub fn manifest(db: &Database, record: &Record, bytes: &[u8]) -> Option<RangeMap> {
    let len = bytes.len() as u64;
    if len <= RANGE {
        return None;
    }
    let hashes: Vec<u8> = bytes
        .chunks(RANGE as usize)
        .flat_map(Sha256::digest)
        .collect();
    let mac = signer(db, record, len, &hashes).finalize().into_bytes();
    Some(RangeMap {
        len,
        hashes: BASE64_STANDARD.encode(hashes),
        mac: BASE64_STANDARD.encode(mac),
    })
}

pub fn supported() -> bool {
    tokio::runtime::Handle::try_current()
        .is_ok_and(|rt| rt.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread)
}

pub fn open(name: &str, db: &Database, record: &Record, map: &RangeMap) -> Result<WorkingImage> {
    let invalid = || Error::Invalid("invalid checkpoint range map".into());
    let hashes = BASE64_STANDARD.decode(&map.hashes).map_err(|_| invalid())?;
    let mac = BASE64_STANDARD.decode(&map.mac).map_err(|_| invalid())?;
    if hashes.len() as u64 != map.len.div_ceil(RANGE) * 32 {
        return Err(invalid());
    }
    signer(db, record, map.len, &hashes)
        .verify_slice(&mac)
        .map_err(|_| invalid())?;
    let memory = MemoryIO::new();
    let inner = memory.open_file(name, OpenFlags::Create, false)?;
    memory.wait_for_completion(inner.truncate(map.len, Completion::new_trunc(|_| {}))?)?;
    let file = Arc::new(PagedFile {
        inner,
        store: db.store.clone(),
        path: record.path(&db.prefix),
        len: map.len,
        hashes,
        loaded: Mutex::new(HashSet::new()),
    });
    Ok(WorkingImage {
        io: Arc::new(PagedIo {
            name: name.to_owned(),
            file: file.clone(),
            memory,
        }),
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

struct PagedFile {
    inner: Arc<dyn File>,
    store: Arc<dyn ObjectStore>,
    path: Path,
    len: u64,
    hashes: Vec<u8>,
    loaded: Mutex<HashSet<u64>>,
}

impl PagedFile {
    fn hydrate(&self, pos: u64, end: u64) -> core::Result<()> {
        let mut loaded = self.loaded.lock().unwrap();
        if loaded.len() == self.hashes.len() / 32 {
            return Ok(());
        }
        for index in pos / RANGE..end.min(self.len).div_ceil(RANGE) {
            if loaded.contains(&index) {
                continue;
            }
            let start = index * RANGE;
            let end = start.saturating_add(RANGE).min(self.len);
            let runtime = tokio::runtime::Handle::try_current()
                .map_err(|err| core::LimboError::InternalError(err.to_string()))?;
            if runtime.runtime_flavor() != tokio::runtime::RuntimeFlavor::MultiThread {
                return Err(core::LimboError::InternalError(
                    "paged reads require a multithreaded Tokio runtime".into(),
                ));
            }
            // Turso can request a page synchronously during open. Let Tokio move
            // other tasks (including the HTTP connection driver) to another worker.
            let bytes = tokio::task::block_in_place(|| {
                runtime.block_on(self.store.get_range(&self.path, start..end))
            })
            .map_err(|err| core::LimboError::InternalError(err.to_string()))?;
            let offset = index as usize * 32;
            if bytes.len() as u64 != end - start
                || Sha256::digest(&bytes)[..] != self.hashes[offset..offset + 32]
            {
                return Err(core::LimboError::InternalError(
                    "checkpoint range checksum mismatch".into(),
                ));
            }
            let _completed_memory_write = self.inner.pwrite(
                start,
                Arc::new(Buffer::new(bytes.to_vec())),
                Completion::new_write(|_| {}),
            )?;
            loaded.insert(index);
        }
        Ok(())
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
        self.hydrate(pos, pos.saturating_add(c.as_read().buf().len() as u64))?;
        self.inner.pread(pos, c)
    }
    fn pwrite(&self, pos: u64, buf: Arc<Buffer>, c: Completion) -> core::Result<Completion> {
        self.hydrate(pos, pos.saturating_add(buf.len() as u64))?;
        self.inner.pwrite(pos, buf, c)
    }
    fn truncate(&self, len: u64, c: Completion) -> core::Result<Completion> {
        self.hydrate(0, self.len)?;
        self.inner.truncate(len, c)
    }
}
