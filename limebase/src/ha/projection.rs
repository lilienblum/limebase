//! Checkpoint a committed Raft prefix without touching the serving engine.
//! Each private checkpoint gets a sparse, disposable overlay on the shared
//! immutable base. The next interval can reuse the base and append to its log.
use super::*;
use crate::native_archive::{
    incremental::{GROUP, PAGE},
    verify_boundary,
};
use std::{
    collections::BTreeSet,
    fs::File,
    io::{self, Read, Seek, SeekFrom, Write},
    sync::Mutex,
};
use turso::{
    core::{
        self, Buffer, Completion, File as EngineFile, IO, OpenFlags, PlatformIO,
        io::{
            Clock, FileSyncType,
            clock::{MonotonicInstant, WallClockInstant},
        },
    },
    local,
};

pub(crate) struct Image {
    base: File,
    shared: Arc<tempfile::TempDir>,
    base_len: u64,
    changes: File,
    touched: BTreeSet<usize>,
    pub(super) view: Option<service::View>,
    pub(crate) len: u64,
    pub(crate) hashes: Vec<[u8; 32]>,
}

impl Image {
    pub(crate) fn open(dir: Arc<tempfile::TempDir>) -> Result<Self> {
        let base = File::open(dir.path().join("main.db"))?;
        let len = base.metadata()?.len();
        ensure!(
            len > 0 && len.is_multiple_of(PAGE as u64),
            "invalid Raft database image"
        );
        Ok(Self {
            base,
            base_len: len,
            changes: tempfile::tempfile_in(dir.path())?,
            shared: dir,
            touched: BTreeSet::new(),
            view: None,
            len,
            hashes: vec![],
        })
    }

    pub(crate) fn dirty_groups(&self, old: &Self) -> Option<BTreeSet<usize>> {
        if !Arc::ptr_eq(&self.shared, &old.shared) || self.base_len != old.base_len {
            return None;
        }
        Some(
            self.touched
                .union(&old.touched)
                .map(|i| i / GROUP)
                .collect(),
        )
    }

    pub(crate) fn page(&mut self, i: usize) -> io::Result<[u8; PAGE]> {
        let pos = i as u64 * PAGE as u64;
        let mut b = [0; PAGE];
        let src = if self.touched.contains(&i) {
            &mut self.changes
        } else if pos < self.base_len {
            &mut self.base
        } else {
            return Ok(b);
        };
        src.seek(SeekFrom::Start(pos))?;
        src.read_exact(&mut b)?;
        Ok(b)
    }

    pub(crate) fn raw_digest(&mut self) -> Result<[u8; 32]> {
        use sha2::{Digest, Sha256};
        ensure!(
            self.touched.is_empty(),
            "projected point cannot be a full base"
        );
        self.base.rewind()?;
        let mut h = Sha256::new();
        let mut buf = vec![0; 128 * 1024];
        loop {
            let n = self.base.read(&mut buf)?;
            if n == 0 {
                break;
            }
            h.update(&buf[..n]);
        }
        Ok(h.finalize().into())
    }

    pub(super) fn full(&mut self, mut out: File) -> Result<()> {
        ensure!(
            self.touched.is_empty() && self.base_len == self.len,
            "expected an independent Raft image"
        );
        self.base.rewind()?;
        ensure!(
            io::copy(&mut self.base, &mut out)? == self.len,
            "truncated full image"
        );
        Ok(())
    }

    fn read(&mut self, mut pos: u64, out: &mut [u8]) -> io::Result<usize> {
        let len = self.len.saturating_sub(pos).min(out.len() as u64) as usize;
        let mut dest = &mut out[..len];
        while !dest.is_empty() {
            let offset = (pos % PAGE as u64) as usize;
            let n = dest.len().min(PAGE - offset);
            let b = self.page((pos / PAGE as u64) as usize)?;
            dest[..n].copy_from_slice(&b[offset..offset + n]);
            dest = &mut dest[n..];
            pos += n as u64;
        }
        Ok(len)
    }

    fn write(&mut self, mut pos: u64, mut data: &[u8]) -> io::Result<()> {
        while !data.is_empty() {
            let i = (pos / PAGE as u64) as usize;
            let offset = (pos % PAGE as u64) as usize;
            let n = data.len().min(PAGE - offset);
            let mut page = if n == PAGE { [0; PAGE] } else { self.page(i)? };
            page[offset..offset + n].copy_from_slice(&data[..n]);
            self.changes.seek(SeekFrom::Start(pos - offset as u64))?;
            self.changes.write_all(&page)?;
            self.touched.insert(i);
            pos += n as u64;
            data = &data[n..];
        }
        self.len = self.len.max(pos);
        Ok(())
    }
}

struct Overlay(Mutex<Image>);
fn error(e: io::Error) -> core::LimboError {
    core::CompletionError::IOError(e.kind(), "private interval checkpoint").into()
}
impl EngineFile for Overlay {
    fn lock_file(&self, _: bool) -> core::Result<()> {
        Ok(())
    }
    fn unlock_file(&self) -> core::Result<()> {
        Ok(())
    }
    fn size(&self) -> core::Result<u64> {
        Ok(self.0.lock().unwrap().len)
    }
    fn sync(&self, c: Completion, _: FileSyncType) -> core::Result<Completion> {
        c.complete(0);
        Ok(c)
    }
    fn pread(&self, pos: u64, c: Completion) -> core::Result<Completion> {
        let n = self
            .0
            .lock()
            .unwrap()
            .read(pos, c.as_read().buf().as_mut_slice())
            .map_err(error)?;
        c.complete(n as i32);
        Ok(c)
    }
    fn pwrite(&self, pos: u64, b: Arc<Buffer>, c: Completion) -> core::Result<Completion> {
        self.0
            .lock()
            .unwrap()
            .write(pos, b.as_slice())
            .map_err(error)?;
        c.complete(b.len() as i32);
        Ok(c)
    }
    fn truncate(&self, n: u64, c: Completion) -> core::Result<Completion> {
        if !n.is_multiple_of(PAGE as u64) {
            return Err(error(io::ErrorKind::InvalidInput.into()));
        }
        {
            let mut x = self.0.lock().unwrap();
            x.base_len = x.base_len.min(n);
            x.touched.retain(|i| (*i as u64) * (PAGE as u64) < n);
            x.len = n;
        }
        c.complete(0);
        Ok(c)
    }
}

struct PrivateIo {
    name: String,
    overlay: Arc<Overlay>,
    real: PlatformIO,
}
impl Clock for PrivateIo {
    fn current_time_monotonic(&self) -> MonotonicInstant {
        self.real.current_time_monotonic()
    }
    fn current_time_wall_clock(&self) -> WallClockInstant {
        self.real.current_time_wall_clock()
    }
}
impl IO for PrivateIo {
    fn open_file(
        &self,
        path: &str,
        flags: OpenFlags,
        direct: bool,
    ) -> core::Result<Arc<dyn EngineFile>> {
        if path == self.name {
            Ok(self.overlay.clone())
        } else {
            self.real.open_file(path, flags, direct)
        }
    }
    fn remove_file(&self, path: &str) -> core::Result<()> {
        self.real.remove_file(path)
    }
    fn supports_shared_wal_coordination(&self) -> bool {
        self.real.supports_shared_wal_coordination()
    }
}

pub(super) async fn project(
    journal: Journal,
    scratch: PathBuf,
    name: String,
    index: u64,
    cache: Option<service::View>,
    key: [u8; 32],
) -> Result<(Image, MvccLogCursor)> {
    let (mut image, m, work) = tokio::task::spawn_blocking(move || {
        let (dir, record) = journal.materialize_at(&name, &scratch, cache, index)?;
        let (at, m) = record.context("committed backup point unavailable")?;
        ensure!(at == index, "backup point was trimmed");
        let image = Image::open(dir.clone())?;
        let work = tempfile::tempdir_in(scratch)?;
        if m.after.is_some() {
            std::fs::copy(
                dir.path().join("main.db-log"),
                work.path().join("main.db-log"),
            )?;
        }
        anyhow::Ok((image, m, work))
    })
    .await??;
    let expected = m.cursor()?;
    image.view = Some(service::View {
        dir: image.shared.clone(),
        index,
        cursor: expected.clone(),
        owner: m.owner,
        checked_through: index,
    });
    if m.after.is_none() {
        return Ok((image, expected));
    }
    let path = work.path().join("main.db");
    let name = path.to_str().context("private checkpoint path")?.to_owned();
    let overlay = Arc::new(Overlay(Mutex::new(image)));
    let io = Arc::new(PrivateIo {
        name: name.clone(),
        overlay: overlay.clone(),
        real: PlatformIO::new()?,
    });
    let db = local::open_for_replication(
        turso::Builder::new_local(&name)
            .experimental_encryption(true)
            .with_encryption(turso::EncryptionOpts {
                cipher: "aes256gcm".into(),
                hexkey: hex::encode(key),
            })
            .with_io_impl(io),
    )
    .await?;
    let cursor = tokio::task::spawn_blocking(move || {
        let c = local::connect(&db)?;
        c.execute("PRAGMA mvcc_checkpoint_threshold=-1")?;
        verify_boundary(&db.connect()?, m.receipt, expected)?;
        c.execute("PRAGMA wal_checkpoint(TRUNCATE)")?;
        let cursor = c.with_mvcc_replication_snapshot(|c| Ok(c.clone()))?;
        verify_boundary(&db.connect()?, m.receipt, cursor.clone())?;
        anyhow::Ok(cursor)
    })
    .await??;
    let image = Arc::try_unwrap(overlay)
        .map_err(|_| anyhow::anyhow!("private checkpoint still open"))?
        .0
        .into_inner()
        .unwrap();
    ensure!(
        !image.touched.is_empty(),
        "private checkpoint missed main file writes"
    );
    Ok((image, cursor))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn private_overlay_handles_cross_page_writes_and_truncation() -> Result<()> {
        let dir = Arc::new(tempfile::tempdir()?);
        let path = dir.path().join("main.db");
        std::fs::write(&path, vec![7; PAGE * 3])?;
        let mut a = Image::open(dir.clone())?;
        let mut b = Image::open(dir)?;
        a.write(PAGE as u64 - 2, &[1, 2, 3, 4])?;
        let mut buf = [0; 6];
        assert_eq!(a.read(PAGE as u64 - 3, &mut buf)?, 6);
        assert_eq!(buf, [7, 1, 2, 3, 4, 7]);
        assert_eq!(b.page(1)?, [7; PAGE]);
        assert_eq!(a.dirty_groups(&b), Some(BTreeSet::from([0])));
        let file = Overlay(Mutex::new(a));
        drop(file.truncate(PAGE as u64, Completion::new_trunc(|_| {}))?);
        let mut a = file.0.into_inner().unwrap();
        a.write(PAGE as u64 + 3, &[9])?;
        assert_eq!(&a.page(1)?[..4], &[0, 0, 0, 9]);
        assert_eq!(std::fs::read(path)?, vec![7; PAGE * 3]);
        Ok(())
    }
}
