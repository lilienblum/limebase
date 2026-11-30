//! A segment covers 256 possible publication start revisions. Every frame
//! contains one immutable publication. The file lock orders independent
//! processes. A durable watermark separates published frames from any bytes
//! left by a torn append, even when the filesystem reports their full length.

use super::{LocalObject, ObjectPath};
use crate::PublicationProgress;
use bytes::Bytes;
use sha2::{Digest, Sha256};
use std::{
    collections::VecDeque,
    fs::File,
    io::{self, Read, Seek, SeekFrom, Write},
    path::PathBuf,
    sync::{Arc, Mutex},
};

mod retired;
#[cfg(feature = "cluster")]
pub(crate) use retired::JournalPin;

pub(crate) const REVISIONS: u64 = 256;
// Magic, start revision, byte length, payload digest, digest of preceding fields.
const HEADER: usize = 4 + 8 + 8 + 32 + 32;
const MAGIC: &[u8; 4] = b"LBJ1";

// Keep the old watermark and the last committed frame outside each write.
const SECTOR: u64 = 4096;
const DATA: u64 = 4 * SECTOR;

// A surviving watermark must imply that its frame and file extent survived.
// Apple's fcntl(2) orders those writes before the watermark. Segment::confirm
// still performs a full device flush before any acknowledgment.
fn sync_before_watermark(file: &File) -> io::Result<()> {
    #[cfg(target_vendor = "apple")]
    loop {
        use std::os::fd::AsRawFd;
        // SAFETY: file owns the descriptor throughout the call; this command
        // takes no pointer argument.
        if unsafe { libc::fcntl(file.as_raw_fd(), libc::F_BARRIERFSYNC, 0) } != -1 {
            return Ok(());
        }
        let error = io::Error::last_os_error();
        match error.raw_os_error() {
            Some(libc::EINTR) => continue,
            Some(libc::ENOTTY | libc::ENOTSUP | libc::EINVAL) => break,
            _ => return Err(error),
        }
    }
    file.sync_all()
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct Watermark {
    generation: u64,
    end: u64,
}

impl Watermark {
    const EMPTY: Self = Self {
        generation: 0,
        end: DATA,
    };

    fn bytes(self, start: u64) -> [u8; 60] {
        let mut mark = [0u8; 60];
        mark[..4].copy_from_slice(b"LBW1");
        mark[4..12].copy_from_slice(&start.to_be_bytes());
        mark[12..20].copy_from_slice(&self.generation.to_be_bytes());
        mark[20..28].copy_from_slice(&self.end.to_be_bytes());
        let digest = Sha256::digest(&mark[..28]);
        mark[28..].copy_from_slice(&digest);
        mark
    }

    fn write(self, file: &mut File, start: u64) -> io::Result<()> {
        let mark = self.bytes(start);
        for sector in [self.generation % 2, self.generation % 2 + 2] {
            file.seek(SeekFrom::Start(sector * SECTOR))?;
            file.write_all(&mark)?;
        }
        Ok(())
    }

    // Generations alternate between the two sector pairs. A crash between
    // copy writes can leave the new generation paired with an older, valid one.
    fn read(file: &mut File, start: u64) -> io::Result<(Self, Option<u64>)> {
        let mut copies = [None; 4];
        for (sector, copy) in copies.iter_mut().enumerate() {
            file.seek(SeekFrom::Start(sector as u64 * SECTOR))?;
            let mut mark = [0u8; 60];
            file.read_exact(&mut mark)?;
            if &mark[..4] != b"LBW1" || Sha256::digest(&mark[..28])[..] != mark[28..] {
                continue;
            }
            let generation = u64::from_be_bytes(mark[12..20].try_into().unwrap());
            let end = u64::from_be_bytes(mark[20..28].try_into().unwrap());
            // A misdirected sector can carry a valid checksum for another
            // segment or parity. It cannot vouch for this watermark copy.
            if mark[4..12] != start.to_be_bytes() || generation % 2 != sector as u64 % 2 {
                continue;
            }
            if generation > REVISIONS
                || end < DATA
                || !end.is_multiple_of(SECTOR)
                || (generation == 0) != (end == DATA)
            {
                return Err(invalid("invalid local publication watermark"));
            }
            *copy = Some(Self { generation, end });
        }
        for parity in 0..2 {
            if let (Some(a), Some(b)) = (copies[parity], copies[parity + 2])
                && a.generation == b.generation
                && a.end != b.end
            {
                return Err(invalid("disagreeing local publication watermarks"));
            }
        }
        let latest = copies
            .into_iter()
            .flatten()
            .max_by_key(|mark| mark.generation)
            .ok_or_else(|| invalid("missing local publication watermark"))?;
        let parity = latest.generation % 2;
        let repair = [parity, parity + 2]
            .into_iter()
            .find(|&sector| copies[sector as usize] != Some(latest));
        Ok((latest, repair))
    }
}

fn segment_start(revision: u64) -> u64 {
    revision - (revision - 1) % REVISIONS
}

pub(super) fn segment_name(revision: u64) -> String {
    format!("{:020}.log", segment_start(revision))
}

fn number(prefix: &ObjectPath, key: &ObjectPath, suffix: &str) -> Option<u64> {
    let mut parts = key.prefix_match(prefix)?;
    if parts.next()?.as_ref() != "commits" {
        return None;
    }
    let name = parts.next()?;
    let digits = name.as_ref().strip_suffix(suffix)?;
    if parts.next().is_some() || digits.len() != 20 || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    digits.parse::<u64>().ok().filter(|&revision| revision != 0)
}

pub(crate) fn slot_revision(prefix: &ObjectPath, key: &ObjectPath) -> Option<u64> {
    number(prefix, key, "")
}

pub(super) fn segment_revision(prefix: &ObjectPath, key: &ObjectPath) -> Option<u64> {
    number(prefix, key, ".log").filter(|revision| *revision == segment_start(*revision))
}

#[cfg(feature = "cluster")]
impl crate::Database {
    /// Inspect physical filenames only. A gap triggers a logical check because
    /// a segment can be preallocated before it contains any durable frames.
    pub(crate) async fn journal_may_have_gap(&self) -> crate::Result<bool> {
        use futures_util::TryStreamExt;
        use object_store::ObjectStore;

        let Some(disk) = &self.local_store else {
            return Ok(false);
        };
        let mut segments = disk.list(Some(&self.prefix.child("commits")));
        let mut count = 0;
        let mut extent = 0;
        while let Some(entry) = segments.try_next().await? {
            if let Some(start) = segment_revision(&self.prefix, &entry.location) {
                count += 1;
                extent = extent.max(1 + (start - 1) / REVISIONS);
            }
        }
        Ok(count < extent)
    }
}

fn invalid(reason: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, reason)
}

#[derive(Default)]
pub(crate) struct JournalIndex {
    segments: VecDeque<(PathBuf, Arc<Mutex<Segment>>)>,
    last_attempted_start: u64,
    pub(super) preparing: bool,
    retired_key: [u8; 32],
}

impl JournalIndex {
    pub(crate) fn set_key(&mut self, db: &crate::Database) {
        self.retired_key
            .copy_from_slice(&crate::archive_reader::signature(
                db,
                b"retired-journal",
                &[],
            ));
    }
    fn segment(progress: &PublicationProgress, path: &std::path::Path) -> Arc<Mutex<Segment>> {
        let mut index = progress.journal.lock().unwrap();
        if let Some((_, segment)) = index.segments.iter().find(|(p, _)| p == path) {
            return segment.clone();
        }
        if index.segments.len() == 4 {
            index.segments.pop_front();
        }
        let segment = Arc::default();
        index
            .segments
            .push_back((path.to_owned(), Arc::clone(&segment)));
        segment
    }
}

pub(super) struct Segment {
    pub(super) frames: Vec<Frame>,
    end: u64,
    durable: Option<u64>,
    receipts: Vec<uuid::Uuid>,
}

impl Default for Segment {
    fn default() -> Self {
        Self {
            frames: Vec::new(),
            end: DATA,
            durable: None,
            receipts: Vec::new(),
        }
    }
}

#[derive(Clone, Copy)]
pub(super) struct Frame {
    pub(super) revision: u64,
    pub(super) len: u64,
    pub(super) digest: [u8; 32],
    location: FrameLocation,
}

#[derive(Clone, Copy)]
enum FrameLocation {
    File(u64),
    ArchiveThrough(u64),
}

impl Frame {
    fn read(&self, file: &mut File) -> io::Result<Bytes> {
        let FrameLocation::File(offset) = self.location else {
            return Err(invalid("archived publication requires its source"));
        };
        file.seek(SeekFrom::Start(offset))?;
        let len = usize::try_from(self.len).map_err(|_| invalid("oversized local publication"))?;
        let mut data = Vec::new();
        data.try_reserve_exact(len).map_err(io::Error::other)?;
        file.take(self.len).read_to_end(&mut data)?;
        if data.len() != len || Sha256::digest(&data)[..] != self.digest {
            return Err(invalid("local publication checksum mismatch"));
        }
        Ok(data.into())
    }
}

impl Segment {
    pub(super) fn frame(&self, revision: u64) -> io::Result<&Frame> {
        self.frames
            .binary_search_by_key(&revision, |f| f.revision)
            .map(|n| &self.frames[n])
            .map_err(|_| io::Error::new(io::ErrorKind::NotFound, "vacant local publication"))
    }

    // Index only headers. Cold random lookups scan at most 256 headers; the
    // selected payload is checked against its digest on every read.
    fn refresh(
        &mut self,
        file: &mut File,
        revision: u64,
        size: u64,
    ) -> io::Result<Option<(Watermark, u64)>> {
        if self.durable == Some(size) && self.end == size {
            return Ok(None);
        }
        let (mark, repair) = Watermark::read(file, segment_start(revision))?;
        if size < mark.end || mark.end < self.end {
            return Err(invalid("truncated local publication journal"));
        }
        while self.end < mark.end {
            file.seek(SeekFrom::Start(self.end))?;
            let mut header = [0u8; HEADER];
            file.read_exact(&mut header)?;
            if &header[..4] != MAGIC || Sha256::digest(&header[..52])[..] != header[52..] {
                return Err(invalid("invalid local publication header"));
            }
            let start = u64::from_be_bytes(header[4..12].try_into().unwrap());
            let len = u64::from_be_bytes(header[12..20].try_into().unwrap());
            if start == 0
                || segment_start(start) != segment_start(revision)
                || self
                    .frames
                    .last()
                    .is_some_and(|frame| start <= frame.revision)
            {
                return Err(invalid("out-of-order local publication"));
            }
            let offset = self.end + HEADER as u64;
            if len > mark.end - offset {
                return Err(invalid("incomplete committed local publication"));
            }
            self.frames.push(Frame {
                revision: start,
                location: FrameLocation::File(offset),
                len,
                digest: header[20..52].try_into().unwrap(),
            });
            self.end = (offset + len).next_multiple_of(SECTOR);
        }
        if self.frames.len() as u64 != mark.generation {
            return Err(invalid("local publication count disagrees with watermark"));
        }
        Ok(repair.map(|sector| (mark, sector)))
    }

    // An independent process could have died after writing a valid watermark
    // but before syncing it. Complete the barrier once per observed extension.
    pub(super) fn confirm(&mut self, object: &LocalObject, file: &File) -> io::Result<()> {
        if self.durable != Some(self.end) {
            object.sync(&object.path, file)?;
            if self.durable.is_none() {
                object.sync_directories()?;
            }
            self.durable = Some(self.end);
        }
        Ok(())
    }
}

impl LocalObject {
    // Start at most one job per database handle and attempt each successor
    // once. Foreground rollover can always install or confirm it independently.
    fn prepare_next(&self, revision: u64) {
        let start = segment_start(revision);
        if revision - start < REVISIONS / 2 {
            return;
        }
        let Some(next) = start.checked_add(REVISIONS) else {
            return;
        };
        {
            let mut index = self.publications.journal.lock().unwrap();
            if index.preparing || next <= index.last_attempted_start {
                return;
            }
            index.preparing = true;
            index.last_attempted_start = next;
        }
        let mut object = self.clone();
        object.path.set_file_name(segment_name(next));
        object.revision = Some(next);
        tokio::task::spawn_blocking(move || {
            let _ = object.with_segment(true, |segment, _| {
                // Installation fully synced the empty inode before linking it.
                // If a writer already sealed a frame it owns the final barrier.
                if segment.end == DATA && segment.durable.is_none() {
                    object.sync_directories()?;
                    segment.durable = Some(DATA);
                }
                Ok(())
            });
            object.publications.journal.lock().unwrap().preparing = false;
        });
    }

    pub(super) fn with_segment<T>(
        &self,
        append: bool,
        action: impl FnOnce(&mut Segment, File) -> io::Result<T>,
    ) -> io::Result<T> {
        let revision = self.revision.expect("journal slot");
        let open = || {
            File::options()
                .read(true)
                .write(append || cfg!(windows))
                .open(&self.path)
        };
        let mut file = match open() {
            Err(err) if append && err.kind() == io::ErrorKind::NotFound => {
                // No reader may open a partially initialized segment. The first
                // sealed publication also makes its directory binding durable.
                let mut staging = self.stage()?;
                staging.as_file().set_len(DATA)?;
                Watermark::EMPTY.write(staging.as_file_mut(), segment_start(revision))?;
                self.sync(&self.path, staging.as_file())?;
                match staging.persist_noclobber(&self.path) {
                    Ok(file) => file,
                    Err(err) if err.error.kind() == io::ErrorKind::AlreadyExists => open()?,
                    Err(err) => return Err(err.error),
                }
            }
            other => other?,
        };
        let entry = JournalIndex::segment(&self.publications, &self.path);
        let mut exclusive = append;
        loop {
            if exclusive {
                file.lock()?;
            } else {
                file.lock_shared()?;
            }
            // A retired segment is atomically installed at the same name. A
            // reader holding the old inode can still finish using its index.
            let metadata = file.metadata()?;
            // An appender may already have opened the old inode and be waiting
            // for its lock while cleanup replaces it. Never acknowledge bytes
            // written to that detached file.
            #[cfg(unix)]
            let detached = append && std::os::unix::fs::MetadataExt::nlink(&metadata) == 0;
            #[cfg(not(unix))]
            let detached = append
                && same_file::Handle::from_file(file.try_clone()?)?
                    != same_file::Handle::from_path(&self.path)?;
            if detached {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "retired local publication",
                ));
            }
            let size = metadata.len();
            if size < DATA {
                let key = self.publications.journal.lock().unwrap().retired_key;
                let mut retired = retired::read(&mut file, segment_start(revision), size, &key)?;
                return action(&mut retired, file);
            }
            let mut segment = entry.lock().unwrap();
            if let Some((mark, sector)) = segment.refresh(&mut file, revision, size)? {
                if !exclusive {
                    // The other copy may change while acquiring the write lock.
                    // Reopen and read both generations again before repairing.
                    drop(segment);
                    drop(file);
                    file = File::options().read(true).write(true).open(&self.path)?;
                    exclusive = true;
                    continue;
                }
                file.seek(SeekFrom::Start(sector * SECTOR))?;
                file.write_all(&mark.bytes(segment_start(revision)))?;
                segment.durable = None;
                segment.confirm(self, &file)?;
            }
            return action(&mut segment, file);
        }
    }

    pub(super) fn append(&self, revision: u64, bytes: &[u8]) -> io::Result<()> {
        self.with_segment(true, |segment, mut file| {
            if !segment.receipts.is_empty()
                || segment
                    .frames
                    .last()
                    .is_some_and(|frame| revision <= frame.revision)
            {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "local revision occupied",
                ));
            }
            if file.metadata()?.len() != segment.end {
                file.set_len(segment.end)?;
            }
            file.seek(SeekFrom::Start(segment.end))?;
            let len = bytes.len() as u64;
            let digest: [u8; 32] = Sha256::digest(bytes).into();
            let mut header = [0u8; HEADER];
            header[..4].copy_from_slice(MAGIC);
            header[4..12].copy_from_slice(&revision.to_be_bytes());
            header[12..20].copy_from_slice(&len.to_be_bytes());
            header[20..52].copy_from_slice(&digest);
            let check = Sha256::digest(&header[..52]);
            header[52..].copy_from_slice(&check);
            file.write_all(&header)?;
            file.write_all(bytes)?;
            let offset = segment.end + HEADER as u64;
            let end = (offset + len).next_multiple_of(SECTOR);
            // The next append or torn-tail truncation must never rewrite a
            // sector containing previously acknowledged bytes.
            if end != offset + len {
                file.set_len(end)?;
            }
            self.sync_with(&self.path, &file, sync_before_watermark)?;
            let mark = Watermark {
                generation: segment.frames.len() as u64 + 1,
                end,
            };
            mark.write(&mut file, segment_start(revision))?;
            segment.frames.push(Frame {
                revision,
                len,
                digest,
                location: FrameLocation::File(offset),
            });
            segment.end = end;
            segment.confirm(self, &file)
        })?;
        self.prepare_next(revision);
        Ok(())
    }

    fn confirmed_frame(&self) -> io::Result<(Frame, File)> {
        let (frame, file) = self.with_segment(false, |segment, file| {
            let frame = *segment.frame(self.revision.expect("journal slot"))?;
            segment.confirm(self, &file)?;
            Ok((frame, file))
        })?;
        // Appends can only change bytes beyond a confirmed frame. Keep the
        // same open inode but release the advisory lock before reading its
        // payload. On Windows an intervening exclusive lock can deny reads.
        #[cfg(unix)]
        file.unlock()?;
        Ok((frame, file))
    }

    pub(super) fn journal_read(&self, head: bool) -> io::Result<(u64, [u8; 32], FrameData)> {
        let (frame, mut file) = self.confirmed_frame()?;
        let bytes = match frame.location {
            _ if head => FrameData::Local(Bytes::new()),
            FrameLocation::File(_) => FrameData::Local(frame.read(&mut file)?),
            FrameLocation::ArchiveThrough(end) => FrameData::Archived {
                start: frame.revision,
                end,
            },
        };
        Ok((frame.len, frame.digest, bytes))
    }
}

pub(super) enum FrameData {
    Local(Bytes),
    Archived { start: u64, end: u64 },
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use crate::{Database, open_local_store};

    #[test]
    fn confirmed_payload_remains_readable_while_an_independent_writer_appends() -> crate::Result<()>
    {
        let dir = tempfile::tempdir()?;
        let disk = Arc::new(open_local_store(dir.path())?);
        let open = || Database::new_local(disk.clone(), "notes".into(), [6; 32]);
        let writer = open();
        let reader = open();
        let first = writer.local_object(&writer.record_path(1))?.unwrap();
        first.append(1, b"first")?;

        let first = reader.local_object(&reader.record_path(1))?.unwrap();
        let (frame, mut file) = first.confirmed_frame()?;
        let independent = File::options().read(true).write(true).open(&first.path)?;
        independent
            .try_lock()
            .expect("confirmed reader held the segment lock");
        drop(independent);

        let second = writer.local_object(&writer.record_path(2))?.unwrap();
        second.append(2, b"second")?;
        assert_eq!(frame.read(&mut file)?.as_ref(), b"first");
        Ok(())
    }
}
