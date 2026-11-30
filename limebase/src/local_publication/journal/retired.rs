//! A sealed segment can shed its payloads once a newer verified checkpoint
//! covers it. Keep the original frame boundaries and digests since the
//! archive may have packed the same logical receipts into different frames.
use super::*;
#[cfg(feature = "cluster")]
use crate::{Database, Receipt};
use hmac::{Hmac, Mac};
use uuid::Uuid;

const MAGIC: &[u8; 4] = b"LBR1";
const PREFIX: usize = 4 + 8;
const FRAME: usize = 1 + 8 + 32;
const RECEIPTS: usize = REVISIONS as usize * 16;
const TAG: usize = 32;
const _: () = assert!(PREFIX + REVISIONS as usize * FRAME + RECEIPTS + TAG < DATA as usize);

pub(super) fn read(file: &mut File, start: u64, size: u64, key: &[u8; 32]) -> io::Result<Segment> {
    let damaged = || invalid("invalid retired journal index");
    // The caller rejected files above the index size limit.
    let mut bytes = vec![0; size as usize];
    file.read_exact(&mut bytes)?;
    if start.checked_add(REVISIONS).is_none()
        || bytes.len() < PREFIX + FRAME + RECEIPTS + TAG
        || bytes[..4] != *MAGIC
        || bytes[4..PREFIX] != start.to_be_bytes()
    {
        return Err(damaged());
    }
    let (bytes, tag) = bytes.split_at(bytes.len() - TAG);
    let mut mac = Hmac::<Sha256>::new_from_slice(key).expect("32-byte key");
    mac.update(bytes);
    mac.verify_slice(tag).map_err(|_| damaged())?;
    let (entries, receipts) = bytes[PREFIX..].split_at(bytes.len() - PREFIX - RECEIPTS);
    if entries.len() % FRAME != 0 || entries[0] != 0 {
        return Err(damaged());
    }
    let mut frames = Vec::with_capacity(entries.len() / FRAME);
    let mut entries = entries.chunks_exact(FRAME).peekable();
    while let Some(entry) = entries.next() {
        let from = u64::from(entry[0]);
        let next = entries.peek().map_or(REVISIONS, |e| u64::from(e[0]));
        if next <= from || next - from > crate::commit_group::capacity(start + from) as u64 {
            return Err(damaged());
        }
        frames.push(Frame {
            revision: start + from,
            location: FrameLocation::ArchiveThrough(start + next - 1),
            len: u64::from_be_bytes(entry[1..9].try_into().unwrap()),
            digest: entry[9..].try_into().unwrap(),
        });
    }
    Ok(Segment {
        frames,
        receipts: receipts
            .chunks_exact(16)
            .map(|r| Uuid::from_bytes(r.try_into().unwrap()))
            .collect(),
        end: size,
        durable: Some(size),
    })
}

#[cfg(feature = "cluster")]
pub(crate) struct JournalPin {
    state: Arc<crate::local_publication::RetentionCheckpoint>,
    range: (u64, u64),
}

#[cfg(feature = "cluster")]
impl JournalPin {
    pub(crate) fn new(db: &Database, checkpoint: u64, tip: u64) -> Option<Self> {
        // The full checkpoint image is external to the journal. Only later
        // inline patches may be fetched lazily by this snapshot.
        if checkpoint >= tip {
            return None;
        }
        let state = db.retention_checkpoint.clone()?;
        let range = (checkpoint + 1, tip);
        *state.readers.lock().unwrap().entry(range).or_default() += 1;
        Some(Self { state, range })
    }
}

#[cfg(feature = "cluster")]
impl Drop for JournalPin {
    fn drop(&mut self) {
        let mut readers = self.state.readers.lock().unwrap();
        let count = readers
            .get_mut(&self.range)
            .expect("registered journal pin");
        *count -= 1;
        if *count == 0 {
            readers.remove(&self.range);
        }
    }
}

#[cfg(feature = "cluster")]
fn pinned(readers: &std::collections::BTreeMap<(u64, u64), usize>, start: u64) -> bool {
    readers
        .keys()
        .any(|(first, last)| *first < start + REVISIONS && *last >= start)
}

#[cfg(feature = "cluster")]
struct Prepared {
    index: Vec<u8>,
    frames: Vec<Frame>,
    slots: Vec<[u8; 32]>,
}

#[cfg(feature = "cluster")]
impl Prepared {
    fn from_local(
        db: &Database,
        segment: &Segment,
        file: &mut File,
        start: u64,
    ) -> io::Result<Self> {
        let mut bytes = Vec::with_capacity(PREFIX + segment.frames.len() * FRAME + RECEIPTS + TAG);
        bytes.extend_from_slice(MAGIC);
        bytes.extend_from_slice(&start.to_be_bytes());
        let mut receipts = Vec::with_capacity(RECEIPTS);
        let mut slots = Vec::with_capacity(REVISIONS as usize);
        let mut next = start;
        for frame in &segment.frames {
            if frame.revision != next {
                return Err(invalid("gap in retired journal"));
            }
            let group = crate::commit_group::decode(db, next, frame.read(file)?)
                .map_err(io::Error::other)?;
            bytes.push((next - start) as u8);
            bytes.extend_from_slice(&frame.len.to_be_bytes());
            bytes.extend_from_slice(&frame.digest);
            for slot in group.slots {
                let record = crate::Record::decode(&slot, next).map_err(io::Error::other)?;
                receipts.extend_from_slice(record.receipt.id.as_bytes());
                slots.push(Sha256::digest(&slot).into());
                next += 1;
            }
        }
        if next != start + REVISIONS {
            return Err(invalid("incomplete retired journal"));
        }
        bytes.extend_from_slice(&receipts);
        let key = db.publications.journal.lock().unwrap().retired_key;
        let mut mac = Hmac::<Sha256>::new_from_slice(&key).expect("32-byte key");
        mac.update(&bytes);
        bytes.extend_from_slice(&mac.finalize().into_bytes());
        Ok(Self {
            index: bytes,
            frames: segment.frames.clone(),
            slots,
        })
    }

    async fn verify_archive(&self, archive: &Database, start: u64) -> crate::Result<()> {
        const WINDOW: usize = crate::commit_group::WINDOW as usize;
        const _: () = assert!((REVISIONS as usize).is_multiple_of(4 * WINDOW));
        for batch in (0..self.slots.len()).step_by(4 * WINDOW) {
            let verify = |i: usize| {
                let offset = batch + i * WINDOW;
                verify_window(
                    archive,
                    start + offset as u64,
                    &self.slots[offset..offset + WINDOW],
                )
            };
            tokio::try_join!(verify(0), verify(1), verify(2), verify(3))?;
        }
        Ok(())
    }
}
#[cfg(feature = "cluster")]
async fn verify_window(archive: &Database, first: u64, expected: &[[u8; 32]]) -> crate::Result<()> {
    let mut matched = 0;
    while matched < expected.len() {
        let next = first + matched as u64;
        let group = archive
            .physical_group(archive.store.as_ref(), next)
            .await?
            .ok_or_else(|| {
                crate::Error::Invalid(format!("missing archive publication at {next}"))
            })?;
        for slot in group.slots {
            if expected
                .get(matched)
                .is_none_or(|digest| Sha256::digest(&slot)[..] != digest[..])
            {
                return Err(crate::Error::Invalid(format!(
                    "different archived history at revision {}",
                    first + matched as u64
                )));
            }
            matched += 1;
        }
    }
    Ok(())
}

#[cfg(feature = "cluster")]
impl Database {
    pub(crate) fn set_journal_archive(&self, archive: &Self) -> crate::Result<()> {
        if self.local_store.is_none()
            || self.prefix != archive.prefix
            || self.key != archive.key
            || Arc::ptr_eq(&self.publications, &archive.publications)
        {
            return Err(crate::Error::Invalid(
                "incompatible local journal archive".into(),
            ));
        }
        let installed = self
            .publications
            .journal_archive
            .get_or_init(|| archive.clone());
        if !Arc::ptr_eq(&installed.store, &archive.store) {
            return Err(crate::Error::Invalid(
                "local journal archive already configured".into(),
            ));
        }
        Ok(())
    }

    pub(crate) async fn first_live_journal_segment(&self) -> crate::Result<Option<u64>> {
        let disk = self
            .local_store
            .as_ref()
            .ok_or_else(|| crate::Error::Invalid("local journal required".into()))?;
        let directory = disk.path_to_filesystem(&self.prefix.child("commits"))?;
        Ok(
            tokio::task::spawn_blocking(move || -> io::Result<Option<u64>> {
                let entries = match std::fs::read_dir(directory) {
                    Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
                    other => other?,
                };
                let mut first: Option<u64> = None;
                for entry in entries {
                    let entry = entry?;
                    let name = entry.file_name();
                    let Some(start) = name
                        .to_str()
                        .and_then(|s| s.strip_suffix(".log"))
                        .and_then(|s| s.parse::<u64>().ok())
                        .filter(|&s| s > 0 && name == std::ffi::OsStr::new(&segment_name(s)))
                    else {
                        continue;
                    };
                    if entry.metadata()?.len() >= DATA {
                        first = Some(first.map_or(start, |old| old.min(start)));
                    }
                }
                Ok(first)
            })
            .await
            .map_err(io::Error::other)??,
        )
    }

    /// Caller verified the full local checkpoint and the archive watermark.
    /// Verify every archived logical slot before removing its local payload.
    pub(crate) async fn reclaim_journal_segment(
        &self,
        start: u64,
        checkpoint: Receipt,
    ) -> crate::Result<bool> {
        let archive =
            self.publications.journal_archive.get().ok_or_else(|| {
                crate::Error::Invalid("local journal requires its archive".into())
            })?;
        if start == 0
            || start != segment_start(start)
            || start
                .checked_add(REVISIONS)
                .is_none_or(|next| next > checkpoint.revision)
        {
            return Err(crate::Error::Invalid(
                "segment is outside the verified checkpoint".into(),
            ));
        }
        let retention = self.retention_checkpoint.clone();
        if retention
            .as_ref()
            .is_some_and(|r| pinned(&r.readers.lock().unwrap(), start))
        {
            return Ok(false);
        }
        let object = self
            .local_object(&self.canonical_record_path(start))?
            .ok_or_else(|| crate::Error::Invalid("local journal required".into()))?;
        let db = self.clone();
        let prepared = object
            .clone()
            .blocking(move |object| {
                object.with_segment(false, |segment, mut file| {
                    if !segment.receipts.is_empty() {
                        object.sync_directories()?;
                        return Ok(None);
                    }
                    Prepared::from_local(&db, segment, &mut file, start).map(Some)
                })
            })
            .await?;
        let Some(prepared) = prepared else {
            return Ok(true);
        };
        prepared.verify_archive(archive, start).await?;
        let disk_lock = self.fixed_disk_lock.clone();
        Ok(object
            .blocking(move |object| {
                let _disk_lock = disk_lock;
                let mut staged = object.stage()?;
                staged.write_all(&prepared.index)?;
                object.sync(&object.path, staged.as_file())?;
                object.with_segment(false, |segment, _| {
                    if !segment.receipts.is_empty() {
                        object.sync_directories()?;
                        return Ok(true);
                    }
                    if segment.frames.len() != prepared.frames.len()
                        || segment
                            .frames
                            .iter()
                            .zip(&prepared.frames)
                            .any(|(new, old)| {
                                (new.revision, new.len, new.digest)
                                    != (old.revision, old.len, old.digest)
                            })
                    {
                        return Err(invalid("journal changed during archive verification"));
                    }
                    // Registering a snapshot and replacing a segment are mutually
                    // exclusive. Network, file and directory flushes stay outside
                    // this short critical section.
                    {
                        let readers = retention.as_ref().map(|r| r.readers.lock().unwrap());
                        if readers.as_deref().is_some_and(|r| pinned(r, start)) {
                            return Ok(false);
                        }
                        staged.persist(&object.path).map_err(|e| e.error)?;
                    }
                    object.sync_directories()?;
                    Ok(true)
                })
            })
            .await?)
    }
}
#[cfg(feature = "cluster")]
impl Database {
    pub(crate) async fn retired_journal_receipt(
        &self,
        revision: u64,
    ) -> crate::Result<Option<Receipt>> {
        if revision == 0 {
            return Ok(None);
        }
        let Some(object) = self.local_object(&self.canonical_record_path(revision))? else {
            return Ok(None);
        };
        Ok(object
            .blocking(move |object| {
                // Live journals have four 4 KiB watermark sectors or more. Avoid
                // indexing their frames when checking an ordinary receipt.
                let mut file = match File::open(&object.path) {
                    Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
                    other => other?,
                };
                let size = file.metadata()?.len();
                if size >= DATA {
                    return Ok(None);
                }
                let start = segment_start(revision);
                let key = object.publications.journal.lock().unwrap().retired_key;
                let index = read(&mut file, start, size, &key)?;
                Ok(Some(Receipt {
                    revision,
                    id: index.receipts[(revision - start) as usize],
                }))
            })
            .await?)
    }
}
