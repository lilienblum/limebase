//! Raft stable state and the applied object map share one transactional file.
//! Installing a snapshot, overwriting a conflicting suffix, and applying a
//! committed batch each have a single crash boundary.
use super::{
    Command, Object, Outcome, blob,
    snapshot::{Descriptor, Export, Spool, Writer},
};
use anyhow::{Context, Result, bail, ensure};
use protobuf::Message as _;
use raft::{
    Error as RaftError, GetEntriesContext, RaftState, Storage, StorageError,
    eraftpb::{ConfState, Entry, EntryType, HardState, Snapshot},
};
use redb::{Database, ReadableDatabase, ReadableTable, TableDefinition, WriteTransaction};
use std::{
    path::Path,
    sync::{Arc, Mutex},
};
use uuid::Uuid;

use std::{
    collections::HashMap,
    time::{Duration, Instant},
};
const META: TableDefinition<&str, &[u8]> = TableDefinition::new("raft");
const LOG: TableDefinition<u64, &[u8]> = TableDefinition::new("log");
const OBJECTS: TableDefinition<&str, (u64, &[u8])> = TableDefinition::new("objects");
const COMPACT_INTERVAL: u64 = 4096;
const LIST_PAGE: usize = 128;

#[derive(Clone)]
pub(super) struct Disk {
    db: Arc<Database>,
    pub(super) incarnation: Uuid,
    membership: ConfState,
    export: Arc<Mutex<Export>>,
    received: Arc<Mutex<Option<Spool>>>,
    catchup: Arc<Mutex<HashMap<u64, ReplayPin>>>,
}

// A live transfer pins the suffix following its snapshot. A disconnected voter
// can restart from a newer snapshot; it must not hold the disk indefinitely.
struct ReplayPin {
    through: u64,
    progress: Instant,
}
const PIN_TIMEOUT: Duration = Duration::from_secs(30);

fn storage_error(e: anyhow::Error) -> RaftError {
    StorageError::Other(e.into()).into()
}

fn number(table: &impl ReadableTable<&'static str, &'static [u8]>, key: &str) -> Result<u64> {
    let value = table.get(key)?.context("missing raft metadata")?;
    Ok(u64::from_be_bytes(value.value().try_into()?))
}

impl Disk {
    pub(super) fn open(
        dir: &Path,
        id: u64,
        group: [u8; 32],
        bootstrap: bool,
        voters: usize,
    ) -> Result<Self> {
        std::fs::create_dir_all(dir)?;
        let path = dir.join(super::VoterDisk::FILENAME);
        let db = if bootstrap {
            Database::create(&path)?
        } else {
            Database::open(&path)?
        };
        let tx = db.begin_write()?;
        let incarnation = {
            let mut meta = tx.open_table(META)?;
            let saved = meta.get("group")?.map(|b| b.value().to_vec());
            if let Some(saved) = saved {
                ensure!(
                    saved == group && number(&meta, "id")? == id,
                    "voter identity or membership differs from disk"
                );
            } else {
                ensure!(bootstrap, "uninitialized quorum voter");
                meta.insert("group", group.as_slice())?;
                meta.insert("incarnation", Uuid::new_v4().as_bytes().as_slice())?;
                for (k, v) in [
                    ("id", id),
                    ("applied", 0),
                    ("base", 0),
                    ("base_term", 0),
                    ("last", 0),
                ] {
                    meta.insert(k, v.to_be_bytes().as_slice())?;
                }
                meta.insert("hard", HardState::default().write_to_bytes()?.as_slice())?;
            }
            tx.open_table(LOG)?;
            tx.open_table(OBJECTS)?;
            Uuid::from_slice(
                meta.get("incarnation")?
                    .context("missing voter disk incarnation")?
                    .value(),
            )?
        };
        tx.commit()?;
        std::fs::File::open(dir)?.sync_all()?;
        Ok(Self {
            db: Arc::new(db),
            incarnation,
            membership: ConfState::from((
                (1..=voters as u64).collect::<Vec<_>>(),
                Vec::<u64>::new(),
            )),
            export: Arc::new(Mutex::new(Export::Empty)),
            received: Arc::new(Mutex::new(None)),
            catchup: Default::default(),
        })
    }

    fn num(&self, key: &str) -> Result<u64> {
        number(&self.db.begin_read()?.open_table(META)?, key)
    }
    pub(super) fn applied(&self) -> Result<u64> {
        self.num("applied")
    }

    pub(super) fn persist(
        &self,
        entries: &[Entry],
        hard: Option<&HardState>,
        snapshot: &Snapshot,
    ) -> Result<()> {
        if entries.is_empty() && hard.is_none() && snapshot.is_empty() {
            return Ok(());
        }
        let tx = self.db.begin_write()?;
        {
            let mut meta = tx.open_table(META)?;
            let mut log = tx.open_table(LOG)?;
            if !snapshot.is_empty() {
                let header = snapshot.get_metadata();
                ensure!(
                    header.get_conf_state() == &self.membership
                        && header.index >= number(&meta, "applied")?,
                    "invalid snapshot history"
                );
                let mut values = tx.open_table(OBJECTS)?;
                values.retain(|_, _| false)?;
                let descriptor: Descriptor = postcard::from_bytes(&snapshot.data)?;
                let staged = self.received.lock().unwrap();
                let spool = staged
                    .as_ref()
                    .filter(|s| s.descriptor.id == descriptor.id)
                    .context("missing received snapshot")?;
                spool.apply(|key, version, value| {
                    ensure!(
                        version <= header.index && values.insert(key, (version, value))?.is_none(),
                        "invalid snapshot row"
                    );
                    Ok(())
                })?;
                log.retain(|_, _| false)?;
                for (k, v) in [
                    ("applied", header.index),
                    ("base", header.index),
                    ("base_term", header.term),
                    ("last", header.index),
                ] {
                    meta.insert(k, v.to_be_bytes().as_slice())?;
                }
            }
            if let Some(first) = entries.first() {
                let last = number(&meta, "last")?;
                ensure!(
                    first.index > number(&meta, "applied")? && first.index <= last + 1,
                    "invalid Raft append range"
                );
                if first.index <= last {
                    log.retain_in(first.index.., |_, _| false)?;
                }
                for (i, entry) in entries.iter().enumerate() {
                    ensure!(entry.index == first.index + i as u64, "Raft append gap");
                    log.insert(entry.index, entry.write_to_bytes()?.as_slice())?;
                }
                meta.insert(
                    "last",
                    entries.last().unwrap().index.to_be_bytes().as_slice(),
                )?;
            }
            if let Some(hard) = hard {
                ensure!(
                    hard.commit <= number(&meta, "last")?,
                    "commit beyond persisted log"
                );
                meta.insert("hard", hard.write_to_bytes()?.as_slice())?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    pub(super) fn apply(
        &self,
        entries: &[Entry],
        commit: Option<u64>,
    ) -> Result<Vec<(Uuid, Outcome)>> {
        if entries.is_empty() && commit.is_none() {
            return Ok(Vec::new());
        }
        // Entries, term and vote are already fsynced in persist(). The materialized
        // view, its applied index and any log truncation move together atomically.
        // A power loss may roll this transaction back; Raft then replays the
        // retained durable log. The next stable append flushes this view too.
        let mut tx = self.db.begin_write()?;
        tx.set_durability(redb::Durability::None)?;
        let mut completed = Vec::new();
        {
            let mut meta = tx.open_table(META)?;
            let mut applied = number(&meta, "applied")?;
            for entry in entries {
                ensure!(
                    entry.index == applied + 1 && entry.get_entry_type() == EntryType::EntryNormal,
                    "invalid committed history"
                );
                if !entry.data.is_empty() {
                    let (id, command): (Uuid, Command) = postcard::from_bytes(&entry.data)?;
                    completed.push((id, mutate(&tx, entry.index, command)?));
                }
                applied = entry.index;
            }
            meta.insert("applied", applied.to_be_bytes().as_slice())?;
            if let Some(commit) = commit {
                let mut hard = super::decode::<HardState>(
                    meta.get("hard")?.context("missing hard state")?.value(),
                )?;
                hard.commit = hard.commit.max(commit);
                meta.insert("hard", hard.write_to_bytes()?.as_slice())?;
            }
            let base = number(&meta, "base")?;
            let cut = if applied - base >= COMPACT_INTERVAL {
                self.compact_through(applied)
            } else {
                base
            };
            if cut.saturating_sub(base) >= COMPACT_INTERVAL {
                let mut log = tx.open_table(LOG)?;
                let term = super::decode::<Entry>(
                    log.get(cut)?.context("missing compacted term")?.value(),
                )?
                .term;
                meta.insert("base", cut.to_be_bytes().as_slice())?;
                meta.insert("base_term", term.to_be_bytes().as_slice())?;
                log.retain_in(..=cut, |_, _| false)?;
            }
        }
        tx.commit()?;
        Ok(completed)
    }

    pub(super) fn query(&self, command: &Command) -> Result<Outcome> {
        let tx = self.db.begin_read()?;
        let objects = tx.open_table(OBJECTS)?;
        match command {
            Command::ReadPart { key, version, part } => {
                blob::read_part(&objects, key, *version, *part)
            }
            Command::Get { key } => Ok(match objects.get(key.as_str())? {
                Some(v) => {
                    let (version, value) = v.value();
                    if version == 0 {
                        return Ok(Outcome::Large(blob::metadata(key, version, value)?));
                    }
                    Outcome::Object(Object {
                        key: key.clone(),
                        version,
                        value: value.to_vec(),
                    })
                }
                None => Outcome::Missing,
            }),
            Command::List { prefix, after } => {
                use std::ops::Bound::{Excluded, Included, Unbounded};
                let (start, bound) = match after.as_deref() {
                    Some(last) if last >= prefix.as_str() => (last, Excluded(last)),
                    _ => (prefix.as_str(), Included(prefix.as_str())),
                };
                // Internal blob/staging keys occupy the entire ["!", '"') interval.
                // Seek over that range, even for a root listing with many staged parts.
                let before = (start < "!")
                    .then(|| objects.range::<&str>((bound, Excluded("!"))))
                    .transpose()?;
                let visible = if start < "\"" { Included("\"") } else { bound };
                let rest = objects.range::<&str>((visible, Unbounded))?;
                let mut entries = Vec::with_capacity(LIST_PAGE);
                for item in before.into_iter().flatten().chain(rest) {
                    let (key, value) = item?;
                    if !key.value().starts_with(prefix) {
                        break;
                    }
                    if entries.len() == LIST_PAGE {
                        return Ok(Outcome::Objects {
                            entries,
                            more: true,
                        });
                    }
                    let (version, value) = value.value();
                    entries.push(blob::metadata(key.value(), version, value)?);
                }
                Ok(Outcome::Objects {
                    entries,
                    more: false,
                })
            }
            _ => bail!("write in ReadIndex request"),
        }
    }
}

fn mutate(tx: &WriteTransaction, index: u64, cmd: Command) -> Result<Outcome> {
    let mut objects = tx.open_table(OBJECTS)?;
    blob::prune(&mut objects, index)?;
    let (key, value, condition) = match cmd {
        Command::Stage { value } => return blob::stage(&mut objects, index, &value),
        Command::Assemble {
            key,
            condition,
            parts,
        } => return blob::assemble(&mut objects, index, &key, &condition, &parts),
        Command::Put {
            key,
            value,
            condition,
        } => (key, Some(value), condition),
        Command::Delete { key, condition } => (key, None, condition),
        _ => bail!("read in committed mutation"),
    };
    let old = blob::previous(&objects, &key)?;
    let existed = old.is_some();
    if !blob::allows(&condition, old.as_ref().map(|o| o.version)) {
        return Ok(Outcome::Precondition);
    }
    blob::retire(&mut objects, old)?;
    if let Some(value) = value {
        objects.insert(key.as_str(), (index, value.as_slice()))?;
        Ok(Outcome::Stored(index))
    } else {
        objects.remove(key.as_str())?;
        Ok(if existed {
            Outcome::Deleted
        } else {
            Outcome::Missing
        })
    }
}

impl Storage for Disk {
    fn initial_state(&self) -> raft::Result<RaftState> {
        (|| -> Result<_> {
            let meta = self.db.begin_read()?.open_table(META)?;
            let hard_state = super::decode::<HardState>(
                meta.get("hard")?.context("missing hard state")?.value(),
            )?;
            Ok(RaftState {
                hard_state,
                conf_state: self.membership.clone(),
            })
        })()
        .map_err(storage_error)
    }

    fn entries(
        &self,
        low: u64,
        high: u64,
        max_size: impl Into<Option<u64>>,
        _: GetEntriesContext,
    ) -> raft::Result<Vec<Entry>> {
        if low < self.first_index()? {
            return Err(StorageError::Compacted.into());
        }
        let limit = max_size.into().unwrap_or(u64::MAX);
        (|| -> Result<_> {
            let tx = self.db.begin_read()?;
            let log = tx.open_table(LOG)?;
            let mut out = Vec::new();
            let mut bytes = 0;
            for item in log.range(low..high)? {
                let (index, data) = item?;
                ensure!(
                    index.value() == low + out.len() as u64,
                    "gap in stable Raft log"
                );
                bytes += data.value().len() as u64;
                if !out.is_empty() && bytes > limit {
                    return Ok(out);
                }
                out.push(super::decode::<Entry>(data.value())?);
            }
            ensure!(low + out.len() as u64 == high, "truncated stable Raft log");
            Ok(out)
        })()
        .map_err(storage_error)
    }

    fn term(&self, idx: u64) -> raft::Result<u64> {
        let base = self.first_index()? - 1;
        if idx < base {
            return Err(StorageError::Compacted.into());
        }
        if idx == base {
            return self.num("base_term").map_err(storage_error);
        }
        if idx > self.last_index()? {
            return Err(StorageError::Unavailable.into());
        }
        (|| -> Result<_> {
            let table = self.db.begin_read()?.open_table(LOG)?;
            Ok(
                super::decode::<Entry>(table.get(idx)?.context("missing Raft entry")?.value())?
                    .term,
            )
        })()
        .map_err(storage_error)
    }
    fn first_index(&self) -> raft::Result<u64> {
        self.num("base").map(|n| n + 1).map_err(storage_error)
    }
    fn last_index(&self) -> raft::Result<u64> {
        self.num("last").map_err(storage_error)
    }
    fn snapshot(&self, request_index: u64, to: u64) -> raft::Result<Snapshot> {
        let required = request_index.max(self.first_index()? - 1);
        let mut export = self.export.lock().unwrap();
        match &*export {
            Export::Ready(s, _) if s.get_metadata().index >= required => {
                self.catchup.lock().unwrap().insert(
                    to,
                    ReplayPin {
                        through: s.get_metadata().index,
                        progress: Instant::now(),
                    },
                );
                return Ok(s.as_ref().clone());
            }
            Export::Building => return Err(StorageError::SnapshotTemporarilyUnavailable.into()),
            _ => {}
        }
        if self.applied().map_err(storage_error)? < required {
            return Err(StorageError::SnapshotTemporarilyUnavailable.into());
        }
        *export = Export::Building;
        let disk = self.clone();
        std::thread::Builder::new()
            .name("limebase-snapshot".into())
            .spawn(move || {
                let next = match disk.build_snapshot() {
                    Ok((s, file)) => {
                        disk.catchup.lock().unwrap().insert(
                            to,
                            ReplayPin {
                                through: s.get_metadata().index,
                                progress: Instant::now(),
                            },
                        );
                        Export::Ready(Box::new(s), file)
                    }
                    Err(err) => {
                        eprintln!("quorum snapshot failed: {err:#}");
                        Export::Empty
                    }
                };
                *disk.export.lock().unwrap() = next;
            })
            .map_err(|e| storage_error(e.into()))?;
        Err(StorageError::SnapshotTemporarilyUnavailable.into())
    }
}
impl Disk {
    fn compact_through(&self, applied: u64) -> u64 {
        if matches!(*self.export.lock().unwrap(), Export::Building) {
            return 0;
        }
        let mut pins = self.catchup.lock().unwrap();
        pins.retain(|_, p| p.progress.elapsed() < PIN_TIMEOUT);
        pins.values().map(|pin| pin.through).fold(applied, u64::min)
    }
    pub(super) fn snapshot_progress(&self, peer: u64) {
        if let Some(pin) = self.catchup.lock().unwrap().get_mut(&peer) {
            pin.progress = Instant::now();
        }
    }
    pub(super) fn matched(&self, peer: u64, index: u64) {
        let mut pins = self.catchup.lock().unwrap();
        if let Some(pin) = pins.get_mut(&peer)
            && index > pin.through
        {
            pin.through = index;
            pin.progress = Instant::now();
        }
    }
    pub(super) fn install(&self, spool: Option<Spool>) {
        *self.received.lock().unwrap() = spool;
    }
    pub(super) fn spool(&self, descriptor: &[u8]) -> Result<Spool> {
        let d: Descriptor = postcard::from_bytes(descriptor)?;
        match &*self.export.lock().unwrap() {
            Export::Ready(_, f) if f.descriptor.id == d.id => Ok(f.clone()),
            _ => bail!("snapshot superseded"),
        }
    }
    fn build_snapshot(&self) -> Result<(Snapshot, Spool)> {
        let read = self.db.begin_read()?;
        let meta = read.open_table(META)?;
        let index = number(&meta, "applied")?;
        let term = if number(&meta, "base")? == index {
            number(&meta, "base_term")?
        } else {
            let log = read.open_table(LOG)?;
            super::decode::<Entry>(
                log.get(index)?
                    .context("snapshot has no last term")?
                    .value(),
            )?
            .term
        };
        let mut writer = Writer::new()?;
        for row in read.open_table(OBJECTS)?.iter()? {
            let (k, v) = row?;
            let (version, value) = v.value();
            writer.push(k.value(), version, value)?;
        }
        let file = writer.finish();
        let mut snapshot = Snapshot {
            data: postcard::to_allocvec(&file.descriptor)?,
            ..Default::default()
        };
        snapshot.mut_metadata().index = index;
        snapshot.mut_metadata().term = term;
        snapshot
            .mut_metadata()
            .set_conf_state(self.membership.clone());
        Ok((snapshot, file))
    }
}

#[cfg(test)]
mod tests;
