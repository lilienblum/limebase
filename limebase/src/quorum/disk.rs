//! Durable OpenRaft log, vote and applied state on the voter's redb volume.
mod log;
mod log_command;
pub(super) use log_command::LogCommand;
mod state;

use super::{Command, Object, Outcome, TypeConfig, blob, snapshot::SnapshotFile};
use anyhow::{Context, Result, bail, ensure};
use openraft::type_config::alias::{LogIdOf, SnapshotOf};
use redb::{Database, ReadableDatabase, ReadableTable, Table, TableDefinition, WriteTransaction};
use serde::{Serialize, de::DeserializeOwned};
use std::{
    io,
    path::Path,
    sync::{Arc, Mutex},
};
use uuid::Uuid;

const META: TableDefinition<&str, &[u8]> = TableDefinition::new("raft");
const LOG: TableDefinition<u64, &[u8]> = TableDefinition::new("log");
const LOG_BODIES: TableDefinition<u64, &[u8]> = TableDefinition::new("log-bodies");
const OBJECTS: TableDefinition<&str, (u64, &[u8])> = TableDefinition::new("objects");
const FORMAT: &[u8] = b"limebase/openraft/log-bodies/1";
const LIST_PAGE: usize = 128;
type LogId = LogIdOf<TypeConfig>;
type Snapshot = SnapshotOf<TypeConfig, SnapshotFile>;

pub(super) struct ObjectView(redb::ReadOnlyTable<&'static str, (u64, &'static [u8])>);

#[derive(Clone)]
pub(super) struct Disk {
    db: Arc<Database>,
    pub(super) incarnation: Uuid,
    group: [u8; 32],
    voters: usize,
    membership:
        Arc<std::sync::RwLock<openraft::type_config::alias::StoredMembershipOf<TypeConfig>>>,
    current: Arc<Mutex<Option<Snapshot>>>,
}

fn get<T: DeserializeOwned>(
    table: &impl ReadableTable<&'static str, &'static [u8]>,
    key: &str,
) -> Result<Option<T>> {
    table
        .get(key)?
        .map(|v| postcard::from_bytes(v.value()))
        .transpose()
        .map_err(Into::into)
}

fn set<T: Serialize>(
    table: &mut Table<'_, &'static str, &'static [u8]>,
    key: &str,
    value: &T,
) -> Result<()> {
    table.insert(key, postcard::to_allocvec(value)?.as_slice())?;
    Ok(())
}

// Synchronous transactions (including fsync) and large snapshot scans must not
// occupy a Tokio worker needed for elections and heartbeats.
async fn blocking<T: Send + 'static>(
    f: impl FnOnce() -> Result<T> + Send + 'static,
) -> io::Result<T> {
    tokio::task::spawn_blocking(f)
        .await
        .map_err(io::Error::other)?
        .map_err(io::Error::other)
}

// Build and flush a complete redb under a private name. Only a fully
// initialized incarnation can ever appear at the registered voter path.
fn stage_voter(dir: &Path, id: u64, group: [u8; 32]) -> Result<tempfile::NamedTempFile> {
    let staged = tempfile::Builder::new()
        .prefix(".quorum-init-")
        .tempfile_in(dir)?;
    let db = Database::builder()
        .create_with_backend(redb::backends::FileBackend::new(staged.reopen()?)?)?;
    let tx = db.begin_write()?;
    {
        let mut meta = tx.open_table(META)?;
        meta.insert("format", FORMAT)?;
        meta.insert("group", group.as_slice())?;
        set(&mut meta, "id", &id)?;
        meta.insert("incarnation", Uuid::new_v4().as_bytes().as_slice())?;
        tx.open_table(LOG)?;
        tx.open_table(LOG_BODIES)?;
        tx.open_table(OBJECTS)?;
    }
    tx.commit()?;
    db.close()?;
    staged.as_file().sync_all()?;
    Ok(staged)
}

impl Disk {
    pub(super) fn registered_id(dir: &Path) -> Result<u64> {
        let db = Database::open(dir.join(super::VoterDisk::FILENAME))?;
        let table = db.begin_read()?.open_table(META)?;
        get(&table, "id")?.context("missing voter identity")
    }

    pub(super) fn open(
        dir: &Path,
        id: u64,
        group: [u8; 32],
        bootstrap: bool,
        voters: usize,
    ) -> Result<Self> {
        let path = dir.join(super::VoterDisk::FILENAME);
        if bootstrap && !path.try_exists()? {
            std::fs::create_dir_all(dir)?;
            let staged = stage_voter(dir, id, group)?;
            match staged.persist_noclobber(&path) {
                Ok(_) => {}
                Err(err) if err.error.kind() == io::ErrorKind::AlreadyExists => {}
                Err(err) => return Err(err.error.into()),
            }
        }
        // Never initialize an existing path. A racing initializer must use and
        // validate the winner's identity, just as an ordinary restart does.
        let db = Database::open(path)?;
        let read = db.begin_read()?;
        let meta = read.open_table(META)?;
        ensure!(
            meta.get("format")?.is_some_and(|v| v.value() == FORMAT),
            "unsupported quorum disk format"
        );
        ensure!(
            meta.get("group")?.is_some_and(|v| v.value() == group)
                && get::<u64>(&meta, "id")? == Some(id),
            "voter identity or membership differs from disk"
        );
        let incarnation = Uuid::from_slice(
            meta.get("incarnation")?
                .context("missing voter disk incarnation")?
                .value(),
        )?;
        read.open_table(LOG)?;
        read.open_table(LOG_BODIES)?;
        read.open_table(OBJECTS)?;
        // An opener can win the redb lock immediately after a contender
        // publishes the file. Make the directory entry durable in either case.
        std::fs::File::open(dir)?.sync_all()?;
        Ok(Self {
            db: Arc::new(db),
            incarnation,
            group,
            voters,
            membership: Arc::new(std::sync::RwLock::new(
                get(&meta, "membership")?.unwrap_or_default(),
            )),
            current: Default::default(),
        })
    }

    pub(super) fn object_view(&self) -> Result<ObjectView> {
        Ok(ObjectView(self.db.begin_read()?.open_table(OBJECTS)?))
    }

    pub(super) fn query(&self, command: &Command) -> Result<Outcome> {
        self.object_view()?.query(command)
    }
}

impl ObjectView {
    pub(super) fn query(&self, command: &Command) -> Result<Outcome> {
        let objects = &self.0;
        match command {
            Command::ReadPart { key, version, part } => {
                blob::read_part(objects, key, *version, *part)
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

fn mutate(tx: &WriteTransaction, id: LogId, cmd: Command) -> Result<Outcome> {
    let index = id.index;
    let mut objects = tx.open_table(OBJECTS)?;
    if let Some(guard) = cmd.lease_guard() {
        // Validate and publish in the same applied entry. A new leader can
        // receive a forwarded old request before it has installed its SQL lease.
        let current = objects.get(guard.key.as_str())?.and_then(|v| {
            let (version, bytes) = v.value();
            (version != 0)
                .then(|| crate::cluster_lease::quorum_lease_epoch(bytes))
                .flatten()
        });
        if current != Some(guard.epoch) || id.leader_id.term != guard.epoch.revision {
            return Ok(Outcome::LeaseChanged(
                current.filter(|epoch| epoch.revision == id.leader_id.term),
            ));
        }
    }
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

#[cfg(test)]
mod tests;
