use super::*;
use openraft::{
    EntryPayload, OptionalSend, RaftLogReader,
    storage::{IOFlushed, LogState, RaftLogStorage},
    type_config::alias::{EntryOf, VoteOf},
};
use std::{fmt::Debug, ops::RangeBounds};

type Entry = EntryOf<TypeConfig>;
const INLINE_COMMAND_BYTES: usize = 32 * 1024;
#[derive(serde::Serialize, serde::Deserialize)]
enum LogRecord {
    Inline(Entry),
    Body { log_id: LogId, bytes: usize },
}

// Leave room in the peer frame for Raft metadata and the deployment envelope.
const REPLICATION_BYTES: usize = super::super::MAX_MESSAGE_BYTES / 2;

impl Disk {
    fn log_entries(
        &self,
        range: impl RangeBounds<u64>,
        wire_limit: Option<usize>,
    ) -> Result<Vec<Entry>> {
        let read = self.db.begin_read()?;
        let log = read.open_table(LOG)?;
        let mut bodies = None;
        let mut entries = Vec::new();
        let mut bytes = 0;
        let mut next = None;
        for row in log.range(range)? {
            let (index, value) = row?;
            let index = index.value();
            let value = value.value();
            ensure!(
                next.is_none_or(|expected| index == expected),
                "gap in stored Raft log"
            );
            let record: LogRecord = postcard::from_bytes(value)?;
            let entry_bytes = value.len()
                + match &record {
                    LogRecord::Body { bytes, .. } => *bytes,
                    LogRecord::Inline(_) => 0,
                };
            if !entries.is_empty()
                && wire_limit.is_some_and(|limit| entry_bytes > limit.saturating_sub(bytes))
            {
                break;
            }
            let entry = match record {
                LogRecord::Inline(entry) => entry,
                LogRecord::Body { log_id, bytes } => {
                    let table = match &bodies {
                        Some(table) => table,
                        None => bodies.insert(Arc::new(read.open_table(LOG_BODIES)?)),
                    };
                    let cmd = LogCommand::Stored {
                        table: Arc::clone(table),
                        index,
                        bytes,
                    };
                    // Load outgoing bytes on this blocking reader, within the
                    // frame budget. Replay and apply only need the pinned reference.
                    let cmd = if wire_limit.is_some() {
                        LogCommand::Inline(cmd.resolve()?)
                    } else {
                        cmd
                    };
                    Entry {
                        log_id,
                        payload: EntryPayload::Normal(cmd),
                    }
                }
            };
            ensure!(entry.log_id.index == index, "invalid stored Raft log index");
            entries.push(entry);
            bytes += entry_bytes;
            next = index.checked_add(1);
        }
        Ok(entries)
    }

    fn write_entries(&self, entries: Vec<Entry>) -> Result<()> {
        if entries.is_empty() {
            return Ok(());
        }
        let mut tx = self.db.begin_write()?;
        tx.set_durability(redb::Durability::None)?;
        {
            let mut meta = tx.open_table(META)?;
            let mut log = tx.open_table(LOG)?;
            let mut last = get::<LogId>(&meta, "last")?;
            for entry in entries {
                ensure!(
                    entry.log_id.index
                        == last
                            .map_or(Some(0), |id| id.index.checked_add(1))
                            .context("Raft log index overflow")?,
                    "non-consecutive Raft append"
                );
                let log_id = entry.log_id;
                let record = match &entry.payload {
                    EntryPayload::Normal(cmd) if cmd.bytes() > INLINE_COMMAND_BYTES => {
                        let body = postcard::to_allocvec(cmd)?;
                        tx.open_table(LOG_BODIES)?
                            .insert(log_id.index, body.as_slice())?;
                        LogRecord::Body {
                            log_id,
                            bytes: body.len(),
                        }
                    }
                    _ => LogRecord::Inline(entry),
                };
                log.insert(log_id.index, postcard::to_allocvec(&record)?.as_slice())?;
                last = Some(log_id);
            }
            set(&mut meta, "last", &last.unwrap())?;
        }
        tx.commit()?;
        Ok(())
    }

    async fn read_metadata<T: DeserializeOwned + Send + 'static>(
        &self,
        key: &'static str,
    ) -> io::Result<Option<T>> {
        let db = self.db.clone();
        blocking(move || get(&db.begin_read()?.open_table(META)?, key)).await
    }
}

impl RaftLogReader<TypeConfig> for Disk {
    async fn try_get_log_entries<R: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: R,
    ) -> io::Result<Vec<Entry>> {
        let disk = self.clone();
        let bounds = (range.start_bound().cloned(), range.end_bound().cloned());
        blocking(move || disk.log_entries(bounds, None)).await
    }

    async fn limited_get_log_entries(&mut self, start: u64, end: u64) -> io::Result<Vec<Entry>> {
        let disk = self.clone();
        blocking(move || disk.log_entries(start..end, Some(REPLICATION_BYTES))).await
    }

    async fn read_vote(&mut self) -> io::Result<Option<VoteOf<TypeConfig>>> {
        self.read_metadata("vote").await
    }
}

impl RaftLogStorage<TypeConfig> for Disk {
    type LogReader = Self;

    async fn get_log_reader(&mut self) -> Self {
        self.clone()
    }

    async fn get_log_state(&mut self) -> io::Result<LogState<TypeConfig>> {
        let db = self.db.clone();
        blocking(move || {
            let meta = db.begin_read()?.open_table(META)?;
            Ok(LogState {
                last_log_id: get(&meta, "last")?,
                last_purged_log_id: get(&meta, "purged")?,
            })
        })
        .await
    }

    async fn save_vote(&mut self, vote: &VoteOf<TypeConfig>) -> io::Result<()> {
        let db = self.db.clone();
        let vote = *vote;
        blocking(move || {
            let tx = db.begin_write()?;
            set(&mut tx.open_table(META)?, "vote", &vote)?;
            tx.commit()?;
            Ok(())
        })
        .await
    }

    async fn save_committed(&mut self, committed: Option<LogId>) -> io::Result<()> {
        let Some(committed) = committed else {
            return Ok(());
        };
        // OpenRaft awaits this call before submitting apply or the next commit
        // cursor. This flush is the replay boundary for the unflushed applied view.
        let db = self.db.clone();
        blocking(move || {
            let tx = db.begin_write()?;
            set(&mut tx.open_table(META)?, "committed", &committed)?;
            tx.commit()?;
            Ok(())
        })
        .await
    }

    async fn read_committed(&mut self) -> io::Result<Option<LogId>> {
        self.read_metadata("committed").await
    }

    async fn append<I>(&mut self, entries: I, callback: IOFlushed<TypeConfig>) -> io::Result<()>
    where
        I: IntoIterator<Item = Entry> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let disk = self.clone();
        let entries = entries.into_iter().collect();
        let (readable, submitted) = tokio::sync::oneshot::channel();
        let worker = tokio::task::spawn_blocking(move || {
            let result = (|| -> Result<()> {
                disk.write_entries(entries)?;
                // Holding the next writer before publishing readiness orders this
                // flush before every subsequent append, vote or truncation.
                // Readers can already replicate the new redb MVCC view.
                let flush = disk.db.begin_write()?;
                let _ = readable.send(());
                flush.commit()?;
                Ok(())
            })();
            callback.io_completed(
                result
                    .as_ref()
                    .map(|_| ())
                    .map_err(|e| io::Error::other(e.to_string())),
            );
            result.map_err(io::Error::other)
        });
        match submitted.await {
            Ok(()) => Ok(()),
            Err(_) => worker.await.map_err(io::Error::other)?,
        }
    }

    async fn truncate_after(&mut self, last_log_id: Option<LogId>) -> io::Result<()> {
        let db = self.db.clone();
        blocking(move || {
            let tx = db.begin_write()?;
            {
                let mut meta = tx.open_table(META)?;
                let keep = last_log_id.map(|id| id.index);
                if keep >= get::<LogId>(&meta, "last")?.map(|id| id.index) {
                    return Ok(());
                }
                ensure!(
                    keep >= get::<LogId>(&meta, "committed")?.map(|id| id.index)
                        && keep >= get::<LogId>(&meta, "applied")?.map(|id| id.index),
                    "attempt to truncate committed Raft history"
                );
                let mut log = tx.open_table(LOG)?;
                if let Some(id) = last_log_id {
                    tx.open_table(LOG_BODIES)?.retain_in(
                        (
                            std::ops::Bound::Excluded(id.index),
                            std::ops::Bound::Unbounded,
                        ),
                        |_, _| false,
                    )?;
                    log.retain_in(
                        (
                            std::ops::Bound::Excluded(id.index),
                            std::ops::Bound::Unbounded,
                        ),
                        |_, _| false,
                    )?;
                    set(&mut meta, "last", &id)?;
                } else {
                    tx.open_table(LOG_BODIES)?.retain(|_, _| false)?;
                    log.retain(|_, _| false)?;
                    meta.remove("last")?;
                }
            }
            tx.commit()?;
            Ok(())
        })
        .await
    }

    async fn purge(&mut self, log_id: LogId) -> io::Result<()> {
        let db = self.db.clone();
        blocking(move || {
            let tx = db.begin_write()?;
            {
                let mut meta = tx.open_table(META)?;
                ensure!(
                    Some(log_id.index) <= get::<LogId>(&meta, "applied")?.map(|id| id.index),
                    "attempt to purge unapplied Raft history"
                );
                if get::<LogId>(&meta, "purged")?.is_some_and(|id| id.index >= log_id.index) {
                    return Ok(());
                }
                tx.open_table(LOG)?
                    .retain_in(..=log_id.index, |_, _| false)?;
                tx.open_table(LOG_BODIES)?
                    .retain_in(..=log_id.index, |_, _| false)?;
                set(&mut meta, "purged", &log_id)?;
                if get::<LogId>(&meta, "last")?.is_none_or(|id| id.index <= log_id.index) {
                    set(&mut meta, "last", &log_id)?;
                }
            }
            tx.commit()?;
            Ok(())
        })
        .await
    }
}
