//! The journal is the source of truth. A Turso writer directory is always
//! disposable, including after an ambiguous COMMIT or a change of term.
use super::*;

pub(crate) struct Record {
    pub index: u64,
    pub meta: Meta,
}

use super::journal_db::{Connection, params};
use prost::Message as _;
use raft::{
    GetEntriesContext, RaftState, Storage, StorageError,
    prelude::{Entry, EntryType, HardState, Snapshot},
};
use std::{fs::File, io::Write, sync::Mutex};

#[derive(Clone)]
pub(super) struct Journal {
    sql: Arc<Mutex<Connection>>,
    points: Arc<Mutex<Points>>,
    materializer: Arc<Mutex<Option<Connection>>>,
    pub timing: Arc<Timing>,
    path: PathBuf,
    voters: u64,
    pub(super) bootstrap: Option<VotingState>,
    guard: Option<Arc<repair::Guard>>,
    // In-flight blocking copies can outlive the async worker.
    pub(super) directory_lock: Option<Arc<File>>,
}

struct Points {
    reader: Connection,
    recent: Option<(String, std::ops::RangeInclusive<u64>, u64)>,
}

fn storage(e: impl std::fmt::Display) -> raft::Error {
    StorageError::Other(Box::new(std::io::Error::other(e.to_string()))).into()
}

type Materialized = (Arc<tempfile::TempDir>, Option<(u64, Meta)>);

#[cfg(test)]
#[test]
fn dispatch_does_not_make_an_unsynced_entry_durable() -> Result<()> {
    let root = tempfile::tempdir()?;
    let journal = Journal::open(root.path(), 3, b"test")?;
    // A deferred constraint fails specifically at COMMIT, after dispatch.
    journal.sql.lock().unwrap().execute_batch(
        "PRAGMA foreign_keys=ON;
         CREATE TABLE parent(id INTEGER PRIMARY KEY);
         CREATE TABLE child(id INTEGER REFERENCES parent(id) DEFERRABLE INITIALLY DEFERRED);
         CREATE TRIGGER reject_commit AFTER INSERT ON log BEGIN
             INSERT INTO child VALUES(new.i);
         END;",
    )?;
    let entry = Entry {
        index: 1,
        term: 1,
        ..Default::default()
    };
    let mut dispatched = false;
    let result = journal.save_with(&[entry], None, || dispatched = true);
    assert!(dispatched);
    assert!(result.is_err());
    assert_eq!(journal.last_index()?, 0);
    assert_eq!(journal.hard()?.commit, 0);
    drop(journal);
    let reopened = Journal::open(root.path(), 3, b"test")?;
    assert_eq!(reopened.last_index()?, 0);
    assert_eq!(reopened.hard()?.commit, 0);
    Ok(())
}

impl Journal {
    pub fn open(root: &Path, voters: u64, identity: &[u8]) -> Result<Self> {
        let path = root.join("raft.sqlite");
        let mut sql = Connection::open(&path)?;
        // Ordinary, single-entry commits are read directly from the log.
        // Keep them out of both checkpoint and multipart lookup indexes so
        // their inserts do not dirty two extra index pages on every voter.
        // Keep image and final in the bases key even though they are fixed.
        // Otherwise the planner can prefer names and walks every newer commit to
        // find the last checkpoint when there are no planner statistics.
        sql.execute_batch("CREATE TABLE IF NOT EXISTS state(singleton INTEGER PRIMARY KEY CHECK(singleton=1),
                identity BLOB NOT NULL, hard BLOB NOT NULL, floor INTEGER NOT NULL DEFAULT 0, floor_term INTEGER NOT NULL DEFAULT 0);
            CREATE TABLE IF NOT EXISTS log(i INTEGER PRIMARY KEY, term INTEGER NOT NULL, entry BLOB NOT NULL,
                name TEXT, stamp INTEGER, image INTEGER, final INTEGER, part INTEGER, batch BLOB, export INTEGER, trim_to INTEGER, meta BLOB, rev INTEGER);
            CREATE TABLE IF NOT EXISTS checkpoint_pages(name TEXT NOT NULL,page INTEGER NOT NULL,data BLOB NOT NULL,
                PRIMARY KEY(name,page));
            CREATE INDEX IF NOT EXISTS revisions ON log(name,final,rev,i);
            CREATE INDEX IF NOT EXISTS bases ON log(name,image,final,i) WHERE image=1 AND final=1;
            CREATE INDEX IF NOT EXISTS names ON log(name,final,i);
            CREATE INDEX IF NOT EXISTS batches ON log(batch,part) WHERE image=1 OR final=0 OR part>0;
            CREATE INDEX IF NOT EXISTS membership_log ON log(i) WHERE name IS NULL AND meta IS NOT NULL;
            CREATE INDEX IF NOT EXISTS uploads ON log(i) WHERE export=1;")?;
        let tx = sql.transaction()?;
        tx.execute(
            "INSERT OR IGNORE INTO state(singleton,identity,hard) VALUES(1,?,x'')",
            params![identity],
        )?;
        let prior: Vec<u8> = tx.query_row("SELECT identity FROM state", [], |r| r.get(0))?;
        ensure!(
            prior == identity,
            "Raft node identity, membership, encryption key or storage changed"
        );
        tx.commit()?;
        crate::local_publication::open_directory(root)?.sync_all()?;
        let this = Self {
            sql: Arc::new(Mutex::new(sql)),
            timing: Default::default(),
            materializer: Default::default(),
            points: Arc::new(Mutex::new(Points {
                recent: None,
                reader: Connection::read(&path)?,
            })),
            path,
            voters,
            bootstrap: None,
            guard: None,
            directory_lock: None,
        };
        let committed = this.initial_state()?.hard_state.commit;
        ensure!(
            committed <= this.last_index()? && this.first_index()? <= committed + 1,
            "invalid committed Raft range"
        );
        Ok(this)
    }

    // A membership record is a nameless log entry with ConfState metadata.
    // Only records covered by the durable HardState can affect elections.
    pub(super) fn membership(&self) -> Result<Option<VotingState>> {
        let Some(initial) = self.bootstrap else {
            return Ok(None);
        };
        let c = self.reader()?;
        let committed = hard_state(&c)?.commit;
        let last: Option<(u64,Vec<u8>)> = c.query_opt(
            "SELECT i,meta FROM log WHERE name IS NULL AND meta IS NOT NULL AND i<=? ORDER BY i DESC LIMIT 1",
            params![committed], |r| Ok((r.get(0)?, r.get(1)?))
        )?;
        match last {
            None => Ok(Some(initial)),
            Some((i, bytes)) => VotingState::decode(i, &bytes, self.voters).map(Some),
        }
    }

    pub fn attach_guard(&mut self, guard: repair::Guard) -> Result<()> {
        guard.observe(&self.hard()?)?;
        self.guard = Some(Arc::new(guard));
        Ok(())
    }
    pub fn guarded(&self) -> bool {
        self.guard.is_some()
    }

    // Readers never run RawNode. A replacement must not overwrite a voter.
    pub(super) fn replace_reader(
        &self,
        key: hmac::Hmac<sha2::Sha256>,
        stream: impl std::io::Read,
    ) -> Result<HardState> {
        ensure!(self.voters == 0, "refusing to replace a voter");
        let mut conn = self.sql.lock().unwrap();
        let old = hard_state(&conn)?;
        repair::receive_into(&mut conn, &old, key, stream)
    }

    pub fn reader(&self) -> Result<Connection> {
        let conn = Connection::read(&self.path)?;
        conn.execute_batch("BEGIN")?;
        Ok(conn)
    }

    pub fn save(&self, entries: &[Entry], hard: Option<&HardState>) -> Result<()> {
        self.save_with(entries, hard, || {})
    }

    // Run the leader's non-blocking dispatch only after taking the writer
    // reservation and validating the entries. The hook must not access the journal.
    pub(super) fn save_with(
        &self,
        entries: &[Entry],
        hard: Option<&HardState>,
        before_sync: impl FnOnce(),
    ) -> Result<()> {
        if entries.is_empty() && hard.is_none() {
            return Ok(());
        }
        let mut conn = self.sql.lock().unwrap();
        // Acquire the writer reservation before reading hard state. A
        // deferred read-to-write upgrade can fail immediately on contention,
        // bypassing the busy timeout.
        let tx = conn.writer()?;
        let old = hard_state(&tx)?;
        if let Some(first) = entries.first() {
            ensure!(
                first.index > old.commit,
                "cannot overwrite committed Raft history"
            );
            tx.prepare("DELETE FROM log WHERE i>=?")?
                .execute(params![first.index])?;
            for e in entries {
                insert_entry(&tx, e)?;
            }
        }
        if let Some(h) = hard {
            ensure!(
                h.term >= old.term && h.commit >= old.commit,
                "Raft hard state regressed"
            );
            tx.prepare("UPDATE state SET hard=?")?
                .execute(params![h.encode_to_vec()])?;
            if h.commit > old.commit {
                let floor: u64 = tx
                    .prepare("SELECT coalesce(max(trim_to),0) FROM log WHERE i>? AND i<=?")?
                    .query_row(params![old.commit, h.commit], |r| r.get(0))?;
                let prior: u64 = tx
                    .prepare("SELECT floor FROM state")?
                    .query_row([], |r| r.get(0))?;
                if floor > prior {
                    ensure!(floor < h.commit, "unsafe journal boundary");
                    let heads = checkpoint::fold(&tx, prior, floor)?;
                    tx.execute(
                        "UPDATE state SET floor=?1, floor_term=(SELECT term FROM log WHERE i=?1)",
                        params![floor],
                    )?;
                    // Only a newly folded image can retire an older prefix.
                    // Never rescan all retained databases on every trim.
                    tx.execute(
                        "DELETE FROM log WHERE i>? AND i<=? AND name IS NULL AND meta IS NULL",
                        params![prior, floor],
                    )?;
                    // Preserve the last folded configuration across restarts and
                    // signed repair snapshots. A later configuration may be
                    // uncommitted and can still be overwritten.
                    tx.execute(
                        "DELETE FROM log WHERE name IS NULL AND meta IS NOT NULL AND i < (
                         SELECT max(i) FROM log WHERE name IS NULL AND meta IS NOT NULL AND i<=?)",
                        params![floor],
                    )?;
                    for (name, head) in heads {
                        tx.prepare("DELETE FROM log WHERE name=? AND i<?")?
                            .execute(params![name, head])?;
                    }
                }
            }
        }
        before_sync();
        let started = std::time::Instant::now();
        let result = tx.commit();
        self.timing.journal_sync.record(started);
        result?;
        // Publish no vote until both stores agree. No extra guard I/O on ordinary commits.
        if let Some(h) = hard
            && (h.term, h.vote) != (old.term, old.vote)
            && let Some(guard) = &self.guard
        {
            guard.observe(h)?;
        }
        Ok(())
    }

    pub fn hard(&self) -> Result<HardState> {
        hard_state(&self.sql.lock().unwrap())
    }

    pub fn latest(&self, name: &str) -> Result<Option<(u64, Meta)>> {
        let c = self.reader()?;
        latest(&c, name, hard_state(&c)?.commit)
    }

    // The status watch advances only after persistence. Limit the lookup to
    // that committed prefix, even if a newer entry has already been staged.
    // Use the existing read-only journal connection and its statement cache.
    pub(super) fn view_is_current(&self, name: &str, index: u64, committed: u64) -> Result<bool> {
        let points = self.points.lock().unwrap();
        let latest: Option<u64> = points.reader.query_opt(
            "SELECT i FROM log WHERE name=? AND final=1 AND i<=? ORDER BY i DESC LIMIT 1",
            params![name, committed],
            |row| row.get(0),
        )?;
        Ok(latest == Some(index))
    }

    pub fn timestamp(&self) -> Result<u64> {
        let c = self.reader()?;
        c.query_row("SELECT coalesce(max(stamp),0) FROM log", [], |r| r.get(0))
    }

    // Each proposal may contain a group of SQL commits. Return the point
    // for this receipt, never a later write that raced the HTTP response.
    pub fn point(&self, name: &str, revision: u64) -> Result<Option<u64>> {
        // A committed entry is immutable. Cache only the range proved by
        // this lower-bound query, never the intervening base or a later group.
        let mut points = self.points.lock().unwrap();
        if let Some((store, range, stamp)) = &points.recent
            && name == store
            && range.contains(&revision)
        {
            return Ok(Some(*stamp));
        }
        let c = points.reader.transaction()?;
        let first: Option<(bool, u64,u64)> = c.prepare(
            "SELECT image,stamp,rev FROM log WHERE name=? AND final=1 AND rev>=? AND i<=? ORDER BY rev,i LIMIT 1"
        )?.query_opt(
            params![name,revision,hard_state(&c)?.commit], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?))
        )?;
        drop(c);
        let Some((false, stamp, end)) = first else {
            return Ok(None);
        };
        if end > revision {
            points.recent = Some((name.into(), revision..=end, stamp));
        }
        Ok(Some(stamp))
    }

    // A new leader scans the last record per database once. Subsequent
    // scheduler iterations only inspect changes since the last commit.
    pub fn changed(&self, after: u64, through: u64) -> Result<Vec<Meta>> {
        let c = self.reader()?;
        let mut q = c.prepare(
            "SELECT meta FROM log WHERE i IN (
            SELECT max(i) FROM log WHERE final=1 AND i>? AND i<=? GROUP BY name)",
        )?;
        let mut rows = q.query(params![after, through])?;
        let mut changes = Vec::new();
        while let Some(row) = rows.next()? {
            changes.push(serde_json::from_slice(row.blob(0)?)?);
        }
        Ok(changes)
    }

    // Read only the newest committed position per store and intervening
    // images. A high commit rate must not turn one tick into many uploads.
    // The last returned index acknowledges every store through that point.
    pub fn exports(&self, after: u64, through: u64) -> Result<Vec<Record>> {
        const LIMIT: u64 = 512;
        let c = self.reader()?;
        ensure!(
            through <= hard_state(&c)?.commit,
            "uncommitted archive request"
        );
        let mut statement = c.prepare(
            "SELECT i,meta FROM log WHERE i IN (
                SELECT max(i) FROM log WHERE i>?1 AND i<=?2 AND export=1 GROUP BY name
                UNION
                SELECT i FROM log WHERE i>?1 AND i<=?2 AND export=1 AND image=1
             ) ORDER BY i LIMIT ?3",
        )?;
        let mut collect = |end| -> Result<Vec<Record>> {
            let mut rows = statement.query(params![after, end, LIMIT + 1])?;
            let mut records = Vec::new();
            while let Some(r) = rows.next()? {
                records.push(Record {
                    index: r.get(0)?,
                    meta: serde_json::from_slice(r.blob(1)?)?,
                });
            }
            Ok(records)
        };
        let records = collect(through)?;
        if records.len() <= LIMIT as usize {
            return Ok(records);
        }
        // Truncating *after* grouping can skip A in A, B1..B512, A.
        // On overflow reserve a slot for every image and one for each
        // store's first interval. Repeated writes consume no extra slots.
        // Then coalesce only within that prefix, in the same snapshot.
        let end: u64 = c.query_row(
            "SELECT i FROM (
                SELECT min(i) AS i FROM log WHERE i>?1 AND i<=?2 AND export=1 AND image=0 GROUP BY name
                UNION ALL
                SELECT i FROM log WHERE i>?1 AND i<=?2 AND export=1 AND image=1
             ) ORDER BY i LIMIT 1 OFFSET ?3",
            params![after, through, LIMIT - 1],
            |r| r.get(0),
        )?;
        collect(end)
    }

    // Never reuse a writer's private files after a crash or election. Read
    // one journal snapshot and materialize exactly its committed prefix.
    pub fn materialize(
        &self,
        name: &str,
        scratch: &Path,
        cache: Option<service::View>,
    ) -> Result<Materialized> {
        self.materialize_at(name, scratch, cache, u64::MAX)
    }

    pub(super) fn materialize_at(
        &self,
        name: &str,
        scratch: &Path,
        cache: Option<service::View>,
        through: u64,
    ) -> Result<Materialized> {
        // Keep one idle connection with its prepared statements, never a
        // snapshot. Concurrent refreshes need not wait behind file copies.
        let idle = self.materializer.lock().unwrap().take();
        let mut conn = match idle {
            Some(conn) => conn,
            None => Connection::read(&self.path)?,
        };
        let tx = conn.transaction()?;
        let result = Self::copy_snapshot(&tx, name, scratch, cache, through)?;
        tx.commit()?;
        let previous = self.materializer.lock().unwrap().replace(conn);
        drop(previous);
        Ok(result)
    }

    fn copy_snapshot(
        c: &Connection,
        name: &str,
        scratch: &Path,
        cache: Option<service::View>,
        through: u64,
    ) -> Result<Materialized> {
        use std::io::{Seek, SeekFrom};
        let fresh = || tempfile::tempdir_in(scratch).map(Arc::new);
        let Some((end, last)) = latest(c, name, hard_state(c)?.commit.min(through))? else {
            return Ok((fresh()?, None));
        };
        let (start,base)=fetch(c,"SELECT i,meta FROM log WHERE name=? AND i<=? AND final=1 AND image=1 ORDER BY i DESC LIMIT 1",params![name,end])?.context("missing committed base")?;
        // An older reader pins an immutable prefix. It can share both
        // inodes across refreshes until a new base replaces this generation.
        let (dir, start, mut log, mut cursor) = if let Some(old) = cache
            && old.index >= start
            && old.index <= end
            && old.owner == base.owner
        {
            let mut log = File::options()
                .write(true)
                .open(old.dir.path().join("main.db-log"))?;
            ensure!(
                log.metadata()?.len() >= old.cursor.offset,
                "truncated reader prefix"
            );
            // A failed refresh may have left a partial, never-exposed suffix.
            log.set_len(old.cursor.offset)?;
            log.seek(SeekFrom::Start(old.cursor.offset))?;
            (old.dir, old.index, log, old.cursor)
        } else {
            let dir = fresh()?;
            let installed = checkpoint::materialize(
                c,
                name,
                start,
                File::create_new(dir.path().join("main.db"))?,
            )?;
            ensure!(installed.batch == base.batch, "wrong checkpoint installed");
            let mut log = File::create_new(dir.path().join("main.db-log"))?;
            let cursor = base.cursor()?;
            log.write_all(&cursor.header)?;
            (dir, start, log, cursor)
        };
        let mut statement = c.prepare(
            "SELECT entry FROM log WHERE name=? AND i>? AND i<=? AND final=1 ORDER BY i",
        )?;
        let mut rows = statement.query(params![name, start, end])?;
        while let Some(row) = rows.next()? {
            let entry = Entry::decode(row.blob(0)?)?;
            let (m, data) = split(&entry.data)?;
            ensure!(
                m.owner == last.owner
                    && m.after.as_deref() == Some(cursor.to_bytes().as_slice())
                    && m.last,
                "broken committed native log chain"
            );
            if m.part == 0 {
                log.write_all(data)?;
            } else {
                visit_batch(c, &m, |bytes| Ok(log.write_all(bytes)?))?;
            }
            cursor = m.cursor()?;
        }
        ensure!(
            base.owner == last.owner
                && cursor == last.cursor()?
                && log.metadata()?.len() == cursor.offset,
            "committed native log is incomplete"
        );
        Ok((dir, Some((end, last))))
    }
}

pub(super) fn insert_entry(tx: &Connection, e: &Entry) -> Result<()> {
    let raw = e.encode_to_vec();
    if e.get_entry_type() == EntryType::EntryConfChangeV2 {
        ensure!(!e.context.is_empty(), "missing Raft configuration");
        tx.execute(
            "INSERT INTO log(i,term,entry,meta) VALUES(?,?,?,?)",
            params![e.index, e.term, raw, e.context.as_slice()],
        )?;
    } else if e.data.is_empty() {
        tx.execute(
            "INSERT INTO log(i,term,entry) VALUES(?,?,?)",
            params![e.index, e.term, raw],
        )?;
    } else {
        let (m, _) = split(&e.data)?;
        tx.prepare("INSERT INTO log VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)")?
            .execute(params![
                e.index,
                e.term,
                raw,
                m.name,
                m.stamp,
                m.after.is_none(),
                m.last,
                m.part,
                m.batch.as_bytes(),
                m.export && m.last,
                m.trim,
                serde_json::to_vec(&m)?,
                m.receipt.map(|r| r.revision)
            ])?;
    }
    Ok(())
}

pub(super) fn hard_state(c: &Connection) -> Result<HardState> {
    let bytes: Vec<u8> = c
        .prepare("SELECT hard FROM state")?
        .query_row([], |r| r.get(0))?;
    Ok(HardState::decode(&bytes[..])?)
}
fn latest(c: &Connection, name: &str, end: u64) -> Result<Option<(u64, Meta)>> {
    fetch(
        c,
        "SELECT i,meta FROM log WHERE name=? AND final=1 AND i<=? ORDER BY i DESC LIMIT 1",
        params![name, end],
    )
}
pub(super) fn fetch<const N: usize>(
    c: &Connection,
    sql: &'static str,
    args: [&dyn journal_db::Bind; N],
) -> Result<Option<(u64, Meta)>> {
    let result: Option<(u64, Vec<u8>)> = c.query_opt(sql, args, |r| Ok((r.get(0)?, r.get(1)?)))?;
    result
        .map(|(i, e)| Ok((i, serde_json::from_slice(&e)?)))
        .transpose()
}
pub(super) fn visit_batch(
    c: &Connection,
    m: &Meta,
    mut visit: impl FnMut(&[u8]) -> Result<()>,
) -> Result<()> {
    // Match the batches index. The first part of a multipart delta has
    // part=0 and final=0, while the last has final=1 and part>0.
    let mut q = c.prepare(
        "SELECT entry FROM log WHERE batch=? AND part<=?
         AND (image=1 OR final=0 OR part>0) ORDER BY part",
    )?;
    let mut rows = q.query(params![m.batch.as_bytes(), m.part])?;
    let mut part = 0;
    while let Some(row) = rows.next()? {
        let entry = Entry::decode(row.blob(0)?)?;
        visit(checked_part(&entry, m, part)?)?;
        part += 1;
    }
    ensure!(part == m.part + 1, "incomplete snapshot");
    Ok(())
}

fn checked_part<'a>(entry: &'a Entry, m: &Meta, part: u64) -> Result<&'a [u8]> {
    let (meta, data) = split(&entry.data)?;
    ensure!(
        meta.batch == m.batch
            && meta.part == part
            && meta.name == m.name
            && meta.owner == m.owner
            && meta.checkpoint == m.checkpoint
            && meta.last == (part == m.part)
            && (meta.end == m.end || (m.after.is_some() && !meta.last))
            && meta.after == m.after
            && meta.receipt == m.receipt
            && (!meta.last || m.stamp == meta.stamp),
        "invalid journal batch"
    );
    Ok(data)
}

impl Storage for Journal {
    fn initial_state(&self) -> raft::Result<RaftState> {
        Ok(RaftState::new(
            self.hard().map_err(storage)?,
            match self.membership().map_err(storage)? {
                Some(state) => state.conf(self.voters),
                None => ((1..=self.voters).collect::<Vec<_>>(), vec![]).into(),
            },
        ))
    }
    fn entries(
        &self,
        low: u64,
        high: u64,
        max: impl Into<Option<u64>>,
        _: GetEntriesContext,
    ) -> raft::Result<Vec<Entry>> {
        if low < self.first_index()? {
            return Err(StorageError::Compacted.into());
        }
        let limit = max.into().unwrap_or(u64::MAX);
        let conn = self.sql.lock().unwrap();
        let mut s = conn
            .prepare("SELECT entry FROM log WHERE i>=? AND i<? ORDER BY i")
            .map_err(storage)?;
        let mut rows = s.query(params![low, high]).map_err(storage)?;
        let mut bytes = 0;
        let mut v = Vec::new();
        while let Some(row) = rows.next().map_err(storage)? {
            let raw = row.blob(0).map_err(storage)?;
            bytes += raw.len() as u64;
            if !v.is_empty() && bytes > limit {
                break;
            }
            let e = Entry::decode(raw).map_err(storage)?;
            if e.index != low + v.len() as u64 {
                return Err(StorageError::Unavailable.into());
            }
            v.push(e);
        }
        if v.is_empty() && low < high {
            return Err(StorageError::Unavailable.into());
        }
        Ok(v)
    }
    fn first_index(&self) -> raft::Result<u64> {
        self.sql
            .lock()
            .unwrap()
            .query_row("SELECT floor+1 FROM state", [], |r| r.get(0))
            .map_err(storage)
    }
    fn last_index(&self) -> raft::Result<u64> {
        self.sql
            .lock()
            .unwrap()
            .query_row(
                "SELECT max(floor,coalesce((SELECT max(i) FROM log),0)) FROM state",
                [],
                |r| r.get(0),
            )
            .map_err(storage)
    }
    fn term(&self, i: u64) -> raft::Result<u64> {
        let c = self.sql.lock().unwrap();
        let (floor, t): (u64, u64) = c
            .query_row("SELECT floor,floor_term FROM state", [], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })
            .map_err(storage)?;
        if i == floor {
            return Ok(t);
        }
        if i < floor {
            return Err(StorageError::Compacted.into());
        }
        c.query_opt("SELECT term FROM log WHERE i=?", params![i], |r| r.get(0))
            .map_err(storage)?
            .ok_or(StorageError::Unavailable.into())
    }
    fn snapshot(&self, _: u64, _: u64) -> raft::Result<Snapshot> {
        // Fixed voters retain each missing peer's suffix. Guarded disk
        // replacement completes before this voter's RawNode starts.
        Err(StorageError::SnapshotTemporarilyUnavailable.into())
    }
}

#[test]
fn grouped_receipt_cache_stops_at_group_and_database_boundaries() -> Result<()> {
    let root = tempfile::tempdir()?;
    let journal = Journal::open(root.path(), 3, &[0; 32])?;
    {
        let c = journal.sql.lock().unwrap();
        c.execute_batch(
            "INSERT INTO log(i,term,entry,name,stamp,image,final,rev) VALUES
            (1,1,x'00','a',1,1,1,1),
            (2,1,x'00','a',2,0,1,4),
            (3,1,x'00','a',3,0,1,9),
            (4,1,x'00','b',4,0,1,9),
            (5,1,x'00','a',5,0,1,12)",
        )?;
        c.execute(
            "UPDATE state SET hard=?",
            params![
                HardState {
                    term: 1,
                    commit: 4,
                    ..Default::default()
                }
                .encode_to_vec()
            ],
        )?;
    }
    for (name, revision, expected) in [
        ("a", 6, Some(3)),
        ("a", 9, Some(3)),
        ("a", 10, None),
        ("a", 4, Some(2)),
        ("a", 1, None),
        ("a", 2, Some(2)),
        ("b", 3, Some(4)),
        ("a", 5, Some(3)),
    ] {
        assert_eq!(journal.point(name, revision)?, expected);
    }
    Ok(())
}

#[cfg(test)]
#[test]
fn view_freshness_is_specific_to_committed_complete_records_for_one_database() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let journal = Journal::open(dir.path(), 3, b"view")?;
    let name = "/sql/notes";
    assert!(!journal.view_is_current(name, 1, 1)?);
    journal.sql.lock().unwrap().execute_batch(
        "INSERT INTO log(i,term,entry,name,final) VALUES
          (1,1,x'','/sql/notes',1),
          (2,1,x'','/sql/other',1),
          (3,1,x'','/sql/notes',0),
          (4,1,x'','/sql/notes',1);",
    )?;
    // An unrelated record and a partial batch cannot change the view.
    // Nor can the already-persisted final record until it is committed.
    for committed in 1..=3 {
        assert!(journal.view_is_current(name, 1, committed)?);
    }
    assert!(!journal.view_is_current(name, 1, 4)?);
    assert!(journal.view_is_current(name, 4, 4)?);
    assert!(journal.view_is_current("/sql/other", 2, 4)?);
    Ok(())
}
