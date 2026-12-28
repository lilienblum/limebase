//! One or three voters, optional Raft learners and independent read replicas.
//! Replicate the encrypted result of execution, never replay application SQL.
use crate::{Database, Receipt, cluster::DatabaseName, sql::QueryLimits};
use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::{
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use turso::core::mvcc::replication::{MvccLogCursor, MvccLogRead};
use uuid::Uuid;

mod backup;
mod checkpoint;
mod consensus;
mod membership;
mod native;
use membership::VotingState;
pub use membership::{Membership, MembershipState};
pub use native::{ClusterDatabase, ClusterRows, NotLeader, ReplicaBehind};
use reqwest::Url;
pub(crate) mod projection;
mod reads;
mod repair;
mod replica;
mod service;
mod status;
pub use status::{NodeRole, NodeState, NodeStatus};
mod journal_db;
mod storage;
mod topology;
mod tracking;
use consensus::Group;
use storage::Journal;
pub(crate) use storage::Record;
pub use topology::{Endpoints, Topology};

/// Use a stable bootstrap origin for each machine. The order of peers does
/// not matter. A group has one preferred address shared by all its members.
/// Use [Topology] to move routes or change preference while running.
pub struct Config {
    pub cluster_id: Uuid,
    /// This machine's bootstrap origin, including scheme and port.
    pub address: Url,
    /// All eligible machine origins, including this one.
    pub peers: Vec<Url>,
    pub preferred: Url,
    pub directory: PathBuf,
    pub key: [u8; 32],
    /// Required when the roster contains multiple eligible machines.
    pub peer_secret: Option<[u8; 32]>,
    pub client_token: String,
    pub archive: Option<Database>,
    pub interval: Option<Duration>,
    pub prune: bool,
    pub limits: QueryLimits,
    pub databases: Vec<DatabaseName>,
}

struct LocalConfig {
    cluster_id: Uuid,
    id: u64,
    peers: Vec<reqwest::Url>,
    directory: PathBuf,
    key: [u8; 32],
    peer_secret: Option<[u8; 32]>,
    client_token: String,
    archive: Option<Database>,
    interval: Option<Duration>,
    prune: bool,
    limits: QueryLimits,
    databases: Vec<DatabaseName>,
}

/// An independent reader. Use the same cluster ID, voter origins,
/// database allowlist, encryption key and client token as the voters.
/// Each reader needs its own directory. It has no vote or archive credentials.
pub struct ReplicaConfig {
    pub cluster_id: Uuid,
    pub peers: Vec<reqwest::Url>,
    pub directory: PathBuf,
    pub key: [u8; 32],
    pub client_token: String,
    pub limits: QueryLimits,
    pub databases: Vec<DatabaseName>,
}

// Peer origins are validated before publication. Keep bearer credentials on that
// direct connection and never replay a forwarded application request.
fn peer_client(_origins: &[reqwest::Url]) -> reqwest::ClientBuilder {
    let builder = reqwest::Client::builder()
        .http2_prior_knowledge()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .connect_timeout(Duration::from_secs(2));
    // Local HTTP-only deployments do not require a platform trust store.
    // With any HTTPS origin use normal platform certificate verification.
    #[cfg(feature = "replication-tls")]
    if _origins.iter().all(|url| url.scheme() == "http") {
        return builder.tls_certs_only(std::iter::empty());
    }
    builder
}

fn now_micros() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_micros() as u64
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct Meta {
    pub name: String,
    pub owner: Uuid,
    pub stamp: u64,
    pub receipt: Option<Receipt>,
    pub after: Option<Vec<u8>>,
    pub end: Vec<u8>,
    pub batch: Uuid,
    pub part: u64,
    pub last: bool,
    pub export: bool,
    // Distinguish local log rotation from an independent full backup.
    #[serde(default)]
    pub incremental: bool,
    // Independent of archive format. Every Raft image after the seed is
    // relative to a specific previous physical checkpoint.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    checkpoint: Option<checkpoint::Checkpoint>,
    pub trim: u64,
    pub dirty: bool,
}
impl Meta {
    fn interval(&self) -> bool {
        self.after.is_some() || self.incremental
    }

    pub(crate) fn cursor(&self) -> Result<MvccLogCursor> {
        Ok(MvccLogCursor::from_bytes(&self.end)?)
    }
}
fn join(meta: &Meta, bytes: &[u8]) -> Result<Vec<u8>> {
    let header = serde_json::to_vec(meta)?;
    let mut buf = Vec::with_capacity(4 + header.len() + bytes.len());
    buf.extend_from_slice(&u32::try_from(header.len())?.to_le_bytes());
    buf.extend(header);
    buf.extend_from_slice(bytes);
    Ok(buf)
}
fn split(data: &[u8]) -> Result<(Meta, &[u8])> {
    ensure!(data.len() >= 4, "missing entry header");
    let n = u32::from_le_bytes(data[..4].try_into()?) as usize;
    let (header, body) = data[4..].split_at_checked(n).context("truncated entry")?;
    Ok((serde_json::from_slice(header)?, body))
}

// Lifetime counters remain readable even if the journal is stalled.
// Each stage has its own population. The phases overlap across voters.
#[derive(Default, Serialize)]
pub(crate) struct Stage {
    count: AtomicU64,
    total_us: AtomicU64,
    max_us: AtomicU64,
    over_10ms: AtomicU64,
    over_100ms: AtomicU64,
}
impl Stage {
    pub(crate) fn record(&self, start: std::time::Instant) {
        let us = start.elapsed().as_micros() as u64;
        self.total_us.fetch_add(us, Ordering::Relaxed);
        self.max_us.fetch_max(us, Ordering::Relaxed);
        if us >= 10_000 {
            self.over_10ms.fetch_add(1, Ordering::Relaxed);
        }
        if us >= 100_000 {
            self.over_100ms.fetch_add(1, Ordering::Relaxed);
        }
        self.count.fetch_add(1, Ordering::Relaxed);
    }
}
#[derive(Default, Serialize)]
pub(crate) struct Timing {
    read_index: Stage,
    pub(crate) native_sync: Stage,
    pub(crate) replication: Stage,
    journal_sync: Stage,
}

pub(crate) struct Feed {
    tracking: Arc<tracking::Tracking>,
    group: Group,
    term: u64,
    name: String,
    owner: Uuid,
    dirty: std::sync::atomic::AtomicBool,
    // A queued commit or detached checkpoint can outlive its HTTP request.
    pub(crate) pending: Arc<()>,
    cursor: std::sync::Mutex<Option<MvccLogCursor>>,
    // Keep all private files until the last statement drops its engine.
    _temp: Arc<tempfile::TempDir>,
}
impl Feed {
    pub(crate) fn timing(&self) -> &Timing {
        &self.group.journal.timing
    }
    fn meta(&self, receipt: Option<Receipt>, end: &MvccLogCursor) -> Meta {
        Meta {
            name: self.name.clone(),
            owner: self.owner,
            stamp: 0,
            receipt,
            after: None,
            end: end.to_bytes().to_vec(),
            batch: Uuid::new_v4(),
            part: 0,
            last: true,
            export: self.name.starts_with("/sql/"),
            incremental: false,
            checkpoint: None,
            trim: 0,
            dirty: self.dirty.load(Ordering::Acquire),
        }
    }
    pub(crate) async fn image(
        &self,
        end: MvccLogCursor,
        receipt: Option<Receipt>,
        export: bool,
    ) -> Result<u64> {
        let mut meta = self.meta(receipt, &end);
        meta.export |= export;
        meta.incremental = meta.export && !export;
        if export {
            meta.dirty = false;
        }
        let index = self.replicate_checkpoint(&mut meta).await?;
        *self.cursor.lock().unwrap() = Some(end);
        self.dirty.store(meta.dirty, Ordering::Release);
        Ok(index)
    }
    pub(crate) fn retire(&self) {
        let _ = self
            .group
            .events
            .try_send(consensus::Event::Retire(self.term));
    }
    pub(crate) fn resume(&self, conn: &turso::Connection, previous: &Meta) -> Result<bool> {
        let cursor = previous.cursor()?;
        if matches!(conn.read_mvcc_replication_log(&cursor,0)?,MvccLogRead::Batch{end,bytes} if bytes.is_empty()&&end==cursor)
        {
            *self.cursor.lock().unwrap() = Some(cursor);
            return Ok(true);
        }
        Ok(false)
    }
    pub(crate) async fn append(
        &self,
        conn: &turso::Connection,
        receipt: Receipt,
        application: bool,
    ) -> Result<bool> {
        let after = self
            .cursor
            .lock()
            .unwrap()
            .clone()
            .context("no committed image")?;
        // Turso exports complete, verified transactions. Raft can carry a
        // transaction over several entries because only the final entry
        // publishes the batch, its cursor and its receipt.
        // Raft will send one entry even when it exceeds max_size_per_msg.
        // Bound journal work per tick so a bulk write doesn't starve heartbeats.
        const PART: usize = consensus::MAX_PAYLOAD;
        let mut meta = self.meta(Some(receipt), &after);
        if application {
            self.dirty.store(true, Ordering::Release);
            meta.dirty = true;
        }
        meta.after = Some(after.to_bytes().to_vec());
        let mut end = after;
        loop {
            let mut read = conn.read_mvcc_replication_log(&end, PART)?;
            if let MvccLogRead::LimitExceeded { required_bytes } = read {
                // Retry only the indivisible frame, never the whole log.
                let size = usize::try_from(required_bytes)?;
                let reader = conn.clone();
                let cursor = end.clone();
                read = tokio::task::spawn_blocking(move || {
                    reader.read_mvcc_replication_log(&cursor, size)
                })
                .await??;
            }
            let MvccLogRead::Batch { end: next, bytes } = read else {
                anyhow::bail!("native replication boundary unavailable")
            };
            ensure!(!bytes.is_empty(), "empty transaction group");
            let at_tip = match conn.read_mvcc_replication_log(&next, 0)? {
                MvccLogRead::Batch { end, bytes } if bytes.is_empty() && end == next => true,
                MvccLogRead::LimitExceeded { .. } => false,
                _ => anyhow::bail!("incomplete transaction group"),
            };
            meta.end = next.to_bytes().to_vec();
            let mut remaining = Bytes::from(bytes);
            while !remaining.is_empty() {
                let part = remaining.split_to(PART.min(remaining.len()));
                meta.last = at_tip && remaining.is_empty();
                self.group.propose(self.term, meta.clone(), part).await?;
                meta.part += 1;
            }
            end = next;
            if at_tip {
                break;
            }
        }
        let rotate = end.offset >= 16 * 1024 * 1024;
        *self.cursor.lock().unwrap() = Some(end);
        Ok(rotate)
    }
}

/// Convert a CLI timestamp to the database's Unix microsecond timeline.
pub fn parse_time(value: &str) -> Result<u64> {
    if let Ok(n) = value.parse() {
        return Ok(n);
    }
    Ok(chrono::DateTime::parse_from_rfc3339(value)?
        .timestamp_micros()
        .try_into()?)
}

#[cfg(test)]
#[tokio::test]
async fn multipart_commits_are_invisible_until_complete() -> Result<()> {
    let root = tempfile::tempdir()?;
    let cfg = LocalConfig {
        id: 1,
        peers: vec!["http://127.0.0.1/".parse()?],
        cluster_id: Uuid::new_v4(),
        directory: root.path().into(),
        key: crate::tests::test_key(),
        peer_secret: None,
        client_token: "test".into(),
        archive: None,
        interval: None,
        prune: false,
        limits: Default::default(),
        databases: vec![],
    };
    let journal = Journal::open(root.path(), 1, b"test")?;
    let topology = Topology::new(Endpoints {
        voters: cfg.peers.clone(),
        preferred: cfg.peers[0].clone(),
        replicas: vec![],
    })?;
    let mut group = Group::start(&cfg, journal.clone(), String::new(), &topology)?;
    let term = tokio::time::timeout(Duration::from_secs(10), group.status.wait_for(|s| s.ready))
        .await??
        .term;
    let dir = Arc::new(tempfile::tempdir()?);
    let tracking = tracking::Tracking::new(dir.path())?;
    let db = Database::open_voter(dir.path(), cfg.key, tracking.clone()).await?;
    // Accumulate complete, flushed transactions without depending on the
    // scheduler to align large concurrent writers in the same group.
    let seed = db
        .execute("CREATE TABLE jobs(id INTEGER PRIMARY KEY, data BLOB)", ())
        .await?;
    let tx = db.begin().await?;
    let conn = tx.connection.clone();
    tx.rollback().await?;
    {
        let mut rows = conn.query("PRAGMA synchronous=FULL", ()).await?;
        while rows.next().await?.is_some() {}
    }
    let mut rows = conn.query("PRAGMA wal_checkpoint(TRUNCATE)", ()).await?;
    assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 0);
    drop(rows);
    let cursor = conn.with_mvcc_replication_snapshot(|c| Ok(c.clone()))?;
    let feed = Feed {
        tracking,
        group,
        term,
        name: "/sql/jobs".into(),
        owner: Uuid::new_v4(),
        dirty: false.into(),
        pending: Default::default(),
        cursor: Default::default(),
        _temp: dir.clone(),
    };
    let first = feed.image(cursor, Some(seed), true).await?;
    let mut head = seed;
    for _ in 0..5 {
        head = db
            .execute("INSERT INTO jobs(data) VALUES(zeroblob(7340032))", ())
            .await?;
    }
    assert!(feed.append(&conn, head, true).await?);
    let (end, last) = journal.latest(&feed.name)?.unwrap();
    assert_eq!(last.part, 9); // five frames, two entries each
    assert_eq!(end, first + last.part + 1);
    assert!(journal.exports(first, end - 1)?.is_empty());
    let exported = journal.exports(0, end)?;
    assert_eq!(exported.len(), 2);
    assert_eq!((exported[0].index, exported[1].index), (first, end));
    let (_, prior) = journal.materialize_at(&feed.name, root.path(), None, end - 1)?;
    let (index, prior) = prior.unwrap();
    assert_eq!((index, prior.receipt), (first, Some(seed)));
    let (out, _) = journal.materialize(&feed.name, root.path(), None)?;
    assert!(
        std::fs::read(out.path().join("main.db-log"))?
            == std::fs::read(dir.path().join("main.db-log"))?
    );
    let restored = Database::open_restored(&out, cfg.key).await?;
    assert_eq!(restored.committed_head().await?, Some(head));
    let mut rows = restored.query("SELECT count(*) FROM jobs", ()).await?;
    assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 5);
    drop(rows);
    drop(restored);
    drop(out);

    // One transaction exceeds a Raft entry even though every SQL value
    // fits. A later transaction must not accidentally publish its prefix.
    let large = db
        .execute("INSERT INTO jobs(data) SELECT data FROM jobs", ())
        .await?;
    let tail = db
        .execute("INSERT INTO jobs(data) VALUES(NULL)", ())
        .await?;
    assert!(feed.append(&conn, tail, true).await?);
    let (final_index, last) = journal.latest(&feed.name)?.unwrap();
    assert_eq!(last.part, 9); // nine pieces of one frame plus the tail
    assert_eq!(final_index, end + last.part + 1);
    for partial in end + 1..final_index {
        let (_, prior) = journal.materialize_at(&feed.name, root.path(), None, partial)?;
        let (index, prior) = prior.unwrap();
        assert_eq!((index, prior.receipt), (end, Some(head)));
    }
    let (out, _) = journal.materialize(&feed.name, root.path(), None)?;
    let restored = Database::open_restored(&out, cfg.key).await?;
    assert_eq!(restored.receipt_at(large.revision).await?, Some(large));
    assert_eq!(restored.committed_head().await?, Some(tail));
    let mut rows = restored
        .query("SELECT count(*), sum(length(data)) FROM jobs", ())
        .await?;
    let row = rows.next().await?.unwrap();
    assert_eq!(row.get::<i64>(0)?, 11);
    assert_eq!(row.get::<i64>(1)?, 10 * 7340032);

    // A single-entry delta bypasses the multipart index. It must still
    // follow both large commits in the archive, receipt and replay paths.
    let small = db
        .execute("DELETE FROM jobs WHERE data IS NULL", ())
        .await?;
    feed.append(&conn, small, true).await?;
    let (single, meta) = journal.latest(&feed.name)?.unwrap();
    assert_eq!((single, meta.part), (final_index + 1, 0));
    assert_eq!(journal.point(&feed.name, small.revision)?, Some(meta.stamp));
    let exported = journal.exports(final_index, single)?;
    assert_eq!(exported.len(), 1);
    assert_eq!(exported[0].meta.receipt, Some(small));
    let (out, _) = journal.materialize(&feed.name, root.path(), None)?;
    let restored = Database::open_restored(&out, cfg.key).await?;
    assert_eq!(restored.committed_head().await?, Some(small));
    Ok(())
}
