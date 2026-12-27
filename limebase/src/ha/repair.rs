//! A guarded voter keeps a tiny independent record of its disk generation
//! and last vote. A blank volume never joins Raft until a fresh entry has
//! committed on both surviving disks and its prefix has been installed.
use super::journal_db::{Connection, params};
use super::*;
use crate::http::{authorized, unauthorized};
use crate::local_publication::open_directory;
use axum::{
    body::Body,
    extract::{Path as Params, Request, State},
    http::StatusCode,
    response::{IntoResponse, Response},
};
use hmac::{Hmac, KeyInit, Mac};
use protobuf::Message as _;
use raft::prelude::{Entry, HardState};
use service::Node;
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File},
    io::{self, BufReader, BufWriter, Read, Write},
};
use tokio::sync::mpsc;

pub(super) fn identity(auth: &str, id: u64, generation: Option<Uuid>) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(format!("{auth}:{id}"));
    if let Some(g) = generation {
        hash.update(g.as_bytes());
    }
    hash.finalize().into()
}

#[derive(Serialize, Deserialize)]
struct Stamp {
    id: u64,
    generation: Uuid,
    term: u64,
    vote: u64,
}
pub(super) struct Guard {
    _lock: File,
    dir: PathBuf,
    auth: String,
    id: u64,
    generation: Uuid,
}

impl Guard {
    pub(super) fn identity(&self) -> [u8; 32] {
        identity(&self.auth, self.id, Some(self.generation))
    }
    fn key(&self) -> Hmac<Sha256> {
        Hmac::new_from_slice(format!("guard:{}:{}", self.id, self.auth).as_bytes())
            .expect("HMAC accepts keys of any length")
    }
    fn load(&self) -> Result<Stamp> {
        let bytes = fs::read(self.dir.join("vote"))?;
        ensure!(bytes.len() > 32, "incomplete voter guard");
        let (tag, data) = bytes.split_at(32);
        self.key()
            .chain_update(data)
            .verify_slice(tag)
            .map_err(|_| anyhow::anyhow!("wrong or damaged voter guard"))?;
        let stamp: Stamp = serde_json::from_slice(data)?;
        ensure!(stamp.id == self.id, "wrong voter guard");
        Ok(stamp)
    }
    fn persist(&self, term: u64, vote: u64) -> Result<()> {
        let bytes = serde_json::to_vec(&Stamp {
            id: self.id,
            generation: self.generation,
            term,
            vote,
        })?;
        let mut f = tempfile::NamedTempFile::new_in(&self.dir)?;
        f.write_all(&self.key().chain_update(&bytes).finalize().into_bytes())?;
        f.write_all(&bytes)?;
        f.as_file().sync_all()?;
        f.persist(self.dir.join("vote"))?;
        open_directory(&self.dir)?.sync_all()?;
        Ok(())
    }
    pub(super) fn observe(&self, h: &HardState) -> Result<()> {
        let stamp = self.load()?;
        ensure!(
            stamp.generation == self.generation
                && (h.term > stamp.term
                    || h.term == stamp.term && (stamp.vote == 0 || stamp.vote == h.vote)),
            "voter guard rejected stale term or changed vote"
        );
        if (h.term, h.vote) != (stamp.term, stamp.vote) {
            self.persist(h.term, h.vote)?;
        }
        Ok(())
    }
    pub(super) async fn open(
        cfg: &LocalConfig,
        auth: &str,
        dir: &Path,
        initialize: bool,
        topology: &Topology,
    ) -> Result<Self> {
        if initialize {
            crate::open_local_store(dir)?;
        }
        let dir = dir
            .canonicalize()
            .context("missing voter guard directory")?;
        let root = cfg.directory.canonicalize()?;
        ensure!(
            !dir.starts_with(&root) && !root.starts_with(&dir),
            "keep the voter guard separate from the voter directory"
        );
        if let Some(db) = &cfg.archive {
            crate::cluster::check_storage_paths(&dir, db)?;
        }
        let lock = File::options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(dir.join(".guard.lock"))?;
        lock.try_lock().context("voter guard already in use")?;
        let mut guard = Self {
            _lock: lock,
            dir,
            auth: auth.into(),
            id: cfg.id,
            generation: Uuid::new_v4(),
        };
        let disk = root.join("raft.sqlite");
        if initialize {
            ensure!(
                !guard.dir.join("vote").try_exists()? && empty(&root)?,
                "initialize only a fresh guard and voter disk"
            );
            guard.persist(0, 0)?;
        } else {
            let prior = guard.load()?;
            if disk.try_exists()? {
                ensure!(
                    disk.metadata()?.len() > 0,
                    "empty journal on a used voter disk"
                );
                guard.generation = prior.generation;
                // Journal::open can initialize a fresh schema. A surviving
                // volume must already contain the matching identity.
                let c = Connection::read(&disk)?;
                let found: Vec<u8> =
                    c.query_row("SELECT identity FROM state WHERE singleton=1", [], |r| {
                        r.get(0)
                    })?;
                ensure!(
                    found == guard.identity(),
                    "voter identity changed or journal was lost"
                );
            } else {
                ensure!(
                    empty(&root)?,
                    "refusing to rebuild over a partial voter disk"
                );
                guard.rebuild(topology, &root, &prior).await?;
            }
        }
        Ok(guard)
    }

    async fn rebuild(&self, topology: &Topology, root: &Path, prior: &Stamp) -> Result<()> {
        let working = root.join("working");
        fs::create_dir_all(&working)?;
        // Only an abandoned, never activated staging directory may be retried.
        for entry in fs::read_dir(&working)? {
            let e = entry?;
            ensure!(
                e.file_type()?.is_dir() && e.file_name().to_string_lossy().starts_with(".repair-"),
                "unexpected data on replacement disk"
            );
            fs::remove_dir_all(e.path())?;
        }
        eprintln!(
            "Member {} waiting for a surviving quorum to rebuild its journal",
            self.id
        );
        loop {
            let active = topology.active();
            for (i, base) in active.endpoints.voters.iter().enumerate() {
                let donor = i as u64 + 1;
                if donor == self.id {
                    continue;
                }
                let nonce = Uuid::new_v4();
                let url = base.join(&format!("cluster/v1/raft/rebuild/{}/{nonce}", self.id))?;
                let Ok(mut response) = active
                    .clients
                    .stream
                    .post(url)
                    .bearer_auth(&self.auth)
                    .send()
                    .await
                else {
                    continue;
                };
                if response.status() == StatusCode::UNAUTHORIZED {
                    anyhow::bail!("voter guard cluster authentication failed");
                }
                if response.status() != StatusCode::OK {
                    continue;
                }
                let stage = tempfile::Builder::new()
                    .prefix(".repair-")
                    .tempdir_in(&working)?;
                let context = stream_key(&self.auth, donor, self.id, nonce);
                let (tx, rx) = mpsc::channel(4);
                let identity = self.identity();
                let old = (prior.term, prior.vote);
                let install = tokio::task::spawn_blocking(move || {
                    let h = receive(
                        &stage,
                        &identity,
                        old,
                        context,
                        Pipe {
                            rx,
                            chunk: Bytes::new(),
                        },
                    )?;
                    anyhow::Ok((stage, h))
                });
                let interrupted = pump(&mut response, tx).await.is_err();
                let result = install.await?;
                if interrupted
                    || result
                        .as_ref()
                        .err()
                        .and_then(|e| e.downcast_ref::<io::Error>())
                        .is_some_and(|e| e.kind() == io::ErrorKind::UnexpectedEof)
                {
                    eprintln!("Interrupted voter rebuild, retrying with a new fence");
                    continue;
                }
                let (stage, h) = result?;
                // Fail closed across every crash boundary. A stale volume cannot
                // pass the new identity check. A crash before linking retries.
                self.persist(h.term, h.vote)?;
                fs::hard_link(stage.path().join("raft.sqlite"), root.join("raft.sqlite"))?;
                open_directory(root)?.sync_all()?;
                eprintln!(
                    "Voter {} rebuilt through committed index {}",
                    self.id, h.commit
                );
                return Ok(());
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }
}

pub(super) fn empty(root: &Path) -> Result<bool> {
    for entry in fs::read_dir(root)? {
        let e = entry?;
        if e.file_name() != ".raft.lock" && e.file_name() != "working" {
            return Ok(false);
        }
    }
    Ok(true)
}

fn stream_key(auth: &str, donor: u64, id: u64, nonce: Uuid) -> Hmac<Sha256> {
    Hmac::new_from_slice(format!("rebuild/v1:{auth}:{donor}:{id}:{nonce}").as_bytes())
        .expect("HMAC accepts keys of any length")
}

pub(super) async fn serve(
    State(node): State<Arc<Node>>,
    Params((id, nonce)): Params<(u64, Uuid)>,
    req: Request,
) -> Response {
    if !authorized(req.headers(), &node.auth) {
        return unauthorized();
    }
    let status = *node.group.status.borrow();
    if !node.group.journal.guarded()
        || !status.ready
        || id == status.id
        || !(1..=node.cfg.peers.len() as u64).contains(&id)
    {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    let Ok(permit) = node.rebuilding.clone().try_acquire_owned() else {
        return StatusCode::TOO_MANY_REQUESTS.into_response();
    };
    let Ok(index) = node.group.fence(status.term).await else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let key = stream_key(&node.auth, status.id, id, nonce);
    stream(node.group.journal.clone(), index, status.term, key, permit)
}

pub(super) fn stream(
    journal: Journal,
    index: u64,
    term: u64,
    key: Hmac<Sha256>,
    permit: tokio::sync::OwnedSemaphorePermit,
) -> Response {
    let (tx, mut rx) = mpsc::channel::<Bytes>(4);
    tokio::task::spawn_blocking(move || {
        let _slot = permit;
        let mut sink = BufWriter::with_capacity(256 * 1024, Output(tx));
        if let Err(e) = send(&journal, index, term, key, &mut sink).and_then(|_| Ok(sink.flush()?))
        {
            eprintln!("Voter rebuild interrupted: {e:#}");
        }
    });
    Body::from_stream(async_stream::stream! {
        while let Some(bytes)=rx.recv().await {yield Ok::<_,io::Error>(bytes);}
    })
    .into_response()
}

struct Output(mpsc::Sender<Bytes>);
impl Write for Output {
    fn write(&mut self, b: &[u8]) -> io::Result<usize> {
        for part in b.chunks(256 * 1024) {
            // A stalled peer must not pin a donor's WAL forever.
            tokio::runtime::Handle::current()
                .block_on(async {
                    tokio::time::timeout(
                        Duration::from_secs(30),
                        self.0.send(Bytes::copy_from_slice(part)),
                    )
                    .await
                })
                .map_err(|_| io::ErrorKind::TimedOut)?
                .map_err(|_| io::ErrorKind::BrokenPipe)?;
        }
        Ok(b.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
struct Pipe {
    rx: mpsc::Receiver<Bytes>,
    chunk: Bytes,
}
async fn pump(response: &mut reqwest::Response, tx: mpsc::Sender<Bytes>) -> Result<()> {
    while let Some(bytes) = response.chunk().await? {
        if tx.send(bytes).await.is_err() {
            break;
        }
    }
    Ok(())
}

pub(super) async fn receive_replica(
    journal: Journal,
    key: Hmac<Sha256>,
    mut response: reqwest::Response,
) -> Result<HardState> {
    let (tx, rx) = mpsc::channel(4);
    let install = tokio::task::spawn_blocking(move || {
        journal.replace_reader(
            key,
            Pipe {
                rx,
                chunk: Bytes::new(),
            },
        )
    });
    let transferred = pump(&mut response, tx).await;
    let result = install.await??;
    transferred?;
    Ok(result)
}
impl Read for Pipe {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        while self.chunk.is_empty() {
            let Some(b) = self.rx.blocking_recv() else {
                return Ok(0);
            };
            self.chunk = b;
        }
        let n = out.len().min(self.chunk.len());
        out[..n].copy_from_slice(&self.chunk.split_to(n));
        Ok(n)
    }
}

// Export one journal read snapshot. The writer connection and Raft actor
// remain free. Only committed entries, including retained checkpoint parts
// below the trim floor, can appear in the stream.
fn send(
    journal: &Journal,
    index: u64,
    term: u64,
    mut mac: Hmac<Sha256>,
    mut w: impl Write,
) -> Result<()> {
    let c = journal.reader()?;
    let h = storage::hard_state(&c)?;
    ensure!(h.term == term && h.commit >= index, "rebuild fence moved");
    let (floor, ft): (u64, u64) = c.query_row("SELECT floor,floor_term FROM state", [], |r| {
        Ok((r.get(0)?, r.get(1)?))
    })?;
    let mut put = |b: &[u8]| -> Result<()> {
        mac.update(b);
        Ok(w.write_all(b)?)
    };
    for n in [term, h.commit, floor, ft] {
        put(&n.to_le_bytes())?;
    }
    let mut pages = c.prepare("SELECT name,page,data FROM checkpoint_pages ORDER BY name,page")?;
    let mut rows = pages.query([])?;
    while let Some(row) = rows.next()? {
        let name = row.text(0)?.as_bytes();
        let page: u32 = row.get(1)?;
        let body = row.blob(2)?;
        ensure!(body.len() == 4096, "bad folded page");
        put(&u32::try_from(name.len())?.to_le_bytes())?;
        put(name)?;
        put(&page.to_le_bytes())?;
        put(body)?;
    }
    put(&0u32.to_le_bytes())?;
    let mut entries = c.prepare("SELECT entry FROM log WHERE i<=? ORDER BY i")?;
    let mut rows = entries.query(params![h.commit])?;
    while let Some(row) = rows.next()? {
        let entry = row.blob(0)?;
        put(&u32::try_from(entry.len())?.to_le_bytes())?;
        put(entry)?;
    }
    put(&0u32.to_le_bytes())?;
    w.write_all(&mac.finalize().into_bytes())?;
    Ok(())
}

fn receive(
    stage: &tempfile::TempDir,
    identity: &[u8; 32],
    prior: (u64, u64),
    key: Hmac<Sha256>,
    read: impl Read,
) -> Result<HardState> {
    drop(Journal::open(stage.path(), 3, identity)?);
    let path = stage.path().join("raft.sqlite");
    let mut c = Connection::open(&path)?;
    // The staging file is disposable. No WAL sidecar may follow the link.

    let prior = HardState {
        term: prior.0,
        vote: prior.1,
        ..Default::default()
    };
    let h = receive_into(&mut c, &prior, key, read)?;
    c.fold_wal()?;
    drop(c);
    ensure!(
        std::fs::metadata(stage.path().join("raft.sqlite-wal"))
            .map_or_else(|e| e.kind() == io::ErrorKind::NotFound, |m| m.len() == 0),
        "uncheckpointed repair WAL"
    );
    File::options()
        .read(true)
        .write(true)
        .open(&path)?
        .sync_all()?;
    Ok(h)
}

pub(super) fn receive_into(
    c: &mut Connection,
    prior: &HardState,
    mut mac: Hmac<Sha256>,
    read: impl Read,
) -> Result<HardState> {
    let mut stream = BufReader::with_capacity(256 * 1024, read);
    let mut take = |b: &mut [u8]| -> Result<()> {
        stream.read_exact(b)?;
        mac.update(b);
        Ok(())
    };
    let mut header = [0; 32];
    take(&mut header)?;
    let fields: &[[u8; 8]; 4] = header.as_chunks::<8>().0.try_into()?;
    let [term, commit, floor, floor_term] = fields.map(u64::from_le_bytes);
    ensure!(
        term > 0 && commit > 0 && commit >= prior.commit && floor <= commit && floor_term <= term,
        "invalid recovery boundary"
    );
    // A donor can never transfer its vote. Retain this voter's original
    // election state even if it had observed a newer term before crashing.
    let h = HardState {
        term: term.max(prior.term),
        vote: if term > prior.term { 0 } else { prior.vote },
        commit,
        ..Default::default()
    };
    let tx = c.transaction()?;
    // A reader may have been offline past the trim floor. Keep its last
    // verified state visible until the entire replacement authenticates.
    tx.execute_batch("DELETE FROM log; DELETE FROM checkpoint_pages;")?;
    let mut size = [0; 4];
    let mut page = [0; 4096];
    loop {
        take(&mut size)?;
        let len = u32::from_le_bytes(size) as usize;
        if len == 0 {
            break;
        }
        ensure!(len <= 65536, "oversized recovery name");
        let mut name = vec![0; len];
        take(&mut name)?;
        take(&mut size)?;
        take(&mut page)?;
        tx.prepare("INSERT INTO checkpoint_pages VALUES(?,?,?)")?
            .execute(params![
                std::str::from_utf8(&name)?,
                u32::from_le_bytes(size),
                page.as_slice()
            ])?;
    }
    let mut previous = 0;
    let mut raw = Vec::new();
    loop {
        take(&mut size)?;
        let len = u32::from_le_bytes(size) as usize;
        if len == 0 {
            break;
        }
        ensure!(len <= 36 * 1024 * 1024, "oversized recovery entry");
        raw.resize(len, 0);
        take(&mut raw)?;
        let e = Entry::parse_from_bytes(&raw)?;
        ensure!(
            e.index > previous
                && e.index <= commit
                && e.term <= term
                && (e.index <= floor || e.index == previous.max(floor) + 1),
            "broken recovery suffix"
        );
        storage::insert_entry(&tx, &e)?;
        previous = e.index;
    }
    ensure!(previous.max(floor) == commit, "short recovery suffix");
    let mut tag = [0; 32];
    stream.read_exact(&mut tag)?;
    ensure!(
        mac.verify_slice(&tag).is_ok() && stream.read(&mut size)? == 0,
        "invalid voter recovery signature"
    );
    tx.execute(
        "UPDATE state SET hard=?,floor=?,floor_term=?",
        params![h.write_to_bytes()?, floor, floor_term],
    )?;
    tx.commit()?;
    Ok(h)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::test_key;
    use raft::Storage;

    const VOTERS: std::ops::RangeInclusive<u64> = 1..=3;

    fn state(term: u64, vote: u64) -> HardState {
        HardState {
            term,
            vote,
            commit: 1,
            ..Default::default()
        }
    }

    #[test]
    fn vote_is_monotone_and_bound_to_disk_and_cluster() -> Result<()> {
        for id in VOTERS {
            check_vote_guard(id)?;
        }
        Ok(())
    }

    fn check_vote_guard(id: u64) -> Result<()> {
        let dir = tempfile::tempdir()?;
        let auth = hex::encode(test_key());
        let generation = Uuid::new_v4();
        let mut g = Guard {
            _lock: tempfile::tempfile()?,
            dir: dir.path().into(),
            id,
            generation,
            auth: auth.clone(),
        };
        g.persist(4, 0)?;
        g.observe(&state(4, 1))?;
        g.observe(&state(4, 1))?;
        for (term, vote) in [(3, 1), (4, 0), (4, 2)] {
            assert!(g.observe(&state(term, vote)).is_err());
        }
        g.observe(&state(5, 2))?;
        g.generation = Uuid::new_v4();
        assert!(g.observe(&state(6, 2)).is_err());
        g.generation = generation;
        for other in VOTERS.filter(|&other| other != id) {
            g.id = other;
            assert!(g.load().is_err());
        }
        g.id = id;
        g.auth = hex::encode(test_key());
        assert!(g.load().is_err());
        g.auth = auth;
        g.load()?;
        let file = dir.path().join("vote");
        let mut bytes = fs::read(&file)?;
        bytes[0] ^= 1;
        fs::write(&file, bytes)?;
        assert!(g.load().is_err());
        Ok(())
    }

    #[test]
    fn recovery_transfers_committed_history_but_never_a_donors_vote() -> Result<()> {
        for donor in VOTERS {
            for recipient in VOTERS.filter(|&id| id != donor) {
                check_recovery(donor, recipient)?;
            }
        }
        Ok(())
    }

    fn check_recovery(donor: u64, recipient: u64) -> Result<()> {
        let root = tempfile::tempdir()?;
        let journal = Journal::open(root.path(), 3, &test_key())?;
        let entries = [1, 2].map(|index| Entry {
            index,
            term: 5,
            ..Default::default()
        });
        journal.save(&entries, Some(&state(5, donor)))?;
        let nonce = Uuid::new_v4();
        let auth = hex::encode(test_key());
        let key = || stream_key(&auth, donor, recipient, nonce);
        let mut buf = Vec::new();
        assert!(send(&journal, 2, 5, key(), io::sink()).is_err());
        assert!(send(&journal, 1, 4, key(), io::sink()).is_err());
        send(&journal, 1, 5, key(), &mut buf)?;
        let disk = tempfile::tempdir()?;
        let reader = Journal::open(disk.path(), 0, &test_key())?;
        let old = state(4, 0);
        reader.save(
            &[Entry {
                term: 4,
                index: 1,
                ..Default::default()
            }],
            Some(&old),
        )?;
        assert!(reader.replace_reader(key(), &buf[..buf.len() - 1]).is_err());
        let wrong_key = stream_key(&hex::encode(test_key()), donor, recipient, nonce);
        assert!(reader.replace_reader(wrong_key, buf.as_slice()).is_err());
        assert_eq!(reader.hard()?, old);
        assert_eq!(reader.term(1)?, 4);
        assert!(journal.replace_reader(key(), buf.as_slice()).is_err());
        assert_eq!(journal.last_index()?, 2);
        assert_eq!(reader.replace_reader(key(), buf.as_slice())?, state(5, 0));
        assert_eq!(reader.term(1)?, 5);
        for (prior, expected) in [
            ((4, 2), state(5, 0)),
            ((5, 2), state(5, 2)),
            ((6, 3), state(6, 3)),
        ] {
            let stage = tempfile::tempdir()?;
            let identity = test_key();
            let h = receive(&stage, &identity, prior, key(), buf.as_slice())?;
            assert_eq!(h, expected);
            let copy = Journal::open(stage.path(), 3, &identity)?;
            assert_eq!(copy.hard()?, expected);
            assert_eq!(copy.last_index()?, 1);
        }
        let reject = |bytes: &[u8], key: Hmac<Sha256>| -> Result<()> {
            let stage = tempfile::tempdir()?;
            let identity = test_key();
            assert!(receive(&stage, &identity, (5, 2), key, bytes).is_err());
            if stage.path().join("raft.sqlite").exists() {
                let copy = Journal::open(stage.path(), 3, &identity)?;
                assert_eq!(copy.hard()?.commit, 0);
                assert_eq!(copy.last_index()?, 0);
            }
            Ok(())
        };
        for cut in [0, 31, 36, buf.len() - 1] {
            reject(&buf[..cut], key())?;
        }
        reject(&buf, stream_key(&auth, donor, recipient, Uuid::new_v4()))?;
        for other in VOTERS.filter(|&id| id != donor && id != recipient) {
            reject(&buf, stream_key(&auth, other, recipient, nonce))?;
            reject(&buf, stream_key(&auth, donor, other, nonce))?;
        }
        buf.push(0);
        reject(&buf, key())?;
        buf.pop();
        *buf.last_mut().unwrap() ^= 1;
        reject(&buf, key())?;
        Ok(())
    }
}
