use super::*;
use crate::http::{MountedSql, SqlSessions, authorized, unauthorized};
use axum::{
    Json, Router,
    body::Body,
    extract::{Request, State},
    http::{Method, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use consensus::Event;
use hmac::{Hmac, KeyInit, Mac};
use std::sync::Mutex;
use std::{collections::HashMap, time::Instant};
use tokio::sync::RwLock;
use tower::ServiceExt;

// Keep a small working set. Busy databases may exceed the target until
// their requests, sessions and Raft publications have all completed.
const WARM_MOUNTS: usize = 32;
const IDLE: Duration = Duration::from_secs(60);

struct Slot {
    used: Instant,
    cell: Arc<RwLock<Option<Mount>>>,
}

impl Slot {
    fn idle(&mut self) -> bool {
        // Exclusive access under the map lock rules out queued callers
        // and an installation that outlived its initiating request.
        let Some(cell) = Arc::get_mut(&mut self.cell) else {
            return false;
        };
        let Some(mount) = cell.get_mut() else {
            return true;
        };
        Arc::get_mut(&mut mount.lease).is_some()
            && mount.sessions.as_ref().is_none_or(SqlSessions::idle)
            && mount
                .db
                .native_primary
                .as_ref()
                .and_then(|primary| primary.quorum.get())
                .is_none_or(|feed| Arc::strong_count(&feed.pending) == 1)
    }
}

#[derive(Default, Serialize)]
struct Routing {
    election_waits: AtomicU64,
    election_redirects: AtomicU64,
    unavailable: AtomicU64,
    timestamp_errors: AtomicU64,
}

pub(super) struct Node {
    pub cfg: LocalConfig,
    pub group: Group,
    pub(super) flush: tokio::sync::Notify,
    pub(super) auth: String,
    pub(super) reader_auth: String,
    pub(super) reader_snapshots: Arc<tokio::sync::Semaphore>,
    pub(super) rebuilding: Arc<tokio::sync::Semaphore>,
    pub(super) topology: Topology,
    elections: tokio::sync::Semaphore,
    routing: Routing,
    slots: Mutex<HashMap<(String, bool), Slot>>,
    pub(super) recent: crate::native_archive::RecentPoints,
    pub(super) archives: std::sync::Mutex<HashMap<String, Database>>,
}

#[derive(Clone)]
pub(super) struct View {
    pub dir: Arc<tempfile::TempDir>,
    pub cursor: MvccLogCursor,
    pub owner: Uuid,
    pub index: u64,
    pub(super) checked_through: u64,
}

#[derive(Clone)]
pub(super) struct Mount {
    term: u64,
    pub db: Database,
    lease: Arc<()>,
    sessions: Option<SqlSessions>,
    pub(super) sql: Option<crate::http::App>,
    router: Router,
    view: Option<View>,
}
pub(super) fn name_of(path: &str) -> Result<DatabaseName> {
    let (kind, name) = path
        .trim_start_matches('/')
        .split_once('/')
        .context("missing database name")?;
    match kind {
        "kv" => DatabaseName::kv(name),
        "sql" => name.parse(),
        _ => anyhow::bail!("invalid database kind"),
    }
}

impl ReplicaConfig {
    /// Start a read replica. It follows the current leader without joining
    /// the voting group and accepts no Raft or archive management traffic.
    pub fn router(self) -> Result<Router> {
        let topology = self.topology()?;
        self.router_with_topology(&topology)
    }

    /// Attach an independent reader to live voter addresses.
    pub fn router_with_topology(mut self, topology: &Topology) -> Result<Router> {
        self.peers.sort_unstable();
        topology.check(&self.peers)?;
        let cfg = LocalConfig {
            cluster_id: self.cluster_id,
            id: 0,
            peers: self.peers,
            directory: self.directory,
            key: self.key,
            peer_secret: None,
            client_token: self.client_token,
            archive: None,
            interval: None,
            prune: false,
            limits: self.limits,
            databases: self.databases,
        };
        let lock = cfg.lock_directory()?;
        let auth = replica::credential(&cfg)?;
        let identity = repair::identity(&auth, 0, None);
        cfg.activate(lock, auth, identity, None, topology, None)
            .map(|pair| pair.0)
    }
}

impl Config {
    fn resolve(mut self, topology: &Topology) -> Result<LocalConfig> {
        self.peers.sort_unstable();
        topology.check(&self.peers)?;
        topology::resolve(&self.peers, &self.preferred)?;
        Ok(LocalConfig {
            id: topology::resolve(&self.peers, &self.address)?,
            peers: self.peers,
            cluster_id: self.cluster_id,
            directory: self.directory,
            key: self.key,
            peer_secret: self.peer_secret,
            client_token: self.client_token,
            archive: self.archive,
            interval: self.interval,
            prune: self.prune,
            limits: self.limits,
            databases: self.databases,
        })
    }

    /// Open a single voter or restart an existing three-voter member.
    pub fn router(self) -> Result<Router> {
        let topology = self.topology()?;
        self.router_with_topology(&topology)
    }

    /// As [Config::router], with a live routing and status handle.
    pub fn router_with_topology(self, topology: &Topology) -> Result<Router> {
        self.resolve(topology)?
            .start(topology, None, false)
            .map(|pair| pair.0)
    }

    /// First boot only. Never use this to replace a lost disk in an existing group.
    pub fn initialize_voter(self, topology: &Topology) -> Result<Router> {
        self.resolve(topology)?
            .start(topology, None, true)
            .map(|pair| pair.0)
    }

    /// Keep the voter identity and votes on a separate persistent volume.
    /// Initialize only on the first boot of a new three-voter cluster.
    pub async fn router_with_guard(
        self,
        directory: impl AsRef<Path>,
        initialize: bool,
    ) -> Result<Router> {
        let topology = self.topology()?;
        self.router_with_guard_and_topology(directory, initialize, &topology)
            .await
    }

    /// Keep voter guard identity stable and use the current routes during repair too.
    pub async fn router_with_guard_and_topology(
        self,
        directory: impl AsRef<Path>,
        initialize: bool,
        topology: &Topology,
    ) -> Result<Router> {
        let local = self.resolve(topology)?;
        ensure!(
            local.peers.len() == 3,
            "a voter guard requires three voters"
        );
        local
            .guarded(directory.as_ref(), initialize, topology, None)
            .await
            .map(|pair| pair.0)
    }

    /// Start a voting member or promotable learner. All machines use the
    /// same bootstrap addresses and original bootstrap votes, even after restart.
    /// Use a distinct peer secret and give each member its own durable disk.
    /// Set `initialize` only when provisioning the original group. Never
    /// initialize a lost volume or a second copy of the same member.
    pub fn router_with_membership(
        self,
        topology: &Topology,
        initial_voters: &[Url],
        initialize: bool,
    ) -> Result<(Router, Membership)> {
        let local = self.resolve(topology)?;
        let initial = local.bootstrap(initial_voters)?;
        local.start(topology, Some(initial), initialize)
    }

    /// Guarded variant of [Config::router_with_membership]. Initialize once,
    /// on a fresh disk. Repair still requires a surviving committed quorum.
    pub async fn router_with_guard_and_membership(
        self,
        directory: impl AsRef<Path>,
        initialize: bool,
        topology: &Topology,
        initial_voters: &[Url],
    ) -> Result<(Router, Membership)> {
        let local = self.resolve(topology)?;
        let initial = local.bootstrap(initial_voters)?;
        local
            .guarded(directory.as_ref(), initialize, topology, Some(initial))
            .await
    }
}

impl LocalConfig {
    fn bootstrap(&self, voters: &[Url]) -> Result<VotingState> {
        let ids = topology::resolve_voters(&self.peers, voters)?;
        VotingState::bootstrap(&ids, self.peers.len() as u64)
    }

    async fn guarded(
        self,
        directory: &Path,
        initialize: bool,
        topology: &Topology,
        initial: Option<VotingState>,
    ) -> Result<(Router, Membership)> {
        let (lock, auth) = self.prepare(true, initial)?;
        let guard = repair::Guard::open(&self, &auth, directory, initialize, topology).await?;
        self.activate(lock, auth, guard.identity(), Some(guard), topology, initial)
    }

    fn start(
        self,
        topology: &Topology,
        initial: Option<VotingState>,
        initialize: bool,
    ) -> Result<(Router, Membership)> {
        let (lock, auth) = self.prepare(false, initial)?;
        let identity = repair::identity(&auth, self.id, None);
        if initialize {
            ensure!(
                repair::empty(&self.directory)?,
                "initialize only a fresh member disk"
            );
        } else if self.peers.len() > 1 {
            // Never re-create the bootstrap quorum on a lost or partial volume.
            // A former single voter might now be a learner.
            let disk = self.directory.join("raft.sqlite");
            ensure!(
                disk.is_file(),
                "missing member journal. Initialize only on the first boot of a new group"
            );
            let c = crate::ha::journal_db::Connection::read(&disk)?;
            let found: Vec<u8> =
                c.query_row("SELECT identity FROM state WHERE singleton=1", [], |r| {
                    r.get(0)
                })?;
            ensure!(found == identity, "member identity changed");
        }
        self.activate(lock, auth, identity, None, topology, initial)
    }

    fn prepare(
        &self,
        guarded: bool,
        initial: Option<VotingState>,
    ) -> Result<(std::fs::File, String)> {
        let n = self.peers.len() as u64;
        ensure!(
            (initial.is_some() || matches!(n, 1 | 3)) && (1..=n).contains(&self.id),
            "expected one or three voters with valid addresses"
        );

        let secret = match (n, self.peer_secret.as_ref()) {
            (1, None) => &self.key,
            (3.., Some(secret)) if *secret != self.key => secret,
            _ => anyhow::bail!("provide a distinct Raft secret for every multi-member group"),
        };
        ensure!(
            self.interval.is_none_or(|d| !d.is_zero()) && (!self.prune || self.interval.is_some()),
            "invalid backup settings"
        );
        if let Some(db) = &self.archive {
            ensure!(self.key == db.key, "mismatched archive key");
            crate::cluster::check_storage_paths(&self.directory, db)?;
        }
        let mut mac = Hmac::<sha2::Sha256>::new_from_slice(secret)?;
        if n == 1 {
            mac.update(b"limebase/solo/v1");
        } else {
            mac.update(b"limebase/voter/v3");
        }
        if let Some(state) = initial {
            // A static peer cannot participate without applying committed configuration changes.
            mac.update(b"/membership/v1");
            mac.update(&serde_json::to_vec(state.voters())?);
        }
        if guarded {
            mac.update(b"/guarded/v1");
        }
        mac.update(self.cluster_id.as_bytes());
        mac.update(&self.key);
        mac.update(&serde_json::to_vec(&(
            &self.peers,
            self.archive
                .as_ref()
                .map(|a| a.storage_prefix().to_string()),
            self.databases
                .iter()
                .map(DatabaseName::as_str)
                .collect::<Vec<_>>(),
        ))?);
        let auth = hex::encode(mac.finalize().into_bytes());
        Ok((self.lock_directory()?, auth))
    }

    fn lock_directory(&self) -> Result<std::fs::File> {
        ensure!(
            matches!(self.peers.len(), 1 | 3..) && !self.cluster_id.is_nil(),
            "expected valid peer origins and a nonzero cluster ID"
        );
        crate::cluster::validate_token(&self.client_token)?;
        for (index, db) in self.databases.iter().enumerate() {
            ensure!(
                !self.databases[..index].contains(db),
                "duplicate database name: {}",
                db.as_str()
            );
        }
        topology::validate_origins(self.peers.iter())?;
        crate::open_local_store(&self.directory)?;
        let root = &self.directory;
        for e in std::fs::read_dir(root)? {
            let e = e?;
            ensure!(
                matches!(
                    e.file_name().to_str(),
                    Some(
                        ".raft.lock"
                            | "raft.sqlite"
                            | "raft.sqlite-wal"
                            | "raft.sqlite-shm"
                            | "working"
                            | "identity"
                    )
                ),
                "Raft requires a dedicated voter directory"
            );
        }
        let lock = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(root.join(".raft.lock"))?;
        lock.try_lock().context("node disk already in use")?;
        Ok(lock)
    }
    fn activate(
        self,
        lock: std::fs::File,
        auth: String,
        identity: [u8; 32],
        guard: Option<repair::Guard>,
        topology: &Topology,
        initial: Option<VotingState>,
    ) -> Result<(Router, Membership)> {
        let root = &self.directory;
        let reader = self.id == 0;
        let n = if reader { 0 } else { self.peers.len() as u64 };
        let mark = root.join("identity");
        if mark.try_exists()? {
            ensure!(
                std::fs::read(&mark)? == identity.as_slice() && root.join("raft.sqlite").is_file(),
                "voter identity changed or journal was lost"
            );
        }
        let mut journal = Journal::open(root, n, &identity)?;
        journal.directory_lock = Some(Arc::new(lock));
        journal.bootstrap = initial;
        if let Some(guard) = guard {
            journal.attach_guard(guard)?;
        }
        let scratch = root.join("working");
        std::fs::create_dir_all(&scratch)?;
        if !mark.try_exists()? {
            use std::io::Write;
            let mut f = tempfile::NamedTempFile::new_in(&scratch)?;
            f.write_all(&identity)?;
            f.as_file().sync_all()?;
            f.persist_noclobber(mark)?;
            crate::local_publication::open_directory(root)?.sync_all()?;
        }
        for item in std::fs::read_dir(&scratch)? {
            let item = item?;
            let name = item.file_name();
            let name = name.to_string_lossy();
            if item.file_type()?.is_dir()
                && (name.starts_with(".tmp") || name.starts_with(".repair-"))
            {
                std::fs::remove_dir_all(item.path())?;
            } else if item.file_type()?.is_file() && name.starts_with(".tmp") {
                std::fs::remove_file(item.path())?;
            }
        }
        let reader_auth = replica::credential(&self)?;
        let group = if reader {
            replica::follow(&self, journal, reader_auth.clone(), topology)?
        } else {
            Group::start(&self, journal, auth.clone(), topology)?
        };
        let node = Arc::new(Node {
            cfg: self,
            group,
            flush: Default::default(),
            auth,
            reader_auth,
            reader_snapshots: Arc::new(tokio::sync::Semaphore::new(2)),
            rebuilding: Arc::new(tokio::sync::Semaphore::new(1)),
            topology: topology.clone(),
            elections: tokio::sync::Semaphore::new(128),
            routing: Routing::default(),
            slots: Mutex::default(),
            recent: Default::default(),
            archives: Default::default(),
        });
        if node.cfg.archive.is_some() {
            backup::start(&node);
        }
        let weak = Arc::downgrade(&node);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(10)).await;
                let Some(node) = weak.upgrade() else { break };
                let mut slots = node.slots.lock().unwrap();
                let retired: Vec<_> = slots
                    .extract_if(|_, slot| slot.used.elapsed() >= IDLE && slot.idle())
                    .collect();
                drop(slots);
                drop(retired);
            }
        });
        let mut router = Router::new()
            .route("/cluster/v1/raft/status", get(status))
            .fallback(route);
        if !reader {
            router = router
                .route("/cluster/v1/raft/step", post(step))
                .route(
                    "/cluster/v1/raft/follow/{after}/{nonce}",
                    post(replica::serve),
                )
                .route(
                    "/cluster/v1/raft/rebuild/{target}/{nonce}",
                    post(repair::serve),
                );
        }
        let membership = Membership::new(&node.group, topology);
        topology.attach(&node);
        Ok((router.with_state(node), membership))
    }
}

async fn status(State(node): State<Arc<Node>>, req: Request) -> Response {
    if !authorized(req.headers(), &node.cfg.client_token) {
        return unauthorized();
    }
    #[derive(serde::Serialize)]
    struct Diagnostics<'a> {
        latency: &'a Timing,
        routing: &'a Routing,
        #[serde(flatten)]
        status: NodeStatus,
        voter_lag_entries: Option<std::collections::BTreeMap<Url, u64>>,
        archive_lag_entries: Option<u64>,
        journal_bytes: Option<u64>,
    }

    // Metadata only. A health check must not queue behind the journal writer
    // or issue any requests to a possibly stalled object store.
    let bytes = |file| tokio::fs::metadata(node.cfg.directory.join(file));
    let (db, wal) = tokio::join!(bytes("raft.sqlite"), bytes("raft.sqlite-wal"));
    let wal_bytes = match wal {
        Ok(f) => Some(f.len()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Some(0),
        Err(_) => None,
    };
    let status = consensus::Status::observe(&node.group.status);
    let active = node.topology.active();
    let observation = NodeStatus::new(status, &active.endpoints);
    Json(Diagnostics {
        latency: &node.group.journal.timing,
        routing: &node.routing,
        voter_lag_entries: status.ready.then(|| {
            let voters = observation
                .membership
                .as_ref()
                .map_or(active.endpoints.voters.as_slice(), MembershipState::voters);
            voters
                .iter()
                .cloned()
                .zip(status.matched)
                .map(|(url, index)| (url, status.committed.saturating_sub(index)))
                .collect()
        }),
        status: observation,
        archive_lag_entries: (status.ready && node.cfg.archive.is_some()).then(|| {
            status
                .committed
                .saturating_sub(node.group.archived.load(Ordering::Acquire))
        }),
        journal_bytes: db.ok().and_then(|f| f.len().checked_add(wal_bytes?)),
    })
    .into_response()
}

async fn step(State(node): State<Arc<Node>>, req: Request) -> Response {
    if !authorized(req.headers(), &node.auth) {
        return unauthorized();
    }
    let Ok(bytes) = axum::body::to_bytes(req.into_body(), 36 * 1024 * 1024).await else {
        return StatusCode::PAYLOAD_TOO_LARGE.into_response();
    };
    let Ok(message) = consensus::parse(&bytes, node.cfg.id, node.cfg.peers.len() as u64) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    match node.group.events.try_send(Event::Peer(Box::new(message))) {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(_) => StatusCode::SERVICE_UNAVAILABLE.into_response(),
    }
}

impl Node {
    pub(super) fn allows(&self, name: &DatabaseName) -> bool {
        self.cfg.databases.is_empty()
            || self
                .cfg
                .databases
                .iter()
                .any(|db| db.as_str() == name.as_str())
    }

    pub fn scratch(&self) -> PathBuf {
        self.cfg.directory.join("working")
    }
    pub(super) async fn mount(
        self: &Arc<Self>,
        name: &DatabaseName,
        reader: bool,
        term: u64,
    ) -> Result<Mount> {
        let key = name.mount_path();
        let id = (key.clone(), reader);
        // The map only protects bookkeeping. Never wait for a database,
        // perform I/O or close an evicted mount while holding this lock.
        let (cell, retired) = {
            let mut slots = self.slots.lock().unwrap();
            let mut retired = None;
            let cell = if let Some(slot) = slots.get_mut(&id) {
                slot.used = Instant::now();
                slot.cell.clone()
            } else {
                if slots.len() >= WARM_MOUNTS
                    && let Some(oldest) = slots
                        .iter_mut()
                        .filter_map(|(key, slot)| slot.idle().then_some((key, slot.used)))
                        .min_by_key(|(_, used)| *used)
                        .map(|(key, _)| key.clone())
                {
                    retired = slots.remove(&oldest);
                }
                let slot = Slot {
                    used: Instant::now(),
                    cell: Default::default(),
                };
                let cell = slot.cell.clone();
                slots.insert(id, slot);
                cell
            };
            (cell, retired)
        };
        // Closing an engine and removing its scratch directory can do I/O.
        drop(retired);
        // Concurrent reads of an unchanged mount need no exclusive lock.
        // Keep the whole installation under the write lock and recheck
        // after acquiring it in case another caller refreshed the view.
        if let Some(m) = cell.read().await.as_ref() {
            let status = *self.group.status.borrow();
            if !reader {
                ensure!(status.ready && status.term == term, "leadership changed");
                if m.term == term {
                    return Ok(m.clone());
                }
            } else if m
                .view
                .as_ref()
                .is_some_and(|v| status.committed <= v.checked_through)
            {
                return Ok(m.clone());
            }
        }
        let mut slot = cell.write_owned().await;
        // Admission and scheduled backups can span elections. Check under
        // the slot lock so an old request cannot displace a newer writer.
        if !reader {
            let status = *self.group.status.borrow();
            ensure!(status.ready && status.term == term, "leadership changed");
        }
        if let Some(m) = slot.as_mut() {
            if !reader && m.term == term {
                return Ok(m.clone());
            }
            if let Some(view) = &mut m.view {
                // Sample before checking the journal. The watch advances
                // only after persistence. At an unchanged committed index,
                // a pinned view can serve without any journal I/O.
                let through = self.group.status.borrow().committed;
                if through <= view.checked_through
                    || self
                        .group
                        .journal
                        .view_is_current(&key, view.index, through)?
                {
                    view.checked_through = through;
                    return Ok(m.clone());
                }
            }
        }
        // The lock and initialization survive cancellation. A second request
        // must never build another writer while a seed proposal is in flight.
        let node = self.clone();
        let name = name.clone();
        tokio::spawn(async move { node.install(name, reader, term, key, slot).await }).await?
    }

    async fn install(
        self: &Arc<Self>,
        name: DatabaseName,
        reader: bool,
        term: u64,
        key: String,
        mut slot: tokio::sync::OwnedRwLockWriteGuard<Option<Mount>>,
    ) -> Result<Mount> {
        let scratch = self.scratch();
        let journal = self.group.journal.clone();
        let path = key.clone();
        let cache = slot.as_ref().and_then(|m| m.view.clone());
        let (dir, record) =
            tokio::task::spawn_blocking(move || journal.materialize(&path, &scratch, cache))
                .await??;
        let expected = record.as_ref().and_then(|(_, m)| m.receipt);
        let (db, view) = if reader {
            let (index, meta) = record.ok_or(crate::Error::ReplicaWarming)?;
            let cursor = meta.cursor()?;
            let engine = crate::native_archive::replica::io::open_voter(
                dir.path(),
                cursor.offset,
                &self.cfg.key,
            )
            .await?;
            let conn = engine.connect()?;
            let actual = conn
                .latest_mvcc_commit_receipt()?
                .map(|(revision, id)| Receipt {
                    revision,
                    id: Uuid::from_bytes(id),
                });
            ensure!(
                actual == expected
                    && matches!(conn.read_mvcc_replication_log(&cursor,0)?,
                    MvccLogRead::Batch{end, bytes} if end == cursor && bytes.is_empty()),
                "replica did not recover committed prefix"
            );
            let mut db = Database::new(
                Arc::new(object_store::memory::InMemory::new()),
                "view".into(),
                self.cfg.key,
            );
            db.read_only = true;
            db.native_reader = Some(Arc::new(crate::cluster::NativeRead::installed(
                engine, expected,
            )));
            (
                db,
                Some(View {
                    dir,
                    index,
                    checked_through: index,
                    cursor,
                    owner: meta.owner,
                }),
            )
        } else {
            let tracking = tracking::Tracking::new(dir.path())?;
            let db = Database::open_voter(dir.path(), self.cfg.key, tracking.clone()).await?;
            ensure!(
                db.committed_head().await? == expected,
                "voter image did not recover the committed receipt"
            );
            let owner = match &record {
                Some((_, m)) => m.owner,
                None => {
                    if let Some(remote) = self.archive(&name) {
                        ensure!(
                            remote.read_owner().await?.is_none(),
                            "archive exists, use a fresh prefix"
                        );
                    }
                    Uuid::new_v4()
                }
            };
            let primary = db
                .native_primary
                .as_ref()
                .context("missing native writer")?;
            let feed = Feed {
                tracking,
                group: self.group.clone(),
                name: key.clone(),
                owner,
                term,
                dirty: record.as_ref().is_some_and(|(_, m)| m.dirty).into(),
                pending: Default::default(),
                cursor: Default::default(),
                _temp: dir,
            };
            primary
                .quorum
                .set(feed)
                .map_err(|_| anyhow::anyhow!("writer already attached"))?;
            primary
                .backup_source
                .set(owner)
                .map_err(|_| anyhow::anyhow!("owner already set"))?;
            if let Some((_, m)) = &record
                && primary.resume_feed(m)?
            {
                // Already installed the exact encrypted log generation.
            } else {
                primary.publish_image(record.is_none()).await?;
            }
            (db, None)
        };
        let db = db.with_query_limits(self.cfg.limits);
        // In-flight requests on the previous view may still create batons.
        let previous = slot.as_ref().filter(|_| reader);
        let (router, sessions, sql) = if name.primitive == crate::cluster::Primitive::Kv {
            let (rw, ro) = crate::http::kv::routers(db.clone());
            let routes = Router::new()
                .nest(&key, rw)
                .nest(&format!("{key}-replica"), ro);
            (routes, None, None)
        } else {
            // A reader refresh changes the default snapshot. Transactions
            // already in progress keep their original snapshot and baton.
            // Never carry a writer session across a change of term.
            let sessions = previous
                .and_then(|m| m.sessions.as_ref())
                .map(SqlSessions::refreshed)
                .unwrap_or_default();
            let sql = MountedSql::with_sessions(db.clone(), sessions.clone());
            (
                sql.named_router(&name, self.cfg.client_token.clone())?,
                Some(sessions),
                Some(sql.source),
            )
        };
        let mount = Mount {
            term,
            db,
            lease: previous.map(|m| m.lease.clone()).unwrap_or_default(),
            sessions,
            sql,
            router,
            view,
        };
        *slot = Some(mount.clone());
        Ok(mount)
    }

    pub(super) async fn active_writer(&self, key: &str) -> Option<Mount> {
        let cell = self
            .slots
            .lock()
            .unwrap()
            .get(&(key.to_owned(), false))?
            .cell
            .clone();
        let slot = cell.read().await;
        let status = *self.group.status.borrow();
        slot.as_ref()
            .filter(|m| status.ready && m.term == status.term)
            .cloned()
    }
    // The request still belongs to this voter. Neither a handler nor a
    // forwarding connection has seen its body. Only this step can be retried.
    async fn admit(&self, status: consensus::Status) -> Result<consensus::Status> {
        if status.ready {
            if self.group.barrier(status.term).await.is_ok() {
                return Ok(status);
            }
        } else if status.leader != 0 && status.leader != self.cfg.id {
            return Ok(status);
        }

        // Bound election waiters independently of Raft's ReadIndex queue.
        // Never reuse the authority of a failed round in the same term.
        let _permit = self
            .elections
            .try_acquire()
            .context("election queue full")?;
        self.routing.election_waits.fetch_add(1, Ordering::Relaxed);
        let mut state = self.group.status.clone();
        let next = *tokio::time::timeout(
            Duration::from_secs(2),
            state.wait_for(|s| {
                if s.ready {
                    !status.ready || s.term != status.term
                } else {
                    s.leader != 0 && s.leader != self.cfg.id
                }
            }),
        )
        .await
        .context("election in progress")??;
        if next.ready {
            self.group.barrier(next.term).await?;
        } else {
            self.routing
                .election_redirects
                .fetch_add(1, Ordering::Relaxed);
        }
        Ok(next)
    }

    async fn forward(&self, request: Request, leader: u64) -> Result<Response> {
        ensure!(
            leader != 0 && !request.headers().contains_key("x-limebase-hop"),
            "leader unavailable"
        );
        let (parts, body) = request.into_parts();
        let mut headers = parts.headers;
        for name in [
            header::HOST,
            header::CONNECTION,
            header::TRANSFER_ENCODING,
            header::UPGRADE,
            header::CONTENT_LENGTH,
        ] {
            headers.remove(name);
        }
        let body = axum::body::to_bytes(body, 16 * 1024 * 1024).await?;
        // Sample once after buffering. A reload never replays a forwarded write.
        let active = self.topology.active();
        let mut url = active.endpoints.voters[leader as usize - 1].clone();
        url.set_path(parts.uri.path());
        url.set_query(parts.uri.query());
        let response = active
            .clients
            .forward
            .request(parts.method, url)
            .headers(headers)
            .header("x-limebase-hop", "1")
            .body(body)
            .send()
            .await?;
        let response: axum::http::Response<reqwest::Body> = response.into();
        Ok(response.map(Body::new))
    }
}

async fn route(State(node): State<Arc<Node>>, req: Request) -> Response {
    if !authorized(req.headers(), &node.cfg.client_token) {
        return unauthorized();
    }
    match dispatch(node.clone(), req).await {
        Ok(r) => r,
        Err(err) => {
            node.routing.unavailable.fetch_add(1, Ordering::Relaxed);
            log::warn!("Raft request failed: {err:#}");
            (StatusCode::SERVICE_UNAVAILABLE, "database unavailable").into_response()
        }
    }
}

async fn dispatch(node: Arc<Node>, request: Request) -> Result<Response> {
    let path = request.uri().path();
    let (kind, rest, control) = if let Some(kv) = path.strip_prefix("/cluster/v1/kv/") {
        ("kv", kv, true)
    } else if let Some(sql) = path.strip_prefix("/sql/") {
        ("sql", sql, false)
    } else if let Some(kv) = path.strip_prefix("/kv/") {
        ("kv", kv, false)
    } else {
        return Ok(StatusCode::NOT_FOUND.into_response());
    };
    let (raw, action) = rest.split_once('/').unwrap_or((rest, ""));
    let replica = raw.ends_with("-replica");
    let name = name_of(&format!(
        "/{kind}/{}",
        raw.strip_suffix("-replica").unwrap_or(raw)
    ))?;
    if !node.allows(&name) {
        return Ok(StatusCode::NOT_FOUND.into_response());
    }
    let control = if control {
        Some(action)
    } else if kind == "sql" {
        action.strip_prefix("cluster/v1/")
    } else {
        None
    };
    let status = *node.group.status.borrow();
    if let Some("diagnostics" | "status") = control
        && *request.method() == Method::GET
    {
        return node.diagnostics(&name).await;
    }
    if replica && status.replica_lag_entries.is_some_and(|lag| lag > 0) {
        // Keep the read-only suffix when falling back during a rebuild.
        return node.forward(request, status.leader).await;
    }
    let status = if replica {
        status
    } else {
        let admitted = node.admit(status).await?;
        if !admitted.ready {
            return node.forward(request, admitted.leader).await;
        }
        admitted
    };
    if let Some(action) = control {
        if !replica && action == "backup" && *request.method() == Method::POST {
            return node.backup(&name, status.term).await;
        }
        return Ok(StatusCode::NOT_FOUND.into_response());
    }
    if replica && !status.ready {
        // Refreshing a changed view can replay a long local log. Keep both
        // opening the snapshot and executing the query off the Raft runtime.
        return crate::cluster::NativeRead::run(async move {
            match node.mount(&name, true, status.term).await {
                Ok(mount) => Ok(mount.router.oneshot(request).await?),
                Err(_) if status.id == 0 && status.leader != 0 => {
                    // No local handler has consumed the request. Preserve the
                    // read-only suffix until a first image has been committed.
                    node.forward(request, status.leader).await
                }
                Err(err) => Err(err),
            }
        })
        .await?;
    }
    let opened = node.mount(&name, false, status.term).await?;
    let current = *node.group.status.borrow();
    ensure!(
        current.ready && current.term == status.term,
        "leadership changed"
    );
    let mut response = opened.router.oneshot(request).await?;
    if !replica && response.status().is_success() && kind == "sql" {
        add_timestamp(&node.routing, response.headers_mut(), |revision| {
            node.group.journal.point(&name.mount_path(), revision)
        });
    }
    Ok(response)
}

// A successful commit is final. Failure to enrich its response must
// not become a 503 that could prompt a duplicate client write.
fn add_timestamp(
    routing: &Routing,
    headers: &mut axum::http::HeaderMap,
    lookup: impl FnOnce(u64) -> Result<Option<u64>>,
) {
    let Some(revision) = headers.get(crate::http::COMMIT_REVISION) else {
        return;
    };
    let point = || lookup(revision.to_str()?.parse()?);
    match point() {
        Ok(Some(stamp)) => {
            headers.insert("x-limebase-commit-micros", stamp.into());
        }
        Ok(None) => {}
        Err(err) => {
            routing.timestamp_errors.fetch_add(1, Ordering::Relaxed);
            log::warn!("Could not resolve timestamp for committed revision: {err:#}");
        }
    }
}

#[test]
fn timestamp_failure_preserves_the_commit_revision() {
    use crate::http::COMMIT_REVISION;
    let routing = Routing::default();
    let mut headers = axum::http::HeaderMap::new();
    headers.insert(COMMIT_REVISION, 42.into());
    add_timestamp(&routing, &mut headers, |_| anyhow::bail!("journal busy"));
    assert_eq!(headers[COMMIT_REVISION], "42");
    assert!(!headers.contains_key("x-limebase-commit-micros"));
    assert_eq!(routing.timestamp_errors.load(Ordering::Relaxed), 1);
    add_timestamp(&routing, &mut headers, |rev| {
        assert_eq!(rev, 42);
        Ok(Some(1234))
    });
    assert_eq!(headers["x-limebase-commit-micros"], "1234");
}
