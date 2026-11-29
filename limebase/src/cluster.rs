//! Route SQL to the writer and replicate its published history into read-only stores.
use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};

use crate::{
    ClusterDirectory, ClusterElection, ClusterLeadership, ClusterMember, Database, ReadReplica,
    Receipt,
};
use anyhow::{Context, Result, ensure};
use object_store::{ObjectStore, local::LocalFileSystem, prefix::PrefixStore};
use reqwest::{Client, StatusCode, Url};
use serde::{Deserialize, Serialize};
use tokio::{sync::watch, task::JoinHandle};
use uuid::Uuid;

mod archive;
mod coordinator;
mod databases;
mod discovery;
mod election;
mod feed_cache;
mod fixed;
mod maintenance;
mod quorum_store;
mod recover;
pub(crate) use quorum_store::{LeaseChanged, QuorumStore};
mod replication;
mod stream;
mod transport;
pub use databases::DatabaseName;
pub use discovery::{Arrival, Endorsement, PeerDirectory, Proposal};
pub use election::{Vote, Writer};
pub use maintenance::{Identity, Probe};
pub use stream::ARCHIVE_PROOF;
pub use transport::PeerTransport;

pub const FORWARDED: &str = "x-limebase-forwarded";
pub const WRITER_PROBE: &str = "x-limebase-writer-probe";

use election::{BallotBox, Campaign, elect, monitor_writer};
use replication::{adopt, monitor_local_storage, replicate, warm_seed};

const LOG_TARGET: &str = module_path!();
const TICK: Duration = Duration::from_secs(1);
const FAILOVER: Duration = Duration::from_secs(6);
const IDLE_INTERVAL: Duration = Duration::from_secs(5);

/// A database served by a writer or its read-only replica.
#[derive(Clone)]
pub struct Cluster(Arc<Runtime<Shared>>);

/// Peer settings for a clustered service. The advertised URL includes the host application's mount.
pub struct ClusterConfig {
    pub node_url: Url,
    /// Read-only replicas forward main requests to this writer. Omit on the writer.
    pub writer_url: Option<Url>,
    bucket_election: bool,
    /// Advertised member URLs in election preference order, highest first.
    /// Use the same order on every member. A healthy leader keeps its lease.
    pub preferred_leaders: Vec<Url>,
    /// Stable addresses for an odd group of at least three data-bearing voters, including this member.
    /// Configuring voters explicitly selects quorum durability and leader elections.
    pub voters: Vec<Url>,
    /// Permanently replace this Raft ID at its original advertised URL.
    pub replace_voter: Option<u64>,
    pub replica_directory: PathBuf,
    pub replication_token: String,
    /// Supply a client configured by the host to override the direct peer transport.
    pub transport: Option<PeerTransport>,
    pub(crate) single_node: bool,
}

impl ClusterConfig {
    pub fn new(
        node_url: Url,
        replica_directory: impl Into<PathBuf>,
        replication_token: impl Into<String>,
    ) -> Self {
        Self {
            node_url,
            writer_url: None,
            bucket_election: false,
            preferred_leaders: Vec::new(),
            voters: Vec::new(),
            replace_voter: None,
            replica_directory: replica_directory.into(),
            replication_token: replication_token.into(),
            transport: None,
            single_node: false,
        }
    }
    /// Explicitly use the bucket-fenced election protocol.
    pub fn bucket_election(
        node_url: Url,
        replica_directory: impl Into<PathBuf>,
        replication_token: impl Into<String>,
    ) -> Self {
        let mut config = Self::new(node_url, replica_directory, replication_token);
        config.bucket_election = true;
        config
    }

    /// Run the explicitly bucket-fenced, single-server topology.
    pub fn single_node_bucket_election(directory: PathBuf) -> Result<Self> {
        let mut config = Self::single_node(directory)?;
        config.bucket_election = true;
        Ok(config)
    }

    /// Run one bucket-backed server with a persistent writer directory and no peer connections.
    pub fn single_node(directory: PathBuf) -> Result<Self> {
        let id = discovery::node_id(&directory)?;
        let mut config = Self::new(
            Url::parse(&format!("http://{id}.invalid/"))?,
            directory,
            uuid::Uuid::new_v4().to_string(),
        );
        config.single_node = true;
        Ok(config)
    }
}

struct Runtime<S> {
    state: Arc<S>,
    tasks: Vec<JoinHandle<()>>,
}

impl<S> Drop for Runtime<S> {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

#[derive(Clone)]
pub struct Coordinator(Arc<Runtime<Control>>);

struct Control {
    fixed_writer: Option<Url>,
    authority_root: Database,
    quorum: Option<Arc<quorum_store::QuorumStore>>,
    preferred_leaders: std::collections::HashMap<Url, usize>,
    single_node: bool,
    maintenance: maintenance::Observations,
    probe_mount: Option<DatabaseName>,
    node: Url,
    id: Uuid,
    deployment: String,
    directory: std::sync::RwLock<discovery::DirectoryCache>,
    changes: tokio::sync::Mutex<()>,
    leaving: std::sync::atomic::AtomicBool,
    hints: watch::Sender<()>,
    // Databases on this node share one background download slot. Foreground
    // range faults and replication never acquire it.
    seed_download: tokio::sync::Semaphore,
    last_hint: std::sync::Mutex<Option<Instant>>,
    ballots: std::sync::Mutex<Option<BallotBox>>,
    secret: String,
    sql_token: std::sync::OnceLock<String>,
    client: Client,
    sql_client: Client,
    elected: watch::Sender<Elected>,
}

struct Shared {
    prepared: watch::Sender<bool>,
    archive_progress: std::sync::Mutex<archive::Progress>,
    coordinator: Coordinator,
    name: Option<DatabaseName>,
    node: Url,
    local: Database,
    local_reader: Database,
    bucket_reader: Database,
    local_reads: crate::snapshot::ReadCache,
    bucket_reads: crate::snapshot::ReadCache,
    position: watch::Sender<Option<Receipt>>,
    seed_download_complete: std::sync::atomic::AtomicBool,
    feed_cache: feed_cache::FeedCache,
    local_probe_started: std::sync::Mutex<Option<Instant>>,
    elected: watch::Sender<DatabaseRole>,
}

#[derive(Default)]
struct Elected {
    epoch: Option<Receipt>,
    leader: Option<Url>,
    leadership: Option<ClusterLeadership>,
    latency_us: Option<u64>,
    last_sample: Option<Instant>,
}

#[derive(Default)]
struct DatabaseRole {
    adoption_failed: bool,
    epoch: Option<Receipt>,
    leader: Option<Url>,
    writer: Option<(Database, Receipt)>,
}

#[derive(Serialize, Deserialize)]
pub struct PeerStatus {
    deployment: String,
    id: Uuid,
    directory_version: Option<Receipt>,
    leaving: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    members: Vec<String>,
    campaign: Option<Campaign>,
    node: String,
    leader: Option<String>,
    latency_us: Option<u64>,
    local_ready: bool,
    applied_revision: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    archived_revision: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    oldest_unarchived_observed_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    seed_download_complete: Option<bool>,
}

#[allow(
    clippy::large_enum_variant,
    reason = "Keep local SQL routing allocation-free when returning the database handle"
)]
pub enum Route {
    Local { db: Database, epoch: Receipt },
    Remote(Url),
}

impl Cluster {
    /// Start a fixed writer. Supply a dedicated directory on this
    /// node for its replica and serve peer requests at the advertised base URL.
    /// Dropping the last cluster handle stops the background tasks.
    pub async fn open(
        authority: Database,
        local_dir: impl AsRef<Path>,
        node_url: Url,
        replication_token: String,
    ) -> Result<Self> {
        Self::open_configured(
            authority,
            ClusterConfig::new(node_url, local_dir.as_ref(), replication_token),
        )
    }

    /// Start a member of the explicitly elected, bucket-fenced topology.
    pub async fn open_with_bucket_election(
        authority: Database,
        local_dir: impl AsRef<Path>,
        node_url: Url,
        replication_token: String,
    ) -> Result<Self> {
        Self::open_configured(
            authority,
            ClusterConfig::bucket_election(node_url, local_dir.as_ref(), replication_token),
        )
    }

    /// Start a member using the host's explicit peer transport.
    pub async fn open_with_transport(
        authority: Database,
        local_dir: impl AsRef<Path>,
        node_url: Url,
        replication_token: String,
        transport: PeerTransport,
    ) -> Result<Self> {
        let mut config = ClusterConfig::new(node_url, local_dir.as_ref(), replication_token);
        config.transport = Some(transport);
        Self::open_configured(authority, config)
    }

    /// Start a member with the configured writer or explicit election settings.
    pub fn open_configured(authority: Database, config: ClusterConfig) -> Result<Self> {
        let local_dir = config.replica_directory.clone();
        let coordinator =
            Coordinator::new(&authority, authority.storage_prefix().clone(), config, None)?;
        Self::attach(&coordinator, authority, local_dir, None)
    }

    pub(crate) fn attach(
        coordinator: &Coordinator,
        authority: Database,
        local_dir: impl AsRef<Path>,
        name: Option<&DatabaseName>,
    ) -> Result<Self> {
        let control = &coordinator.0.state;
        let dir = local_dir.as_ref();
        if let Some(writer) = &control.fixed_writer {
            return fixed::attach(coordinator, authority, dir, name, writer);
        }
        std::fs::create_dir_all(dir)?;
        let disk = LocalFileSystem::new_with_prefix(dir)?;
        let store: Arc<dyn ObjectStore> = match name {
            Some(name) => Arc::new(PrefixStore::new(
                disk,
                name.storage_prefix(&Default::default()),
            )),
            None => Arc::new(disk),
        };
        let archive = control.quorum.as_ref().map(|_| authority.clone());
        let authority = match &control.quorum {
            Some(quorum) => {
                // Keep individually configured databases in distinct Raft namespaces,
                // even when their backup stores use identical object keys.
                let namespace = object_store::path::Path::from("databases").child(
                    name.map_or_else(|| "_".to_owned(), |name| format!("named-{}", name.as_str())),
                );
                authority.on_replicated_store(quorum, namespace)
            }
            None => authority,
        }
        .with_paged_checkpoints();
        let local = ReadReplica::on_demand_handle(&authority, store);
        let (local_reader, bucket_reader) = authority.replica_readers(&local)?;
        let database_url = |url: &Url| match name {
            Some(name) => name.member_url(url),
            None => Ok(url.clone()),
        };
        let node = database_url(&control.node)?;
        let state = Arc::new(Shared {
            prepared: watch::Sender::new(false),
            archive_progress: Default::default(),
            coordinator: coordinator.clone(),
            name: name.cloned(),
            node,
            local,
            local_reader,
            bucket_reader,
            local_reads: Default::default(),
            bucket_reads: Default::default(),
            position: watch::Sender::new(None),
            seed_download_complete: Default::default(),
            feed_cache: Default::default(),
            local_probe_started: Default::default(),
            elected: watch::Sender::new(DatabaseRole::default()),
        });
        let member = state.clone();
        let primary = authority.clone();
        let prepare = tokio::spawn(async move {
            let mut interval = TICK;
            loop {
                let initialized = match &archive {
                    Some(backup) => {
                        let quorum = member
                            .control()
                            .quorum
                            .as_ref()
                            .expect("configured archive");
                        archive::prepare(
                            &primary,
                            backup,
                            member.name.as_ref().map(DatabaseName::as_str),
                            quorum.archive_id(),
                        )
                        .await
                    }
                    None => {
                        archive::prepare_direct(&member.control().authority_root, &primary).await
                    }
                };
                match initialized {
                    Ok(()) => break,
                    Err(err) => primary.warn(
                        module_path!(),
                        format_args!("Preparing database {}: {err:#}", primary.prefix),
                    ),
                }
                tokio::time::sleep(interval).await;
                interval = (interval * 2).min(IDLE_INTERVAL);
            }
            member.prepared.send_replace(true);
            if let Some(backup) = archive {
                archive::run(member, primary, backup).await;
            }
        });
        let start = |work| {
            let mut prepared = state.prepared.subscribe();
            tokio::spawn(async move {
                if prepared.wait_for(|ready| *ready).await.is_ok() {
                    work.await;
                }
            })
        };
        use futures_util::FutureExt;
        let tasks = vec![
            prepare,
            start(adopt(state.clone(), authority.clone()).boxed()),
            start(monitor_local_storage(state.clone()).boxed()),
            start(warm_seed(state.clone()).boxed()),
            start(replicate(state.clone(), authority).boxed()),
        ];
        Ok(Self(Arc::new(Runtime { state, tasks })))
    }

    /// Configure the public SQL probe used when endorsing a writer.
    pub fn set_sql_token(&self, token: &str) -> Result<()> {
        validate_token(token)?;
        self.0
            .state
            .control()
            .sql_token
            .get_or_init(|| token.to_owned());
        Ok(())
    }

    #[cfg(feature = "http")]
    pub(crate) fn peer_token(&self) -> &str {
        &self.0.state.control().secret
    }

    pub fn coordinator(&self) -> &Coordinator {
        &self.0.state.coordinator
    }

    pub fn database_name(&self) -> Option<&DatabaseName> {
        self.0.state.name.as_ref()
    }

    /// Open this node's latest replica. A cold replica fetches missing ranges on demand.
    pub fn local_database(&self) -> Database {
        self.0.state.local.clone()
    }

    /// Last verified revision available to local reads. A fresh or rebuilding
    /// replica becomes ready after its first durable snapshot is installed.
    pub fn local_position(&self) -> Option<Receipt> {
        self.0.state.local_position()
    }

    /// Open a read-only snapshot on this member at or beyond a published revision.
    /// A cold or lagging mirror uses authoritative metadata and caches verified pages.
    pub async fn begin_replica_read(&self, minimum: u64) -> Result<crate::Transaction> {
        Ok(self.open_replica_read(minimum).await?.1)
    }

    pub fn replica_reader(&self, minimum: u64) -> &Database {
        if self.local_position().is_some_and(|p| p.revision >= minimum) {
            &self.0.state.local_reader
        } else {
            &self.0.state.bucket_reader
        }
    }

    pub async fn open_replica_read(&self, minimum: u64) -> Result<(Database, crate::Transaction)> {
        let state = &self.0.state;
        ensure!(
            *state.prepared.borrow(),
            "database initialization in progress"
        );
        if state.control().fixed_writer.is_some() {
            let tx = if state.local.replica_ready.is_some() {
                let position = state
                    .local_position()
                    .filter(|r| r.revision >= minimum)
                    .context("requested revision is not available on this replica")?;
                state
                    .local_reader
                    .begin_verified_replica_read(&state.local_reads, position)
                    .await?
            } else {
                state
                    .local_reader
                    .begin_cached_read(&state.local_reads)
                    .await?
            };
            ensure!(
                tx.receipt().revision > minimum.max(1),
                "requested revision is not present locally"
            );
            return Ok((state.local_reader.clone(), tx));
        }
        if let Some(position) = self.local_position().filter(|p| p.revision >= minimum)
            && let Ok(tx) = state
                .local_reader
                .begin_verified_replica_read(&state.local_reads, position)
                .await
            && tx.receipt().revision > minimum
        {
            return Ok((state.local_reader.clone(), tx));
        }
        let tx = match tokio::time::timeout(
            FAILOVER,
            state.bucket_reader.begin_cached_read(&state.bucket_reads),
        )
        .await
        {
            Ok(Ok(tx)) => tx,
            Ok(Err(crate::Error::Storage(_))) | Err(_) => {
                let cached = state
                    .bucket_reader
                    .cached_replica_snapshot(minimum)
                    .context(
                        "no verified snapshot at the requested revision during bucket outage",
                    )?;
                let tx = cached.begin_cached_read(&state.bucket_reads).await?;
                return Ok((cached, tx));
            }
            Ok(Err(err)) => return Err(err.into()),
        };
        ensure!(
            tx.receipt().revision > minimum.max(1),
            "requested revision has not been published"
        );
        Ok((state.bucket_reader.clone(), tx))
    }

    /// Current verified peer routes at this database's mount.
    pub fn peers(&self) -> Vec<Url> {
        self.0
            .state
            .peer_addresses()
            .into_iter()
            .map(|(_, url)| url)
            .collect()
    }

    pub(crate) fn single_node(&self) -> bool {
        self.0.state.control().single_node
    }

    #[cfg(feature = "http")]
    pub(crate) fn fixed(&self) -> bool {
        self.0.state.control().fixed_writer.is_some()
    }

    pub fn node_id(&self) -> Uuid {
        self.0.state.control().id
    }

    #[cfg(feature = "http")]
    pub(crate) fn replica_session_owner(&self) -> String {
        let control = self.0.state.control();
        if control.fixed_writer.is_some() {
            return fixed::replica_owner(&self.0.state);
        }
        match &control.quorum {
            // Every member has the same sorted roster before the directory is populated.
            Some(store) => store
                .voters
                .binary_search_by(|url| url.as_str().cmp(control.node.as_str()))
                .expect("local node is a configured voter")
                .to_string(),
            None => control.id.to_string(),
        }
    }

    #[cfg(feature = "http")]
    pub(crate) async fn replica_session_url(&self, owner: &str) -> Option<Url> {
        let state = &self.0.state;
        if state.control().fixed_writer.is_some() {
            return fixed::replica_url(state, owner);
        }
        if let Some(store) = &state.control().quorum {
            let base = store.voters.get(owner.parse::<usize>().ok()?)?;
            return Some(state.database_url(&Url::parse(base).ok()?));
        }
        self.resolve_member(owner.parse().ok()?).await
    }

    /// Resolve a stable member identity at this database's mount.
    pub fn member_url(&self, id: Uuid) -> Option<Url> {
        let state = &self.0.state;
        if id == self.node_id() {
            return Some(state.node.clone());
        }
        Some(state.database_url(&state.control().address(id)?))
    }

    pub async fn resolve_member(&self, id: Uuid) -> Option<Url> {
        let state = &self.0.state;
        if id == self.node_id() {
            return Some(state.node.clone());
        }
        let control = state.control();
        if control.single_node {
            return None;
        }
        if let Some(writer) = &control.fixed_writer {
            let peer = control.peer_status(writer).await?;
            return (peer.id == id).then(|| state.database_url(writer));
        }
        let mut tried = 0;
        if let Some(directory) = control.directory() {
            tried = directory.version.revision;
            if let Some(url) = directory
                .members
                .get(&id)
                .and_then(|m| m.address.as_deref())
                .and_then(|address| Url::parse(address).ok())
            {
                return Some(state.database_url(&url));
            }
        }
        if let Some(hint) = control
            .routing_hint()
            .filter(|d| d.version.revision > tried)
        {
            tried = hint.version.revision;
            if let Some(url) = state.verify_member_route(&hint, id).await {
                return Some(url);
            }
        }
        let directory = control.refresh_routes(tried).await?;
        state.verify_member_route(&directory, id).await
    }

    /// Request departure from this deployment before closing its HTTP listener.
    pub async fn leave(&self) -> Result<()> {
        if self.single_node() || self.0.state.control().fixed_writer.is_some() {
            return Ok(());
        }
        self.0.state.control().leave().await
    }

    pub fn node_url(&self) -> &Url {
        &self.0.state.node
    }

    /// True when this member can serve SQL locally or through a peer.
    pub async fn can_serve_sql(&self) -> bool {
        if self.0.state.control().fixed_writer.is_some() {
            return self.local_position().is_some() || self.leader_ready().await;
        }
        if !*self.0.state.prepared.borrow() {
            return false;
        }
        if self.local_position().is_some() {
            return true;
        }
        if let Some(cached) = self.0.state.bucket_reader.cached_replica_snapshot(0)
            && matches!(tokio::time::timeout(TICK, cached.begin()).await, Ok(Ok(_)))
        {
            return true;
        }
        // A slow writer probe must not hold up a working replica route.
        tokio::select! {
            true = self.leader_ready() => true,
            Ok(Ok(_)) = tokio::time::timeout(TICK, self.open_replica_read(0)) => true,
            else => false,
        }
    }

    pub fn sql_client(&self) -> &Client {
        &self.0.state.control().sql_client
    }

    /// A forwarded request can outlive the leader that received it. Wait for a
    /// newer epoch only after observing the target as owner. A cold proxy can
    /// legitimately discover the new route before its own lease view catches up.
    #[cfg(feature = "http")]
    pub(crate) async fn wait_for_writer_handoff(&self, target: &Url) {
        let mut roles = self.0.state.elected.subscribe();
        let epoch = match roles
            .wait_for(|role| role.leader.as_ref() == Some(target) && role.epoch.is_some())
            .await
        {
            Ok(role) => role.epoch.expect("observed a writer epoch"),
            Err(_) => return,
        };
        // A failed probe can temporarily clear the view. Only a confirmed
        // successor retires an otherwise healthy in-flight SQL request.
        let _ = roles
            .wait_for(|role| {
                role.epoch
                    .is_some_and(|next| next.revision > epoch.revision)
            })
            .await;
    }

    /// Resolve a main request to the configured writer or the elected owner.
    pub async fn route(&self) -> Result<Route> {
        self.route_with_head().await.map(|(route, _)| route)
    }

    pub(crate) async fn route_with_head(&self) -> Result<(Route, Option<Receipt>)> {
        let state = &self.0.state;
        if state.control().fixed_writer.is_some() {
            let role = state.elected.borrow();
            let route = role
                .route(&state.node)
                .context("fixed writer is starting")?;
            return Ok((route, None));
        }
        let deadline = tokio::time::Instant::now() + FAILOVER;
        let mut terms = state.control().elected.subscribe();
        let mut roles = state.elected.subscribe();
        loop {
            let (term, leader) = {
                let view = terms.borrow_and_update();
                (
                    view.leadership.as_ref().map(ClusterLeadership::epoch),
                    view.leader.clone(),
                )
            };
            if let Some(store) = &state.control().quorum {
                // The SQL lease observer can be one tick behind a Raft election.
                // Route from the current voter view, then fence SQL at the destination.
                let raft = store.active().context("quorum is starting")?;
                let (id, raft_term) = raft
                    .observed_leader()
                    .context("quorum election in progress")?;
                if id != raft.node_id() {
                    let peer = Url::parse(&format!("{}/", raft.voter_url(id)?))?;
                    return Ok((Route::Remote(state.database_url(&peer)), None));
                }
                if term.is_none_or(|epoch| epoch.revision != raft_term) {
                    tokio::time::timeout_at(deadline, terms.changed()).await??;
                    continue;
                }
            }
            if let Some(term) = term {
                // A follower may forward as soon as it sees the lease. Let the
                // first SQL request wait for this database's fenced checkpoint.
                let writer = tokio::select! {
                    biased;
                    _ = terms.changed() => continue,
                    ready = roles.wait_for(|view| view.epoch == Some(term)
                        && (view.adoption_failed || view.writer.is_some())) => ready?.writer.clone(),
                    _ = tokio::time::sleep_until(deadline) => anyhow::bail!("database adoption timed out"),
                };
                let (db, epoch) = writer.context("database writer unavailable")?;
                let head = state.verify_writer(term, &db, epoch, FAILOVER).await?;
                return Ok((Route::Local { db, epoch }, Some(head)));
            }
            if state.control().single_node {
                anyhow::ensure!(leader.is_none(), "another process owns the database");
                tokio::time::timeout_at(deadline, terms.changed()).await??;
                continue;
            }
            if let Some(peer) = leader.filter(|url| url != &state.control().node) {
                return Ok((Route::Remote(state.database_url(&peer)), None));
            }
            return state
                .discover_writer()
                .await
                .map(|peer| (Route::Remote(peer), None))
                .context("leader election in progress");
        }
    }
}

fn member_names(node: &Url, peers: &[Url]) -> Vec<String> {
    let mut names: Vec<_> = peers
        .iter()
        .chain([node])
        .map(ToString::to_string)
        .collect();
    names.sort();
    names
}

pub fn validate_token(token: &str) -> Result<()> {
    ensure!(
        !token.is_empty() && token.bytes().all(|byte| byte.is_ascii_graphic()),
        "expected a nonempty token without whitespace"
    );
    Ok(())
}

impl Shared {
    async fn verify_member_route(&self, directory: &ClusterDirectory, id: Uuid) -> Option<Url> {
        let url = Url::parse(directory.members.get(&id)?.address.as_deref()?).ok()?;
        let peer = self.control().peer_status(&url).await?;
        (peer.id == id).then(|| self.database_url(&url))
    }

    fn peer_addresses(&self) -> Vec<(Uuid, Url)> {
        self.control()
            .peer_addresses()
            .into_iter()
            .map(|(id, url)| (id, self.database_url(&url)))
            .collect()
    }

    fn local_position(&self) -> Option<Receipt> {
        if self.control().fixed_writer.as_ref() == Some(&self.control().node) {
            return *self.position.borrow();
        }
        self.position.borrow().filter(|_| {
            self.local.replica_available()
                && self
                    .local_probe_started
                    .lock()
                    .unwrap()
                    .is_none_or(|start| start.elapsed() < IDLE_INTERVAL)
        })
    }

    fn control(&self) -> &Control {
        &self.coordinator.0.state
    }

    // Both the node lease and this database's adoption must still authorize SQL.
    async fn verify_writer(
        &self,
        term: Receipt,
        db: &Database,
        epoch: Receipt,
        timeout: Duration,
    ) -> Result<Receipt> {
        let lease = self
            .control()
            .owned_leadership()
            .filter(|lease| lease.epoch() == term)
            .context("node no longer owns this generation")?;
        let verify = async {
            if let Some(store) = &self.control().quorum {
                let node = store.node().await?;
                let scan = db.pinned_history_scan(&db.epoch_cache);
                let (_, (_, history)) = node
                    .with_read_view(async { tokio::try_join!(lease.verify(), scan) })
                    .await?;
                Ok::<_, anyhow::Error>(db.remember_ownership(history))
            } else {
                let (_, head) = tokio::try_join!(lease.verify(), db.ownership_head())?;
                Ok(head)
            }
        };
        let head = tokio::time::timeout(timeout, verify)
            .await
            .context("writer epoch check timed out")??;
        let (tip, current) = head.context("database has no published writer")?;
        ensure!(current == Some(epoch), "database epoch changed");
        Ok(tip)
    }

    fn database_url(&self, base: &Url) -> Url {
        match &self.name {
            Some(name) => name.member_url(base).expect("validated HTTP base"),
            None => base.clone(),
        }
    }
}

impl DatabaseRole {
    fn ends_replication(&self, route: &Route, term: Receipt) -> bool {
        match route {
            // Reading the authority and publishing a feed requires an owned
            // grant. Withdraw the local source as soon as ownership is unknown.
            Route::Local { .. } => self.epoch != Some(term) || self.writer.is_none(),
            // A follower's lease GET can fail while its authenticated HTTP
            // stream is healthy. Each frame still verifies against its durable
            // predecessor. Switch sources when a new term or owner is observed.
            Route::Remote(source) => {
                self.epoch.is_some_and(|epoch| epoch != term)
                    || self.leader.as_ref().is_some_and(|owner| owner != source)
            }
        }
    }

    fn route(&self, node: &Url) -> Option<Route> {
        let url = self.leader.as_ref()?;
        if url == node {
            let (db, epoch) = self.writer.as_ref()?;
            Some(Route::Local {
                db: db.clone(),
                epoch: *epoch,
            })
        } else {
            Some(Route::Remote(url.clone()))
        }
    }
}

impl Cluster {
    pub fn status(&self, brief: bool) -> PeerStatus {
        let state = &self.0.state;
        state.control().status(Some(state), brief)
    }

    pub async fn writer(&self) -> Option<Writer> {
        let state = &self.0.state;
        Some(Writer {
            node: state.node.to_string(),
            id: state.control().id,
            deployment: state.control().deployment.clone(),
            epoch: state.local_writer().await?,
        })
    }
}

#[cfg(test)]
mod tests;
