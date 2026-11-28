//! Elect a bucket-fenced writer, route SQL to it, and replicate its published
//! history into each member's own read-only store.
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

mod coordinator;
mod databases;
mod discovery;
mod election;
mod feed_cache;
mod maintenance;
mod replication;
mod stream;
pub(crate) mod sync;
pub use sync::SyncError;
mod transport;
pub use databases::DatabaseName;
pub use discovery::{Arrival, Endorsement, PeerDirectory, Proposal};
pub use election::{Vote, Writer};
pub use maintenance::{Identity, Probe};
pub use transport::PeerTransport;

pub const FORWARDED: &str = "x-limebase-forwarded";
pub const WRITER_PROBE: &str = "x-limebase-writer-probe";

use election::{BallotBox, Campaign, elect, monitor_writer};
use replication::{adopt, monitor_local_storage, replicate, warm_seed};

const TICK: Duration = Duration::from_secs(1);
const FAILOVER: Duration = Duration::from_secs(6);
// A successor waits out this interval after acquiring the bucket lease. The
// incumbent measures from the start of its last successful conditional renewal.
const LOCAL_GRANT: Duration = Duration::from_secs(3);
const IDLE_INTERVAL: Duration = Duration::from_secs(5);

/// A database on a cluster member. Members discover one another through their shared lease.
#[derive(Clone)]
pub struct Cluster(Arc<Runtime<Shared>>);

/// Where a bucket-backed SQL server persists a commit before acknowledging it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum CommitDurability {
    #[default]
    Local,
    Bucket,
}

/// Peer settings for a clustered service. The advertised URL includes the host application's mount.
pub struct ClusterConfig {
    pub node_url: Url,
    /// Advertised member URLs in election preference order, highest first.
    /// Use the same order on every member. A healthy leader keeps its lease.
    pub preferred_leaders: Vec<Url>,
    pub replica_directory: PathBuf,
    pub replication_token: String,
    /// Supply a client configured by the host to override the direct peer transport.
    pub transport: Option<PeerTransport>,
    pub commit_durability: CommitDurability,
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
            preferred_leaders: Vec::new(),
            replica_directory: replica_directory.into(),
            replication_token: replication_token.into(),
            transport: None,
            commit_durability: CommitDurability::Local,
            single_node: false,
        }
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
    durability: CommitDurability,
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
    draining: std::sync::atomic::AtomicBool,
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
    coordinator: Coordinator,
    name: Option<DatabaseName>,
    node: Url,
    local: Database,
    writer_root: Option<PathBuf>,
    // A transient lease error withdraws the SQL route immediately. Keep the
    // durable writer available for clean shutdown even while re-adoption runs.
    last_local_writer: std::sync::Mutex<Option<Database>>,
    local_reader: Database,
    bucket_reader: Database,
    local_reads: crate::snapshot::ReadCache,
    bucket_reads: crate::snapshot::ReadCache,
    position: watch::Sender<Option<Receipt>>,
    pulls: tokio::sync::mpsc::Sender<sync::PullRequest>,
    push_gate: sync::SyncGate,
    pull_gate: sync::SyncGate,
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
    renewal_started: Option<(Instant, std::time::SystemTime)>,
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
    seed_download_complete: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    bucket_synced_revision: Option<u64>,
}

pub enum Route {
    Local { db: Database, epoch: Receipt },
    Remote(Url),
}

impl Cluster {
    /// Start election and replication. Supply a dedicated directory on this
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

    /// Start a member using the host's explicit peer transport.
    pub async fn open_with_transport(
        authority: Database,
        local_dir: impl AsRef<Path>,
        node_url: Url,
        replication_token: String,
        transport: PeerTransport,
    ) -> Result<Self> {
        Self::open_with_durability(
            authority,
            local_dir,
            node_url,
            replication_token,
            transport,
            CommitDurability::Local,
        )
    }

    /// Start a member that acknowledges commits at the configured storage boundary.
    pub fn open_with_durability(
        authority: Database,
        local_dir: impl AsRef<Path>,
        node_url: Url,
        replication_token: String,
        transport: PeerTransport,
        durability: CommitDurability,
    ) -> Result<Self> {
        let mut config = ClusterConfig::new(node_url, local_dir.as_ref(), replication_token);
        config.transport = Some(transport);
        config.commit_durability = durability;
        Self::open_configured(authority, config)
    }

    /// Start a member with cluster-wide election preferences and host-supplied settings.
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
        std::fs::create_dir_all(dir)?;
        let disk = LocalFileSystem::new_with_prefix(dir)?;
        let store: Arc<dyn ObjectStore> = match name {
            Some(name) => Arc::new(PrefixStore::new(
                disk,
                name.storage_prefix(&Default::default()),
            )),
            None => Arc::new(disk),
        };
        let authority = authority.with_paged_checkpoints();
        let local = ReadReplica::on_demand_handle(&authority, store);
        let (local_reader, bucket_reader) = authority.replica_readers(&local)?;
        let database_url = |url: &Url| match name {
            Some(name) => name.member_url(url),
            None => Ok(url.clone()),
        };
        let node = database_url(&control.node)?;
        let writer_root = authority.local_store.is_none().then(|| {
            name.map_or_else(|| dir.to_owned(), |n| n.replica_directory(dir))
                .join(".writer")
        });
        let (pulls, requests) = tokio::sync::mpsc::channel(1);
        let state = Arc::new(Shared {
            pulls,
            push_gate: Default::default(),
            pull_gate: Default::default(),
            writer_root,
            last_local_writer: Default::default(),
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
        let tasks = vec![
            tokio::spawn(adopt(state.clone(), authority.clone())),
            tokio::spawn(monitor_local_storage(state.clone())),
            tokio::spawn(warm_seed(state.clone())),
            tokio::spawn(replicate(state.clone(), authority, requests)),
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
        if self.local_position().is_some_and(|p| p.revision >= minimum)
            && let Ok(tx) = state
                .local_reader
                .begin_cached_read(&state.local_reads)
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

    pub fn node_id(&self) -> Uuid {
        self.0.state.control().id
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

    pub(crate) fn stop_local_admission(&self) {
        self.0
            .state
            .control()
            .draining
            .store(true, std::sync::atomic::Ordering::Release);
    }

    pub(crate) async fn drain_local_writer(&self) -> Result<()> {
        let writer = self.0.state.last_local_writer.lock().unwrap().clone();
        if let Some(db) = writer {
            // Let an append already inside the fsync boundary settle. A pinned
            // transaction can delay graceful shutdown up to the caller's deadline.
            let _transactions = db.admission.write().await;
            db.upload_through(u64::MAX).await?;
        }
        Ok(())
    }

    /// Request departure from this deployment before closing its HTTP listener.
    pub async fn leave(&self) -> Result<()> {
        self.stop_local_admission();
        self.drain_local_writer().await?;
        self.depart().await
    }

    pub(crate) async fn depart(&self) -> Result<()> {
        if self.single_node() {
            return Ok(());
        }
        self.0.state.control().leave().await
    }

    pub fn node_url(&self) -> &Url {
        &self.0.state.node
    }

    /// True when this member can serve SQL locally or through a peer.
    pub async fn can_serve_sql(&self) -> bool {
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

    /// Resolve a leader request. A local writer proves it still owns the bucket
    /// epoch. Callers forwarding to a peer must let that peer check ownership.
    pub async fn route(&self) -> Result<Route> {
        self.route_with_head().await.map(|(route, _)| route)
    }

    pub(crate) async fn route_with_head(&self) -> Result<(Route, Option<Receipt>)> {
        let state = &self.0.state;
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
            .elected
            .borrow()
            .leadership
            .clone()
            .filter(|lease| lease.epoch() == term)
            .context("node no longer owns this generation")?;
        let head = tokio::time::timeout(timeout, async {
            if db.has_local_commits() {
                db.check_local_admission()?;
                Ok::<_, anyhow::Error>(db.ownership_head().await?)
            } else {
                Ok(tokio::try_join!(lease.verify(), db.ownership_head())?.1)
            }
        })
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
