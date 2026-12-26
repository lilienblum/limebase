//! Route SQL to the configured writer of each database and serve replicated snapshots.
use std::{
    path::{Path, PathBuf},
    sync::{Arc, RwLock},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use reqwest::{Client, StatusCode, Url};
use serde::{Deserialize, Serialize};
use tokio::{sync::watch, task::JoinHandle};
use uuid::Uuid;

use crate::native_archive::{NativeArchive, replica::NativeReplica};
use crate::{Database, Receipt};

mod archive;
pub use archive::BackupResult;
mod authority;
mod databases;
#[cfg(feature = "http")]
pub(crate) use databases::REPLICA_SUFFIX;
pub(crate) use databases::check_storage_paths;
mod diagnostics;
pub use diagnostics::{ArchiveCheckpoint, ClusterDiagnostics, MemberDiagnostics};
mod reader;
pub(crate) use reader::NativeRead;
mod fixed;
mod recover;

mod stream;
#[cfg(feature = "http")]
pub(crate) use stream::serve_duplex;
mod transport;
#[cfg(feature = "http")]
pub(crate) use databases::Primitive;
pub use databases::{DatabaseName, check_server_storage_paths, s3_archive_prefix};

pub use stream::ARCHIVE_PROOF;
pub use transport::PeerTransport;
pub(crate) use transport::read_control_body;

const TICK: Duration = Duration::from_secs(1);
const IDLE_INTERVAL: Duration = Duration::from_secs(5);
const FIXED_PRIMARY_NODE: &str = "http://primary.invalid/";

/// A database has one configured writer. Its replicas use the writer's base
/// address including any application mount, before the database name segment.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DatabaseRole {
    Writer,
    Replica(Url),
}

/// Periodic full backups for active native writers. SQL streams between
/// checkpoints. KV only publishes full checkpoints (hourly by default).
/// Deletion is opt-in and always verifies two generations.
#[derive(Clone, Copy, Debug)]
pub struct BackupSchedule {
    interval: Duration,
    prune: bool,
}

impl BackupSchedule {
    pub fn new(interval: Duration) -> Result<Self> {
        ensure!(
            !interval.is_zero() && Instant::now().checked_add(interval).is_some(),
            "invalid full backup interval"
        );
        Ok(Self {
            interval,
            prune: false,
        })
    }

    /// Retire older generations after restoring and verifying both newer generations.
    /// Requires read/write/list/delete permissions and local restore space.
    pub fn with_pruning(mut self) -> Self {
        self.prune = true;
        self
    }
}

#[derive(Clone)]
pub struct ClusterConfig {
    pub node_url: Url,
    pub role: DatabaseRole,
    /// Other advertised server addresses. When supplied, forwarded sessions can
    /// return only to these peers or this node. The list never grants write access.
    pub peers: Vec<Url>,
    pub replica_directory: PathBuf,
    pub replication_token: String,
    pub transport: Option<PeerTransport>,
    schedule: Option<BackupSchedule>,
    pub(crate) single_node: bool,
    pub(crate) configured_only: bool,
}

impl ClusterConfig {
    pub fn new(
        node_url: Url,
        replica_directory: impl Into<PathBuf>,
        replication_token: impl Into<String>,
    ) -> Self {
        Self {
            node_url,
            role: DatabaseRole::Writer,
            peers: Vec::new(),
            replica_directory: replica_directory.into(),
            replication_token: replication_token.into(),
            transport: None,
            schedule: None,
            single_node: false,
            configured_only: false,
        }
    }

    /// Use a fixed primary endpoint configured on each replica. Nodes do not advertise an address.
    pub fn fixed(
        directory: impl Into<PathBuf>,
        replication_token: impl Into<String>,
    ) -> Result<Self> {
        let mut config = Self::new(
            Url::parse(FIXED_PRIMARY_NODE)?,
            directory,
            replication_token,
        );
        config.configured_only = true;
        Ok(config)
    }

    pub fn follow(mut self, writer_url: Url) -> Self {
        self.role = DatabaseRole::Replica(writer_url);
        self
    }

    /// Applies to writers only. Replicas never schedule backups or cleanup.
    pub fn with_backup_schedule(mut self, schedule: BackupSchedule) -> Self {
        self.schedule = Some(schedule);
        self
    }

    pub fn with_peers(mut self, peers: impl IntoIterator<Item = Url>) -> Self {
        self.peers = peers.into_iter().collect();
        self
    }

    #[cfg(feature = "http")]
    pub(crate) fn with_shared_transport(mut self) -> Result<Self> {
        if self.transport.is_none() {
            self.transport = Some(PeerTransport::direct_http2()?);
        }
        Ok(self)
    }

    #[cfg(feature = "http")]
    pub(crate) fn validate_on_demand(&self) -> Result<()> {
        Control::new(self, self.role.clone(), self.peers.clone()).map(|_| ())
    }

    /// Serve a bucket-backed writer on one persistent disk, without peer endpoints.
    pub fn single_node(directory: PathBuf) -> Result<Self> {
        let mut config = Self::fixed(directory, Uuid::new_v4().to_string())?;
        config.single_node = true;
        Ok(config)
    }
}

#[derive(Clone)]
pub struct Cluster(Arc<Runtime>);

struct Runtime {
    state: Arc<Shared>,
    tasks: std::sync::Mutex<Vec<JoinHandle<()>>>,
}

impl Drop for Runtime {
    fn drop(&mut self) {
        for task in self.tasks.get_mut().unwrap().drain(..) {
            task.abort();
        }
    }
}

struct Control {
    schedule: Option<BackupSchedule>,
    node: Url,
    writer: Url,
    peers: std::sync::RwLock<Vec<Url>>,
    #[cfg(feature = "http")]
    single_node: bool,
    configured_only: bool,
    id: Uuid,
    secret: watch::Sender<Arc<str>>,
    client: Arc<Client>,
    duplex: bool,
}

impl Control {
    fn token(&self) -> Arc<str> {
        self.secret.borrow().clone()
    }

    fn new(config: &ClusterConfig, role: DatabaseRole, peers: Vec<Url>) -> Result<Self> {
        validate_token(&config.replication_token)?;
        let mut node = config.node_url.clone();
        if config.configured_only && matches!(role, DatabaseRole::Replica(_)) {
            // Replica-local sessions remain distinct even when nodes have no URL.
            node = Url::parse(&format!("http://{}.invalid/", Uuid::new_v4().simple()))?;
        }
        transport::normalize(&mut node)?;
        let replica = matches!(role, DatabaseRole::Replica(_));
        let writer = match role {
            DatabaseRole::Writer => node.clone(),
            DatabaseRole::Replica(mut url) => {
                transport::normalize(&mut url).context("invalid writer URL")?;
                ensure!(
                    !config.single_node && url != node,
                    "a replica requires a different advertised writer"
                );
                url
            }
        };
        let peers = validate_peers(&node, config.single_node, peers)?;
        ensure!(
            !config.configured_only || peers.is_empty(),
            "fixed primary configuration does not use a peer list"
        );
        check_writer_peer(&node, &writer, &peers)?;
        let clients = match &config.transport {
            Some(clients) => clients.clone(),
            None => PeerTransport::direct_http2()?,
        };
        Ok(Self {
            node,
            writer,
            peers: std::sync::RwLock::new(peers),
            #[cfg(feature = "http")]
            single_node: config.single_node,
            configured_only: config.configured_only,
            schedule: config.schedule,
            id: Uuid::new_v4(),
            secret: watch::Sender::new(Arc::from(config.replication_token.as_str())),
            client: clients.mount(replica)?,
            duplex: clients.duplex(),
        })
    }
}

fn validate_peers(node: &Url, single_node: bool, mut peers: Vec<Url>) -> Result<Vec<Url>> {
    for peer in &mut peers {
        transport::normalize(peer).context("invalid peer URL")?;
        ensure!(peer != node, "peers must contain only other servers");
    }
    peers.sort_by(|a, b| a.as_str().cmp(b.as_str()));
    ensure!(
        !peers.windows(2).any(|w| w[0] == w[1]),
        "duplicate peer URL"
    );
    ensure!(
        !single_node || peers.is_empty(),
        "standalone writer cannot configure peers"
    );
    Ok(peers)
}

fn check_writer_peer(node: &Url, writer: &Url, peers: &[Url]) -> Result<()> {
    ensure!(
        writer == node || peers.is_empty() || peers.contains(writer),
        "the writer must be in the configured peer list"
    );
    Ok(())
}

struct Writer {
    db: Database,
    backup: archive::BackupHandle,
}

struct Shared {
    #[cfg(feature = "http")]
    replica_session: std::sync::OnceLock<fixed::SessionDomain>,
    authority: authority::Authority,
    directory: PathBuf,
    owner: std::sync::OnceLock<Uuid>,
    local_probe_started: std::sync::Mutex<Option<Instant>>,
    receiver: tokio::sync::OnceCell<Arc<NativeReplica>>,
    rebuilding: std::sync::atomic::AtomicBool,
    archive: Database,
    control: Control,
    name: Option<DatabaseName>,
    node: Url,
    writer: RwLock<Option<Writer>>,
    prepared: watch::Sender<bool>,
    archive_progress: std::sync::Mutex<archive::Progress>,
    local: Database,
    cold_reads: fixed::ColdReads,
    position: watch::Sender<Option<Receipt>>,
    seed_download_complete: std::sync::atomic::AtomicBool,
}

impl Shared {
    fn is_writer(&self) -> bool {
        self.authority.is_writer()
    }

    fn with_writer<R>(&self, f: impl FnOnce(&Writer) -> R) -> Option<R> {
        self.writer
            .read()
            .unwrap()
            .as_ref()
            .filter(|_| self.is_writer())
            .map(f)
    }

    fn writer_db(&self) -> Option<Database> {
        self.with_writer(|writer| writer.db.clone())
    }

    fn writer_ready(&self) -> bool {
        self.with_writer(|_| ()).is_some()
    }

    fn writer_url(&self) -> Url {
        self.authority.writer_url()
    }

    fn local_read_ready(&self) -> bool {
        if self.is_writer() {
            return self.writer_ready();
        }
        !self.rebuilding.load(std::sync::atomic::Ordering::Acquire)
            && *self.prepared.borrow()
            && self.local.replica_available()
            && self
                .local_probe_started
                .lock()
                .unwrap()
                .is_none_or(|t| t.elapsed() < IDLE_INTERVAL)
    }

    fn local_position(&self) -> Option<Receipt> {
        let receipt = *self.position.borrow();
        receipt.filter(|_| self.local_read_ready())
    }

    fn readable_archive_revision(&self) -> Option<u64> {
        if self.is_writer() || *self.prepared.borrow() {
            self.cold_reads.revision()
        } else {
            None
        }
    }

    fn control_url(&self, member: &Url, action: &str) -> Result<Url> {
        match &self.name {
            Some(name) => name.control_url(member, action),
            None => Ok(member.join(&format!("cluster/v1/{action}"))?),
        }
    }

    fn database_url(&self, base: &Url) -> Url {
        self.name.as_ref().map_or_else(
            || base.clone(),
            |n| n.member_url(base).expect("validated HTTP base"),
        )
    }

    #[cfg(feature = "http")]
    fn allowed_destination(&self, url: &Url) -> bool {
        if self.control.configured_only {
            return url == &self.node;
        }
        let peers = self.control.peers.read().unwrap();
        self.name.is_none() && peers.is_empty()
            || url == &self.node
            || url == &self.database_url(&self.writer_url())
            || peers.iter().any(|peer| self.database_url(peer) == *url)
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct PeerStatus {
    pub node: String,
    pub id: Uuid,
    pub primary: String,
    pub disk_id: Uuid,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub archive_id: Option<Uuid>,
    pub write_ready: bool,
    pub local_ready: bool,
    pub applied_revision: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub archived_revision: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub oldest_unarchived_observed_ms: Option<u64>,
    pub seed_download_complete: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub archive_read_revision: Option<u64>,
}

#[allow(
    clippy::large_enum_variant,
    reason = "Keep local SQL routing allocation-free"
)]
pub enum Route {
    Local { db: Database },
    Remote(Url),
}

impl Cluster {
    /// Open the unnamed database according to the server's default role.
    pub fn open_configured(archive: Database, config: ClusterConfig) -> Result<Self> {
        Self::open_database(archive, &config, None)
    }

    pub(crate) fn open_database(
        archive: Database,
        config: &ClusterConfig,
        name: Option<&DatabaseName>,
    ) -> Result<Self> {
        check_storage_paths(&config.replica_directory, [(name, &archive)])?;
        let control = Control::new(config, config.role.clone(), config.peers.clone())?;
        fixed::attach(control, archive, &config.replica_directory, name)
    }

    #[cfg(feature = "http")]
    pub(crate) async fn wait_for_startup(&self) -> bool {
        if *self.0.state.prepared.borrow() {
            return true;
        }
        // Give the first request time to use the database that its own arrival opened.
        // Existing routing still decides what can be served if recovery takes longer.
        let mut ready = self.0.state.prepared.subscribe();
        tokio::time::timeout(IDLE_INTERVAL, ready.wait_for(|ready| *ready))
            .await
            .is_ok_and(|result| result.is_ok())
    }

    #[cfg(feature = "http")]
    pub(crate) fn open_named(
        databases: impl Iterator<Item = (DatabaseName, Database, DatabaseRole, Vec<Url>)>,
        config: ClusterConfig,
    ) -> Result<Vec<(DatabaseName, Self)>> {
        ensure!(
            config.peers.is_empty(),
            "configure peers on each named database"
        );
        let config = config.with_shared_transport()?;
        // Validate all peer routes before any database starts claiming its archive.
        let mounts = databases
            .map(|(name, db, role, peers)| Ok((name, db, Control::new(&config, role, peers)?)))
            .collect::<Result<Vec<_>>>()?;
        mounts
            .into_iter()
            .map(|(name, db, control)| {
                let member = fixed::attach(control, db, &config.replica_directory, Some(&name))?;
                Ok((name, member))
            })
            .collect()
    }

    #[cfg(feature = "http")]
    pub(crate) async fn stop_workers(&self) {
        let tasks = std::mem::take(&mut *self.0.tasks.lock().unwrap());
        for task in &tasks {
            task.abort();
        }
        for task in tasks {
            let _ = task.await;
        }
    }

    pub fn node_url(&self) -> &Url {
        &self.0.state.node
    }
    pub fn node_id(&self) -> Uuid {
        self.0.state.control.id
    }
    #[cfg(feature = "http")]
    pub(crate) fn control_url(&self, member: &Url, action: &str) -> Result<Url> {
        self.0.state.control_url(member, action)
    }

    pub fn database_name(&self) -> Option<&DatabaseName> {
        self.0.state.name.as_ref()
    }
    pub fn local_database(&self) -> Database {
        self.0.state.local.clone()
    }
    pub fn local_position(&self) -> Option<Receipt> {
        self.0.state.local_position()
    }
    pub(crate) fn local_read_ready(&self) -> bool {
        self.0.state.local_read_ready()
    }
    pub fn route(&self) -> Result<Route> {
        let state = &self.0.state;
        state.authority.check_health()?;
        if state.is_writer() {
            Ok(Route::Local {
                db: state.writer_db().context("writer is recovering")?,
            })
        } else {
            let role = state.authority.current();
            ensure!(
                !role.rejected_primary,
                "selected primary belongs to a different archive"
            );
            Ok(Route::Remote(state.database_url(&role.writer)))
        }
    }

    #[cfg(feature = "http")]
    pub(crate) fn validated_database_peers(&self, peers: Vec<Url>) -> Result<Vec<Url>> {
        let c = &self.0.state.control;
        ensure!(
            !c.configured_only || peers.is_empty(),
            "fixed primary configuration does not use a peer list"
        );
        let peers = validate_peers(&c.node, c.single_node, peers)?;
        check_writer_peer(&c.node, &self.0.state.writer_url(), &peers)?;
        Ok(peers)
    }

    #[cfg(feature = "http")]
    pub(crate) fn set_database_peers(&self, validated: Vec<Url>) {
        *self.0.state.control.peers.write().unwrap() = validated;
    }

    pub fn peers(&self) -> Vec<Url> {
        let state = &self.0.state;
        state
            .control
            .peers
            .read()
            .unwrap()
            .iter()
            .map(|url| state.database_url(url))
            .collect()
    }

    #[cfg(feature = "http")]
    pub(crate) fn cached_archive_proof(&self) -> Option<&str> {
        self.0
            .state
            .replica_session
            .get()
            .map(|domain| domain.proof.as_str())
    }
    #[cfg(feature = "http")]
    pub(crate) fn replica_baton_prefix(&self) -> Option<&str> {
        self.0
            .state
            .replica_session
            .get()
            .map(|domain| domain.baton_prefix.as_str())
    }
    #[cfg(feature = "http")]
    pub(crate) fn replica_session_url(&self, owner: &str) -> Option<Url> {
        let state = &self.0.state;
        let url = fixed::replica_url(state, owner)?;
        if state.control.configured_only && !state.is_writer() {
            let primary_origin = Url::parse(FIXED_PRIMARY_NODE).expect("fixed primary identity");
            if url == state.database_url(&primary_origin) {
                return Some(state.database_url(&state.writer_url()));
            }
        }
        state.allowed_destination(&url).then_some(url)
    }
    #[cfg(feature = "http")]
    pub(crate) fn peer_credentials(&self) -> watch::Receiver<Arc<str>> {
        self.0.state.control.secret.subscribe()
    }
    #[cfg(feature = "http")]
    pub(crate) fn rotate_replication_token(&self, token: &str) -> Result<()> {
        validate_token(token)?;
        self.0.state.control.secret.send_if_modified(|current| {
            if current.as_ref() == token {
                return false;
            }
            *current = Arc::from(token);
            true
        });
        Ok(())
    }
    #[cfg(feature = "http")]
    pub(crate) fn single_node(&self) -> bool {
        self.0.state.control.single_node
    }
    #[cfg(feature = "http")]
    pub(crate) fn sql_client(&self) -> &Client {
        &self.0.state.control.client
    }

    pub async fn begin_replica_read(&self, minimum: u64) -> Result<crate::Transaction> {
        Ok(self.open_replica_read(minimum).await?.1)
    }
    pub async fn open_replica_read(&self, minimum: u64) -> Result<(Database, crate::Transaction)> {
        fixed::open_read(&self.0.state, minimum).await
    }

    #[cfg(feature = "http")]
    pub(crate) fn rebuilding_replica(&self) -> bool {
        self.0
            .state
            .rebuilding
            .load(std::sync::atomic::Ordering::Acquire)
    }
    #[cfg(feature = "http")]
    pub(crate) fn replica_admitted(&self) -> bool {
        self.0.state.is_writer() || *self.0.state.prepared.borrow()
    }
    #[cfg(feature = "http")]
    pub(crate) async fn installed_read(
        &self,
        minimum: u64,
    ) -> Result<(Database, crate::Transaction)> {
        let state = &self.0.state;
        let mut db = if state.is_writer() {
            state.writer_db().context("primary unavailable")?
        } else {
            ensure!(
                state.local_read_ready(),
                "replica has no installed position"
            );
            state.local.clone()
        };
        db.read_only = true;
        let tx = db.begin().await?;
        ensure!(
            self.replica_admitted() && tx.receipt().revision > minimum,
            "requested revision is unavailable"
        );
        Ok((db, tx))
    }

    pub async fn can_serve_sql(&self) -> bool {
        self.local_read_ready() || self.primary_ready().await
    }

    /// True when the configured writer is ready to acknowledge writes.
    pub async fn primary_ready(&self) -> bool {
        let state = &self.0.state;
        if state.authority.check_health().is_err() {
            return false;
        }
        if state.is_writer() {
            return state.writer_ready();
        }
        let role = state.authority.current();
        if role.rejected_primary {
            return false;
        }
        let writer = state.database_url(&role.writer);
        let probe = async {
            let mut response = state
                .control
                .client
                .get(state.control_url(&writer, "status")?)
                .bearer_auth(state.control.token())
                .timeout(TICK)
                .send()
                .await?
                .error_for_status()?;
            let status: PeerStatus =
                serde_json::from_slice(&read_control_body(&mut response).await?)?;
            ensure!(
                (state.control.configured_only || status.node == writer.as_str())
                    && status.write_ready,
                "writer unavailable"
            );
            let proof = response
                .headers()
                .get(ARCHIVE_PROOF)
                .context("missing writer archive proof")?
                .to_str()?;
            #[cfg(feature = "http")]
            if self.cached_archive_proof() == Some(proof) {
                return Ok(true);
            }
            // First use can race the replication stream. Verify the peer against
            // this disk's binding before advertising or forwarding to the writer.
            if let Err(err) = state.bind_stream(proof).await {
                if err.is::<archive::WriterArchiveChanged>() {
                    fixed::reject_primary(state);
                }
                return Err(err);
            }
            anyhow::Ok(true)
        };
        if !probe.await.unwrap_or(false) {
            return false;
        }
        !state.authority.current().rejected_primary
    }

    pub fn status(&self) -> PeerStatus {
        let state = &self.0.state;
        let mut status = self.status_internal();
        if state.control.configured_only {
            status.node = "local".into();
            if state.is_writer() {
                status.primary = "local".into();
            }
        }
        status
    }

    fn status_internal(&self) -> PeerStatus {
        let state = &self.0.state;
        #[cfg(feature = "http")]
        let archive_id = state.replica_session.get().map(|domain| domain.archive);
        #[cfg(not(feature = "http"))]
        let archive_id = None;
        let local_ready = state.local_read_ready();
        let position = state.position.borrow().filter(|_| local_ready);
        let (archived_revision, oldest_unarchived_observed_ms) = state
            .archive_progress
            .lock()
            .unwrap()
            .status(Instant::now());
        PeerStatus {
            node: state.node.to_string(),
            id: self.node_id(),
            primary: state.database_url(&state.control.writer).into(),
            disk_id: state.authority.disk_id(),
            archive_id,
            write_ready: state.writer_ready(),
            local_ready,
            applied_revision: position.map(|p| p.revision),
            archived_revision,
            oldest_unarchived_observed_ms,
            archive_read_revision: state.readable_archive_revision(),
            seed_download_complete: state
                .seed_download_complete
                .load(std::sync::atomic::Ordering::Acquire),
        }
    }
}

pub fn validate_token(token: &str) -> Result<()> {
    ensure!(
        !token.is_empty() && token.bytes().all(|byte| byte.is_ascii_graphic()),
        "expected a nonempty token without whitespace"
    );
    Ok(())
}
