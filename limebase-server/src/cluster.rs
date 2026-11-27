//! Elect a bucket-fenced writer, route SQL to it, and replicate its published
//! history into each member's own read-only store.
use std::{
    path::Path,
    sync::Arc,
    time::{Duration, Instant},
};

use crate::databases::DatabaseName;
use anyhow::{Context, Result, ensure};
use axum::{
    Json, Router,
    body::Body,
    extract::{Query, State},
    http::StatusCode,
    middleware,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use limebase::{
    ClusterDirectory, ClusterElection, ClusterLeadership, ClusterMember, Database, ReadReplica,
    Receipt,
};
use object_store::{ObjectStore, local::LocalFileSystem, prefix::PrefixStore};
use reqwest::{Client, Url};
use serde::{Deserialize, Serialize};
use tokio::{sync::watch, task::JoinHandle};
use uuid::Uuid;

mod coordinator;
mod discovery;
mod election;
mod feed_cache;
mod maintenance;
mod stream;
use election::{BallotBox, Campaign, elect, monitor_writer, vote};

const TICK: Duration = Duration::from_secs(1);
const FAILOVER: Duration = Duration::from_secs(6);
const IDLE_INTERVAL: Duration = Duration::from_secs(5);

/// Each member advertises its HTTP base URL, including its mount path, and is
/// discovers members through their shared lease.
#[derive(Clone)]
pub struct Cluster(Arc<Runtime<Shared>>);

/// HTTP configuration shared by a member's peer probes, replication, and forwarded SQL.
#[derive(Clone)]
pub struct PeerTransport {
    control: Client,
    sql: Client,
}

pub(crate) struct MemberConfig {
    pub node: Url,
    pub token: String,
    pub transport: PeerTransport,
}

impl PeerTransport {
    /// Start a direct connection using bundled public CA roots for HTTPS.
    /// Hosts can add their own roots or an explicit proxy to this builder.
    pub fn direct_builder() -> reqwest::ClientBuilder {
        let builder = Client::builder().no_proxy();
        #[cfg(feature = "replication-tls")]
        let builder = {
            // Configure roots per client. Enabling reqwest's bundled-roots feature
            // would also change the trust policy of the host's other HTTP clients.
            let mut builder = builder.use_rustls_tls().tls_built_in_root_certs(false);
            for certificate in webpki_root_certs::TLS_SERVER_ROOT_CERTS {
                let root = reqwest::Certificate::from_der(certificate)
                    .expect("compiled-in root certificate must be valid DER");
                builder = builder.add_root_certificate(root);
            }
            builder
        };
        builder
    }

    /// Build both clients from host-supplied settings. Forwarded writes must never
    /// follow redirects or retry, even if the host configured other HTTP defaults.
    pub fn from_builder(builder: impl Fn() -> reqwest::ClientBuilder) -> Result<Self> {
        let peer = || {
            builder()
                .connect_timeout(Duration::from_secs(2))
                .redirect(reqwest::redirect::Policy::none())
                .retry(reqwest::retry::never())
        };
        Ok(Self {
            control: peer().read_timeout(Duration::from_secs(60)).build()?,
            // A SQL query can produce its first response byte only after committing.
            sql: peer().build()?,
        })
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
pub(crate) struct Coordinator(Arc<Runtime<Control>>);

struct Control {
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
    coordinator: Coordinator,
    name: Option<DatabaseName>,
    node: Url,
    local: Database,
    local_reader: Database,
    bucket_reader: Database,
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

#[derive(Deserialize)]
struct StatusQuery {
    #[serde(default)]
    brief: bool,
}

#[derive(Serialize, Deserialize)]
struct PeerStatus {
    deployment: String,
    id: Uuid,
    directory_version: Option<Receipt>,
    #[serde(default)]
    leaving: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    members: Vec<String>,
    campaign: Option<Campaign>,
    node: String,
    leader: Option<String>,
    latency_us: Option<u64>,
    #[serde(default)]
    local_ready: bool,
    #[serde(default)]
    applied_revision: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    seed_download_complete: Option<bool>,
}

pub enum Route {
    Local { db: Database, epoch: Receipt },
    Remote(Url),
}

impl Cluster {
    /// Start election and replication. Supply a dedicated directory on this
    /// node for its replica. Mount its router at the advertised base URL.
    /// Members discover each other through the shared store.
    /// Dropping the last cluster handle and router stops the background tasks.
    pub async fn open(
        authority: Database,
        local_dir: impl AsRef<Path>,
        node_url: Url,
        replication_token: String,
    ) -> Result<Self> {
        Self::open_with_transport(
            authority,
            local_dir,
            node_url,
            replication_token,
            PeerTransport::from_builder(PeerTransport::direct_builder)?,
        )
        .await
    }

    /// Start a member using the host's explicit peer transport.
    pub async fn open_with_transport(
        authority: Database,
        local_dir: impl AsRef<Path>,
        node_url: Url,
        replication_token: String,
        transport: PeerTransport,
    ) -> Result<Self> {
        let coordinator = Coordinator::new(
            &authority,
            authority.storage_prefix().clone(),
            local_dir.as_ref(),
            MemberConfig {
                node: node_url,
                token: replication_token,
                transport,
            },
            None,
        )?;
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
        let authority = authority.with_paged_checkpoints().with_incremental_writes();
        let local = ReadReplica::on_demand_handle(&authority, store);
        let (local_reader, bucket_reader) = authority.replica_readers(&local)?;
        let database_url = |url: &Url| match name {
            Some(name) => name.member_url(url),
            None => Ok(url.clone()),
        };
        let node = database_url(&control.node)?;
        let state = Arc::new(Shared {
            coordinator: coordinator.clone(),
            name: name.cloned(),
            node,
            local,
            local_reader,
            bucket_reader,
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
            tokio::spawn(replicate(state.clone(), authority)),
        ];
        Ok(Self(Arc::new(Runtime { state, tasks })))
    }

    /// Return mount-relative routes for public Hrana SQL and peer traffic.
    /// Use `Router::nest` for a member mounted below the host application's root.
    pub fn router(&self, auth_token: String) -> Result<Router> {
        validate_token(&auth_token)?;
        self.0
            .state
            .control()
            .sql_token
            .get_or_init(|| auth_token.clone());
        Ok(crate::cluster_http::cluster_router(self.clone(), auth_token).merge(self.peer_router()))
    }

    /// Return mount-relative peer routes for a host that supplies its own SQL API.
    pub fn peer_router(&self) -> Router {
        let routes = Router::new()
            .route("/cluster/v1/status", get(status))
            .route("/cluster/v1/writer", get(database_writer))
            .route("/cluster/v1/next", post(next_change))
            .route("/cluster/v1/stream", post(stream::subscribe))
            .route_layer(middleware::from_fn_with_state(
                Arc::new(self.0.state.control().secret.clone()),
                crate::http::authorize,
            ))
            .route("/ready", get(sql_readiness))
            .route("/ready/leader", get(leader_readiness))
            .route("/ready/local", get(local_readiness))
            .with_state(self.clone());
        if self.0.state.name.is_none() {
            routes.merge(self.0.state.coordinator.control_routes(false))
        } else {
            routes
        }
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
    pub async fn begin_replica_read(&self, minimum: u64) -> Result<limebase::Transaction> {
        Ok(self.open_replica_read(minimum).await?.1)
    }

    pub(crate) fn replica_reader(&self, minimum: u64) -> &Database {
        if self.local_position().is_some_and(|p| p.revision >= minimum) {
            &self.0.state.local_reader
        } else {
            &self.0.state.bucket_reader
        }
    }

    pub(crate) async fn open_replica_read(
        &self,
        minimum: u64,
    ) -> Result<(Database, limebase::Transaction)> {
        let state = &self.0.state;
        if self.local_position().is_some_and(|p| p.revision >= minimum)
            && let Ok(tx) = state.local_reader.begin().await
            && tx.receipt().revision > minimum
        {
            return Ok((state.local_reader.clone(), tx));
        }
        let tx = match tokio::time::timeout(FAILOVER, state.bucket_reader.begin()).await {
            Ok(Ok(tx)) => tx,
            Ok(Err(limebase::Error::Storage(_))) | Err(_) => {
                let cached = state
                    .bucket_reader
                    .cached_replica_snapshot(minimum)
                    .context(
                        "no verified snapshot at the requested revision during bucket outage",
                    )?;
                let tx = cached.begin().await?;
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

    pub(crate) async fn resolve_member(&self, id: Uuid) -> Option<Url> {
        let state = &self.0.state;
        if id == self.node_id() {
            return Some(state.node.clone());
        }
        let control = state.control();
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

    pub(crate) fn sql_client(&self) -> &Client {
        &self.0.state.control().sql_client
    }

    /// Resolve a leader request. A local writer proves it still owns the bucket
    /// epoch. Callers forwarding to a peer must let that peer check ownership.
    pub async fn route(&self) -> Result<Route> {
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
                state.verify_writer(term, &db, epoch, FAILOVER).await?;
                return Ok(Route::Local { db, epoch });
            }
            if let Some(peer) = leader.filter(|url| url != &state.control().node) {
                return Ok(Route::Remote(state.database_url(&peer)));
            }
            return state
                .discover_writer()
                .await
                .map(Route::Remote)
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

pub(crate) fn validate_token(token: &str) -> Result<()> {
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
    ) -> Result<()> {
        let lease = self
            .control()
            .elected
            .borrow()
            .leadership
            .clone()
            .filter(|lease| lease.epoch() == term)
            .context("node no longer owns this generation")?;
        let (_, current) = tokio::time::timeout(timeout, async {
            tokio::try_join!(lease.verify(), db.cluster_epoch())
        })
        .await
        .context("writer epoch check timed out")??;
        ensure!(current == Some(epoch), "database epoch changed");
        Ok(())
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

async fn status(
    State(cluster): State<Cluster>,
    Query(query): Query<StatusQuery>,
) -> Json<PeerStatus> {
    let state = &cluster.0.state;
    Json(state.control().status(Some(state), query.brief))
}

async fn database_writer(
    State(cluster): State<Cluster>,
) -> Result<Json<election::Writer>, StatusCode> {
    let state = &cluster.0.state;
    let epoch = state
        .local_writer()
        .await
        .ok_or(StatusCode::SERVICE_UNAVAILABLE)?;
    Ok(Json(election::Writer {
        node: state.node.to_string(),
        id: state.control().id,
        deployment: state.control().deployment.clone(),
        epoch,
    }))
}

// A slow database recovers in its own task. Changes of the node lease cancel
// pending recovery and remove old routes before another grant can be installed.
async fn adopt(state: Arc<Shared>, authority: Database) {
    let mut roles = state.control().elected.subscribe();
    loop {
        let (leader, epoch, lease) = {
            let view = roles.borrow_and_update();
            (
                view.leader.as_ref().map(|url| state.database_url(url)),
                view.epoch,
                view.leadership.clone(),
            )
        };
        state.elected.send_replace(DatabaseRole {
            leader: leader.clone(),
            epoch,
            writer: None,
            adoption_failed: false,
        });
        if let Some(lease) = lease {
            let recover = async {
                let mut delay = TICK;
                loop {
                    // Adoption still verifies against the bucket. Once fenced,
                    // this writer can reuse the same local bytes as replica SQL.
                    let writer = lease
                        .adopt(&authority)
                        .await
                        .and_then(|(db, epoch)| Ok((db.with_replica_cache(&state.local)?, epoch)));
                    match writer {
                        Ok(writer) => {
                            state.elected.send_replace(DatabaseRole {
                                leader,
                                epoch,
                                writer: Some(writer),
                                adoption_failed: false,
                            });
                            break;
                        }
                        Err(err) => {
                            state.elected.send_if_modified(|view| {
                                !std::mem::replace(&mut view.adoption_failed, true)
                            });
                            eprintln!(
                                "Could not acquire database {}: {err}",
                                authority.storage_prefix()
                            );
                            retry_after(&mut delay).await;
                        }
                    }
                }
            };
            tokio::select! {
                biased;
                _ = roles.changed() => continue,
                _ = recover => (),
            }
        }
        let _ = roles.changed().await;
    }
}

async fn sql_readiness(State(cluster): State<Cluster>) -> StatusCode {
    readiness(cluster.can_serve_sql().await)
}

async fn leader_readiness(State(cluster): State<Cluster>) -> StatusCode {
    readiness(cluster.leader_ready().await)
}

async fn local_readiness(State(cluster): State<Cluster>) -> StatusCode {
    readiness(cluster.local_position().is_some())
}

fn readiness(ready: bool) -> StatusCode {
    if ready {
        StatusCode::NO_CONTENT
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    }
}

// Compatibility feed for peers that predate the persistent stream.
async fn next_change(
    State(cluster): State<Cluster>,
    Json(after): Json<Option<Receipt>>,
) -> Result<Response, (StatusCode, String)> {
    let state = &cluster.0.state;
    let mut position = state.position.subscribe();
    if cluster.local_position().is_none() {
        return Err((StatusCode::SERVICE_UNAVAILABLE, "replica is warming".into()));
    }
    if *position.borrow_and_update() == after {
        let _ = tokio::time::timeout(IDLE_INTERVAL, position.changed()).await;
    }
    if cluster.local_position().is_none() {
        return Err((
            StatusCode::SERVICE_UNAVAILABLE,
            "local replica unavailable".into(),
        ));
    }
    match state.local.change_after(after).await {
        Ok(Some(change)) => {
            let chunks = change.into_chunks().map(Ok::<_, std::convert::Infallible>);
            Ok(Body::from_stream(futures_util::stream::iter(chunks)).into_response())
        }
        Ok(None) => Ok(StatusCode::NO_CONTENT.into_response()),
        Err(err @ limebase::Error::Conflict(_)) => Err((StatusCode::CONFLICT, err.to_string())),
        Err(err) => Err((StatusCode::SERVICE_UNAVAILABLE, err.to_string())),
    }
}

// Keep disk availability independent of a pending peer request or bucket
// operation. An idle, fully caught-up replica can lose its disk as well.
async fn monitor_local_storage(state: Arc<Shared>) {
    let mut ticks = tokio::time::interval(IDLE_INTERVAL);
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        ticks.tick().await;
        let position = *state.position.borrow();
        if let Some(position) = position {
            *state.local_probe_started.lock().unwrap() = Some(Instant::now());
            let _ = state.local.check_replica_storage(position).await;
            *state.local_probe_started.lock().unwrap() = None;
        }
    }
}

async fn retry_after(delay: &mut Duration) {
    tokio::time::sleep(*delay).await;
    *delay = (*delay * 2).min(IDLE_INTERVAL);
}

async fn warm_seed(state: Arc<Shared>) {
    let mut position = state.position.subscribe();
    if position.wait_for(Option::is_some).await.is_err() {
        return;
    }
    // Give the first SQL requests a head start on an empty disk. Both roles
    // keep this same local replica, including through election and failover.
    tokio::time::sleep(TICK).await;
    let mut delay = TICK;
    let mut progress = limebase::ReplicaWarmup::new(&state.local);
    loop {
        let Ok(permit) = state.control().seed_download.acquire().await else {
            return;
        };
        let result = progress.download().await;
        drop(permit);
        match result {
            Ok(()) => break,
            Err(err) => {
                eprintln!("Seed download paused for {}: {err}", state.node);
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(Duration::from_secs(60));
            }
        }
    }
    state
        .seed_download_complete
        .store(true, std::sync::atomic::Ordering::Release);
}

async fn replicate(state: Arc<Shared>, authority: Database) {
    let mut commits = authority.subscribe_publications();
    let mut roles = state.elected.subscribe();
    let mut delay = TICK;
    let mut replica = loop {
        // The durable checkpoint can initialize a replica before discovery
        // finds a reachable peer.
        let open = async {
            let mut replica = ReadReplica::resume_for(&authority, state.local.clone()).await?;
            state.position.send_replace(replica.position());
            let result = replica.catch_up_from(&authority).await;
            state.position.send_replace(replica.position());
            result?;
            limebase::Result::Ok(replica)
        };
        match open.await {
            Ok(replica) => break replica,
            Err(err) => {
                eprintln!("Cannot verify local replica: {err}");
                retry_after(&mut delay).await;
            }
        }
    };
    loop {
        let elected = {
            let view = roles.borrow_and_update();
            view.route(&state.node).zip(view.epoch)
        };
        let Some((route, epoch)) = elected else {
            let _ = roles.changed().await;
            continue;
        };
        // A paused peer or bucket read can hold a feed open after failover.
        // Applying a frame is restartable from the replica's durable cursor.
        let before = replica.position();
        let result = tokio::select! {
            biased;
            _ = roles.wait_for(|view| view.ends_replication(&route, epoch)) => continue,
            result = advance(&state, &authority, &route, &mut commits, &mut replica) => result,
        };
        if result.is_ok() || replica.position() != before {
            delay = TICK;
        }
        if let Err(err) = result {
            if matches!(route, Route::Remote(_)) {
                state.control().hint();
                // A disconnected or out-of-date peer cannot fill a gap. Use
                // the durable log, then subscribe from our last verified slot.
                if let Err(catchup) = replica.catch_up_from(&authority).await {
                    eprintln!("Bucket catch-up paused for {}: {catchup}", state.node);
                }
                state.position.send_replace(replica.position());
            }
            eprintln!(
                "Cluster replication paused at {:?}: {err:#}",
                replica.position()
            );
            retry_after(&mut delay).await;
        }
    }
}

async fn advance(
    state: &Shared,
    authority: &Database,
    route: &Route,
    commits: &mut watch::Receiver<()>,
    replica: &mut ReadReplica,
) -> Result<()> {
    if replica.position().is_none() {
        let position = replica
            .seed_from(authority)
            .await?
            .context("waiting for a database checkpoint")?;
        state.position.send_replace(Some(position));
        return Ok(());
    }
    match route {
        Route::Remote(url) => stream::follow(state, authority, url, replica).await,
        Route::Local { db, .. } => {
            commits.borrow_and_update();
            let after = replica.position();
            if let Some(change) = db.change_after(after).await? {
                let position = replica.apply_change(change.clone()).await?;
                state.feed_cache.remember(after, change);
                state.position.send_replace(Some(position));
            } else if after.map_or(0, |p| p.revision) < db.attempted_revision() {
                // A cancelled or unconfirmed slot PUT may still become visible.
                let _ = tokio::time::timeout(IDLE_INTERVAL, commits.changed()).await;
            } else {
                let _ = commits.changed().await;
            }
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn simultaneous_stream_failures_wake_the_shared_election_once() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let authority = Database::new(
            Arc::new(limebase::object_store::memory::InMemory::new()),
            "notes".into(),
            [7; 32],
        );
        let cluster = Cluster::open(
            authority,
            directory.path(),
            Url::parse("http://127.0.0.1:1/")?,
            "cluster-secret".into(),
        )
        .await?;
        let control = cluster.0.state.control();
        let mut wake = control.hints.subscribe();
        control.hint();
        assert!(wake.has_changed()?);
        wake.borrow_and_update();
        for _ in 0..100 {
            control.hint();
        }
        assert!(!wake.has_changed()?);
        *control.last_hint.lock().unwrap() = Some(Instant::now() - TICK);
        control.hint();
        assert!(wake.has_changed()?);
        Ok(())
    }

    #[test]
    fn an_established_remote_feed_waits_for_a_confirmed_successor() {
        let owner = Url::parse("http://west.test/").unwrap();
        let route = Route::Remote(owner.clone());
        let term = Receipt {
            revision: 1,
            id: uuid::Uuid::new_v4(),
        };
        let mut view = DatabaseRole::default();
        // A failed lease GET withdraws the SQL route. A silent lease may
        // still carry the previous term. Neither identifies a new source.
        assert!(!view.ends_replication(&route, term));
        view.epoch = Some(term);
        assert!(!view.ends_replication(&route, term));
        view.leader = Some(owner.clone());
        assert!(!view.ends_replication(&route, term));

        view.leader = Some(Url::parse("http://east.test/").unwrap());
        assert!(view.ends_replication(&route, term));
        // A restarted owner may advertise the identical URL. Positive evidence
        // of the new term closes the old stream even before routing resumes.
        view.epoch = Some(Receipt {
            revision: 2,
            id: uuid::Uuid::new_v4(),
        });
        view.leader = Some(owner);
        assert!(view.ends_replication(&route, term));
        view.leader = None;
        assert!(view.ends_replication(&route, term));
    }
}
