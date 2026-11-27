//! Elect a bucket-fenced writer, route SQL to it, and replicate its published
//! history into each member's own read-only store.
use std::{
    path::Path,
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use axum::{
    Json, Router,
    body::Body,
    extract::State,
    http::StatusCode,
    middleware,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use limebase::{Database, LeaderElection, ReadReplica, Receipt};
use object_store::local::LocalFileSystem;
use reqwest::{Client, Url};
use serde::{Deserialize, Serialize};
use tokio::{sync::watch, task::JoinHandle};

mod election;
use election::{BallotBox, Campaign, elect, monitor_writer, vote, writer_probe};

const TICK: Duration = Duration::from_secs(1);
const FAILOVER: Duration = Duration::from_secs(6);
const LONG_POLL: Duration = Duration::from_secs(5);

/// Each member advertises its HTTP base URL, including its mount path, and is
/// configured with the other members' base URLs. All share one authoritative database.
#[derive(Clone)]
pub struct Cluster(Arc<Runtime>);

/// HTTP configuration shared by a member's peer probes, replication, and forwarded SQL.
#[derive(Clone)]
pub struct PeerTransport {
    control: Client,
    sql: Client,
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

struct Runtime {
    state: Arc<Shared>,
    tasks: [JoinHandle<()>; 4],
}

impl Drop for Runtime {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

struct Shared {
    node: Url,
    peers: Vec<Url>,
    members: Vec<String>,
    ballots: std::sync::Mutex<Option<BallotBox>>,
    secret: String,
    sql_token: std::sync::OnceLock<String>,
    client: Client,
    sql_client: Client,
    local: Database,
    position: watch::Sender<Option<Receipt>>,
    local_probe_started: std::sync::Mutex<Option<Instant>>,
    elected: watch::Sender<Elected>,
}

#[derive(Default)]
struct Elected {
    epoch: Option<Receipt>,
    leader: Option<Url>,
    writer: Option<(Database, Receipt)>,
    latency_us: Option<u64>,
    last_sample: Option<Instant>,
}

#[derive(Serialize, Deserialize)]
struct PeerStatus {
    #[serde(default)]
    members: Vec<String>,
    campaign: Option<Campaign>,
    node: String,
    leader: Option<String>,
    latency_us: Option<u64>,
    #[serde(default)]
    local_ready: bool,
    #[serde(default)]
    applied_revision: Option<u64>,
}

pub enum Route {
    Local { db: Database, epoch: Receipt },
    Remote(Url),
}

impl Cluster {
    /// Start election and replication. Supply a dedicated directory on this
    /// node for its replica. Mount its router at the advertised base URL.
    /// Dropping the last cluster handle and router stops the background tasks.
    pub async fn open(
        authority: Database,
        local_dir: impl AsRef<Path>,
        node_url: Url,
        peers: Vec<Url>,
        replication_token: String,
    ) -> Result<Self> {
        Self::open_with_transport(
            authority,
            local_dir,
            node_url,
            peers,
            replication_token,
            PeerTransport::from_builder(PeerTransport::direct_builder)?,
        )
        .await
    }

    /// Start a member using the host's explicit peer transport.
    pub async fn open_with_transport(
        authority: Database,
        local_dir: impl AsRef<Path>,
        mut node_url: Url,
        mut peers: Vec<Url>,
        replication_token: String,
        transport: PeerTransport,
    ) -> Result<Self> {
        validate_token(&replication_token)?;
        for url in peers.iter_mut().chain([&mut node_url]) {
            ensure!(
                matches!(url.scheme(), "http" | "https")
                    && url.host().is_some()
                    && url.username().is_empty()
                    && url.password().is_none()
                    && url.query().is_none()
                    && url.fragment().is_none(),
                "cluster addresses must be HTTP(S) base URLs without credentials, queries or fragments"
            );
            ensure!(
                url.scheme() != "https" || cfg!(any(feature = "replication-tls", feature = "s3")),
                "HTTPS peers require a build with TLS support"
            );
            // Joining a relative route must preserve the last mount segment.
            // Normalize before comparing identities or creating the election.
            if !url.path().ends_with('/') {
                url.path_segments_mut().expect("HTTP base URL").push("");
            }
        }
        peers.sort();
        ensure!(
            !peers.contains(&node_url) && peers.windows(2).all(|p| p[0] != p[1]),
            "each peer must be a different member and must differ from the node URL"
        );
        let dir = local_dir.as_ref();
        std::fs::create_dir_all(dir)?;
        let local =
            ReadReplica::local_handle(&authority, Arc::new(LocalFileSystem::new_with_prefix(dir)?));
        let election = LeaderElection::new(authority.clone(), node_url.to_string(), FAILOVER)?;
        let mut members: Vec<_> = peers
            .iter()
            .chain([&node_url])
            .map(ToString::to_string)
            .collect();
        members.sort();
        let state = Arc::new(Shared {
            members,
            ballots: Default::default(),
            node: node_url,
            peers,
            secret: replication_token,
            sql_token: Default::default(),
            client: transport.control,
            sql_client: transport.sql,
            local,
            position: watch::Sender::new(None),
            local_probe_started: Default::default(),
            elected: watch::Sender::new(Elected::default()),
        });
        let tasks = [
            tokio::spawn(elect(state.clone(), election)),
            tokio::spawn(monitor_writer(state.clone())),
            tokio::spawn(monitor_local_storage(state.clone())),
            tokio::spawn(replicate(state.clone(), authority)),
        ];
        Ok(Self(Arc::new(Runtime { state, tasks })))
    }

    /// Return mount-relative routes for public Hrana SQL and peer traffic.
    /// Use `Router::nest` for a member mounted below the host application's root.
    pub fn router(&self, auth_token: String) -> Result<Router> {
        validate_token(&auth_token)?;
        self.0.state.sql_token.get_or_init(|| auth_token.clone());
        Ok(crate::cluster_http::cluster_router(self.clone(), auth_token).merge(self.peer_router()))
    }

    /// Return mount-relative peer routes for a host that supplies its own SQL API.
    pub fn peer_router(&self) -> Router {
        Router::new()
            .route("/cluster/v1/status", get(status))
            .route("/cluster/v1/writer", get(writer_probe))
            .route("/cluster/v1/vote", post(vote))
            .route("/cluster/v1/next", post(next_change))
            .route_layer(middleware::from_fn_with_state(
                Arc::new(self.0.state.secret.clone()),
                crate::http::authorize,
            ))
            .route("/ready", get(sql_readiness))
            .route("/ready/leader", get(leader_readiness))
            .route("/ready/local", get(local_readiness))
            .with_state(self.clone())
    }

    /// Open this node's latest locally replicated snapshot without bucket I/O.
    pub fn local_database(&self) -> Database {
        self.0.state.local.clone()
    }

    /// Last verified revision available to local reads. A fresh or rebuilding
    /// replica becomes ready after its first durable snapshot is installed.
    pub fn local_position(&self) -> Option<Receipt> {
        let state = &self.0.state;
        state.position.borrow().filter(|_| {
            state.local.replica_available()
                && state
                    .local_probe_started
                    .lock()
                    .unwrap()
                    .is_none_or(|start| start.elapsed() < LONG_POLL)
        })
    }

    /// First directly reachable member with a sufficiently recent local copy.
    /// Called only when a read allows another replica and this node cannot serve it.
    pub(crate) async fn ready_replica(&self, minimum: u64) -> Option<Url> {
        use futures_util::{StreamExt, stream::FuturesUnordered};
        let state = &self.0.state;
        let mut responses: FuturesUnordered<_> = state
            .peers
            .iter()
            .map(|peer| async move {
                let response = state.peer_status(peer).await?;
                (response.members == state.members
                    && response.local_ready
                    && response.applied_revision.is_some_and(|rev| rev >= minimum)
                    && state.sql_ingress_ready(peer).await)
                    .then(|| peer.clone())
            })
            .collect();
        while let Some(result) = responses.next().await {
            if result.is_some() {
                return result;
            }
        }
        None
    }

    pub fn peers(&self) -> &[Url] {
        &self.0.state.peers
    }

    pub fn node_url(&self) -> &Url {
        &self.0.state.node
    }

    /// True when this member can serve SQL locally or through a peer.
    pub async fn can_serve_sql(&self) -> bool {
        if self.local_position().is_some() {
            return true;
        }
        // A slow writer probe must not hold up a working replica route.
        tokio::select! {
            true = self.leader_ready() => true,
            Some(_) = self.ready_replica(0), if self.0.state.sql_token.get().is_some() => true,
            else => false,
        }
    }

    pub(crate) fn sql_client(&self) -> &Client {
        &self.0.state.sql_client
    }

    /// Resolve a leader request. A local writer proves it still owns the bucket
    /// epoch. Callers forwarding to a peer must let that peer check ownership.
    pub async fn route(&self) -> Result<Route> {
        let state = &self.0.state;
        let Some(route) = state.route() else {
            return state
                .discover_writer()
                .await
                .map(Route::Remote)
                .context("leader election in progress");
        };
        if let Route::Local { db, epoch } = &route {
            verify_writer_epoch(db, *epoch, FAILOVER).await?;
        }
        Ok(route)
    }
}

// Health probes need a quick answer. SQL admission can wait a failover
// interval for storage. This deadline ends before SQL or publication starts.
async fn verify_writer_epoch(db: &Database, epoch: Receipt, timeout: Duration) -> Result<()> {
    let current = tokio::time::timeout(timeout, db.cluster_epoch())
        .await
        .context("writer epoch check timed out")??;
    ensure!(current == Some(epoch), "leadership changed");
    Ok(())
}

pub(crate) fn validate_token(token: &str) -> Result<()> {
    ensure!(
        !token.is_empty() && token.bytes().all(|byte| byte.is_ascii_graphic()),
        "expected a nonempty token without whitespace"
    );
    Ok(())
}

impl Shared {
    /// A candidate might be reachable on its peer routes while its public SQL
    /// path is blocked. Probe that path before endorsing its advertised base URL.
    async fn sql_ingress_ready(&self, url: &Url) -> bool {
        let Some(token) = self.sql_token.get() else {
            return true;
        };
        let Ok(endpoint) = url.join("v3/pipeline") else {
            return false;
        };
        self.client
            .post(endpoint)
            .bearer_auth(token)
            .timeout(TICK)
            .header(crate::cluster_http::WRITER_PROBE, "ingress")
            .json(&serde_json::json!({"requests":[]}))
            .send()
            .await
            .ok()
            .is_some_and(|reply| {
                reply.status() == StatusCode::NO_CONTENT
                    && reply
                        .headers()
                        .get(crate::cluster_http::WRITER_PROBE)
                        .is_some_and(|base| base.as_bytes() == url.as_str().as_bytes())
            })
    }

    /// Exercise the same public path and client credentials used by a forwarded
    /// query. A read-only Hrana control request completes without opening SQL.
    async fn probe_sql_writer(&self, url: &Url, epoch: Receipt) -> bool {
        let Some(token) = self.sql_token.get() else {
            return false;
        };
        let Ok(endpoint) = url.join("v3/pipeline") else {
            return false;
        };
        let Ok(reply) = self
            .client
            .post(endpoint)
            .bearer_auth(token)
            .timeout(TICK)
            .header(crate::cluster_http::FORWARDED, "1")
            .header(crate::cluster_http::WRITER_PROBE, "1")
            .json(&serde_json::json!({"requests":[{"type":"get_autocommit"}]}))
            .send()
            .await
        else {
            return false;
        };
        if !reply.status().is_success()
            || reply
                .headers()
                .get(crate::cluster_http::WRITER_PROBE)
                .and_then(|v| v.to_str().ok())
                != Some(epoch.id.to_string().as_str())
        {
            return false;
        }
        reply
            .json::<serde_json::Value>()
            .await
            .ok()
            .is_some_and(|body| body["results"][0]["response"]["is_autocommit"] == true)
    }

    fn route(&self) -> Option<Route> {
        let view = self.elected.borrow();
        let url = view.leader.as_ref()?;
        if url == &self.node {
            let (db, epoch) = view.writer.as_ref()?;
            Some(Route::Local {
                db: db.clone(),
                epoch: *epoch,
            })
        } else {
            Some(Route::Remote(url.clone()))
        }
    }
}

async fn status(State(cluster): State<Cluster>) -> Json<PeerStatus> {
    let state = &cluster.0.state;
    let view = state.elected.borrow();
    let fresh = view.last_sample.is_some_and(|t| t.elapsed() < FAILOVER);
    let position = cluster.local_position();
    Json(PeerStatus {
        members: state.members.clone(),
        campaign: state.campaign(&view),
        node: state.node.to_string(),
        leader: view
            .leader
            .as_ref()
            .filter(|_| fresh)
            .map(ToString::to_string),
        latency_us: view.latency_us.filter(|_| fresh),
        local_ready: position.is_some(),
        applied_revision: position.map(|receipt| receipt.revision),
    })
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

// Peers long-poll encrypted frames from the leader's local mirror. Only the
// elected node reads new publications from the authoritative bucket.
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
        let _ = tokio::time::timeout(LONG_POLL, position.changed()).await;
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
        Err(err) => Err((StatusCode::INTERNAL_SERVER_ERROR, err.to_string())),
    }
}

// Keep disk availability independent of a pending peer request or bucket
// operation. An idle, fully caught-up replica can lose its disk as well.
async fn monitor_local_storage(state: Arc<Shared>) {
    let mut ticks = tokio::time::interval(LONG_POLL);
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

async fn replicate(state: Arc<Shared>, authority: Database) {
    let mut commits = authority.subscribe_publications();
    let mut roles = state.elected.subscribe();
    let mut replica = loop {
        match ReadReplica::resume_for(&authority, state.local.clone()).await {
            Ok(replica) => {
                state.position.send_replace(replica.position());
                break replica;
            }
            Err(err) => {
                eprintln!("Cannot verify local replica: {err}");
                tokio::time::sleep(LONG_POLL).await;
            }
        }
    };
    loop {
        if replica.position().is_none() {
            match replica.seed_from(&authority).await {
                Ok(Some(position)) => {
                    state.position.send_replace(Some(position));
                }
                Ok(None) => tokio::time::sleep(TICK).await,
                Err(err) => {
                    eprintln!("Waiting for a verified replica checkpoint: {err}");
                    tokio::time::sleep(TICK).await;
                }
            }
            continue;
        }
        let Some(route) = state.route() else {
            tokio::time::sleep(TICK).await;
            continue;
        };
        let source = match &route {
            Route::Local { .. } => &state.node,
            Route::Remote(url) => url,
        };
        // A paused peer or bucket read can hold a feed open after failover.
        // Applying a frame is restartable from the replica's durable cursor.
        let result = tokio::select! {
            result = advance(&state, &authority, &route, &mut commits, &mut replica) => result,
            _ = roles.wait_for(|view| view.leader.as_ref() != Some(source)) => continue,
        };
        match result {
            Ok(Some(position)) => {
                state.position.send_replace(Some(position));
            }
            Ok(None) => {}
            Err(err) => {
                eprintln!(
                    "Cluster replication paused at {:?}: {err}",
                    replica.position()
                );
                tokio::time::sleep(TICK).await;
            }
        }
    }
}

async fn advance(
    state: &Shared,
    authority: &Database,
    route: &Route,
    commits: &mut watch::Receiver<()>,
    replica: &mut ReadReplica,
) -> Result<Option<Receipt>> {
    let url = match route {
        Route::Remote(url) => url,
        Route::Local { db, .. } => {
            commits.borrow_and_update();
            if let Some(change) = db.change_after(replica.position()).await? {
                return Ok(Some(replica.apply_change(change).await?));
            }
            // Reconcile unknown outcomes even if no notification arrived.
            let _ = tokio::time::timeout(LONG_POLL, commits.changed()).await;
            return Ok(None);
        }
    };
    let reply = state
        .client
        .post(url.join("cluster/v1/next")?)
        .bearer_auth(&state.secret)
        .json(&replica.position())
        .send()
        .await?;
    if reply.status() == StatusCode::NO_CONTENT {
        return Ok(None);
    }
    // A newly seeded leader can start at a checkpoint newer than this node.
    // Bridge the missing predecessor from the durable log, then rejoin its feed.
    if matches!(
        reply.status(),
        StatusCode::CONFLICT | StatusCode::SERVICE_UNAVAILABLE
    ) {
        if let Some(change) = authority.change_after(replica.position()).await? {
            return Ok(Some(replica.apply_change(change).await?));
        }
        tokio::time::sleep(TICK).await;
        return Ok(None);
    }
    ensure!(
        reply.status() == StatusCode::OK,
        "peer returned {}",
        reply.status()
    );
    Ok(Some(replica.apply(reply.bytes().await?).await?))
}
