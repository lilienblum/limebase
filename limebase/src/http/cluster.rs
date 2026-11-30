//! Resolve the Hrana execution node before dispatching any part of a request.
use std::sync::{Arc, Mutex};

use axum::{
    Router,
    body::{Body, Bytes},
    extract::{FromRequest, Request, State},
    http::{HeaderMap, StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
};
use reqwest::Url;
use serde::Deserialize;
use uuid::Uuid;

use crate::{
    cluster::{Cluster, Route},
    http::{
        self, App, COMMIT_REVISION, Failure, MIN_REVISION, Server, SqlEndpoint, minimum_revision,
    },
};

const FORWARDED: &str = "x-limebase-forwarded";
pub(super) const EXPECTED_ARCHIVE: &str = "x-limebase-expected-archive";
const EXPECTED_DISK: &str = "x-limebase-expected-primary-disk";

pub(super) fn pin_primary(
    cluster: &Cluster,
    peer: &Url,
    request: reqwest::RequestBuilder,
) -> Result<reqwest::RequestBuilder, Failure> {
    Ok(
        match cluster.primary_disk_at(peer).map_err(|_| unavailable())? {
            Some(id) => request.header(EXPECTED_DISK, id.to_string()),
            None => request,
        },
    )
}

pub(super) fn check_primary_disk(cluster: &Cluster, headers: &HeaderMap) -> Result<(), Failure> {
    if let Some(expected) = headers.get(EXPECTED_DISK)
        && Uuid::try_parse_ascii(expected.as_bytes()).ok() != Some(cluster.disk_id())
    {
        return Err((
            StatusCode::SERVICE_UNAVAILABLE,
            "selected primary disk differs from this member".into(),
        ));
    }
    Ok(())
}

/// Hrana routes for one cluster peer. A new stream defaults to the primary.
/// A replica connection opens a read-only stream on a ready copy.
/// Batons retain the stream's node and read mode.
pub(super) fn cluster_router(cluster: Cluster) -> Router {
    let sql = Arc::new(ClusterSql {
        local: Server::new(cluster.local_database(), String::new()),
        bind_session: Default::default(),
        primary: Mutex::new(None),
        cluster,
    });
    let routes = |mode: SqlEndpoint| {
        let routes = match mode {
            SqlEndpoint::Primary => http::writer_routes(),
            SqlEndpoint::Replica => http::sql_routes(),
        };
        routes.route_layer(middleware::from_fn_with_state(
            (sql.clone(), mode),
            route_query,
        ))
    };
    routes(SqlEndpoint::Primary).nest("/replica", routes(SqlEndpoint::Replica))
}

impl Cluster {
    /// Mount public Hrana SQL and peer traffic at the member's advertised base URL.
    pub fn router(&self, auth_token: String) -> anyhow::Result<Router> {
        super::MountedSql::cluster(self.clone()).router(auth_token)
    }

    /// Mount authenticated peer traffic when the host provides its own SQL interface.
    pub fn peer_router(&self) -> Router {
        super::peers::database_routes(self.clone(), None)
    }
}

struct ClusterSql {
    cluster: Cluster,
    local: App,
    bind_session: tokio::sync::Mutex<()>,
    primary: Mutex<Option<App>>,
}

enum Destination {
    Here(App),
    Peer(Url),
}

impl SqlEndpoint {
    fn baton_owner(self) -> &'static str {
        match self {
            Self::Replica => "replica",
            Self::Primary => "primary",
        }
    }
}

fn invalid_baton() -> Failure {
    (StatusCode::BAD_REQUEST, "invalid or expired baton".into())
}

fn unavailable() -> Failure {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        "cluster primary unavailable".into(),
    )
}

impl ClusterSql {
    async fn forwarding_proof(&self) -> Result<&str, Failure> {
        if let Some(proof) = self.cluster.cached_archive_proof() {
            return Ok(proof);
        }
        if let Ok(_bind) = self.bind_session.try_lock() {
            self.cluster.primary_ready().await;
        } else {
            // Concurrent requests share the outcome of the current cold probe,
            // including failure while the writer is offline.
            drop(self.bind_session.lock().await);
        }
        self.cluster.cached_archive_proof().ok_or_else(unavailable)
    }

    async fn destination(
        &self,
        mode: SqlEndpoint,
        baton: Option<&str>,
        minimum: Option<u64>,
        forwarded: bool,
    ) -> Result<Destination, Failure> {
        let owner = if let Some(baton) = baton {
            let mut fields = baton.splitn(3, '.');
            let node = fields.next().ok_or_else(invalid_baton)?;
            if fields.next() != Some(mode.baton_owner()) || fields.next().is_none() {
                return Err(invalid_baton());
            }
            Some(node)
        } else {
            None
        };
        if mode == SqlEndpoint::Replica {
            let minimum = minimum.unwrap_or(0);
            if let Some(owner) = owner {
                if self.cluster.replica_baton_prefix().is_none() {
                    // A load balancer may route an existing session to a newly
                    // started replica before its first stream has connected.
                    self.forwarding_proof().await?;
                }
                let node = self
                    .cluster
                    .replica_session_url(owner)
                    .ok_or_else(invalid_baton)?;
                if &node != self.cluster.node_url() {
                    return Ok(Destination::Peer(node));
                }
            }
            if !self.cluster.replica_admitted() {
                return Err((
                    StatusCode::SERVICE_UNAVAILABLE,
                    "replica unavailable".into(),
                ));
            }
            if let Some(baton) = baton
                && let Some((revision, db)) = self.local.pinned_snapshot(baton, minimum)?
            {
                // A pipeline can end this transaction and read again. Use the live
                // journal for those reads once it has caught up to the pinned source.
                let db = if self
                    .cluster
                    .local_position()
                    .is_some_and(|p| p.revision >= revision)
                {
                    self.cluster.local_database()
                } else if db.pending_replica_history() {
                    // The existing transaction owns its snapshot. After COMMIT,
                    // a second statement in the pipeline must open a verified source.
                    self.cluster
                        .open_replica_read(minimum)
                        .await
                        .map_or(db, |(db, _)| db)
                } else {
                    db
                };
                return Ok(Destination::Here(
                    self.local.replica_request(
                        db,
                        None,
                        self.cluster
                            .replica_baton_prefix()
                            .ok_or_else(unavailable)?,
                    ),
                ));
            }
            return self
                .replica_destination(minimum, !forwarded && baton.is_none())
                .await;
        }
        if minimum.is_some() {
            return Err((
                StatusCode::BAD_REQUEST,
                "minimum revision requires a replica read".into(),
            ));
        }
        let owner = owner
            .map(str::parse::<Uuid>)
            .transpose()
            .map_err(|_| invalid_baton())?;
        // Resolve under the cache lock. A delayed request carrying an old route
        // must never evict a newer incarnation and drop its live sessions.
        let mut cached = self.primary.lock().unwrap();
        match self.cluster.route() {
            Ok(Route::Local { db }) => {
                if owner.is_some_and(|id| id != self.cluster.node_id()) {
                    return Err(invalid_baton());
                }
                if let Some(server) = cached.as_ref()
                    && let (Some(active), Some(previous)) =
                        (&db.publication_gate, &server.engine.db.publication_gate)
                    && Arc::ptr_eq(active, previous)
                {
                    return Ok(Destination::Here(server.clone()));
                }
                let server = Server::new(db, format!("{}.primary.", self.cluster.node_id()));
                *cached = Some(server.clone());
                Ok(Destination::Here(server))
            }
            Ok(Route::Remote(url)) => {
                cached.take();
                Ok(Destination::Peer(url))
            }
            Err(_) => Err(unavailable()),
        }
    }

    async fn replica_destination(
        &self,
        minimum: u64,
        may_proxy: bool,
    ) -> Result<Destination, Failure> {
        let local = async {
            let (db, tx) = self.cluster.open_replica_read(minimum).await.ok()?;
            Some(Destination::Here(self.local.replica_request(
                db,
                Some(tx),
                self.cluster.replica_baton_prefix()?,
            )))
        };
        let writer = async {
            self.cluster
                .verified_read_peer(minimum)
                .await
                .map(Destination::Peer)
        };
        let destination = if may_proxy && self.cluster.replica_needs_remote_read(minimum) {
            // Either source may be offline. Only resolve the destination here;
            // the winning transaction or peer executes the request exactly once.
            tokio::pin!(local, writer);
            tokio::select! {
                Some(ready) = &mut local => Some(ready),
                Some(ready) = &mut writer => Some(ready),
                else => None,
            }
        } else if let Some(ready) = local.await {
            Some(ready)
        } else if may_proxy {
            writer.await
        } else {
            None
        };
        destination.ok_or_else(|| {
            (
                StatusCode::SERVICE_UNAVAILABLE,
                "no readable snapshot at the requested revision".into(),
            )
        })
    }

    async fn forward(
        &self,
        peer: Url,
        mode: SqlEndpoint,
        path: &str,
        headers: &HeaderMap,
        body: Bytes,
    ) -> Result<Response, Failure> {
        if self.cluster.single_node() || headers.contains_key(FORWARDED) {
            return Err(unavailable());
        }
        // Axum strips nested mounts. Forward the same connection profile beneath the peer URL.
        let mut endpoint = peer.clone();
        {
            let mut segments = endpoint.path_segments_mut().expect("HTTP base URL");
            segments.pop_if_empty();
            if mode == SqlEndpoint::Replica {
                segments.push("replica");
            }
            segments.extend(path.trim_start_matches('/').split('/'));
        }
        let mut request = self
            .cluster
            .sql_client()
            .post(endpoint)
            .header(FORWARDED, "1")
            .header(EXPECTED_ARCHIVE, self.forwarding_proof().await?)
            .body(body);
        if mode == SqlEndpoint::Primary {
            request = pin_primary(&self.cluster, &peer, request)?;
        }
        for name in [
            header::AUTHORIZATION.as_str(),
            header::CONTENT_TYPE.as_str(),
            MIN_REVISION,
        ] {
            if let Some(value) = headers.get(name) {
                request = request.header(name, value);
            }
        }
        let unconfirmed = || {
            (
                StatusCode::BAD_GATEWAY,
                "peer request failed; write outcome may be unknown".into(),
            )
        };
        let upstream = request.send().await.map_err(|_| unconfirmed())?;
        let status = upstream.status();
        let content_type = upstream.headers().get(header::CONTENT_TYPE).cloned();
        let revision = upstream.headers().get(COMMIT_REVISION).cloned();
        let id = upstream.headers().get(http::COMMIT_ID).cloned();
        let mut response = Response::new(Body::new(reqwest::Body::from(upstream)));
        *response.status_mut() = status;
        if let Some(content_type) = content_type {
            response
                .headers_mut()
                .insert(header::CONTENT_TYPE, content_type);
        }
        if let Some(revision) = revision {
            response.headers_mut().insert(COMMIT_REVISION, revision);
        }
        if let Some(id) = id {
            response.headers_mut().insert(http::COMMIT_ID, id);
        }
        Ok(response)
    }
}

async fn route_query(
    State((sql, mode)): State<(Arc<ClusterSql>, SqlEndpoint)>,
    request: Request,
    next: Next,
) -> Result<Response, Failure> {
    // Preserve the original body when proxying (including int64s and blobs).
    // Use Axum's size-limited extractor on both local and forwarded requests.
    let (mut parts, body) = request.into_parts();
    check_primary_disk(&sql.cluster, &parts.headers)?;
    let body = match Bytes::from_request(Request::from_parts(parts.clone(), body), &()).await {
        Ok(body) => body,
        Err(err) => return Ok(err.into_response()),
    };
    #[derive(Deserialize)]
    struct Envelope {
        baton: Option<String>,
    }
    let baton = if parts.uri.path() == "/pull-updates" {
        None
    } else {
        let envelope: Envelope = serde_json::from_slice(&body)
            .map_err(|_| (StatusCode::BAD_REQUEST, "invalid Hrana request".into()))?;
        envelope.baton
    };
    if let Some(expected) = parts.headers.get(EXPECTED_ARCHIVE)
        && sql.cluster.cached_archive_proof().map(str::as_bytes) != Some(expected.as_bytes())
    {
        return Err((
            StatusCode::SERVICE_UNAVAILABLE,
            "requested database archive differs from this member".into(),
        ));
    }
    let minimum = minimum_revision(&parts.headers)?;
    match sql
        .destination(
            mode,
            baton.as_deref(),
            minimum,
            parts.headers.contains_key(FORWARDED),
        )
        .await?
    {
        Destination::Peer(url) => {
            sql.forward(url, mode, parts.uri.path(), &parts.headers, body)
                .await
        }
        Destination::Here(app) => {
            parts.extensions.insert(app);
            Ok(next.run(Request::from_parts(parts, Body::from(body))).await)
        }
    }
}
