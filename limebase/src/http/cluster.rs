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

/// Hrana routes for one cluster peer. A new stream defaults to the primary.
/// A replica connection opens a read-only stream on a ready copy.
/// Batons retain the stream's node and read mode.
pub(super) fn cluster_routers(cluster: Cluster) -> (Router, Router) {
    let sql = Arc::new(ClusterSql {
        local: Server::new(cluster.local_database(), String::new()),
        bind_session: Default::default(),
        primary: Mutex::new(None),
        cluster,
    });
    let routes = |mode: SqlEndpoint| {
        http::sql_routes().route_layer(middleware::from_fn_with_state(
            (sql.clone(), mode),
            route_query,
        ))
    };
    (routes(SqlEndpoint::Primary), routes(SqlEndpoint::Replica))
}

impl Cluster {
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
    async fn destination(
        &self,
        mode: SqlEndpoint,
        baton: Option<&str>,
        minimum: Option<u64>,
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
                    forwarding_proof(&self.cluster, &self.bind_session).await?;
                }
                let node = self
                    .cluster
                    .replica_session_url(owner)
                    .ok_or_else(invalid_baton)?;
                if &node != self.cluster.node_url() {
                    return Ok(Destination::Peer(node));
                }
            }
            if baton.is_none() && self.cluster.rebuilding_replica() {
                return match self.cluster.route() {
                    Ok(Route::Remote(primary)) => Ok(Destination::Peer(primary)),
                    _ => Err(unavailable()),
                };
            }
            if !self.cluster.replica_admitted() {
                return Err((
                    StatusCode::SERVICE_UNAVAILABLE,
                    "replica unavailable".into(),
                ));
            }
            if let Some(baton) = baton
                && let Some((_, db)) = self.local.pinned_snapshot(baton, minimum)?
            {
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
            let (db, tx) = self.cluster.installed_read(minimum).await.map_err(|_| {
                (
                    StatusCode::SERVICE_UNAVAILABLE,
                    "requested revision is not installed".into(),
                )
            })?;
            return Ok(Destination::Here(
                self.local.replica_request(
                    db,
                    Some(tx),
                    self.cluster
                        .replica_baton_prefix()
                        .ok_or_else(unavailable)?,
                ),
            ));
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
                        (&db.native_primary, &server.engine.db.native_primary)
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

    async fn forward(
        &self,
        peer: Url,
        mode: SqlEndpoint,
        path: &str,
        headers: &HeaderMap,
        body: Bytes,
    ) -> Result<Response, Failure> {
        // Axum strips nested mounts. Rebuild the peer URL for the same connection profile.
        let mut endpoint = peer;
        {
            let mut segments = endpoint.path_segments_mut().expect("HTTP base URL");
            segments.pop_if_empty();
            if mode == SqlEndpoint::Replica {
                let name = self.cluster.database_name().expect("named SQL mount");
                segments.pop().push(&name.replica_segment());
            }
            segments.extend(path.trim_start_matches('/').split('/'));
        }

        forward(
            &self.cluster,
            &self.bind_session,
            axum::http::Method::POST,
            endpoint,
            headers,
            body,
        )
        .await
    }
}

async fn forwarding_proof<'a>(
    cluster: &'a Cluster,
    bind: &tokio::sync::Mutex<()>,
) -> Result<&'a str, Failure> {
    if let Some(proof) = cluster.cached_archive_proof() {
        return Ok(proof);
    }
    if let Ok(_bind) = bind.try_lock() {
        cluster.primary_ready().await;
    } else {
        // Concurrent requests share the outcome of the current cold probe,
        // including failure while the writer is offline.
        drop(bind.lock().await);
    }
    cluster.cached_archive_proof().ok_or_else(unavailable)
}

pub(super) async fn forward(
    cluster: &Cluster,
    bind: &tokio::sync::Mutex<()>,
    method: axum::http::Method,
    endpoint: Url,
    headers: &HeaderMap,
    body: Bytes,
) -> Result<Response, Failure> {
    if cluster.single_node() || headers.contains_key(FORWARDED) {
        return Err(unavailable());
    }
    let mut request = cluster
        .sql_client()
        .request(method, endpoint)
        .header(FORWARDED, "1")
        .header(EXPECTED_ARCHIVE, forwarding_proof(cluster, bind).await?)
        .body(body);
    for name in [
        header::AUTHORIZATION.as_str(),
        header::CONTENT_TYPE.as_str(),
        MIN_REVISION,
        header::ACCEPT.as_str(),
        "x-ttl",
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
    let mut response_headers = HeaderMap::new();
    for name in [
        header::CONTENT_TYPE.as_str(),
        header::CONTENT_LENGTH.as_str(),
        header::CACHE_CONTROL.as_str(),
        COMMIT_REVISION,
        http::COMMIT_ID,
        "x-ttl",
    ] {
        if let Some(value) = upstream.headers().get(name) {
            response_headers.insert(name, value.clone());
        }
    }
    let mut response = Response::new(Body::new(reqwest::Body::from(upstream)));
    *response.status_mut() = status;
    *response.headers_mut() = response_headers;
    Ok(response)
}

async fn route_query(
    State((sql, mode)): State<(Arc<ClusterSql>, SqlEndpoint)>,
    request: Request,
    next: Next,
) -> Result<Response, Failure> {
    // Preserve the original body when proxying (including int64s and blobs).
    // Use Axum's size-limited extractor on both local and forwarded requests.
    let (mut parts, body) = request.into_parts();
    let body = match Bytes::from_request(Request::from_parts(parts.clone(), body), &()).await {
        Ok(body) => body,
        Err(err) => return Ok(err.into_response()),
    };
    #[derive(Deserialize)]
    struct Envelope {
        baton: Option<String>,
    }
    let Envelope { baton } = serde_json::from_slice(&body)
        .map_err(|_| (StatusCode::BAD_REQUEST, "invalid Hrana request".into()))?;
    if let Some(expected) = parts.headers.get(EXPECTED_ARCHIVE)
        && sql.cluster.cached_archive_proof().map(str::as_bytes) != Some(expected.as_bytes())
    {
        return Err((
            StatusCode::SERVICE_UNAVAILABLE,
            "requested database archive differs from this member".into(),
        ));
    }
    let minimum = minimum_revision(&parts.headers)?;
    match sql.destination(mode, baton.as_deref(), minimum).await? {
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
