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
    http::{self, App, COMMIT_REVISION, Failure, Server},
};

const FORWARDED: &str = "x-limebase-forwarded";
const EXPECTED_ARCHIVE: &str = "x-limebase-expected-archive";
const MIN_REVISION: &str = "x-limebase-min-revision";

/// Hrana routes for one cluster peer. A new stream defaults to the leader.
/// A replica connection opens a read-only stream on a ready copy.
/// Batons retain the stream's node and read mode.
pub(super) fn cluster_router(cluster: Cluster) -> Router {
    let sql = Arc::new(ClusterSql {
        local: Server::new(cluster.local_database(), String::new()),
        bind_session: Default::default(),
        leader: Mutex::new(None),
        cluster,
    });
    let routes = |mode: SqlEndpoint| {
        http::sql_routes().route_layer(middleware::from_fn_with_state(
            (sql.clone(), mode),
            route_query,
        ))
    };
    routes(SqlEndpoint::Leader).nest("/replica", routes(SqlEndpoint::Replica))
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
    bind_session: tokio::sync::OnceCell<()>,
    leader: Mutex<Option<App>>,
}

enum Destination {
    Here(App),
    Peer {
        url: Url,
        expected_archive: Option<String>,
    },
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SqlEndpoint {
    Replica,
    Leader,
}

impl SqlEndpoint {
    fn baton_owner(self) -> &'static str {
        match self {
            Self::Replica => "replica",
            Self::Leader => "leader",
        }
    }
}

fn invalid_baton() -> Failure {
    (StatusCode::BAD_REQUEST, "invalid or expired baton".into())
}

fn unavailable() -> Failure {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        "cluster leader unavailable".into(),
    )
}

impl ClusterSql {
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
                    self.bind_session
                        .get_or_init(|| async {
                            self.cluster.verified_read_peer(0).await;
                        })
                        .await;
                    self.cluster
                        .replica_baton_prefix()
                        .ok_or_else(unavailable)?;
                }
                let node = self
                    .cluster
                    .replica_session_url(owner)
                    .ok_or_else(invalid_baton)?;
                if &node != self.cluster.node_url() {
                    return Ok(Destination::Peer {
                        url: node,
                        expected_archive: None,
                    });
                }
            }
            if !self.cluster.replica_admitted() {
                return Err((
                    StatusCode::SERVICE_UNAVAILABLE,
                    "replica unavailable".into(),
                ));
            }
            if let Some(baton) = baton
                && let Some((revision, db)) = self.local.pinned_snapshot(baton)?
            {
                if revision < minimum {
                    return Err((
                        StatusCode::CONFLICT,
                        "open transaction predates the requested revision".into(),
                    ));
                }
                // A pipeline can end this transaction and read again. Use the live
                // journal for those reads once it has caught up to the pinned source.
                let db = if self
                    .cluster
                    .local_position()
                    .is_some_and(|p| p.revision >= revision)
                {
                    self.cluster.local_database()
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
        let mut cached = self.leader.lock().unwrap();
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
                let server = Server::new(db, format!("{}.leader.", self.cluster.node_id()));
                *cached = Some(server.clone());
                Ok(Destination::Here(server))
            }
            Ok(Route::Remote(url)) => {
                cached.take();
                Ok(Destination::Peer {
                    url,
                    expected_archive: None,
                })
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
            let (url, proof) = self.cluster.verified_read_peer(minimum).await?;
            Some(Destination::Peer {
                url,
                expected_archive: Some(proof),
            })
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
        expected_archive: Option<String>,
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
            .body(body);
        if let Some(proof) = expected_archive {
            request = request.header(EXPECTED_ARCHIVE, proof);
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
    let body = match Bytes::from_request(Request::from_parts(parts.clone(), body), &()).await {
        Ok(body) => body,
        Err(err) => return Ok(err.into_response()),
    };
    #[derive(Deserialize)]
    struct Envelope {
        baton: Option<String>,
    }
    let envelope: Envelope = serde_json::from_slice(&body)
        .map_err(|_| (StatusCode::BAD_REQUEST, "invalid Hrana request".into()))?;
    if let Some(expected) = parts.headers.get(EXPECTED_ARCHIVE)
        && (mode != SqlEndpoint::Replica
            || sql
                .cluster
                .stream_archive_proof()
                .await
                .ok()
                .as_deref()
                .map(str::as_bytes)
                != Some(expected.as_bytes()))
    {
        return Err((
            StatusCode::SERVICE_UNAVAILABLE,
            "requested replica archive differs from this writer".into(),
        ));
    }
    let minimum = parts
        .headers
        .get(MIN_REVISION)
        .map(|value| {
            value
                .to_str()
                .ok()
                .and_then(|s| s.parse::<u64>().ok())
                .ok_or((StatusCode::BAD_REQUEST, "invalid minimum revision".into()))
        })
        .transpose()?;
    match sql
        .destination(
            mode,
            envelope.baton.as_deref(),
            minimum,
            parts.headers.contains_key(FORWARDED),
        )
        .await?
    {
        Destination::Peer {
            url,
            expected_archive,
        } => {
            sql.forward(
                url,
                expected_archive,
                mode,
                parts.uri.path(),
                &parts.headers,
                body,
            )
            .await
        }
        Destination::Here(app) => {
            parts.extensions.insert(app);
            Ok(next.run(Request::from_parts(parts, Body::from(body))).await)
        }
    }
}
