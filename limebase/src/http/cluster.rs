//! Resolve the Hrana execution node before dispatching any part of a request.
use std::sync::{Arc, Mutex};

use crate::Receipt;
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

use crate::cluster::{FORWARDED, WRITER_PROBE};
const DURABILITY: &str = "x-limebase-durability";
const MIN_REVISION: &str = "x-limebase-min-revision";

/// Hrana routes for one cluster peer. A new stream defaults to the leader.
/// The `/replica/` connection URL opens a read-only stream on a ready copy.
/// Batons retain the stream's node and read mode.
fn cluster_router(cluster: Cluster, token: String) -> Router {
    let node = cluster.node_id();
    let sql = Arc::new(ClusterSql {
        local: Server::new(cluster.local_database(), format!("{node}.replica.")),
        leader: Mutex::new(None),
        cluster,
    });
    let routes = |mode: ReadMode| {
        http::sql_routes().route_layer(middleware::from_fn_with_state(
            (sql.clone(), mode),
            route_query,
        ))
    };
    routes(ReadMode::Leader)
        .nest("/replica", routes(ReadMode::Replica))
        .route_layer(middleware::from_fn_with_state(
            Arc::new(token),
            http::authorize,
        ))
}

impl Cluster {
    /// Mount public Hrana SQL and peer traffic at the member's advertised base URL.
    pub fn router(&self, auth_token: String) -> anyhow::Result<Router> {
        self.set_sql_token(&auth_token)?;
        let operational = if self.single_node() {
            super::peers::database_routes(self.clone(), Arc::new(auth_token.clone()))
        } else {
            self.peer_router()
        };
        Ok(cluster_router(self.clone(), auth_token)
            .merge(operational)
            .merge(super::sync::routes(super::sync::Target::Member(
                self.clone(),
            ))))
    }

    /// Mount authenticated peer traffic when the host provides its own SQL interface.
    pub fn peer_router(&self) -> Router {
        let token = Arc::new(self.peer_token().to_owned());
        let routes = super::peers::database_routes(self.clone(), token.clone());
        if self.database_name().is_none() {
            routes.merge(super::peers::control_routes(
                self.coordinator().clone(),
                token,
                false,
            ))
        } else {
            routes
        }
    }
}

struct ClusterSql {
    cluster: Cluster,
    local: App,
    leader: Mutex<Option<(Receipt, App)>>,
}

enum Destination {
    Here(App, Option<(Receipt, crate::snapshot::RoutedHead)>),
    Peer(Url),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ReadMode {
    Replica,
    Leader,
}

impl ReadMode {
    fn as_str(self) -> &'static str {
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
        mode: ReadMode,
        baton: Option<&str>,
        minimum: Option<u64>,
    ) -> Result<Destination, Failure> {
        let owner = if let Some(baton) = baton {
            let mut fields = baton.splitn(3, '.');
            // Resolve the issuing node in today's directory. Membership changes
            // leave the session with the node that issued it.
            let node = fields
                .next()
                .and_then(|s| s.parse::<Uuid>().ok())
                .ok_or_else(invalid_baton)?;
            if fields.next() != Some(mode.as_str()) || fields.next().is_none() {
                return Err(invalid_baton());
            }
            Some(node)
        } else {
            None
        };
        if mode == ReadMode::Replica {
            let minimum = minimum.unwrap_or(0);
            if let Some(id) = owner.filter(|id| *id != self.cluster.node_id()) {
                let node = self
                    .cluster
                    .resolve_member(id)
                    .await
                    .ok_or_else(invalid_baton)?;
                return Ok(Destination::Peer(node));
            }
            if let Some(baton) = baton
                && let Some(revision) = self.local.pinned_revision(baton)?
            {
                if revision < minimum {
                    return Err((
                        StatusCode::CONFLICT,
                        "open transaction predates the requested revision".into(),
                    ));
                }
                // Continuing or closing a pinned transaction needs no fresh bucket admission.
                let db = self.cluster.replica_reader(minimum);
                return Ok(Destination::Here(
                    self.local.replica_request(db.clone(), None),
                    None,
                ));
            }
            let (db, snapshot) = self.cluster.open_replica_read(minimum).await.map_err(|_| {
                (
                    StatusCode::SERVICE_UNAVAILABLE,
                    "no readable snapshot at the requested revision".into(),
                )
            })?;
            return Ok(Destination::Here(
                self.local.replica_request(db, Some(snapshot)),
                None,
            ));
        }
        if minimum.is_some() {
            return Err((
                StatusCode::BAD_REQUEST,
                "minimum revision requires a replica read".into(),
            ));
        }
        let (route, head) = self
            .cluster
            .route_with_head()
            .await
            .map_err(|_| unavailable())?;
        match route {
            Route::Local { db, epoch } => {
                if owner.is_some_and(|id| id != self.cluster.node_id()) {
                    return Err(invalid_baton());
                }
                let verified = head.map(|tip| (epoch, db.routed_head(tip)));
                let mut leader = self.leader.lock().unwrap();
                // A renewed term can install a new outbox after a transient error.
                // Validate under the cache lock so a delayed request cannot put a retired engine back.
                db.check_local_admission().map_err(|_| unavailable())?;
                if let Some((current, app)) = &*leader {
                    if *current == epoch
                        && Arc::ptr_eq(&db.publications, &app.engine.db.publications)
                    {
                        return Ok(Destination::Here(app.clone(), verified));
                    }
                    // A concurrent route check may have already installed a newer epoch.
                    if current.revision > epoch.revision
                        || (current.revision == epoch.revision && *current != epoch)
                    {
                        return Err(unavailable());
                    }
                }
                let app = Server::new(db, format!("{}.leader.", self.cluster.node_id()));
                *leader = Some((epoch, app.clone()));
                Ok(Destination::Here(app, verified))
            }
            // The fenced leader validates its own UUID and session on receipt.
            // A replica can forward a new baton before its directory catches up.
            Route::Remote(peer) => Ok(Destination::Peer(peer)),
        }
    }

    async fn forward(
        &self,
        mut peer: Url,
        mode: ReadMode,
        path: &str,
        headers: &HeaderMap,
        body: Bytes,
    ) -> Result<Response, Failure> {
        if self.cluster.single_node() || headers.contains_key(FORWARDED) {
            return Err(unavailable());
        }
        // Axum strips nested mounts. Restore the replica path beneath the target URL.
        {
            let mut segments = peer.path_segments_mut().expect("HTTP base URL");
            segments.pop_if_empty();
            if mode == ReadMode::Replica {
                segments.push("replica");
            }
            segments.extend(path.trim_start_matches('/').split('/'));
        }
        let mut request = self
            .cluster
            .sql_client()
            .post(peer)
            .header(FORWARDED, "1")
            .body(body);
        for name in [
            header::AUTHORIZATION.as_str(),
            header::CONTENT_TYPE.as_str(),
            MIN_REVISION,
            DURABILITY,
        ] {
            if let Some(value) = headers.get(name) {
                request = request.header(name, value);
            }
        }
        let upstream = request.send().await.map_err(|_| {
            (
                StatusCode::BAD_GATEWAY,
                "peer request failed; write outcome may be unknown".into(),
            )
        })?;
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
    State((sql, mode)): State<(Arc<ClusterSql>, ReadMode)>,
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
    if parts
        .headers
        .get(WRITER_PROBE)
        .is_some_and(|value| value == "coordinator")
    {
        let epoch = sql.cluster.coordinator_epoch().ok_or_else(unavailable)?;
        let mut response = StatusCode::NO_CONTENT.into_response();
        response.headers_mut().insert(
            WRITER_PROBE,
            epoch.id.to_string().parse().expect("UUID header"),
        );
        return Ok(response);
    }
    if parts
        .headers
        .get(WRITER_PROBE)
        .is_some_and(|value| value == "ingress")
    {
        let mut response = StatusCode::NO_CONTENT.into_response();
        response.headers_mut().insert(
            WRITER_PROBE,
            sql.cluster
                .node_url()
                .as_str()
                .parse()
                .expect("serialized HTTP base URL"),
        );
        return Ok(response);
    }
    let bucket_ack = match parts.headers.get(DURABILITY).map(|v| v.as_bytes()) {
        None | Some(b"local") => false,
        Some(b"bucket") if mode == ReadMode::Leader => true,
        _ => {
            return Err((
                StatusCode::BAD_REQUEST,
                "expected local or bucket durability on the writer".into(),
            ));
        }
    };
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
        .destination(mode, envelope.baton.as_deref(), minimum)
        .await?
    {
        Destination::Peer(peer) => {
            sql.forward(peer, mode, parts.uri.path(), &parts.headers, body)
                .await
        }
        Destination::Here(app, verified) => {
            let probe = parts.headers.contains_key(WRITER_PROBE);
            let epoch = verified.map(|(epoch, head)| {
                parts.extensions.insert(head);
                epoch
            });
            let sync = bucket_ack
                .then(|| app.engine.db.clone())
                .filter(|db| db.has_local_commits());
            parts.extensions.insert(app);
            let mut response = next.run(Request::from_parts(parts, Body::from(body))).await;
            if let Some(writer) = sync
                && let Some(revision) = response.headers().get(COMMIT_REVISION)
            {
                let revision = revision
                    .to_str()
                    .ok()
                    .and_then(|v| v.parse::<u64>().ok())
                    .ok_or_else(|| {
                        (
                            StatusCode::INTERNAL_SERVER_ERROR,
                            "invalid commit receipt".into(),
                        )
                    })?;
                let synced = tokio::time::timeout(
                    std::time::Duration::from_secs(30),
                    writer.wait_for_bucket_revision(revision),
                )
                .await;
                if !matches!(synced, Ok(Ok(tip)) if tip.revision >= revision)
                    && writer
                        .synced_local_position()
                        .is_none_or(|tip| tip.revision < revision)
                {
                    return Err((StatusCode::SERVICE_UNAVAILABLE,
                        "local commit succeeded, bucket confirmation unavailable; check the transaction before retrying".into()));
                }
            }
            if probe && let Some(epoch) = epoch {
                response.headers_mut().insert(
                    WRITER_PROBE,
                    epoch.id.to_string().parse().expect("UUID header"),
                );
            }
            Ok(response)
        }
    }
}
