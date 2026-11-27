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
use limebase::Receipt;
use reqwest::Url;
use serde::Deserialize;

use crate::{
    cluster::{Cluster, Route},
    http::{self, App, COMMIT_REVISION, Failure, Server},
};

const READ: &str = "x-limebase-read";
pub(crate) const FORWARDED: &str = "x-limebase-forwarded";
pub(crate) const WRITER_PROBE: &str = "x-limebase-writer-probe";
const MIN_REVISION: &str = "x-limebase-min-revision";

/// Hrana routes for one cluster peer. A new stream defaults to the leader.
/// The first request can select a read-only local snapshot with
/// `x-limebase-read: local`. Batons retain the stream's node and read mode.
pub fn cluster_router(cluster: Cluster, token: String) -> Router {
    let mut members = cluster.peers().to_vec();
    members.push(cluster.node_url().clone());
    members.sort_by(|a, b| a.as_str().cmp(b.as_str()));
    let node = members
        .iter()
        .position(|u| u == cluster.node_url())
        .unwrap();
    let sql = Arc::new(ClusterSql {
        local: Server::new(cluster.local_database(), format!("{node}.local.")),
        leader: Mutex::new(None),
        cluster,
        members,
        node,
    });
    http::sql_routes()
        .route_layer(middleware::from_fn_with_state(sql, route_query))
        .route_layer(middleware::from_fn_with_state(
            Arc::new(token),
            http::authorize,
        ))
}

struct ClusterSql {
    cluster: Cluster,
    // Every peer uses the same sorted, configured membership. A baton can only
    // select a configured peer; it never supplies a URL for forwarding.
    members: Vec<Url>,
    node: usize,
    local: App,
    leader: Mutex<Option<(Receipt, App)>>,
}

enum Destination {
    Here(App, Option<Receipt>),
    Peer(Url),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ReadMode {
    Local,
    Replica,
    Leader,
}

impl ReadMode {
    fn parse(value: &[u8]) -> Result<Self, Failure> {
        match value {
            b"local" => Ok(Self::Local),
            b"replica" => Ok(Self::Replica),
            b"leader" => Ok(Self::Leader),
            _ => Err((
                StatusCode::BAD_REQUEST,
                "expected local, replica or leader read mode".into(),
            )),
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
        headers: &HeaderMap,
        baton: Option<&str>,
        minimum: u64,
    ) -> Result<Destination, Failure> {
        let requested = headers
            .get(READ)
            .map(|h| ReadMode::parse(h.as_bytes()))
            .transpose()?;
        let (mode, owner) = if let Some(baton) = baton {
            let mut fields = baton.splitn(3, '.');
            let node = fields
                .next()
                .and_then(|s| s.parse::<usize>().ok())
                .and_then(|i| self.members.get(i))
                .ok_or_else(invalid_baton)?;
            let mode = fields
                .next()
                .and_then(|s| ReadMode::parse(s.as_bytes()).ok())
                .ok_or_else(invalid_baton)?;
            if fields.next().is_none()
                || requested.is_some_and(|read| {
                    read != mode && !(mode == ReadMode::Local && read == ReadMode::Replica)
                })
            {
                return Err(invalid_baton());
            }
            (mode, Some(node))
        } else {
            (requested.unwrap_or(ReadMode::Leader), None)
        };
        if mode != ReadMode::Leader {
            if let Some(node) = owner.filter(|&node| node != self.cluster.node_url()) {
                return Ok(Destination::Peer(node.clone()));
            }
            if let Some(baton) = baton
                && minimum > 0
            {
                self.local.check_snapshot(baton, minimum)?;
            }
            if self
                .cluster
                .local_position()
                .is_some_and(|p| p.revision >= minimum)
            {
                return Ok(Destination::Here(self.local.clone(), None));
            }
            if mode == ReadMode::Replica
                && !headers.contains_key(FORWARDED)
                && let Some(peer) = self.cluster.ready_replica(minimum).await
            {
                return Ok(Destination::Peer(peer));
            }
            return Err((
                StatusCode::SERVICE_UNAVAILABLE,
                "replica is warming or has not applied the requested revision".into(),
            ));
        }
        if headers.contains_key(MIN_REVISION) {
            return Err((
                StatusCode::BAD_REQUEST,
                "minimum revision requires a replica read".into(),
            ));
        }
        match self.cluster.route().await.map_err(|_| unavailable())? {
            Route::Local { db, epoch } => {
                if owner.is_some_and(|node| node != self.cluster.node_url()) {
                    return Err(invalid_baton());
                }
                let mut leader = self.leader.lock().unwrap();
                if let Some((current, app)) = &*leader {
                    if *current == epoch {
                        return Ok(Destination::Here(app.clone(), Some(epoch)));
                    }
                    // A concurrent route check may have already installed a newer epoch.
                    if current.revision >= epoch.revision {
                        return Err(unavailable());
                    }
                }
                let app = Server::new(db, format!("{}.leader.", self.node));
                *leader = Some((epoch, app.clone()));
                Ok(Destination::Here(app, Some(epoch)))
            }
            // The transaction and its prepared statements live on its original
            // leader. A successor cannot resume that stream.
            Route::Remote(ref peer) if owner.is_some_and(|node| node != peer) => {
                Err(invalid_baton())
            }
            Route::Remote(peer) if self.members.contains(&peer) => Ok(Destination::Peer(peer)),
            Route::Remote(_) => Err(unavailable()),
        }
    }

    async fn forward(
        &self,
        mut peer: Url,
        path: &str,
        headers: &HeaderMap,
        body: Bytes,
    ) -> Result<Response, Failure> {
        if headers.contains_key(FORWARDED) {
            return Err(unavailable());
        }
        // Axum strips the local mount prefix before dispatching to these
        // Hrana routes. Resolve that same route beneath the target's mount.
        peer.path_segments_mut()
            .expect("HTTP base URL")
            .pop_if_empty()
            .extend(path.trim_start_matches('/').split('/'));
        let mut request = self
            .cluster
            .sql_client()
            .post(peer)
            .header(FORWARDED, "1")
            .body(body);
        for name in [
            header::AUTHORIZATION.as_str(),
            header::CONTENT_TYPE.as_str(),
            READ,
            MIN_REVISION,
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
        Ok(response)
    }
}

async fn route_query(
    State(sql): State<Arc<ClusterSql>>,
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
        .transpose()?
        .unwrap_or(0);
    match sql
        .destination(&parts.headers, envelope.baton.as_deref(), minimum)
        .await?
    {
        Destination::Peer(peer) => {
            sql.forward(peer, parts.uri.path(), &parts.headers, body)
                .await
        }
        Destination::Here(app, epoch) => {
            let probe = parts.headers.contains_key(WRITER_PROBE);
            parts.extensions.insert(app);
            let mut response = next.run(Request::from_parts(parts, Body::from(body))).await;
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
