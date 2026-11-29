//! Translate the cluster peer protocol into Limebase operations.
use crate::{
    Receipt,
    cluster::{Cluster, Coordinator},
};
use axum::{
    Json, Router,
    body::Body,
    extract::{DefaultBodyLimit, Query, State},
    http::{StatusCode, header},
    middleware,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use serde::Deserialize;
use std::sync::Arc;

#[derive(Deserialize)]
struct StatusQuery {
    #[serde(default)]
    brief: bool,
}

pub(crate) fn control_routes(
    node: Coordinator,
    token: Arc<String>,
    include_status: bool,
) -> Router {
    let mut routes = Router::new().route(
        "/cluster/v1/identity",
        get(|State(node): State<Coordinator>| async move { Json(node.identity()) }),
    );
    if !node.fixed() {
        routes = routes
            .route(
                "/cluster/v1/observe",
                post(|State(node): State<Coordinator>, Json(probe)| async move {
                    node.observe(probe).await
                }),
            )
            .route(
                "/cluster/v1/coordinator",
                get(|State(node): State<Coordinator>| async move {
                    node.writer()
                        .map(Json)
                        .ok_or(StatusCode::SERVICE_UNAVAILABLE)
                }),
            )
            .route(
                "/cluster/v1/vote",
                post(|State(node): State<Coordinator>, Json(vote)| async move { node.vote(vote) }),
            )
            .route(
                "/cluster/v1/directory",
                get(|State(node): State<Coordinator>| async move { node.directory().map(Json) }),
            )
            .route(
                "/cluster/v1/join",
                post(
                    |State(node): State<Coordinator>, Json(arrival)| async move {
                        node.join(arrival).await.map(Json)
                    },
                ),
            )
            .route(
                "/cluster/v1/leave",
                post(
                    |State(node): State<Coordinator>, Json(arrival)| async move {
                        node.depart(arrival).await
                    },
                ),
            )
            .route(
                "/cluster/v1/endorse",
                post(
                    |State(node): State<Coordinator>, Json(proposal)| async move {
                        node.endorse(proposal).await.map(Json)
                    },
                ),
            );
    }
    if node.has_quorum() {
        routes = routes
            .route(
                "/cluster/quorum/message",
                post(quorum_message).layer(DefaultBodyLimit::max(crate::quorum::MAX_PEER_BYTES)),
            )
            .route(
                "/cluster/quorum/execute",
                post(quorum_execute).layer(DefaultBodyLimit::max(crate::quorum::MAX_MESSAGE_BYTES)),
            )
            .route(
                "/cluster/quorum/deployment",
                get(|State(node): State<Coordinator>| async move {
                    node.quorum_deployment()
                        .await
                        .map(Json)
                        .map_err(quorum_unavailable)
                }),
            )
            .route(
                "/cluster/quorum/replacement",
                post(
                    |State(node): State<Coordinator>, Json(request)| async move {
                        node.replace_voter(&request)
                            .await
                            .map(Json)
                            .map_err(quorum_unavailable)
                    },
                )
                .layer(DefaultBodyLimit::max(2048)),
            )
            .route("/cluster/quorum/status", get(quorum_status));
    }
    if include_status {
        routes = routes.route(
            "/cluster/v1/status",
            get(
                |State(node): State<Coordinator>, Query(q): Query<StatusQuery>| async move {
                    Json(node.status(q.brief))
                },
            ),
        );
    }
    routes
        .route_layer(middleware::from_fn_with_state(
            token,
            crate::http::authorize,
        ))
        .with_state(node)
}

async fn quorum_message(
    State(node): State<Coordinator>,
    data: bytes::Bytes,
) -> Result<bytes::Bytes, (StatusCode, String)> {
    node.receive_quorum_message(&data)
        .await
        .map(bytes::Bytes::from)
        .map_err(quorum_unavailable)
}

async fn quorum_execute(
    State(node): State<Coordinator>,
    data: bytes::Bytes,
) -> Result<bytes::Bytes, (StatusCode, String)> {
    node.execute_quorum_request(&data)
        .await
        .map(bytes::Bytes::from)
        .map_err(quorum_unavailable)
}

async fn quorum_status(
    State(node): State<Coordinator>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    let raft = node.quorum().await.map_err(quorum_unavailable)?;
    Ok(Json(
        serde_json::json!({ "node_id": raft.node_id(), "voters": raft.voters(), "leader_id": raft.leader_id(), "local_leader_term": raft.leader_term() }),
    ))
}

fn quorum_unavailable(error: anyhow::Error) -> (StatusCode, String) {
    (StatusCode::SERVICE_UNAVAILABLE, format!("{error:#}"))
}

pub(crate) fn database_routes(db: Cluster, token: Arc<String>) -> Router {
    let mut routes = Router::new().route(
        "/cluster/v1/status",
        get(
            |State(db): State<Cluster>, Query(q): Query<StatusQuery>| async move {
                Json(db.status(q.brief))
            },
        ),
    );
    if !db.single_node() {
        routes = routes
            .route(
                "/cluster/v1/writer",
                get(|State(db): State<Cluster>| async move {
                    db.writer()
                        .await
                        .map(Json)
                        .ok_or(StatusCode::SERVICE_UNAVAILABLE)
                }),
            )
            .route("/cluster/v1/stream", post(subscribe));
    }
    routes
        .route_layer(middleware::from_fn_with_state(
            token,
            crate::http::authorize,
        ))
        .route(
            "/ready",
            get(|State(db): State<Cluster>| async move { readiness(db.can_serve_sql().await) }),
        )
        .route(
            "/ready/leader",
            get(|State(db): State<Cluster>| async move { readiness(db.leader_ready().await) }),
        )
        .route(
            "/ready/local",
            get(
                |State(db): State<Cluster>| async move { readiness(db.local_position().is_some()) },
            ),
        )
        .with_state(db)
}

fn readiness(ready: bool) -> StatusCode {
    if ready {
        StatusCode::NO_CONTENT
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    }
}

async fn subscribe(
    State(db): State<Cluster>,
    Json(after): Json<Option<Receipt>>,
) -> Result<Response, (StatusCode, String)> {
    let proof = db
        .stream_archive_proof()
        .await
        .map_err(|err| (StatusCode::SERVICE_UNAVAILABLE, err.to_string()))?;
    let mut response = match db.subscribe(after).await {
        Ok(stream) => (
            [
                (header::CONTENT_TYPE, "application/octet-stream"),
                (header::CACHE_CONTROL, "no-store, no-transform"),
                (header::HeaderName::from_static("x-accel-buffering"), "no"),
            ],
            Body::from_stream(stream),
        )
            .into_response(),
        Err(err) => err.into_response(),
    };
    if let Some(proof) = proof {
        response.headers_mut().insert(
            crate::cluster::ARCHIVE_PROOF,
            proof.parse().expect("hex proof header"),
        );
    }
    Ok(response)
}
