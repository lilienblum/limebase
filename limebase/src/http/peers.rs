//! Translate the cluster peer protocol into Limebase operations.
use crate::{
    Receipt,
    cluster::{Cluster, Coordinator},
};
use axum::{
    Json, Router,
    body::Body,
    extract::{Query, State},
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
    let mut routes = Router::new()
        .route(
            "/cluster/v1/identity",
            get(|State(node): State<Coordinator>| async move { Json(node.identity()) }),
        )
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

pub(crate) fn database_routes(db: Cluster, token: Arc<String>) -> Router {
    Router::new()
        .route(
            "/cluster/v1/status",
            get(
                |State(db): State<Cluster>, Query(q): Query<StatusQuery>| async move {
                    Json(db.status(q.brief))
                },
            ),
        )
        .route(
            "/cluster/v1/writer",
            get(|State(db): State<Cluster>| async move {
                db.writer()
                    .await
                    .map(Json)
                    .ok_or(StatusCode::SERVICE_UNAVAILABLE)
            }),
        )
        .route("/cluster/v1/next", post(next_change))
        .route("/cluster/v1/stream", post(subscribe))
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

async fn next_change(
    State(db): State<Cluster>,
    Json(after): Json<Option<Receipt>>,
) -> Result<Response, (StatusCode, String)> {
    match db.next_change(after).await {
        Ok(Some(change)) => {
            let chunks = change.into_chunks().map(Ok::<_, std::convert::Infallible>);
            Ok(Body::from_stream(futures_util::stream::iter(chunks)).into_response())
        }
        Ok(None) => Ok(StatusCode::NO_CONTENT.into_response()),
        Err(err @ crate::Error::Conflict(_)) => Err((StatusCode::CONFLICT, err.to_string())),
        Err(err) => Err((StatusCode::SERVICE_UNAVAILABLE, err.to_string())),
    }
}

async fn subscribe(
    State(db): State<Cluster>,
    Json(after): Json<Option<Receipt>>,
) -> Result<Response, (StatusCode, String)> {
    let stream = db.subscribe(after).await?;
    Ok((
        [
            (header::CONTENT_TYPE, "application/octet-stream"),
            (header::CACHE_CONTROL, "no-store, no-transform"),
            (header::HeaderName::from_static("x-accel-buffering"), "no"),
        ],
        Body::from_stream(stream),
    )
        .into_response())
}
