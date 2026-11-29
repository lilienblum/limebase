//! Database status and the authenticated replication stream.
use crate::{
    Receipt,
    cluster::{ARCHIVE_PROOF, Cluster, GrantReply, GrantRequest},
};
use axum::{
    Extension, Json, Router,
    body::Body,
    extract::{Request, State},
    http::{StatusCode, header},
    middleware,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use futures_util::StreamExt;
use std::sync::Arc;
use tokio::sync::watch;

pub(crate) fn database_routes(db: Cluster, standalone_token: Option<Arc<String>>) -> Router {
    let mut routes = Router::new().route(
        "/cluster/v1/status",
        get(|State(db): State<Cluster>| async move {
            let mut response = Json(db.status()).into_response();
            if let Ok(proof) = db.stream_archive_proof().await {
                response
                    .headers_mut()
                    .insert(ARCHIVE_PROOF, proof.parse().expect("hex proof header"));
            }
            response
        }),
    );
    if !db.single_node() {
        routes = routes
            .route("/cluster/v1/stream", post(subscribe))
            .route(
                "/cluster/v1/handoff",
                post(|State(db): State<Cluster>| async move {
                    db.handoff()
                        .await
                        .map(|()| StatusCode::OK)
                        .map_err(handoff_error)
                }),
            )
            .route(
                "/cluster/v1/handoff/grant",
                post(
                    |State(db): State<Cluster>, Json(request): Json<GrantRequest>| async move {
                        let reply = db.grant_writer(request).await.map_err(handoff_error)?;
                        let status = match reply {
                            GrantReply::Prepare { .. } => StatusCode::ACCEPTED,
                            GrantReply::Granted(_) => StatusCode::OK,
                        };
                        Ok::<_, (StatusCode, String)>((status, Json(reply)))
                    },
                ),
            );
    }
    let routes = if let Some(token) = standalone_token {
        routes.route_layer(middleware::from_fn_with_state(
            token,
            crate::http::authorize,
        ))
    } else {
        routes.route_layer(middleware::from_fn_with_state(db.clone(), authorize_peer))
    };
    routes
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

async fn authorize_peer(
    State(db): State<Cluster>,
    mut req: Request,
    next: middleware::Next,
) -> Response {
    let mut generation = db.peer_credentials();
    if !crate::http::authorized(req.headers(), &generation.borrow_and_update()) {
        return crate::http::unauthorized();
    }
    req.extensions_mut().insert(generation);
    next.run(req).await
}

fn handoff_error(err: anyhow::Error) -> (StatusCode, String) {
    let status = if err.is::<tokio::time::error::Elapsed>()
        || err.is::<reqwest::Error>()
        || err.is::<std::io::Error>()
    {
        StatusCode::SERVICE_UNAVAILABLE
    } else {
        StatusCode::CONFLICT
    };
    (status, format!("{err:#}"))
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
    Extension(mut generation): Extension<watch::Receiver<Arc<str>>>,
    Json(after): Json<Option<Receipt>>,
) -> Result<Response, (StatusCode, String)> {
    if let Some((grant, proof)) = db.stream_redirect().await.map_err(handoff_error)? {
        return Ok((
            StatusCode::MISDIRECTED_REQUEST,
            [(ARCHIVE_PROOF, proof)],
            Json(grant),
        )
            .into_response());
    }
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
            Body::from_stream(stream.take_until(async move {
                let _ = generation.changed().await;
            })),
        )
            .into_response(),
        Err(err) => err.into_response(),
    };
    response.headers_mut().insert(
        crate::cluster::ARCHIVE_PROOF,
        proof.parse().expect("hex proof header"),
    );
    Ok(response)
}
