//! Database status and the authenticated replication stream.
use crate::cluster::{ARCHIVE_PROOF, BackupResult, Cluster, Route};
use axum::body::to_bytes;
use axum::{
    Extension, Json, Router,
    body::Body,
    extract::{Request, State},
    http::{HeaderMap, StatusCode, header},
    middleware,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use futures_util::StreamExt;
use std::sync::Arc;
use tokio::sync::watch;

pub(crate) fn database_routes(db: Cluster, standalone_token: Option<Arc<String>>) -> Router {
    let mut routes = Router::new()
        .route(
            "/status",
            get(|State(db): State<Cluster>| async move {
                let mut response = Json(db.status()).into_response();
                if let Ok(proof) = db.stream_archive_proof().await {
                    response
                        .headers_mut()
                        .insert(ARCHIVE_PROOF, proof.parse().expect("hex proof header"));
                }
                response
            }),
        )
        .route("/backup", post(backup))
        .route(
            "/diagnostics",
            get(|State(db): State<Cluster>| async move { Json(db.diagnostics().await) }),
        );
    if !db.single_node() {
        routes = routes.route("/stream", post(subscribe));
    }
    let routes = if let Some(token) = standalone_token {
        routes.route_layer(middleware::from_fn_with_state(
            token,
            crate::http::authorize,
        ))
    } else {
        routes.route_layer(middleware::from_fn_with_state(db.clone(), authorize_peer))
    };
    let routes = if db
        .database_name()
        .is_some_and(|n| n.primitive == crate::cluster::Primitive::Kv)
    {
        routes
    } else {
        Router::new().nest("/cluster/v1", routes)
    };
    routes
        .route(
            "/ready",
            get(|State(db): State<Cluster>| async move { readiness(db.can_serve_sql().await) }),
        )
        .route(
            "/ready/primary",
            get(|State(db): State<Cluster>| async move { readiness(db.primary_ready().await) }),
        )
        .route(
            "/ready/local",
            get(|State(db): State<Cluster>| async move { readiness(db.local_read_ready()) }),
        )
        .with_state(db)
}

async fn backup(
    State(db): State<Cluster>,
    headers: HeaderMap,
) -> Result<Json<BackupResult>, (StatusCode, String)> {
    let unavailable = |err: anyhow::Error| (StatusCode::SERVICE_UNAVAILABLE, format!("{err:#}"));
    // A forwarded request carries the replica's bound identity. One hop prevents
    // forwarding loops, and a reused URL cannot back up another database.
    let expected = headers.get(ARCHIVE_PROOF);
    match db.route().map_err(unavailable)? {
        Route::Local { .. } => {
            if let Some(expected) = expected
                && db
                    .stream_archive_proof()
                    .await
                    .map_err(unavailable)?
                    .as_bytes()
                    != expected.as_bytes()
            {
                return Err((
                    StatusCode::CONFLICT,
                    "writer archive identity changed".into(),
                ));
            }
            Ok(Json(db.backup().await.map_err(unavailable)?))
        }
        Route::Remote(url) if expected.is_none() => {
            let proof = db.bound_archive_proof().await.map_err(unavailable)?;
            let secret = db.peer_credentials().borrow().clone();
            let request = db
                .sql_client()
                .post(
                    db.control_url(&url, "backup")
                        .expect("validated database URL"),
                )
                .header(ARCHIVE_PROOF, proof)
                .bearer_auth(secret.as_ref())
                .timeout(std::time::Duration::from_secs(125));
            let mut response = request
                .send()
                .await
                .map_err(|err| unavailable(err.into()))?;
            let status = response.status();
            let body = crate::cluster::read_control_body(&mut response)
                .await
                .map_err(unavailable)?;
            if !status.is_success() {
                return Err((status, String::from_utf8_lossy(&body).into_owned()));
            }
            Ok(Json(
                serde_json::from_slice(&body).map_err(|err| unavailable(err.into()))?,
            ))
        }
        Route::Remote(_) => Err((
            StatusCode::SERVICE_UNAVAILABLE,
            "writer changed during backup".into(),
        )),
    }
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
    request: Request,
) -> Result<Response, (StatusCode, String)> {
    if request
        .headers()
        .get(header::CONTENT_TYPE)
        .is_some_and(|v| v == "application/grpc")
    {
        if request.version() != axum::http::Version::HTTP_2 {
            return Err((
                StatusCode::HTTP_VERSION_NOT_SUPPORTED,
                "gRPC requires HTTP/2".into(),
            ));
        }
        return Ok(crate::cluster::serve_duplex(db, generation, request).await);
    }
    let cursor = to_bytes(request.into_body(), crate::native_archive::peer::MAX_CURSOR)
        .await
        .map_err(|err| (StatusCode::PAYLOAD_TOO_LARGE, err.to_string()))?;
    let proof = db
        .stream_archive_proof()
        .await
        .map_err(|err| (StatusCode::SERVICE_UNAVAILABLE, err.to_string()))?;

    let subscription = tokio::select! {
        result = db.subscribe(&cursor) => result,
        _ = generation.changed() => return Err((StatusCode::UNAUTHORIZED,"replication credential rotated".into())),
    };
    let mut response = match subscription {
        Ok(Some(stream)) => (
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
        Ok(None) => StatusCode::NO_CONTENT.into_response(),
        Err(err) => err.into_response(),
    };
    response.headers_mut().insert(
        crate::cluster::ARCHIVE_PROOF,
        proof.parse().expect("hex proof header"),
    );
    Ok(response)
}
