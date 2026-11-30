//! Database status and the authenticated replication stream.
use crate::{
    Receipt,
    cluster::{ARCHIVE_PROOF, BackupResult, Cluster, GrantReply, GrantRequest, Route},
};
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
        )
        .route("/cluster/v1/backup", post(backup))
        .route(
            "/cluster/v1/diagnostics",
            get(|State(db): State<Cluster>| async move { Json(db.diagnostics().await) }),
        );
    if !db.single_node() {
        routes = routes
            .route("/cluster/v1/stream", post(subscribe))
            .route(
                "/cluster/v1/primary-location",
                get(|State(db): State<Cluster>| async move {
                    match db.primary_location() {
                        Ok(Some(bytes)) => bytes.into_response(),
                        Ok(None) => StatusCode::NOT_FOUND.into_response(),
                        Err(_) => StatusCode::SERVICE_UNAVAILABLE.into_response(),
                    }
                }),
            )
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
            "/ready/primary",
            get(|State(db): State<Cluster>| async move { readiness(db.primary_ready().await) }),
        )
        .route(
            "/ready/local",
            get(
                |State(db): State<Cluster>| async move { readiness(db.local_position().is_some()) },
            ),
        )
        .with_state(db)
}

async fn backup(
    State(db): State<Cluster>,
    headers: HeaderMap,
) -> Result<Json<BackupResult>, (StatusCode, String)> {
    let unavailable = |err: anyhow::Error| (StatusCode::SERVICE_UNAVAILABLE, format!("{err:#}"));
    // A forwarded request carries the replica's bound identity. One hop prevents
    // forwarding loops during a handoff and a reused URL cannot back up another DB.
    let expected = headers.get(ARCHIVE_PROOF);
    super::cluster::check_primary_disk(&db, &headers)?;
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
                    url.join("cluster/v1/backup")
                        .expect("validated database URL"),
                )
                .header(ARCHIVE_PROOF, proof)
                .bearer_auth(secret.as_ref())
                .timeout(std::time::Duration::from_secs(125));
            let mut response = super::cluster::pin_primary(&db, &url, request)?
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
    if let Some((location, proof)) = db.stream_redirect().await.map_err(handoff_error)? {
        return Ok((
            StatusCode::MISDIRECTED_REQUEST,
            [
                (ARCHIVE_PROOF, proof),
                (crate::cluster::PRIMARY_LOCATION, hex::encode(location)),
            ],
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
    if let Some(location) = db.primary_location().map_err(handoff_error)? {
        response.headers_mut().insert(
            crate::cluster::PRIMARY_LOCATION,
            hex::encode(location).parse().expect("hex primary location"),
        );
    }
    response.headers_mut().insert(
        crate::cluster::ARCHIVE_PROOF,
        proof.parse().expect("hex proof header"),
    );
    Ok(response)
}
