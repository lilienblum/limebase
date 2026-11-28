//! Public storage sync controls. SQL and peer authentication are mounted separately.
use std::sync::Arc;

use axum::{
    Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::post,
};

use crate::{
    Database, Receipt,
    cluster::{Cluster, FORWARDED, SyncError},
};

#[derive(Clone)]
pub(super) enum Target {
    Member(Cluster),
    Direct(Arc<Database>),
}

pub(super) fn routes(target: Target) -> Router {
    Router::new()
        .route("/v1/push", post(push))
        .route("/v1/pull", post(pull))
        .layer(DefaultBodyLimit::max(1024))
        .with_state(target)
}

async fn push(State(target): State<Target>, headers: HeaderMap, body: Bytes) -> Response {
    let receipt = if body.is_empty() {
        None
    } else {
        match serde_json::from_slice::<Receipt>(&body) {
            Ok(receipt) => Some(receipt),
            Err(_) => {
                return (StatusCode::BAD_REQUEST, "expected a commit receipt").into_response();
            }
        }
    };
    let result = match target {
        Target::Member(cluster) => cluster
            .push_request(receipt, headers.contains_key(FORWARDED))
            .await
            .map(Some),
        Target::Direct(db) => db.push_request(receipt).await,
    };
    response(result)
}

async fn pull(State(target): State<Target>) -> Response {
    response(match target {
        Target::Member(cluster) => cluster.pull().await,
        Target::Direct(db) => db.pull().await,
    })
}

fn response(result: anyhow::Result<Option<Receipt>>) -> Response {
    match result {
        Ok(receipt) => Json(receipt).into_response(),
        Err(err) => match err.downcast_ref::<SyncError>() {
            Some(SyncError::Throttled) => (
                StatusCode::TOO_MANY_REQUESTS,
                [(header::RETRY_AFTER, "1")],
                "sync throttled",
            )
                .into_response(),
            Some(SyncError::ReceiptMismatch) => {
                (StatusCode::CONFLICT, "commit receipt does not match").into_response()
            }
            None => (StatusCode::SERVICE_UNAVAILABLE, "storage sync unavailable").into_response(),
        },
    }
}
