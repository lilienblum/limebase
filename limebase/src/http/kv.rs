//! Item routes for the stock Unstorage HTTP driver.
use std::sync::Arc;

use axum::{
    Router,
    body::Bytes,
    extract::{Path, State},
    http::{HeaderMap, Method, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{any, get},
};
use serde::Deserialize;
use tokio::sync::Mutex;

use crate::{
    Database, Kv, Transaction,
    cluster::{Cluster, Route},
    kv,
};

use super::{
    Failure,
    cluster::{EXPECTED_ARCHIVE, forward},
    minimum_revision,
};

struct Store {
    database: Database,
    member: Option<Cluster>,
    writer: Arc<Mutex<()>>,
    bind: Mutex<()>,
}

/// The catalog authenticates and mounts these routers at the primary and replica URLs.
pub(crate) fn routers(database: Database, member: Option<Cluster>) -> (Router, Router) {
    let store = Arc::new(Store {
        database,
        member,
        writer: Arc::default(),
        bind: Mutex::new(()),
    });
    let routes = |replica| {
        Router::new()
            .route("/", any(|| async { StatusCode::METHOD_NOT_ALLOWED }))
            .route("/{*key}", get(item).put(item).delete(item))
            .with_state((store.clone(), replica))
    };
    (routes(false), routes(true))
}

#[derive(Deserialize)]
struct ItemPath {
    key: String,
}

async fn item(
    State((store, replica)): State<(Arc<Store>, bool)>,
    Path(ItemPath { key }): Path<ItemPath>,
    method: Method,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, Failure> {
    // The driver appends "/:" to list or clear a namespace, including the root.
    if key.ends_with('/') || key.rsplit('/').next() == Some(":") {
        return Ok(StatusCode::METHOD_NOT_ALLOWED.into_response());
    }
    if key.split('/').any(|segment| {
        segment.is_empty() || matches!(segment, "." | "..") || segment.contains([':', '\\'])
    }) {
        return Err((StatusCode::BAD_REQUEST, "invalid item key".into()));
    }
    let write = method == Method::PUT || method == Method::DELETE;
    if replica && write {
        return Ok((
            StatusCode::METHOD_NOT_ALLOWED,
            [(header::ALLOW, "GET, HEAD")],
        )
            .into_response());
    }
    let min = minimum_revision(&headers)?;
    if !replica && min.is_some() {
        return Err((
            StatusCode::BAD_REQUEST,
            "minimum revision requires a replica read".into(),
        ));
    }
    if let Some(expected) = headers.get(EXPECTED_ARCHIVE)
        && store
            .member
            .as_ref()
            .and_then(Cluster::cached_archive_proof)
            .map(str::as_bytes)
            != Some(expected.as_bytes())
    {
        return Err((
            StatusCode::SERVICE_UNAVAILABLE,
            "requested database archive differs from this member".into(),
        ));
    }

    let unavailable = |err: anyhow::Error| {
        store
            .database
            .warn(module_path!(), format_args!("KV operation failed: {err:#}"));
        (
            StatusCode::SERVICE_UNAVAILABLE,
            "KV store unavailable".into(),
        )
    };
    let mut db = store.database.clone();
    if let Some(cluster) = &store.member {
        if replica && !cluster.rebuilding_replica() {
            let (_, tx) = cluster
                .installed_read(min.unwrap_or(0))
                .await
                .map_err(unavailable)?;
            return read_item(tx, &key, &method, &headers)
                .await
                .map_err(unavailable);
        }
        match cluster.route().map_err(unavailable)? {
            Route::Remote(mut endpoint) => {
                {
                    let mut path = endpoint.path_segments_mut().expect("HTTP member URL");
                    path.pop_if_empty();
                    if replica {
                        let name = cluster.database_name().expect("named KV mount");
                        path.pop().push(&name.replica_segment());
                    }
                    path.extend(key.split('/'));
                }
                return forward(cluster, &store.bind, method, endpoint, &headers, body).await;
            }
            Route::Local { .. } if replica => {
                return Err(unavailable(anyhow::anyhow!("replica route changed")));
            }
            Route::Local { db: writer } => db = writer,
        }
    }
    if !write {
        db.read_only = true;
        let tx = db.begin().await.map_err(|e| unavailable(e.into()))?;
        if tx.receipt().revision <= min.unwrap_or(0) {
            return Err((
                StatusCode::SERVICE_UNAVAILABLE,
                "requested revision is not installed".into(),
            ));
        }
        return read_item(tx, &key, &method, &headers)
            .await
            .map_err(unavailable);
    }

    let kv = Kv::new(db, store.writer.clone());
    let mut write = kv.begin_write().await.map_err(|e| unavailable(e.into()))?;
    if method == Method::PUT {
        let now = write.now_ms;
        let expires = match headers.get("x-ttl") {
            None => 0,
            Some(value) => value
                .to_str()
                .ok()
                .and_then(|v| v.parse::<i64>().ok())
                .filter(|n| *n > 0)
                .and_then(|n| n.checked_mul(1000))
                .and_then(|ms| ms.checked_add(now))
                .ok_or_else(|| {
                    (
                        StatusCode::BAD_REQUEST,
                        "x-ttl must be a positive whole number of seconds".into(),
                    )
                })?,
        };
        write
            .set_until(&key, body.to_vec(), (expires != 0).then_some(expires))
            .await
            .map_err(|e| unavailable(e.into()))?;
    } else {
        write
            .remove(&key)
            .await
            .map_err(|e| unavailable(e.into()))?;
    }
    write.commit().await.map_err(|e| unavailable(e.into()))?;
    Ok(StatusCode::NO_CONTENT.into_response())
}

async fn read_item(
    tx: Transaction,
    key: &str,
    method: &Method,
    headers: &HeaderMap,
) -> anyhow::Result<Response> {
    let item = kv::read(&tx, key, method == Method::GET, kv::now_ms()?).await?;
    tx.finish_primary_read(false).await?;
    let Some(item) = item else {
        return Ok((StatusCode::NOT_FOUND, [(header::CACHE_CONTROL, "no-store")]).into_response());
    };
    let raw = headers
        .get(header::ACCEPT)
        .is_some_and(|v| v == "application/octet-stream");
    let content_type = if raw {
        "application/octet-stream"
    } else {
        "text/plain; charset=utf-8"
    };
    let mut response = (
        [
            (header::CONTENT_TYPE, content_type),
            (header::CACHE_CONTROL, "no-store"),
        ],
        item.value.unwrap_or_default(),
    )
        .into_response();
    response
        .headers_mut()
        .insert(header::CONTENT_LENGTH, item.length.into());
    if let Some(ttl) = item.ttl {
        response.headers_mut().insert("x-ttl", ttl.into());
    }
    Ok(response)
}
