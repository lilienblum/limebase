//! HTTP mounts for a node serving several named databases.
use anyhow::Result;
use axum::{Router, extract::State, http::StatusCode, routing::get};
use futures_util::{StreamExt, stream::FuturesUnordered};
use reqwest::Url;
use std::sync::Arc;

use crate::cluster::{Cluster, PeerTransport};
pub use crate::cluster::{ClusterDatabases, DatabaseName};

/// Open one cluster serving all declared databases below the member's base URL.
/// Pass a map of sibling database prefixes on the same store to place the
/// lease at their parent. For custom layouts, pass an explicit [`ClusterDatabases`].
pub async fn cluster_router(
    databases: impl Into<ClusterDatabases>,
    local_dir: &std::path::Path,
    node_url: &Url,
    client_token: &str,
    replication_token: &str,
) -> Result<Router> {
    cluster_router_with_transport(
        databases,
        local_dir,
        node_url,
        client_token,
        replication_token,
        PeerTransport::from_builder(PeerTransport::direct_builder)?,
    )
    .await
}

/// Open all named databases with the same host-configured peer transport.
pub async fn cluster_router_with_transport(
    databases: impl Into<ClusterDatabases>,
    local_dir: &std::path::Path,
    node_url: &Url,
    client_token: &str,
    replication_token: &str,
    transport: PeerTransport,
) -> Result<Router> {
    Ok(cluster_router_with_handle(
        databases,
        local_dir,
        node_url,
        client_token,
        replication_token,
        transport,
    )
    .await?
    .0)
}

/// Open all named databases, retaining a node handle for graceful departure.
pub async fn cluster_router_with_handle(
    databases: impl Into<ClusterDatabases>,
    local_dir: &std::path::Path,
    node_url: &Url,
    client_token: &str,
    replication_token: &str,
    transport: PeerTransport,
) -> Result<(Router, Cluster)> {
    crate::cluster::validate_token(client_token)?;
    let databases = databases
        .into()
        .open(local_dir, node_url, replication_token, transport)?;
    let mut clusters = Vec::with_capacity(databases.len());
    let mut routes = Router::new();
    let peer_token = Arc::new(replication_token.to_owned());
    for (name, cluster) in databases {
        routes = routes.nest(&name.mount_path(), cluster.router(client_token.to_owned())?);
        clusters.push(cluster);
    }
    let handle = clusters
        .first()
        .expect("a named cluster has at least one database")
        .clone();
    routes = routes.merge(super::peers::control_routes(
        handle.coordinator().clone(),
        peer_token,
        true,
    ));
    Ok((
        routes.route("/ready", get(pool_ready).with_state(Arc::new(clusters))),
        handle,
    ))
}

async fn pool_ready(State(clusters): State<Arc<Vec<Cluster>>>) -> StatusCode {
    // Keep healthy databases reachable when another database is unavailable.
    let mut probes: FuturesUnordered<_> = clusters
        .iter()
        .map(|cluster| cluster.can_serve_sql())
        .collect();
    while let Some(ready) = probes.next().await {
        if ready {
            return StatusCode::NO_CONTENT;
        }
    }
    StatusCode::SERVICE_UNAVAILABLE
}
