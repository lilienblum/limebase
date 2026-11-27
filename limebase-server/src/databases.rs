//! A declared database name identifies the same URL and storage namespace on every member.
use std::{collections::BTreeMap, str::FromStr, sync::Arc};

use anyhow::{Result, ensure};
use axum::{Router, extract::State, http::StatusCode, routing::get};
use futures_util::{StreamExt, stream::FuturesUnordered};
use limebase::Database;
use object_store::path::Path;
use reqwest::Url;

use crate::cluster::{Cluster, PeerTransport};

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct DatabaseName(String);

impl FromStr for DatabaseName {
    type Err = anyhow::Error;

    fn from_str(name: &str) -> Result<Self> {
        ensure!(
            !name.is_empty()
                && name.len() <= 255
                && name.bytes().all(|b| b.is_ascii_lowercase()
                    || b.is_ascii_digit()
                    || matches!(b, b'-' | b'_')),
            "database names must be 1–255 lowercase ASCII letters, digits, hyphens or underscores"
        );
        Ok(Self(name.to_owned()))
    }
}

impl DatabaseName {
    pub fn storage_prefix(&self, parent: &Path) -> Path {
        parent.child(self.0.as_str())
    }

    pub fn replica_directory(&self, root: &std::path::Path) -> std::path::PathBuf {
        root.join(&self.0)
    }

    /// The route to nest below the host application's mount.
    pub fn mount_path(&self) -> String {
        format!("/databases/{}", self.0)
    }

    /// The directly reachable address of this database on a particular member.
    pub fn member_url(&self, base: &Url) -> Result<Url> {
        let mut url = base.clone();
        url.path_segments_mut()
            .map_err(|_| anyhow::anyhow!("expected an HTTP(S) server base URL"))?
            .pop_if_empty()
            .extend(["databases", self.0.as_str(), ""]);
        Ok(url)
    }
}

/// Open one independent cluster per database below the member's base URL.
/// Nest the returned router at that base in the host application. Each handle
/// must use its own durable prefix, for example via `DatabaseName::storage_prefix`.
pub async fn cluster_router(
    databases: BTreeMap<DatabaseName, Database>,
    local_dir: &std::path::Path,
    node_url: &Url,
    peers: &[Url],
    client_token: &str,
    replication_token: &str,
) -> Result<Router> {
    cluster_router_with_transport(
        databases,
        local_dir,
        node_url,
        peers,
        client_token,
        replication_token,
        PeerTransport::from_builder(PeerTransport::direct_builder)?,
    )
    .await
}

/// Open all named databases with the same host-configured peer transport.
pub async fn cluster_router_with_transport(
    databases: BTreeMap<DatabaseName, Database>,
    local_dir: &std::path::Path,
    node_url: &Url,
    peers: &[Url],
    client_token: &str,
    replication_token: &str,
    transport: PeerTransport,
) -> Result<Router> {
    ensure!(!databases.is_empty(), "declare at least one database");
    // A nested prefix could put another database's objects inside a commit log.
    let mut prefixes: Vec<Vec<_>> = databases
        .values()
        .map(|db| db.storage_prefix().parts().collect())
        .collect();
    prefixes.sort_unstable();
    ensure!(
        prefixes
            .windows(2)
            .all(|pair| !pair[1].starts_with(&pair[0])),
        "named database storage prefixes must not overlap"
    );
    crate::cluster::validate_token(client_token)?;
    let mut routes = Router::new();
    let mut clusters = Vec::with_capacity(databases.len());
    for (name, db) in databases {
        let cluster = Cluster::open_with_transport(
            db,
            // Object stores can distinguish prefixes that a local filesystem aliases.
            name.replica_directory(local_dir),
            name.member_url(node_url)?,
            peers
                .iter()
                .map(|url| name.member_url(url))
                .collect::<Result<_>>()?,
            replication_token.to_owned(),
            transport.clone(),
        )
        .await?;
        routes = routes.nest(&name.mount_path(), cluster.router(client_token.to_owned())?);
        clusters.push(cluster);
    }
    Ok(routes.route("/ready", get(pool_ready).with_state(Arc::new(clusters))))
}

async fn pool_ready(State(clusters): State<Arc<Vec<Cluster>>>) -> StatusCode {
    // Keep healthy databases reachable when another database is unavailable.
    let mut probes: FuturesUnordered<_> = clusters.iter().map(Cluster::can_serve_sql).collect();
    while let Some(ready) = probes.next().await {
        if ready {
            return StatusCode::NO_CONTENT;
        }
    }
    StatusCode::SERVICE_UNAVAILABLE
}
