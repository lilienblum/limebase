//! A declared database name identifies the same URL and storage namespace on every member.
use std::{collections::BTreeMap, str::FromStr, sync::Arc};

use anyhow::{Context, Result, ensure};
use axum::{Router, extract::State, http::StatusCode, routing::get};
use futures_util::{StreamExt, stream::FuturesUnordered};
use limebase::Database;
use object_store::path::Path;
use reqwest::Url;

use crate::cluster::{Cluster, Coordinator, MemberConfig, PeerTransport};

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

/// Declared histories and the store and prefix shared by their election.
pub struct ClusterDatabases {
    databases: BTreeMap<DatabaseName, Database>,
    coordination: Option<Database>,
}

impl ClusterDatabases {
    /// Use this handle's store and prefix for the cluster lease. A SQL history
    /// at this prefix is unnecessary. Supply the same location on every member,
    /// including replacement nodes. Each named handle keeps its own data prefix.
    pub fn new(coordination: Database, databases: BTreeMap<DatabaseName, Database>) -> Self {
        Self {
            databases,
            coordination: Some(coordination),
        }
    }
}

impl From<BTreeMap<DatabaseName, Database>> for ClusterDatabases {
    fn from(databases: BTreeMap<DatabaseName, Database>) -> Self {
        Self {
            databases,
            coordination: None,
        }
    }
}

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
    let ClusterDatabases {
        databases,
        coordination,
    } = databases.into();
    let (first_name, first_db) = databases
        .first_key_value()
        .context("declare at least one database")?;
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
    let (source, prefix) = match coordination.as_ref() {
        Some(db) => (db, db.storage_prefix().clone()),
        None => {
            // Each individual prefix must give the same answer, even when names
            // are removed from the deployment. A common ancestor of the current
            // set could move and split the election after a configuration change.
            fn parent(db: &Database) -> &str {
                db.storage_prefix()
                    .as_ref()
                    .rsplit_once('/')
                    .map_or("", |(parent, _)| parent)
            }
            let prefix = parent(first_db);
            ensure!(
                databases
                    .values()
                    .all(|db| parent(db) == prefix && db.shares_store_with(first_db)),
                "supply ClusterDatabases::new with a shared coordination location when using different stores or non-sibling prefixes"
            );
            (first_db, Path::parse(prefix)?)
        }
    };
    let coordinator = Coordinator::new(
        source,
        prefix,
        local_dir,
        MemberConfig {
            node: node_url.clone(),
            token: replication_token.to_owned(),
            transport,
        },
        Some(first_name.clone()),
    )?;
    let mut routes = coordinator.peer_router();
    let mut clusters = Vec::with_capacity(databases.len());
    for (name, db) in databases {
        let cluster = Cluster::attach(&coordinator, db, local_dir, Some(&name))?;
        routes = routes.nest(&name.mount_path(), cluster.router(client_token.to_owned())?);
        clusters.push(cluster);
    }
    let handle = clusters[0].clone();
    Ok((
        routes.route("/ready", get(pool_ready).with_state(Arc::new(clusters))),
        handle,
    ))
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
