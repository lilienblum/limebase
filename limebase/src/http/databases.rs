//! HTTP mounts for a node serving several named databases.
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::Arc,
};

use crate::{
    Database,
    cluster::{Cluster, Coordinator, DatabaseName, MemberConfig},
};
use anyhow::{Context, Result, ensure};
use axum::{Router, extract::State, http::StatusCode, routing::get};
use futures_util::{StreamExt, stream::FuturesUnordered};
use object_store::{local::LocalFileSystem, path::Path as ObjectPath};

pub(super) fn local_directory(
    store: &LocalFileSystem,
    prefix: &ObjectPath,
) -> object_store::Result<PathBuf> {
    // path_to_filesystem requires an object name. Its parent is the directory,
    // including when the database uses the store root.
    let mut directory = store.path_to_filesystem(&prefix.child("commits"))?;
    directory.pop();
    Ok(directory)
}

pub(super) fn check_named_prefixes(databases: &BTreeMap<DatabaseName, Database>) -> Result<()> {
    // A nested prefix could put another database's objects inside a commit log.
    let mut prefixes = Vec::new();
    let mut directories = Vec::new();
    for db in databases.values() {
        let store = Arc::as_ptr(&db.store).cast::<()>();
        prefixes.push((store, db.storage_prefix().parts().collect::<Vec<_>>()));
        if let Some(local) = &db.local_store {
            // Separate local store handles can name the same filesystem directory.
            directories.push(local_directory(local, db.storage_prefix())?);
        }
    }
    prefixes.sort_unstable();
    directories.sort_unstable();
    ensure!(
        prefixes
            .windows(2)
            .all(|pair| pair[0].0 != pair[1].0 || !pair[1].1.starts_with(&pair[0].1))
            && directories
                .windows(2)
                .all(|pair| !pair[1].starts_with(&pair[0])),
        "named database storage prefixes must not overlap"
    );
    Ok(())
}

/// Open all named databases, retaining a node handle for graceful departure.
pub(super) fn named_cluster_router(
    coordination: &Database,
    databases: BTreeMap<DatabaseName, Database>,
    local_dir: &Path,
    client_token: &str,
    config: MemberConfig,
) -> Result<(Router, Cluster)> {
    let peer_token = Arc::new(config.token.clone());
    let first_name = databases
        .keys()
        .next()
        .context("declare at least one database")?;
    let coordinator = Coordinator::new(
        coordination,
        coordination.storage_prefix().clone(),
        local_dir,
        config,
        Some(first_name.clone()),
    )?;
    let mut clusters = Vec::with_capacity(databases.len());
    let mut routes = Router::new();
    for (name, db) in databases {
        let cluster = Cluster::attach(&coordinator, db, local_dir, Some(&name))?;
        routes = routes.nest(&name.mount_path(), cluster.router(client_token.to_owned())?);
        clusters.push(cluster);
    }
    let handle = clusters
        .first()
        .expect("a named cluster has at least one database")
        .clone();
    routes = routes.merge(super::peers::control_routes(coordinator, peer_token, true));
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
