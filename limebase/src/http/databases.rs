//! HTTP mounts for a node serving several named databases.
use std::sync::Arc;

use crate::{Database, cluster::Cluster};
use anyhow::{Result, ensure};
use axum::{Router, extract::State, http::StatusCode, routing::get};
use futures_util::{StreamExt, stream::FuturesUnordered};
pub(super) fn check_named_prefixes<'a>(
    databases: impl Iterator<Item = &'a Database>,
) -> Result<()> {
    // A nested prefix could put another database's objects inside a commit log.
    let mut prefixes = Vec::new();
    let mut directories = Vec::new();
    for db in databases {
        let store = db.store_identity();
        prefixes.push((store, db.storage_prefix().parts().collect::<Vec<_>>()));
        if let Some(path) = db.local_history_path()? {
            // Separate local store handles can name the same filesystem directory.
            directories.push(path);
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

pub(super) fn with_readiness(router: Router, members: Vec<Cluster>, populated: bool) -> Router {
    if members.is_empty() {
        let status = if populated {
            StatusCode::NO_CONTENT
        } else {
            StatusCode::SERVICE_UNAVAILABLE
        };
        router.route("/ready", get(move || async move { status }))
    } else {
        router.route("/ready", get(pool_ready).with_state(Arc::new(members)))
    }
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
