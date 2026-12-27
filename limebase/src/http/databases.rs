//! HTTP mounts for a node serving several named databases.
use crate::Database;
use anyhow::{Result, ensure};
use axum::{Router, http::StatusCode, routing::get};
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

pub(super) fn with_readiness(router: Router, populated: bool) -> Router {
    let status = if populated {
        StatusCode::NO_CONTENT
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    router.route("/ready", get(move || async move { status }))
}
