//! Manual disk-loss recovery uses a stopped replica and the verified archive.
use super::{Cluster, DatabaseName, archive, check_storage_paths, databases::physical_path, fixed};
use crate::{Database, Receipt};
use anyhow::{Context, Result, ensure};
use futures_util::TryStreamExt;
use std::{fs, path::Path};

impl Cluster {
    /// Restore a fresh disk for an explicitly fenced replacement at a new address.
    /// The operator must first ensure the original writer cannot run or back up.
    pub async fn recover_from_archive(
        archive: &Database,
        name: Option<&DatabaseName>,
        writer_root: &Path,
        mut node_url: Option<reqwest::Url>,
    ) -> Result<Option<Receipt>> {
        if let Some(url) = node_url.as_mut() {
            super::transport::normalize(url)?;
        }
        check_storage_paths(writer_root, [(name, archive)])?;
        let target = name.map_or_else(
            || writer_root.to_owned(),
            |n| n.replica_directory(writer_root),
        );
        ensure!(
            !target.try_exists()?,
            "recovery requires a new writer directory"
        );
        let staging = stage(&target)?;
        let (_lock, writer) = fixed::open_disk(staging.path(), archive, name, true)?;
        archive::restore_fenced_writer(
            &writer,
            archive,
            name.map(DatabaseName::as_str),
            Some(node_url.as_ref().map_or("standalone", reqwest::Url::as_str)),
            None,
        )
        .await?;
        let tip = writer.committed_head().await?;
        install(&staging, &target)?;
        Ok(tip)
    }

    /// Recover a fresh writer disk after the operator has fenced the previous writer.
    /// The source replica must be stopped. A complete reconstruction becomes visible
    /// in the destination only after both histories and the SQL snapshot verify.
    pub async fn recover_from_replica(
        archive: &Database,
        name: Option<&DatabaseName>,
        replica_root: &Path,
        writer_root: &Path,
    ) -> Result<Option<Receipt>> {
        Self::recover_from_replica_at(archive, name, replica_root, writer_root, None).await
    }

    /// Recover a stopped replica and archive into a new writer disk. Supply the
    /// new base URL when the replacement uses a different advertised address.
    pub async fn recover_from_replica_at(
        archive: &Database,
        name: Option<&DatabaseName>,
        replica_root: &Path,
        writer_root: &Path,
        mut node_url: Option<reqwest::Url>,
    ) -> Result<Option<Receipt>> {
        if let Some(url) = node_url.as_mut() {
            super::transport::normalize(url)?;
        }
        for root in [replica_root, writer_root] {
            check_storage_paths(root, [(name, archive)])?;
        }
        let directory =
            |root: &Path| name.map_or_else(|| root.to_owned(), |name| name.replica_directory(root));
        let source = directory(replica_root);
        let target = directory(writer_root);
        ensure!(
            !target.try_exists()?,
            "recovery requires a new writer directory"
        );
        ensure!(
            !physical_path(&target)?.starts_with(physical_path(&source)?),
            "recovery destination is inside the replica directory"
        );
        ensure!(
            source.join(fixed::ROLE_FILE).is_file(),
            "missing fixed replica identity"
        );
        let (_source_lock, replica) = fixed::open_disk(&source, archive, name, false)?;
        match replica
            .store
            .head(&replica.prefix.child("fixed-replica-conflict"))
            .await
        {
            Ok(_) => anyhow::bail!(
                "replica has a known conflicting history; reconcile it before recovery"
            ),
            Err(object_store::Error::NotFound { .. }) => (),
            Err(error) => return Err(error.into()),
        }
        let origin = archive::fixed_archive_id(&replica, name.map(DatabaseName::as_str))
            .await?
            .context("replica has no verified archive identity")?;
        archive
            .verify_archive_storage(origin)
            .await
            .context("replica and recovery archive must belong to the same deployment")?;
        let staging = stage(&target)?;
        let (_target_lock, writer) = fixed::open_disk(staging.path(), archive, name, true)?;
        let mut previous = None;
        while let Some(next) = archive::copy_next(&replica, &writer, previous.as_ref(), 0).await? {
            previous = Some(next);
        }
        let revision = previous.as_ref().map_or(0, |r| r.receipt.revision);
        // A missing middle group must never turn a longer replica into a shorter restore.
        let prefix = replica.prefix.child("commits");
        let mut objects = replica.store.list(Some(&prefix));
        while let Some(object) = objects.try_next().await? {
            let start: u64 = object
                .location
                .filename()
                .context("invalid replica slot name")?
                .parse()?;
            ensure!(
                start > 0 && start <= revision,
                "replica history has a gap after revision {revision}"
            );
        }
        archive::restore_fenced_writer(
            &writer,
            archive,
            name.map(DatabaseName::as_str),
            node_url.as_ref().map(reqwest::Url::as_str),
            Some(origin),
        )
        .await?;
        let (_, history) = writer.scan_history(&writer.read_cache).await?;
        let tip = history.last().map(|record| record.receipt);
        // Both paths reside on the same volume. Failed or interrupted verification
        // leaves the destination absent and the replica available for another run.
        install(&staging, &target)?;
        Ok(tip)
    }
}

fn parent(target: &Path) -> &Path {
    target
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
}

fn stage(target: &Path) -> Result<tempfile::TempDir> {
    crate::open_local_store(parent(target))?;
    Ok(tempfile::Builder::new()
        .prefix(".limebase-recover-")
        .tempdir_in(parent(target))?)
}

fn install(staging: &tempfile::TempDir, target: &Path) -> Result<()> {
    fs::rename(staging.path(), target)?;
    crate::local_publication::open_directory(parent(target))?.sync_all()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[tokio::test]
    async fn recovery_checks_overlapping_disks_before_creating_directories() -> Result<()> {
        let root = tempfile::tempdir()?;
        let storage = root.path().join("bucket");
        let db = Database::new_local(
            Arc::new(crate::open_local_store(&storage)?),
            "archive".into(),
            [37; 32],
        );
        let source = root.path().join("replica");
        let inside = storage.join("archive/commits/uncreated/target");
        for (replica, writer) in [(&source, &inside), (&inside, &source)] {
            let error = Cluster::recover_from_replica(&db, None, replica, writer)
                .await
                .unwrap_err();
            assert!(
                error.to_string().contains("overlaps shared storage"),
                "{error}"
            );
        }
        assert!(!storage.join("archive").exists());
        let unresolved = root.path().join("new/../bucket/archive/commits/target");
        assert!(
            Cluster::recover_from_replica(&db, None, &source, &unresolved)
                .await
                .is_err()
        );
        assert!(!root.path().join("new").exists());
        let inside = source.join("new/target");
        let error = Cluster::recover_from_replica(&db, None, &source, &inside)
            .await
            .unwrap_err();
        assert!(
            error.to_string().contains("inside the replica directory"),
            "{error}"
        );
        assert!(!source.exists());
        Ok(())
    }
}
