//! Manual disk-loss recovery uses a stopped replica and the verified archive.
use super::{Cluster, DatabaseName, archive, fixed};
use crate::{Database, Receipt};
use anyhow::{Context, Result, ensure};
use futures_util::TryStreamExt;
use std::{fs, path::Path};

impl Cluster {
    /// Recover a fresh writer disk after the operator has fenced the previous writer.
    /// The source replica must be stopped. A complete reconstruction becomes visible
    /// in the destination only after both histories and the SQL snapshot verify.
    pub async fn recover_from_replica(
        archive: &Database,
        name: Option<&DatabaseName>,
        replica_root: &Path,
        writer_root: &Path,
    ) -> Result<Option<Receipt>> {
        let directory =
            |root: &Path| name.map_or_else(|| root.to_owned(), |name| name.replica_directory(root));
        let source = directory(replica_root);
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
        let target = directory(writer_root);
        ensure!(
            !target.try_exists()?,
            "recovery requires a new writer directory"
        );
        let parent = target
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        crate::open_local_store(parent)?;
        ensure!(
            !parent.canonicalize()?.starts_with(source.canonicalize()?),
            "recovery destination is inside the replica directory"
        );
        let staging = tempfile::Builder::new()
            .prefix(".limebase-recover-")
            .tempdir_in(parent)?;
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
        archive::prepare_fixed(&writer, archive, name.map(DatabaseName::as_str)).await?;
        let (_, history) = writer.scan_history(&writer.read_cache).await?;
        let tip = history.last().map(|record| record.receipt);
        // Both paths reside on the same volume. Failed or interrupted verification
        // leaves the destination absent and the replica available for another run.
        fs::rename(staging.path(), &target)?;
        crate::local_publication::open_directory(parent)?.sync_all()?;
        Ok(tip)
    }
}
