//! Manual disk-loss recovery uses a stopped replica and the verified archive.
use super::{Cluster, DatabaseName, archive, check_storage_paths, databases::physical_path, fixed};
use crate::{Database, Receipt};
use anyhow::{Context, Result, ensure};
use futures_util::TryStreamExt;
use std::{
    fs, io,
    path::{Path, PathBuf},
    sync::Arc,
};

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
        let id = archive
            .read_owner()
            .await?
            .context("missing backup storage owner")?;
        let selection = if node_url.is_some() {
            Some(super::discovery::RecoverySelection::start(archive, name, id).await?)
        } else {
            None
        };
        let images = Arc::new(RecoveryImages::open(
            &target,
            archive,
            id,
            name,
            staging.path(),
        )?);
        let (_lock, mut writer) = fixed::open_disk(staging.path(), archive, name, true)?;
        writer.recovery_image_dir = Some(images.clone());
        archive::restore_fenced_writer(
            &writer,
            archive,
            name.map(DatabaseName::as_str),
            node_url.as_ref().map_or("standalone", reqwest::Url::as_str),
            Some(id),
        )
        .await?;
        let tip = writer.committed_head().await?;
        if let Some((selection, url)) = selection.zip(node_url) {
            selection
                .select(staging.path(), archive, name, id, url)
                .await?;
        }
        install(&staging, &target)?;
        images.clean();
        Ok(tip)
    }

    /// Recover a fresh writer disk after fencing the previous writer and stopping the
    /// source replica. Supply the replacement's advertised URL, or None for a standalone
    /// writer. The destination appears after both histories and the SQL snapshot verify.
    pub async fn recover_from_replica(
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
        let id = origin;
        let selection = if node_url.is_some() {
            Some(super::discovery::RecoverySelection::start(archive, name, id).await?)
        } else {
            None
        };
        let staging = stage(&target)?;
        let (_target_lock, writer) = fixed::open_disk(staging.path(), archive, name, true)?;
        writer.claim_direct_storage().await?;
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
            node_url.as_ref().map_or("standalone", reqwest::Url::as_str),
            Some(origin),
        )
        .await?;
        let (_, history) = writer.scan_history(&writer.read_cache).await?;
        let tip = history.last().map(|record| record.receipt);
        // Both paths reside on the same volume. Failed or interrupted verification
        // leaves the destination absent and the replica available for another run.
        if let Some((selection, url)) = selection.zip(node_url) {
            selection
                .select(staging.path(), archive, name, id, url)
                .await?;
        }
        install(&staging, &target)?;
        Ok(tip)
    }
}

/// Only untrusted checkpoint bytes can outlive a manual restore attempt.
/// Every run builds its journal and writer identity in a new staging directory.
pub(crate) struct RecoveryImages {
    path: PathBuf,
    _lock: fs::File,
}

impl std::ops::Deref for RecoveryImages {
    type Target = Path;

    fn deref(&self) -> &Path {
        &self.path
    }
}

impl RecoveryImages {
    fn path(
        target: &Path,
        archive: &Database,
        id: uuid::Uuid,
        name: Option<&DatabaseName>,
    ) -> Result<PathBuf> {
        let dest = target
            .file_name()
            .context("recovery target has no file name")?;
        let mut scope = id.as_bytes().to_vec();
        scope.extend(name.map_or("", DatabaseName::as_str).as_bytes());
        scope.push(0);
        scope.extend(dest.as_encoded_bytes());
        let tag = crate::archive_reader::signature(archive, b"manual-restore-images", &scope);
        Ok(parent(target).join(format!(".limebase-restore-images-{}", hex::encode(tag))))
    }

    fn open(
        target: &Path,
        archive: &Database,
        id: uuid::Uuid,
        name: Option<&DatabaseName>,
        _staging: &Path,
    ) -> Result<Self> {
        let path = Self::path(target, archive, id, name)?;
        check_storage_paths(&path, [(None, archive)])?;
        let mut builder = fs::DirBuilder::new();
        #[cfg(unix)]
        std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
        match builder.create(&path) {
            Ok(()) => (),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => (),
            Err(error) => return Err(error.into()),
        }
        let metadata = fs::symlink_metadata(&path)?;
        ensure!(metadata.is_dir(), "invalid recovery image directory");
        #[cfg(windows)]
        {
            use std::os::windows::fs::MetadataExt;
            const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x400;
            ensure!(
                metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT == 0,
                "recovery image directory is a reparse point"
            );
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            ensure!(
                metadata.mode() & 0o077 == 0 && metadata.uid() == fs::metadata(_staging)?.uid(),
                "recovery image directory must be private to its owner"
            );
        }
        let lock_path = path.join("lock");
        let lock = match fs::File::create_new(&lock_path) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                ensure!(
                    fs::symlink_metadata(&lock_path)?.is_file(),
                    "invalid recovery image lock"
                );
                let mut options = fs::OpenOptions::new();
                #[cfg(unix)]
                {
                    use std::os::unix::fs::OpenOptionsExt;
                    options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
                }
                let file = options.read(true).open(&lock_path)?;
                ensure!(file.metadata()?.is_file(), "invalid recovery image lock");
                file
            }
            Err(error) => return Err(error.into()),
        };
        lock.try_lock()
            .context("another recovery is using the checkpoint bytes")?;
        ensure!(
            !target.try_exists()?,
            "recovery requires a new writer directory"
        );
        Ok(Self { path, _lock: lock })
    }

    fn clean(&self) {
        // The writer is already installed. Remove only our lock and an empty
        // directory; unexpected files do not belong to this operation.
        let _ = fs::remove_file(self.path.join("lock"));
        let _ = fs::remove_dir(&self.path);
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

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn manual_archive_recovery_retries_a_verified_partial_image_with_a_fresh_journal()
    -> Result<()> {
        let root = tempfile::tempdir()?;
        let store = Arc::new(object_store::memory::InMemory::new());
        let archive = Database::new(store, "catalog".into(), [27; 32]).with_paged_checkpoints();
        let primary = Cluster::open_configured(
            archive.clone(),
            super::super::ClusterConfig::single_node(root.path().join("original"))?,
        )?;
        primary
            .0
            .state
            .prepared
            .subscribe()
            .wait_for(|ready| *ready)
            .await?;
        let writer = primary.0.state.writer_db().context("writer ready")?;
        let tip = writer
            .execute(
                "CREATE TABLE ledger AS SELECT 42 AS id, zeroblob(9000000) AS body",
                (),
            )
            .await?;
        assert_eq!(primary.backup().await?.archived_revision, tip.revision);
        drop(writer);
        drop(primary);

        let record = archive.confirmed_snapshot_tip().await?.unwrap();
        assert_eq!(record.receipt, tip);
        let block =
            crate::checkpoint_blocks::RANGES_PER_BLOCK * crate::patch::CHECKPOINT_RANGE as usize;
        assert!(record.is_checkpoint() && record.ranges.as_ref().unwrap().blocks.len() >= 64);
        let key = record.path(&archive.prefix);
        let original = archive.store.get(&key).await?.bytes().await?;
        let mut damaged = original.to_vec();
        damaged[block] ^= 1;
        archive.store.put(&key, damaged.into()).await?;

        let target = root.path().join("replacement");
        let id = archive.read_owner().await?.unwrap();
        let scratch = RecoveryImages::path(&target, &archive, id, None)?;
        let error = Cluster::recover_from_archive(&archive, None, &target, None)
            .await
            .unwrap_err();
        assert!(
            error.to_string().contains("checkpoint block differs"),
            "{error:#}"
        );
        assert!(!target.exists());
        let partial = scratch.join(format!("{}.restore#0", tip.id));
        assert_eq!(fs::metadata(&partial)?.len(), block as u64);

        // Even a second copy of an existing journal underneath scratch is
        // never opened as a database or adopted into the replacement.
        let unrelated = scratch.join("data");
        fs::create_dir(&unrelated)?;
        fs::write(unrelated.join("unrelated"), b"old journal")?;
        let mut damaged = original.to_vec();
        damaged[0] ^= 1;
        archive.store.put(&key, damaged.into()).await?;
        // Full re-download would fail the first block. Only a verified ranged
        // restart can recover this exact SQL database from the healthy suffix.
        assert_eq!(
            Cluster::recover_from_archive(&archive, None, &target, None).await?,
            Some(tip)
        );
        assert!(!target.join("data/unrelated").exists());
        assert!(unrelated.join("unrelated").exists());
        assert!(!partial.exists());
        let (_lock, restored) = fixed::open_disk(&target, &archive, None, true)?;
        assert_eq!(restored.committed_head().await?, Some(tip));
        let tx = restored.begin().await?;
        let mut rows = tx
            .query(
                "SELECT id, length(body), hex(substr(body,-1)) FROM ledger",
                (),
            )
            .await?;
        let row = rows.next().await?.unwrap();
        assert_eq!(
            (
                row.get::<i64>(0)?,
                row.get::<i64>(1)?,
                row.get::<String>(2)?
            ),
            (42, 9000000, "00".into())
        );
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn image_scratch_rejects_symlinks_and_excludes_concurrent_attempts() -> Result<()> {
        let root = tempfile::tempdir()?;
        let archive = Database::new(
            Arc::new(object_store::memory::InMemory::new()),
            "shop".into(),
            [12; 32],
        );
        let id = uuid::Uuid::new_v4();
        let target = root.path().join("db");
        let scratch = RecoveryImages::path(&target, &archive, id, None)?;
        assert_ne!(
            scratch,
            RecoveryImages::path(&target, &archive, uuid::Uuid::new_v4(), None)?
        );
        assert_ne!(
            scratch,
            RecoveryImages::path(&root.path().join("second-db"), &archive, id, None)?
        );
        let other = root.path().join("outside");
        fs::create_dir(&other)?;
        std::os::unix::fs::symlink(&other, &scratch)?;
        assert!(RecoveryImages::open(&target, &archive, id, None, root.path()).is_err());
        assert!(!other.join("lock").exists());
        fs::remove_file(&scratch)?;
        let guard = RecoveryImages::open(&target, &archive, id, None, root.path())?;
        assert!(RecoveryImages::open(&target, &archive, id, None, root.path()).is_err());
        drop(guard);
        fs::remove_file(scratch.join("lock"))?;
        let outside_file = other.join("file");
        fs::write(&outside_file, b"intact")?;
        std::os::unix::fs::symlink(&outside_file, scratch.join("lock"))?;
        assert!(RecoveryImages::open(&target, &archive, id, None, root.path()).is_err());
        assert_eq!(fs::read(outside_file)?, b"intact");
        Ok(())
    }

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
            let error = Cluster::recover_from_replica(&db, None, replica, writer, None)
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
            Cluster::recover_from_replica(&db, None, &source, &unresolved, None)
                .await
                .is_err()
        );
        assert!(!root.path().join("new").exists());
        let inside = source.join("new/target");
        let error = Cluster::recover_from_replica(&db, None, &source, &inside, None)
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
