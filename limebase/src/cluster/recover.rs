//! Offline recovery of an explicitly fenced primary. Only an authenticated,
//! installed replica position or an immutable confirmed archive can seed a writer.
use super::{Cluster, DatabaseName, check_storage_paths, databases::physical_path, fixed};
use crate::{
    Database, Receipt,
    native_archive::{NativeArchive, install_directory},
};
use anyhow::{Context, Result, ensure};
use std::{fs, path::Path};

impl Cluster {
    /// Open a stopped primary for local SQL or file export. Configured nodes must
    /// present the same role, namespace and activated native source as when served.
    #[cfg(feature = "http")]
    pub async fn open_offline_primary(
        binding: &Database,
        name: Option<&DatabaseName>,
        directory: &Path,
    ) -> Result<Database> {
        if !DatabaseName::retained(directory)? {
            return Ok(Database::open_native_node(directory, binding.key).await?);
        }
        let (_lock, metadata) = fixed::open_disk(directory, binding, name, true)?;
        let source = super::archive::fixed_archive_id(&metadata, name.map(DatabaseName::as_str))
            .await?
            .context("primary activation incomplete; restart with its archive settings")?;
        ensure!(
            directory.join("data/main.db").is_file(),
            "activated writer is missing its native database"
        );
        let mut db = Database::open_native_local(directory.join("data"), binding.key).await?;
        ensure!(
            db.native_source_id()? == source,
            "writer disk differs from its activated native source"
        );
        db.fixed_disk_lock.clone_from(&metadata.fixed_disk_lock);
        Ok(db)
    }

    /// Import a stock SQLite file into an empty native primary and confirm it
    /// in the archive while holding the configured writer lock.
    pub async fn import_sqlite_archive(
        archive: &Database,
        name: Option<&DatabaseName>,
        root: &Path,
        source: &Path,
    ) -> Result<Receipt> {
        check_storage_paths(root, [(name, archive)])?;
        let directory = name.map_or_else(|| root.to_owned(), |n| n.replica_directory(root));
        let (_lock, metadata) = fixed::open_disk(&directory, archive, name, true)?;
        let bound =
            super::archive::fixed_archive_id(&metadata, name.map(DatabaseName::as_str)).await?;
        ensure!(
            bound.is_none(),
            "import requires an empty destination database"
        );
        let data = directory.join("data");
        ensure!(
            !data.try_exists()?,
            "import requires an empty destination database"
        );
        let db = Database::open_native_local(&data, archive.key).await?;
        let receipt = match db.import_sqlite_file(source).await {
            Ok(receipt) => receipt,
            Err(error) => {
                drop(db);
                let _ = fs::remove_dir_all(&data);
                return Err(error.into());
            }
        };
        fixed::activate_primary(&metadata, archive, &db, name).await?;
        Ok(receipt)
    }

    /// Restore a native snapshot directory into an empty native primary and
    /// confirm it in the archive while holding the configured writer lock.
    pub async fn import_native_snapshot(
        archive: &Database,
        name: Option<&DatabaseName>,
        root: &Path,
        snapshot: &Path,
    ) -> Result<Receipt> {
        check_storage_paths(root, [(name, archive)])?;
        let directory = name.map_or_else(|| root.to_owned(), |n| n.replica_directory(root));
        let (_lock, metadata) = fixed::open_disk(&directory, archive, name, true)?;
        let bound =
            super::archive::fixed_archive_id(&metadata, name.map(DatabaseName::as_str)).await?;
        ensure!(
            bound.is_none(),
            "import requires an empty destination database"
        );
        let data = directory.join("data");
        ensure!(
            !data.try_exists()?,
            "import requires an empty destination database"
        );
        fs::create_dir(&data)?;
        if let Err(error) = Database::copy_native_snapshot(snapshot, &data) {
            let _ = fs::remove_dir_all(&data);
            return Err(error.into());
        }
        let db = match Database::open_native_local(&data, archive.key).await {
            Ok(db) => db,
            Err(error) => {
                let _ = fs::remove_dir_all(&data);
                return Err(error.into());
            }
        };
        fixed::activate_primary(&metadata, archive, &db, name).await?;
        db.committed_head()
            .await?
            .context("native snapshot has no committed revision")
    }

    /// Restore the latest confirmed archive to an absent writer directory after fencing the old writer.
    pub async fn recover_from_archive(
        archive: &Database,
        name: Option<&DatabaseName>,
        writer_root: &Path,
    ) -> Result<Option<Receipt>> {
        Self::recover_native(archive, name, None, writer_root, true).await
    }

    /// Restore from a stopped replica. With the archive reachable, the longer
    /// verified history must contain the shorter one's exact receipt.
    pub async fn recover_from_replica(
        archive: &Database,
        name: Option<&DatabaseName>,
        replica_root: &Path,
        writer_root: &Path,
    ) -> Result<Option<Receipt>> {
        Self::recover_native(archive, name, Some(replica_root), writer_root, true).await
    }

    /// Restore a stopped replica without contacting the archive. The caller
    /// accepts that a more recent archive position could exist.
    pub async fn recover_from_replica_offline(
        key: [u8; 32],
        namespace: object_store::path::Path,
        name: Option<&DatabaseName>,
        replica_root: &Path,
        writer_root: &Path,
    ) -> Result<Option<Receipt>> {
        let binding = Database::new(
            std::sync::Arc::new(object_store::memory::InMemory::new()),
            namespace,
            key,
        );
        Self::recover_native(&binding, name, Some(replica_root), writer_root, false).await
    }

    async fn recover_native(
        archive: &Database,
        name: Option<&DatabaseName>,
        replica_root: Option<&Path>,
        writer_root: &Path,
        check_archive: bool,
    ) -> Result<Option<Receipt>> {
        check_storage_paths(writer_root, [(name, archive)])?;
        let directory =
            |root: &Path| name.map_or_else(|| root.to_owned(), |n| n.replica_directory(root));
        let target = directory(writer_root);
        ensure!(
            fs::symlink_metadata(&target).is_err_and(|e| e.kind() == std::io::ErrorKind::NotFound),
            "recovery requires a new writer directory"
        );
        let parent = target
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let source = replica_root.map(directory);
        if let Some(source) = &source {
            check_storage_paths(replica_root.expect("source root"), [(name, archive)])?;
            ensure!(
                !physical_path(&target)?.starts_with(physical_path(source)?),
                "recovery destination is inside the replica directory"
            );
            ensure!(
                source.join(fixed::ROLE_FILE).is_file(),
                "missing fixed replica identity"
            );
        }
        crate::open_local_store(parent)?;
        let staging = tempfile::Builder::new()
            .prefix(".limebase-recover-")
            .tempdir_in(parent)?;
        let (lock, metadata) = fixed::open_disk(staging.path(), archive, name, true)?;
        let data = staging.path().join("data");
        let restored = if let Some(source) = source {
            let (_lock, metadata) = fixed::open_disk(&source, archive, name, false)?;
            ensure!(
                source.join("data").is_dir(),
                "replica has no installed data directory"
            );
            let replica = archive.open_archive_replica(source.join("data")).await?;
            let local = replica.restore_native_local(&data).await?;
            let owner = local.native_source_id()?;
            ensure!(
                super::archive::fixed_archive_id(&metadata, name.map(DatabaseName::as_str)).await?
                    == Some(owner),
                "replica disk and installed native source differ"
            );
            let local_tip = local.committed_head().await?;
            if check_archive {
                ensure!(
                    archive.read_owner().await? == Some(owner),
                    "replica and archive belong to different sources"
                );
                let confirmed = NativeArchive::new(archive, owner)
                    .tip()
                    .await?
                    .context("archive has no confirmed checkpoint")?
                    .receipt();
                if confirmed.map_or(0, |r| r.revision) > local_tip.map_or(0, |r| r.revision) {
                    let newer = staging.path().join("archived");
                    let archived = archive.restore_native_local(&newer).await?;
                    ensure_contains(&archived, local_tip).await?;
                    drop(local);
                    drop(archived);
                    // Both paths are private to this attempt. The target becomes
                    // visible only after the chosen generation and its role are durable.
                    fs::remove_dir_all(&data)?;
                    fs::rename(newer, &data)?;
                    Database::open_native_local(&data, archive.key).await?
                } else {
                    ensure_contains(&local, confirmed).await?;
                    local
                }
            } else {
                local
            }
        } else {
            archive.restore_native_local(&data).await?
        };
        let owner = restored.native_source_id()?;
        let position = restored.committed_head().await?;
        drop(restored);
        fixed::activate_restored(&metadata, name, owner).await?;
        drop(metadata);
        drop(lock);
        crate::local_publication::open_directory(staging.path())?.sync_all()?;
        install_directory(staging.path(), &target)?;
        crate::local_publication::open_directory(parent)?.sync_all()?;
        Ok(position)
    }
}

async fn ensure_contains(db: &Database, receipt: Option<Receipt>) -> Result<()> {
    if let Some(receipt) = receipt {
        ensure!(
            db.receipt_at(receipt.revision).await? == Some(receipt),
            "replica and archive have conflicting commit histories at revision {}",
            receipt.revision
        );
    }
    Ok(())
}
