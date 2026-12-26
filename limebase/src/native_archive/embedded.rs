//! Embedded native archive ownership and atomic installation.
use super::{Database, NativeArchive, NativeTip, Receipt};
use anyhow::{Context, Result, ensure};
use hmac::{Hmac, KeyInit, Mac};
use sha2::Sha256;
use std::{
    fs::{self, File},
    io::{self, Read, Write},
    path::{Path, PathBuf},
};
use uuid::Uuid;

#[derive(Clone, Copy, PartialEq, Eq)]
enum BackupKind {
    Stream,
    Full,
    FullIfChanged,
}

const SCRATCH_DIRECTORY: &str = ".limebase-native-backup";
const SOURCE_FILE: &str = ".limebase-native-source";
const SOURCE_DOMAIN: &[u8] = b"limebase/native-source/v1\0";

fn source_mac(key: &[u8; 32], id: Uuid) -> Hmac<Sha256> {
    let mut mac = Hmac::<Sha256>::new_from_slice(key).expect("32-byte database key");
    mac.update(SOURCE_DOMAIN);
    mac.update(id.as_bytes());
    mac
}

fn load_source(dir: &Path, key: &[u8; 32]) -> Result<Option<Uuid>> {
    let mut file = match File::open(dir.join(SOURCE_FILE)) {
        Ok(file) => file,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(err.into()),
    };
    ensure!(
        file.metadata()?.len() == 48,
        "invalid native source marker length"
    );
    let mut wire = [0; 48];
    file.read_exact(&mut wire)?;
    let source = Uuid::from_slice(&wire[..16])?;
    ensure!(
        source.get_version_num() == 4,
        "invalid native source identity"
    );
    source_mac(key, source)
        .verify_slice(&wire[16..])
        .context("invalid native source signature")?;
    // An initializer may have completed its rename but not the directory barrier.
    sync_directory(dir)?;
    Ok(Some(source))
}

pub(super) fn scratch_directory(dir: &Path) -> Result<std::path::PathBuf> {
    let path = dir.join(SCRATCH_DIRECTORY);
    match fs::create_dir(&path) {
        Ok(()) => {}
        Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {
            ensure!(
                fs::symlink_metadata(&path)?.is_dir(),
                "invalid native backup staging directory"
            );
        }
        Err(err) => return Err(err.into()),
    }
    Ok(path)
}

fn bind_source(dir: &Path, key: &[u8; 32], proposed: Uuid) -> Result<Uuid> {
    if let Some(id) = load_source(dir, key)? {
        return Ok(id);
    }
    let mut file = tempfile::NamedTempFile::new_in(scratch_directory(dir)?)?;
    file.write_all(proposed.as_bytes())?;
    file.write_all(&source_mac(key, proposed).finalize().into_bytes())?;
    file.as_file().sync_all()?;
    match file.persist_noclobber(dir.join(SOURCE_FILE)) {
        Ok(_) => {
            sync_directory(dir)?;
            Ok(proposed)
        }
        Err(err) if err.error.kind() == io::ErrorKind::AlreadyExists => {
            load_source(dir, key)?.context("native source marker disappeared")
        }
        Err(err) => Err(err.error.into()),
    }
}

fn sync_directory(path: &Path) -> Result<()> {
    crate::local_publication::open_directory(path)?.sync_all()?;
    Ok(())
}

// Local database handles expose their resolved archive prefix. Keep archive
// objects, capture files and restored writer generations in disjoint directories.
pub(super) fn check_directories(archive: &Database, directory: &Path) -> Result<()> {
    if let Some(prefix) = archive.local_history_path()? {
        ensure!(
            !directory.starts_with(&prefix) && !prefix.starts_with(directory),
            "native database directory overlaps the archive prefix"
        );
    }
    Ok(())
}

async fn verify_receipt(db: &Database, tip: &NativeTip) -> Result<()> {
    if let Some(receipt) = tip.receipt() {
        ensure!(
            db.receipt_at(receipt.revision).await? == Some(receipt),
            "native archive diverges from source at revision {}",
            receipt.revision
        );
    }
    Ok(())
}

impl Database {
    /// A durable local identity shared by direct replication and object storage.
    pub(crate) fn native_source_id(&self) -> Result<Uuid> {
        let primary = self
            .native_primary
            .as_ref()
            .context("expected a native primary")?;
        if let Some(id) = primary.backup_source.get() {
            return Ok(*id);
        }
        let bound = bind_source(primary.directory(), &self.key, Uuid::new_v4())?;
        Ok(*primary.backup_source.get_or_init(|| bound))
    }

    /// Back up this native local database to an object-store database handle.
    /// The handle must have the same encryption key, and its prefix must be unused
    /// or already bound to this native source. A filesystem-backed archive must
    /// live outside the primary's dedicated directory. The returned receipt covers every
    /// commit acknowledged before this call began. An empty checkpoint returns None.
    ///
    /// This method releases the writer barrier before doing object-store I/O.
    /// Concurrent publications use immutable confirmation slots. A failed upload
    /// can be retried without rolling back a previously confirmed backup.
    pub async fn backup(&self, archive: &Database) -> Result<Option<Receipt>> {
        Ok(self
            .backup_inner(archive, BackupKind::Stream)
            .await?
            .receipt())
    }

    pub(crate) async fn backup_full_if_changed(
        &self,
        archive: &Database,
    ) -> Result<Option<Receipt>> {
        Ok(self
            .backup_inner(archive, BackupKind::FullIfChanged)
            .await?
            .receipt())
    }

    /// Publish a new full checkpoint. Use [Database::backup] between full
    /// backups. Only [Database::prune_backups] retires previous generations.
    pub async fn backup_full(&self, archive: &Database) -> Result<Option<Receipt>> {
        Ok(self
            .backup_inner(archive, BackupKind::Full)
            .await?
            .receipt())
    }

    // On restart the stream may already be current, but the last full
    // checkpoint may still be missing an application write. Use the same
    // authenticated tip as the stream, including a concurrent winner.
    pub(crate) async fn resume_scheduled_stream(
        &self,
        archive: &Database,
    ) -> Result<(Option<Receipt>, bool)> {
        let tip = self.backup_inner(archive, BackupKind::Stream).await?;
        let confirmed = tip.receipt();
        if tip.is_checkpoint() {
            return Ok((confirmed, false));
        }
        let native = NativeArchive::new(archive, self.native_source_id()?);
        let base = native.read(tip.manifest.checkpoint).await?;
        ensure!(base.is_checkpoint(), "invalid scheduled backup base");
        let covered = base.receipt().map_or(0, |r| r.revision);
        let mut tail = confirmed.context("missing stream receipt")?;
        while tail.revision > covered {
            if tail.id.get_version() != Some(uuid::Version::Custom) {
                return Ok((confirmed, true));
            }
            // Pruning may have followed a user commit before the crash.
            // Look only at consecutive maintenance receipts above the base.
            if tail.revision - 1 == covered {
                break;
            }
            tail = self
                .receipt_at(tail.revision - 1)
                .await?
                .context("missing scheduled backup receipt")?;
        }
        Ok((confirmed, false))
    }

    // Check the signed base rather than process-local time or a cached head.
    // This skips idle writers and handles a restart with an outstanding tail.
    pub(crate) async fn scheduled_checkpoint(&self, archive: &Database) -> Result<Option<Receipt>> {
        let owner = self.native_source_id()?;
        ensure!(
            archive.checked_owner().await? == Some(owner),
            "wrong scheduled archive"
        );
        let native = NativeArchive::new(archive, owner);
        let tip = native.tip().await?.context("missing scheduled backup")?;
        if tip.receipt() == self.committed_head().await? {
            if tip.is_checkpoint() {
                return Ok(tip.receipt());
            }
            // A maintenance commit goes through the stream, but on its own
            // must never trigger another checkpoint and a new prune forever.
            if let Some(primary) = self.native_primary.as_ref() {
                let base = native.read(tip.manifest.checkpoint).await?;
                if primary
                    .last_application_write()
                    .await
                    .is_some_and(|last| last <= base.receipt().map_or(0, |r| r.revision))
                {
                    return Ok(tip.receipt());
                }
            }
        }
        self.backup_full(archive).await
    }

    pub(crate) async fn prune_scheduled_backups(&self, archive: &Database) -> Result<()> {
        let primary = self
            .native_primary
            .as_ref()
            .context("missing native writer")?;
        let scratch = scratch_directory(primary.directory())?;
        let archive = self.retention_archive(archive).await?;
        // Choose a single immutable pair even if streaming publishes a
        // newer checkpoint while the restore verification is running.
        if let Some(pair) = archive.retained_pair().await? {
            archive.collect(&pair, &scratch, true).await?;
            self.prune_receipt_batches(&archive, &pair, true, true)
                .await?;
        }
        Ok(())
    }

    async fn backup_inner(&self, archive: &Database, kind: BackupKind) -> Result<NativeTip> {
        let full = kind != BackupKind::Stream;
        let primary = self
            .native_primary
            .as_ref()
            .context("backup requires a native local database")?;
        ensure!(
            archive.native_primary.is_none() && !archive.read_only,
            "native backup requires a writable object-store destination"
        );
        ensure!(
            self.key == archive.key,
            "native backup encryption key mismatch"
        );
        let target = self.committed_head().await?;
        let directory = primary.directory();
        check_directories(archive, directory)?;
        // This primary holds the exclusive directory lock. Cache only a binding
        // whose creation or reconciliation completed its directory barrier.
        let id = self.native_source_id()?;
        // The owner is immutable for this archive handle. Its creation barrier
        // is needed once. tip() still authenticates the live marker on every call.
        let owner = archive
            .publications
            .native_archive_owner
            .get_or_try_init(|| archive.claim_owner(id))
            .await?;
        ensure!(*owner == id, "archive belongs to a different source");
        let archive = NativeArchive::new(archive, id);
        let tip = archive.tip().await?;
        if let Some(previous) = &tip
            && (full || covers(previous, target))
        {
            verify_receipt(self, previous).await?;
            if !full
                || (kind == BackupKind::FullIfChanged
                    && previous.is_checkpoint()
                    && covers(previous, target))
            {
                return Ok(previous.clone());
            }
        }
        let capture = primary
            .capture_for_backup(
                tip.as_ref().filter(|_| !full),
                &scratch_directory(directory)?,
            )
            .await?
            .context("missing native backup data for the requested receipt")?;
        match archive.publish(tip.as_ref(), capture).await {
            Ok(next) => {
                ensure!(
                    covers(&next, target),
                    "native backup did not cover its target"
                );
                Ok(next)
            }
            Err(err) => {
                // A concurrent capture, or a create whose response was lost, can
                // already have confirmed a later receipt from this exact source.
                if let Some(winner) = archive.tip().await? {
                    verify_receipt(self, &winner).await?;
                    let old_sequence = tip.as_ref().map_or(0, |t| t.manifest.sequence);
                    if covers(&winner, target)
                        && (!full
                            || (winner.manifest.checkpoint > old_sequence
                                && winner.is_checkpoint()))
                    {
                        return Ok(winner);
                    }
                }
                Err(err)
            }
        }
    }

    /// Inspect the latest confirmed native backup without restoring it.
    /// Returns the revision (zero for an empty database) and the combined
    /// checkpoint and log lengths. A concurrent backup can advance this tip.
    pub async fn backup_info(&self) -> Result<Option<(u64, u64)>> {
        let Some(owner) = self.read_owner().await? else {
            return Ok(None);
        };
        ensure!(
            owner.get_version_num() == 4,
            "storage prefix is not an embedded native archive"
        );
        let archive = NativeArchive::new(self, owner);
        let Some(tip) = archive.tip().await? else {
            return Ok(None);
        };
        let checkpoint = if tip.manifest.image_id() == tip.manifest.sequence {
            tip.manifest.image_size()
        } else {
            let base = archive.read(tip.manifest.image_id()).await?;
            ensure!(
                base.manifest.after.is_none(),
                "missing native archive checkpoint"
            );
            base.manifest.image_size()
        };
        let bytes = checkpoint
            .checked_add(tip.manifest.end.offset)
            .context("native backup length overflow")?;
        Ok(Some((tip.receipt().map_or(0, |r| r.revision), bytes)))
    }

    /// Restore the latest confirmed backup to a new Turso database in an
    /// absent directory. Its parent must exist. Authenticate and open a private
    /// staging generation, compare the restored receipt, then install it with
    /// one rename. Restore a writable replacement only after fencing the old writer.
    pub async fn restore(&self, destination: &Path) -> Result<Database> {
        self.restore_generation(destination, false).await
    }

    /// Explicitly recover the last confirmed position of the previous retained
    /// generation. This can lose newer commits. Use a fresh archive prefix for
    /// new writes on a recovered branch. Requires intact signed history even
    /// when the latest generation's payload cannot be read.
    pub async fn restore_previous_backup(&self, destination: &Path) -> Result<Database> {
        self.restore_generation(destination, true).await
    }

    async fn restore_generation(&self, destination: &Path, previous: bool) -> Result<Database> {
        let owner = self
            .read_owner()
            .await?
            .context("missing native archive storage owner")?;
        ensure!(
            owner.get_version_num() == 4,
            "storage prefix is not an embedded native archive"
        );
        let destination = restore_destination(self, destination)?;
        let parent = destination.parent().expect("canonical destination parent");
        let archive = NativeArchive::new(self, owner);
        let tip = archive
            .tip()
            .await?
            .context("no confirmed native checkpoint")?;
        let tip = if previous {
            ensure!(tip.has_fallback(), "no previous retained backup");
            archive.preceding(&tip).await?
        } else {
            tip
        };
        let staged = archive.restore(&tip, parent).await?;
        install_primary(&destination, staged, &tip, self.key).await
    }
}

pub(super) fn restore_destination(archive: &Database, path: &Path) -> Result<PathBuf> {
    let parent = parent_directory(path);
    let name = path
        .file_name()
        .context("invalid native restore destination")?;
    let path = parent.canonicalize()?.join(name);
    ensure!(
        !path.iter().any(|part| part == SCRATCH_DIRECTORY),
        "native restore destination overlaps a reserved backup directory"
    );
    check_directories(archive, &path)?;
    match fs::symlink_metadata(&path) {
        Ok(_) => anyhow::bail!("native restore destination already exists"),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(path),
        Err(err) => Err(err.into()),
    }
}

pub(super) async fn install_primary(
    destination: &Path,
    staged: tempfile::TempDir,
    tip: &NativeTip,
    key: [u8; 32],
) -> Result<Database> {
    {
        let recovered = Database::open_restored(&staged, key).await?;
        recovered
            .native_primary
            .as_ref()
            .context("missing restored native primary")?
            .verify_restored_position(tip)?;
        ensure!(
            bind_source(staged.path(), &key, tip.manifest.owner)? == tip.manifest.owner,
            "native restore source mismatch"
        );
    }
    install_staged(staged, destination)?;
    Ok(Database::open(destination, key).await?)
}

pub(crate) fn parent_directory(path: &Path) -> &Path {
    path.parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
}

pub(crate) fn install_staged(staged: tempfile::TempDir, destination: &Path) -> io::Result<()> {
    use crate::local_publication::open_directory;

    let parent = open_directory(parent_directory(destination))?;
    open_directory(staged.path())?.sync_all()?;
    install_directory(staged.path(), destination)?;
    parent.sync_all()
}

/// Atomically claim the destination. A concurrent creator of even an empty
/// directory retains it, including in the interval after the initial check.
#[cfg(any(target_os = "linux", target_vendor = "apple"))]
fn install_directory(source: &Path, destination: &Path) -> io::Result<()> {
    use std::{ffi::CString, os::unix::ffi::OsStrExt};
    let source = CString::new(source.as_os_str().as_bytes())?;
    let destination = CString::new(destination.as_os_str().as_bytes())?;
    // SAFETY: both NUL-terminated paths stay alive for the syscall.
    #[cfg(target_os = "linux")]
    let result = unsafe {
        libc::syscall(
            libc::SYS_renameat2,
            libc::AT_FDCWD,
            source.as_ptr(),
            libc::AT_FDCWD,
            destination.as_ptr(),
            libc::RENAME_NOREPLACE,
        )
    };
    #[cfg(target_vendor = "apple")]
    let result = unsafe {
        libc::renameatx_np(
            libc::AT_FDCWD,
            source.as_ptr(),
            libc::AT_FDCWD,
            destination.as_ptr(),
            libc::RENAME_EXCL,
        )
    };
    if result == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

#[cfg(windows)]
fn install_directory(source: &Path, destination: &Path) -> io::Result<()> {
    use std::os::windows::ffi::OsStrExt;
    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn MoveFileW(source: *const u16, destination: *const u16) -> i32;
    }
    let wide = |path: &Path| -> io::Result<Vec<u16>> {
        let mut name: Vec<_> = path.as_os_str().encode_wide().collect();
        if name.contains(&0) {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        name.push(0);
        Ok(name)
    };
    let source = wide(source)?;
    let destination = wide(destination)?;
    // SAFETY: both UTF-16 paths are terminated and live until MoveFileW returns.
    if unsafe { MoveFileW(source.as_ptr(), destination.as_ptr()) } == 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}

#[cfg(not(any(target_os = "linux", target_vendor = "apple", windows)))]
fn install_directory(_source: &Path, _destination: &Path) -> io::Result<()> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "atomic no-replace directory rename unavailable",
    ))
}

fn covers(tip: &NativeTip, target: Option<Receipt>) -> bool {
    target.is_none_or(|target| {
        tip.receipt()
            .is_some_and(|receipt| receipt.revision > target.revision || receipt == target)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[test]
    fn install_leaves_destination_absent_when_parent_cannot_be_opened() -> Result<()> {
        use std::os::unix::fs::PermissionsExt;

        let parent = tempfile::tempdir()?;
        let staged = tempfile::tempdir_in(parent.path())?;
        let destination = parent.path().join("destination");
        let permissions = fs::metadata(parent.path())?.permissions();
        fs::set_permissions(parent.path(), fs::Permissions::from_mode(0o300))?;
        let can_open_parent = crate::local_publication::open_directory(parent.path()).is_ok();
        let result = install_staged(staged, &destination);
        fs::set_permissions(parent.path(), permissions)?;
        if !can_open_parent {
            assert!(result.is_err());
            assert!(!destination.exists());
        }
        Ok(())
    }

    #[test]
    fn concurrent_empty_destination_survives_restore_installation() -> io::Result<()> {
        let parent = tempfile::tempdir()?;
        let staged = tempfile::tempdir_in(parent.path())?;
        fs::write(staged.path().join("payload"), [])?;
        let destination = parent.path().join("concurrent");
        fs::create_dir(&destination)?;
        assert!(install_directory(staged.path(), &destination).is_err());
        assert_eq!(fs::read_dir(destination)?.count(), 0);
        assert!(staged.path().join("payload").exists());
        Ok(())
    }
}
