//! Local CLI transfer state. The owner file identifies the operation and is
//! locked until publication and cleanup. Part and page progress belong to the DB.
use std::{
    ffi::OsString,
    fs::{self, File},
    io::{ErrorKind, Read, Write},
    path::{Path, PathBuf},
    process::Command,
};

use anyhow::{Context, Result, bail, ensure};
use hmac::{Hmac, Mac};
use sha2::Sha256;

use crate::{Backend, Connection, DatabaseTarget};

struct Workspace {
    path: PathBuf,
    _lock: File,
}

fn metadata(path: &Path) -> Result<Option<fs::Metadata>> {
    match path.symlink_metadata() {
        Ok(meta) => Ok(Some(meta)),
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err.into()),
    }
}

fn beside(path: &Path, suffix: &str) -> PathBuf {
    let mut name = OsString::from(path);
    name.push(suffix);
    PathBuf::from(name)
}

// Canonicalize the parent only. A resume must work before the output appears
// and after a snapshotted input has been moved away.
fn transfer_path(path: &Path) -> Result<PathBuf> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    Ok(parent
        .canonicalize()?
        .join(path.file_name().context("expected a SQLite file path")?))
}

fn sync_directory(path: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    File::open(path)?.sync_all()?;
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

fn scratch_dir(parent: &Path, prefix: &str) -> Result<tempfile::TempDir> {
    let mut builder = tempfile::Builder::new();
    builder.prefix(prefix);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        builder.permissions(fs::Permissions::from_mode(0o700));
    }
    Ok(builder.tempdir_in(parent)?)
}

impl Workspace {
    fn open(path: PathBuf, id: &str) -> Result<Self> {
        let owner = format!("limebase-transfer-v1\n{id}\n");
        let parent = path.parent().context("missing transfer directory parent")?;
        if metadata(&path)?.is_none() {
            // Install a complete marker and directory together. A competing
            // initializer can only rename over an empty directory.
            let staging = scratch_dir(parent, ".limebase-init-")?;
            let mut file = File::create_new(staging.path().join("owner"))?;
            file.write_all(owner.as_bytes())?;
            file.sync_all()?;
            drop(file);
            sync_directory(staging.path())?;
            match fs::rename(staging.path(), &path) {
                Ok(()) => {
                    let _ = staging.keep();
                    sync_directory(parent)?;
                }
                Err(err) if metadata(&path)?.is_none() => return Err(err.into()),
                Err(_) => (),
            }
        }
        let meta = path.symlink_metadata()?;
        ensure!(
            meta.is_dir(),
            "expected a private transfer directory at {}",
            path.display()
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            ensure!(
                meta.permissions().mode() & 0o077 == 0,
                "transfer directory is not private: {}",
                path.display()
            );
        }
        let marker = path.join("owner");
        let meta =
            metadata(&marker)?.context("unrecognized transfer directory (missing owner file)")?;
        ensure!(
            meta.is_file() && meta.len() == owner.len() as u64,
            "unrecognized transfer owner file"
        );
        let mut lock = File::options().read(true).write(true).open(&marker)?;
        lock.try_lock().with_context(|| {
            format!(
                "cannot lock {} (another transfer may be running)",
                path.display()
            )
        })?;
        let mut contents = vec![0; owner.len()];
        lock.read_exact(&mut contents)?;
        ensure!(
            contents == owner.as_bytes()
                && same_file::Handle::from_file(lock.try_clone()?)?
                    == same_file::Handle::from_path(&marker)?,
            "saved transfer belongs to a different database, path, or encryption key"
        );
        Ok(Self { path, _lock: lock })
    }

    fn has_only_owner(&self) -> bool {
        fs::read_dir(&self.path).is_ok_and(|mut entries| {
            entries.all(|entry| entry.is_ok_and(|e| e.file_name() == "owner"))
        })
    }

    // Atomically detach the directory so cleanup cannot remove a new
    // invocation's state. A cleanup error does not undo a completed transfer.
    fn finish(self) {
        let cleanup = || -> Result<()> {
            let parent = self
                .path
                .parent()
                .context("missing transfer directory parent")?;
            let trash = scratch_dir(parent, ".limebase-finished-")?;
            fs::rename(&self.path, trash.path().join("state"))?;
            sync_directory(parent)?;
            drop(self._lock);
            trash.close()?;
            Ok(())
        };
        if let Err(err) = cleanup() {
            eprintln!("Could not clean up transfer files: {err:#}");
        }
    }
}

impl Connection {
    // Bind local state to the actual target without persisting credentials.
    fn transfer_id(
        &self,
        operation: &str,
        file: &Path,
        prefix: &object_store::path::Path,
    ) -> Result<String> {
        let mut mac = Hmac::<Sha256>::new_from_slice(&self.key).expect("32-byte key");
        let mut field = |value: &[u8]| {
            mac.update(&(value.len() as u64).to_be_bytes());
            mac.update(value);
        };
        field(b"limebase/cli-transfer/v1");
        field(operation.as_bytes());
        field(file.as_os_str().as_encoded_bytes());
        field(prefix.as_ref().as_bytes());
        match &self.backend {
            Backend::Local(store) => {
                field(b"local");
                field(
                    store
                        .path_to_filesystem(&prefix.child("commits"))?
                        .as_os_str()
                        .as_encoded_bytes(),
                );
            }
            #[cfg(feature = "s3")]
            Backend::Bucket { address, .. } => {
                field(b"s3");
                for part in address {
                    field(part.as_bytes());
                }
            }
        }
        Ok(hex::encode(mac.finalize().into_bytes()))
    }
}

fn check_journals(path: &Path) -> Result<()> {
    // An orphan SQLite journal at the destination could be replayed on open.
    for suffix in ["-wal", "-shm", "-journal"] {
        let name = beside(path, suffix);
        ensure!(
            metadata(&name)?.is_none(),
            "destination already exists: {}",
            name.display()
        );
    }
    Ok(())
}

pub(super) async fn dump(path: &Path, target: DatabaseTarget) -> Result<()> {
    let path = transfer_path(path)?;
    let parent = path.parent().context("missing output directory")?;
    let directory = beside(&path, ".limebase-dump");
    let exists = metadata(&path)?.is_some();
    ensure!(
        !exists || metadata(&directory)?.is_some(),
        "destination already exists: {}",
        path.display()
    );
    if !exists {
        check_journals(&path)?;
    }
    let connection = target.storage.connect()?;
    let prefix = target.path()?;
    let id = connection.transfer_id("dump", &path, &prefix)?;
    let state = Workspace::open(directory, &id)?;
    let staged = state.path.join("dump.sqlite");
    let completed = state.path.join("dump.complete");
    if let Some(meta) = metadata(&path)? {
        // The previous process may have died just after the no-clobber link.
        ensure!(
            meta.is_file()
                && metadata(&completed)?.is_some_and(|m| m.is_file())
                && same_file::is_same_file(&completed, &path)?,
            "destination already exists: {}",
            path.display()
        );
        sync_directory(parent)?;
        state.finish();
        eprintln!("Dump already completed at {}", path.display());
        return Ok(());
    }
    // A crash between verification and publication leaves the completed file
    // here. Put it back through normal chunk verification before linking it.
    if let Some(meta) = metadata(&completed)? {
        ensure!(
            meta.is_file() && metadata(&staged)?.is_none(),
            "invalid completed dump state"
        );
        fs::rename(&completed, &staged)?;
    }
    let db = connection.open(prefix).with_paged_checkpoints();
    let receipt = match db.dump_sqlite_resumable(&state.path).await {
        Ok(receipt) => receipt,
        Err(err) if state.has_only_owner() => {
            state.finish();
            return Err(err.into());
        }
        Err(err) => {
            return Err(err).with_context(|| {
                format!(
                    "dump interrupted; rerun the same command to resume from {}",
                    state.path.display()
                )
            });
        }
    };
    check_journals(&path)?;
    fs::rename(&staged, &completed)?;
    sync_directory(&state.path)?;
    fs::hard_link(&completed, &path).with_context(|| format!("publishing {}", path.display()))?;
    sync_directory(parent)?;
    state.finish();
    eprintln!("Dumped revision {} to {}", receipt.revision, path.display());
    Ok(())
}

fn import_workspace(parent: &Path, id: &str) -> Result<Workspace> {
    let name = format!(".limebase-import-{id}");
    let adjacent = parent.join(&name);
    let fallback = std::env::temp_dir().join(name);
    if metadata(&adjacent)?.is_some() {
        return Workspace::open(adjacent, id);
    }
    if metadata(&fallback)?.is_some() {
        return Workspace::open(fallback, id);
    }
    match Workspace::open(adjacent, id) {
        Err(err)
            if err.downcast_ref::<std::io::Error>().is_some_and(|io| {
                matches!(
                    io.kind(),
                    ErrorKind::PermissionDenied | ErrorKind::ReadOnlyFilesystem
                )
            }) =>
        {
            Workspace::open(fallback, id)
        }
        other => other,
    }
}

fn snapshot(source: &Path, state: &Workspace, output_path: &Path) -> Result<()> {
    // An interrupted VACUUM may leave the sqlite3 child alive briefly. Each
    // attempt gets its own scratch directory; only a successful child is pinned.
    for entry in fs::read_dir(&state.path)? {
        let entry = entry?;
        if entry.file_name().as_encoded_bytes().starts_with(b"vacuum-")
            && entry.file_type()?.is_dir()
        {
            fs::remove_dir_all(entry.path())?;
        }
    }
    let scratch = scratch_dir(&state.path, "vacuum-")?;
    let output = Command::new("sqlite3")
        .current_dir(scratch.path())
        .args(["-batch", "-bail", "-readonly", "-init"])
        .arg(if cfg!(windows) { "NUL" } else { "/dev/null" })
        .arg(source)
        .arg(format!(
            ".filectrl reserve_bytes {}",
            turso::core::CipherMode::Aes256Gcm.metadata_size()
        ))
        .arg("VACUUM INTO 'snapshot.sqlite'")
        .output()
        .context("import requires the sqlite3 executable on PATH")?;
    ensure!(
        output.status.success(),
        "sqlite3 snapshot failed: {}",
        String::from_utf8_lossy(&output.stderr).trim()
    );
    let staged = scratch.path().join("snapshot.sqlite");
    File::open(&staged)?.sync_all()?;
    fs::rename(staged, output_path)?;
    sync_directory(&state.path)?;
    Ok(())
}

pub(super) async fn import(path: &Path, target: DatabaseTarget) -> Result<()> {
    let source = transfer_path(path)?;
    let connection = target.storage.connect()?;
    let prefix = target.path()?;
    let id = connection.transfer_id("import", &source, &prefix)?;
    let state = import_workspace(source.parent().context("missing input directory")?, &id)?;
    let db = connection
        .open(prefix)
        .with_paged_checkpoints()
        .with_cleanup_tracking();
    let pinned = state.path.join("snapshot.sqlite");
    match metadata(&pinned)? {
        Some(meta) => ensure!(meta.is_file(), "invalid saved SQLite snapshot"),
        None if metadata(&state.path.join("import-record"))?.is_some() => (),
        None => {
            if !source.is_file() {
                if state.has_only_owner() {
                    state.finish();
                }
                bail!("expected a SQLite database file at {}", source.display());
            }
            if let Err(err) = db.check_import_destination().await {
                if state.has_only_owner() {
                    state.finish();
                }
                return Err(err.into());
            }
            if let Err(err) = snapshot(&source, &state, &pinned) {
                if state.has_only_owner() {
                    state.finish();
                }
                return Err(err);
            }
        }
    }
    let receipt = match db
        .import_sqlite_resumable(&pinned, &state.path, connection.multipart())
        .await
    {
        Ok(receipt) => receipt,
        Err(limebase::Error::Conflict(1)) => {
            state.finish();
            bail!("import requires an empty destination database");
        }
        Err(err) => {
            return Err(err).with_context(|| {
                format!(
                    "import state saved at {}; rerun the same command to resume",
                    state.path.display()
                )
            });
        }
    };
    state.finish();
    eprintln!(
        "Imported {} at revision {}",
        source.display(),
        receipt.revision
    );
    Ok(())
}
