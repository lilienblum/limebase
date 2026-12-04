//! Resumable local SQLite file transfers. An owner file locks each operation until publication.
use std::{
    ffi::OsString,
    fs::{self, File},
    io::{ErrorKind, Read, Write},
    path::{Path, PathBuf},
    process::Command,
};

use crate::{Database, Receipt};
use anyhow::{Context, Result, bail, ensure};
use object_store::multipart::MultipartStore;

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

pub(super) fn sync_directory(path: &Path) -> std::io::Result<()> {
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
    fn finish(self, db: &Database) {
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
            db.warn(
                module_path!(),
                format_args!("Could not clean up transfer files: {err:#}"),
            );
        }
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

impl Database {
    /// Publish a verified plaintext SQLite file without overwriting an existing file.
    /// Supply an absolute path and the same identity on every retry. Bind the identity
    /// to the operation, canonical file path, database namespace, store and encryption key.
    /// Returns None when resuming after the file already reached its destination.
    pub async fn dump_sqlite_file(
        &self,
        path: &Path,
        identity: &[u8; 32],
    ) -> Result<Option<Receipt>> {
        ensure!(path.is_absolute(), "expected an absolute SQLite file path");
        let parent = path.parent().context("missing output directory")?;
        let directory = beside(path, ".limebase-dump");
        let exists = metadata(path)?.is_some();
        ensure!(
            !exists || metadata(&directory)?.is_some(),
            "destination already exists: {}",
            path.display()
        );
        if !exists {
            check_journals(path)?;
        }
        let id = hex::encode(identity);
        let state = Workspace::open(directory, &id)?;
        let staged = state.path.join("dump.sqlite");
        let completed = state.path.join("dump.complete");
        if let Some(meta) = metadata(path)? {
            // The previous process may have died just after the no-clobber link.
            ensure!(
                meta.is_file()
                    && metadata(&completed)?.is_some_and(|m| m.is_file())
                    && same_file::is_same_file(&completed, path)?,
                "destination already exists: {}",
                path.display()
            );
            sync_directory(parent)?;
            state.finish(self);
            return Ok(None);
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
        let receipt = match self.dump_sqlite_resumable(&state.path).await {
            Ok(receipt) => receipt,
            Err(err) if state.has_only_owner() => {
                state.finish(self);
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
        check_journals(path)?;
        fs::rename(&staged, &completed)?;
        sync_directory(&state.path)?;
        fs::hard_link(&completed, path)
            .with_context(|| format!("publishing {}", path.display()))?;
        sync_directory(parent)?;
        state.finish(self);
        Ok(Some(receipt))
    }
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

fn snapshot(source: &Path, state: &Workspace, output_path: &Path, native: bool) -> Result<()> {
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
    let staged = scratch.path().join("snapshot.sqlite");
    if native {
        // SQLite's backup API includes committed WAL frames and preserves hidden rowids.
        let input = rusqlite::Connection::open_with_flags(
            source,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )?;
        // Keep one WAL snapshot across backup steps. Without a source read
        // transaction, new commits can restart the backup between page batches.
        let snapshot = input.unchecked_transaction()?;
        snapshot.query_row("SELECT count(*) FROM main.sqlite_schema", [], |r| {
            r.get::<_, i64>(0)
        })?;
        snapshot.backup("main", &staged, None::<fn(rusqlite::backup::Progress)>)?;
        snapshot.commit()?;
        rusqlite::Connection::open(&staged)?.execute_batch("PRAGMA journal_mode=DELETE")?;
    } else {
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
    }
    File::open(&staged)?.sync_all()?;
    fs::rename(staged, output_path)?;
    sync_directory(&state.path)?;
    Ok(())
}

impl Database {
    /// Capture and import a consistent SQLite file, resuming an interrupted upload.
    /// The identity has the same requirements as [Self::dump_sqlite_file].
    pub async fn import_sqlite_file(
        &self,
        source: &Path,
        identity: &[u8; 32],
        multipart: Option<&dyn MultipartStore>,
    ) -> Result<Receipt> {
        self.import_sqlite_file_then(source, identity, multipart, |_| async { Ok(()) })
            .await
    }

    /// Retain the pinned import and its publication receipt until the caller
    /// confirms its additional durability boundary (for example, an archive).
    /// The callback may run again with the same receipt after an interruption.
    pub async fn import_sqlite_file_then<F, Fut>(
        &self,
        source: &Path,
        identity: &[u8; 32],
        multipart: Option<&dyn MultipartStore>,
        confirm: F,
    ) -> Result<Receipt>
    where
        F: FnOnce(Receipt) -> Fut,
        Fut: std::future::Future<Output = Result<()>>,
    {
        ensure!(
            source.is_absolute(),
            "expected an absolute SQLite file path"
        );
        let id = hex::encode(identity);
        let state = import_workspace(source.parent().context("missing input directory")?, &id)?;
        let pinned = state.path.join("snapshot.sqlite");
        match metadata(&pinned)? {
            Some(meta) => ensure!(meta.is_file(), "invalid saved SQLite snapshot"),
            None if metadata(&state.path.join("import-record"))?.is_some()
                || (self.native_primary.is_some()
                    && metadata(&state.path.join("native-import-pin"))?.is_some()) => {}
            None => {
                if !source.is_file() {
                    if state.has_only_owner() {
                        state.finish(self);
                    }
                    bail!("expected a SQLite database file at {}", source.display());
                }
                if let Err(err) = self.check_import_destination().await {
                    if state.has_only_owner() {
                        state.finish(self);
                    }
                    return Err(err.into());
                }
                if let Err(err) = snapshot(source, &state, &pinned, self.native_primary.is_some()) {
                    if state.has_only_owner() {
                        state.finish(self);
                    }
                    return Err(err);
                }
            }
        }
        let receipt = match self
            .import_sqlite_resumable(&pinned, &state.path, multipart)
            .await
        {
            Ok(receipt) => receipt,
            Err(crate::Error::Conflict(1)) => {
                state.finish(self);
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
        confirm(receipt).await.with_context(|| format!(
            "import committed locally at revision {}; confirmation pending; rerun with the same input to resume from {}",
            receipt.revision, state.path.display()
        ))?;
        state.finish(self);
        Ok(receipt)
    }
}
