//! A durable read-only receiver. A small signed marker publishes the installed
//! generation after verifying SQL recovery. Readers pin their own immutable view
//! of the checkpoint and native log. Replacement and suffix replay happen beside
//! ongoing queries, including queries holding a transaction across requests.
use super::{DATABASE_FILE, LOG_FILE, MAX_MANIFEST, MAX_REPLAY, NativeArchive, NativeTip, Receipt};
use anyhow::{Context, Result, ensure};
use digest_io::IoWrapper;
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File},
    io::{Read, Seek, Write},
    path::{Path, PathBuf},
    sync::{
        Arc, RwLock,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::{
    io::{AsyncSeekExt, AsyncWriteExt},
    sync::Mutex,
};
use uuid::Uuid;

mod install;
pub(crate) mod io;
mod peer;
use install::Incoming;

const CURRENT: &str = "current-v1";
const LOCK: &str = "replica.lock";
const STAGING: &str = "incoming";

struct Published {
    tip: NativeTip,
    engine: turso::Database,
}

pub(crate) struct NativeReplica {
    directory: PathBuf,
    _lock: File,
    published: RwLock<Option<Arc<Published>>>,
    applying: Arc<Mutex<()>>,
    uncertain: AtomicBool,
    #[cfg(test)]
    before_publish: std::sync::Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

#[derive(Debug)]
pub(crate) enum Advance {
    Current,
    CheckpointRequired,
}

fn generation(directory: &Path, checkpoint: u64) -> PathBuf {
    directory.join(format!("checkpoint-{checkpoint:020}"))
}

fn installed_generation(directory: &Path, tip: &NativeTip) -> PathBuf {
    if tip.manifest.peer_base == Some(super::CheckpointSource::Peer) {
        directory.join(format!("peer-checkpoint-{:020}", tip.manifest.checkpoint))
    } else {
        generation(directory, tip.manifest.image_id())
    }
}

fn sync_directory(path: &Path) -> Result<()> {
    crate::local_publication::open_directory(path)?.sync_all()?;
    Ok(())
}

fn owner_marker(archive: &crate::Database, id: Uuid) -> Vec<u8> {
    let mut marker = id.as_bytes().to_vec();
    marker.extend_from_slice(&crate::archive_reader::signature(
        archive,
        b"native-replica-owner",
        id.as_bytes(),
    ));
    marker
}

impl NativeReplica {
    /// Read a local source binding with the archive prefix and database key.
    /// Opening an installed replica never needs to contact the source.
    pub(crate) fn local_owner(
        directory: &Path,
        archive_db: &crate::Database,
    ) -> Result<Option<Uuid>> {
        let file = match File::open(directory.join(LOCK)) {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        let mut marker = Vec::new();
        file.take(49).read_to_end(&mut marker)?;
        if marker.len() < 48 {
            // The process may have died during its first claim, before any
            // database files existed. Only the source can finish that claim.
            for entry in fs::read_dir(directory)? {
                ensure!(
                    entry?.file_name() == LOCK,
                    "incomplete native replica owner file"
                );
            }
            return Ok(None);
        }
        ensure!(marker.len() == 48, "invalid native replica owner file");
        let id = Uuid::from_slice(&marker[..16])?;
        ensure!(
            owner_marker(archive_db, id) == marker,
            "invalid native replica owner signature"
        );
        Ok(Some(id))
    }

    pub(crate) async fn open(directory: &Path, archive: &NativeArchive) -> Result<Arc<Self>> {
        if !directory.try_exists()? {
            crate::open_local_store(directory)?;
        }
        let directory = directory.canonicalize()?;
        let lock_path = directory.join(LOCK);
        if lock_path.try_exists()? {
            ensure!(
                fs::symlink_metadata(&lock_path)?.is_file(),
                "invalid native replica owner file"
            );
        } else {
            ensure!(
                fs::read_dir(&directory)?.next().is_none(),
                "cannot provision native replica in a nonempty directory"
            );
        }
        let mut lock = File::options()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(lock_path)?;
        lock.try_lock().map_err(std::io::Error::from)?;
        let owner = owner_marker(&archive.db, archive.owner);
        let mut existing = Vec::new();
        (&lock)
            .take(owner.len() as u64 + 1)
            .read_to_end(&mut existing)?;
        if existing != owner {
            ensure!(
                owner.starts_with(&existing),
                "native replica belongs to another source"
            );
            for entry in fs::read_dir(&directory)? {
                ensure!(
                    entry?.file_name() == LOCK,
                    "cannot provision native replica in a nonempty directory"
                );
            }
            lock.rewind()?;
            lock.write_all(&owner)?;
        }
        lock.sync_all()?;
        sync_directory(&directory)?;
        sync_directory(
            directory
                .parent()
                .context("replica requires a dedicated directory")?,
        )?;
        let current = installed(&directory, archive)?;
        let staging = directory.join(STAGING);
        match fs::symlink_metadata(&staging) {
            Ok(metadata) => {
                ensure!(metadata.is_dir(), "unexpected native replica staging path");
                fs::remove_dir_all(&staging)?;
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        fs::create_dir(&staging)?;
        sync_directory(&directory)?;
        let published = if let Some(tip) = current {
            let engine = open_or_repair(&directory, archive, &tip, &staging).await?;
            Some(Arc::new(Published { engine, tip }))
        } else {
            None
        };
        let receiver = Self {
            directory: directory.to_owned(),
            _lock: lock,
            published: RwLock::new(published),
            applying: Arc::new(Mutex::new(())),
            uncertain: AtomicBool::new(false),
            #[cfg(test)]
            before_publish: Default::default(),
        };
        receiver.reclaim()?;
        Ok(Arc::new(receiver))
    }

    fn published(&self) -> Option<Arc<Published>> {
        self.published.read().unwrap().clone()
    }

    // An open generation holds file descriptors, so unlinking its old checkpoint
    // leaves every running SQL transaction on the original inodes.
    fn reclaim(&self) -> Result<()> {
        let Some(installed) = self.published() else {
            return Ok(());
        };
        let keep = installed_generation(&self.directory, &installed.tip);
        for entry in fs::read_dir(&self.directory)? {
            let entry = entry?;
            let name = entry.file_name();
            let name = name.to_string_lossy();
            let is_generation = name
                .strip_prefix("checkpoint-")
                .or_else(|| name.strip_prefix("peer-checkpoint-"))
                .is_some_and(|n| n.len() == 20 && n.bytes().all(|c| c.is_ascii_digit()));
            if entry.file_type()?.is_dir() && is_generation && entry.path() != keep {
                fs::remove_dir_all(entry.path())?;
            }
        }
        Ok(())
    }

    pub(crate) fn tip(&self) -> Option<NativeTip> {
        self.published().map(|p| p.tip.clone())
    }

    pub(crate) async fn read(&self) -> Result<Option<(turso::Connection, Option<Receipt>)>> {
        let Some(published) = self.published() else {
            return Ok(None);
        };
        let conn = crate::native_primary::connect_native_sql(&published.engine).await?;
        conn.execute("PRAGMA query_only=1", ()).await?;
        Ok(Some((conn, published.tip.receipt())))
    }

    pub(crate) async fn restore(
        self: &Arc<Self>,
        archive: &NativeArchive,
        destination: &Path,
    ) -> Result<crate::Database> {
        let destination = super::embedded::restore_destination(&archive.db, destination)?;
        ensure!(
            !destination.starts_with(&self.directory),
            "cannot restore inside the replica directory"
        );
        let parent = destination
            .parent()
            .context("missing destination parent")?
            .to_owned();
        let guard = self.applying.clone().lock_owned().await;
        let receiver = self.clone();
        let archive = archive.clone();
        let key = archive.db.key;
        let (staged, tip) = tokio::task::spawn_blocking(move || -> Result<_> {
            let _guard = guard;
            ensure!(
                !receiver.uncertain.load(Ordering::Acquire)
                    && Self::local_owner(&receiver.directory, &archive.db)? == Some(archive.owner),
                "unverified replica owner or marker; reopen before restoring"
            );
            let tip = installed(&receiver.directory, &archive)?
                .context("replica has no installed checkpoint")?;
            ensure!(
                receiver.tip().as_ref() == Some(&tip),
                "replica position changed; reopen before restoring"
            );
            let source = installed_generation(&receiver.directory, &tip);
            check_generation_paths(&source)?;
            let staged = tempfile::tempdir_in(parent)?;
            let mut image = crate::native_file::clone_or_copy(
                File::open(source.join(DATABASE_FILE))?,
                &staged.path().join(DATABASE_FILE),
            )?;
            if tip.manifest.delta().is_some() {
                super::incremental::verify_file(&mut image, &key, tip.manifest.checkpoint_digest)?;
            } else if let Some(format) = tip.manifest.packed_v1 {
                super::packing::Decoder::new(&archive, format)?
                    .verify_file(&mut image, &tip.manifest.checkpoint_digest)?;
            } else {
                let mut digest = IoWrapper(Sha256::new());
                std::io::copy(&mut image, &mut digest)?;
                ensure!(
                    <[u8; 32]>::from(digest.0.finalize()) == tip.manifest.checkpoint_digest,
                    "replica checkpoint digest differs from its signed manifest"
                );
            }
            image.sync_all()?;
            let end = tip.manifest.end.offset;
            let mut prefix = File::open(source.join(LOG_FILE))?.take(end);
            let mut log = File::create_new(staged.path().join(LOG_FILE))?;
            ensure!(
                std::io::copy(&mut prefix, &mut log)? == end,
                "replica log is truncated"
            );
            log.sync_all()?;
            sync_directory(staged.path())?;
            Ok((staged, tip))
        })
        .await??;
        super::embedded::install_primary(&destination, staged, &tip, key).await
    }

    pub(crate) async fn advance(
        self: &Arc<Self>,
        archive: &NativeArchive,
        tip: &NativeTip,
    ) -> Result<Advance> {
        let previous = self.verified_position(archive)?;
        if previous.as_ref() == Some(tip) {
            return Ok(Advance::Current);
        }
        let confirmation = archive.confirmation(tip.manifest.sequence, false).await?;
        ensure!(
            confirmation.tip == *tip,
            "different signed native replica tip"
        );
        if tip.manifest.end.offset > MAX_REPLAY {
            return Ok(Advance::CheckpointRequired);
        }
        let staging = self.directory.join(STAGING);
        let mut suffix = None;
        let mut pin = None;
        if let Some(old) = &previous {
            if old.manifest.peer_base.is_some() {
                // Peer and archive sequence numbers are independent. A lagging
                // archive must still name an ancestor of the installed replica.
                let revision = |t: &NativeTip| t.receipt().map_or(0, |r| r.revision);
                if revision(tip) <= revision(old) {
                    let installed = self.published().context("missing installed replica")?;
                    install::verify_ancestor(&installed.engine, tip.receipt())?;
                    return Ok(Advance::Current);
                }
            } else {
                ensure!(
                    old.manifest.sequence != tip.manifest.sequence,
                    super::NativeHistoryConflict
                );
                ensure!(
                    old.manifest.sequence < tip.manifest.sequence,
                    "stale native archive tip"
                );
                let same = old.manifest.image_id() == tip.manifest.image_id();
                if same {
                    pin = Some(archive.pin(tip).await?);
                    suffix = Some(tokio::fs::File::from_std(tempfile::tempfile_in(&staging)?));
                }
                // The intermediate signatures can be gone. Install a full
                // verified image beside the old one, never splice a suffix
                // across the floor. install_generation checks history again.
                let expired = !same && archive.expired(old.manifest.sequence).await?;
                let mut last = if expired { tip.clone() } else { old.clone() };
                while last.manifest.sequence < tip.manifest.sequence {
                    last = if let Some(log) = &mut suffix {
                        archive.receive_successor(&last, log).await?
                    } else {
                        let seq = last.manifest.sequence + 1;
                        let next = if seq == tip.manifest.sequence {
                            tip.clone()
                        } else {
                            archive.read(seq).await?
                        };
                        next.manifest
                            .follows(&last)
                            .context(super::NativeHistoryConflict)?;
                        next
                    };
                }
                ensure!(last == *tip, "native archive changed during replay");
                if let Some(log) = &mut suffix {
                    log.flush().await?;
                    log.rewind().await?;
                }
            }
        }
        if let Some(pin) = pin {
            pin.release().await;
        }
        // Neither a stalled object GET nor its cancellation owns the local apply lock.
        let incoming = if let Some(file) = suffix {
            Incoming::Suffix(Box::new(file))
        } else {
            Incoming::Checkpoint(archive.restore(tip, &staging).await?)
        };
        self.install(
            archive,
            previous,
            tip.clone(),
            confirmation.metadata,
            incoming,
        )
        .await?;
        Ok(Advance::Current)
    }

    /// Run on a blocking worker. The installed marker and files must belong to
    /// the same publication throughout the health probe.
    pub(crate) fn check_local(&self, archive: &NativeArchive) -> Result<()> {
        let _guard = self.applying.blocking_lock();
        let tip = self
            .verified_position(archive)?
            .context("replica has no installed checkpoint")?;
        let directory = installed_generation(&self.directory, &tip);
        check_generation_paths(&directory)?;
        check_image_length(&directory, &tip)?;
        ensure!(
            fs::metadata(directory.join(LOG_FILE))?.len() >= tip.manifest.end.offset,
            "replica log is truncated"
        );
        Ok(())
    }

    fn verified_position(&self, archive: &NativeArchive) -> Result<Option<NativeTip>> {
        ensure!(
            !self.uncertain.load(Ordering::Acquire),
            "reopen replica after an uncertain marker sync"
        );
        let previous = self.tip();
        ensure!(
            Self::local_owner(&self.directory, &archive.db)? == Some(archive.owner),
            "native replica source changed"
        );
        ensure!(
            installed(&self.directory, archive)? == previous,
            "replica marker changed; reopen before applying"
        );
        Ok(previous)
    }

    fn publish(&self, tip: &NativeTip, signed_tip: &[u8], engine: turso::Database) -> Result<()> {
        #[cfg(test)]
        if let Some(hook) = self.before_publish.lock().unwrap().take() {
            hook();
        }
        let mut marker = tempfile::NamedTempFile::new_in(self.directory.join(STAGING))?;
        marker.write_all(&tip.manifest.sequence.to_le_bytes())?;
        marker.write_all(signed_tip)?;
        marker.as_file().sync_all()?;
        marker
            .persist(self.directory.join(CURRENT))
            .context("installing replica marker")?;
        if let Err(error) = sync_directory(&self.directory) {
            self.uncertain.store(true, Ordering::Release);
            return Err(error);
        }
        *self.published.write().unwrap() = Some(Arc::new(Published {
            engine,
            tip: tip.clone(),
        }));
        self.reclaim()
    }
}

fn check_generation_paths(path: &Path) -> Result<()> {
    for (entry, directory) in [
        (path.to_owned(), true),
        (path.join(DATABASE_FILE), false),
        (path.join(LOG_FILE), false),
    ] {
        match fs::symlink_metadata(&entry) {
            Ok(meta) if directory => ensure!(meta.is_dir(), "invalid replica generation directory"),
            Ok(meta) => {
                ensure!(
                    meta.is_file(),
                    "invalid replica file at {}",
                    entry.display()
                );
                #[cfg(unix)]
                ensure!(
                    std::os::unix::fs::MetadataExt::nlink(&meta) == 1,
                    "linked replica file at {}",
                    entry.display()
                );
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
    }
    Ok(())
}

fn check_image_length(path: &Path, tip: &NativeTip) -> Result<()> {
    let image = File::open(path.join(DATABASE_FILE))?;
    let len = image.metadata()?.len();
    let mut header = [0u8; 100];
    (&image).read_exact(&mut header)?;
    let page_size = crate::page_header::page_size(&header)? as u64;
    let pages = u32::from_be_bytes(header[28..32].try_into()?);
    ensure!(
        pages > 0 && len >= u64::from(pages) * page_size && len % page_size == 0,
        "truncated replica checkpoint"
    );
    if tip.manifest.after.is_none() {
        ensure!(
            len == tip.manifest.image_size(),
            "replica size differs from its signed checkpoint"
        );
    }
    Ok(())
}

/// Rebuild the exact signed local position before considering newer remote history.
/// Each rename replaces one file with its verified equivalent at that same position.
/// A crash between renames therefore preserves every previously correct component.
async fn open_or_repair(
    directory: &Path,
    archive: &NativeArchive,
    tip: &NativeTip,
    staging: &Path,
) -> Result<turso::Database> {
    let path = installed_generation(directory, tip);
    check_generation_paths(&path)?;
    let local = async {
        // The encrypted checkpoint keeps its Turso header as authenticated associated
        // data. A truncation beyond the pages touched during engine startup must still
        // trigger repair. An appended log has its own separately verified length.
        check_image_length(&path, tip)?;
        io::open(&path, tip, &archive.db.key).await
    }
    .await;
    let failure = match local {
        Ok(engine) => return Ok(engine),
        Err(err) => err,
    };
    let restored = archive.restore(tip, staging).await.with_context(|| {
        format!("local replica needs repair ({failure}); could not restore its signed position")
    })?;
    let engine = io::open(restored.path(), tip, &archive.db.key).await?;
    if !path.try_exists()? {
        fs::rename(restored.path(), &path)?;
        sync_directory(directory)?;
    } else {
        for name in [DATABASE_FILE, LOG_FILE] {
            fs::rename(restored.path().join(name), path.join(name))?;
        }
        sync_directory(&path)?;
    }
    Ok(engine)
}

fn installed(directory: &Path, archive: &NativeArchive) -> Result<Option<NativeTip>> {
    let file = match File::open(directory.join(CURRENT)) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let mut bytes = Vec::new();
    file.take(MAX_MANIFEST as u64 + 9).read_to_end(&mut bytes)?;
    ensure!(
        (9..=MAX_MANIFEST + 8).contains(&bytes.len()),
        "invalid native replica marker length"
    );
    let sequence = u64::from_le_bytes(bytes[..8].try_into()?);
    archive.decode_position(sequence, &bytes[8..]).map(Some)
}

#[cfg(test)]
mod tests;
