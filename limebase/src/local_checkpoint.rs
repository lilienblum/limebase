//! Share a verified descriptor for the existing immutable encrypted checkpoint.
//! A cold reader can keep faulting authenticated ranges while verification runs.
use std::{
    fs::{File, Metadata},
    io::{self, Read, Seek},
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant, SystemTime},
};

use tokio::sync::Semaphore;

use crate::{Database, Receipt, Record, Result};

// Large tenants must not consume the entire blocking pool on a shared node.
static VERIFIERS: Semaphore = Semaphore::const_new(2);

#[derive(Default)]
pub(crate) struct CheckpointCache {
    file: Option<Arc<VerifiedFile>>,
    checking: bool,
    retry: Option<(Receipt, Instant)>,
}

pub(crate) struct VerifiedFile {
    receipt: Receipt,
    digest: [u8; 32],
    file: Arc<File>,
    stamp: Stamp,
}

#[derive(PartialEq)]
struct Stamp {
    len: u64,
    modified: SystemTime,
    #[cfg(unix)]
    changed: (i64, i64),
}

impl Stamp {
    fn read(meta: Metadata) -> io::Result<Self> {
        #[cfg(unix)]
        use std::os::unix::fs::MetadataExt;
        Ok(Self {
            len: meta.len(),
            modified: meta.modified()?,
            #[cfg(unix)]
            changed: (meta.ctime(), meta.ctime_nsec()),
        })
    }
}

impl VerifiedFile {
    fn unchanged(&self) -> bool {
        self.file
            .metadata()
            .and_then(Stamp::read)
            .is_ok_and(|s| s == self.stamp)
    }

    // Read the pinned inode, even when the pathname now names another generation.
    // The managed file is immutable. A changed file goes back through range verification.
    pub(crate) fn read_at(&self, offset: u64, bytes: &mut [u8]) -> bool {
        if !self.unchanged() {
            return false;
        }
        #[cfg(unix)]
        let read = {
            use std::os::unix::fs::FileExt;
            self.file.read_exact_at(bytes, offset)
        };
        #[cfg(windows)]
        let read = {
            use std::os::windows::fs::FileExt;
            let mut copied = 0;
            while copied < bytes.len() {
                match self
                    .file
                    .seek_read(&mut bytes[copied..], offset + copied as u64)
                {
                    Ok(0) | Err(_) => return false,
                    Ok(n) => copied += n,
                }
            }
            Ok::<(), io::Error>(())
        };
        #[cfg(not(any(unix, windows)))]
        let read = Err::<(), _>(io::Error::other("positional reads unavailable"));
        read.is_ok() && self.unchanged()
    }
}

fn verify_checkpoint(
    path: PathBuf,
    size: u64,
    receipt: Receipt,
    digest: [u8; 32],
) -> io::Result<Arc<VerifiedFile>> {
    use sha2::{Digest, Sha256};
    let mut options = File::options();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    let mut file = options.open(path)?;
    let meta = file.metadata()?;
    if !meta.is_file() || meta.len() != size {
        return Err(io::Error::other("incomplete local checkpoint"));
    }
    let stamp = Stamp::read(meta)?;
    let mut hasher = Sha256::new();
    let mut buf = vec![0; 256 * 1024];
    let mut payload = (&mut file).take(size);
    loop {
        let n = payload.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    if hasher.finalize()[..] != digest || Stamp::read(file.metadata()?)? != stamp {
        return Err(io::Error::other("local checkpoint digest differs"));
    }
    file.rewind()?;
    Ok(Arc::new(VerifiedFile {
        receipt,
        digest,
        file: Arc::new(file),
        stamp,
    }))
}

impl CheckpointCache {
    fn remember(&mut self, file: Arc<VerifiedFile>) {
        if self
            .file
            .as_ref()
            .is_none_or(|old| old.receipt.revision <= file.receipt.revision)
        {
            self.file = Some(file);
        }
    }
}

impl Database {
    /// Resolve the caller's selected checkpoint to a digest-verified encrypted file.
    pub(crate) fn verified_local_checkpoint(&self, record: &Record) -> Result<Option<Arc<File>>> {
        if self.local_store.is_none() || !record.is_checkpoint() {
            return Ok(None);
        }
        let Some(map) = &record.ranges else {
            return Ok(None);
        };
        map.verify(self, record)?;
        Ok(self
            .warm_checkpoint(record, map.len)?
            .map(|v| v.file.clone()))
    }

    #[cfg(test)]
    async fn verify_checkpoint_file(&self, record: &Record) -> Result<()> {
        let store = self
            .local_store
            .as_ref()
            .ok_or_else(|| crate::Error::Invalid("missing local checkpoint disk".into()))?;
        let ranges = record
            .ranges
            .as_ref()
            .ok_or_else(|| crate::Error::Invalid("missing checkpoint range map".into()))?;
        ranges.verify(self, record)?;
        let (size, receipt, digest) = (ranges.len, record.receipt, record.sha256);
        let path = store.path_to_filesystem(&record.path(&self.prefix))?;
        let file =
            tokio::task::spawn_blocking(move || verify_checkpoint(path, size, receipt, digest))
                .await
                .map_err(io::Error::other)??;
        self.publications
            .checkpoint_file
            .lock()
            .unwrap()
            .remember(file);
        Ok(())
    }

    /// The caller has verified this immutable record's range manifest.
    pub(crate) fn warm_checkpoint(
        &self,
        record: &Record,
        size: u64,
    ) -> Result<Option<Arc<VerifiedFile>>> {
        let Some(store) = &self.local_store else {
            return Ok(None);
        };
        let mut cache = self.publications.checkpoint_file.lock().unwrap();
        if let Some(cached) = &cache.file {
            if cached.receipt == record.receipt
                && cached.digest == record.sha256
                && cached.stamp.len == size
                && cached.unchanged()
            {
                return Ok(Some(cached.clone()));
            }
            if cached.receipt.revision > record.receipt.revision {
                return Ok(None);
            }
        }
        if cache.checking
            || cache
                .retry
                .is_some_and(|(r, t)| r == record.receipt && t.elapsed() < Duration::from_secs(2))
        {
            return Ok(None);
        }
        let (Ok(runtime), Ok(permit)) = (
            tokio::runtime::Handle::try_current(),
            VERIFIERS.try_acquire(),
        ) else {
            return Ok(None);
        };
        let path = store.path_to_filesystem(&record.path(&self.prefix))?;
        let receipt = record.receipt;
        let digest = record.sha256;
        let publications = self.publications.clone();
        cache.checking = true;
        runtime.spawn_blocking(move || {
            let _permit = permit;
            let found = verify_checkpoint(path, size, receipt, digest);
            let mut state = publications.checkpoint_file.lock().unwrap();
            state.checking = false;
            state.retry = Some((receipt, Instant::now()));
            if let Ok(file) = found {
                state.remember(file);
            }
        });
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{History, snapshot::ReadCache};
    use object_store::memory::InMemory;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn reads_pin_the_exact_encrypted_file_across_newer_overlays_and_checkpoints() -> Result<()>
    {
        let dir = tempfile::tempdir()?;
        let db = Database::new_local(
            Arc::new(crate::open_local_store(dir.path())?),
            "orders".into(),
            [31; 32],
        )
        .with_paged_checkpoints();
        let create = db.begin().await?;
        create
            .execute("CREATE TABLE items(id INTEGER PRIMARY KEY, value TEXT)", ())
            .await?;
        create
            .execute(
                "CREATE TABLE padding AS SELECT randomblob(196608) AS payload",
                (),
            )
            .await?;
        create
            .execute("INSERT INTO items VALUES (1,'first')", ())
            .await?;
        let first = create.commit().await?;
        let mut base = History::default();
        db.scan_through(&mut base, first.revision).await?;
        let record = base.last().unwrap();
        db.verify_checkpoint_file(record).await?;
        let mut wrong = db.clone();
        wrong.key = [1; 32];
        assert!(wrong.verified_local_checkpoint(record).is_err());
        let file = db.verified_local_checkpoint(record)?.unwrap();
        assert!(Arc::ptr_eq(
            &file,
            &db.verified_local_checkpoint(record)?.unwrap()
        ));
        let salt = "SELECT hex(substr(payload,-64)) FROM padding";
        let expected = {
            let tx = db.begin().await?;
            let mut rows = tx.query(salt, ()).await?;
            rows.next().await?.unwrap().get::<String>(0)?
        };
        // No checkpoint or patch payload can be opened by pathname through this
        // store. The native inode and the verified inline overlay are sufficient.
        let mut reader = db.clone();
        reader.store = Arc::new(InMemory::new());
        reader.read_only = true;
        let cache = ReadCache::default();
        reader.pinned_history = Some(Arc::new(base.clone()));
        let mut embedded = reader.query(salt, ()).await?;
        assert_eq!(embedded.next().await?.unwrap().get::<String>(0)?, expected);
        let mut embedded_old = reader.query("SELECT value FROM items", ()).await?;
        let old = reader.begin_cached_read(&cache).await?;
        let next = db
            .execute("UPDATE items SET value='next' WHERE id=1", ())
            .await?;
        db.scan_through(&mut base, next.revision).await?;
        assert!(base.last().unwrap().inline_payload().is_some());
        reader.pinned_history = Some(Arc::new(base));
        let with_overlay = reader.begin_cached_read(&cache).await?;
        let mut embedded_new = reader.query("SELECT value FROM items", ()).await?;
        assert_eq!(
            embedded_new.next().await?.unwrap().get::<String>(0)?,
            "next"
        );
        // Publish a full encrypted image after the inline update. Older readers
        // must retain their original inode when the shared cache adopts this one.
        let checkpoint = db.begin().await?;
        checkpoint.execute("PRAGMA user_version=1", ()).await?;
        checkpoint.commit_private_sql().await?;
        checkpoint.checkpoint_wal().await?;
        let image = checkpoint.journal_image()?.commit_payload(None)?;
        let receipt = checkpoint.prepare_payload(image).await?.publish().await?;
        let mut history = History::default();
        db.scan_through(&mut history, receipt.revision).await?;
        let installed = history.checkpoint_record().unwrap();
        assert_eq!(installed.receipt, receipt);
        db.verify_checkpoint_file(installed).await?;
        assert!(db.verified_local_checkpoint(installed)?.is_some());
        for (tx, text) in [(&old, "first"), (&with_overlay, "next")] {
            let mut rows = tx.query("SELECT value FROM items", ()).await?;
            assert_eq!(rows.next().await?.unwrap().get::<String>(0)?, text);
            let mut rows = tx.query(salt, ()).await?;
            assert_eq!(rows.next().await?.unwrap().get::<String>(0)?, expected);
        }
        assert_eq!(
            embedded_old.next().await?.unwrap().get::<String>(0)?,
            "first"
        );
        // Same-length mutation of the inode must revoke both native read
        // eligibility and its use as the source of a writable clone.
        let ranges = installed.ranges.as_ref().unwrap();
        let verified = db.warm_checkpoint(installed, ranges.len)?.unwrap();
        reader.snapshot_ranges = Some(Arc::default());
        let image = reader.working_image("read-cache", &history)?;
        let first_page = image.read_range(&image.file, 0, crate::patch::RANGE)?;
        let path = db
            .local_store
            .as_ref()
            .unwrap()
            .path_to_filesystem(&installed.path(&db.prefix))?;
        let mut original = [0u8; 1];
        assert!(verified.read_at(0, &mut original));
        let mut writer = File::options().write(true).open(&path)?;
        use std::io::Write;
        writer.write_all(&[original[0] ^ 1])?;
        drop(writer);
        assert!(!verified.read_at(0, &mut [0]));
        assert!(db.verified_local_checkpoint(installed)?.is_none());
        assert!(db.verify_checkpoint_file(installed).await.is_err());
        // A previously authenticated RAM range still serves its exact bytes.
        // An uncached range cannot enter through the modified native inode.
        assert_eq!(
            image.read_range(&image.file, 0, crate::patch::RANGE)?,
            first_page
        );
        assert!(
            image
                .read_range(
                    &image.file,
                    crate::patch::CHECKPOINT_RANGE,
                    crate::patch::RANGE
                )
                .is_err()
        );
        Ok(())
    }
}
