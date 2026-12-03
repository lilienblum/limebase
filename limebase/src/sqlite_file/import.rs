//! Convert a standard SQLite snapshot to the normal encrypted checkpoint format.
use std::fs::File;
use std::io::{BufReader, Read, Seek, Write};
use std::path::Path;

use bytes::Bytes;
use object_store::buffered::BufWriter;
use sha2::{Digest, Sha256};
use tokio::io::AsyncWriteExt;
use turso::core::{EncryptionContext, EncryptionKey};
use uuid::Uuid;

use super::{CIPHER, SQLITE_MAGIC, page_size};
use crate::{Database, Error, PreparedCommit, Receipt, Record, Result, patch, storage::Payload};

mod resume;

struct Snapshot {
    source: BufReader<File>,
    crypto: EncryptionContext,
    page: Vec<u8>,
    len: u64,
    pages: u32,
    done: u32,
}

impl Snapshot {
    async fn open(path: &Path, key: [u8; 32]) -> Result<Self> {
        let mut source = BufReader::new(File::open(path)?);
        let len = source.get_ref().metadata()?.len();
        let mut header = [0; 100];
        source.read_exact(&mut header)?;
        if &header[..16] != SQLITE_MAGIC {
            return Err(Error::Invalid(
                "expected a plaintext SQLite database".into(),
            ));
        }
        let size = page_size(&header)?;
        let pages = u32::from_be_bytes(header[28..32].try_into().unwrap());
        let encoding = u32::from_be_bytes(header[56..60].try_into().unwrap());
        if len != u64::from(pages) * size as u64 || pages == 0 || encoding > 1 {
            return Err(Error::Invalid(
                "expected a complete UTF-8 SQLite snapshot".into(),
            ));
        }
        source.rewind()?;
        let local = turso::Builder::new_local(
            path.to_str()
                .ok_or_else(|| Error::Invalid("expected a UTF-8 snapshot path".into()))?,
        )
        .read_only(true)
        .build()
        .await?;
        let conn = local.connect()?;
        let mut check = conn.query("PRAGMA integrity_check", ()).await?;
        if !matches!(check.next().await?, Some(row) if row.get::<String>(0)? == "ok") {
            return Err(Error::Invalid("SQLite integrity check failed".into()));
        }
        Ok(Self {
            source,
            crypto: EncryptionContext::new(CIPHER, &EncryptionKey::new_256(key), size)?,
            page: vec![0; size],
            len,
            pages,
            done: 0,
        })
    }

    fn next_range(&mut self) -> Result<Option<Bytes>> {
        if self.done == self.pages {
            return Ok(None);
        }
        let mut range = Vec::with_capacity(patch::CHECKPOINT_RANGE as usize);
        let tail = self.page.len() - CIPHER.metadata_size();
        while self.done < self.pages && range.len() < patch::CHECKPOINT_RANGE as usize {
            self.source.read_exact(&mut self.page)?;
            self.page[tail..].fill(0);
            self.done += 1;
            range.extend(self.crypto.encrypt_page(&self.page, self.done as usize)?);
        }
        Ok(Some(Bytes::from(range)))
    }
}

fn new_record() -> Record {
    Record {
        receipt: Receipt {
            revision: 1,
            id: Uuid::new_v4(),
        },

        sha256: [0; 32],
        payload: Payload::Checkpoint,
        ranges: None,
    }
}

fn part_size(len: u64) -> Result<usize> {
    // All parts except the last have equal length and align to whole ranges.
    // S3 permits at most 10,000 parts.
    let size = (len.div_ceil(10_000 * patch::CHECKPOINT_RANGE) * patch::CHECKPOINT_RANGE)
        .max(10 * 1024 * 1024);
    usize::try_from(size).map_err(|_| Error::Invalid("snapshot too large for this host".into()))
}

#[derive(Default)]
struct Digests {
    whole: Sha256,
    ranges: Vec<u8>,
}

impl Digests {
    fn update(&mut self, range: &[u8]) {
        self.whole.update(range);
        self.ranges.extend_from_slice(&Sha256::digest(range));
    }

    fn finish(self, db: &Database, record: &mut Record, len: u64) {
        record.sha256 = self.whole.finalize().into();
        record.ranges = Some(patch::manifest_from_hashes(db, record, len, &self.ranges));
    }
}

impl Database {
    /// Import an immutable, standalone SQLite file. Journal-backed destinations
    /// require a normalized snapshot with 28 reserved bytes per page. Native
    /// destinations accept stock SQLite rowid tables and their indexes, triggers
    /// and views. Unsupported schemas fail before publication.
    /// Concurrent initializers compete for the first commit slot.
    pub async fn import_sqlite_snapshot(&self, path: &Path) -> Result<Receipt> {
        if self.native_primary.is_some() {
            return super::native::import(self, path, None).await;
        }
        if self.read_only {
            return Err(Error::ReadOnly);
        }
        self.check_import_destination().await?;
        let mut snapshot = Snapshot::open(path, self.key).await?;
        let mut record = new_record();
        self.claim_direct_storage().await?;
        self.track_upload(&record).await?;
        if let Some(local) = self.local_object(&record.path(&self.prefix))? {
            let (digests, len) = tokio::task::spawn_blocking(move || -> Result<_> {
                let mut staging = local.stage()?;
                let mut digests = Digests::default();
                while let Some(range) = snapshot.next_range()? {
                    digests.update(&range);
                    staging.write_all(&range)?;
                }
                local.install(staging)?;
                Ok((digests, snapshot.len))
            })
            .await
            .map_err(object_store::Error::from)??;
            digests.finish(self, &mut record, len);
            return self.publish_import(record).await;
        }
        let mut upload = BufWriter::with_capacity(
            self.store.clone(),
            record.path(&self.prefix),
            part_size(snapshot.len)?,
        );
        let mut digests = Digests::default();
        let staged = async {
            while let Some(range) = snapshot.next_range()? {
                digests.update(&range);
                upload.put(range).await?;
            }
            Result::Ok(())
        }
        .await;
        if let Err(err) = staged {
            upload.abort().await?;
            return Err(err);
        }
        upload.shutdown().await?;
        digests.finish(self, &mut record, snapshot.len);
        self.publish_import(record).await
    }

    async fn publish_import(&self, record: Record) -> Result<Receipt> {
        PreparedCommit {
            db: self.clone(),

            record,
        }
        .publish()
        .await
    }
}
