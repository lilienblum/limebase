//! Durable transfer state for one locked CLI workspace. Parts name the same
//! encrypted bytes across retries, including after an ambiguous S3 response.
use object_store::ObjectStoreExt;
use std::fs::{self, File, OpenOptions};
use std::io::{BufWriter, Read, Seek, SeekFrom, Write};
use std::path::Path;

use bytes::Bytes;
use futures_util::TryStreamExt;
use hmac::{Hmac, KeyInit, Mac};
use object_store::multipart::{MultipartStore, PartId};
use object_store::path::Path as ObjectPath;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::{Digests, Snapshot, new_record, part_size};
use crate::sqlite_file::stage_exists;
use object_store::PutMode;

use crate::{Database, Error, Receipt, Record, Result, patch::CHECKPOINT_RANGE};

const CIPHERTEXT: &str = "encrypted-checkpoint";
const MANIFEST: &str = "import-record";
const UPLOAD: &str = "multipart-state";

fn invalid(msg: &str) -> Error {
    Error::Invalid(format!("resumable import: {msg}"))
}

struct Journal<'a> {
    db: &'a Database,
    dir: &'a Path,
}

impl Journal<'_> {
    fn mac(&self, file: &str, receipt: Option<Receipt>) -> Hmac<Sha256> {
        let mut mac = Hmac::<Sha256>::new_from_slice(&self.db.key).expect("32-byte key");
        mac.update(b"limebase/sqlite-import/v1\0");
        mac.update(file.as_bytes());
        mac.update(&[0]);
        if let Some(receipt) = receipt {
            mac.update(receipt.id.as_bytes());
        }
        mac.update(self.db.prefix.as_ref().as_bytes());
        mac.update(&[0]);
        mac
    }

    fn read(&self, file: &str, receipt: Option<Receipt>) -> Result<Option<Vec<u8>>> {
        let path = self.dir.join(file);
        if !stage_exists(&path)? {
            return Ok(None);
        }
        let bytes = fs::read(path)?;
        let end = bytes
            .len()
            .checked_sub(32)
            .ok_or_else(|| invalid("truncated transfer state"))?;
        let mut mac = self.mac(file, receipt);
        mac.update(&bytes[..end]);
        mac.verify_slice(&bytes[end..])
            .map_err(|_| invalid("invalid transfer state checksum or key"))?;
        let mut bytes = bytes;
        bytes.truncate(end);
        Ok(Some(bytes))
    }

    fn save(&self, file: &str, receipt: Option<Receipt>, data: &[u8]) -> Result<()> {
        let next = self.dir.join("import-journal.next");
        stage_exists(&next)?;
        let mut writer = File::create(&next)?;
        let mut mac = self.mac(file, receipt);
        mac.update(data);
        writer.write_all(data)?;
        writer.write_all(&mac.finalize().into_bytes())?;
        writer.sync_all()?;
        drop(writer);
        fs::rename(next, self.dir.join(file))?;
        #[cfg(unix)]
        File::open(self.dir)?.sync_all()?;
        Ok(())
    }

    async fn prepare(&self, path: &Path) -> Result<Record> {
        let mut snapshot = Snapshot::open(path, self.db.key).await?;
        let path = self.dir.join(CIPHERTEXT);
        stage_exists(&path)?;
        let mut output = BufWriter::with_capacity(256 * 1024, File::create(path)?);
        let mut digests = Digests::default();
        while let Some(range) = snapshot.next_range()? {
            output.write_all(&range)?;
            digests.update(&range);
        }
        output.flush()?;
        output.get_ref().sync_all()?;
        let mut record = new_record();
        digests.finish(self.db, &mut record, snapshot.len);
        self.save(MANIFEST, None, &record.encode()?)?;
        Ok(record)
    }
}

// The signed manifest lets us verify just the file regions needed for this
// attempt. Previously accepted S3 parts do not require further disk reads.
struct Image {
    file: File,
    len: u64,
    hashes: Vec<u8>,
}

impl Image {
    fn open(dir: &Path, record: &Record) -> Result<Self> {
        let path = dir.join(CIPHERTEXT);
        stage_exists(&path)?;
        let file = File::open(path)?;
        let len = file.metadata()?.len();
        let hashes = match &record.ranges {
            Some(map) if map.len == len => map.hashes.to_vec(),
            _ => return Err(invalid("staged image length changed")),
        };
        if hashes.len() as u64 != len.div_ceil(CHECKPOINT_RANGE) * 32 {
            return Err(invalid("bad range manifest length"));
        }
        Ok(Self { file, len, hashes })
    }

    fn verify(&self, offset: u64, bytes: &[u8]) -> Result<()> {
        let start = (offset / CHECKPOINT_RANGE) as usize;
        for (i, chunk) in bytes.chunks(CHECKPOINT_RANGE as usize).enumerate() {
            let hash = (start + i) * 32;
            if Sha256::digest(chunk)[..] != self.hashes[hash..hash + 32] {
                return Err(invalid(
                    "staged or transferred data failed checksum verification",
                ));
            }
        }
        Ok(())
    }

    fn read(&mut self, offset: u64, capacity: usize) -> Result<Bytes> {
        let n = (self.len - offset).min(capacity as u64) as usize;
        let mut buf = vec![0; n];
        self.file.seek(SeekFrom::Start(offset))?;
        self.file.read_exact(&mut buf)?;
        self.verify(offset, &buf)?;
        Ok(buf.into())
    }

    // The unique object is invisible to SQL until the commit slot is created.
    // Validate its durable prefix, then repair any torn or incomplete tail
    // from the authenticated staged bytes before the commit becomes visible.
    fn install_local(&mut self, object: &crate::local_publication::LocalObject) -> Result<()> {
        let path = &object.path;
        let dir = path.parent().ok_or_else(|| invalid("no image directory"))?;
        fs::create_dir_all(dir)?;
        stage_exists(path)?;
        let mut output = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(path)?;
        let end = output.metadata()?.len();
        if end > self.len {
            return Err(invalid("destination image is too large"));
        }
        let mut offset = 0;
        let keep = if end == self.len {
            end
        } else {
            end / CHECKPOINT_RANGE * CHECKPOINT_RANGE
        };
        let mut buf = vec![0; (4 * 1024 * 1024).min(self.len) as usize];
        while offset < keep {
            let n = (keep - offset).min(buf.len() as u64) as usize;
            output.read_exact(&mut buf[..n])?;
            if self.verify(offset, &buf[..n]).is_err() {
                output.seek(SeekFrom::Start(offset))?;
                break;
            }
            offset += n as u64;
        }
        while offset < self.len {
            let bytes = self.read(offset, buf.len())?;
            output.write_all(&bytes)?;
            offset += bytes.len() as u64;
        }
        object.sync_installed(&output)?;
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
struct Upload {
    id: String,
    parts: Vec<String>,
}

impl Upload {
    fn load(journal: &Journal<'_>, receipt: Receipt) -> Result<Option<Self>> {
        journal
            .read(UPLOAD, Some(receipt))?
            .map(|bytes| {
                serde_json::from_slice(&bytes).map_err(|_| invalid("bad multipart journal"))
            })
            .transpose()
    }

    fn save(&self, journal: &Journal<'_>, receipt: Receipt) -> Result<()> {
        journal.save(
            UPLOAD,
            Some(receipt),
            &serde_json::to_vec(self).map_err(|e| invalid(&e.to_string()))?,
        )
    }
}

impl Database {
    /// Resume an import from an immutable normalized SQLite snapshot. The caller
    /// exclusively locks a private workspace bound to this store, input and key.
    /// Journal-backed S3 imports require the multipart interface of the same store.
    /// Native and local destinations use the locked workspace directly.
    /// Keep the workspace through errors. Remove it only after acknowledgment.
    pub async fn import_sqlite_resumable(
        &self,
        snapshot: &Path,
        state_dir: &Path,
        multipart: Option<&dyn MultipartStore>,
    ) -> Result<Receipt> {
        if self.native_primary.is_some() {
            return crate::sqlite_file::native::import(self, snapshot, Some(state_dir)).await;
        }
        if self.read_only {
            return Err(Error::ReadOnly);
        }
        let journal = Journal {
            db: self,
            dir: state_dir,
        };
        let saved = journal.read(MANIFEST, None)?;
        if saved.is_none() && stage_exists(&state_dir.join(UPLOAD))? {
            return Err(invalid(
                "missing import record for an existing multipart upload",
            ));
        }
        let prepared = saved
            .as_deref()
            .map(|bytes| Record::decode(bytes, 1))
            .transpose()?;
        if let Some(winner) = self.record(1).await? {
            self.claim_direct_storage().await?;
            if let Some(record) = &prepared
                && record.receipt == winner.receipt
            {
                if record.sha256 != winner.sha256 {
                    return Err(invalid("published slot has an unexpected checksum"));
                }
                self.confirm_local_object(&self.record_path(1)).await?;
                return Ok(winner.receipt);
            }
            if let Some(record) = &prepared
                && let Some(upload) = Upload::load(&journal, record.receipt)?
            {
                let store = multipart.ok_or_else(|| {
                    invalid("a multipart handle is required to abort the losing upload")
                })?;
                // The observed first slot is immutable. Only abort the losing
                // receipt's authenticated upload; a failed abort is retryable.
                match store
                    .abort_multipart(&record.path(&self.prefix), &upload.id)
                    .await
                {
                    Ok(()) | Err(object_store::Error::NotFound { .. }) => (),
                    Err(err) => return Err(err.into()),
                }
            }
            return Err(Error::Conflict(1));
        }
        self.check_import_destination().await?;
        let record = match prepared {
            Some(record) => record,
            None => journal.prepare(snapshot).await?,
        };
        let mut image = Image::open(state_dir, &record)?;
        self.claim_direct_storage().await?;
        self.ensure_import_intent(&record).await?;
        let path = record.path(&self.prefix);
        if let Some(local) = self.local_object(&path)? {
            image.install_local(&local)?;
        } else {
            let store = multipart
                .ok_or_else(|| invalid("a multipart-capable storage handle is required"))?;
            self.upload_image(&journal, &record, &path, &mut image, store)
                .await?;
        }
        self.publish_import(record).await
    }

    // A process may have died after CompleteMultipartUpload or the one-part
    // PUT succeeded. Check the bytes before publishing a pre-existing object.
    async fn completed_image(&self, path: &ObjectPath, record: &Record, len: u64) -> Result<bool> {
        let result = match self.store.get(path).await {
            Ok(result) => result,
            Err(object_store::Error::NotFound { .. }) => return Ok(false),
            Err(e) => return Err(e.into()),
        };
        if result.meta.size != len {
            return Err(invalid("completed image has wrong length"));
        }
        let mut digest = Sha256::new();
        let mut stream = result.into_stream();
        while let Some(bytes) = stream.try_next().await? {
            digest.update(bytes);
        }
        if digest.finalize()[..] != record.sha256 {
            return Err(invalid("completed image has wrong checksum"));
        }
        Ok(true)
    }

    async fn upload_image(
        &self,
        journal: &Journal<'_>,
        record: &Record,
        path: &ObjectPath,
        image: &mut Image,
        store: &dyn MultipartStore,
    ) -> Result<()> {
        if self.completed_image(path, record, image.len).await? {
            return Ok(());
        }
        let size = part_size(image.len)?;
        if image.len <= size as u64 {
            self.store
                .put_opts(path, image.read(0, size)?.into(), PutMode::Create.into())
                .await?;
            return Ok(());
        }
        let total = image.len.div_ceil(size as u64) as usize;
        let mut saved = Upload::load(journal, record.receipt)?;
        // If a lifecycle rule expired an old upload, start a new one. Never
        // discard an upload because of a timeout, denied access or other error.
        loop {
            let resumed = saved.is_some();
            let mut upload = match saved.take() {
                Some(progress) => progress,
                None => {
                    let new = Upload {
                        id: store.create_multipart(path).await?,
                        parts: Vec::new(),
                    };
                    if let Err(err) = new.save(journal, record.receipt) {
                        let _ = store.abort_multipart(path, &new.id).await;
                        return Err(err);
                    }
                    new
                }
            };
            if upload.parts.len() > total {
                return Err(invalid("invalid multipart part count"));
            }
            let result = async {
                for i in upload.parts.len()..total {
                    let bytes = image.read(i as u64 * size as u64, size)?;
                    let part = store.put_part(path, &upload.id, i, bytes.into()).await?;
                    upload.parts.push(part.content_id);
                    upload.save(journal, record.receipt)?;
                }
                let parts = upload
                    .parts
                    .into_iter()
                    .map(|content_id| PartId { content_id })
                    .collect();
                store.complete_multipart(path, &upload.id, parts).await?;
                // The caller supplies the multipart interface separately from
                // the authoritative store. Confirm visibility before slot one.
                if self.store.head(path).await?.size != image.len {
                    return Err(invalid("completed image has wrong length"));
                }
                Result::Ok(())
            }
            .await;
            match result {
                Err(Error::Storage(object_store::Error::NotFound { .. })) if resumed => {
                    if self.completed_image(path, record, image.len).await? {
                        return Ok(());
                    }
                }
                outcome => return outcome,
            }
        }
    }
}

#[cfg(test)]
mod tests;
