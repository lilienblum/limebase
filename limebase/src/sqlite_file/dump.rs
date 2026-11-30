//! A pinned checkpoint and tip identify the immutable revision across retries.
//! Only complete 4 MiB plaintext chunks with a matching keyed tag are reused.
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::Path;

use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use turso::core::{EncryptionContext, EncryptionKey};

use super::{CIPHER, page_size, stage_exists};
use crate::{Database, Error, History, Receipt, Result, Transaction};

const CHUNK: u64 = 4 * 1024 * 1024;
const TAG_LEN: usize = 32;

#[derive(Serialize, Deserialize)]
struct Pin {
    checkpoint: Receipt,
    tip: Receipt,
}

fn signer(db: &Database, domain: &[u8]) -> Hmac<Sha256> {
    let mut mac = Hmac::new_from_slice(&db.key).expect("32-byte key");
    mac.update(domain);
    mac.update(&(db.prefix.as_ref().len() as u64).to_be_bytes());
    mac.update(db.prefix.as_ref().as_bytes());
    mac
}

impl Pin {
    fn read(db: &Database, path: &Path) -> Result<Option<Self>> {
        if !stage_exists(path)? {
            return Ok(None);
        }
        let file = File::open(path)?;
        let invalid = || Error::Invalid("invalid dump revision file".into());
        let mut bytes = Vec::new();
        file.take(1025).read_to_end(&mut bytes)?;
        if !(TAG_LEN..=1024).contains(&bytes.len()) {
            return Err(invalid());
        }
        let (content, tag) = bytes.split_at(bytes.len() - TAG_LEN);
        let mut mac = signer(db, b"limebase/dump-pin/v1\0");
        mac.update(content);
        mac.verify_slice(tag).map_err(|_| invalid())?;
        serde_json::from_slice(content)
            .map(Some)
            .map_err(|_| invalid())
    }

    fn save(&self, db: &Database, dir: &Path) -> Result<()> {
        let bytes = serde_json::to_vec(self).map_err(std::io::Error::other)?;
        let mut mac = signer(db, b"limebase/dump-pin/v1\0");
        mac.update(&bytes);
        let tmp = dir.join("dump.pin.next");
        let mut file = open_stage(&tmp)?;
        file.set_len(0)?;
        file.write_all(&bytes)?;
        file.write_all(&mac.finalize().into_bytes())?;
        file.sync_all()?;
        drop(file);
        fs::rename(tmp, dir.join("dump.pin"))?;
        #[cfg(unix)]
        File::open(dir)?.sync_all()?;
        Ok(())
    }

    async fn history(&self, db: &Database, captured: History) -> Result<History> {
        let missing = || Error::Invalid("pinned dump revision is missing or has changed".into());
        if db
            .pinned_history
            .as_ref()
            .is_some_and(|h| h.revision() < self.tip.revision)
        {
            return Err(missing());
        }
        let mut history = History::default();
        if captured.last().is_some()
            && captured.revision() <= self.tip.revision
            && db.stored_receipt_at(self.checkpoint.revision).await? == Some(self.checkpoint)
        {
            history = captured;
        }
        if history.last().is_none() {
            let base = db
                .record(self.checkpoint.revision)
                .await?
                .filter(|r| r.receipt == self.checkpoint)
                .ok_or_else(missing)?;
            // A resumed dump can name an auxiliary image that has since retired.
            // Replay the canonical history to its pinned tip in that case.
            if base.is_checkpoint() {
                history.push(base)?;
            }
        }
        db.scan_through(&mut history, self.tip.revision).await?;
        if history.last().map(|record| record.receipt) != Some(self.tip) {
            return Err(missing());
        }
        Ok(history)
    }
}

struct Dump {
    tx: Transaction,
    crypto: EncryptionContext,
    page_size: usize,
    len: u64,
}

impl Dump {
    async fn open(tx: Transaction) -> Result<Self> {
        tx.connection.execute("ROLLBACK", ()).await?;
        Self::from_private_image(tx).await
    }

    async fn from_private_image(tx: Transaction) -> Result<Self> {
        tx.checkpoint_wal().await?;
        let image = &tx.image;
        let len = image.file.size()?;
        let header = image.read_chunk(&image.file, 0, 100)?;
        let page_size = page_size(header.as_slice())?;
        if !len.is_multiple_of(page_size as u64) {
            return Err(Error::Invalid("partial SQLite page".into()));
        }
        let crypto = EncryptionContext::new(CIPHER, &EncryptionKey::new_256(tx.db.key), page_size)?;
        Ok(Self {
            tx,
            crypto,
            page_size,
            len,
        })
    }

    async fn write_chunk(&self, mut offset: u64, end: u64, out: &mut impl Write) -> Result<()> {
        let image = &self.tx.image;
        while offset < end {
            let n = (end - offset) as usize;
            let block = if let Some(file) = &image.patch_file {
                file.export_chunk(image, offset, n, None).await?
            } else {
                image
                    .read_chunk(&image.file, offset, n)?
                    .as_slice()
                    .to_vec()
            };
            for page in block.chunks_exact(self.page_size) {
                // The page containing SQLite's lock byte may be an unencrypted hole.
                if offset == 0x4000_0000 {
                    out.write_all(&vec![0; self.page_size])?;
                } else {
                    let id = (offset / self.page_size as u64 + 1) as usize;
                    let mut plain = self.crypto.decrypt_page(page, id)?;
                    if id == 1 {
                        // A read-only SQLite client can open the dump without WAL sidecars.
                        plain[18..20].copy_from_slice(&[1, 1]);
                    }
                    out.write_all(&plain)?;
                }
                offset += self.page_size as u64;
            }
        }
        Ok(())
    }
}

fn open_stage(path: &Path) -> Result<File> {
    stage_exists(path)?;
    let mut options = OpenOptions::new();
    options.create(true).truncate(false).read(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    Ok(options.open(path)?)
}

impl Database {
    #[cfg(feature = "cluster")]
    async fn pin_dump_history(
        &self,
    ) -> Result<(Option<crate::local_publication::JournalPin>, History)> {
        use crate::local_publication::JournalPin;
        // An explicit receipt cannot advance if a newer checkpoint is installed
        // during lookup. Capture its image and protect the tail in one open.
        let opening = JournalPin::new(self, 0, u64::MAX);
        let Some(base) = self.retention_base().await? else {
            return Ok((opening, History::default()));
        };
        let tail = JournalPin::new(self, base.receipt.revision, u64::MAX);
        drop(opening);
        Ok((tail, History::from_retention(base)?))
    }

    /// Write a standalone, plaintext SQLite file from a single committed revision.
    /// No changes are published. Discard the output if any read or verification fails.
    pub async fn dump_sqlite(&self, output: &mut impl Write) -> Result<Receipt> {
        let tx = self.begin().await?;
        let receipt = tx
            .parent
            .ok_or_else(|| Error::Invalid("database has no committed revision".into()))?;
        let dump = Dump::open(tx).await?;
        for offset in (0..dump.len).step_by(CHUNK as usize) {
            dump.write_chunk(offset, (offset + CHUNK).min(dump.len), output)
                .await?;
        }
        output.flush()?;
        Ok(receipt)
    }

    /// Write `dump.sqlite` into an existing, private, exclusively owned state
    /// directory. Reusing the directory resumes the original revision, including
    /// after newer commits. Each retry verifies the saved plaintext on disk.
    pub async fn dump_sqlite_resumable(&self, state_dir: &Path) -> Result<Receipt> {
        let source = self.offline_snapshot().await?;
        #[cfg(feature = "cluster")]
        let (opening, captured) = source.pin_dump_history().await?;
        #[cfg(not(feature = "cluster"))]
        let captured = History::default();
        let (mut history, new_pin) = match Pin::read(self, &state_dir.join("dump.pin"))? {
            Some(pin) => (pin.history(&source, captured).await?, None),
            None => {
                if stage_exists(&state_dir.join("dump.sqlite"))?
                    || stage_exists(&state_dir.join("dump.tags"))?
                {
                    return Err(Error::Invalid(
                        "missing pinned revision for partial dump".into(),
                    ));
                }
                let history = match source.pinned_history.as_deref() {
                    Some(history) => history.clone(),
                    None => self.scan_history(&self.read_cache).await?.1,
                };
                let none = || Error::Invalid("database has no committed revision".into());
                let pin = Pin {
                    checkpoint: history.checkpoint_receipt().ok_or_else(none)?,
                    tip: history.last().ok_or_else(none)?.receipt,
                };
                (history, Some(pin))
            }
        };
        let tx = self.restore_transaction(&mut history).await?;
        #[cfg(feature = "cluster")]
        drop(opening);
        let receipt = tx
            .parent
            .ok_or_else(|| Error::Invalid("database has no committed revision".into()))?;
        let dump = Dump::open(tx).await?;
        if let Some(pin) = new_pin {
            // Verify the key before binding later attempts to this revision.
            dump.write_chunk(0, dump.page_size as u64, &mut std::io::sink())
                .await?;
            pin.save(self, state_dir)?;
        }
        let mut data = open_stage(&state_dir.join("dump.sqlite"))?;
        let mut tags = open_stage(&state_dir.join("dump.tags"))?;
        let data_len = data.metadata()?.len();
        let tags_len = tags.metadata()?.len();
        let mut seed = signer(self, b"limebase/dump-chunk/v1\0");
        seed.update(receipt.id.as_bytes());
        seed.update(&receipt.revision.to_be_bytes());
        let mut block = Vec::with_capacity(CHUNK.min(dump.len) as usize);
        for offset in (0..dump.len).step_by(CHUNK as usize) {
            let end = (offset + CHUNK).min(dump.len);
            let tag_offset = offset / CHUNK * TAG_LEN as u64;
            let mut mac = seed.clone();
            mac.update(&offset.to_be_bytes());
            if end <= data_len && tag_offset + TAG_LEN as u64 <= tags_len {
                let mut tag = [0; TAG_LEN];
                block.resize((end - offset) as usize, 0);
                data.seek(SeekFrom::Start(offset))?;
                data.read_exact(&mut block)?;
                tags.seek(SeekFrom::Start(tag_offset))?;
                tags.read_exact(&mut tag)?;
                let mut verify = mac.clone();
                verify.update(&block);
                if verify.verify_slice(&tag).is_ok() {
                    continue;
                }
            }
            block.clear();
            dump.write_chunk(offset, end, &mut block).await?;
            mac.update(&block);
            data.seek(SeekFrom::Start(offset))?;
            data.write_all(&block)?;
            data.sync_data()?;
            tags.seek(SeekFrom::Start(tag_offset))?;
            tags.write_all(&mac.finalize().into_bytes())?;
            tags.sync_data()?;
        }
        data.set_len(dump.len)?;
        data.sync_all()?;
        Ok(receipt)
    }
}

#[cfg(feature = "http")]
mod sync_snapshot;
#[cfg(feature = "http")]
pub(crate) use sync_snapshot::SyncSnapshot;

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[cfg(feature = "cluster")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn exact_dump_open_keeps_its_image_when_cleanup_overtakes_the_requested_tip() -> Result<()>
    {
        let dir = tempfile::tempdir()?;
        let disk = Arc::new(crate::open_local_store(dir.path())?);
        let mut db =
            Database::new_local(disk.clone(), "shop".into(), [7; 32]).with_paged_checkpoints();
        db.retention_checkpoint = Some(Arc::default());
        let first = db
            .execute(
                "CREATE TABLE cart AS SELECT 1 AS n, randomblob(98304) AS body UNION ALL SELECT 1, NULL",
                (),
            )
            .await?;
        let checkpoint = db
            .execute("UPDATE cart SET n=2 WHERE body IS NULL", ())
            .await?;
        assert!(db.record(checkpoint.revision).await?.unwrap().is_patch());
        db.install_retention_checkpoint(checkpoint).await?;
        let tip = db
            .execute("UPDATE cart SET n=3 WHERE body IS NULL", ())
            .await?;
        let (opening, captured) = db.pin_dump_history().await?;

        let later = db
            .execute("UPDATE cart SET n=4 WHERE body IS NULL", ())
            .await?;
        db.install_retention_checkpoint(later).await?;
        let original_image = db.record(first.revision).await?.unwrap().path(&db.prefix);
        fs::rename(
            disk.path_to_filesystem(&original_image)?,
            dir.path().join("unavailable"),
        )?;
        let mut history = Pin { checkpoint, tip }.history(&db, captured).await?;
        assert_eq!(history.checkpoint_receipt(), Some(checkpoint));
        let tx = db.restore_transaction(&mut history).await?;
        drop(opening);
        let mut rows = tx
            .query("SELECT (SELECT n FROM cart WHERE body IS NULL), length(hex(body)) FROM cart WHERE body IS NOT NULL", ())
            .await?;
        let row = rows.next().await?.unwrap();
        assert_eq!((row.get::<i64>(0)?, row.get::<i64>(1)?), (3, 196608));
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn repair_damaged_plaintext_from_the_pinned_revision() -> Result<()> {
        let db = Database::new(
            Arc::new(object_store::memory::InMemory::new()),
            object_store::path::Path::from("test"),
            [7; 32],
        )
        .with_paged_checkpoints();
        let receipt = db
            .execute("CREATE TABLE notes AS SELECT 'saved' AS body", ())
            .await?;
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("dump.sqlite");
        assert_eq!(db.dump_sqlite_resumable(dir.path()).await?, receipt);
        let expected = fs::read(&path)?;
        db.execute("UPDATE notes SET body = 'newer'", ()).await?;

        // An intact progress record cannot authorize locally corrupted bytes.
        let mut partial = expected.clone();
        partial[0] ^= 0xff;
        partial.push(1);
        fs::write(&path, partial)?;
        assert_eq!(db.dump_sqlite_resumable(dir.path()).await?, receipt);
        assert_eq!(fs::read(&path)?, expected);

        fs::remove_file(dir.path().join("dump.pin"))?;
        assert!(matches!(db.dump_sqlite_resumable(dir.path()).await,
            Err(Error::Invalid(reason)) if reason.contains("missing pinned revision")));
        assert_eq!(fs::read(path)?, expected);
        Ok(())
    }
}
