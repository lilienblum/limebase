//! Build a full local image at an existing receipt without adding a publication.
use super::LocalObject;
use crate::{
    Database, Error, History, Receipt, Record, Result,
    checkpoint_blocks::{self, RANGES_PER_BLOCK},
    patch::{self, CHECKPOINT_RANGE},
    storage::{Payload, RangeMap},
};
use bytes::Bytes;
use object_store::path::Path;
use sha2::{Digest, Sha256};
use std::{fs::File, io, sync::Arc};
use tempfile::NamedTempFile;
use tokio::io::AsyncWriteExt;

const CHUNK_BYTES: usize = 256 * 1024;
const _: () = assert!(CHUNK_BYTES.is_multiple_of(CHECKPOINT_RANGE as usize));

struct Staging {
    object: LocalObject,
    temp: NamedTempFile,
    writer: tokio::fs::File,
    digest: Sha256,
    intent: Arc<File>,
}

impl Staging {
    async fn new(db: &Database, key: &Path, receipt: Receipt, intent: Arc<File>) -> Result<Self> {
        let object = db
            .local_object(key)?
            .ok_or_else(|| Error::Invalid("local checkpoint requires a disk".into()))?;
        let disk_lock = db.fixed_disk_lock.clone();
        let tmp = db
            .prefix
            .child(super::checkpoint_cleanup::STAGING)
            .child(receipt.id.to_string())
            .child("temp");
        let (temp, intent) = db
            .local_object(&tmp)?
            .expect("local image")
            .blocking(move |o| {
                let _disk_lock = disk_lock;
                Ok((o.stage()?, intent))
            })
            .await?;
        let writer = tokio::fs::File::from_std(temp.as_file().try_clone()?);
        Ok(Self {
            object,
            temp,
            writer,
            digest: Sha256::new(),
            intent,
        })
    }

    async fn append(&mut self, bytes: &[u8]) -> Result<()> {
        self.writer.write_all(bytes).await?;
        self.digest.update(bytes);
        Ok(())
    }

    async fn install(mut self, db: &Database) -> Result<[u8; 32]> {
        self.writer.flush().await?;
        drop(self.writer);
        let expected: [u8; 32] = self.digest.finalize().into();
        let lock = db.fixed_disk_lock.clone();
        self.object
            .blocking(move |object| {
                let _lock = lock;
                let _intent = self.intent;
                std::fs::create_dir_all(object.path.parent().expect("image parent"))?;
                object.install_matching(self.temp, expected)
            })
            .await?;
        Ok(expected)
    }
}

impl Database {
    /// Verify the bytes actually present on disk before advancing recovery.
    /// The root holds one digest per 8 MiB of image, and only one encoded
    /// index block needs to be resident at a time.
    pub(super) async fn verify_local_checkpoint_index(&self, record: &Record) -> Result<()> {
        use std::io::Read;
        let Some(map) = record.ranges.as_ref().filter(|map| !map.blocks.is_empty()) else {
            return Ok(());
        };
        map.verify_root(self, record)?;
        let digests = map.blocks.clone();
        let ranges = map.len.div_ceil(CHECKPOINT_RANGE);
        let object = self
            .local_object(&checkpoint_blocks::pack_path(self, record.receipt))?
            .ok_or_else(|| Error::Invalid("local checkpoint requires a disk".into()))?;
        let disk_lock = self.fixed_disk_lock.clone();
        object
            .blocking(move |object| {
                let _disk_lock = disk_lock;
                let mut file = io::BufReader::new(File::open(&object.path)?);
                let mut block = vec![0; checkpoint_blocks::encoded_len(RANGES_PER_BLOCK * 32)];
                let invalid =
                    || io::Error::new(io::ErrorKind::InvalidData, "invalid local checkpoint index");
                for (i, digest) in digests.chunks_exact(32).enumerate() {
                    let remaining = ranges - i as u64 * RANGES_PER_BLOCK as u64;
                    let len = checkpoint_blocks::encoded_len(
                        remaining.min(RANGES_PER_BLOCK as u64) as usize * 32,
                    );
                    file.read_exact(&mut block[..len])?;
                    if Sha256::digest(&block[..len]).as_slice() != digest {
                        return Err(invalid());
                    }
                }
                if file.read(&mut block[..1])? != 0 {
                    return Err(invalid());
                }
                Ok(())
            })
            .await?;
        Ok(())
    }

    pub(crate) async fn materialize_retention_image(&self, target: Receipt) -> Result<Record> {
        if target.revision == 0 || self.local_store.is_none() {
            return Err(Error::Invalid(
                "local checkpoint requires a committed disk revision".into(),
            ));
        }
        let mut history = History::default();
        if let Some(base) = self.retention_base().await? {
            if base.receipt.revision > target.revision {
                return Err(Error::Invalid(
                    "checkpoint target precedes retained history".into(),
                ));
            }
            history = History::from_retention(base)?;
        }
        let _pin = super::JournalPin::new(self, history.revision(), target.revision);
        self.scan_through(&mut history, target.revision).await?;
        let last = history
            .last()
            .filter(|r| r.receipt == target)
            .ok_or_else(|| {
                Error::Invalid("journal does not contain the checkpoint target".into())
            })?;
        if last.is_checkpoint() {
            return Ok(last.clone());
        }
        let intent = self.claim_retention_image(last).await?;
        let base = history
            .checkpoint_record()
            .ok_or_else(|| Error::Invalid("missing checkpoint base".into()))?;
        let map = base
            .ranges
            .as_ref()
            .ok_or_else(|| Error::Invalid("missing checkpoint range map".into()))?;
        let image = crate::paged::open("retention", self, base, map, &history)?;
        let file = image.patch_file.as_ref().expect("paged image");
        let len = image.file.size()?;
        let mut record = Record {
            receipt: target,
            payload: Payload::Checkpoint,
            sha256: [0; 32],
            ranges: None,
        };
        let mut payload =
            Staging::new(self, &record.path(&self.prefix), target, intent.clone()).await?;
        let mut pack = if len.div_ceil(CHECKPOINT_RANGE) > RANGES_PER_BLOCK as u64 {
            Some(
                Staging::new(
                    self,
                    &checkpoint_blocks::pack_path(self, target),
                    target,
                    intent.clone(),
                )
                .await?,
            )
        } else {
            None
        };
        let mut blocks = Vec::new();
        let mut hashes = Vec::with_capacity(RANGES_PER_BLOCK * 32);
        let mut inline = crate::paged::ExportInlineCache::default();
        let mut pos = 0;
        while pos < len {
            let size = (len - pos).min(CHUNK_BYTES as u64) as usize;
            let bytes = file
                .export_chunk(&image, pos, size, Some(&mut inline))
                .await?;
            if bytes.len() != size {
                return Err(Error::Invalid("short local checkpoint read".into()));
            }
            payload.append(&bytes).await?;
            for range in bytes.chunks(CHECKPOINT_RANGE as usize) {
                hashes.extend_from_slice(&Sha256::digest(range));
                pos += range.len() as u64;
                if let Some(pack) = &mut pack
                    && (hashes.len() == RANGES_PER_BLOCK * 32 || pos == len)
                {
                    let (leaf, digest) =
                        checkpoint_blocks::build_pack(&Bytes::copy_from_slice(&hashes));
                    pack.append(&leaf).await?;
                    blocks.extend_from_slice(&digest);
                    hashes.clear();
                }
            }
        }
        #[cfg(test)]
        assert_eq!(image.resident_bytes()?, 0, "copy hydrated the source image");
        record.sha256 = payload.install(self).await?;
        record.ranges = Some(if let Some(pack) = pack {
            pack.install(self).await?;
            RangeMap::from_blocks(self, &record, len, blocks.into())?
        } else {
            patch::manifest_from_hashes(self, &record, len, &hashes)
        });
        Ok(record)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn export_reuses_verified_inline_records_across_page_boundaries() -> Result<()> {
        let root = tempfile::tempdir()?;
        let storage = Arc::new(crate::open_local_store(root.path())?);
        let db = Database::new_local(storage, "shop".into(), [17; 32]).with_paged_checkpoints();
        let setup = db.begin().await?;
        setup
            .execute("CREATE TABLE items(id INTEGER PRIMARY KEY, body BLOB)", ())
            .await?;
        setup
            .execute(
                "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<50)
            INSERT INTO items SELECT i, zeroblob(3000) FROM n",
                (),
            )
            .await?;
        setup.commit().await?;
        for sql in [
            "UPDATE items SET body=randomblob(3000) WHERE id BETWEEN 4 AND 9",
            "UPDATE items SET body=randomblob(3000) WHERE id BETWEEN 20 AND 25",
            "UPDATE items SET body=randomblob(3000) WHERE id BETWEEN 41 AND 45",
        ] {
            let receipt = db.execute(sql, ()).await?;
            let record = db.record(receipt.revision).await?.unwrap();
            assert!(record.inline_payload().unwrap().len() >= 4 * patch::RANGE as usize);
        }
        let mut history = History::default();
        db.scan_through(&mut history, 4).await?;
        let base = history.checkpoint_record().unwrap();
        let image =
            crate::paged::open("export", &db, base, base.ranges.as_ref().unwrap(), &history)?;
        let file = image.patch_file.as_ref().unwrap();
        let len = image.file.size()? as usize;
        let expected = file.export_chunk(&image, 0, len, None).await?;
        let mut cache = crate::paged::ExportInlineCache::default();
        for pos in (0..len).step_by(patch::RANGE as usize) {
            let size = patch::RANGE as usize;
            let bytes = file
                .export_chunk(&image, pos as u64, size, Some(&mut cache))
                .await?;
            assert_eq!(bytes, expected[pos..pos + size]);
        }
        // Each earlier publication was read once; the tip was already pinned.
        assert_eq!(cache.record_reads, 2);
        // Even with the journal moved away, those disk reads are sufficient for
        // every page in the exported image, including a later full-width chunk.
        let journal = db.local_object(&db.canonical_record_path(1))?.unwrap();
        std::fs::rename(&journal.path, root.path().join("saved-journal"))?;
        assert_eq!(
            file.export_chunk(&image, 0, len, Some(&mut cache)).await?,
            expected
        );
        assert_eq!(cache.record_reads, 2);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn checkpoint_streams_an_exact_older_snapshot_with_a_multiblock_range_index() -> Result<()>
    {
        let root = tempfile::tempdir()?;
        let mut db = Database::new_local(
            Arc::new(crate::open_local_store(root.path())?),
            "shop".into(),
            [17; 32],
        )
        .with_paged_checkpoints();
        db.retention_checkpoint = Some(Arc::default());
        let first = db.begin().await?;
        first
            .execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body BLOB)", ())
            .await?;
        first.execute("INSERT INTO docs VALUES(1, zeroblob(3000)),(2, zeroblob(9437184)),(3, zeroblob(3000))", ()).await?;
        let base = first.commit().await?;
        let canonical_base = db.record(base.revision).await?.unwrap();
        assert!(db.materialize_retention_image(base).await? == canonical_base);
        let target = db
            .execute("UPDATE docs SET body='pinned' WHERE id IN (1,3)", ())
            .await?;
        let patch = db.record(target.revision).await?.unwrap();
        assert!(patch.is_patch());
        let newest = db
            .execute("UPDATE docs SET body='later' WHERE id=3", ())
            .await?;

        let record = db.materialize_retention_image(target).await?;
        assert!(record.is_checkpoint());
        assert_eq!(record.receipt, target);
        let map = record.ranges.as_ref().unwrap();
        assert!(map.blocks.len() >= 64);
        assert!(map.len > 32 * CHUNK_BYTES as u64);
        assert!(db.verified_index_pack(&record).await?.is_some());
        assert!(db.materialize_retention_image(target).await? == record);
        assert!(db.record(target.revision).await?.unwrap() == patch);
        assert_eq!(db.committed_head().await?, Some(newest));

        let mut reconstructed = History::default();
        reconstructed.push(record)?;
        let mut view = db.clone();
        view.pinned_history = Some(Arc::new(reconstructed));
        let tx = view.begin().await?;
        let mut rows = tx
            .query("SELECT body FROM docs WHERE id IN (1,3) ORDER BY id", ())
            .await?;
        assert_eq!(rows.next().await?.unwrap().get::<String>(0)?, "pinned");
        assert_eq!(rows.next().await?.unwrap().get::<String>(0)?, "pinned");
        let mut tail = tx
            .query("SELECT hex(substr(body,-8)) FROM docs WHERE id=2", ())
            .await?;
        assert_eq!(
            tail.next().await?.unwrap().get::<String>(0)?,
            "0000000000000000"
        );
        assert!(
            db.materialize_retention_image(Receipt {
                id: uuid::Uuid::new_v4(),
                ..target
            })
            .await
            .is_err()
        );
        let path = db
            .local_object(&checkpoint_blocks::pack_path(&db, target))?
            .unwrap()
            .path;
        let mut pack = std::fs::read(&path)?;
        let canonical = view.pinned_history.as_ref().unwrap().last().unwrap();
        db.verify_local_checkpoint_index(canonical).await?;
        *pack.last_mut().unwrap() ^= 1;
        std::fs::write(&path, pack)?;
        assert!(db.verify_local_checkpoint_index(canonical).await.is_err());
        Ok(())
    }
}
