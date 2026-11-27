//! Address and authenticate a checkpoint's range hashes without loading the full map.
use std::collections::{HashMap, VecDeque};

use bytes::Bytes;
use hmac::{Hmac, Mac};
use object_store::{PutMode, path::Path};
use prost::Message;
use sha2::{Digest, Sha256};

use crate::{Database, Error, Receipt, Record, Result, patch::RANGE, storage::RangeMap};

const RANGES_PER_BLOCK: usize = 128;
const HASH_BYTES: usize = 32;
const FULL_HASHES: usize = RANGES_PER_BLOCK * HASH_BYTES;
const CACHE_BYTES: usize = 1024 * 1024;

#[derive(Message)]
struct CheckpointBlock {
    #[prost(bytes = "bytes", tag = "1")]
    hashes: Bytes,
}

#[derive(Default)]
pub(crate) struct BlockCache {
    entries: HashMap<[u8; 32], Bytes>,
    insertion_order: VecDeque<[u8; 32]>,
    bytes: usize,
}

impl BlockCache {
    fn remember(&mut self, digest: [u8; 32], block: Bytes) {
        if block.len() > CACHE_BYTES || self.entries.contains_key(&digest) {
            return;
        }
        while self.entries.len() >= 256 || self.bytes + block.len() > CACHE_BYTES {
            let oldest = self
                .insertion_order
                .pop_front()
                .expect("nonempty block cache");
            self.bytes -= self.entries.remove(&oldest).expect("cached block").len();
        }
        self.bytes += block.len();
        self.insertion_order.push_back(digest);
        self.entries.insert(digest, block);
    }
}

fn invalid() -> Error {
    Error::Invalid("invalid checkpoint index block or root".into())
}

pub(crate) fn pack_path(db: &Database, checkpoint: Receipt) -> Path {
    db.prefix
        .child("index-blocks")
        .child(checkpoint.id.to_string())
}

fn encoded_len(hashes: usize) -> usize {
    1 + prost::length_delimiter_len(hashes) + hashes
}

fn build_pack(hashes: &Bytes) -> (Bytes, Bytes) {
    let mut pack = Vec::with_capacity(hashes.len() + 3 * hashes.len().div_ceil(FULL_HASHES));
    let mut digests = Vec::with_capacity(HASH_BYTES * hashes.len().div_ceil(FULL_HASHES));
    for start in (0..hashes.len()).step_by(FULL_HASHES) {
        let leaf = CheckpointBlock {
            hashes: hashes.slice(start..hashes.len().min(start + FULL_HASHES)),
        };
        let offset = pack.len();
        leaf.encode(&mut pack).expect("Vec accepts protobuf block");
        digests.extend_from_slice(&Sha256::digest(&pack[offset..]));
    }
    (pack.into(), digests.into())
}

impl RangeMap {
    fn root_mac(&self, db: &Database, record: &Record) -> Hmac<Sha256> {
        let mut mac = Hmac::new_from_slice(&db.key).expect("32-byte key");
        mac.update(b"limebase/checkpoint-blocks/v1\0");
        let prefix = db.prefix.as_ref().as_bytes();
        mac.update(&(prefix.len() as u64).to_be_bytes());
        mac.update(prefix);
        mac.update(&record.receipt.revision.to_be_bytes());
        mac.update(record.receipt.id.as_bytes());
        mac.update(&record.sha256);
        mac.update(&self.len.to_be_bytes());
        mac.update(&self.blocks);
        mac
    }

    pub(crate) fn verify_root(&self, db: &Database, record: &Record) -> Result<()> {
        let ranges = self.len.div_ceil(RANGE);
        if !self.hashes.is_empty()
            || ranges <= RANGES_PER_BLOCK as u64
            || self.blocks.len() as u64
                != ranges.div_ceil(RANGES_PER_BLOCK as u64) * HASH_BYTES as u64
        {
            return Err(invalid());
        }
        self.root_mac(db, record)
            .verify_slice(&self.mac)
            .map_err(|_| invalid())
    }

    pub(crate) async fn range_hash(
        &self,
        db: &Database,
        base: Receipt,
        index: u64,
    ) -> Result<[u8; 32]> {
        let ranges = self.len.div_ceil(RANGE);
        if index >= ranges {
            return Err(invalid());
        }
        let (hashes, slot) = if self.blocks.is_empty() {
            (self.hashes.clone(), index)
        } else {
            let ordinal = index / RANGES_PER_BLOCK as u64;
            let remaining = ranges - ordinal * RANGES_PER_BLOCK as u64;
            let body_len = remaining.min(RANGES_PER_BLOCK as u64) as usize * HASH_BYTES;
            let start = usize::try_from(ordinal * HASH_BYTES as u64).map_err(|_| invalid())?;
            let digest = self.blocks[start..start + HASH_BYTES]
                .try_into()
                .map_err(|_| invalid())?;
            let bytes = db
                .index_block(
                    &pack_path(db, base),
                    ordinal * encoded_len(FULL_HASHES) as u64,
                    encoded_len(body_len),
                    digest,
                )
                .await?;
            let leaf = CheckpointBlock::decode(bytes).map_err(|_| invalid())?;
            if leaf.hashes.len() != body_len {
                return Err(invalid());
            }
            (leaf.hashes, index % RANGES_PER_BLOCK as u64)
        };
        let start = usize::try_from(slot * HASH_BYTES as u64).map_err(|_| invalid())?;
        hashes
            .get(start..start + HASH_BYTES)
            .and_then(|hash| hash.try_into().ok())
            .ok_or_else(invalid)
    }
}

impl Database {
    /// Read an immutable Protobuf block. Disk entries and remote responses must
    /// match the digest from the already authenticated root before cache admission.
    pub(crate) async fn index_block(
        &self,
        pack: &Path,
        offset: u64,
        size: usize,
        digest: [u8; 32],
    ) -> Result<Bytes> {
        if let Some(bytes) = self
            .index_blocks
            .lock()
            .unwrap()
            .entries
            .get(&digest)
            .cloned()
        {
            return if bytes.len() == size {
                Ok(bytes)
            } else {
                Err(invalid())
            };
        }
        let end = offset.checked_add(size as u64).ok_or_else(invalid)?;
        let range = offset..end;
        let matches = |bytes: &Bytes| bytes.len() == size && Sha256::digest(bytes)[..] == digest;
        let local = self
            .writer_cache
            .as_ref()
            .map(|c| c.disk.as_ref())
            .or_else(|| self.replica_source.as_ref().map(|_| self.store.as_ref()));
        let source = self
            .writer_cache
            .as_ref()
            .map(|c| c.bucket.as_ref())
            .or(self.replica_source.as_deref())
            .unwrap_or(self.store.as_ref());
        let cache_key = self
            .prefix
            .child("replica-index-blocks-v1")
            .child(hex::encode(digest));
        let mut bytes = None;
        if let Some(disk) = local {
            // Sparse seeds cache individual blocks. A streamed checkpoint can
            // instead have a complete pack alongside its encrypted local image.
            if let Ok(block) = disk.get_range(&cache_key, 0..size as u64).await
                && matches(&block)
            {
                bytes = Some(block);
            } else if let Ok(block) = disk.get_range(pack, range.clone()).await
                && matches(&block)
            {
                bytes = Some(block);
            }
        }
        let bytes = match bytes {
            Some(local) => local,
            None => {
                let block = source.get_range(pack, range).await?;
                if !matches(&block) {
                    return Err(invalid());
                }
                if let Some(disk) = local {
                    let _ = disk.put(&cache_key, block.clone().into()).await;
                }
                block
            }
        };
        self.index_blocks
            .lock()
            .unwrap()
            .remember(digest, bytes.clone());
        Ok(bytes)
    }

    pub(crate) async fn put_index_pack(&self, path: &Path, bytes: Bytes) -> Result<()> {
        if let Err(err) = self
            .store
            .put_opts(path, bytes.clone().into(), PutMode::Create.into())
            .await
        {
            // A retry may have committed the identical immutable object.
            match self.store.get(path).await {
                Ok(existing) => {
                    if existing.meta.size != bytes.len() as u64 || existing.bytes().await? != bytes
                    {
                        return Err(Error::Invalid(format!(
                            "checkpoint index pack differs at {path}"
                        )));
                    }
                }
                Err(_) => return Err(err.into()),
            }
        }
        Ok(())
    }

    /// Leave flat hashes in the resumable import journal; only the published
    /// checkpoint needs to point at the durable index pack.
    pub(crate) async fn external_checkpoint(&self, record: &Record) -> Result<Option<Record>> {
        let Some(map) = record
            .ranges
            .as_ref()
            .filter(|m| m.hashes.len() > FULL_HASHES)
        else {
            return Ok(None);
        };
        let (pack, blocks) = build_pack(&map.hashes);
        let mut root = RangeMap {
            len: map.len,
            hashes: Bytes::new(),
            blocks,
            mac: Bytes::new(),
        };
        root.mac = Bytes::copy_from_slice(&root.root_mac(self, record).finalize().into_bytes());
        root.verify_root(self, record)?;
        self.put_index_pack(&pack_path(self, record.receipt), pack)
            .await?;
        Ok(Some(Record {
            ranges: Some(root),
            ..record.clone()
        }))
    }

    /// A standalone mirror receives a complete encrypted checkpoint in the
    /// replication frame, enough to reconstruct and verify its pack offline.
    pub(crate) async fn install_replica_index(&self, record: &Record, image: &Bytes) -> Result<()> {
        let Some(map) = record.ranges.as_ref().filter(|m| !m.blocks.is_empty()) else {
            return Ok(());
        };
        map.verify_root(self, record)?;
        if image.len() as u64 != map.len {
            return Err(invalid());
        }
        let hashes = image
            .chunks(RANGE as usize)
            .flat_map(Sha256::digest)
            .collect::<Vec<_>>();
        let (pack, blocks) = build_pack(&hashes.into());
        if blocks != map.blocks {
            return Err(invalid());
        }
        self.put_index_pack(&pack_path(self, record.receipt), pack)
            .await
    }

    /// Eager seeding has no backing authority once detached. Copy the complete
    /// pack in one request, checking every block against the signed root.
    pub(crate) async fn copy_seed_index(&self, source: &Database, record: &Record) -> Result<()> {
        let Some(map) = record.ranges.as_ref().filter(|m| !m.blocks.is_empty()) else {
            return Ok(());
        };
        map.verify_root(self, record)?;
        let path = pack_path(source, record.receipt);
        let ranges = map.len.div_ceil(RANGE);
        let full = encoded_len(FULL_HASHES);
        let last = ((ranges - 1) % RANGES_PER_BLOCK as u64 + 1) as usize;
        let expected_len = ((ranges - 1) / RANGES_PER_BLOCK as u64) * full as u64
            + encoded_len(last * HASH_BYTES) as u64;
        let object = source.store.get(&path).await?;
        if object.meta.size != expected_len {
            return Err(invalid());
        }
        let bytes = object.bytes().await?;
        if bytes.len() as u64 != expected_len
            || bytes
                .chunks(full)
                .zip(map.blocks.chunks_exact(HASH_BYTES))
                .any(|(leaf, digest)| Sha256::digest(leaf).as_slice() != digest)
        {
            return Err(invalid());
        }
        self.put_index_pack(&path, bytes).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Payload, PreparedCommit, ReadReplica};
    use object_store::{ObjectStore, memory::InMemory};
    use std::sync::Arc;

    fn database() -> Database {
        Database::new(Arc::new(InMemory::new()), "test-db".into(), [3; 32]).with_paged_checkpoints()
    }

    fn checkpoint(db: &Database, ranges: usize) -> Record {
        let mut record = Record {
            cluster_epoch: None,
            epoch: None,
            ranges: None,
            format: 2,
            receipt: Receipt {
                revision: 1,
                id: uuid::Uuid::new_v4(),
            },
            payload: Some(Payload::Checkpoint),
            sha256: [7; 32],
        };
        let hashes: Vec<u8> = (0..ranges)
            .flat_map(|n| Sha256::digest(n.to_be_bytes()))
            .collect();
        record.ranges = Some(crate::patch::manifest_from_hashes(
            db,
            &record,
            ranges as u64 * RANGE,
            &hashes,
        ));
        record
    }

    #[tokio::test]
    async fn inline_boundary_and_failed_sidecar_do_not_publish_a_dangling_root() -> Result<()> {
        let db = database();
        let small = checkpoint(&db, RANGES_PER_BLOCK);
        assert!(db.external_checkpoint(&small).await?.is_none());
        let record = checkpoint(&db, RANGES_PER_BLOCK + 1);
        let path = pack_path(&db, record.receipt);
        db.store
            .put(&path, Bytes::from_static(b"wrong object").into())
            .await?;
        let prepared = PreparedCommit {
            db: db.clone(),
            record,
            _permit: None,
        };
        assert!(prepared.publish().await.is_err());
        assert!(db.receipt_at(1).await?.is_none());
        db.store.delete(&path).await?;
        let external = db.external_checkpoint(&prepared.record).await?.unwrap();
        let root = external.ranges.as_ref().unwrap();
        assert_eq!(root.blocks.len(), 64);
        let mut bad = external.clone();
        bad.receipt.id = uuid::Uuid::new_v4();
        assert!(root.verify_root(&db, &bad).is_err());
        let last = root
            .range_hash(&db, external.receipt, RANGES_PER_BLOCK as u64)
            .await?;
        assert_eq!(last[..], Sha256::digest(RANGES_PER_BLOCK.to_be_bytes())[..]);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn streamed_and_eager_seeded_mirrors_rebuild_and_reopen_large_indexes_offline()
    -> Result<()> {
        let db = database();
        let receipt = db
            .execute("CREATE TABLE docs AS SELECT zeroblob(8454144) AS body", ())
            .await?;
        let record = db.record(1).await?.unwrap();
        assert!(!record.ranges.as_ref().unwrap().blocks.is_empty());
        let path = pack_path(&db, receipt);
        let copy = database();
        let mut replica = ReadReplica::open(copy.clone()).await?;
        replica.seed_from(&db).await?;
        let stream = db.change_after(None).await?.unwrap();
        db.store.delete(&path).await?;
        let streamed = database();
        ReadReplica::open(streamed.clone())
            .await?
            .apply_change(stream)
            .await?;
        for local in [streamed, copy] {
            // Each new handle has only the replica's independent store and empty RAM caches.
            let reopened =
                Database::new(local.store, local.prefix, local.key).with_paged_checkpoints();
            let reader = ReadReplica::open(reopened).await?;
            let tx = reader.database().begin().await?;
            let mut rows = tx
                .query("SELECT length(substr(body,-8)) FROM docs", ())
                .await?;
            assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 8);
        }
        Ok(())
    }
}
