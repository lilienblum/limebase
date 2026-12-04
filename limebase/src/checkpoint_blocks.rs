//! Address and authenticate a checkpoint's range hashes without loading the full map.
use object_store::ObjectStoreExt;
use std::collections::{HashMap, VecDeque};

use bytes::Bytes;
use hmac::{Hmac, KeyInit, Mac};
use object_store::path::Path;
use prost::Message;
use sha2::{Digest, Sha256};

use crate::{Database, Error, Receipt, Record, Result, patch::CHECKPOINT_RANGE, storage::RangeMap};

pub(crate) const RANGES_PER_BLOCK: usize = 128;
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
    #[cfg(not(target_arch = "wasm32"))]
    pub(super) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
    pub(super) fn get(&self, digest: &[u8; 32]) -> Option<Bytes> {
        self.entries.get(digest).cloned()
    }
    pub(super) fn remember(
        &mut self,
        digest: [u8; 32],
        block: Bytes,
        max_bytes: usize,
        max_entries: usize,
    ) {
        if block.len() > max_bytes || self.entries.contains_key(&digest) {
            return;
        }
        while self.entries.len() >= max_entries || self.bytes > max_bytes - block.len() {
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
        .clone()
        .join("index-blocks")
        .join(checkpoint.id.to_string())
}

pub(crate) fn encoded_len(hashes: usize) -> usize {
    1 + prost::length_delimiter_len(hashes) + hashes
}

pub(crate) fn build_pack(hashes: &Bytes) -> (Bytes, Bytes) {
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
    pub(crate) fn from_blocks(
        db: &Database,
        record: &Record,
        len: u64,
        blocks: Bytes,
    ) -> Result<Self> {
        let mut root = Self {
            len,
            hashes: Bytes::new(),
            blocks,
            mac: Bytes::new(),
        };
        root.mac = Bytes::copy_from_slice(&root.root_mac(db, record).finalize().into_bytes());
        root.verify_root(db, record)?;
        Ok(root)
    }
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
        let ranges = self.len.div_ceil(CHECKPOINT_RANGE);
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
        let ranges = self.len.div_ceil(CHECKPOINT_RANGE);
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
        if let Some(bytes) = self.index_blocks.lock().unwrap().get(&digest) {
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
            .clone()
            .join("replica-index-blocks-v1")
            .join(hex::encode(digest));
        let mut bytes = None;
        if let Some(restored) = self
            .writer_cache
            .as_ref()
            .and_then(|cache| cache.restored.as_ref())
            && let Ok(block) = restored.store.get_range(pack, range.clone()).await
            && matches(&block)
        {
            bytes = Some(block);
        } else if let Some(disk) = local {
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
            .remember(digest, bytes.clone(), CACHE_BYTES, 256);
        Ok(bytes)
    }

    pub(crate) async fn put_index_pack(&self, path: &Path, bytes: Bytes) -> Result<()> {
        if let Err(err) = self.create_immutable(path, bytes.clone()).await {
            // A retry may have committed the identical immutable object.
            match self.store.get(path).await {
                Ok(existing) => {
                    if existing.meta.size != bytes.len() as u64 || existing.bytes().await? != bytes
                    {
                        return Err(Error::Invalid(format!(
                            "checkpoint index pack differs at {path}"
                        )));
                    }
                    self.confirm_local_object(path).await?;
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
        let root = RangeMap::from_blocks(self, record, map.len, blocks)?;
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
            .chunks(CHECKPOINT_RANGE as usize)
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
        if let Some((path, bytes)) = source.verified_index_pack(record).await? {
            self.put_index_pack(&path, bytes).await?;
        }
        Ok(())
    }

    pub(crate) async fn verified_index_pack(
        &self,
        record: &Record,
    ) -> Result<Option<(Path, Bytes)>> {
        let Some(map) = record.ranges.as_ref().filter(|m| !m.blocks.is_empty()) else {
            return Ok(None);
        };
        map.verify_root(self, record)?;
        let path = pack_path(self, record.receipt);
        let ranges = map.len.div_ceil(CHECKPOINT_RANGE);
        let full = encoded_len(FULL_HASHES);
        let last = ((ranges - 1) % RANGES_PER_BLOCK as u64 + 1) as usize;
        let expected_len = ((ranges - 1) / RANGES_PER_BLOCK as u64) * full as u64
            + encoded_len(last * HASH_BYTES) as u64;
        let object = self.store.get(&path).await?;
        if object.meta.size != expected_len {
            return Err(invalid());
        }
        let bytes = object.bytes().await?;
        let (hashes, _) = map.blocks.as_chunks::<HASH_BYTES>();
        if bytes.len() as u64 != expected_len
            || bytes
                .chunks(full)
                .zip(hashes)
                .any(|(leaf, digest)| Sha256::digest(leaf).as_slice() != digest)
        {
            return Err(invalid());
        }
        Ok(Some((path, bytes)))
    }
}

#[cfg(test)]
mod tests;
