//! Immutable commit records and recovery of the checkpoint and its WAL tail.

mod codec;
use bytes::Bytes;
pub(crate) use codec::ProtoReceipt;
pub(crate) use codec::range_bytes;
use object_store::path::Path;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use turso::core::storage::sqlite3_ondisk::{
    WAL_FRAME_HEADER_SIZE, WAL_HEADER_SIZE, WAL_MAGIC_BE, WAL_MAGIC_LE, WalHeader, checksum_wal,
    read_u32,
};

use crate::{Database, Error, Receipt, Result, image::WorkingImage};

// Writer policy. Readers also accept longer, contiguous histories.
const MAX_WAL_SEGMENTS: usize = 15;

#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct Record {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cluster_epoch: Option<Receipt>,
    #[serde(rename = "ranges_v1", skip_serializing_if = "Option::is_none")]
    pub ranges: Option<RangeMap>,
    pub format: u8,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub epoch: Option<Receipt>,
    pub receipt: Receipt,
    #[serde(with = "serde_bytes")]
    pub sha256: [u8; 32],
    #[serde(skip_serializing_if = "Option::is_none")]
    pub payload: Option<Payload>,
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct RangeMap {
    pub len: u64,
    #[serde(deserialize_with = "range_bytes")]
    pub hashes: Bytes,
    #[serde(
        default,
        skip_serializing_if = "Bytes::is_empty",
        deserialize_with = "range_bytes"
    )]
    pub blocks: Bytes,
    #[serde(deserialize_with = "range_bytes")]
    pub mac: Bytes,
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum Payload {
    Checkpoint,
    Patch(crate::patch::Patch),
    Wal { parent: Receipt, offset: u64 },
}

impl Record {
    pub fn is_checkpoint(&self) -> bool {
        matches!(self.payload, None | Some(Payload::Checkpoint))
    }

    pub fn is_patch(&self) -> bool {
        matches!(self.payload, Some(Payload::Patch(_)))
    }

    pub fn payload_len_hint(&self) -> Option<u64> {
        if let Some(Payload::Patch(patch)) = &self.payload {
            return (patch.indices.len() as u64).checked_mul(crate::patch::RANGE);
        }
        self.ranges.as_ref().map(|ranges| ranges.len)
    }

    pub fn payload_directory(&self) -> &'static str {
        match self.payload {
            Some(Payload::Patch(_)) => "patches",
            Some(Payload::Wal { .. }) => "wal",
            _ => "images",
        }
    }

    pub fn path(&self, prefix: &Path) -> Path {
        prefix
            .child(self.payload_directory())
            .child(self.receipt.id.to_string())
    }

    pub async fn read_verified(&self, db: &Database) -> Result<Bytes> {
        self.read_verified_from(db.payload_store(self), &db.prefix)
            .await
    }

    pub(crate) async fn read_verified_from(
        &self,
        store: &dyn object_store::ObjectStore,
        prefix: &object_store::path::Path,
    ) -> Result<Bytes> {
        let bytes = store.get(&self.path(prefix)).await?.bytes().await?;
        if Sha256::digest(&bytes)[..] != self.sha256 {
            return Err(Error::Invalid(format!(
                "payload checksum at revision {}",
                self.receipt.revision
            )));
        }
        Ok(bytes)
    }
}

#[derive(Clone)]
struct HistoryEntry {
    record: Record,
    payload: Option<Bytes>,
}

impl HistoryEntry {
    async fn load(&mut self, db: &Database, remaining: &mut usize) -> Result<Bytes> {
        let bytes = match self.payload.take() {
            Some(verified) => verified,
            None => db.read_snapshot_payload(&self.record).await?,
        };
        if bytes.len() <= *remaining {
            *remaining -= bytes.len();
            self.payload = Some(bytes.clone());
        }
        Ok(bytes)
    }
}

#[derive(Clone, Default)]
pub(crate) struct History {
    checkpoint: Option<HistoryEntry>,
    tail: Vec<HistoryEntry>,
    indexed: Option<(Record, std::sync::Arc<crate::patch::Overlay>)>,
}

impl History {
    pub(crate) fn indexed_extent_for_probe(
        &self,
        cursor: u64,
    ) -> Option<(u64, Option<&crate::patch::Extent>)> {
        let patched = &self.indexed.as_ref()?.1.patched;
        let (&index, extent) = patched
            .range(cursor..)
            .next()
            .or_else(|| patched.first_key_value())?;
        Some((
            index,
            (self.range_owner(index) == Some(extent.receipt)).then_some(extent),
        ))
    }

    pub(crate) fn range_owner(&self, index: u64) -> Option<Receipt> {
        self.known_range_owner(index).flatten()
    }

    pub(crate) fn range_may_belong_to(&self, index: u64, receipt: Receipt) -> bool {
        self.known_range_owner(index)
            .is_none_or(|owner| owner == Some(receipt))
    }

    // Outer None means the inherited index block has not been read.
    fn known_range_owner(&self, index: u64) -> Option<Option<Receipt>> {
        let start = index * crate::patch::RANGE;
        for entry in self.tail.iter().rev() {
            if let Some(Payload::Patch(patch)) = &entry.record.payload {
                if patch.indices.binary_search(&index).is_ok() {
                    return Some(Some(entry.record.receipt));
                }
                if start >= patch.preserved {
                    return Some(None);
                }
            }
        }
        if let Some((_, overlay)) = &self.indexed {
            if let Some(owner) = overlay.cached_owner(index)? {
                return Some(Some(owner));
            }
            if start >= overlay.preserved {
                return Some(None);
            }
        }
        Some(self.checkpoint_record().and_then(|checkpoint| {
            (start < checkpoint.ranges.as_ref()?.len).then_some(checkpoint.receipt)
        }))
    }

    /// Fold obsolete patch descriptors out of a warm cursor at the same
    /// interval as the shared recovery index. Existing SQL snapshots retain
    /// their own immutable view while this cursor advances.
    pub(crate) fn compact(&mut self, db: &Database) -> Result<()> {
        if self.tail.len() < 32 {
            return Ok(());
        }
        let Some(tip) = self.last().filter(|r| r.is_patch()).cloned() else {
            return Ok(());
        };
        let len = self
            .checkpoint_record()
            .and_then(|r| r.ranges.as_ref())
            .ok_or_else(|| Error::Invalid("missing range base for checkpoint patch".into()))?
            .len;
        let overlay = self.overlay(db, len)?;
        self.indexed = Some((tip, std::sync::Arc::new(overlay)));
        self.tail.clear();
        Ok(())
    }
    pub(crate) fn indexed(
        checkpoint: Record,
        tip: Record,
        overlay: crate::patch::Overlay,
    ) -> Result<Self> {
        let mut history = Self::default();
        history.push(checkpoint)?;
        history.indexed = Some((tip, std::sync::Arc::new(overlay)));
        Ok(history)
    }

    pub(crate) fn overlay(&self, db: &Database, base_len: u64) -> Result<crate::patch::Overlay> {
        let mut overlay = self.indexed.as_ref().map_or_else(
            || crate::patch::Overlay::new(base_len),
            |(_, overlay)| (**overlay).clone(),
        );
        for entry in &self.tail {
            if let Some(Payload::Patch(patch)) = &entry.record.payload {
                overlay.install(db, &entry.record, patch)?;
            }
        }
        Ok(overlay)
    }

    pub(crate) fn records(&self) -> impl Iterator<Item = &Record> {
        self.checkpoint
            .iter()
            .map(|entry| &entry.record)
            .chain(self.indexed.iter().map(|(tip, _)| tip))
            .chain(self.tail.iter().map(|entry| &entry.record))
    }

    pub fn checkpoint_record(&self) -> Option<&Record> {
        self.checkpoint.as_ref().map(|entry| &entry.record)
    }

    pub fn checkpoint_receipt(&self) -> Option<Receipt> {
        self.checkpoint.as_ref().map(|entry| entry.record.receipt)
    }

    pub fn last(&self) -> Option<&Record> {
        self.tail
            .last()
            .map(|entry| &entry.record)
            .or_else(|| self.indexed.as_ref().map(|(tip, _)| tip))
            .or_else(|| self.checkpoint_record())
    }

    pub fn revision(&self) -> u64 {
        self.last().map_or(0, |r| r.receipt.revision)
    }

    /// Concurrent opens may finish in any order. Keep only the latest verified
    /// history and bound retained metadata even for other writers' longer tails.
    pub fn remember(&mut self, newer: Self) {
        if newer.revision() > self.revision()
            && (newer.tail.len() <= MAX_WAL_SEGMENTS
                || newer.tail.iter().any(|e| e.record.is_patch()))
        {
            *self = newer;
        }
    }

    pub(crate) fn check_successor(previous: Option<&Record>, record: &Record) -> Result<()> {
        // A new epoch starts at its own ownership record. A verified checkpoint
        // or range index can start recovery in the middle of an existing epoch.
        if let Some(previous) = previous
            && record.epoch != previous.epoch
            && record.epoch != Some(record.receipt)
        {
            return Err(Error::Invalid(format!(
                "unexpected writer epoch at revision {}",
                record.receipt.revision
            )));
        }
        let parent = match &record.payload {
            Some(Payload::Wal { parent, .. }) => Some(*parent),
            Some(Payload::Patch(patch)) => Some(patch.parent),
            _ => None,
        };
        if let Some(parent) = parent
            && previous.map(|r| r.receipt) != Some(parent)
        {
            return Err(Error::Invalid(format!(
                "wrong WAL parent at revision {}",
                record.receipt.revision
            )));
        }
        Ok(())
    }

    pub fn push(&mut self, record: Record) -> Result<()> {
        Self::check_successor(self.last(), &record)?;
        let entry = HistoryEntry {
            record,
            payload: None,
        };
        if !entry.record.is_checkpoint() {
            self.tail.push(entry);
        } else {
            self.checkpoint = Some(entry);
            self.indexed = None;
            self.tail.clear();
        }
        Ok(())
    }

    pub async fn restore(
        &mut self,
        db: &Database,
        image: &WorkingImage,
    ) -> Result<Option<Baseline>> {
        let Some(checkpoint) = &mut self.checkpoint else {
            return Ok(None);
        };
        let mut remaining = db.read_cache_bytes;
        if image.paged {
            remaining = remaining.saturating_sub(checkpoint.payload.as_ref().map_or(0, Bytes::len));
        } else {
            image.load(&checkpoint.load(db, &mut remaining).await?)?;
        }

        let wal_start = self
            .tail
            .iter()
            .rposition(|entry| entry.record.is_patch())
            .map_or(0, |i| i + 1);
        if !image.paged {
            if let Some((_, overlay)) = &self.indexed {
                image.resize(overlay.preserved)?;
                image.resize(overlay.len)?;
                for (index, extent) in overlay.materialized(db).await? {
                    let source = extent.source();
                    let bytes = db.read_checkpoint_range(index, &source).await?;
                    image.write_range(
                        index * crate::patch::RANGE,
                        &bytes[..source.visible as usize],
                    )?;
                }
            }
            for entry in &self.tail[..wal_start] {
                if let Some(Payload::Patch(patch)) = &entry.record.payload {
                    patch.verify(db, &entry.record)?;
                    let payload = db.read_snapshot_payload(&entry.record).await?;
                    image.apply_patch(patch, &payload)?;
                }
            }
        }
        let mut wal = Vec::new();
        let mut verifier = WalVerifier::default();
        for segment in &mut self.tail[wal_start..] {
            let Some(Payload::Wal { offset, .. }) = segment.record.payload else {
                unreachable!()
            };
            if offset != wal.len() as u64 {
                return Err(Error::Invalid(format!(
                    "wrong WAL offset at revision {}",
                    segment.record.receipt.revision
                )));
            }
            let bytes = segment.load(db, &mut remaining).await?;
            if !verifier.append(&bytes) {
                return Err(Error::Invalid(format!(
                    "invalid committed WAL at revision {}",
                    segment.record.receipt.revision
                )));
            }
            wal.try_reserve(bytes.len())
                .map_err(std::io::Error::other)?;
            wal.extend_from_slice(&bytes);
        }
        if !wal.is_empty() {
            image.load_wal(&wal)?;
        }
        Ok(Some(Baseline {
            receipt: self
                .tail
                .last()
                .map(|e| e.record.receipt)
                .or_else(|| self.indexed.as_ref().map(|(r, _)| r.receipt))
                .unwrap_or(checkpoint.record.receipt),
            image_sha256: checkpoint.record.sha256,
            wal_sha256: Sha256::digest(&wal).into(),
            wal_len: wal.len(),
            verifier,
            depth: self.tail.len(),
        }))
    }
}

pub(crate) struct Baseline {
    pub(crate) receipt: Receipt,
    image_sha256: [u8; 32],
    wal_sha256: [u8; 32],
    wal_len: usize,
    verifier: WalVerifier,
    depth: usize,
}

impl Baseline {
    pub fn appended_wal(&self, image: &WorkingImage) -> Result<Option<(Payload, Vec<u8>)>> {
        if self.depth >= MAX_WAL_SEGMENTS {
            return Ok(None);
        }
        let mut wal = image.wal_bytes()?;
        // A checkpoint, WAL reset or truncation can change either file. In
        // those cases only a fresh full checkpoint represents the new state.
        if wal.len() <= self.wal_len
            || Sha256::digest(&wal[..self.wal_len])[..] != self.wal_sha256
            || !self.verifier.clone().append(&wal[self.wal_len..])
        {
            return Ok(None);
        }
        let main = image.bytes()?;
        if wal.len() - self.wal_len >= main.len() || Sha256::digest(&main)[..] != self.image_sha256
        {
            return Ok(None);
        }
        Ok(Some((
            Payload::Wal {
                parent: self.receipt,
                offset: self.wal_len as u64,
            },
            wal.split_off(self.wal_len),
        )))
    }
}

// Turso's recovery stops at the last valid commit if a WAL is torn. A remote
// publication must cover the complete advertised tail, including its last frame.
#[derive(Default, Clone)]
pub(super) struct WalVerifier {
    state: Option<(WalHeader, (u32, u32))>,
}

impl WalVerifier {
    /// Each object must end on a valid commit frame. The first object also
    /// contains the native WAL header. Carry the rolling checksum across PUTs.
    pub(super) fn append(&mut self, mut bytes: &[u8]) -> bool {
        if self.state.is_none() {
            if bytes.len() < WAL_HEADER_SIZE {
                return false;
            }
            let header = WalHeader {
                magic: read_u32(bytes, 0),
                file_format: read_u32(bytes, 4),
                page_size: read_u32(bytes, 8),
                checkpoint_seq: read_u32(bytes, 12),
                salt_1: read_u32(bytes, 16),
                salt_2: read_u32(bytes, 20),
                checksum_1: read_u32(bytes, 24),
                checksum_2: read_u32(bytes, 28),
            };
            if !matches!(header.magic, WAL_MAGIC_BE | WAL_MAGIC_LE)
                || header.file_format != 3007000
                || !(512..=65536).contains(&header.page_size)
                || !header.page_size.is_power_of_two()
            {
                return false;
            }
            let native = (header.magic == WAL_MAGIC_BE) == cfg!(target_endian = "big");
            let sum = checksum_wal(&bytes[..24], &header, (0, 0), native);
            if sum != (header.checksum_1, header.checksum_2) {
                return false;
            }
            self.state = Some((header, sum));
            bytes = &bytes[WAL_HEADER_SIZE..];
        }
        let (header, sum) = self.state.as_mut().unwrap();
        let native = (header.magic == WAL_MAGIC_BE) == cfg!(target_endian = "big");
        let frames = bytes.chunks_exact(WAL_FRAME_HEADER_SIZE + header.page_size as usize);
        if !frames.remainder().is_empty() {
            return false;
        }
        let mut committed = false;
        for frame in frames {
            if read_u32(frame, 0) == 0
                || (read_u32(frame, 8), read_u32(frame, 12)) != (header.salt_1, header.salt_2)
            {
                return false;
            }
            *sum = checksum_wal(&frame[..8], header, *sum, native);
            *sum = checksum_wal(&frame[WAL_FRAME_HEADER_SIZE..], header, *sum, native);
            if *sum != (read_u32(frame, 16), read_u32(frame, 20)) {
                return false;
            }
            committed = read_u32(frame, 4) != 0;
        }
        committed
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use std::sync::Arc;

    use object_store::memory::InMemory;

    use super::*;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn paged_restore_accounts_for_cached_checkpoint() -> Result<()> {
        let writer = Database::new(Arc::new(InMemory::new()), Path::from("paged"), [0x5a; 32])
            .with_incremental_writes()
            .with_paged_checkpoints();
        let tx = writer.begin().await?;
        tx.execute(
            "CREATE TABLE padding AS SELECT zeroblob(1048576) AS body",
            (),
        )
        .await?;
        tx.execute("CREATE TABLE counter AS SELECT 0 AS value", ())
            .await?;
        tx.commit().await?;
        let checkpoint = writer.record(1).await?.unwrap();
        let budget = checkpoint.ranges.unwrap().len as usize;

        let eager = Database::new(writer.store.clone(), writer.prefix.clone(), writer.key)
            .with_read_cache_bytes(budget);
        eager.begin().await?;
        writer.execute("UPDATE counter SET value = 1", ()).await?;
        let tx = eager.clone().with_paged_checkpoints().begin().await?;
        assert!(tx.image.paged);

        let history = eager.read_cache.lock().unwrap();
        assert_eq!(history.revision(), 2);
        assert_eq!(history.tail.len(), 1);
        let checkpoint = history.checkpoint.as_ref().unwrap();
        assert_eq!(checkpoint.payload.as_ref().unwrap().len(), budget);
        assert!(history.tail[0].payload.is_none());
        Ok(())
    }
}
