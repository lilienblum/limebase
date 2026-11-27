//! Immutable commit records and recovery of the checkpoint and its WAL tail.

use base64::prelude::{BASE64_STANDARD, Engine as _};
use bytes::Bytes;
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

#[derive(Clone)]
pub(crate) struct Record {
    pub ranges: Option<RangeMap>,
    pub format: u8,
    pub epoch: Option<Receipt>,
    pub receipt: Receipt,
    pub sha256: [u8; 32],
    pub payload: Option<Payload>,
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct RangeMap {
    pub len: u64,
    pub hashes: String,
    pub mac: String,
}

#[derive(Serialize, Deserialize)]
struct WireRecord<P, E> {
    #[serde(skip_serializing_if = "Option::is_none")]
    ranges_v1: Option<RangeMap>,
    format: u8,
    #[serde(skip_serializing_if = "Option::is_none")]
    epoch: Option<E>,
    receipt: Receipt,
    sha256: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    payload: Option<P>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum Payload {
    Checkpoint,
    Wal { parent: Receipt, offset: u64 },
}

impl Record {
    pub fn is_checkpoint(&self) -> bool {
        !matches!(self.payload, Some(Payload::Wal { .. }))
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let wire = WireRecord {
            ranges_v1: self.ranges.clone(),
            format: self.format,
            epoch: self.epoch,
            receipt: self.receipt,
            sha256: if self.format == 1 {
                hex::encode(self.sha256)
            } else {
                BASE64_STANDARD.encode(self.sha256)
            },
            payload: self.payload.as_ref(),
        };
        serde_json::to_vec(&wire).map_err(|err| Error::Invalid(err.to_string()))
    }

    pub fn decode(bytes: &[u8], revision: u64) -> Result<Self> {
        let wire: WireRecord<serde_json::Value, serde_json::Value> = serde_json::from_slice(bytes)
            .map_err(|err| Error::Invalid(format!("commit {revision}: {err}")))?;
        if wire.receipt.revision != revision {
            return Err(Error::Invalid(format!("unexpected record at {revision}")));
        }
        let payload = match wire.format {
            // Format 1 readers ignore all additional JSON fields.
            1 => None,
            2 | 3 => Some(
                serde_json::from_value(wire.payload.unwrap_or_default())
                    .map_err(|err| Error::Invalid(format!("commit {revision}: {err}")))?,
            ),
            version => {
                return Err(Error::Invalid(format!(
                    "unsupported format {version} at revision {revision}"
                )));
            }
        };
        let epoch: Option<Receipt> = if wire.format == 3 {
            let epoch: Receipt = serde_json::from_value(wire.epoch.unwrap_or_default())
                .map_err(|err| Error::Invalid(format!("commit {revision}: {err}")))?;
            let valid = epoch.revision > 0
                && (epoch.revision < revision
                    || (epoch == wire.receipt && matches!(payload, Some(Payload::Checkpoint))));
            if !valid {
                return Err(Error::Invalid(format!(
                    "invalid writer epoch at revision {revision}"
                )));
            }
            Some(epoch)
        } else {
            None
        };
        let mut sha256 = [0; 32];
        // Early format-2 experiments also used a 64-digit hex digest.
        let valid = if wire.format == 1 || wire.sha256.len() == 64 {
            hex::decode_to_slice(wire.sha256, &mut sha256).is_ok()
        } else {
            BASE64_STANDARD.decode_slice(wire.sha256, &mut sha256) == Ok(32)
        };
        if !valid {
            return Err(Error::Invalid(format!(
                "invalid SHA-256 at revision {revision}"
            )));
        }
        Ok(Self {
            ranges: wire.ranges_v1,
            format: wire.format,
            epoch,
            receipt: wire.receipt,
            sha256,
            payload,
        })
    }

    pub fn path(&self, prefix: &Path) -> Path {
        let dir = if self.is_checkpoint() {
            "images"
        } else {
            "wal"
        };
        prefix.child(dir).child(self.receipt.id.to_string())
    }

    pub async fn read_verified(&self, db: &Database) -> Result<Bytes> {
        let bytes = db.store.get(&self.path(&db.prefix)).await?.bytes().await?;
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
            None => self.record.read_verified(db).await?,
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
}

impl History {
    pub(crate) fn records(&self) -> impl Iterator<Item = &Record> {
        self.checkpoint
            .iter()
            .chain(&self.tail)
            .map(|entry| &entry.record)
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub fn checkpoint_record(&self) -> Option<&Record> {
        self.checkpoint.as_ref().map(|entry| &entry.record)
    }

    pub fn checkpoint_receipt(&self) -> Option<Receipt> {
        self.checkpoint.as_ref().map(|entry| entry.record.receipt)
    }

    pub fn last(&self) -> Option<&Record> {
        self.tail
            .last()
            .or(self.checkpoint.as_ref())
            .map(|entry| &entry.record)
    }

    pub fn revision(&self) -> u64 {
        self.last().map_or(0, |r| r.receipt.revision)
    }

    /// Concurrent opens may finish in any order. Keep only the latest verified
    /// history and bound retained metadata even for other writers' longer tails.
    pub fn remember(&mut self, newer: Self) {
        if newer.revision() > self.revision() && newer.tail.len() <= MAX_WAL_SEGMENTS {
            *self = newer;
        }
    }

    pub fn push(&mut self, record: Record) -> Result<()> {
        // An epoch can change only at its own full checkpoint. A verified local
        // checkpoint index can start recovery in the middle of an existing epoch.
        if let Some(previous) = self.last()
            && record.epoch != previous.epoch
            && record.epoch != Some(record.receipt)
        {
            return Err(Error::Invalid(format!(
                "unexpected writer epoch at revision {}",
                record.receipt.revision
            )));
        }
        let entry = HistoryEntry {
            record,
            payload: None,
        };
        if let Some(Payload::Wal { parent, .. }) = &entry.record.payload {
            if self.last().map(|r| r.receipt) != Some(*parent) {
                return Err(Error::Invalid(format!(
                    "wrong WAL parent at revision {}",
                    entry.record.receipt.revision
                )));
            }
            self.tail.push(entry);
        } else {
            self.checkpoint = Some(entry);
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
            remaining -= checkpoint.payload.as_ref().map_or(0, Bytes::len);
        } else {
            image.load(&checkpoint.load(db, &mut remaining).await?)?;
        }

        let mut wal = Vec::new();
        let mut verifier = WalVerifier::default();
        for segment in &mut self.tail {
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
        if !self.tail.is_empty() {
            image.load_wal(&wal)?;
        }
        Ok(Some(Baseline {
            receipt: self.tail.last().unwrap_or(checkpoint).record.receipt,
            image_sha256: checkpoint.record.sha256,
            wal_sha256: Sha256::digest(&wal).into(),
            wal_len: wal.len(),
            verifier,
            depth: self.tail.len(),
        }))
    }
}

pub(crate) struct Baseline {
    receipt: Receipt,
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
struct WalVerifier {
    state: Option<(WalHeader, (u32, u32))>,
}

impl WalVerifier {
    /// Each object must end on a valid commit frame. The first object also
    /// contains the native WAL header. Carry the rolling checksum across PUTs.
    fn append(&mut self, mut bytes: &[u8]) -> bool {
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
