//! Immutable commit records and recovery from encrypted checkpoints and patches.

mod codec;
use bytes::Bytes;
pub(crate) use codec::ProtoReceipt;
use object_store::path::Path;
use sha2::{Digest, Sha256};

use crate::{Database, Error, Receipt, Result, image::WorkingImage, patch::Patch};

#[derive(Clone, PartialEq)]
pub(crate) struct Record {
    pub ranges: Option<RangeMap>,
    pub receipt: Receipt,
    pub sha256: [u8; 32],
    pub payload: Payload,
}

#[derive(Clone, PartialEq)]
pub(crate) struct RangeMap {
    pub len: u64,
    pub hashes: Bytes,
    pub blocks: Bytes,
    pub mac: Bytes,
}

#[derive(Clone, PartialEq)]
pub(crate) enum Payload {
    Checkpoint,
    Patch(Patch),
}

impl Record {
    // Sixteen 4 KiB pages cover multi-table transactions in one durable create.
    // Bound the bytes pulled by metadata scans and retained by history cursors.
    pub(crate) const MAX_INLINE_BYTES: usize = 64 * 1024;

    pub(crate) fn inline_payload(&self) -> Option<&Bytes> {
        match &self.payload {
            Payload::Patch(patch) => patch.inline.as_ref(),
            Payload::Checkpoint => None,
        }
    }

    fn validate_inline_payload(&self) -> Result<()> {
        if let Some(bytes) = self.inline_payload()
            && (bytes.len() > Self::MAX_INLINE_BYTES
                || self.payload_len_hint() != Some(bytes.len() as u64)
                || Sha256::digest(bytes)[..] != self.sha256)
        {
            return Err(Error::Invalid(format!(
                "invalid inline payload at revision {}",
                self.receipt.revision
            )));
        }
        Ok(())
    }

    pub fn is_checkpoint(&self) -> bool {
        matches!(self.payload, Payload::Checkpoint)
    }

    pub fn is_patch(&self) -> bool {
        matches!(self.payload, Payload::Patch(_))
    }

    pub fn payload_len_hint(&self) -> Option<u64> {
        if let Payload::Patch(patch) = &self.payload {
            return (patch.indices.len() as u64).checked_mul(crate::patch::RANGE);
        }
        self.ranges.as_ref().map(|ranges| ranges.len)
    }

    pub fn payload_directory(&self) -> &'static str {
        match self.payload {
            Payload::Patch(_) => "patches",
            Payload::Checkpoint => "images",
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
        let bytes = match self.inline_payload() {
            Some(bytes) => return Ok(bytes.clone()), // checked when decoding the slot
            None => store.get(&self.path(prefix)).await?.bytes().await?,
        };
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
struct CachedCheckpoint {
    record: Record,
    payload: Option<Bytes>,
}

impl CachedCheckpoint {
    async fn load(&mut self, db: &Database) -> Result<Bytes> {
        let bytes = match self.payload.take() {
            Some(verified) => verified,
            None => db.read_snapshot_payload(&self.record).await?,
        };
        if bytes.len() <= db.read_cache_bytes {
            self.payload = Some(bytes.clone());
        }
        Ok(bytes)
    }
}

#[derive(Clone, Default)]
pub(crate) struct History {
    checkpoint: Option<CachedCheckpoint>,
    // Verified ciphertext from the signed archive read snapshot at this exact tip.
    #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
    pub(crate) read_pages: Option<std::sync::Arc<std::collections::BTreeMap<u64, Bytes>>>,
    // A materialized local image may outlive the checkpoint marker that named it.
    #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
    pub(crate) retained: Option<std::sync::Arc<Record>>,
    tail: Vec<Record>,
    indexed: Option<(Record, std::sync::Arc<crate::patch::Overlay>)>,
}

impl History {
    const COMPACT_AFTER: usize = 32;

    #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
    pub(crate) fn from_retention(record: std::sync::Arc<Record>) -> Result<Self> {
        let mut history = Self::default();
        history.push((*record).clone())?;
        history.retained = Some(record);
        Ok(history)
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub(super) fn follow_publication(&mut self, record: &Record) {
        if self.revision().checked_add(1) == Some(record.receipt.revision)
            && (record.is_checkpoint() || self.tail.len() + 1 < Self::COMPACT_AFTER)
        {
            // A mismatched parent leaves this cursor at its last verified slot.
            // At the compaction boundary the ordinary scan does the work outside the mutex.
            let _ = self.push(record.clone());
        }
    }

    /// Carry confirmed local history into the SQL cursor only across its
    /// contiguous, verified prefix. A new SQL open still validates the last
    /// publication and probes for writers using other handles.
    #[cfg(not(target_arch = "wasm32"))]
    pub(super) fn follow_writer_parent(&mut self, parent: &Self) {
        let Some(record) = parent.last() else { return };
        if self.revision().checked_add(1) != Some(record.receipt.revision)
            || Self::check_successor(self.last(), record).is_err()
        {
            return;
        }
        if self.tail.len() + 1 < Self::COMPACT_AFTER && !parent.tail.is_empty() {
            let _ = self.push(record.clone());
        } else {
            let payload = self
                .checkpoint
                .as_ref()
                .filter(|c| Some(c.record.receipt) == parent.checkpoint_receipt())
                .and_then(|c| c.payload.clone());
            *self = parent.metadata_cursor();
            if let Some(c) = &mut self.checkpoint {
                c.payload = payload;
            }
        }
    }

    /// Substitute a newly published index while keeping later verified slots.
    /// The worker may finish after several more commits or a new checkpoint.
    #[cfg(not(target_arch = "wasm32"))]
    pub(super) fn adopt_recovery_index(&mut self, index: &Self) -> bool {
        let Some((tip, overlay)) = &index.indexed else {
            return false;
        };
        if self.checkpoint_receipt() != index.checkpoint_receipt() {
            return false;
        }
        if let Some((current, base)) = &mut self.indexed
            && current.receipt == tip.receipt
        {
            if !std::sync::Arc::ptr_eq(base, overlay) {
                *base = overlay.clone();
            }
            return true;
        }
        if let Some(at) = self.tail.iter().position(|r| r.receipt == tip.receipt) {
            self.tail.drain(..=at);
            self.indexed = Some((tip.clone(), overlay.clone()));
            return true;
        }
        false
    }

    pub(crate) fn metadata_cursor(&self) -> Self {
        let mut history = self.clone();
        if let Some(checkpoint) = &mut history.checkpoint {
            checkpoint.payload = None;
        }
        history
    }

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

    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) fn range_may_belong_to(&self, index: u64, receipt: Receipt) -> bool {
        self.known_range_owner(index)
            .is_none_or(|owner| owner == Some(receipt))
    }

    // Outer None means the inherited index block has not been read.
    fn known_range_owner(&self, index: u64) -> Option<Option<Receipt>> {
        let start = index * crate::patch::RANGE;
        for entry in self.tail.iter().rev() {
            if let Payload::Patch(patch) = &entry.payload {
                if patch.indices.binary_search(&index).is_ok() {
                    return Some(Some(entry.receipt));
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
        if self.tail.len() < Self::COMPACT_AFTER {
            return Ok(());
        }
        self.compact_to_tip(db)
    }

    pub(crate) fn compact_to_tip(&mut self, db: &Database) -> Result<()> {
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
            if let Payload::Patch(patch) = &entry.payload {
                overlay.install(db, entry, patch)?;
            }
        }
        Ok(overlay)
    }

    pub(crate) fn records(&self) -> impl Iterator<Item = &Record> {
        self.checkpoint
            .iter()
            .map(|entry| &entry.record)
            .chain(self.indexed.iter().map(|(tip, _)| tip))
            .chain(&self.tail)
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
            .or_else(|| self.indexed.as_ref().map(|(tip, _)| tip))
            .or_else(|| self.checkpoint_record())
    }

    pub fn revision(&self) -> u64 {
        self.last().map_or(0, |r| r.receipt.revision)
    }

    /// Concurrent opens may finish in any order. Keep only the latest verified
    /// history.
    pub fn remember(&mut self, newer: Self) {
        if newer.revision() > self.revision()
            || (newer.revision() == self.revision()
                && newer.checkpoint_receipt().map(|r| r.revision)
                    > self.checkpoint_receipt().map(|r| r.revision))
        {
            *self = newer;
        }
    }

    pub(crate) fn check_successor(previous: Option<&Record>, record: &Record) -> Result<()> {
        if let Payload::Patch(patch) = &record.payload
            && previous.map(|r| r.receipt) != Some(patch.parent)
        {
            return Err(Error::Invalid(format!(
                "wrong patch parent at revision {}",
                record.receipt.revision
            )));
        }
        Ok(())
    }

    pub fn push(&mut self, record: Record) -> Result<()> {
        Self::check_successor(self.last(), &record)?;
        #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
        {
            self.read_pages = None;
        }
        if record.is_checkpoint() {
            #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
            {
                self.retained = None;
            }
            self.checkpoint = Some(CachedCheckpoint {
                record,
                payload: None,
            });
            self.indexed = None;
            self.tail.clear();
        } else {
            self.tail.push(record);
        }
        Ok(())
    }

    pub async fn restore(&mut self, db: &Database, image: &WorkingImage) -> Result<()> {
        let Some(checkpoint) = &mut self.checkpoint else {
            return Ok(());
        };
        if image.paged {
            return Ok(());
        }
        image.load(&checkpoint.load(db).await?)?;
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
        for record in &self.tail {
            if let Payload::Patch(patch) = &record.payload {
                patch.verify(db, record)?;
                let payload = db.read_snapshot_payload(record).await?;
                image.apply_patch(patch, &payload)?;
            }
        }
        Ok(())
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use std::sync::Arc;

    use object_store::memory::InMemory;

    use super::*;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn paged_restore_preserves_cached_checkpoint() -> Result<()> {
        let writer = Database::new(Arc::new(InMemory::new()), Path::from("paged"), [0x5a; 32])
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
        Ok(())
    }
}
