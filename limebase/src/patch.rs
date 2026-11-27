//! A patch contains encrypted replacements for the 4 KiB
//! ranges written by Turso's checkpoint, in increasing database-offset order.
//! The authenticated manifest lets a reader verify one range independently.
use bytes::Bytes;
use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256};

use crate::{Database, Error, History, Receipt, Record, Result, storage::RangeMap};

pub(crate) const RANGE: u64 = 4 * 1024;
pub(crate) const CHECKPOINT_RANGE: u64 = 64 * 1024;

fn signer(db: &Database, record: &Record, len: u64, hashes: &[u8]) -> Hmac<Sha256> {
    let mut mac = Hmac::new_from_slice(&db.key).expect("32-byte key");
    mac.update(b"limebase/checkpoint-ranges/v1\0");
    mac.update(&record.sha256);
    mac.update(&len.to_be_bytes());
    mac.update(hashes);
    mac
}

#[cfg(not(target_arch = "wasm32"))]
pub fn manifest(db: &Database, record: &Record, bytes: &[u8]) -> Option<RangeMap> {
    let len = bytes.len() as u64;
    if len == 0 {
        return None;
    }
    let hashes: Vec<u8> = bytes
        .chunks(CHECKPOINT_RANGE as usize)
        .flat_map(Sha256::digest)
        .collect();
    Some(manifest_from_hashes(db, record, len, &hashes))
}

#[cfg(not(target_arch = "wasm32"))]
pub fn manifest_from_hashes(db: &Database, record: &Record, len: u64, hashes: &[u8]) -> RangeMap {
    let mac = signer(db, record, len, hashes).finalize().into_bytes();
    RangeMap {
        len,
        hashes: Bytes::copy_from_slice(hashes),
        blocks: Bytes::new(),
        mac: Bytes::copy_from_slice(&mac),
    }
}

pub(crate) struct Sources {
    base: crate::Receipt,
    map: RangeMap,
    pub overlay: Overlay,
}

pub(crate) struct SourceRange {
    pub receipt: crate::Receipt,
    pub patch: bool,
    pub inline: bool,
    pub offset: u64,
    pub end: u64,
    pub hash: [u8; 32],
    pub visible: u64,
}

impl SourceRange {
    /// Position of this logical page in a verified storage read.
    #[cfg(not(target_arch = "wasm32"))]
    pub(super) fn page_offset(&self, index: u64) -> usize {
        if self.patch {
            0
        } else {
            (index * RANGE - self.offset) as usize
        }
    }

    pub(crate) fn verifies(&self, bytes: &[u8]) -> bool {
        self.end.checked_sub(self.offset) == Some(bytes.len() as u64)
            && Sha256::digest(bytes).as_slice() == self.hash
    }

    pub fn path(&self, prefix: &object_store::path::Path) -> object_store::path::Path {
        prefix
            .child(if self.patch { "patches" } else { "images" })
            .child(self.receipt.id.to_string())
    }
}

impl Sources {
    pub fn new(db: &Database, record: &Record, map: &RangeMap, history: &History) -> Result<Self> {
        if map.blocks.is_empty() {
            if map.hashes.len() as u64 != map.len.div_ceil(CHECKPOINT_RANGE) * 32 {
                return Err(Error::Invalid("invalid checkpoint range map".into()));
            }
            signer(db, record, map.len, &map.hashes)
                .verify_slice(&map.mac)
                .map_err(|_| Error::Invalid("invalid checkpoint range map".into()))?;
        } else {
            map.verify_root(db, record)?;
        }
        Ok(Self {
            base: record.receipt,
            map: map.clone(),
            overlay: history.overlay(db, map.len)?,
        })
    }

    pub async fn extent(&self, db: &Database, index: u64) -> Result<Option<SourceRange>> {
        if let Some(entry) = self.overlay.extent(db, index).await? {
            return Ok(Some(entry.source()));
        }
        let start = index
            .checked_mul(RANGE)
            .ok_or_else(|| Error::Invalid("range offset overflow".into()))?;
        if start >= self.overlay.preserved {
            return Ok(None);
        }
        let block = start / CHECKPOINT_RANGE;
        let offset = block * CHECKPOINT_RANGE;
        Ok(Some(SourceRange {
            receipt: self.base,
            patch: false,
            inline: false,
            offset,
            end: self.map.len.min(offset.saturating_add(CHECKPOINT_RANGE)),
            hash: self.map.range_hash(db, self.base, block).await?,
            visible: RANGE.min(self.overlay.preserved - start),
        }))
    }
}

#[derive(Clone, PartialEq)]
pub(crate) struct Patch {
    pub parent: Receipt,
    /// Small encrypted page replacements live in the numbered slot itself.
    pub inline: Option<Bytes>,
    /// Prefix inherited from the parent. A shrink followed by growth must not
    /// resurrect discarded pages from an earlier version.
    pub preserved: u64,
    pub len: u64,
    pub indices: Vec<u64>,
    pub hashes: Bytes,
    pub mac: Bytes,
}

impl Patch {
    fn signer(&self, db: &Database, record: &Record, hashes: &[u8]) -> Hmac<Sha256> {
        let mut mac = Hmac::<Sha256>::new_from_slice(&db.key).expect("32-byte key");
        mac.update(b"limebase/checkpoint-patch/v1\0");
        let prefix = db.prefix.as_ref().as_bytes();
        mac.update(&(prefix.len() as u64).to_be_bytes());
        mac.update(prefix);
        for receipt in [
            Some(self.parent),
            Some(record.receipt),
            record.epoch,
            record.cluster_epoch,
        ] {
            mac.update(&receipt.map_or(0, |r| r.revision).to_be_bytes());
            if let Some(receipt) = receipt {
                mac.update(receipt.id.as_bytes());
            }
        }
        mac.update(&record.sha256);
        mac.update(&[u8::from(self.inline.is_some())]);
        mac.update(&self.preserved.to_be_bytes());
        mac.update(&self.len.to_be_bytes());
        for index in &self.indices {
            mac.update(&index.to_be_bytes());
        }
        mac.update(hashes);
        mac
    }

    pub fn sign(&mut self, db: &Database, record: &Record, hashes: &[u8]) {
        self.mac = Bytes::copy_from_slice(&self.signer(db, record, hashes).finalize().into_bytes());
        self.hashes = Bytes::copy_from_slice(hashes);
    }

    pub fn verify(&self, db: &Database, record: &Record) -> Result<&[u8]> {
        let invalid = || {
            Error::Invalid(format!(
                "invalid checkpoint patch at revision {}",
                record.receipt.revision
            ))
        };
        let hashes = self.hashes.as_ref();
        if self.preserved > self.len
            || self.indices.len().checked_mul(32) != Some(hashes.len())
            || self
                .indices
                .last()
                .is_some_and(|last| *last >= self.len.div_ceil(RANGE))
            || self.indices.windows(2).any(|pair| pair[0] >= pair[1])
        {
            return Err(invalid());
        }
        self.signer(db, record, hashes)
            .verify_slice(&self.mac)
            .map_err(|_| invalid())?;
        Ok(hashes)
    }
}

#[derive(Clone)]
pub(crate) struct Extent {
    pub inline: bool,
    pub receipt: Receipt,
    pub offset: u64,
    pub hash: [u8; 32],
    pub visible: u64,
}

impl Extent {
    pub fn source(&self) -> SourceRange {
        SourceRange {
            receipt: self.receipt,
            patch: true,
            inline: self.inline,
            offset: self.offset,
            end: self.offset + RANGE,
            hash: self.hash,
            visible: self.visible,
        }
    }
}

#[derive(Clone)]
pub(crate) struct Overlay {
    pub preserved: u64,
    pub len: u64,
    pub patched: std::collections::BTreeMap<u64, Extent>,
    inherited: Option<recovery::Inherited>,
}

impl Overlay {
    pub fn new(len: u64) -> Self {
        Self {
            preserved: len,
            len,
            patched: Default::default(),
            inherited: None,
        }
    }

    pub fn install(&mut self, db: &Database, record: &Record, patch: &Patch) -> Result<()> {
        self.install_ranges(db, record, patch, None)
    }

    fn install_ranges(
        &mut self,
        db: &Database,
        record: &Record,
        patch: &Patch,
        wanted: Option<std::ops::Range<u64>>,
    ) -> Result<()> {
        let hashes = patch.verify(db, record)?;
        if patch.preserved > self.len {
            return Err(Error::Invalid("patch inherits beyond prior image".into()));
        }
        if patch.preserved < self.len {
            if let Some(inherited) = &mut self.inherited {
                inherited.limit = inherited.limit.min(patch.preserved);
            }
            self.preserved = self.preserved.min(patch.preserved);
            self.patched.split_off(&patch.preserved.div_ceil(RANGE));
            if !patch.preserved.is_multiple_of(RANGE)
                && let Some(extent) = self.patched.get_mut(&(patch.preserved / RANGE))
            {
                extent.visible = extent.visible.min(patch.preserved % RANGE);
            }
        }
        let selected = wanted.map_or(0..patch.indices.len(), |range| {
            patch.indices.partition_point(|n| *n < range.start)
                ..patch.indices.partition_point(|n| *n < range.end)
        });
        for i in selected {
            let index = patch.indices[i];
            let hash = &hashes[i * 32..i * 32 + 32];
            self.patched.insert(
                index,
                Extent {
                    inline: patch.inline.is_some(),
                    receipt: record.receipt,
                    offset: i as u64 * RANGE,
                    hash: hash.try_into().expect("32-byte digest"),
                    visible: RANGE.min(patch.len - index * RANGE),
                },
            );
        }
        self.len = patch.len;
        Ok(())
    }
}

mod recovery;
pub(crate) use recovery::{MAX_RECOVERY_INDEX_BYTES, RecoveryIndex, SignedIndex};
