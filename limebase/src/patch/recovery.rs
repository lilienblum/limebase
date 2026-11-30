//! Signed snapshots of live patch locations. A small snapshot lives in its
//! root. Larger roots describe independent, immutable groups of logical ranges.
#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests;
mod wire;
use super::{Extent, Overlay, RANGE};
use crate::{Database, Error, History, Receipt, Record, Result};
use bytes::Bytes;
use hmac::{Hmac, Mac};
use object_store::path::Path;
use prost::Message;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};
use tokio::sync::OnceCell;
pub(crate) use wire::SignedIndex;
use wire::{BlockRef, Columns, Root};

pub(crate) const MAX_RECOVERY_INDEX_BYTES: usize = 128 * 1024 * 1024;
const MAX_EXTENTS: usize = (MAX_RECOVERY_INDEX_BYTES - 104) / 80;
const GROUP: u64 = 512;
const INLINE: usize = 256;
const MAX_BLOCK_BYTES: usize = 64 * 1024;
const DOMAIN: &[u8] = b"limebase/range-recovery-index/protobuf/v1\0";

fn invalid() -> Error {
    Error::Invalid("invalid checkpoint recovery index".into())
}
fn mac(db: &Database, domain: &[u8], bytes: &[u8]) -> Hmac<Sha256> {
    let mut signer = Hmac::<Sha256>::new_from_slice(&db.key).expect("32-byte key");
    signer.update(domain);
    signer.update(&(db.prefix.as_ref().len() as u64).to_be_bytes());
    signer.update(db.prefix.as_ref().as_bytes());
    signer.update(bytes);
    signer
}
fn pack_path(db: &Database, digest: &[u8]) -> Path {
    db.prefix
        .child("recovery-packs-v1")
        .child(hex::encode(digest))
}

#[derive(Clone, Copy)]
struct Bounds {
    checkpoint: Receipt,
    tip: Receipt,
    len: u64,
}
impl Bounds {
    fn check(&self, index: u64, extent: &Extent) -> Result<()> {
        let valid = index < self.len.div_ceil(RANGE)
            && extent.offset.is_multiple_of(RANGE)
            && extent.offset.checked_add(RANGE).is_some()
            && extent.visible > 0
            && extent.visible <= RANGE.min(self.len - index * RANGE)
            && extent.receipt.revision > self.checkpoint.revision
            && extent.receipt.revision <= self.tip.revision
            && !extent.receipt.id.is_nil();
        if !valid {
            return Err(invalid());
        }
        Ok(())
    }
}

type Extents = BTreeMap<u64, Extent>;
struct Block {
    location: BlockRef,
    loaded: OnceCell<Extents>,
}
#[derive(Clone)]
pub(super) struct Inherited {
    bounds: Bounds,
    blocks: Arc<BTreeMap<u64, Block>>,
    repaired: Arc<OnceCell<BTreeMap<u64, Extents>>>,
    // Later shrink/grow must not resurrect a range in an older block.
    pub(super) limit: u64,
}
impl Block {
    async fn load(&self, db: &Database, bounds: Bounds) -> Result<&Extents> {
        self.loaded
            .get_or_try_init(|| async {
                let r = &self.location;
                let raw = db
                    .index_block(
                        &pack_path(db, &r.pack_digest),
                        r.offset,
                        r.size as usize,
                        r.block_digest.as_ref().try_into().map_err(|_| invalid())?,
                    )
                    .await?;
                let columns = Columns::decode(raw).map_err(|_| invalid())?;
                if columns.index.len() != r.count as usize
                    || columns.index.iter().any(|n| n / GROUP != r.group)
                {
                    return Err(invalid());
                }
                columns.into_extents(bounds, GROUP as usize)
            })
            .await
    }
}

impl Inherited {
    async fn load<'a>(&'a self, db: &Database, block: &'a Block) -> Result<&'a Extents> {
        if self.repaired.get().is_none()
            && let Ok(extents) = block.load(db, self.bounds).await
        {
            return Ok(extents);
        }
        let groups = self.repaired.get_or_try_init(|| self.rebuild(db)).await?;
        groups.get(&block.location.group).ok_or_else(invalid)
    }

    // Traverse newest first. A surviving logical range is inserted only once,
    // so even a history with many truncations is bounded by the signed root.
    async fn rebuild(&self, db: &Database) -> Result<BTreeMap<u64, Extents>> {
        let store = db.replica_source.as_ref().unwrap_or(&db.store);
        let authority = Database::new(store.clone(), db.prefix.clone(), db.key);
        let mut groups = BTreeMap::<u64, Extents>::new();
        let mut record = authority
            .record(self.bounds.tip.revision)
            .await?
            .filter(|r| r.receipt == self.bounds.tip)
            .ok_or_else(invalid)?;
        let mut visible = self.bounds.len;
        while record.receipt.revision > self.bounds.checkpoint.revision {
            let crate::storage::Payload::Patch(patch) = &record.payload else {
                return Err(invalid());
            };
            if record.receipt == self.bounds.tip && patch.len != self.bounds.len {
                return Err(invalid());
            }
            let hashes = patch.verify(db, &record)?;
            for (i, &index) in patch.indices.iter().enumerate() {
                let start = index * RANGE;
                if start >= visible {
                    break;
                }
                let group = index / GROUP;
                let block = self.blocks.get(&group).ok_or_else(invalid)?;
                let entries = groups.entry(group).or_default();
                entries.entry(index).or_insert_with(|| {
                    let mut extent = Extent::from_patch(&record, patch, hashes, i);
                    extent.visible = extent.visible.min(visible - start);
                    extent
                });
                if entries.len() > block.location.count as usize {
                    return Err(invalid());
                }
            }
            visible = visible.min(patch.preserved);
            let previous = authority
                .record(record.receipt.revision - 1)
                .await?
                .ok_or_else(invalid)?;
            History::check_successor(Some(&previous), &record)?;
            let prev_len = match &previous.payload {
                crate::storage::Payload::Patch(p) => p.len,
                _ => previous.ranges.as_ref().ok_or_else(invalid)?.len,
            };
            if patch.preserved > prev_len {
                return Err(invalid());
            }
            record = previous;
        }
        if record.receipt != self.bounds.checkpoint || !record.is_checkpoint() {
            return Err(invalid());
        }
        for (&group, block) in self.blocks.iter() {
            let entries = groups.get(&group).ok_or_else(invalid)?;
            let encoded = Columns::from_extents(entries).encode_to_vec();
            let r = &block.location;
            if entries.len() != r.count as usize
                || encoded.len() != r.size as usize
                || Sha256::digest(&encoded)[..] != r.block_digest[..]
            {
                return Err(invalid());
            }
        }
        Ok(groups)
    }
}

impl Columns {
    fn from_extents(extents: &Extents) -> Self {
        let mut c = Self::default();
        for (n, e) in extents {
            c.index.push(*n);
            c.revision.push(e.receipt.revision);
            c.uuids.extend_from_slice(e.receipt.id.as_bytes());
            c.offset.push(e.offset);
            c.inline_payload.push(e.inline);
            c.visible.push(e.visible);
            c.hashes.extend_from_slice(&e.hash);
        }
        c
    }
    fn into_extents(self, bounds: Bounds, limit: usize) -> Result<Extents> {
        let count = self.index.len();
        if count > limit
            || self.revision.len() != count
            || self.offset.len() != count
            || self.visible.len() != count
            || self.inline_payload.len() != count
            || self.uuids.len() != 16 * count
            || self.hashes.len() != 32 * count
            || self.index.windows(2).any(|w| w[0] >= w[1])
        {
            return Err(invalid());
        }
        let mut out = Extents::new();
        for (i, index) in self.index.into_iter().enumerate() {
            let extent = Extent {
                inline: self.inline_payload[i],
                receipt: Receipt {
                    revision: self.revision[i],
                    id: uuid::Uuid::from_slice(&self.uuids[i * 16..i * 16 + 16])
                        .map_err(|_| invalid())?,
                },
                offset: self.offset[i],
                visible: self.visible[i],
                hash: self.hashes[i * 32..i * 32 + 32]
                    .try_into()
                    .expect("32 bytes"),
            };
            bounds.check(index, &extent)?;
            out.insert(index, extent);
        }
        Ok(out)
    }
}

impl Overlay {
    pub(crate) async fn extent(&self, db: &Database, index: u64) -> Result<Option<Extent>> {
        if let Some(extent) = self.patched.get(&index) {
            return Ok(Some(extent.clone()));
        }
        let Some(inherited) = &self.inherited else {
            return Ok(None);
        };
        if index >= inherited.limit.div_ceil(RANGE) {
            return Ok(None);
        }
        let Some(block) = inherited.blocks.get(&(index / GROUP)) else {
            return Ok(None);
        };
        let extents = inherited.load(db, block).await?;
        Ok(extents.get(&index).cloned().map(|mut extent| {
            extent.visible = extent.visible.min(inherited.limit - index * RANGE);
            extent
        }))
    }

    // Unknown means the patch index names a block that hasn't been fetched.
    // The caller may warm an immutable range until it can prove it was superseded.
    pub(crate) fn cached_owner(&self, index: u64) -> Option<Option<Receipt>> {
        if let Some(e) = self.patched.get(&index) {
            return Some(Some(e.receipt));
        }
        let Some(inherited) = &self.inherited else {
            return Some(None);
        };
        if index >= inherited.limit.div_ceil(RANGE) {
            return Some(None);
        }
        match inherited.blocks.get(&(index / GROUP)) {
            None => Some(None),
            Some(block) => inherited
                .repaired
                .get()
                .and_then(|all| all.get(&(index / GROUP)))
                .or_else(|| block.loaded.get())
                .map(|extents| extents.get(&index).map(|e| e.receipt)),
        }
    }

    // Eager restoration intentionally reads the entire snapshot. Ordered extents
    // also let it apply an inherited partial final range after a truncation.
    pub(crate) async fn materialized(&self, db: &Database) -> Result<Extents> {
        let mut all = Extents::new();
        if let Some(base) = &self.inherited {
            for (&group, block) in base.blocks.iter() {
                if group >= (base.limit.div_ceil(RANGE)).div_ceil(GROUP) {
                    break;
                }
                self.copy_group(db, block, base, &mut all).await?;
            }
        }
        all.extend(self.patched.clone());
        Ok(all)
    }
    async fn copy_group(
        &self,
        db: &Database,
        block: &Block,
        base: &Inherited,
        into: &mut Extents,
    ) -> Result<()> {
        for (&index, extent) in base.load(db, block).await? {
            if index >= base.limit.div_ceil(RANGE) {
                break;
            }
            let mut extent = extent.clone();
            extent.visible = extent.visible.min(base.limit - index * RANGE);
            into.insert(index, extent);
        }
        Ok(())
    }
}

pub(crate) struct RecoveryIndex {
    bounds: Bounds,
    overlay: Overlay,
}
impl RecoveryIndex {
    pub(crate) const ARCHIVE_INLINE_EXTENTS: usize = 3072;

    #[cfg(all(test, not(target_arch = "wasm32")))]
    pub(crate) fn pack_digests(&self) -> impl Iterator<Item = &[u8]> {
        self.overlay.inherited.iter().flat_map(|base| {
            base.blocks
                .values()
                .map(|block| block.location.pack_digest.as_ref())
        })
    }
    pub(crate) fn receipts(&self) -> (Receipt, Receipt) {
        (self.bounds.checkpoint, self.bounds.tip)
    }
    pub(crate) fn decode(bytes: Bytes, db: &Database) -> Result<Self> {
        Self::decode_with_limit(bytes, db, INLINE)
    }
    #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
    pub(crate) fn decode_archive(bytes: Bytes, db: &Database) -> Result<Self> {
        Self::decode_with_limit(bytes, db, Self::ARCHIVE_INLINE_EXTENTS)
    }
    fn decode_with_limit(bytes: Bytes, db: &Database, inline_limit: usize) -> Result<Self> {
        if bytes.len() > MAX_RECOVERY_INDEX_BYTES {
            return Err(invalid());
        }
        let envelope = SignedIndex::decode(bytes).map_err(|_| invalid())?;
        if envelope.version != SignedIndex::VERSION {
            return Err(invalid());
        }
        mac(db, DOMAIN, &envelope.body)
            .verify_slice(&envelope.mac)
            .map_err(|_| invalid())?;
        let root = Root::decode(envelope.body).map_err(|_| invalid())?;
        let bounds = Bounds {
            checkpoint: root.checkpoint.ok_or_else(invalid)?.try_into()?,
            tip: root.tip.ok_or_else(invalid)?.try_into()?,
            len: root.len,
        };
        let mut overlay = Overlay::new(root.len);
        overlay.preserved = root.preserved;
        if let Some(columns) = root.inline_extents {
            if !root.blocks.is_empty() {
                return Err(invalid());
            }
            overlay.patched = columns.into_extents(bounds, inline_limit)?;
        } else {
            if root.blocks.is_empty() {
                return Err(invalid());
            }
            let mut blocks = BTreeMap::new();
            let mut count = 0usize;
            for r in root.blocks {
                if r.group >= root.len.div_ceil(RANGE).div_ceil(GROUP)
                    || r.count == 0
                    || u64::from(r.count) > GROUP
                    || r.size == 0
                    || r.size as usize > MAX_BLOCK_BYTES
                    || r.offset
                        .checked_add(u64::from(r.size))
                        .is_none_or(|end| end > MAX_RECOVERY_INDEX_BYTES as u64)
                    || r.pack_digest.len() != 32
                    || r.block_digest.len() != 32
                    || blocks
                        .last_key_value()
                        .is_some_and(|(last, _)| *last >= r.group)
                {
                    return Err(invalid());
                }
                count += r.count as usize;
                if count > MAX_EXTENTS {
                    return Err(invalid());
                }
                blocks.insert(
                    r.group,
                    Block {
                        location: r,
                        loaded: OnceCell::new(),
                    },
                );
            }
            overlay.inherited = Some(Inherited {
                bounds,
                limit: root.len,
                blocks: Arc::new(blocks),
                repaired: Arc::default(),
            });
        }
        Self::new(bounds, overlay)
    }
    fn new(bounds: Bounds, overlay: Overlay) -> Result<Self> {
        if bounds.checkpoint.revision == 0
            || bounds.checkpoint.revision >= bounds.tip.revision
            || bounds.checkpoint.id.is_nil()
            || bounds.tip.id.is_nil()
            || overlay.preserved > bounds.len
        {
            return Err(invalid());
        }
        Ok(Self { bounds, overlay })
    }
    pub(crate) fn into_history(
        self,
        tip: &Record,
        checkpoint: Record,
        db: &Database,
    ) -> Result<History> {
        let crate::storage::Payload::Patch(patch) = &tip.payload else {
            return Err(invalid());
        };
        patch.verify(db, tip)?;
        if self.receipts() != (checkpoint.receipt, tip.receipt)
            || !checkpoint.is_checkpoint()
            || patch.len != self.bounds.len
            || checkpoint
                .ranges
                .as_ref()
                .is_none_or(|m| self.overlay.preserved > m.len)
        {
            return Err(invalid());
        }
        History::indexed(checkpoint, tip.clone(), self.overlay)
    }
}

impl History {
    pub(crate) async fn encode_recovery_index(
        &self,
        source: &Database,
        destination: &Database,
    ) -> Result<Option<Bytes>> {
        self.encode_index(source, destination, false).await
    }

    #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
    pub(crate) async fn inline_recovery_index(&self, db: &Database) -> Result<Option<Bytes>> {
        self.encode_index(db, db, true).await
    }

    async fn encode_index(
        &self,
        source: &Database,
        destination: &Database,
        inline_only: bool,
    ) -> Result<Option<Bytes>> {
        let Some(checkpoint) = self.checkpoint_record() else {
            return Ok(None);
        };
        let Some(tip) = self.last().filter(|r| r.is_patch()) else {
            return Ok(None);
        };
        let base_len = checkpoint.ranges.as_ref().ok_or_else(invalid)?.len;
        let overlay = self.overlay(source, base_len)?;
        let (inline_extents, blocks) = if inline_only {
            if overlay.inherited.is_some()
                || overlay.patched.len() > RecoveryIndex::ARCHIVE_INLINE_EXTENTS
            {
                return Ok(None);
            }
            (Some(Columns::from_extents(&overlay.patched)), Vec::new())
        } else {
            let Some(groups) = overlay.encode_groups(source, destination).await? else {
                return Ok(None);
            };
            groups
        };
        let body = Bytes::from(
            Root {
                checkpoint: Some(checkpoint.receipt.into()),
                tip: Some(tip.receipt.into()),
                preserved: overlay.preserved,
                len: overlay.len,
                inline_extents,
                blocks,
            }
            .encode_to_vec(),
        );
        let tag = mac(source, DOMAIN, &body).finalize().into_bytes();
        let envelope = SignedIndex {
            version: SignedIndex::VERSION,
            body,
            mac: Bytes::copy_from_slice(&tag),
        };
        if envelope.encoded_len() > MAX_RECOVERY_INDEX_BYTES {
            return Ok(None);
        }
        Ok(Some(envelope.encode_to_vec().into()))
    }
}

impl Overlay {
    async fn encode_groups(
        &self,
        source: &Database,
        destination: &Database,
    ) -> Result<Option<(Option<Columns>, Vec<BlockRef>)>> {
        if self.inherited.is_none() && self.patched.len() <= INLINE {
            return Ok(Some((
                Some(Columns::from_extents(&self.patched)),
                Vec::new(),
            )));
        }
        if self.patched.len() > MAX_EXTENTS {
            return Ok(None);
        }
        let mut changed: BTreeSet<u64> = self.patched.keys().map(|index| index / GROUP).collect();
        let mut stable = BTreeMap::new();
        if let Some(base) = &self.inherited {
            for (&group, block) in base.blocks.iter() {
                let start = group * GROUP * RANGE;
                if start >= base.limit {
                    break;
                }
                let intact = base.limit == base.bounds.len || base.limit - start >= GROUP * RANGE;
                if intact && !changed.contains(&group) {
                    stable.insert(group, block.location.clone());
                } else {
                    changed.insert(group);
                }
            }
        }
        let mut updated = BTreeMap::new();
        for group in changed {
            let mut entries = Extents::new();
            if let Some(base) = &self.inherited
                && let Some(block) = base.blocks.get(&group)
                && group * GROUP * RANGE < base.limit
            {
                self.copy_group(source, block, base, &mut entries).await?;
            }
            let start = group * GROUP;
            entries.extend(
                self.patched
                    .range(start..start + GROUP)
                    .map(|(&n, e)| (n, e.clone())),
            );
            if !entries.is_empty() {
                updated.insert(group, entries);
            }
        }
        let count = stable.values().map(|r| r.count as usize).sum::<usize>()
            + updated.values().map(Extents::len).sum::<usize>();
        if count > MAX_EXTENTS {
            return Ok(None);
        }
        if count <= INLINE {
            let mut entries = Extents::new();
            if let Some(base) = &self.inherited {
                for group in stable.keys() {
                    self.copy_group(source, &base.blocks[group], base, &mut entries)
                        .await?;
                }
            }
            for group in updated.into_values() {
                entries.extend(group);
            }
            return Ok(Some((Some(Columns::from_extents(&entries)), Vec::new())));
        }
        let mut pack = Vec::new();
        let mut built = Vec::new();
        for (group, entries) in updated {
            let data = Columns::from_extents(&entries).encode_to_vec();
            if pack.len() + data.len() > MAX_RECOVERY_INDEX_BYTES {
                return Ok(None);
            }
            built.push(BlockRef {
                group,
                count: entries.len() as u32,
                pack_digest: Bytes::new(),
                offset: pack.len() as u64,
                size: data.len() as u32,
                block_digest: Bytes::copy_from_slice(&Sha256::digest(&data)),
            });
            pack.extend_from_slice(&data);
        }
        if !built.is_empty() {
            let digest = Bytes::copy_from_slice(&Sha256::digest(&pack));
            destination
                .put_index_pack(&pack_path(destination, &digest), pack.into())
                .await?;
            for mut block in built {
                block.pack_digest = digest.clone();
                stable.insert(block.group, block);
            }
        }
        Ok(Some((None, stable.into_values().collect())))
    }
}
