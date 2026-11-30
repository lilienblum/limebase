//! Bounded, encrypted SQLite pages bundled with a confirmed read snapshot.
use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use turso::core::{
    CipherMode, EncryptionContext, EncryptionKey, Numeric,
    storage::sqlite3_ondisk::{PageType, read_varint},
    types::{ImmutableRecordRef, ValueRef},
};

use crate::{
    Database, History, Record,
    patch::{RANGE, Sources},
};

const CHUNK: usize = RANGE as usize;
const MAX_CHUNKS: usize = 48;
// Shared schema, root and interior pages take priority over lookup leaves.
const MAX_SQLITE_PAGES: usize = 8;
// Extra ciphertext for complete leaf sets of shallow table B-trees.
const LOOKUP_CHUNKS: usize = 8;
const MAX_STORAGE_READS: usize = 16;
// A hash binds each cached chunk to its verified source range. Only the
// selected 4 KiB slices survive the publication, never whole journal groups.
pub(super) type Cache = BTreeMap<u64, ([u8; 32], Bytes)>;

pub(super) fn unpack(
    indices: Vec<u64>,
    bytes: Bytes,
    image_len: u64,
) -> Result<Option<std::sync::Arc<BTreeMap<u64, Bytes>>>> {
    ensure!(
        indices.len() <= MAX_CHUNKS
            && bytes.len() == indices.len() * CHUNK
            && indices.windows(2).all(|p| p[0] < p[1])
            && indices.last().is_none_or(|&i| i < image_len / RANGE),
        "invalid archive snapshot pages"
    );
    if indices.is_empty() {
        return Ok(None);
    }
    let pages = indices
        .into_iter()
        .enumerate()
        .map(|(i, index)| (index, bytes.slice(i * CHUNK..(i + 1) * CHUNK)))
        .collect();
    Ok(Some(std::sync::Arc::new(pages)))
}

struct Reader<'a> {
    local: &'a Database,
    sources: Sources,
    tip: &'a Record,
    previous: &'a Cache,
    selected: Cache,
    last_block: Option<([u8; 32], Bytes)>,
    reads: usize,
}

impl Reader<'_> {
    async fn plain_page(
        &mut self,
        id: u32,
        chunks: usize,
        crypto: &EncryptionContext,
    ) -> Result<Vec<u8>> {
        let start = (u64::from(id) - 1) * chunks as u64;
        let mut page = Vec::with_capacity(chunks * CHUNK);
        for index in start..start + chunks as u64 {
            page.extend_from_slice(&self.chunk(index).await?);
        }
        Ok(crypto.decrypt_page(&page, id as usize)?)
    }

    async fn chunk(&mut self, index: u64) -> Result<Bytes> {
        if let Some((_, bytes)) = self.selected.get(&index) {
            return Ok(bytes.clone());
        }
        ensure!(
            self.selected.len() < MAX_CHUNKS,
            "snapshot discovery byte budget exhausted"
        );
        let source = self
            .sources
            .extent(self.local, index)
            .await?
            .context("missing SQLite page")?;
        ensure!(source.visible == RANGE, "partial SQLite page");
        let bytes = if let Some((hash, bytes)) = self.previous.get(&index)
            && *hash == source.hash
        {
            bytes.clone()
        } else {
            if self
                .last_block
                .as_ref()
                .is_none_or(|(hash, _)| *hash != source.hash)
            {
                ensure!(
                    self.reads < MAX_STORAGE_READS,
                    "snapshot page read budget exhausted"
                );
                self.reads += 1;
                let block = if source.inline
                    && self.tip.receipt == source.receipt
                    && let Some(payload) = self.tip.inline_payload()
                {
                    source.inline_slice(payload)?
                } else {
                    // The journal's general reader can reconstruct a retired
                    // frame from R2. Optional pages must only use local data.
                    let revision = source.receipt.revision;
                    let _pin = if source.inline
                        && self.local.publications.journal_archive.get().is_some()
                    {
                        let pin = crate::local_publication::JournalPin::new(
                            self.local,
                            revision - 1,
                            revision,
                        )
                        .context("writer journal retention unavailable")?;
                        ensure!(
                            self.local
                                .retired_journal_receipt(revision)
                                .await?
                                .is_none(),
                            "archived inline page"
                        );
                        Some(pin)
                    } else {
                        None
                    };
                    source
                        .read_verified_from(self.local, self.local.store.as_ref(), false)
                        .await?
                };
                self.last_block = Some((source.hash, block));
            }
            let at = source.page_offset(index);
            let block = &self.last_block.as_ref().expect("verified source block").1;
            Bytes::copy_from_slice(&block[at..at + CHUNK])
        };
        self.selected.insert(index, (source.hash, bytes.clone()));
        Ok(bytes)
    }
}

fn interior(kind: u8) -> bool {
    matches!(
        PageType::try_from(kind),
        Ok(PageType::IndexInterior | PageType::TableInterior)
    )
}

/// Decode interior child pointers or sqlite_schema.rootpage from a schema
/// leaf. Overflow DDL and wider trees leave further pages for demand reads.
fn children(plain: &[u8], id: u32) -> Vec<u32> {
    let at = if id == 1 { 100 } else { 0 };
    let page_type = PageType::try_from(plain[at]).ok();
    let interior = interior(plain[at]);
    if !interior && page_type != Some(PageType::TableLeaf) {
        return Vec::new();
    }
    let count = u16::from_be_bytes([plain[at + 3], plain[at + 4]]) as usize;
    let pointers = at + if interior { 12 } else { 8 };
    let usable = plain.len() - CipherMode::Aes256Gcm.metadata_size();
    let mut roots = Vec::new();
    for i in 0..count.min(32) {
        let p = pointers + 2 * i;
        let offset = u16::from_be_bytes([plain[p], plain[p + 1]]) as usize;
        let Some(cell) = plain.get(offset..usable) else {
            continue;
        };
        let root = if interior {
            cell.get(..4)
                .map(|n| u32::from_be_bytes(n.try_into().unwrap()))
        } else {
            let Ok((len, n)) = read_varint(cell) else {
                continue;
            };
            // A table leaf keeps a record wholly local up to usable - 35.
            if len > (usable - 35) as u64 {
                continue;
            }
            let Ok((_, m)) = read_varint(&cell[n..]) else {
                continue;
            };
            cell.get(n + m..n + m + len as usize).and_then(|payload| {
                let record = ImmutableRecordRef::from_bin_record(payload);
                let mut fields = record.iter().ok()?;
                for _ in 0..3 {
                    fields.next()?.ok()?;
                }
                match fields.next()?.ok()? {
                    ValueRef::Numeric(Numeric::Integer(id)) => u32::try_from(id).ok(),
                    _ => None,
                }
            })
        };
        if let Some(root) = root.filter(|n| *n > 1) {
            roots.push(root);
            // A schema leaf may list empty tables before the useful roots.
            // Consider up to 32 schema cells while retaining fewer pages.
            if interior && roots.len() == MAX_SQLITE_PAGES {
                break;
            }
        }
    }
    if interior && roots.len() < MAX_SQLITE_PAGES {
        roots.push(u32::from_be_bytes(
            plain[at + 8..at + 12].try_into().unwrap(),
        ));
    }
    roots
}

pub(super) async fn collect(
    local: &Database,
    history: &History,
    cache: &mut Cache,
    room: usize,
) -> Result<(Vec<u64>, Bytes)> {
    // Allow for the repeated index and bytes field headers inside the envelope.
    let limit = MAX_CHUNKS.min(room.saturating_sub(16) / (CHUNK + 10));
    if limit == 0 {
        return Ok((vec![], Bytes::new()));
    }
    let base = history.checkpoint_record().context("missing checkpoint")?;
    let map = base.ranges.as_ref().context("missing checkpoint ranges")?;
    let sources = Sources::new(local, base, map, history)?;
    let len = sources.overlay.len;
    let mut reader = Reader {
        local,
        sources,
        tip: history.last().context("missing tip")?,
        previous: cache,
        selected: BTreeMap::new(),
        last_block: None,
        reads: 0,
    };
    let first = reader.chunk(0).await?;
    let size = crate::sqlite_file::page_size(&first)?;
    ensure!(
        size >= CHUNK && len.is_multiple_of(size as u64),
        "unsupported snapshot page geometry"
    );
    let crypto = EncryptionContext::new(
        CipherMode::Aes256Gcm,
        &EncryptionKey::new_256(local.key),
        size,
    )?;
    let chunks = size / CHUNK;
    let max_pages = MAX_SQLITE_PAGES.min(limit / chunks);
    let page_count = len / size as u64;
    let mut todo = VecDeque::from([(1u32, true)]);
    let mut packed_pages = BTreeSet::new();
    let mut trees = Vec::new();
    let mut lookup_tables = Vec::new();
    while let Some((id, schema)) = todo.pop_front() {
        if id == 0 || u64::from(id) > page_count || packed_pages.contains(&id) {
            continue;
        }
        if packed_pages.len() >= max_pages {
            break;
        }
        let page = match reader.plain_page(id, chunks, &crypto).await {
            Ok(page) => page,
            Err(err) if id == 1 => return Err(err),
            Err(_) => continue,
        };
        if !schema && page[3..5] == [0, 0] && !interior(page[0]) {
            continue;
        }
        packed_pages.insert(id);
        if schema {
            let schema_child = interior(page[if id == 1 { 100 } else { 0 }]);
            todo.extend(children(&page, id).into_iter().map(|p| (p, schema_child)));
        } else if interior(page[0]) {
            let siblings = children(&page, id);
            let fanout = usize::from(u16::from_be_bytes([page[3], page[4]])) + 1;
            if page[0] == PageType::TableInterior as u8
                && fanout == siblings.len()
                && fanout * chunks <= LOOKUP_CHUNKS
            {
                lookup_tables.push(siblings.clone());
            }
            trees.push(siblings);
        }
    }
    // A SQLite B-tree is balanced. Once one child is a leaf, skip all its
    // siblings. Upper interior pages are shared by many unrelated lookups.
    'trees: for siblings in trees {
        for id in siblings {
            if packed_pages.len() >= max_pages {
                break 'trees;
            }
            if id == 0 || u64::from(id) > page_count || packed_pages.contains(&id) {
                continue;
            }
            let Ok(page) = reader.plain_page(id, chunks, &crypto).await else {
                break;
            };
            if !interior(page[0]) {
                break;
            }
            packed_pages.insert(id);
        }
    }
    // A lookup by foreign key otherwise depends on a second remote leaf
    // after reading the referencing row. Give the spare space to the
    // smallest complete tables first, after preserving the upper-tree pages.
    let mut lookup_budget = (limit / chunks - packed_pages.len()).min(LOOKUP_CHUNKS / chunks);
    lookup_tables.sort_by_key(Vec::len);
    'tables: for leaves in lookup_tables {
        if leaves.len() > lookup_budget {
            break;
        }
        for &id in &leaves {
            if id == 0 || u64::from(id) > page_count || packed_pages.contains(&id) {
                continue 'tables;
            }
            let Ok(page) = reader.plain_page(id, chunks, &crypto).await else {
                continue 'tables;
            };
            if page[0] != PageType::TableLeaf as u8 {
                continue 'tables;
            }
        }
        lookup_budget -= leaves.len();
        packed_pages.extend(leaves);
    }
    let mut packed = Vec::with_capacity(packed_pages.len() * size);
    let mut indices = Vec::with_capacity(packed_pages.len() * chunks);
    for id in packed_pages {
        let start = (u64::from(id) - 1) * chunks as u64;
        for index in start..start + chunks as u64 {
            indices.push(index);
            packed.extend_from_slice(&reader.selected[&index].1);
        }
    }
    *cache = reader.selected;
    Ok((indices, packed.into()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn incomplete_schema_cells_are_skipped() {
        let mut page = vec![0; CHUNK];
        page[100] = PageType::TableLeaf as u8;
        page[103..105].copy_from_slice(&2u16.to_be_bytes());
        page[108..110].copy_from_slice(&128u16.to_be_bytes());
        page[110..112].copy_from_slice(&(CHUNK as u16 - 2).to_be_bytes());
        // The first cell's record declares a text value with missing bytes;
        // the second cell points into the encryption trailer.
        page[128..135].copy_from_slice(&[5, 1, 5, 21, 0, 0, 1]);
        assert!(children(&page, 1).is_empty());
    }
}
