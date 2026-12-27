//! Read the sealed checkpoint only. A page is a B-tree page only if it is
//! reachable from a captured schema root via interior child pointers. In
//! particular, never interpret arbitrary blob/overflow bytes as a page header.
use anyhow::{Context, Result, ensure};
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use turso::core::{
    EncryptionContext,
    storage::sqlite3_ondisk::{payload_overflows, read_varint},
};

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Other,
    Tree,
    Trunk,
    Free,
}

pub(super) struct Layout {
    kinds: Vec<Kind>,
    usable: usize,
}

fn u16_at(b: &[u8], i: usize) -> Result<usize> {
    Ok(u16::from_be_bytes(b.get(i..i + 2).context("short page field")?.try_into()?) as usize)
}
fn u32_at(b: &[u8], i: usize) -> Result<usize> {
    Ok(u32::from_be_bytes(
        b.get(i..i + 4)
            .context("short page reference")?
            .try_into()?,
    ) as usize)
}

impl Layout {
    fn mark(&mut self, id: usize, kind: Kind) -> Result<()> {
        let slot = self.kinds.get_mut(id).context("page outside checkpoint")?;
        ensure!(
            id > 1 && *slot == Kind::Other,
            "invalid or repeated page {id}"
        );
        *slot = kind;
        Ok(())
    }

    // Scan only freelist trunks and B-tree interiors. At each level, the
    // rightmost child tells us if the next level is a leaf level. Validate
    // page types again when reading the actual image sequentially.
    pub(super) fn inspect(
        file: &mut File,
        e: &EncryptionContext,
        page_size: usize,
        roots: &[u32],
    ) -> Result<Option<Self>> {
        let size = file.metadata()?.len();
        let n = usize::try_from(size / page_size as u64)?;
        // At most one byte per page plus the small interior traversal stack.
        if !(2..=256 * 1024 * 1024).contains(&n) || !size.is_multiple_of(page_size as u64) {
            return Ok(None);
        }
        let mut buf = vec![0; page_size];
        let mut fetch = |id: usize| -> Result<Vec<u8>> {
            ensure!((1..=n).contains(&id), "invalid checkpoint page {id}");
            file.seek(SeekFrom::Start((id - 1) as u64 * page_size as u64))?;
            file.read_exact(&mut buf)?;
            Ok(e.decrypt_page(&buf, id)?)
        };
        let h = fetch(1)?;
        if u32_at(&h, 28)? != n || u32_at(&h, 52)? != 0 {
            return Ok(None);
        }
        let usable = page_size - usize::from(h[20]);
        let mut this = Self {
            kinds: vec![Kind::Other; n + 1],
            usable,
        };
        let mut trunk = u32_at(&h, 32)?;
        let mut free = 0;
        while trunk != 0 {
            this.mark(trunk, Kind::Trunk)?;
            let p = fetch(trunk)?;
            let count = u32_at(&p, 4)?;
            ensure!(count <= (usable - 8) / 4, "invalid freelist trunk");
            for k in 0..count {
                this.mark(u32_at(&p, 8 + k * 4)?, Kind::Free)?;
            }
            free += 1 + count;
            trunk = u32_at(&p, 0)?;
        }
        ensure!(free == u32_at(&h, 36)?, "checkpoint freelist count differs");
        let mut pending = Vec::new();
        for &root in roots {
            this.mark(root as usize, Kind::Tree)?;
            pending.push(root as usize);
        }
        while let Some(id) = pending.pop() {
            let p = fetch(id)?;
            if matches!(p[0], 10 | 13) {
                continue;
            }
            ensure!(matches!(p[0], 2 | 5), "bad interior page {id}");
            let count = u16_at(&p, 3)?;
            ensure!(12 + count * 2 <= usable, "invalid interior pointer array");
            let right = u32_at(&p, 8)?;
            let interior = matches!(fetch(right)?[0], 2 | 5);
            for k in 0..=count {
                let child = if k == count {
                    right
                } else {
                    let at = u16_at(&p, 12 + 2 * k)?;
                    ensure!(
                        at >= 12 + count * 2 && at + 4 <= usable,
                        "bad interior cell"
                    );
                    u32_at(&p, at)?
                };
                this.mark(child, Kind::Tree)?;
                if interior {
                    pending.push(child);
                }
            }
        }
        // Skip expensive encoding for dense images. Uniform sampling only
        // chooses the format. It never decides which bytes are disposable.
        let samples = n.min(64);
        let mut holes = 0;
        for i in 0..samples {
            let id = 1 + (i as u64 * n as u64 / samples as u64) as usize;
            match this.kinds[id] {
                Kind::Free => holes += usable,
                Kind::Tree => holes += this.clean(id, &mut fetch(id)?)?,
                _ => {}
            }
        }
        Ok((holes * 8 >= samples * usable || free * 8 >= n).then_some(this))
    }

    pub(super) fn clean(&self, id: usize, p: &mut [u8]) -> Result<usize> {
        match self.kinds[id] {
            Kind::Free => {
                p.fill(0);
                Ok(self.usable)
            }
            Kind::Tree if matches!(p[0], 10 | 13) => clean_leaf(&mut p[..self.usable]),
            Kind::Tree => {
                ensure!(matches!(p[0], 2 | 5), "invalid B-tree page");
                Ok(0)
            }
            Kind::Other | Kind::Trunk => Ok(0),
        }
    }
}

// Only erase the unused area and the bodies of explicitly linked freeblocks.
// Keep the cell pointer array, cell contents (including overflow references),
// unlinked fragments, freeblock headers and page numbers intact.
fn clean_leaf(p: &mut [u8]) -> Result<usize> {
    let count = u16_at(p, 3)?;
    let gap = 8 + 2 * count;
    let content = u16_at(p, 5)?;
    ensure!(gap <= content && content <= p.len(), "bad leaf cell area");
    let mut blocks = Vec::new();
    let mut at = u16_at(p, 1)?;
    let mut floor = content;
    while at != 0 {
        let len = u16_at(p, at + 2)?;
        ensure!(
            at >= floor && len >= 4 && at + len <= p.len(),
            "invalid freeblock chain"
        );
        blocks.push(at..at + len);
        floor = at + len;
        at = u16_at(p, at)?;
    }
    // Reject overlapping pointers even if the image authenticated. A corrupt
    // freeblock must never cause live payload to be erased in a backup.
    // SQLite file format section 1.6. Turso's threshold helpers are private.
    // payload_overflows includes the four-byte overflow pointer when present.
    let min = (p.len() - 12) * 32 / 255 - 23;
    let max = if p[0] == 13 {
        p.len() - 35
    } else {
        (p.len() - 12) * 64 / 255 - 23
    };
    for i in 0..count {
        let start = u16_at(p, 8 + i * 2)?;
        ensure!(start >= content && start < p.len(), "bad leaf cell pointer");
        let (len, n) = read_varint(&p[start..])?;
        ensure!(len <= i32::MAX as u64, "invalid record length");
        let mut body = start + n;
        if p[0] == 13 {
            body += read_varint(&p[body..])?.1;
        }
        let local = payload_overflows(len as usize, max, min, p.len()).unwrap_or(len as usize);
        let end = body + local;
        ensure!(end <= p.len(), "leaf payload outside page");
        let j = blocks.partition_point(|hole| hole.end <= start);
        ensure!(
            blocks.get(j).is_none_or(|h| h.start >= end),
            "cell overlaps freeblock"
        );
    }
    p[gap..content].fill(0);
    let mut cleared = content - gap;
    for block in blocks {
        cleared += block.len() - 4;
        p[block.start + 4..block.end].fill(0);
    }
    Ok(cleared)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn leaf() -> Vec<u8> {
        let mut bytes = vec![0xaa; 484];
        bytes[..10].copy_from_slice(&[13, 0, 122, 0, 1, 0, 100, 0, 0, 100]);
        bytes[100..102].copy_from_slice(&[20, 1]);
        bytes[122..126].copy_from_slice(&[0, 0, 0, 10]);
        bytes
    }

    #[test]
    fn only_the_gap_and_freeblock_body_are_disposable() -> Result<()> {
        let mut bytes = leaf();
        let mut expected = bytes.clone();
        expected[10..100].fill(0);
        expected[126..132].fill(0);
        assert_eq!(clean_leaf(&mut bytes)?, 96);
        assert_eq!(bytes, expected);
        Ok(())
    }

    #[test]
    fn reject_bad_links_and_overlaps_before_mutating_a_leaf() {
        for (offset, value) in [(100, 21), (123, 122), (125, 3), (9, 126), (9, 99), (6, 9)] {
            let mut bytes = leaf();
            bytes[offset] = value;
            let original = bytes.clone();
            assert!(clean_leaf(&mut bytes).is_err(), "{offset}");
            assert_eq!(bytes, original);
        }
    }

    #[test]
    fn overflow_data_that_looks_like_a_leaf_is_untouched() -> Result<()> {
        let layout = Layout {
            kinds: vec![Kind::Other; 3],
            usable: 484,
        };
        let mut bytes = leaf();
        assert_eq!(layout.clean(2, &mut bytes)?, 0);
        assert_eq!(bytes, leaf());
        Ok(())
    }
}
