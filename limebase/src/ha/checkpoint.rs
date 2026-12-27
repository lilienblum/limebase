//! Exact physical checkpoints. Later MVCC bytes belong to one specific
//! encrypted base. Never ask a follower to independently checkpoint its log.
//! Complete images between the trim floor and the committed tip are immutable
//! Raft records. At trim, fold their pages into a single durable local base.
use super::journal_db::{Connection, params};
use super::*;
use crate::native_archive::incremental::PAGE;
use std::{
    fs::File,
    io::{Read, Seek, SeekFrom, Write},
};

const RECORD: usize = PAGE + 4;
const PER_PART: usize = 4 * 1024 * 1024 / RECORD;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Checkpoint {
    parent: Option<Uuid>,
    pages: u32,
    changed: u32,
}

fn base(c: &Connection, name: &str, through: u64) -> Result<Option<(u64, Meta)>> {
    storage::fetch(
        c,
        "SELECT i,meta FROM log WHERE name=? AND i<=? AND image=1 AND final=1 ORDER BY i DESC LIMIT 1",
        params![name, through],
    )
}

impl Feed {
    pub(super) async fn replicate_checkpoint(&self, meta: &mut Meta) -> Result<u64> {
        let mut file = File::open(self._temp.path().join("main.db"))?;
        let len = file.metadata()?.len();
        ensure!(
            len > 0 && len.is_multiple_of(PAGE as u64),
            "invalid checkpoint size"
        );
        let pages = u32::try_from(len / PAGE as u64)?;
        let prior = {
            let c = self.group.journal.reader()?;
            base(&c, &self.name, storage::hard_state(&c)?.commit)?
        };
        let (parent, old_pages) = match prior {
            Some((_, m)) => {
                ensure!(m.owner == self.owner, "checkpoint owner changed");
                (
                    Some(m.batch),
                    m.checkpoint.context("missing checkpoint descriptor")?.pages,
                )
            }
            None => (None, 0),
        };
        let (changed, mut ids) = self.tracking.take(old_pages, pages)?;
        meta.checkpoint = Some(Checkpoint {
            parent,
            pages,
            changed,
        });
        let mut remaining = changed as usize;
        let mut next = 0;
        // Include a final record even for a metadata-only generation change.
        loop {
            let n = remaining.min(PER_PART);
            let (f, it, pos, bytes) = tokio::task::spawn_blocking(move || {
                let mut bytes = vec![0; n * RECORD];
                for slot in bytes.as_chunks_mut::<RECORD>().0 {
                    let id = ids.next().context("missing tracked page")?;
                    if id != next {
                        file.seek(SeekFrom::Start(id as u64 * PAGE as u64))?;
                    }
                    slot[..4].copy_from_slice(&id.to_le_bytes());
                    file.read_exact(&mut slot[4..])?;
                    next = id + 1;
                }
                anyhow::Ok((file, ids, next, bytes))
            })
            .await??;
            (file, ids, next) = (f, it, pos);
            remaining -= n;
            meta.last = remaining == 0;
            let index = self
                .group
                .propose(self.term, meta.clone(), bytes.into())
                .await?;
            if meta.last {
                return Ok(index);
            }
            meta.part += 1;
        }
    }
}

// Check the whole chain even when installing an empty change. A gap in new
// pages must never become a hole in a valid-looking recovered database.
fn apply(
    c: &Connection,
    prior: Option<&Meta>,
    m: &Meta,
    mut put: impl FnMut(u32, &[u8]) -> Result<()>,
) -> Result<u32> {
    let cp = m.checkpoint.context("missing checkpoint descriptor")?;
    ensure!(
        m.last
            && m.after.is_none()
            && cp.pages > 0
            && cp.changed <= cp.pages
            && cp.parent == prior.map(|p| p.batch)
            && prior.is_none_or(|p| p.owner == m.owner && p.name == m.name),
        "checkpoint predecessor mismatch"
    );
    let mut covered = match prior {
        Some(p) => {
            p.checkpoint
                .context("missing checkpoint predecessor")?
                .pages
        }
        None => 0,
    };
    let mut last = None;
    let mut count = 0u64;
    storage::visit_batch(c, m, |bytes| {
        let (records, rest) = bytes.as_chunks::<RECORD>();
        ensure!(rest.is_empty(), "truncated checkpoint page");
        for record in records {
            let id = u32::from_le_bytes(record[..4].try_into()?);
            ensure!(
                id < cp.pages && last.is_none_or(|prev| prev < id) && id <= covered,
                "missing, repeated or out-of-range page"
            );
            put(id, &record[4..])?;
            covered = covered.max(id + 1);
            last = Some(id);
            count += 1;
        }
        Ok(())
    })?;
    ensure!(
        count == u64::from(cp.changed) && covered >= cp.pages,
        "incomplete checkpoint"
    );
    Ok(cp.pages)
}

// Called inside the transaction that advances the durable Raft floor and
// deletes obsolete entries. Never rewrite an entry that a peer could request.
pub(super) fn fold(
    c: &Connection,
    prior: u64,
    floor: u64,
) -> Result<std::collections::BTreeMap<String, u64>> {
    let mut heads = std::collections::BTreeMap::new();
    let mut images =
        c.prepare("SELECT i,meta FROM log WHERE image=1 AND final=1 AND i>? AND i<=? ORDER BY i")?;
    let mut rows = images.query(params![prior, floor])?;
    let mut put =
        c.prepare("INSERT OR REPLACE INTO checkpoint_pages(name,page,data) VALUES(?,?,?)")?;
    while let Some(row) = rows.next()? {
        let i: u64 = row.get(0)?;
        let m: Meta = serde_json::from_slice(row.blob(1)?)?;
        let before = base(c, &m.name, i - 1)?;
        let pages = apply(c, before.as_ref().map(|(_, m)| m), &m, |id, bytes| {
            put.execute(params![m.name, id, bytes])?;
            Ok(())
        })?;
        c.execute(
            "DELETE FROM checkpoint_pages WHERE name=? AND page>=?",
            params![m.name, pages],
        )?;
        heads.insert(m.name, i);
    }
    Ok(heads)
}

pub(super) fn materialize(
    c: &Connection,
    name: &str,
    through: u64,
    mut file: File,
) -> Result<Meta> {
    let floor: u64 = c.query_row("SELECT floor FROM state", [], |r| r.get(0))?;
    let mut previous = base(c, name, floor)?;
    if let Some((at, m)) = &previous {
        ensure!(*at <= through, "checkpoint already trimmed");
        let expected = m.checkpoint.context("missing folded checkpoint")?.pages;
        let mut q =
            c.prepare("SELECT page,data FROM checkpoint_pages WHERE name=? ORDER BY page")?;
        let mut rows = q.query(params![name])?;
        let mut next = 0u32;
        while let Some(row) = rows.next()? {
            let bytes = row.blob(1)?;
            ensure!(
                row.get::<u32>(0)? == next && bytes.len() == PAGE && next < expected,
                "corrupt folded checkpoint"
            );
            file.write_all(bytes)?;
            next += 1;
        }
        ensure!(next == expected, "incomplete folded checkpoint");
    }
    let mut q = c.prepare(
        "SELECT i,meta FROM log WHERE name=? AND image=1 AND final=1 AND i>? AND i<=? ORDER BY i",
    )?;
    let mut rows = q.query(params![name, floor, through])?;
    while let Some(row) = rows.next()? {
        let m: Meta = serde_json::from_slice(row.blob(1)?)?;
        let mut pos = None;
        let pages = apply(c, previous.as_ref().map(|(_, m)| m), &m, |id, bytes| {
            if pos != Some(id) {
                file.seek(SeekFrom::Start(id as u64 * PAGE as u64))?;
            }
            file.write_all(bytes)?;
            pos = Some(id + 1);
            Ok(())
        })?;
        file.set_len(pages as u64 * PAGE as u64)?;
        previous = Some((row.get(0)?, m));
    }
    let (index, m) = previous.context("missing checkpoint")?;
    ensure!(index == through, "incomplete checkpoint history");
    Ok(m)
}

#[cfg(test)]
mod tests {
    use super::*;
    use raft::prelude::{Entry, HardState};

    fn image(batch: u128, parent: Option<u128>, pages: u32, changed: u32) -> Meta {
        Meta {
            name: "/sql/shop".into(),
            owner: Uuid::from_u128(1),
            stamp: batch as u64,
            receipt: None,
            after: None,
            end: vec![],
            batch: Uuid::from_u128(batch),
            part: 0,
            last: true,
            export: true,
            incremental: false,
            trim: 0,
            dirty: false,
            checkpoint: Some(Checkpoint {
                parent: parent.map(Uuid::from_u128),
                pages,
                changed,
            }),
        }
    }

    fn save(j: &Journal, i: u64, m: Meta, records: &[(u32, u8)]) -> Result<()> {
        let mut bytes = vec![];
        for &(id, value) in records {
            bytes.extend_from_slice(&id.to_le_bytes());
            bytes.extend_from_slice(&[value; PAGE]);
        }
        let entry = Entry {
            index: i,
            term: 1,
            data: join(&m, &bytes)?.into(),
            ..Default::default()
        };
        j.save(
            &[entry],
            Some(&HardState {
                term: 1,
                commit: i,
                ..Default::default()
            }),
        )
    }

    fn check(j: &Journal, index: u64, expected: &[u8]) -> Result<()> {
        let mut out = tempfile::tempfile()?;
        materialize(&j.reader()?, "/sql/shop", index, out.try_clone()?)?;
        out.rewind()?;
        let mut bytes = vec![];
        out.read_to_end(&mut bytes)?;
        ensure!(bytes.len() == expected.len() * PAGE);
        for (data, v) in bytes.as_chunks::<PAGE>().0.iter().zip(expected) {
            ensure!(data == &[*v; PAGE]);
        }
        Ok(())
    }

    #[test]
    fn export_limit_cannot_skip_a_store_with_a_later_update() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let j = Journal::open(dir.path(), 1, b"test")?;
        // Repeated writes to shop surround 512 other stores' initial images.
        let mut entries = Vec::new();
        for i in 1..=1540 {
            let mut m = image(i.into(), None, 1, 0);
            if (515..=1026).contains(&i) {
                m.name = format!("/sql/other{i}");
            } else {
                m.after = Some(vec![]);
                m.checkpoint = None;
            }
            entries.push(Entry {
                index: i,
                term: 1,
                data: join(&m, &[])?.into(),
                ..Default::default()
            });
        }
        j.save(
            &entries,
            Some(&HardState {
                term: 1,
                commit: 1540,
                ..Default::default()
            }),
        )?;
        let first = j.exports(0, 1540)?;
        assert_eq!(first.len(), 512);
        assert_eq!(first[0].index, 514);
        assert_eq!(first.last().unwrap().index, 1025);
        // The remaining 514 writes to one hot store still coalesce.
        let tail = j.exports(1025, 1540)?;
        assert_eq!(tail.len(), 2);
        assert_eq!((tail[0].index, tail[1].index), (1026, 1540));
        Ok(())
    }

    #[test]
    fn trim_inside_a_batch_keeps_the_old_base_until_the_final_part() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let open = || Journal::open(dir.path(), 3, b"test");
        let j = open()?;
        save(&j, 1, image(1, None, 3, 3), &[(0, 1), (1, 2), (2, 3)])?;
        let mut first = image(2, Some(1), 4, 2);
        first.last = false;
        first.trim = 1;
        save(&j, 2, first.clone(), &[(1, 7)])?;
        drop(j);
        let j = open()?;
        check(&j, 1, &[1, 2, 3])?;
        assert_eq!(j.latest("/sql/shop")?.unwrap().0, 1);
        save(
            &j,
            3,
            Meta {
                last: true,
                part: 1,
                trim: 2,
                ..first
            },
            &[(3, 8)],
        )?;
        check(&j, 3, &[1, 7, 3, 8])?;
        save(
            &j,
            4,
            Meta {
                trim: 3,
                ..image(3, Some(2), 2, 0)
            },
            &[],
        )?;
        check(&j, 3, &[1, 7, 3, 8])?;
        check(&j, 4, &[1, 7])?;
        save(
            &j,
            5,
            Meta {
                trim: 4,
                ..image(4, Some(3), 3, 1)
            },
            &[(2, 9)],
        )?;
        drop(j);
        let j = open()?;
        assert!(check(&j, 3, &[1, 7, 3, 8]).is_err());
        check(&j, 5, &[1, 7, 9])?;
        Ok(())
    }

    #[test]
    fn invalid_image_cannot_advance_the_trim_floor() -> Result<()> {
        for (meta, records) in [
            (image(2, Some(99), 2, 1), vec![(0, 2)]),
            (image(2, Some(1), 2, 2), vec![(0, 2), (0, 7)]),
            (image(2, Some(1), 4, 1), vec![(3, 8)]),
            (image(2, Some(1), 2, 2), vec![(0, 2)]),
            (
                Meta {
                    part: 1,
                    ..image(2, Some(1), 2, 1)
                },
                vec![(0, 2)],
            ),
        ] {
            let dir = tempfile::tempdir()?;
            let j = Journal::open(dir.path(), 3, b"test")?;
            save(&j, 1, image(1, None, 2, 2), &[(0, 4), (1, 5)])?;
            save(&j, 2, meta, &records)?;
            assert!(materialize(&j.reader()?, "/sql/shop", 2, tempfile::tempfile()?).is_err());
            assert!(
                save(
                    &j,
                    3,
                    Meta {
                        trim: 2,
                        ..image(3, Some(2), 2, 0)
                    },
                    &[]
                )
                .is_err()
            );
            assert_eq!(j.hard()?.commit, 2);
            let floor: u64 = j
                .reader()?
                .query_row("SELECT floor FROM state", [], |r| r.get(0))?;
            assert_eq!(floor, 0);
            check(&j, 1, &[4, 5])?;
        }
        Ok(())
    }
}
