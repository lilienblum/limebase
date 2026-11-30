//! A publication owns a contiguous interval of revisions. Independent writers
//! starting at the same tip compete for the same create-only object. Groups
//! never cross a window boundary, so arbitrary receipts have bounded lookup.
use bytes::{Buf, Bytes};
#[cfg(not(target_arch = "wasm32"))]
use bytes::{BufMut, BytesMut};
use hmac::{Hmac, Mac};
use object_store::ObjectStore;
use sha2::Sha256;
use std::collections::VecDeque;

use crate::{Database, Error, Result};

pub(super) const WINDOW: u64 = 16;
const MAGIC: &[u8] = b"\0LBG1";
const TAG: usize = 32;

pub(super) fn capacity(start: u64) -> usize {
    (WINDOW - (start.saturating_sub(1) % WINDOW)) as usize
}

pub(super) struct Group {
    pub start: u64,
    pub(super) slots: Vec<Bytes>,
}

impl Group {
    pub(super) fn encoded_len(&self) -> usize {
        if self.slots.len() == 1 {
            return self.slots[0].len();
        }
        MAGIC.len() + TAG + self.slots.iter().map(|slot| 4 + slot.len()).sum::<usize>()
    }

    pub fn end(&self) -> u64 {
        self.start + (self.slots.len() - 1) as u64
    }

    pub(super) fn single(start: u64, slot: Bytes) -> Self {
        Self {
            start,
            slots: vec![slot],
        }
    }

    pub(super) fn member(&self, revision: u64) -> Result<&Bytes> {
        revision
            .checked_sub(self.start)
            .and_then(|offset| usize::try_from(offset).ok())
            .and_then(|index| self.slots.get(index))
            .ok_or_else(|| Error::Invalid("invalid commit group location".into()))
    }
}

fn signer(db: &Database, start: u64) -> Hmac<Sha256> {
    let mut mac = Hmac::new_from_slice(&db.key).expect("32 byte key");
    mac.update(b"limebase/commit-group/v1\0");
    let prefix = db.prefix.as_ref().as_bytes();
    mac.update(&(prefix.len() as u64).to_be_bytes());
    mac.update(prefix);
    mac.update(&start.to_be_bytes());
    mac
}

#[cfg(not(target_arch = "wasm32"))]
pub(super) fn encode(db: &Database, start: u64, slots: &[Bytes]) -> Result<Bytes> {
    if slots.len() < 2 || slots.len() > capacity(start) {
        return Err(Error::Invalid("invalid publication group size".into()));
    }
    let mut bytes = BytesMut::new();
    bytes.extend_from_slice(MAGIC);
    for slot in slots {
        bytes.put_u32(
            slot.len()
                .try_into()
                .map_err(|_| Error::Invalid("oversized commit record".into()))?,
        );
        bytes.extend_from_slice(slot);
    }
    let mut mac = signer(db, start);
    mac.update(&bytes);
    bytes.extend_from_slice(&mac.finalize().into_bytes());
    Ok(bytes.freeze())
}

pub(super) fn decode(db: &Database, start: u64, mut bytes: Bytes) -> Result<Group> {
    if !bytes.starts_with(MAGIC) {
        return Ok(Group::single(start, bytes));
    }
    let invalid = || Error::Invalid(format!("invalid publication group at revision {start}"));
    if bytes.len() < MAGIC.len() + TAG {
        return Err(invalid());
    }
    let tag = bytes.split_off(bytes.len() - TAG);
    let mut mac = signer(db, start);
    mac.update(&bytes);
    mac.verify_slice(&tag).map_err(|_| invalid())?;
    bytes.advance(MAGIC.len());
    let mut slots = Vec::new();
    while !bytes.is_empty() {
        if bytes.len() < 4 || slots.len() >= capacity(start) {
            return Err(invalid());
        }
        let len = bytes.get_u32() as usize;
        if len == 0 || len > bytes.len() || start.checked_add(slots.len() as u64).is_none() {
            return Err(invalid());
        }
        slots.push(bytes.split_to(len));
    }
    if slots.len() < 2 {
        return Err(invalid());
    }
    Ok(Group { start, slots })
}

// Locations bound random access and avoid a backwards walk for the next
// publication. Neither receipt lookup nor a new scan may trust cached bytes.
#[derive(Clone, Default)]
pub(super) struct Directory {
    recent: VecDeque<(u64, u64)>,
}

impl Directory {
    fn remember(&mut self, start: u64, end: u64) {
        if !self.recent.contains(&(start, end)) {
            if self.recent.len() == WINDOW as usize * 2 {
                self.recent.pop_front();
            }
            self.recent.push_back((start, end));
        }
    }

    fn location(&self, revision: u64) -> (Option<(u64, u64)>, bool) {
        let mut successor = false;
        for &(start, end) in self.recent.iter().rev() {
            if (start..=end).contains(&revision) {
                return (Some((start, end)), false);
            }
            successor |= end.checked_add(1) == Some(revision);
        }
        (None, successor)
    }
}

impl Database {
    pub(super) async fn physical_group(
        &self,
        store: &dyn ObjectStore,
        start: u64,
    ) -> Result<Option<Group>> {
        match store.get(&self.canonical_record_path(start)).await {
            Ok(object) => Ok(Some(decode(self, start, object.bytes().await?)?)),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(err) => Err(err.into()),
        }
    }

    pub(super) async fn canonical_group(
        &self,
        store: &dyn ObjectStore,
        revision: u64,
    ) -> Result<Option<Group>> {
        if revision == 0 {
            return Ok(None);
        }
        // A writer's replica disk and its authority can use different physical
        // groupings for the same logical revisions.
        let shared = std::ptr::eq(store, self.store.as_ref());
        let (known, successor) = if shared {
            self.known_group(revision)
        } else {
            (None, false)
        };
        let start = known.map_or(revision, |(start, _)| start);
        let exact = self.physical_group(store, start).await?;
        if let Some((start, end)) = known {
            if end > start && exact.as_ref().is_none_or(|group| group.end() != end) {
                return Err(Error::Invalid(format!(
                    "missing or changed publication group at revision {start}"
                )));
            }
            return Ok(exact);
        }

        // Seed slots live in a separate namespace. The first physical group
        // on that disk can therefore start in the middle of a window. The
        // authority's group boundaries are independent of its replica cache.
        let seed = if shared {
            self.replica_base.get()
        } else {
            self.writer_cache
                .as_ref()
                .filter(|cache| std::ptr::eq(store, cache.disk.as_ref()))
                .and_then(|cache| cache.seed.get())
        };
        let window = revision - ((revision - 1) % WINDOW);
        let floor = seed
            .filter(|base| base.tip.revision < revision)
            .map_or(window, |base| window.max(base.tip.revision + 1));
        let found = if exact.is_some() || successor || revision == floor {
            exact
        } else {
            // A random lookup can land inside a group. Walk from the fixed
            // boundary, skipping whole publications, without listing the log.
            let mut at = floor;
            loop {
                let Some(group) = self.physical_group(store, at).await? else {
                    break None;
                };
                if group.end() >= revision {
                    break Some(group);
                }
                at = group.end() + 1;
                if at == revision {
                    break None;
                }
            }
        };
        if shared && let Some(group) = &found {
            self.remember_publication(group.start, group.end());
        }
        Ok(found)
    }

    pub(super) fn known_group(&self, revision: u64) -> (Option<(u64, u64)>, bool) {
        self.publications.groups.lock().unwrap().location(revision)
    }

    pub(super) fn remember_publication(&self, start: u64, end: u64) {
        self.publications
            .groups
            .lock()
            .unwrap()
            .remember(start, end);
    }
}
