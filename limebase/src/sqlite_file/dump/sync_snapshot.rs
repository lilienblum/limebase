use std::collections::BTreeSet;

use bytes::Bytes;

use super::{Dump, Pin};
use crate::{Database, Error, History, Receipt, Result, patch::RANGE, storage::Payload};

/// A private, immutable plaintext view. Each response holds its own revision
/// even as SQL transactions continue publishing on the writer.
pub(crate) struct SyncSnapshot {
    dump: Dump,
    pages: u32,
}

impl SyncSnapshot {
    /// A valid SQLite database may use a page size the device protocol cannot represent.
    pub(crate) async fn open(db: &Database, at: Option<Receipt>) -> Result<Option<Self>> {
        let tx = if let Some(tip) = at {
            let (_opening, captured) = db.pin_dump_history().await?;
            if db.receipt_at(tip.revision).await? != Some(tip) {
                return Err(Error::Conflict(tip.revision));
            }
            let cached = db.read_cache.lock().unwrap().checkpoint_receipt();
            let checkpoint = captured
                .checkpoint_receipt()
                .filter(|r| r.revision <= tip.revision)
                .or_else(|| cached.filter(|r| r.revision <= tip.revision));
            let base = match checkpoint {
                Some(base) => base,
                None => db.receipt_at(1).await?.ok_or(Error::Conflict(1))?,
            };
            let mut history = Pin {
                checkpoint: base,
                tip,
            }
            .history(db, captured)
            .await?;
            db.restore_transaction(&mut history).await?
        } else {
            db.begin().await?
        };
        if tx.parent.is_none() {
            return Self::empty(db).await;
        }
        Self::compatible(Dump::open(tx).await?)
    }

    pub(crate) async fn empty(db: &Database) -> Result<Option<Self>> {
        // Materialize the engine's own empty schema and reserved-byte layout.
        // This connection owns a scratch image and never publishes it.
        let tx = db.restore_transaction(&mut History::default()).await?;
        tx.connection.execute("ROLLBACK", ()).await?;
        tx.connection.execute("PRAGMA user_version = 0", ()).await?;
        Self::compatible(Dump::from_private_image(tx).await?)
    }

    fn compatible(dump: Dump) -> Result<Option<Self>> {
        if dump.page_size as u64 != RANGE {
            return Ok(None);
        }
        if dump.len == 0 {
            return Err(Error::Invalid("empty sync snapshot".into()));
        }
        let pages = u32::try_from(dump.len / RANGE)
            .map_err(|_| Error::Invalid("database exceeds SQLite page limit".into()))?;
        Ok(Some(Self { dump, pages }))
    }

    pub(crate) fn receipt(&self) -> Option<Receipt> {
        self.dump.tx.parent
    }

    pub(crate) fn page_count(&self) -> u32 {
        self.pages
    }

    pub(crate) async fn pages(&self, first: u32, count: u32) -> Result<Bytes> {
        let start = first
            .checked_sub(1)
            .ok_or_else(|| Error::Invalid("zero page ID".into()))?;
        let end = start
            .checked_add(count)
            .filter(|end| *end <= self.pages)
            .ok_or_else(|| Error::Invalid("sync page range exceeds snapshot".into()))?;
        let mut data = Vec::new();
        self.dump
            .write_chunk(u64::from(start) * RANGE, u64::from(end) * RANGE, &mut data)
            .await?;
        if start == 0 && count != 0 {
            // The sync engine maintains a local WAL on the receiving device.
            data[18..20].fill(2);
        }
        Ok(data.into())
    }

    /// Use authenticated manifests for recent incremental pulls. Across a
    /// checkpoint or a long gap, the caller compares the two pinned images.
    pub(crate) async fn changed_pages(
        &self,
        db: &Database,
        previous: Receipt,
    ) -> Result<Option<BTreeSet<u32>>> {
        let Some(tip) = self.receipt() else {
            return Err(Error::Conflict(previous.revision));
        };
        if previous.revision > tip.revision
            || db.receipt_at(previous.revision).await? != Some(previous)
        {
            return Err(Error::Conflict(previous.revision));
        }
        if tip.revision - previous.revision > 256 {
            return Ok(None);
        }
        let mut pages = BTreeSet::new();
        let mut parent = previous;
        while parent.revision < tip.revision {
            let next = parent.revision + 1;
            let record = db.record(next).await?.ok_or(Error::Conflict(next))?;
            let Payload::Patch(patch) = &record.payload else {
                return Ok(None);
            };
            if patch.parent != parent {
                return Err(Error::Conflict(next));
            }
            patch.verify(db, &record)?;
            let first_new = patch.preserved / RANGE;
            let limit = patch.len.div_ceil(RANGE).min(u64::from(self.pages));
            // Truncation followed by growth can expose zeroed pages absent
            // from the replacement indices. Include those newly visible pages.
            if limit.saturating_sub(first_new) > 4096 {
                return Ok(None);
            }
            for index in patch.indices.iter().copied().chain(first_new..limit) {
                if index < u64::from(self.pages) {
                    pages.insert(index as u32 + 1);
                }
                if pages.len() > 4096 {
                    return Ok(None);
                }
            }
            parent = record.receipt;
        }
        if parent != tip {
            return Err(Error::Conflict(tip.revision));
        }
        Ok(Some(pages))
    }
}
