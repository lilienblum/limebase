//! A part belongs to one immutable confirmation slot. Only that slot's signed
//! winner can prove that a different part is unreachable by any future reader.
use super::{Database, NativeArchive, PART_SIZE};
use crate::CleanupReport;
use anyhow::{Context, Result, ensure};
use futures_util::TryStreamExt;
use object_store::ObjectStoreExt;

impl NativeArchive {
    pub(super) fn part_fields(&self, key: &super::Key) -> Result<(u64, [u8; 32], u64)> {
        let name = key.filename().context("invalid native part key")?;
        let mut fields = name.split('-');
        let sequence: u64 = fields.next().context("missing part sequence")?.parse()?;
        let digest: [u8; 32] = hex::decode(fields.next().context("missing part digest")?)?
            .try_into()
            .map_err(|_| anyhow::anyhow!("invalid part digest"))?;
        let index: u64 = fields.next().context("missing part index")?.parse()?;
        ensure!(
            sequence > 0 && fields.next().is_none() && *key == self.part(sequence, &digest, index),
            "invalid native part key"
        );
        Ok((sequence, digest, index))
    }
}

impl Database {
    /// Count external parts in a native archive. Delete proven losing parts when
    /// requested. An unconfirmed slot can still publish, so its parts are retained.
    pub async fn cleanup_archive(&self, apply: bool) -> Result<CleanupReport> {
        ensure!(!self.is_read_only() || !apply, "read-only archive");
        let Some(owner) = self.checked_owner().await? else {
            return Ok(CleanupReport::default());
        };
        ensure!(
            owner.get_version_num() == 4,
            "expected a native backup archive"
        );
        let archive = NativeArchive::new(self, owner);
        let tip = archive.tip().await?;
        let last = tip.as_ref().map_or(0, |t| t.manifest.sequence);
        let retired = 1..archive.floor_after(1).await?;
        let directory = archive.root.clone().join("data");
        let mut entries = self.store.list(Some(&directory));
        let mut cached: Option<super::NativeTip> = None;
        let mut report = CleanupReport::default();
        while let Some(entry) = entries.try_next().await? {
            let (sequence, digest, index) = archive.part_fields(&entry.location)?;
            if sequence > last {
                report.unresolved += 1;
                continue;
            }
            // Only generation retention can collect retired slots. A reader
            // may still pin their objects after their floor has advanced.
            if retired.contains(&sequence) {
                report.unresolved += 1;
                continue;
            }
            let tip = match &cached {
                Some(tip) if tip.manifest.sequence == sequence => tip,
                _ => cached.insert(archive.read(sequence).await?),
            };
            let manifest = &tip.manifest;
            if digest == manifest.part_id()
                && manifest.inline_len() == 0
                && index < manifest.size.div_ceil(PART_SIZE as u64)
            {
                report.published += 1;
            } else {
                report.unreachable += 1;
                if apply {
                    self.store.delete(&entry.location).await?;
                }
            }
        }
        Ok(report)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::memory::InMemory;
    use std::sync::Arc;
    #[tokio::test]
    async fn native_collection_retains_confirmed_and_in_flight_parts() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let store = Arc::new(InMemory::new());
        let key = crate::tests::test_key();
        let db = Database::new(store.clone(), "backup".into(), key);
        let writer = Database::open(tmp.path().join("writer"), key).await?;
        let first = writer
            .execute("CREATE TABLE orders(id INTEGER PRIMARY KEY)", ())
            .await?;
        writer.backup(&db).await?;
        let archive = NativeArchive::new(&db, writer.native_source_id()?);
        let loser = archive.part(1, &[3; 32], 0);
        let pending = archive.part(2, &[3; 32], 0);
        for key in [&loser, &pending] {
            store.put(key, vec![3].into()).await?;
        }
        for apply in [false, true] {
            let report = db.cleanup_archive(apply).await?;
            assert_eq!(
                (report.published, report.unreachable, report.unresolved),
                (1, 1, 1)
            );
            assert!(store.head(&pending).await.is_ok());
            assert_eq!(store.head(&loser).await.is_ok(), !apply);
        }
        let recovered = db.restore(&tmp.path().join("recovered")).await?;
        assert_eq!(recovered.receipt_at(1).await?, Some(first));
        Ok(())
    }
}
