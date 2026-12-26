//! Publish a signed minimum checkpoint before collecting a prefix. Readers
//! register before checking this floor, collectors check registrations after
//! advancing it. Strong read/list consistency orders these two operations.
use super::{Database, Key, NativeArchive, NativeTip, replica, signature};
use crate::archive_reader::get_small;
use anyhow::{Context, Result, ensure};
use futures_util::TryStreamExt;
use object_store::ObjectStoreExt;
use std::path::Path;
use uuid::Uuid;

#[derive(Default, Debug, Clone, PartialEq, Eq)]
pub struct RetentionReport {
    /// Generations with a reader registration. No data was removed from these.
    pub pinned: u64,
    /// Existing external objects eligible at preview or removed during apply.
    pub parts: u64,
    /// Combined stored length of external parts and interval bundles.
    pub bytes: u64,
    /// Old signed confirmations, excluding the fallback predecessor.
    pub confirmations: u64,
}

pub(super) struct Pin {
    db: Database,
    key: Option<Key>,
    runtime: tokio::runtime::Handle,
}

impl Pin {
    // Do not depend on a spawned task surviving runtime shutdown on the normal
    // path. If interrupted, Drop can still retry this idempotent deletion.
    pub(super) async fn release(mut self) {
        if let Some(key) = &self.key
            && self.db.store.delete(key).await.is_ok()
        {
            self.key = None;
        }
    }
}

impl Drop for Pin {
    fn drop(&mut self) {
        // Cold engines and rows can outlive the initiating async task. A
        // crash or failed release leaks space safely, never an active read.
        let Some(key) = self.key.take() else { return };
        let db = self.db.clone();
        self.runtime.spawn(async move {
            if let Err(err) = db.store.delete(&key).await {
                db.warn(
                    module_path!(),
                    format_args!("Cannot release archive read pin {key}: {err}"),
                );
            }
        });
    }
}

impl NativeArchive {
    fn pins(&self, checkpoint: u64) -> Key {
        self.root
            .clone()
            .join("readers")
            .join(format!("{checkpoint:020}"))
    }

    pub(super) async fn pin(&self, tip: &NativeTip) -> Result<Pin> {
        let checkpoint = tip.manifest.checkpoint;
        let key = self.pins(checkpoint).join(Uuid::new_v4().to_string());
        self.db
            .create_immutable(
                &key,
                signature(&self.db, b"native-reader-v1", key.as_ref().as_bytes()),
            )
            .await?;
        let pin = Pin {
            db: self.db.clone(),
            key: Some(key),
            runtime: tokio::runtime::Handle::current(),
        };
        match self.expired(checkpoint).await {
            Ok(false) => Ok(pin),
            retired => {
                pin.release().await;
                retired?;
                anyhow::bail!("archive checkpoint {checkpoint} retired, retry at the current tip");
            }
        }
    }

    #[cfg(test)]
    async fn pinned(&self, checkpoint: u64) -> Result<bool> {
        Ok(self
            .db
            .store
            .list(Some(&self.pins(checkpoint)))
            .try_next()
            .await?
            .is_some())
    }

    pub(super) async fn verify_generation(
        &self,
        tip: &NativeTip,
        scratch: &Path,
        previous: Option<&NativeTip>,
    ) -> Result<()> {
        let staged = self.restore(tip, scratch).await?;
        let engine = replica::io::open(staged.path(), tip, &self.db.key).await?;
        if let Some(r) = previous.and_then(NativeTip::receipt) {
            ensure!(
                engine.connect()?.mvcc_commit_receipt(r.revision)? == Some(*r.id.as_bytes()),
                "retained backup is missing its predecessor receipt"
            );
        }
        Ok(())
    }

    fn floors(&self) -> Key {
        self.root.clone().join("retained-since")
    }

    fn floor_key(&self, floor: u64) -> Key {
        self.floors().join(format!("{floor:020}"))
    }

    fn floor_proof(&self, floor: u64) -> bytes::Bytes {
        let mut data = self.owner.as_bytes().to_vec();
        data.extend_from_slice(&floor.to_be_bytes());
        signature(&self.db, b"native-retention-floor-v1", &data)
    }

    // Immutable, monotone boundaries require no bucket-specific compare/swap.
    // A competing collector may replace a marker with a higher one mid-read.
    pub(super) async fn expired(&self, checkpoint: u64) -> Result<bool> {
        Ok(self.floor_after(checkpoint).await? > checkpoint)
    }

    pub(super) async fn floor_after(&self, checkpoint: u64) -> Result<u64> {
        let floor =
            crate::archive_reader::largest_after(&self.db, &self.floors(), checkpoint).await?;
        if floor == checkpoint {
            return Ok(checkpoint);
        }
        ensure!(
            get_small(&self.db, &self.floor_key(floor)).await? == Some(self.floor_proof(floor)),
            "missing or invalid retention boundary, retry with the latest tip"
        );
        Ok(floor)
    }

    async fn advance_floor(&self, floor: u64) -> Result<()> {
        self.create(&self.floor_key(floor), self.floor_proof(floor))
            .await?;
        // Never delete a higher floor, even when this collector is delayed.
        let mut entries = self.db.store.list(Some(&self.floors()));
        while let Some(entry) = entries.try_next().await? {
            let n = sequence(&entry.location)?;
            if n < floor && entry.location == self.floor_key(n) {
                delete(&self.db, &entry.location).await?;
            }
        }
        Ok(())
    }

    pub(super) async fn verify_pair(
        &self,
        newest: &NativeTip,
        second: &NativeTip,
        scratch: &Path,
    ) -> Result<()> {
        let scratch = scratch.canonicalize()?;
        super::embedded::check_directories(&self.db, &scratch)?;
        let old = if second.manifest.checkpoint == 1 {
            None
        } else {
            Some(self.preceding(second).await?)
        };
        self.verify_generation(newest, &scratch, Some(second))
            .await?;
        self.verify_generation(second, &scratch, old.as_ref()).await
    }

    pub(crate) async fn preceding(&self, end: &NativeTip) -> Result<NativeTip> {
        let checkpoint = self.read(end.manifest.checkpoint).await?;
        ensure!(
            checkpoint.manifest.after.is_none() && end.has_fallback(),
            "invalid archive generation"
        );
        let previous = self.read(checkpoint.manifest.sequence - 1).await?;
        checkpoint.manifest.follows(&previous)?;
        Ok(previous)
    }
}

fn sequence(key: &Key) -> Result<u64> {
    let name = key.filename().context("missing sequence")?;
    let seq: u64 = name.parse()?;
    ensure!(seq > 0 && name == format!("{seq:020}"), "bad sequence");
    Ok(seq)
}

async fn delete(db: &Database, key: &Key) -> Result<()> {
    match db.store.delete(key).await {
        Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
        Err(e) => Err(e.into()),
    }
}

impl Database {
    /// Retain two verified generations, their active readers and
    /// one signed predecessor for fallback verification. Preview is read-only.
    /// Requires strong read/list consistency and upgraded readers and writers.
    pub async fn prune_backups(&self, scratch: &Path, apply: bool) -> Result<RetentionReport> {
        ensure!(
            self.native_primary.is_none() && !(apply && self.is_read_only()),
            "expected an archive handle"
        );
        let Some(owner) = self.checked_owner().await? else {
            return Ok(RetentionReport::default());
        };
        ensure!(owner.get_version_num() == 4, "expected a native archive");
        let archive = NativeArchive::new(self, owner);
        let Some(pair) = archive.retained_pair().await? else {
            return Ok(RetentionReport::default());
        };
        archive.collect(&pair, scratch, apply).await
    }
}

// Anchor both kinds of deletion to the same two signed generations.
pub(super) struct RetainedPair {
    pub(super) newest: NativeTip,
    pub(super) older: NativeTip,
}

impl NativeArchive {
    pub(super) async fn retained_pair(&self) -> Result<Option<RetainedPair>> {
        let Some(newest) = self.tip().await? else {
            return Ok(None);
        };
        if !newest.has_fallback() {
            return Ok(None);
        }
        let older = self.preceding(&newest).await?;
        Ok(Some(RetainedPair { newest, older }))
    }

    pub(super) async fn collect(
        &self,
        pair: &RetainedPair,
        scratch: &Path,
        apply: bool,
    ) -> Result<RetentionReport> {
        let mut report = RetentionReport::default();
        let floor = pair.older.manifest.checkpoint;
        if floor == 1 {
            return Ok(report);
        }
        let mut verified = false;
        if apply && !self.expired(floor - 1).await? {
            verified = true;
            self.verify_pair(&pair.newest, &pair.older, scratch).await?;
            self.advance_floor(floor).await?;
        }

        // Pins on the retired side of the floor can no longer be acquired.
        // Keep the entire generation of each reader that beat publication.
        let readers = self.root.clone().join("readers");
        let mut pins = std::collections::HashSet::new();
        let mut entries = self.db.store.list(Some(&readers));
        while let Some(entry) = entries.try_next().await? {
            let relative = entry
                .location
                .prefix_match(&readers)
                .context("foreign pin")?
                .next()
                .context("missing reader generation")?;
            let checkpoint = relative.as_ref().parse::<u64>()?;
            if (1..floor).contains(&checkpoint) {
                pins.insert(checkpoint);
            }
        }
        report.pinned = pins.len() as u64;
        let protected = async |seq: u64| -> Result<bool> {
            if pins.is_empty() {
                return Ok(false);
            }
            match self.read(seq).await {
                Ok(tip) => Ok(pins.contains(&tip.manifest.checkpoint)),
                // A racing collector may already have removed this confirmation.
                Err(err)
                    if matches!(
                        err.downcast_ref::<object_store::Error>(),
                        Some(object_store::Error::NotFound { .. })
                    ) =>
                {
                    Ok(false)
                }
                Err(err) => Err(err),
            }
        };
        // Every payload below the authenticated floor is unreachable, including
        // losing uploads and a late PUT whose confirmation was already removed.
        let mut entries = self.db.store.list(Some(&self.root.clone().join("data")));
        while let Some(entry) = entries.try_next().await? {
            let (seq, _, _) = self.part_fields(&entry.location)?;
            if !(1..floor).contains(&seq) || protected(seq).await? {
                continue;
            }
            if apply {
                if !verified {
                    self.verify_pair(&pair.newest, &pair.older, scratch).await?;
                    verified = true;
                }
                delete(&self.db, &entry.location).await?;
            }
            report.parts += 1;
            report.bytes = report
                .bytes
                .checked_add(entry.size)
                .context("archive size overflow")?;
        }
        // Keep the one previous signed position needed by verify_pair. A
        // crash after any DELETE simply leaves more objects for the next pass.
        let mut entries = self.db.store.list(Some(&self.root.clone().join("through")));
        while let Some(entry) = entries.try_next().await? {
            let seq = sequence(&entry.location)?;
            if seq >= floor - 1 || protected(seq).await? {
                continue;
            }
            ensure!(entry.location == self.marker(seq), "bad marker");
            report.confirmations += 1;
            if apply {
                // A confirmation may contain the entire suffix. A resumed
                // pass can have no external payloads left to verify above.
                if !verified {
                    self.verify_pair(&pair.newest, &pair.older, scratch).await?;
                    verified = true;
                }
                delete(&self.db, &entry.location).await?;
            }
        }
        // Every bundle belongs to one generation. Keep a bundle intact if
        // that generation is pinned or it contains the fallback predecessor.
        if pair.newest.manifest.point.as_ref().is_some_and(|p| p.sql) {
            let mut entries = self.db.store.list(Some(&self.bundles()));
            while let Some(entry) = entries.try_next().await? {
                let first = sequence(&entry.location)?;
                ensure!(
                    entry.location == self.bundle_key(first),
                    "invalid interval bundle key"
                );
                let last = Self::bundle_last(first)?;
                if last >= floor - 1 || protected(first).await? {
                    continue;
                }
                if apply {
                    if !verified {
                        self.verify_pair(&pair.newest, &pair.older, scratch).await?;
                        verified = true;
                    }
                    delete(&self.db, &entry.location).await?;
                }
                report.confirmations += last - first + 1;
                report.bytes = report
                    .bytes
                    .checked_add(entry.size)
                    .context("archive size overflow")?;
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

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn retention_preserves_cold_reads_and_lagging_replica_ancestry() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let key = crate::tests::test_key();
        let source = Database::open(tmp.path().join("writer"), key).await?;
        let db = Database::new(Arc::new(InMemory::new()), "queue".into(), key);
        let archive = NativeArchive::new(&db, source.native_source_id()?);
        let first = source
            .execute("CREATE TABLE jobs(id INTEGER PRIMARY KEY, val BLOB)", ())
            .await?;
        source.backup(&db).await?;
        let initial = archive.tip().await?.unwrap();
        source
            .execute("INSERT INTO jobs VALUES(1,randomblob(524288))", ())
            .await?;
        source.backup_full(&db).await?;
        assert_eq!(
            db.restore_previous_backup(&tmp.path().join("older"))
                .await?
                .latest_receipt()
                .await?,
            Some(first)
        );
        let next = source
            .execute("INSERT INTO jobs VALUES(2,x'01')", ())
            .await?;
        source.backup(&db).await?;
        let first_end = archive.tip().await?.unwrap();
        assert!(first_end.manifest.inline_len() > 0);
        assert_eq!(first_end.manifest.checkpoint, 2);
        let reader = db.open_archive_replica(tmp.path().join("cold")).await?;
        let pinned = reader.snapshot().await?.unwrap();
        let follower = db.open_archive_replica(tmp.path().join("replica")).await?;
        assert_eq!(follower.refresh().await?, Some(next));
        source.execute("DELETE FROM jobs WHERE id=1", ()).await?;
        source.backup_full(&db).await?;
        let second = archive.tip().await?.unwrap();
        assert!(second.manifest.packed_v1.is_some());
        assert_eq!(db.prune_backups(tmp.path(), true).await?.parts, 1);
        source
            .execute("INSERT INTO jobs VALUES(3,x'02')", ())
            .await?;
        source.backup(&db).await?;
        let second_end = archive.tip().await?.unwrap();
        source.backup_full(&db).await?;
        let last = source
            .execute("INSERT INTO jobs VALUES(4,x'03')", ())
            .await?;
        source.backup(&db).await?;
        let report = db.prune_backups(tmp.path(), true).await?;
        assert_eq!((report.parts, report.pinned), (0, 1));
        assert_eq!(
            pinned
                .query("SELECT sum(length(val)) FROM jobs", ())
                .await?
                .next()
                .await?
                .unwrap()
                .get::<i64>(0)?,
            524289
        );
        drop((pinned, reader));
        tokio::time::timeout(std::time::Duration::from_secs(4), async {
            while archive.pinned(2).await.unwrap() {
                tokio::task::yield_now().await
            }
        })
        .await?;
        let preview = db.prune_backups(tmp.path(), false).await?;
        assert_eq!(preview.parts, 1);
        assert!(preview.bytes > 524288);
        let part = archive.part(second.manifest.sequence, &second.manifest.part_id(), 0);
        let data = db.store.get(&part).await?.bytes().await?;
        let mut corrupt = data.to_vec();
        corrupt[0] ^= 1;
        db.store.put(&part, corrupt.into()).await?;
        assert!(db.prune_backups(tmp.path(), true).await.is_err());
        assert!(archive.expired(2).await?);
        // A retired generation keeps existing pins, but accepts no new readers.
        assert!(archive.restore(&first_end, tmp.path()).await.is_err());
        assert!(db.store.head(&archive.marker(2)).await.is_ok());
        db.store.put(&part, data.into()).await?;
        tokio::task::yield_now().await;
        assert_eq!(db.prune_backups(tmp.path(), true).await?, preview);
        assert_eq!(db.prune_backups(tmp.path(), true).await?.parts, 0);
        assert!(archive.restore(&first_end, tmp.path()).await.is_err());
        assert!(archive.restore(&initial, tmp.path()).await.is_err());
        assert!(archive.restore(&second_end, tmp.path()).await.is_ok());
        assert_eq!(follower.refresh().await?, Some(last));
        // Never silently return an earlier position as a successful latest
        // restore. The explicit fallback includes the preceding log suffix.
        let tip = archive.tip().await?.unwrap();
        assert!(tip.manifest.inline_len() > 0);
        let base = archive.read(tip.manifest.checkpoint).await?;
        let key = archive.part(base.manifest.sequence, &base.manifest.part_id(), 0);
        let saved = db.store.get(&key).await?.bytes().await?;
        db.store.delete(&key).await?;
        let latest = tmp.path().join("restored");
        assert!(db.restore(&latest).await.is_err());
        assert!(!latest.exists());
        let fallback = db
            .restore_previous_backup(&tmp.path().join("fallback"))
            .await?;
        assert_eq!(fallback.committed_head().await?, second_end.receipt());
        assert_eq!(fallback.receipt_at(last.revision).await?, None);
        db.store.put(&key, saved.into()).await?;
        let restored = db.restore(&tmp.path().join("restored")).await?;
        for receipt in [first, next, last] {
            assert_eq!(restored.receipt_at(receipt.revision).await?, Some(receipt));
        }
        assert_eq!(
            restored
                .query("SELECT sum(id) FROM jobs", ())
                .await?
                .next()
                .await?
                .unwrap()
                .get::<i64>(0)?,
            9
        );
        Ok(())
    }

    #[tokio::test]
    async fn retention_resumes_after_floor_and_partial_delete() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let key = crate::tests::test_key();
        let source = Database::open(tmp.path().join("writer"), key).await?;
        let db = Database::new_local(
            Arc::new(crate::open_local_store(tmp.path().join("local"))?),
            "kv".into(),
            key,
        );
        let scratch = tmp.path().join("verify");
        std::fs::create_dir(&scratch)?;
        let archive = NativeArchive::new(&db, source.native_source_id()?);
        source
            .execute("CREATE TABLE jobs(id INTEGER PRIMARY KEY, data BLOB)", ())
            .await?;
        source.backup_full(&db).await?;
        let checkpoint = archive.tip().await?.unwrap();
        source
            .execute("INSERT INTO jobs VALUES(1,randomblob(524288))", ())
            .await?;
        source.backup(&db).await?;
        let last = archive.tip().await?.unwrap();
        for _ in 0..2 {
            source.backup_full(&db).await?;
        }
        assert_eq!(db.prune_backups(&scratch, false).await?.parts, 2);
        // Model a stop between deletion of two confirmed data objects.
        let pair = archive.retained_pair().await?.unwrap();
        archive
            .verify_pair(&pair.newest, &pair.older, &scratch)
            .await?;
        archive
            .advance_floor(pair.older.manifest.checkpoint)
            .await?;
        let key = archive.part(1, &checkpoint.manifest.part_id(), 0);
        let payload = db.store.get(&key).await?.bytes().await?;
        db.store.delete(&key).await?;
        assert!(archive.pin(&checkpoint).await.is_err());
        tokio::task::yield_now().await;
        let result = db.prune_backups(&scratch, true).await?;
        assert_eq!(result.parts, 1);
        assert_eq!(db.prune_backups(&scratch, false).await?.parts, 0);
        // A stalled uploader may recreate an expired payload. Only the
        // signed floor covers all expired slots, including losing attempts.
        // Unconfirmed slots ahead of the tip must remain untouched.
        let loser = archive.part(1, &[42; 32], 0);
        let pending = archive.part(5, &[7; 32], 0);
        for dest in [&key, &loser, &pending] {
            archive.create(dest, payload.clone()).await?;
        }
        assert_eq!(db.prune_backups(&scratch, true).await?.parts, 2);
        assert!(db.store.head(&loser).await.is_err());
        assert!(db.store.head(&pending).await.is_ok());
        assert!(matches!(
            db.store.head(&key).await,
            Err(object_store::Error::NotFound { .. })
        ));
        assert_eq!(
            db.prune_backups(&scratch.join("unused"), true).await?.parts,
            0
        );
        assert_eq!(
            db.restore(&tmp.path().join("recovered"))
                .await?
                .latest_receipt()
                .await?,
            last.receipt()
        );
        Ok(())
    }
}

#[cfg(test)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn managed_metadata_stays_bounded_and_rejects_a_forged_floor() -> Result<()> {
    use object_store::ObjectStore;
    use object_store::memory::InMemory;
    use std::sync::Arc;
    let dir = tempfile::tempdir()?;
    let key = crate::tests::test_key();
    let writer = Database::open(dir.path().join("data"), key).await?;
    let store = Arc::new(InMemory::new());
    let db = Database::new(store.clone(), "managed".into(), key);
    let archive = NativeArchive::new(&db, writer.native_source_id()?);
    writer
        .execute("CREATE TABLE jobs(id INTEGER PRIMARY KEY, data BLOB)", ())
        .await?;
    for round in 0..10 {
        writer.backup_full(&db).await?;
        let last = writer
            .execute("INSERT INTO jobs DEFAULT VALUES", ())
            .await?;
        writer.backup(&db).await?;
        if round < 2 {
            continue;
        }
        let preview = db.prune_backups(dir.path(), false).await?;
        assert!(preview.confirmations > 0);
        assert_eq!(db.prune_backups(dir.path(), true).await?, preview);
        for (prefix, expected) in [("through", 5), ("data", 2), ("retained-since", 1)] {
            let objects = store
                .list(Some(&archive.root.clone().join(prefix)))
                .try_collect::<Vec<_>>()
                .await?;
            assert_eq!(objects.len(), expected, "round {round}, {prefix}");
        }
        assert_eq!(archive.tip().await?.unwrap().receipt(), Some(last));
    }
    let tip = archive.tip().await?.unwrap();
    let forged = archive.floor_key(tip.manifest.sequence + 1);
    store.put(&forged, vec![0; 32].into()).await?;
    assert!(db.prune_backups(dir.path(), true).await.is_err());
    store.delete(&forged).await?;
    let latest = db.restore(&dir.path().join("latest")).await?;
    assert_eq!(latest.latest_receipt().await?, tip.receipt());
    db.restore_previous_backup(&dir.path().join("previous"))
        .await?;
    Ok(())
}
