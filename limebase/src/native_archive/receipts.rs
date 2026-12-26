//! The older of two verified bases is the receipt floor.
//! Clients resolving an expired outcome must treat it as unknown.
use super::{Database, NativeArchive, Receipt};
use anyhow::{Context, Result, ensure};

#[derive(Default, Debug, Clone, PartialEq, Eq)]
pub struct ReceiptPruneReport {
    /// Prefix length eligible in this batch, or removed if applied.
    pub count: u64,
    /// Oldest receipt after this batch. None when two usable bases do not exist.
    pub retained: Option<Receipt>,
    /// A real durable commit, replicated like any other change. None on preview or no-op.
    pub maintenance: Option<Receipt>,
    /// More batches fit below the same safe boundary.
    pub more: bool,
}

impl Database {
    /// Preview or remove up to 512 receipts strictly below the older of
    /// two full backups. An expired lookup is never proof of abort.
    pub async fn prune_commit_receipts(
        &self,
        archive: &Database,
        apply: bool,
    ) -> Result<ReceiptPruneReport> {
        let archive = self.retention_archive(archive).await?;
        let Some(pair) = archive.retained_pair().await? else {
            return Ok(Default::default());
        };
        self.prune_receipt_batches(&archive, &pair, apply, false)
            .await
    }

    pub(super) async fn retention_archive(&self, archive: &Database) -> Result<NativeArchive> {
        ensure!(
            !self.read_only && archive.native_primary.is_none() && self.key == archive.key,
            "expected a matching native archive"
        );
        let owner = archive
            .checked_owner()
            .await?
            .context("missing archive owner")?;
        ensure!(
            owner == self.native_source_id()?,
            "archive belongs to another writer"
        );
        Ok(NativeArchive::new(archive, owner))
    }

    pub(super) async fn prune_receipt_batches(
        &self,
        archive: &NativeArchive,
        pair: &super::retention::RetainedPair,
        apply: bool,
        drain: bool,
    ) -> Result<ReceiptPruneReport> {
        let primary = self
            .native_primary
            .as_ref()
            .context("expected native writer")?;
        let tip = &pair.newest;
        let older = &pair.older;
        let base = archive.read(older.manifest.checkpoint).await?;
        ensure!(base.manifest.after.is_none(), "invalid previous checkpoint");
        let Some(anchor) = base.receipt() else {
            return Ok(Default::default());
        };
        let latest = tip.receipt().context("missing archive receipt")?;
        // A signed floor is also proof that the collector restored this
        // pair before retiring earlier generations. For the very first
        // pair (or standalone receipt maintenance), verify it here.
        if apply && !archive.expired(older.manifest.checkpoint - 1).await? {
            let scratch = super::embedded::scratch_directory(primary.directory())?;
            archive.verify_pair(tip, older, &scratch).await?;
        }
        let mut retries = 0;
        // Fix the verified target for the entire pass. A writer can keep
        // streaming while we work, so never chase a moving cutoff.
        loop {
            let db = self.clone();
            let primary = primary.clone();
            let serial = primary.captures.clone().lock_owned().await;
            let report = tokio::task::spawn_blocking(move || {
                // The guard must outlive a cancelled caller until COMMIT finishes.
                let _serial = serial;
                primary.prune_receipts(&db, [anchor, latest], apply)
            })
            .await?;
            // Busy before COMMIT is a safe retry. An uncertain commit or
            // failed flush is wrapped in OutcomeUnknown and fences the writer.
            // Sleep outside both the capture and admission gates.
            let report = match report {
                Err(err)
                    if apply
                        && retries < 5
                        && matches!(
                            err.downcast_ref::<turso::core::LimboError>(),
                            Some(turso::core::LimboError::Busy)
                        ) =>
                {
                    tokio::time::sleep(std::time::Duration::from_millis(10 << retries)).await;
                    retries += 1;
                    continue;
                }
                other => other?,
            };
            retries = 0;
            if !apply || !drain || !report.more {
                return Ok(report);
            }
            tokio::task::yield_now().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Error;
    use object_store::memory::InMemory;
    use std::sync::Arc;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn prune_receipts_preserves_replay_and_exact_ancestry() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let key = crate::tests::test_key();
        let path = tmp.path().join("source");
        let db = Database::open(&path, key).await?;
        let archive = Database::new(Arc::new(InMemory::new()), "jobs".into(), key);
        let first = db
            .execute("CREATE TABLE jobs(id INTEGER PRIMARY KEY)", ())
            .await?;
        let insert = || db.execute("INSERT INTO jobs DEFAULT VALUES", ());
        insert().await?;
        let lag = insert().await?;
        db.backup_full(&archive).await?;
        let replica = archive
            .open_archive_replica(tmp.path().join("follower"))
            .await?;
        assert_eq!(replica.refresh().await?, Some(lag));
        let base = insert().await?;
        assert_eq!(db.prune_commit_receipts(&archive, true).await?.count, 0);
        db.backup_full(&archive).await?;
        insert().await?;
        db.backup_full(&archive).await?;
        let preview = db.prune_commit_receipts(&archive, false).await?;
        assert_eq!(
            (preview.count, preview.retained, preview.maintenance),
            (3, Some(base), None)
        );
        assert_eq!(db.receipt_at(1).await?, Some(first));
        let applied = db.prune_commit_receipts(&archive, true).await?;
        assert_eq!((applied.count, applied.retained), (3, Some(base)));
        let change = applied.maintenance.unwrap();
        assert_eq!(change.revision, base.revision + 2);
        assert!(matches!(
            db.receipt_at(1).await,
            Err(Error::ReceiptUnavailable(1))
        ));
        assert_eq!(db.receipt_at(base.revision).await?, Some(base));
        assert_eq!(db.receipt_at(0).await?, None);
        assert_eq!(db.receipt_at(change.revision + 1).await?, None);
        assert_eq!(
            db.prune_commit_receipts(&archive, true).await?.maintenance,
            None
        );
        assert_eq!(db.backup(&archive).await?, Some(change));
        let restore = archive.restore(&tmp.path().join("restore")).await?;
        assert_eq!(restore.latest_receipt().await?, Some(change));
        assert!(matches!(
            restore.receipt_at(1).await,
            Err(Error::ReceiptUnavailable(1))
        ));
        assert_eq!(replica.refresh().await?, Some(change));
        archive.prune_backups(tmp.path(), true).await?;
        drop(db);
        let reopened = Database::open(&path, key).await?;
        assert_eq!(reopened.latest_receipt().await?, Some(change));
        assert_eq!(reopened.receipt_at(base.revision).await?, Some(base));
        let next = reopened
            .execute("INSERT INTO jobs DEFAULT VALUES", ())
            .await?;
        assert_eq!(next.revision, change.revision + 1);
        reopened.backup_full(&archive).await?;
        archive.prune_backups(tmp.path(), true).await?;
        assert_eq!(
            archive
                .restore_previous_backup(&tmp.path().join("fallback"))
                .await?
                .latest_receipt()
                .await?,
            Some(change)
        );
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn prune_receipts_serializes_batches_and_rebuilds_a_stale_install() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let key = crate::tests::test_key();
        let db = Database::open(temp.path().join("db"), key).await?;
        let archive = Database::new(Arc::new(InMemory::new()), "test".into(), key);
        let first = db
            .execute("CREATE TABLE items(id INTEGER PRIMARY KEY)", ())
            .await?;
        db.backup_full(&archive).await?;
        let offline = archive
            .open_archive_replica(temp.path().join("stale"))
            .await?;
        assert_eq!(offline.refresh().await?, Some(first));

        let mut anchor = first;
        for _ in 0..515 {
            anchor = db.execute("INSERT INTO items DEFAULT VALUES", ()).await?;
        }
        db.backup_full(&archive).await?;
        db.execute("INSERT INTO items DEFAULT VALUES", ()).await?;
        db.backup_full(&archive).await?;
        let preview = db.prune_commit_receipts(&archive, false).await?;
        assert_eq!((preview.count, preview.more), (512, true));
        let mut counts = {
            let (a, b) = tokio::try_join!(
                db.prune_commit_receipts(&archive, true),
                db.prune_commit_receipts(&archive, true),
            )?;
            [a.count, b.count]
        };
        counts.sort();
        assert_eq!(counts, [3, 512]);
        assert_eq!(db.receipt_at(anchor.revision).await?, Some(anchor));
        assert_eq!(db.prune_commit_receipts(&archive, true).await?.count, 0);
        let latest = db.backup_full(&archive).await?;
        archive.prune_backups(temp.path(), true).await?;
        let held = offline.snapshot().await?.unwrap();
        assert_eq!(held.receipt(), Some(first));
        assert_eq!(offline.refresh().await?, latest);
        assert_eq!(held.receipt(), Some(first));
        assert_eq!(offline.snapshot().await?.unwrap().receipt(), latest);
        let fresh = archive
            .open_archive_replica(temp.path().join("new"))
            .await?;
        assert_eq!(fresh.refresh().await?, latest);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn prune_receipts_busy_before_staging_leaves_writer_usable() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let key = crate::tests::test_key();
        let db = Database::open(dir.path().join("data"), key).await?;
        let archive = Database::new(Arc::new(InMemory::new()), "busy".into(), key);
        let first = db
            .execute("CREATE TABLE jobs(id INTEGER PRIMARY KEY)", ())
            .await?;
        let anchor = db.execute("INSERT INTO jobs VALUES(1)", ()).await?;
        db.backup_full(&archive).await?;
        let head = db.execute("INSERT INTO jobs VALUES(2)", ()).await?;
        db.backup_full(&archive).await?;
        let active = db.begin().await?;
        active.execute("INSERT INTO jobs VALUES(3)", ()).await?;
        let err = db.prune_commit_receipts(&archive, true).await.unwrap_err();
        assert!(
            matches!(
                err.downcast_ref::<turso::core::LimboError>(),
                Some(turso::core::LimboError::Busy)
            ),
            "{err:#}"
        );
        let next = active.commit().await?;
        assert_eq!(next.revision, head.revision + 1);
        assert_eq!(db.receipt_at(1).await?, Some(first));
        let applied = db.prune_commit_receipts(&archive, true).await?;
        assert_eq!(applied.retained, Some(anchor));
        assert_eq!(applied.maintenance.unwrap().revision, next.revision + 1);
        assert_eq!(db.receipt_at(next.revision).await?, Some(next));
        Ok(())
    }
}

#[cfg(test)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn automatic_pruning_stops_at_the_previous_base_and_does_not_feed_the_timer() -> Result<()> {
    use object_store::memory::InMemory;
    use std::sync::Arc;
    let dir = tempfile::tempdir()?;
    let key = crate::tests::test_key();
    let db = Database::open(dir.path().join("writer"), key).await?;
    let archive = Database::new(Arc::new(InMemory::new()), "retained".into(), key);
    db.execute("CREATE TABLE jobs(id INTEGER PRIMARY KEY)", ())
        .await?;
    let insert = || db.execute("INSERT INTO jobs DEFAULT VALUES", ());
    let base = insert().await?;
    db.backup_full(&archive).await?;
    db.prune_scheduled_backups(&archive).await?;
    assert!(db.receipt_at(1).await?.is_some());
    let tail = insert().await?;
    db.backup(&archive).await?;
    let latest = insert().await?;
    db.backup_full(&archive).await?;
    db.prune_scheduled_backups(&archive).await?;
    let maintenance = db.latest_receipt().await?.unwrap();
    assert_eq!(maintenance.revision, latest.revision + 1);
    assert!(matches!(
        db.receipt_at(1).await,
        Err(crate::Error::ReceiptUnavailable(1))
    ));
    assert_eq!(db.receipt_at(base.revision).await?, Some(base));
    db.backup(&archive).await?;
    let remote = NativeArchive::new(&archive, db.native_source_id()?);
    let position = remote.tip().await?;
    for _ in 0..2 {
        db.scheduled_checkpoint(&archive).await?;
        db.prune_scheduled_backups(&archive).await?;
        assert_eq!(remote.tip().await?, position);
        assert_eq!(db.latest_receipt().await?, Some(maintenance));
    }
    assert_eq!(
        archive
            .restore_previous_backup(&dir.path().join("fallback"))
            .await?
            .latest_receipt()
            .await?,
        Some(tail)
    );
    let next = insert().await?;
    assert_eq!(db.scheduled_checkpoint(&archive).await?, Some(next));
    assert_ne!(remote.tip().await?, position);
    Ok(())
}
