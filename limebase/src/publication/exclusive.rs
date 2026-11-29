//! Private snapshots for ordered exclusive SQL transactions in one publication.

use tokio::sync::OwnedRwLockReadGuard;
use uuid::Uuid;

use crate::{
    Database, Error, History, PreparedCommit, Receipt, Result, Transaction, commit_group,
    snapshot::SnapshotEngine,
};

pub(crate) struct WarmExclusiveSnapshot<'db> {
    db: &'db Database,
    tip: Receipt,
    snapshot: SnapshotEngine,
}

pub(crate) struct ExclusiveGroup<'db> {
    db: &'db Database,
    _permit: OwnedRwLockReadGuard<()>,
    history: History,
    snapshot: SnapshotEngine,
    cacheable: bool,
    pending: Option<Receipt>,
    start: u64,
    members: Vec<PreparedCommit>,
    // Only the parent of the first group has been observed in canonical storage.
    canonical_parent: Option<Option<Receipt>>,
}

impl Database {
    pub(crate) async fn try_publication_group(
        &self,
        warm: Option<WarmExclusiveSnapshot<'_>>,
        head: Option<&crate::snapshot::RoutedHead>,
    ) -> Result<Option<ExclusiveGroup<'_>>> {
        let Ok(permit) = self.admission.clone().try_read_owned() else {
            return Ok(None);
        };
        if self.is_read_only() {
            return Err(Error::ReadOnly);
        }
        #[cfg(feature = "cluster")]
        self.check_writer_incarnation()?;
        // A fresh route already checked this operation's head. Only reuse the
        // exact confirmed image and metadata; publication still checks the
        // next immutable slot and fences the grant in the quorum entry.
        let routed = warm.as_ref().zip(head).and_then(|(image, head)| {
            let history = self.epoch_cache.lock().unwrap();
            (std::ptr::eq(image.db, self)
                && history
                    .last()
                    .is_some_and(|record| record.receipt == image.tip)
                && head.matches(self, &history))
            .then(|| (history.checkpoint_receipt(), history.metadata_cursor()))
        });
        let (starting_checkpoint, mut history) = match routed {
            Some(snapshot) => snapshot,
            None => self.scan_writer_history().await?,
        };
        let epoch = history.last().and_then(|r| r.epoch);
        if epoch != self.writer_epoch {
            return Err(Error::Fenced {
                expected: self.writer_epoch,
                current: epoch,
            });
        }
        if let Some(index) = &self.publications.index.lock().unwrap().completed {
            history.adopt_recovery_index(index);
        }
        let start = history
            .revision()
            .checked_add(1)
            .ok_or_else(|| Error::Invalid("revision overflow".into()))?;
        let snapshot = match warm {
            Some(warm)
                if std::ptr::eq(warm.db, self)
                    && history.last().is_some_and(|r| r.receipt == warm.tip)
                    && warm.snapshot.fits_writer_cache(self, &history) =>
            {
                warm.snapshot
            }
            _ => SnapshotEngine::open(self, &mut history, Uuid::new_v4()).await?,
        };
        let cacheable = snapshot.fits_writer_cache(self, &history);
        Ok(Some(ExclusiveGroup {
            snapshot,
            cacheable,
            pending: None,
            db: self,
            _permit: permit,
            history,
            start,
            members: Vec::new(),
            canonical_parent: Some(starting_checkpoint),
        }))
    }
}

impl<'db> ExclusiveGroup<'db> {
    pub(crate) fn is_full(&self) -> bool {
        self.members.len() == commit_group::capacity(self.start)
            || self.history.revision() == u64::MAX
    }

    pub(crate) async fn begin_next(&mut self) -> Result<Transaction> {
        if self.is_full() {
            return Err(Error::Invalid("publication group is full".into()));
        }
        if self.pending.is_some() {
            return Err(Error::Invalid(
                "previous group transaction has not been staged".into(),
            ));
        }
        let receipt = Receipt {
            revision: self.history.revision() + 1,
            id: Uuid::new_v4(),
        };
        // Until staging succeeds, this connection may have changed the private
        // image. A failed or cancelled member seals the group at its prior prefix.
        self.pending = Some(receipt);
        #[cfg(feature = "cluster")]
        self.db.check_writer_incarnation()?;
        let tx = self
            .snapshot
            .transaction(self.db.clone(), &self.history, receipt, None)
            .await?;
        if let Some(starting_checkpoint) = self.canonical_parent.take() {
            // Never install a pipelined, unpublished parent into the shared cursor.
            self.db
                .remember_snapshot(starting_checkpoint, self.history.clone())
                .await;
        }
        Ok(tx)
    }

    pub(crate) async fn stage(&mut self, tx: Transaction) -> Result<Receipt> {
        if self.pending != Some(tx.receipt) {
            return Err(Error::Invalid(
                "transaction does not belong to this publication group".into(),
            ));
        }
        let file = tx.image.patch_file.clone();
        let mut commit = tx.prepare().await?;
        if let Some(external) = self.db.external_checkpoint(&commit.record).await? {
            commit.record = external;
        }
        if let Some(file) = file {
            // The checkpointed pages stay in this image. Only the next member's
            // changed ranges belong in its published patch against this receipt.
            file.finish_patch()?;
        }
        let receipt = commit.record.receipt;
        self.history.push(commit.record.clone())?;
        self.members.push(commit);
        self.pending = None;
        Ok(receipt)
    }

    pub(crate) fn reusable(&self) -> bool {
        self.pending.is_none()
            && self.cacheable
            && self.snapshot.fits_writer_cache(self.db, &self.history)
    }

    // Seal the current prefix. The worker may continue staging on the private
    // image, but must observe success here before publishing its successor.
    pub(crate) fn publish_prefix(&mut self) -> impl Future<Output = Result<()>> + use<'db> {
        let mut members = std::mem::take(&mut self.members);
        let db = self.db;
        self.start = self.history.revision().saturating_add(1);
        let index = members
            .last()
            .and_then(|member| Database::index_due(&member.record).then(|| self.history.clone()));
        async move {
            if members.is_empty() {
                return Ok(());
            }
            PreparedCommit::publish_group(&mut members).await?;
            // Leave the last slot for the next open to revalidate, and only
            // install records from this confirmed prefix in shared state.
            {
                let mut cursor = db.read_cache.lock().unwrap();
                for member in &members[..members.len() - 1] {
                    cursor.follow_publication(&member.record);
                }
            }
            if let Some(history) = index {
                db.schedule_recovery_index(&history);
            }
            Ok(())
        }
    }

    pub(crate) fn into_warm(self) -> Option<WarmExclusiveSnapshot<'db>> {
        if !self.reusable() {
            return None;
        }
        Some(WarmExclusiveSnapshot {
            db: self.db,
            tip: self.history.last()?.receipt,
            snapshot: self.snapshot,
        })
    }

    #[cfg(test)]
    pub(crate) async fn publish(mut self) -> Result<Option<WarmExclusiveSnapshot<'db>>> {
        self.publish_prefix().await?;
        Ok(self.into_warm())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::memory::InMemory;
    use std::sync::Arc;

    async fn value(tx: &Transaction, sql: &str) -> Result<i64> {
        Ok(tx.query(sql, ()).await?.next().await?.unwrap().get(0)?)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn private_members_inherit_inline_and_external_patches() -> Result<()> {
        let db = Database::new(Arc::new(InMemory::new()), "ordered".into(), [42; 32])
            .with_paged_checkpoints()
            .with_read_cache_bytes(0);
        let seed = db.begin().await?;
        seed.execute("CREATE TABLE a AS SELECT 0 AS n", ()).await?;
        seed.execute("CREATE TABLE b AS SELECT 0 AS n", ()).await?;
        seed.execute("CREATE TABLE big AS SELECT zeroblob(262144) AS body", ())
            .await?;
        seed.commit().await?;

        let mut group = db.try_publication_group(None, None).await?.unwrap();
        assert!(db.admission.try_write().is_err());
        for sql in [
            "UPDATE a SET n=12",
            "UPDATE b SET n=3",
            "UPDATE big SET body=randomblob(262144)",
        ] {
            let tx = group.begin_next().await?;
            tx.execute(sql, ()).await?;
            group.stage(tx).await?;
        }
        assert!(group.members[0].record.inline_payload().is_some());
        assert!(group.members[1].record.inline_payload().is_some());
        assert!(group.members[2].record.is_patch());
        assert!(group.members[2].record.inline_payload().is_none());

        let tx = group.begin_next().await?;
        assert_eq!(value(&tx, "SELECT a.n+b.n FROM a,b").await?, 15);
        assert_eq!(
            value(&tx, "SELECT body<>zeroblob(262144) FROM big").await?,
            1
        );
        assert_eq!(
            value(&db.begin().await?, "SELECT a.n+b.n FROM a,b").await?,
            0
        );
        tx.execute("UPDATE a SET n=(SELECT n FROM b)", ()).await?;
        let last = group.stage(tx).await?;
        assert!(group.publish().await?.is_none()); // Disabled cache.

        assert!(db.admission.try_write().is_ok());
        assert_eq!(
            db.physical_group(db.store.as_ref(), 2)
                .await?
                .unwrap()
                .end(),
            last.revision
        );
        assert_eq!(db.receipt_at(last.revision).await?, Some(last));
        let mut recovered = History::default();
        for (revision, sum) in [(2, 12), (3, 15), (4, 15), (5, 6)] {
            db.scan_through(&mut recovered, revision).await?;
            let pinned = db.restore_transaction(&mut recovered, None).await?;
            assert_eq!(value(&pinned, "SELECT a.n+b.n FROM a,b").await?, sum);
            assert_eq!(
                value(&pinned, "SELECT body<>zeroblob(262144) FROM big").await?,
                i64::from(revision >= 4),
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn failed_private_commit_seals_group_after_its_prepared_members() -> Result<()> {
        let db = Database::new(Arc::new(InMemory::new()), "prefix".into(), [42; 32]);
        db.execute("CREATE TABLE items(n INTEGER)", ()).await?;
        let mut group = db.try_publication_group(None, None).await?.unwrap();
        let good = group.begin_next().await?;
        assert!(group.begin_next().await.is_err());
        good.execute("INSERT INTO items VALUES(7)", ()).await?;
        assert_eq!(value(&good, "SELECT last_insert_rowid()").await?, 1);
        let receipt = group.stage(good).await?;

        let failed = group.begin_next().await?;
        assert_eq!(value(&failed, "SELECT last_insert_rowid()").await?, 0);
        failed.execute("UPDATE items SET n=99", ()).await?;
        // The SQL engine has already committed. Staging cannot undo this
        // private work when its COMMIT fails, so the image cannot be reused.
        failed.execute("COMMIT", ()).await?;
        assert!(group.stage(failed).await.is_err());
        assert!(group.begin_next().await.is_err());
        assert!(group.publish().await?.is_none());
        assert_eq!(db.receipt_at(receipt.revision).await?, Some(receipt));
        assert_eq!(db.receipt_at(receipt.revision + 1).await?, None);
        assert_eq!(value(&db.begin().await?, "SELECT n FROM items").await?, 7);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn warm_groups_reuse_only_the_same_source_and_confirmed_head() -> Result<()> {
        let store = Arc::new(InMemory::new());
        let db = Database::new(store.clone(), "warm".into(), [42; 32]).with_paged_checkpoints();
        db.execute("CREATE TABLE a AS SELECT 1 AS n", ()).await?;

        let stage = async |group: &mut ExclusiveGroup<'_>| -> Result<_> {
            let tx = group.begin_next().await?;
            let file = tx.image.file.clone();
            tx.execute("UPDATE a SET n=n+1", ()).await?;
            group.stage(tx).await?;
            Ok(file)
        };
        let mut group = db.try_publication_group(None, None).await?.unwrap();
        let first = stage(&mut group).await?;
        let warm = group.publish().await?.expect("small confirmed image");
        let mut group = db.try_publication_group(Some(warm), None).await?.unwrap();
        assert!(Arc::ptr_eq(&first, &stage(&mut group).await?));
        let warm = group.publish().await?.unwrap();

        let clone = db.clone();
        let mut group = clone
            .try_publication_group(Some(warm), None)
            .await?
            .unwrap();
        let second = stage(&mut group).await?;
        assert!(!Arc::ptr_eq(&first, &second));
        let warm = group.publish().await?.unwrap();

        let independent = Database::new(store, db.prefix.clone(), db.key).with_paged_checkpoints();
        independent.execute("UPDATE a SET n=95", ()).await?;
        let mut group = clone
            .try_publication_group(Some(warm), None)
            .await?
            .unwrap();
        let tx = group.begin_next().await?;
        assert!(!Arc::ptr_eq(&second, &tx.image.file));
        assert_eq!(value(&tx, "SELECT n FROM a").await?, 95);
        Ok(())
    }

    #[cfg(feature = "http")]
    #[tokio::test]
    async fn routed_group_reuses_only_the_verified_warm_image() -> Result<()> {
        let store = Arc::new(InMemory::new());
        let open =
            || Database::new(store.clone(), "routed".into(), [42; 32]).with_paged_checkpoints();
        let db = open();
        let peer = open();
        db.execute("CREATE TABLE items AS SELECT 1 AS n", ())
            .await?;
        for same_source in [true, false] {
            let mut group = db.try_publication_group(None, None).await?.unwrap();
            let tx = group.begin_next().await?;
            tx.execute("UPDATE items SET n=2", ()).await?;
            group.stage(tx).await?;
            let warm = group.publish().await?.unwrap();

            let (receipt, _) = db.ownership_head().await?.unwrap();
            let routed = if same_source { &db } else { &peer }.routed_head(receipt);
            // Even another handle with the exact same prefix and receipt cannot
            // vouch for this request. Its route forces a new scan.
            peer.execute("UPDATE items SET n=90", ()).await?;
            let mut group = db
                .try_publication_group(Some(warm), Some(&routed))
                .await?
                .unwrap();
            let tx = group.begin_next().await?;
            assert_eq!(
                value(&tx, "SELECT n FROM items").await?,
                if same_source { 2 } else { 90 }
            );
            tx.execute("UPDATE items SET n=n+1", ()).await?;
            group.stage(tx).await?;
            if same_source {
                assert!(matches!(group.publish().await, Err(Error::Conflict(_))));
            } else {
                group.publish().await?;
            }
        }
        assert_eq!(value(&db.begin().await?, "SELECT n FROM items").await?, 91);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn oversized_sparse_image_is_released_even_for_a_small_write() -> Result<()> {
        let db = Database::new(Arc::new(InMemory::new()), "size".into(), [42; 32])
            .with_paged_checkpoints()
            .with_read_cache_bytes(128 * 1024);
        let seed = db.begin().await?;
        seed.execute("CREATE TABLE a AS SELECT 0 AS n", ()).await?;
        seed.execute("CREATE TABLE cold AS SELECT zeroblob(524288) AS body", ())
            .await?;
        seed.commit().await?;
        let mut group = db.try_publication_group(None, None).await?.unwrap();
        let tx = group.begin_next().await?;
        tx.execute("UPDATE a SET n=1", ()).await?;
        group.stage(tx).await?;
        assert!(group.publish().await?.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn competing_writer_wins_whole_group_without_caching_private_rows() -> Result<()> {
        let store = Arc::new(InMemory::new());
        let open = || Database::new(store.clone(), "race".into(), [42; 32]);
        let db = open();
        db.execute("CREATE TABLE a AS SELECT 1 AS n", ()).await?;
        let mut group = db.try_publication_group(None, None).await?.unwrap();
        for _ in 0..2 {
            let tx = group.begin_next().await?;
            tx.execute("UPDATE a SET n=n+1", ()).await?;
            group.stage(tx).await?;
        }
        let winner = open().execute("UPDATE a SET n=99", ()).await?;
        assert!(matches!(group.publish().await, Err(Error::Conflict(2))));
        assert_eq!(db.receipt_at(2).await?, Some(winner));
        assert_eq!(db.receipt_at(3).await?, None);
        assert_eq!(value(&db.begin().await?, "SELECT n FROM a").await?, 99);
        Ok(())
    }
}
