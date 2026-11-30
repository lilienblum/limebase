use super::*;
use crate::{Record, commit_group, snapshot::ReadCache};
use object_store::{ObjectStore, memory::InMemory};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pinned_sql_snapshot_survives_archive_outage_and_refuses_forked_backups() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let disk = Arc::new(open_local_store(directory.path())?);
    let archive = Database::new(Arc::new(InMemory::new()), "orders".into(), [5; 32]);
    let state = Arc::default();
    let open = || -> Result<Database> {
        let mut db = Database::new_local(disk.clone(), archive.prefix.clone(), archive.key)
            .with_paged_checkpoints();
        db.retention_checkpoint = Some(Arc::clone(&state));
        db.set_journal_archive(&archive)?;
        Ok(db)
    };
    let db = open()?;
    db.execute(
        "CREATE TABLE ledger AS SELECT 1 value, zeroblob(98304) payload",
        (),
    )
    .await?;
    db.execute("UPDATE ledger SET value=2", ()).await?;
    let pinned = db.begin_cached_read(&ReadCache::default()).await?;
    for _ in 3..=256 {
        db.execute("UPDATE ledger SET value=value+1", ()).await?;
    }
    let checkpoint = db.execute("UPDATE ledger SET value=value+1", ()).await?;
    assert!(db.record(checkpoint.revision).await?.unwrap().is_patch());
    #[cfg(feature = "http")]
    let expected = sync_pages(&db, checkpoint).await?;
    db.install_retention_checkpoint(checkpoint).await?;
    let new_role = open()?;
    assert_eq!(new_role.retention_receipt().await?, Some(checkpoint));
    // The archive has no data. A different role incarnation shares the same
    // disk and cannot remove frames needed by this already-open transaction.
    assert!(!new_role.reclaim_journal_segment(1, checkpoint).await?);
    let mut rows = pinned
        .query("SELECT value, length(payload) FROM ledger", ())
        .await?;
    let row = rows.next().await?.unwrap();
    assert_eq!((row.get::<i64>(0)?, row.get::<i64>(1)?), (2, 98304));
    drop(rows);
    drop(pinned);

    let mut original = None;
    for first in (1..=256).step_by(16) {
        let mut slots = Vec::new();
        for revision in first..first + 16 {
            slots.push(db.record_bytes(revision).await?.unwrap());
        }
        if first == 1 {
            original = Some(commit_group::encode(&archive, first, &slots)?);
            let mut fork = Record::decode(&slots[1], 2)?;
            fork.receipt.id = uuid::Uuid::new_v4();
            slots[1] = fork.encode()?.into();
        }
        archive
            .create_immutable(
                &archive.record_path(first),
                commit_group::encode(&archive, first, &slots)?,
            )
            .await?;
    }
    let error = new_role
        .reclaim_journal_segment(1, checkpoint)
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("different archived history at revision 2")
    );
    assert_eq!(db.first_live_journal_segment().await?, Some(1));
    archive
        .store
        .put(&archive.record_path(1), original.unwrap().into())
        .await?;
    assert!(new_role.reclaim_journal_segment(1, checkpoint).await?);
    assert_eq!(db.first_live_journal_segment().await?, Some(257));
    // A newly seeded replica must receive the canonical patch for this receipt.
    // The auxiliary image and its local ownership metadata belong to the source.
    let replica_db = crate::ReadReplica::on_demand_handle(&db, Arc::new(InMemory::new()));
    let mut replica = crate::ReadReplica::resume_for(&db, replica_db).await?;
    assert_eq!(replica.seed_from(&db).await?, Some(checkpoint));
    assert_eq!(
        replica.database().record_bytes(checkpoint.revision).await?,
        db.record_bytes(checkpoint.revision).await?
    );
    #[cfg(feature = "http")]
    {
        // A fresh device pull at the checkpoint must not probe the first
        // revision. Make both the earlier segment and its archive unavailable.
        let segment = directory
            .path()
            .join("orders/commits")
            .join(journal::segment_name(1));
        std::fs::rename(segment, directory.path().join("unavailable.log"))?;
        archive.store.delete(&archive.record_path(1)).await?;
        let mut cold = open()?;
        cold.retention_checkpoint = Some(Arc::default());
        assert_eq!(sync_pages(&cold, checkpoint).await?, expected);
    }
    Ok(())
}

#[cfg(feature = "http")]
async fn sync_pages(db: &Database, at: crate::Receipt) -> Result<bytes::Bytes> {
    let snapshot = crate::sqlite_file::SyncSnapshot::open(db, Some(at))
        .await?
        .expect("4 KiB SQLite pages");
    assert_eq!(snapshot.receipt(), Some(at));
    snapshot.pages(1, snapshot.page_count()).await
}
