use super::*;
use crate::{Payload, PreparedCommit, ReadReplica};
use object_store::{ObjectStore, memory::InMemory};
use std::sync::Arc;

fn database() -> Database {
    Database::new(Arc::new(InMemory::new()), "test-db".into(), [3; 32]).with_paged_checkpoints()
}

fn checkpoint(db: &Database, ranges: usize) -> Record {
    let mut record = Record {
        cluster_epoch: None,
        epoch: None,
        ranges: None,
        receipt: Receipt {
            revision: 1,
            id: uuid::Uuid::new_v4(),
        },
        payload: Payload::Checkpoint,
        sha256: [7; 32],
    };
    let hashes: Vec<u8> = (0..ranges)
        .flat_map(|n| Sha256::digest(n.to_be_bytes()))
        .collect();
    record.ranges = Some(crate::patch::manifest_from_hashes(
        db,
        &record,
        ranges as u64 * CHECKPOINT_RANGE,
        &hashes,
    ));
    record
}

#[tokio::test]
async fn inline_boundary_and_failed_sidecar_do_not_publish_a_dangling_root() -> Result<()> {
    let db = database();
    let small = checkpoint(&db, RANGES_PER_BLOCK);
    assert!(db.external_checkpoint(&small).await?.is_none());
    let record = checkpoint(&db, RANGES_PER_BLOCK + 1);
    let path = pack_path(&db, record.receipt);
    db.store
        .put(&path, Bytes::from_static(b"wrong object").into())
        .await?;
    let prepared = PreparedCommit {
        db: db.clone(),
        record,
        _permit: None,
    };
    assert!(prepared.publish().await.is_err());
    assert!(db.receipt_at(1).await?.is_none());
    db.store.delete(&path).await?;
    let external = db.external_checkpoint(&prepared.record).await?.unwrap();
    let root = external.ranges.as_ref().unwrap();
    assert_eq!(root.blocks.len(), 64);
    let mut bad = external.clone();
    bad.receipt.id = uuid::Uuid::new_v4();
    assert!(root.verify_root(&db, &bad).is_err());
    let last = root
        .range_hash(&db, external.receipt, RANGES_PER_BLOCK as u64)
        .await?;
    assert_eq!(last[..], Sha256::digest(RANGES_PER_BLOCK.to_be_bytes())[..]);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn streamed_and_eager_seeded_mirrors_rebuild_and_reopen_large_indexes_offline() -> Result<()>
{
    let db = database();
    let receipt = db
        .execute("CREATE TABLE docs AS SELECT zeroblob(8454144) AS body", ())
        .await?;
    let record = db.record(1).await?.unwrap();
    assert!(!record.ranges.as_ref().unwrap().blocks.is_empty());
    let path = pack_path(&db, receipt);
    let copy = database();
    let mut replica = ReadReplica::open(copy.clone()).await?;
    replica.seed_from(&db).await?;
    let stream = db.change_after(None).await?.unwrap();
    db.store.delete(&path).await?;
    let streamed = database();
    ReadReplica::open(streamed.clone())
        .await?
        .apply_change(stream)
        .await?;
    for local in [streamed, copy] {
        // Each new handle has only the replica's independent store and empty RAM caches.
        let reopened = Database::new(local.store, local.prefix, local.key).with_paged_checkpoints();
        let reader = ReadReplica::open(reopened).await?;
        let tx = reader.database().begin().await?;
        let mut rows = tx
            .query("SELECT length(substr(body,-8)) FROM docs", ())
            .await?;
        assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 8);
    }
    Ok(())
}
