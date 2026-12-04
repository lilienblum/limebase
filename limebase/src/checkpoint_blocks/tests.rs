use super::*;
use crate::{Payload, PreparedCommit, ReadReplica};
use object_store::{ObjectStoreExt, memory::InMemory};
use std::sync::Arc;

fn database() -> Database {
    Database::new(Arc::new(InMemory::new()), "test-db".into(), [3; 32]).with_paged_checkpoints()
}

fn checkpoint(db: &Database, ranges: usize) -> Record {
    let mut record = Record {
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

#[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
#[tokio::test]
async fn an_offline_archive_reader_can_open_a_new_block_from_the_restored_index() -> Result<()> {
    let archive = database();
    let restored = database();
    let record = checkpoint(&archive, RANGES_PER_BLOCK + 1);
    let external = restored.external_checkpoint(&record).await?.unwrap();
    let pages = ReadReplica::on_demand_handle(&archive, Arc::new(InMemory::new()));
    let (_, mut reader) = archive.replica_readers(&pages)?;
    Arc::make_mut(reader.writer_cache.as_mut().unwrap())
        .use_restored_images(restored.store.clone());
    let hash = external
        .ranges
        .as_ref()
        .unwrap()
        .range_hash(&reader, record.receipt, RANGES_PER_BLOCK as u64)
        .await?;
    assert_eq!(hash[..], Sha256::digest(RANGES_PER_BLOCK.to_be_bytes())[..]);
    Ok(())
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

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires a filesystem supporting a 20 GiB sparse file"]
async fn cold_page_at_end_of_twenty_gib_checkpoint() -> anyhow::Result<()> {
    use std::io::{Seek, SeekFrom, Write};

    let len = 20u64 << 30;
    let dir = tempfile::tempdir()?;
    let store = object_store::local::LocalFileSystem::new_with_prefix(dir.path())?;
    let db = Database::new(Arc::new(store), "large".into(), [3; 32]).with_paged_checkpoints();
    // SHA-256 of (20 GiB - 64 KiB) of zeros followed by 64 KiB of 0x5a.
    let mut record = Record {
        receipt: Receipt {
            revision: 1,
            id: uuid::Uuid::new_v4(),
        },
        payload: Payload::Checkpoint,
        sha256: hex::decode("725292b1bb53a53856e2a94ad7efc04fd01cc63468ad444bc59e23e01ff9ee2f")?
            .try_into()
            .unwrap(),
        ranges: None,
    };
    let path = dir.path().join(record.path(&db.prefix).as_ref());
    std::fs::create_dir_all(path.parent().unwrap())?;
    let mut file = std::fs::File::create(path)?;
    let tail = vec![0x5a; CHECKPOINT_RANGE as usize];
    file.seek(SeekFrom::Start(len - CHECKPOINT_RANGE))?;
    file.write_all(&tail)?;
    let zero = Sha256::digest(vec![0; CHECKPOINT_RANGE as usize]);
    let mut hashes = zero.repeat((len / CHECKPOINT_RANGE - 1) as usize);
    hashes.extend_from_slice(&Sha256::digest(&tail));
    record.ranges = Some(crate::patch::manifest_from_hashes(
        &db, &record, len, &hashes,
    ));
    let record = db.external_checkpoint(&record).await?.unwrap();
    assert_eq!(record.ranges.as_ref().unwrap().blocks.len(), 80 * 1024);
    let mut history = crate::History::default();
    history.push(record)?;
    let image = db.working_image("last-page", &history)?;
    assert_eq!(image.file.size()?, len);
    assert_eq!(image.resident_bytes()?, 0);
    let page = crate::patch::RANGE;
    assert_eq!(
        image.read_range(&image.file, len - page, page)?,
        tail[..page as usize]
    );
    assert!(image.resident_bytes()? <= CHECKPOINT_RANGE);
    assert_eq!(
        db.index_blocks.lock().unwrap().bytes,
        encoded_len(FULL_HASHES)
    );
    // A new read of the same page must still reject a modified range.
    file.seek(SeekFrom::End(-1))?;
    file.write_all(&[0])?;
    let cold = db.working_image("damaged-last-page", &history)?;
    assert!(cold.read_range(&cold.file, len - page, page).is_err());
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
