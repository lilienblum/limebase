use super::*;
use crate::{Payload, ReadReplica, Receipt, checkpoint_blocks};
use bytes::Bytes;
use object_store::{
    ObjectStore, ObjectStoreExt,
    memory::InMemory,
    throttle::{ThrottleConfig, ThrottledStore},
};
use tokio::time::{Duration, Instant};

#[tokio::test(start_paused = true)]
async fn cold_checkpoint_overlaps_proof_with_data_and_reuses_verified_disk_bytes()
-> anyhow::Result<()> {
    let origin: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let slow = Arc::new(ThrottledStore::new(
        origin.clone(),
        ThrottleConfig::default(),
    ));
    let archive = Database::new(slow.clone(), "proof-test".into(), [19; 32]);
    let mut record = Record {
        receipt: Receipt {
            revision: 1,
            id: uuid::Uuid::new_v4(),
        },
        payload: Payload::Checkpoint,
        sha256: [0; 32],
        ranges: None,
    };
    let content = Bytes::from(vec![0x5a; CHECKPOINT_RANGE as usize * 129]);
    record.sha256 = Sha256::digest(&content).into();
    record.ranges = crate::patch::manifest(&archive, &record, &content);
    let record = archive.external_checkpoint(&record).await?.unwrap();
    let map = record.ranges.as_ref().unwrap();
    let image_path = record.path(&archive.prefix);
    let proof_path = checkpoint_blocks::pack_path(&archive, record.receipt);
    let proof = origin.get(&proof_path).await?.bytes().await?;
    let mut history = History::default();
    history.push(record.clone())?;

    // Each simulated remote GET takes one second. A cold read must finish
    // both in one interval. A retained disk must use zero remote intervals.
    let delay = Duration::from_secs(1);
    slow.config_mut(|c| c.wait_get_per_call = delay);
    let disk = Arc::new(InMemory::new());
    let open_file = |disk: Arc<InMemory>| -> Result<Arc<PagedFile>> {
        let local = ReadReplica::on_demand_handle(&archive, disk);
        let (_, mut reader) = archive.replica_readers(&local)?;
        reader.index_blocks = Arc::default();
        reader.snapshot_ranges = Some(Arc::default());
        Ok(open("cold", &reader, &record, map, &history)?
            .patch_file
            .unwrap())
    };
    for corrupt_proof in [true, false] {
        let disk = Arc::new(InMemory::new());
        let mut damaged = if corrupt_proof {
            proof.to_vec()
        } else {
            content.to_vec()
        };
        damaged[0] ^= 1;
        origin.put(&image_path, content.clone().into()).await?;
        origin.put(&proof_path, proof.clone().into()).await?;
        origin
            .put(
                if corrupt_proof {
                    &proof_path
                } else {
                    &image_path
                },
                damaged.into(),
            )
            .await?;
        let file = open_file(disk.clone())?;
        assert!(file.source_bytes(0, map.len).await.is_err());
        let key = crate::replica_seed::range_cache_path(&archive.prefix, record.receipt, 0);
        assert!(matches!(
            disk.head(&key).await,
            Err(object_store::Error::NotFound { .. })
        ));
    }
    origin.put(&image_path, content.clone().into()).await?;
    origin.put(&proof_path, proof.into()).await?;
    let file = open_file(disk.clone())?;
    let start = Instant::now();
    let page = file.source_bytes(0, map.len).await?.unwrap();
    assert_eq!(&page[..], &content[..RANGE as usize]);
    assert!(start.elapsed() >= delay && start.elapsed() < delay * 2);
    for reader in [file, open_file(disk)?] {
        let start = Instant::now();
        assert_eq!(reader.source_bytes(0, map.len).await?, Some(page.clone()));
        assert!(start.elapsed() < delay);
    }
    Ok(())
}
