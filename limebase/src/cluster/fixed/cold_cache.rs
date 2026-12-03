//! Release disposable archive ranges once the same ciphertext is on the member's disk.
use super::*;
use crate::{
    patch::{CHECKPOINT_RANGE, RANGE},
    writer_cache::WriterCache,
};
use futures_util::TryStreamExt;
use object_store::{ObjectStore, path::Path as Key};

pub(super) async fn reclaim(state: Arc<Shared>) {
    let db = &state.bucket_reader;
    let cache = db.writer_cache.as_ref().expect("fixed archive reader");
    let restored = cache.restored.as_ref().expect("fixed member payloads");
    let mut position = state.position.subscribe();
    loop {
        position.borrow_and_update();
        let pending = match reclaim_ranges(cache, &db.prefix).await {
            Ok(pending) => pending,
            Err(err) => {
                db.warn(
                    module_path!(),
                    format_args!("Reclaiming archive page cache: {err}"),
                );
                true
            }
        };
        tokio::select! {
            _ = restored.range_added.notified() => (),
            changed = position.changed(), if pending => if changed.is_err() { return; },
        }
        // Coalesce concurrent cold page faults and replica progress.
        tokio::time::sleep(IDLE_INTERVAL).await;
    }
}

async fn reclaim_ranges(cache: &WriterCache, prefix: &Key) -> Result<bool> {
    let restored = cache.restored.as_ref().expect("fixed member payloads");
    let root = prefix.child("replica-ranges-v1");
    let mut pending = false;
    for directory in cache
        .disk
        .list_with_delimiter(Some(&root))
        .await?
        .common_prefixes
    {
        let Some(id) = directory.filename().and_then(|s| s.parse::<Uuid>().ok()) else {
            continue;
        };
        let path = prefix.child("images").child(id.to_string());
        let mut ranges = cache.disk.list(Some(&directory));
        while let Some(meta) = ranges.try_next().await? {
            // Patch entries share this namespace. A range larger than a patch
            // page can only come from a checkpoint. Keep ambiguous short tails.
            if !(RANGE + 1..=CHECKPOINT_RANGE).contains(&meta.size) {
                continue;
            }
            let Some(start) = meta.location.filename().and_then(|s| s.parse::<u64>().ok()) else {
                continue;
            };
            if !start.is_multiple_of(CHECKPOINT_RANGE)
                || meta.location != directory.child(start.to_string())
            {
                continue;
            }
            let Some(end) = start.checked_add(meta.size) else {
                continue;
            };
            let bytes = match restored.store.get_range(&path, start..end).await {
                Err(object_store::Error::NotFound { .. }) => {
                    pending = true;
                    break;
                }
                result => result?,
            };
            let saved = cache.disk.get_range(&meta.location, 0..meta.size).await?;
            if bytes == saved {
                cache.disk.delete(&meta.location).await?;
            }
        }
    }
    Ok(pending)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{patch::SourceRange, replica_seed::range_cache_key};
    use bytes::Bytes;
    use object_store::memory::InMemory;
    use sha2::{Digest, Sha256};

    #[tokio::test]
    async fn restored_ciphertext_replaces_only_identical_cold_ranges() -> Result<()> {
        let archive = Database::new(Arc::new(InMemory::new()), "cached-shop".into(), [7; 32]);
        let disk = Arc::new(InMemory::new());
        let restored = Arc::new(InMemory::new());
        let pages = ReadReplica::on_demand_handle(&archive, disk.clone());
        let (_, mut reader) = archive.replica_readers(&pages)?;
        Arc::make_mut(reader.writer_cache.as_mut().unwrap()).use_restored_images(restored.clone());
        let cache = reader.writer_cache.as_ref().unwrap();
        let bytes = Bytes::from(vec![41; CHECKPOINT_RANGE as usize]);
        let source = SourceRange {
            receipt: Receipt {
                revision: 1,
                id: Uuid::new_v4(),
            },
            patch: false,
            inline: false,
            offset: 0,
            end: CHECKPOINT_RANGE,
            hash: Sha256::digest(&bytes).into(),
            visible: RANGE,
        };
        let key = range_cache_key(&reader.prefix, &source);
        disk.put(&key, bytes.clone().into()).await?;
        let partial = key.as_ref().rsplit_once('/').unwrap().0;
        let tail = Key::from(partial).child(CHECKPOINT_RANGE.to_string());
        disk.put(&tail, Bytes::from_static(b"short").into()).await?;
        assert!(reclaim_ranges(cache, &reader.prefix).await?);
        assert_eq!(reader.read_payload_range(&source).await?, bytes);
        let image = source.path(&reader.prefix);
        restored.put(&image, vec![11; bytes.len()].into()).await?;
        reclaim_ranges(cache, &reader.prefix).await?;
        assert_eq!(reader.read_payload_range(&source).await?, bytes);
        assert!(disk.head(&key).await.is_ok());
        restored.put(&image, bytes.clone().into()).await?;
        assert!(!reclaim_ranges(cache, &reader.prefix).await?);
        assert!(matches!(
            disk.head(&key).await,
            Err(object_store::Error::NotFound { .. })
        ));
        assert!(disk.head(&tail).await.is_ok());
        // No archive object exists. A pinned reader can still authenticate its range.
        assert_eq!(reader.read_payload_range(&source).await?, bytes);
        Ok(())
    }
}
