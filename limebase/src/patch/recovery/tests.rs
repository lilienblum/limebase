use super::*;
use crate::{patch::Patch, storage::Payload};
use object_store::{ObjectStore, memory::InMemory};

fn receipt(revision: u64) -> Receipt {
    Receipt {
        revision,
        id: uuid::Uuid::from_u128(u128::from(revision)),
    }
}
fn record(n: u64, payload: Payload) -> Record {
    Record {
        receipt: receipt(n),

        payload,
        ranges: None,
        sha256: [n as u8; 32],
    }
}
fn patch(db: &Database, n: u64, indices: Vec<u64>, preserved: u64, len: u64) -> Record {
    let hashes: Vec<u8> = indices
        .iter()
        .flat_map(|i| Sha256::digest(i.to_be_bytes()))
        .collect();
    let mut p = Patch {
        parent: receipt(n - 1),
        inline: None,
        preserved,
        len,
        indices,
        hashes: Bytes::new(),
        mac: Bytes::new(),
    };
    let mut rec = record(n, Payload::Checkpoint);
    p.sign(db, &rec, &hashes);
    rec.payload = Payload::Patch(p);
    rec
}
async fn put(db: &Database, history: &mut History, record: Record) -> Result<()> {
    db.store
        .put(
            &db.record_path(record.receipt.revision),
            record.encode()?.into(),
        )
        .await?;
    history.push(record)
}

#[tokio::test]
async fn cold_overlay_reads_only_selected_groups_and_rebuilds_lost_packs_at_the_pinned_tip()
-> Result<()> {
    let store = Arc::new(InMemory::new());
    let fresh = || Database::new(store.clone(), Path::from("test"), [7; 32]);
    let db = fresh();
    let len = (3 * GROUP + 2) * RANGE;
    let mut history = History::default();
    let mut base = record(1, Payload::Checkpoint);
    base.ranges = Some(crate::patch::manifest_from_hashes(
        &db,
        &base,
        len,
        &vec![1; 32 * len.div_ceil(crate::patch::CHECKPOINT_RANGE) as usize],
    ));
    put(&db, &mut history, base.clone()).await?;
    let prior = patch(&db, 2, vec![], len, len);
    put(&db, &mut history, prior.clone()).await?;
    let indices = (0..128)
        .chain(GROUP..GROUP + 129)
        .chain(3 * GROUP..3 * GROUP + 2)
        .collect();
    let tip = patch(&db, 3, indices, len, len);
    put(&db, &mut history, tip.clone()).await?;
    let root = history.encode_recovery_index(&db, &db).await?.unwrap();
    let read = RecoveryIndex::decode(root.clone(), &db)?;
    let pack = pack_path(&db, read.pack_digests().next().unwrap());
    let signed = read.into_history(&tip, base.clone(), &db)?;
    let shown = signed.overlay(&db, len)?;
    let inherited = shown.inherited.as_ref().unwrap();
    let middle = &inherited.blocks[&1].location;
    let mut packed = store.get(&pack).await?.bytes().await?.to_vec();
    packed[middle.offset as usize] ^= 1;
    store.put(&pack, packed.into()).await?;
    // Remove a canonical slot so success cannot hide an eager repair or a
    // fallback to replay. All groups are observable from this fresh reader.
    store.delete(&db.record_path(2)).await?;
    assert!(
        inherited
            .blocks
            .values()
            .all(|block| block.loaded.get().is_none())
    );
    for i in [0, 3 * GROUP] {
        let e = shown.extent(&db, i).await?.unwrap();
        assert_eq!(e.receipt, tip.receipt);
        assert_eq!(e.hash[..], Sha256::digest(i.to_be_bytes())[..]);
    }
    assert!(inherited.blocks[&1].loaded.get().is_none());
    assert!(shown.extent(&db, GROUP).await.is_err());
    assert!(inherited.blocks[&1].loaded.get().is_none());

    store
        .put(&db.record_path(2), prior.encode()?.into())
        .await?;
    store.delete(&pack).await?;
    // One authenticated replay serves every missing group in this pinned root.
    let db = fresh();
    let restored = RecoveryIndex::decode(root, &db)?.into_history(&tip, base.clone(), &db)?;
    let roundtrip = restored.overlay(&db, len)?;
    assert_eq!(
        roundtrip.extent(&db, GROUP).await?.unwrap().receipt,
        tip.receipt
    );
    assert!(
        roundtrip.inherited.as_ref().unwrap().blocks[&0]
            .loaded
            .get()
            .is_none()
    );
    store.delete(&db.record_path(2)).await?;
    assert_eq!(
        roundtrip.extent(&db, 0).await?.unwrap().receipt,
        tip.receipt
    );
    store
        .put(&db.record_path(2), prior.encode()?.into())
        .await?;
    let mut restored = restored;
    let cutoff = 3 * GROUP * RANGE + 17;
    put(&db, &mut restored, patch(&db, 4, vec![], cutoff, cutoff)).await?;
    let end = patch(&db, 5, vec![], cutoff, len);
    put(&db, &mut restored, end.clone()).await?;
    let root = restored.encode_recovery_index(&db, &db).await?.unwrap();
    let db = fresh();
    let next = RecoveryIndex::decode(root, &db)?
        .into_history(&end, base, &db)?
        .overlay(&db, len)?;
    assert_eq!(next.extent(&db, 3 * GROUP).await?.unwrap().visible, 17);
    assert!(next.extent(&db, 3 * GROUP + 1).await?.is_none());
    assert_eq!(next.extent(&db, 0).await?.unwrap().receipt, tip.receipt);
    Ok(())
}

#[tokio::test]
async fn inline_boundary_and_authentication() -> Result<()> {
    let db = Database::new(Arc::new(InMemory::new()), Path::from("test"), [42; 32]);
    let len = GROUP * RANGE;
    let mut overlay = Overlay::new(len);
    let mut e = Extent {
        inline: false,
        receipt: receipt(2),
        offset: 0,
        visible: RANGE,
        hash: [9; 32],
    };
    for i in 0..INLINE as u64 {
        e.offset = i * RANGE;
        overlay.patched.insert(i, e.clone());
    }
    let (inline, blocks) = overlay.encode_groups(&db, &db).await?.unwrap();
    assert_eq!(inline.as_ref().unwrap().index.len(), INLINE);
    assert!(blocks.is_empty());
    overlay.patched.insert(INLINE as u64, e);
    let (inline, blocks) = overlay.encode_groups(&db, &db).await?.unwrap();
    assert!(inline.is_none());
    assert_eq!(blocks[0].count as usize, INLINE + 1);
    let raw = Root {
        checkpoint: Some(receipt(1).into()),
        tip: Some(receipt(2).into()),
        len,
        preserved: len,
        inline_extents: inline,
        blocks,
    }
    .encode_to_vec();
    let make = |v, body: &[u8]| {
        SignedIndex {
            version: v,
            mac: Bytes::copy_from_slice(&mac(&db, DOMAIN, &raw).finalize().into_bytes()),
            body: Bytes::copy_from_slice(body),
        }
        .encode_to_vec()
    };
    assert!(RecoveryIndex::decode(make(1, &raw).into(), &db).is_ok());
    assert!(RecoveryIndex::decode(make(2, &raw).into(), &db).is_err());
    assert!(RecoveryIndex::decode(make(1, &raw[..raw.len() - 1]).into(), &db).is_err());
    Ok(())
}

#[tokio::test]
async fn replacing_recovery_root_preserves_packs_for_remote_pinned_snapshots() -> Result<()> {
    let db = Database::new(Arc::new(InMemory::new()), "history".into(), [9; 32]);
    let len = 300 * RANGE;
    let mut base = record(1, Payload::Checkpoint);
    base.ranges = Some(crate::patch::manifest_from_hashes(
        &db,
        &base,
        len,
        &vec![1; 32 * len.div_ceil(crate::patch::CHECKPOINT_RANGE) as usize],
    ));
    let mut history = History::default();
    put(&db, &mut history, base).await?;
    put(
        &db,
        &mut history,
        patch(&db, 2, (0..300).collect(), len, len),
    )
    .await?;
    let first = history.encode_recovery_index(&db, &db).await?.unwrap();
    let first_index = RecoveryIndex::decode(first.clone(), &db)?;
    let old = pack_path(&db, first_index.pack_digests().next().unwrap());
    db.replace_recovery_root(first.clone()).await?;
    put(&db, &mut history, patch(&db, 3, vec![7], len, len)).await?;
    let second = history.encode_recovery_index(&db, &db).await?.unwrap();
    let next_index = RecoveryIndex::decode(second.clone(), &db)?;
    let active = pack_path(&db, next_index.pack_digests().next().unwrap());
    assert_ne!(old, active);
    db.replace_recovery_root(second).await?;
    db.store.head(&old).await?;
    let retired = first_index
        .into_history(
            history.records().nth(1).unwrap(),
            history.checkpoint_record().unwrap().clone(),
            &db,
        )?
        .overlay(&db, len)?;
    db.store.delete(&db.record_path(2)).await?;
    assert_eq!(retired.extent(&db, 7).await?.unwrap().receipt, receipt(2));
    db.store.head(&active).await?;
    db.replace_recovery_root(first).await?;
    assert_eq!(db.shared_recovery_index().await.unwrap().revision(), 3);
    db.store.head(&active).await?;
    Ok(())
}

#[tokio::test]
async fn coalesced_index_reuses_groups_after_the_writer_compacted_its_suffix() -> Result<()> {
    let db = Database::new(Arc::new(InMemory::new()), "coalesced".into(), [8; 32]);
    let len = (GROUP + 1) * RANGE;
    let mut base = record(1, Payload::Checkpoint);
    base.ranges = Some(crate::patch::manifest_from_hashes(
        &db,
        &base,
        len,
        &vec![1; 32 * len.div_ceil(crate::patch::CHECKPOINT_RANGE) as usize],
    ));
    let mut history = History::default();
    put(&db, &mut history, base).await?;
    put(
        &db,
        &mut history,
        patch(&db, 2, (0..=GROUP).collect(), len, len),
    )
    .await?;
    for revision in 3..=96 {
        put(&db, &mut history, patch(&db, revision, vec![3], len, len)).await?;
        history.compact(&db)?;
        if revision == 32 {
            db.schedule_recovery_index(&history);
            db.wait_for_index_worker().await;
        }
    }
    let root = || async {
        RecoveryIndex::decode(
            db.store
                .get(&db.recovery_index_path())
                .await?
                .bytes()
                .await?,
            &db,
        )
    };
    let old = root().await?;
    assert_eq!(old.receipts().1.revision, 32);
    let retained = old.pack_digests().next().unwrap();
    db.schedule_recovery_index(&history);
    db.wait_for_index_worker().await;
    let latest = root().await?;
    assert_eq!(latest.receipts().1.revision, 96);
    assert!(latest.pack_digests().any(|digest| digest == retained));
    Ok(())
}

#[cfg(feature = "cluster")]
#[tokio::test]
async fn archive_read_snapshot_bounds_its_inline_map_without_spilling_to_packs() -> Result<()> {
    let db = Database::new(Arc::new(InMemory::new()), Path::from("shop"), [42; 32]);
    let limit = RecoveryIndex::ARCHIVE_INLINE_EXTENTS as u64;
    let len = (limit + 1) * RANGE;
    let mut base = record(1, Payload::Checkpoint);
    base.ranges = Some(crate::patch::manifest_from_hashes(
        &db,
        &base,
        len,
        &vec![2; 32 * len.div_ceil(crate::patch::CHECKPOINT_RANGE) as usize],
    ));
    for changed in [655, limit, limit + 1] {
        let mut history = History::default();
        let tip = patch(&db, 2, (0..changed).collect(), len, len);
        history.push(base.clone())?;
        history.push(tip.clone())?;
        let root = history.inline_recovery_index(&db).await?;
        if changed > limit {
            assert!(root.is_none());
            continue;
        }
        let root = root.unwrap();
        assert!(RecoveryIndex::decode(root.clone(), &db).is_err());
        let read = RecoveryIndex::decode_archive(root, &db)?;
        assert_eq!(read.pack_digests().count(), 0);
        let history = read.into_history(&tip, base.clone(), &db)?;
        assert_eq!(history.range_owner(changed - 1), Some(tip.receipt));
        assert_eq!(history.range_owner(changed), Some(base.receipt));
    }
    Ok(())
}
