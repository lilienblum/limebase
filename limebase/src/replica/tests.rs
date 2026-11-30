use super::*;
use object_store::memory::InMemory;
use std::sync::Arc;

fn db(prefix: &str, key: u8) -> Database {
    Database::new(Arc::new(InMemory::new()), Path::from(prefix), [key; 32])
}

async fn frame(source: &Database, after: Option<Receipt>) -> Result<Bytes> {
    let [_, header, payload] = source
        .change_after(after)
        .await?
        .expect("published change")
        .into_stream_chunks();
    Ok([header, payload].concat().into())
}

#[cfg(feature = "cluster")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn follower_replay_caches_verified_pages_without_masking_disk_audits() -> Result<()> {
    let source = db("replay", 4).with_paged_checkpoints();
    let first = source
        .execute("CREATE TABLE stock(qty INTEGER)", ())
        .await?;
    let latest = source.execute("INSERT INTO stock VALUES (7)", ()).await?;
    let disk = db("replay", 4).with_paged_checkpoints();
    let mut replica = ReadReplica::open(disk.clone()).await?;
    let verifier = replica.replay_verifier();
    let cache = verifier.snapshot_ranges.as_ref().unwrap();
    assert_eq!(
        replica
            .apply_frame(frame(&source, None).await?, Some(&verifier))
            .await?,
        first
    );
    let mut checkpoint = replica.history.clone();
    let base = checkpoint.checkpoint_record().unwrap();
    let path = base.path(&disk.prefix);
    let digest = base
        .ranges
        .as_ref()
        .unwrap()
        .range_hash(&disk, first, 0)
        .await?;
    assert!(cache.lock().unwrap().get(&digest).is_some());

    let change = source.change_after(Some(first)).await?.unwrap();
    assert_eq!(
        replica.apply_publication(change, Some(&verifier)).await?,
        latest
    );
    assert!(replica.database().snapshot_ranges.is_none());
    disk.store.delete(&path).await?;
    assert!(
        replica
            .database()
            .verify_replica_snapshot(&mut checkpoint)
            .await
            .is_err()
    );
    let disabled = ReadReplica::open(
        db("replay", 4)
            .with_paged_checkpoints()
            .with_read_cache_bytes(0),
    )
    .await?;
    assert!(disabled.replay_verifier().snapshot_ranges.is_none());
    Ok(())
}

#[cfg(feature = "cluster")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cold_repair_verifies_the_whole_lineage_before_replacing_a_slot() -> Result<()> {
    use object_store::throttle::{ThrottleConfig, ThrottledStore};
    use std::time::Duration;

    let source = db("data", 3).with_paged_checkpoints();
    let first = source
        .execute("CREATE TABLE counter(n INTEGER)", ())
        .await?;
    let disk = Arc::new(ThrottledStore::new(
        InMemory::new(),
        ThrottleConfig::default(),
    ));
    let local = || ReadReplica::on_demand_handle(&source, disk.clone());
    let mut mirror = ReadReplica::resume_for(&source, local()).await?;
    mirror.seed_from(&source).await?;
    let tip = source.execute("INSERT INTO counter VALUES (6)", ()).await?;
    mirror.catch_up_from(&source).await?;
    drop(mirror);
    let seed_path = crate::ReplicaBase::slot_path(&source, first.revision);
    let tip_path = source.record_path(tip.revision);
    let damaged = Bytes::from_static(b"bad");
    disk.put(&seed_path, damaged.clone().into()).await?;

    // A valid signed seed can still have a later slot on a different lineage.
    let other = db("data", 3);
    other.execute("CREATE TABLE counter(n INTEGER)", ()).await?;
    let fork = other.execute("INSERT INTO counter VALUES (9)", ()).await?;
    let fork_bytes = other.record_bytes(fork.revision).await?.unwrap();
    disk.put(&tip_path, fork_bytes.clone().into()).await?;
    let reader = local();
    assert!(
        ReadReplica::resume_cluster(&source, reader.clone())
            .await
            .is_err()
    );
    assert_eq!(disk.get(&seed_path).await?.bytes().await?, damaged);
    assert_eq!(disk.get(&tip_path).await?.bytes().await?, fork_bytes);
    assert!(matches!(reader.begin().await, Err(Error::ReplicaWarming)));

    disk.put(&tip_path, damaged.clone().into()).await?;
    let image = source
        .record(first.revision)
        .await?
        .unwrap()
        .path(&source.prefix);
    let original = source.store.get(&image).await?.bytes().await?;
    source.store.put(&image, damaged.clone().into()).await?;
    assert!(
        ReadReplica::resume_cluster(&source, reader.clone())
            .await
            .is_err()
    );
    assert_eq!(disk.get(&seed_path).await?.bytes().await?, damaged);
    assert_eq!(disk.get(&tip_path).await?.bytes().await?, damaged);
    source.store.put(&image, original.into()).await?;

    // An interrupted replacement has no public cursor. A new start can repair
    // both a staged checkpoint slot and the live tail from the same anchor.
    disk.config_mut(|cfg| cfg.wait_put_per_call = Duration::from_secs(30));
    assert!(
        tokio::time::timeout(
            Duration::from_millis(100),
            ReadReplica::resume_cluster(&source, reader.clone())
        )
        .await
        .is_err()
    );
    assert!(!reader.replica_available());
    disk.config_mut(|cfg| *cfg = ThrottleConfig::default());
    let repaired = ReadReplica::resume_cluster(&source, reader.clone()).await?;
    assert_eq!(repaired.position(), Some(tip));
    assert!(reader.replica_available());
    assert_eq!(
        disk.get(&seed_path).await?.bytes().await?,
        source.record_bytes(first.revision).await?.unwrap()
    );
    assert_eq!(
        disk.get(&tip_path).await?.bytes().await?,
        source.record_bytes(tip.revision).await?.unwrap()
    );
    assert_eq!(
        ReadReplica::resume_for(&source, local()).await?.position(),
        Some(tip)
    );

    let last = source.execute("UPDATE counter SET n=7", ()).await?;
    let mut mirror = ReadReplica::resume_for(&source, local()).await?;
    mirror.catch_up_from(&source).await?;
    let last_path = source.record_path(last.revision);
    disk.delete(&tip_path).await?;
    // A gap followed by a genuinely different slot must not release readers.
    let fork_tail = other.execute("UPDATE counter SET n=8", ()).await?;
    disk.put(
        &last_path,
        other
            .record_bytes(fork_tail.revision)
            .await?
            .unwrap()
            .into(),
    )
    .await?;
    let reader = local();
    assert!(
        ReadReplica::resume_cluster(&source, reader.clone())
            .await
            .is_err()
    );
    assert!(!reader.replica_available());
    assert!(matches!(
        disk.head(&tip_path).await,
        Err(object_store::Error::NotFound { .. })
    ));

    // The same gap followed by a bit flip in a signed receipt is repairable.
    let mut torn = source.record(last.revision).await?.unwrap();
    assert!(torn.is_patch());
    torn.receipt.id = uuid::Uuid::from_u128(torn.receipt.id.as_u128() ^ 1);
    disk.put(&last_path, torn.encode()?.into()).await?;
    let repaired = ReadReplica::resume_cluster(&source, reader.clone()).await?;
    assert_eq!(repaired.position(), Some(last));
    assert!(reader.replica_available());
    Ok(())
}

#[cfg(feature = "cluster")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replication_stream_reuses_only_a_confirmed_inline_successor() -> Result<()> {
    use object_store::throttle::{ThrottleConfig, ThrottledStore};
    use std::time::Duration;

    let store = Arc::new(ThrottledStore::new(
        InMemory::new(),
        ThrottleConfig::default(),
    ));
    let db = Database::new(store.clone(), Path::from("data"), [3; 32]).with_paged_checkpoints();
    let mut writer = db;
    writer.fixed_disk_lock = Some(Arc::new(tempfile::tempfile()?));
    let before = writer.execute("CREATE TABLE notes(body TEXT)", ()).await?;
    let tx = writer.begin().await?;
    tx.execute("INSERT INTO notes VALUES ('durable')", ())
        .await?;
    let prepared = tx.prepare().await?;
    assert!(writer.change_after(Some(before)).await?.is_none());
    let committed = prepared.publish().await?;
    let expected = writer
        .change_after(Some(before))
        .await?
        .unwrap()
        .into_stream_chunks();

    store.config_mut(|cfg| cfg.wait_get_per_call = Duration::from_secs(30));
    let frame = tokio::time::timeout(Duration::from_secs(1), writer.change_after(Some(before)))
        .await
        .unwrap()?
        .unwrap();
    assert_eq!(frame.receipt(), committed);
    assert_eq!(frame.into_stream_chunks(), expected);
    store.config_mut(|cfg| cfg.wait_get_per_call = Duration::ZERO);

    let other = Receipt {
        id: uuid::Uuid::new_v4(),
        ..before
    };
    assert!(matches!(
        writer.change_after(Some(other)).await,
        Err(Error::Conflict(_))
    ));
    let later = writer
        .execute("INSERT INTO notes VALUES ('later')", ())
        .await?;
    assert_eq!(
        writer.change_after(Some(before)).await?.unwrap().receipt(),
        committed
    );
    assert_eq!(
        writer
            .change_after(Some(committed))
            .await?
            .unwrap()
            .receipt(),
        later
    );
    Ok(())
}

#[cfg(feature = "cluster")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replication_serves_each_confirmed_group_member_without_reading_storage() -> Result<()> {
    use object_store::throttle::{ThrottleConfig, ThrottledStore};
    use std::time::Duration;

    let store = Arc::new(ThrottledStore::new(
        InMemory::new(),
        ThrottleConfig::default(),
    ));
    let mut writer = Database::new(store.clone(), "data".into(), [3; 32]).with_paged_checkpoints();
    writer.fixed_disk_lock = Some(Arc::new(tempfile::tempfile()?));
    let first = writer.execute("CREATE TABLE notes(n INTEGER)", ()).await?;
    let mut receipts = vec![first];
    let mut group = writer.publication_group(None).await?;
    for n in 0..3 {
        let tx = group.begin_next().await?;
        tx.execute("INSERT INTO notes VALUES (?)", [n]).await?;
        receipts.push(group.stage(tx).await?);
    }
    assert!(writer.change_after(Some(first)).await?.is_none());
    group.publish().await?;

    let mut expected = Vec::new();
    for pair in receipts.windows(2) {
        let frame = writer.stored_change_after(Some(pair[0])).await?.unwrap();
        assert_eq!(frame.receipt(), pair[1]);
        expected.push(frame.into_stream_chunks());
    }
    store.config_mut(|cfg| cfg.wait_get_per_call = Duration::from_secs(30));
    for (pair, chunks) in receipts.windows(2).zip(expected) {
        let frame =
            tokio::time::timeout(Duration::from_secs(1), writer.change_after(Some(pair[0])))
                .await
                .expect("confirmed group member tried to reread storage")?
                .unwrap();
        assert_eq!(frame.receipt(), pair[1]);
        assert_eq!(frame.into_stream_chunks(), chunks);
    }
    Ok(())
}

#[cfg(feature = "cluster")]
#[test]
fn inline_replication_window_bounds_bytes_and_entries() {
    let mut recent = RecentInline::default();
    let receipt = |revision| Receipt {
        revision,
        id: uuid::Uuid::from_u128(revision.into()),
    };
    let small = Bytes::from_static(b"slot");
    let count = RecentInline::MAX_ENTRIES as u64 + 2;
    for n in 1..=count {
        recent.remember(receipt(n), receipt(n + 1), &small);
    }
    assert!(recent.successor(receipt(2)).is_none());
    assert_eq!(recent.successor(receipt(3)).unwrap().receipt, receipt(4));
    let wrong = Receipt {
        id: uuid::Uuid::new_v4(),
        ..receipt(3)
    };
    assert!(recent.successor(wrong).is_none());
    recent.remember(receipt(3), receipt(4), &small);
    assert_eq!(recent.entries.len(), RecentInline::MAX_ENTRIES);
    assert_eq!(recent.bytes, RecentInline::MAX_ENTRIES * small.len());

    let full = Bytes::from(vec![3; RecentInline::MAX_BYTES]);
    recent.remember(receipt(count + 1), receipt(count + 2), &full);
    assert_eq!(recent.bytes, full.len());
    assert_eq!(recent.entries.len(), 1);
    assert_eq!(
        recent.successor(receipt(count + 1)).unwrap().slot.as_ptr(),
        full.as_ptr()
    );
    let oversized = Bytes::from(vec![7; RecentInline::MAX_BYTES + 1]);
    recent.remember(receipt(count + 2), receipt(count + 3), &oversized);
    assert!(recent.successor(receipt(count + 2)).is_none());
    assert_eq!(recent.bytes, full.len());
}

#[cfg(feature = "cluster")]
#[tokio::test]
async fn historical_replay_drops_groups_over_its_byte_limit() -> Result<()> {
    let db = db("feed", 5);
    let slots = [
        Bytes::from(vec![1; ReplayGroup::MAX_BYTES]),
        Bytes::from_static(b"tail"),
    ];
    let group = crate::commit_group::encode(&db, 1, &slots)?;
    db.create_immutable(&db.record_path(1), group).await?;
    let mut replay = ReplayGroup::default();
    assert_eq!(replay.slot(&db, 1).await?.unwrap(), slots[0]);
    assert!(replay.0.is_none());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn authenticated_changes_resume_after_partial_delivery() -> Result<()> {
    let source = db("notes", 3).with_paged_checkpoints();
    let tx = source.begin().await?;
    tx.execute("CREATE TABLE notes(body TEXT)", ()).await?;
    tx.execute(
        "CREATE TABLE padding AS SELECT zeroblob(524288) AS body",
        (),
    )
    .await?;
    let first = tx.commit().await?;
    let second = source
        .execute("INSERT INTO notes VALUES ('restored')", ())
        .await?;
    let initial = frame(&source, None).await?;
    let update = frame(&source, Some(first)).await?;
    let destination = db("notes", 3).with_paged_checkpoints();
    let mut follower = ReadReplica::open(destination.clone()).await?;
    let empty = follower.database().begin().await?;
    assert!(empty.execute("CREATE TABLE local(x)", ()).await.is_err());
    drop(empty);
    assert!(follower.apply(update.clone()).await.is_err());
    assert!(follower.apply(initial.slice(..HEADER - 1)).await.is_err());
    let mut corrupt = initial.to_vec();
    *corrupt.last_mut().unwrap() ^= 1;
    assert!(follower.apply(corrupt.into()).await.is_err());
    assert_eq!(follower.position(), None);
    assert_eq!(destination.receipt_at(1).await?, None);
    for wrong in [db("another", 3), db("notes", 4)] {
        assert!(
            ReadReplica::open(wrong)
                .await?
                .apply(initial.clone())
                .await
                .is_err()
        );
    }
    assert_eq!(follower.apply(initial).await?, first);
    // The primary's slot can be corrupt even when the payload hash is valid.
    // A signed frame must pass the same patch validation as cold recovery.
    let slot = source.record_path(2);
    let valid = source.store.get(&slot).await?.bytes().await?;
    let mut invalid = Record::decode(&valid, 2)?;
    let crate::storage::Payload::Patch(patch) = &mut invalid.payload else {
        panic!("expected a patch");
    };
    patch.parent.id = uuid::Uuid::new_v4();
    source.store.put(&slot, invalid.encode()?.into()).await?;
    let invalid = frame(&source, Some(first)).await?;
    assert!(follower.apply(invalid).await.is_err());
    assert_eq!(destination.receipt_at(2).await?, None);
    assert_eq!(follower.position(), Some(first));
    source.store.put(&slot, valid.into()).await?;

    let record = source.record(2).await?.unwrap();
    assert!(record.inline_payload().is_some());
    assert_eq!(update.len(), HEADER + record.encode()?.len());
    let with_trailing_bytes = [update.as_ref(), &[0]].concat().into();
    assert!(follower.apply(with_trailing_bytes).await.is_err());
    let mut follower = ReadReplica::open(destination.clone()).await?;
    assert_eq!(follower.position(), Some(first));
    assert_eq!(follower.apply(update).await?, second);
    assert!(
        destination
            .store
            .head(&record.path(&destination.prefix))
            .await
            .is_err()
    );
    let follower = ReadReplica::open(destination).await?;
    let snapshot = follower.database().begin().await?;
    let mut rows = snapshot.query("SELECT body FROM notes", ()).await?;
    assert_eq!(rows.next().await?.unwrap().get::<String>(0)?, "restored");
    drop(rows);
    drop(snapshot);
    assert!(source.change_after(Some(second)).await?.is_none());
    assert!(matches!(
        source
            .change_after(Some(Receipt {
                revision: 1,
                id: second.id
            }))
            .await,
        Err(Error::Conflict(1))
    ));
    let tx = follower.database().begin().await?;
    assert!(
        tx.execute("UPDATE notes SET body = 'local'", ())
            .await
            .is_err()
    );
    assert!(matches!(tx.commit().await, Err(Error::ReadOnly)));
    Ok(())
}

#[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
#[tokio::test]
async fn regrouped_retries_keep_every_verified_receipt() -> Result<()> {
    let source = db("regroup", 3).with_paged_checkpoints();
    let first = source.execute("CREATE TABLE counts(n INTEGER)", ()).await?;
    let disk = db("regroup", 3).with_paged_checkpoints();
    let mut installed = ReadReplica::open(disk.clone()).await?;
    installed.apply(frame(&source, None).await?).await?;
    // The second handle represents a caller cancelled just before a group
    // append completed. Its transport still starts from the previous receipt.
    let mut retry = ReadReplica::open(disk.clone()).await?;
    let mut receipts = vec![first];
    let mut frames = Vec::new();
    for n in 1..=6 {
        let after = receipts.last().copied();
        receipts.push(source.execute("INSERT INTO counts VALUES (?)", [n]).await?);
        frames.push(frame(&source, after).await?);
    }
    let received = |start: usize, end: usize| {
        (start..end)
            .map(|i| VerifiedChange::from_frame(&disk, Some(receipts[i]), frames[i].clone()))
            .collect::<Result<Vec<_>>>()
    };

    // A damaged later payload leaves the entire staged interval unexposed.
    let mut bad = received(0, 3)?;
    bad[2].payload = Bytes::from_static(b"damaged");
    assert!(installed.apply_verified(bad, None).await.is_err());
    assert_eq!(installed.position(), Some(first));
    assert!(disk.record(first.revision + 1).await?.is_none());

    installed.apply_verified(received(0, 4)?, None).await?;
    // Retry only one, then a batch spanning the middle of the old physical
    // group and two new revisions. The disk holds exactly two groups.
    assert_eq!(retry.apply(frames[0].clone()).await?, receipts[1]);
    assert_eq!(
        retry.apply_verified(received(1, 6)?, None).await?,
        receipts[6]
    );
    let reopened = ReadReplica::open(disk.clone()).await?;
    assert_eq!(reopened.position(), Some(receipts[6]));
    let first_group = disk
        .physical_group(disk.store.as_ref(), receipts[1].revision)
        .await?
        .unwrap();
    let second_group = disk
        .physical_group(disk.store.as_ref(), receipts[5].revision)
        .await?
        .unwrap();
    assert_eq!(first_group.end(), receipts[4].revision);
    assert_eq!(second_group.end(), receipts[6].revision);
    let local = ReadReplica::local_handle(&source, disk.store.clone()).with_paged_checkpoints();
    let _ = ReadReplica::resume_for(&source, local.clone()).await?;
    local.check_replica_storage(receipts[6]).await?;
    for receipt in receipts {
        assert_eq!(disk.receipt_at(receipt.revision).await?, Some(receipt));
    }
    Ok(())
}

#[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn post_seed_group_survives_directory_eviction_and_reopen() -> Result<()> {
    let source = db("seed-window", 3).with_paged_checkpoints();
    source.execute("CREATE TABLE notes(n INTEGER)", ()).await?;
    let seed = source
        .execute("CREATE TABLE counter(n INTEGER)", ())
        .await?;
    let store = Arc::new(InMemory::new());
    let local = || ReadReplica::on_demand_handle(&source, store.clone()).with_read_cache_bytes(0);
    let mut replica = ReadReplica::resume_for(&source, local()).await?;
    assert_eq!(replica.seed_from(&source).await?, Some(seed));

    let mut after = seed;
    let mut batch = Vec::new();
    let mut receipts = Vec::new();
    for sql in [
        "INSERT INTO notes VALUES (1)",
        "INSERT INTO notes VALUES (2)",
        "INSERT INTO counter VALUES (0)",
    ] {
        let tip = source.execute(sql, ()).await?;
        batch.push(VerifiedChange::from_frame(
            replica.database(),
            Some(after),
            frame(&source, Some(after)).await?,
        )?);
        receipts.push(tip);
        after = tip;
    }
    replica.apply_verified(batch, None).await?;
    let interior = receipts[1];
    // Single publications in the same local journal evict its early group.
    for _ in 0..=crate::commit_group::WINDOW * 2 {
        let tip = source.execute("UPDATE counter SET n=n+1", ()).await?;
        replica.apply(frame(&source, Some(after)).await?).await?;
        after = tip;
    }
    assert!(
        replica
            .database()
            .known_group(interior.revision)
            .0
            .is_none()
    );
    assert_eq!(
        replica.database().receipt_at(interior.revision).await?,
        Some(interior)
    );
    drop(replica);

    let replica = ReadReplica::resume_for(&source, local()).await?;
    assert_eq!(replica.position(), Some(after));
    let cached = source.clone().with_replica_cache(replica.database())?;
    let group = cached
        .canonical_group(replica.database().store.as_ref(), interior.revision)
        .await?
        .unwrap();
    assert_eq!(
        (group.start, group.end()),
        (receipts[0].revision, receipts[2].revision)
    );
    assert_eq!(cached.receipt_at(interior.revision).await?, Some(interior));
    let tx = replica.database().begin().await?;
    let mut rows = tx.query("SELECT sum(n) FROM notes", ()).await?;
    assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 3);
    Ok(())
}

#[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_group_can_verify_prior_inline_schema_pages_with_the_cache_disabled() -> Result<()> {
    let source = db("private-pages", 3).with_paged_checkpoints();
    let tx = source.begin().await?;
    tx.execute("CREATE TABLE inventory(n INTEGER)", ()).await?;
    tx.execute("INSERT INTO inventory VALUES (0)", ()).await?;
    // A schema spanning multiple pages lets DDL touch a leaf that a later
    // update omits. Reading sqlite_schema still needs that unpublished leaf.
    for i in 0..50 {
        tx.execute(
            &format!("CREATE TABLE t{i}(v TEXT DEFAULT '{}')", "a".repeat(480)),
            (),
        )
        .await?;
    }
    let base = tx.commit().await?;
    let ddl = source.execute("CREATE TABLE new_table(v TEXT)", ()).await?;
    let tip = source.execute("UPDATE inventory SET n=7", ()).await?;
    let disk = db("private-pages", 3)
        .with_paged_checkpoints()
        .with_read_cache_bytes(0);
    let mut replica = ReadReplica::open(disk.clone()).await?;
    replica.apply(frame(&source, None).await?).await?;
    let first = VerifiedChange::from_frame(&disk, Some(base), frame(&source, Some(base)).await?)?;
    assert!(first.record.inline_payload().is_some());
    let second = VerifiedChange::from_frame(&disk, Some(ddl), frame(&source, Some(ddl)).await?)?;
    let verifier = replica.replay_verifier();
    assert!(verifier.snapshot_ranges.is_none());
    assert_eq!(
        replica
            .apply_verified(vec![first, second], Some(&verifier))
            .await?,
        tip
    );
    let read = replica.database().begin().await?;
    let mut rows = read.query("SELECT n FROM inventory", ()).await?;
    assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 7);
    Ok(())
}

#[cfg(feature = "cluster")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replica_rejects_an_unreadable_intermediate_snapshot_even_if_the_next_repairs_it()
-> Result<()> {
    let writer = db("inventory", 4).with_paged_checkpoints();
    let base = writer.execute("CREATE TABLE stock(id INTEGER)", ()).await?;
    let disk = db("inventory", 4).with_paged_checkpoints();
    let mut replica = ReadReplica::open(disk.clone()).await?;
    replica.apply(frame(&writer, None).await?).await?;

    let mut after = Some(base);
    let mut changes = Vec::new();
    for version in 1..=5 {
        let next = writer
            .execute(&format!("PRAGMA user_version = {version}"), ())
            .await?;
        let mut record = writer.record(next.revision).await?.unwrap();
        let crate::storage::Payload::Patch(mut patch) = record.payload.clone() else {
            panic!("expected a page patch");
        };
        assert_eq!(patch.indices.first(), Some(&0));
        if version == 2 {
            // Valid transport and patch signatures around a broken encrypted schema page.
            // The following genuine patch replaces the same page, so checking only
            // the last revision would accept this group.
            let mut payload = patch.inline.as_ref().unwrap().to_vec();
            let page = crate::patch::RANGE as usize;
            payload[..page].fill(0xC5);
            let mut hashes = patch.hashes.to_vec();
            hashes[..32].copy_from_slice(&Sha256::digest(&payload[..page]));
            record.sha256 = Sha256::digest(&payload).into();
            patch.inline = Some(payload.into());
            patch.sign(&writer, &record, &hashes);
            record.payload = crate::storage::Payload::Patch(patch);
        }
        let publication = writer.replication_frame(after, next, &record.encode()?, Bytes::new());
        changes.push(VerifiedChange::from_publication(&disk, after, publication)?);
        after = Some(next);
    }
    let verifier = replica.replay_verifier();
    assert!(
        replica
            .apply_verified(changes, Some(&verifier))
            .await
            .is_err()
    );
    assert_eq!(replica.position(), Some(base));
    assert!(disk.record(base.revision + 1).await?.is_none());
    assert_eq!(ReadReplica::open(disk).await?.position(), Some(base));
    Ok(())
}

#[cfg(not(target_arch = "wasm32"))]
#[tokio::test]
async fn reusing_a_schema_probe_checks_its_read_pages_length_and_patch_signature() -> Result<()> {
    use crate::{
        patch::{Patch, RANGE},
        storage::Payload,
    };
    let db = db("footprint", 4);
    let parent = Receipt {
        revision: 1,
        id: uuid::Uuid::new_v4(),
    };
    let base = Record {
        receipt: parent,
        payload: Payload::Checkpoint,
        ranges: None,
        sha256: [0; 32],
    };
    let group = VerificationGroup::new(vec![]);
    let len = 80 * RANGE;
    // No backing checkpoint: a fresh SQL probe must fail. Only a proven
    // unchanged schema with a valid patch can succeed in this fixture.
    for (page, preserved, previous, valid_mac, reuses) in [
        (3, len, len, true, true),
        (3, len, len, false, false),
        (3, len - RANGE, len, true, false),
        (3, len, len - RANGE, true, false),
        (1, len, len, true, false),
        (2, len, len, true, false),
        (65, len, len, true, false),
    ] {
        group.observe_read(2 * RANGE - 1, 2);
        let mut candidate = History::default();
        candidate.push(base.clone())?;
        let mut record = Record {
            receipt: Receipt {
                revision: 2,
                id: uuid::Uuid::new_v4(),
            },
            ..base.clone()
        };
        let mut patch = Patch {
            parent,
            preserved,
            len,
            indices: vec![page],
            inline: None,
            hashes: Bytes::new(),
            mac: Bytes::new(),
        };
        patch.sign(&db, &record, &[5; 32]);
        if !valid_mac {
            patch.mac = Bytes::from_static(&[0; 32]);
        }
        record.payload = Payload::Patch(patch);
        candidate.push(record)?;
        assert_eq!(
            group
                .verify_snapshot(&db, &mut candidate, Some(previous))
                .await
                .is_ok(),
            reuses,
            "page {page}, preserved {preserved}, previous {previous}, valid_mac {valid_mac}"
        );
    }
    Ok(())
}
