//! A replaceable, signed read snapshot of an already-confirmed archive prefix.
//! The numbered archive is sufficient for recovery even if this object disappears.
use super::{archive_path, signature, verify_receipt};
use crate::{Database, History, Receipt, Record, patch::RecoveryIndex, storage::Payload};
use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use prost::Message;
use std::time::Duration;
use tokio::sync::watch;
use uuid::Uuid;
mod pages;

// Bound the first GET and keep the optional archive worker off the critical path.
const MAX_BYTES: usize = 256 * 1024;
const MAX_SCAN: u64 = 512;
const INTERVAL: Duration = Duration::from_secs(1);
const FETCH_TIMEOUT: Duration = Duration::from_secs(2);
const DOMAIN: &[u8] = b"read-snapshot-v1";

#[derive(Clone, PartialEq, Message)]
struct Snapshot {
    #[prost(bytes = "bytes", tag = "1")]
    owner: Bytes,
    #[prost(string, optional, tag = "2")]
    name: Option<String>,
    #[prost(uint64, tag = "3")]
    checkpoint_revision: u64,
    #[prost(bytes = "bytes", tag = "4")]
    checkpoint: Bytes,
    #[prost(uint64, tag = "5")]
    tip_revision: u64,
    #[prost(bytes = "bytes", tag = "6")]
    tip: Bytes,
    #[prost(bytes = "bytes", tag = "7")]
    index: Bytes,
    #[prost(uint64, repeated, packed = "true", tag = "8")]
    page_indices: Vec<u64>,
    #[prost(bytes = "bytes", tag = "9")]
    page_bytes: Bytes,
}

pub(in crate::cluster) async fn read_snapshot(
    archive: &Database,
    name: Option<&str>,
) -> Result<Option<(Uuid, History)>> {
    // A stalled optional object must leave time for canonical discovery while
    // the replica is waiting for its first readable snapshot.
    tokio::time::timeout(FETCH_TIMEOUT, fetch(archive, name)).await?
}

async fn fetch(archive: &Database, name: Option<&str>) -> Result<Option<(Uuid, History)>> {
    let object = match archive
        .store
        .get(&archive_path(archive).child("read-snapshot"))
        .await
    {
        Ok(object) => object,
        Err(object_store::Error::NotFound { .. }) => return Ok(None),
        Err(err) => return Err(err.into()),
    };
    ensure!(
        object.meta.size <= MAX_BYTES as u64,
        "oversized archive read snapshot"
    );
    let mut bytes = object.bytes().await?;
    ensure!(
        (32..=MAX_BYTES).contains(&bytes.len()),
        "invalid archive read snapshot size"
    );
    let tag = bytes.split_to(32);
    ensure!(
        signature(archive, DOMAIN, &bytes) == tag,
        "invalid archive read snapshot signature"
    );
    let snapshot = Snapshot::decode(bytes)?;
    let owner = Uuid::from_slice(&snapshot.owner)?;
    ensure!(
        !owner.is_nil() && snapshot.name.as_deref() == name,
        "archive read snapshot identity mismatch"
    );
    let checkpoint = Record::decode(&snapshot.checkpoint, snapshot.checkpoint_revision)?;
    ensure!(
        checkpoint.is_checkpoint() && checkpoint.ranges.is_some(),
        "invalid archive read snapshot checkpoint"
    );
    let mut history = if snapshot.checkpoint_revision == snapshot.tip_revision {
        ensure!(
            snapshot.tip.is_empty() && snapshot.index.is_empty(),
            "invalid checkpoint-only read snapshot"
        );
        let mut history = History::default();
        history.push(checkpoint)?;
        history
    } else {
        let tip = Record::decode(&snapshot.tip, snapshot.tip_revision)?;
        RecoveryIndex::decode_archive(snapshot.index, archive)?
            .into_history(&tip, checkpoint, archive)?
    };
    let len = match &history.last().context("missing archive read tip")?.payload {
        Payload::Patch(p) => p.len,
        Payload::Checkpoint => {
            history
                .checkpoint_record()
                .and_then(|r| r.ranges.as_ref())
                .context("missing archive range map")?
                .len
        }
    };
    history.read_pages = pages::unpack(snapshot.page_indices, snapshot.page_bytes, len)?;
    Ok(Some((owner, history)))
}

#[cfg(test)]
pub(super) async fn publish(
    archive: &Database,
    owner: Uuid,
    name: Option<&str>,
    history: &History,
) -> Result<bool> {
    publish_from(
        archive,
        archive,
        owner,
        name,
        history,
        &mut SnapshotCache::default(),
    )
    .await
}

#[derive(Default)]
struct SnapshotCache {
    checkpoint: Option<(Record, Bytes)>,
    tip: Option<(Record, Bytes)>,
    pages: pages::Cache,
}

async fn original_slot(
    authority: &Database,
    expected: &Record,
    cached: &mut Option<(Record, Bytes)>,
) -> Result<Bytes> {
    if let Some((record, bytes)) = cached
        && record == expected
    {
        return Ok(bytes.clone());
    }
    let revision = expected.receipt.revision;
    let bytes = authority
        .record_bytes(revision)
        .await?
        .context("missing archive snapshot source slot")?;
    ensure!(
        authority.decode_record(&bytes, revision)? == *expected,
        "archive snapshot source slot changed"
    );
    if bytes.len() <= MAX_BYTES - 32 {
        *cached = Some((expected.clone(), Bytes::copy_from_slice(&bytes)));
    }
    Ok(bytes)
}

async fn publish_from(
    authority: &Database,
    archive: &Database,
    owner: Uuid,
    name: Option<&str>,
    history: &History,
    cache: &mut SnapshotCache,
) -> Result<bool> {
    let Some(checkpoint) = history.checkpoint_record().filter(|r| r.ranges.is_some()) else {
        return Ok(false);
    };
    let tip = history
        .last()
        .context("missing archive read snapshot tip")?;
    let (descriptor, index) = if tip.is_patch() {
        let Some(index) = history.inline_recovery_index(archive).await? else {
            return Ok(false);
        };
        (original_slot(authority, tip, &mut cache.tip).await?, index)
    } else {
        (Bytes::new(), Bytes::new())
    };
    let mut snapshot = Snapshot {
        owner: Bytes::copy_from_slice(owner.as_bytes()),
        name: name.map(str::to_owned),
        checkpoint_revision: checkpoint.receipt.revision,
        checkpoint: original_slot(authority, checkpoint, &mut cache.checkpoint).await?,
        tip_revision: tip.receipt.revision,
        tip: descriptor,
        index,
        page_indices: Vec::new(),
        page_bytes: Bytes::new(),
    };
    if snapshot.encoded_len() > MAX_BYTES - 32 {
        return Ok(false);
    }
    // Group confirmation signs its final record. The worker only receives these
    // exact group boundaries, never an arbitrary slot from a pending upload.
    let slot = if tip.is_patch() {
        &snapshot.tip
    } else {
        &snapshot.checkpoint
    };
    verify_receipt(archive, tip.receipt.revision, slot).await?;
    // Optional pages only use local, authenticated writer data. If journaling
    // has already reclaimed a source, still publish the complete signed cursor.
    let room = MAX_BYTES - 32 - snapshot.encoded_len();
    if let Ok((indices, bytes)) = pages::collect(authority, history, &mut cache.pages, room).await {
        snapshot.page_indices = indices;
        snapshot.page_bytes = bytes;
    }
    debug_assert!(snapshot.encoded_len() <= MAX_BYTES - 32);
    let body = snapshot.encode_to_vec();
    let mut envelope = Vec::with_capacity(32 + body.len());
    envelope.extend(signature(archive, DOMAIN, &body));
    envelope.extend(body);
    archive
        .store
        .put(
            &archive_path(archive).child("read-snapshot"),
            envelope.into(),
        )
        .await?;
    Ok(true)
}

#[derive(Copy, Clone)]
pub(super) struct Confirmed {
    pub checkpoint: Option<Receipt>,
    pub tip: Receipt,
}

// Drop superseded descriptors while scanning a long sequence of small changes.
// A single oversized patch is rejected before constructing any page extents.
fn compact(history: &mut History, db: &Database) -> Result<bool> {
    let Some(tip) = history.last().filter(|r| r.is_patch()) else {
        return Ok(true);
    };
    let base = history
        .checkpoint_record()
        .context("missing archive checkpoint")?;
    let len = base
        .ranges
        .as_ref()
        .context("missing checkpoint range map")?
        .len;
    let overlay = history.overlay(db, len)?;
    if overlay.patched.len() > RecoveryIndex::ARCHIVE_INLINE_EXTENTS {
        return Ok(false);
    }
    *history = History::indexed(base.clone(), tip.clone(), overlay)?;
    Ok(true)
}

enum Advance {
    Ready,
    Pending,
    TooLarge,
}

// Only canonical writer records are eligible. A synthetic local retention
// checkpoint with the same receipt could name an image absent from the archive.
async fn advance(
    history: &mut History,
    authority: &Database,
    confirmed: Confirmed,
    cache: &mut SnapshotCache,
) -> Result<Advance> {
    if let Some(base) = confirmed
        .checkpoint
        .filter(|base| base.revision > history.revision())
    {
        let bytes = authority
            .record_bytes(base.revision)
            .await?
            .context("missing confirmed checkpoint on writer")?;
        let checkpoint = authority.decode_record(&bytes, base.revision)?;
        ensure!(
            checkpoint.receipt == base && checkpoint.is_checkpoint(),
            "confirmed checkpoint mismatch"
        );
        if bytes.len() > MAX_BYTES - 32 {
            return Ok(Advance::TooLarge);
        }
        cache.checkpoint = Some((checkpoint.clone(), Bytes::copy_from_slice(&bytes)));
        history.push(checkpoint)?;
    }
    let through = confirmed
        .tip
        .revision
        .min(history.revision().saturating_add(MAX_SCAN));
    while history.revision() < through {
        let start = history.revision() + 1;
        let group = authority
            .canonical_group(authority.store.as_ref(), start)
            .await?
            .context("missing archived writer group")?;
        for revision in start..=group.end().min(through) {
            let slot = group.member(revision)?;
            let record = Record::decode(slot, revision)?;
            if matches!(&record.payload, Payload::Patch(patch) if patch.indices.len() > RecoveryIndex::ARCHIVE_INLINE_EXTENTS)
            {
                return Ok(Advance::TooLarge);
            }
            // Preserve the two descriptors already fetched by the history scan.
            // Publishing the snapshot must not refetch its tip on every tick.
            if record.is_checkpoint() || revision == confirmed.tip.revision {
                if slot.len() > MAX_BYTES - 32 {
                    return Ok(Advance::TooLarge);
                }
                let cached = if record.is_checkpoint() {
                    &mut cache.checkpoint
                } else {
                    &mut cache.tip
                };
                // A slot may be a slice of a much larger commit group.
                *cached = Some((record.clone(), Bytes::copy_from_slice(slot)));
            }
            history.push(record)?;
            if (revision.is_multiple_of(32) || revision == through) && !compact(history, authority)?
            {
                return Ok(Advance::TooLarge);
            }
        }
    }
    if through < confirmed.tip.revision {
        return Ok(Advance::Pending);
    }
    ensure!(
        history.last().map(|r| r.receipt) == Some(confirmed.tip),
        "archive read snapshot history mismatch"
    );
    Ok(Advance::Ready)
}

pub(super) async fn run(
    authority: &Database,
    archive: &Database,
    owner: Uuid,
    name: Option<&str>,
    mut changes: watch::Receiver<Option<Confirmed>>,
) {
    let mut history = History::default();
    let mut blocked = None;
    let mut first = true;
    let mut pending: Option<Confirmed> = None;
    let mut delay = INTERVAL;
    let mut cache = SnapshotCache::default();
    loop {
        let confirmed = match pending.take() {
            // Finish a particular confirmed group even when newer writes keep
            // arriving faster than one scan quantum. A newer full checkpoint
            // can skip the entire pending tail.
            Some(target)
                if !changes.borrow().is_some_and(|next| {
                    next.checkpoint
                        .is_some_and(|base| base.revision > target.tip.revision)
                }) =>
            {
                target
            }
            Some(_) => changes.borrow_and_update().expect("new checkpoint"),
            None => {
                if changes.changed().await.is_err() {
                    return;
                }
                let Some(target) = *changes.borrow_and_update() else {
                    continue;
                };
                target
            }
        };
        // Reuse a previous run's authenticated prefix only after matching it
        // against this writer. A newly observed checkpoint is cheaper to open.
        if first {
            first = false;
            if confirmed.checkpoint.is_none()
                && let Ok(Some((id, existing))) = read_snapshot(archive, name).await
                && id == owner
                && existing.revision() <= confirmed.tip.revision
                && let Some(last) = existing.last()
                && authority
                    .stored_receipt_at(existing.revision())
                    .await
                    .ok()
                    .flatten()
                    == Some(last.receipt)
            {
                let complete = last.receipt == confirmed.tip;
                history = existing;
                if complete {
                    continue;
                }
            }
        }
        if blocked == Some(confirmed.checkpoint) {
            continue;
        }
        let result: Result<Advance> = async {
            match advance(&mut history, authority, confirmed, &mut cache).await? {
                Advance::Ready
                    if !publish_from(authority, archive, owner, name, &history, &mut cache)
                        .await? =>
                {
                    Ok(Advance::TooLarge)
                }
                outcome => Ok(outcome),
            }
        }
        .await;
        match result {
            Ok(Advance::Ready) => (),
            Ok(Advance::Pending) => {
                pending = Some(confirmed);
                tokio::task::yield_now().await;
                continue;
            }
            Ok(Advance::TooLarge) => {
                blocked = Some(confirmed.checkpoint);
                history = History::default();
            }
            Err(err) => {
                authority.warn(
                    module_path!(),
                    format_args!(
                        "Cannot update archive read snapshot for {}: {err:#}",
                        authority.prefix
                    ),
                );
                pending = Some(confirmed);
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(Duration::from_secs(30));
                continue;
            }
        }
        delay = INTERVAL;
        tokio::time::sleep(INTERVAL).await;
    }
}

#[cfg(test)]
mod tests {
    use super::super::{
        CopyMode, confirm_pending_group, confirm_receipt, copy_group, copy_next, restore_archive,
    };
    use super::*;
    use object_store::memory::InMemory;
    use std::sync::Arc;

    fn database() -> Database {
        Database::new(Arc::new(InMemory::new()), "shop".into(), [19; 32]).with_paged_checkpoints()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn archive_receipts_and_snapshot_descriptors_preserve_unknown_wire_fields() -> Result<()>
    {
        let primary = database();
        let archive = database();
        let restored = database();
        let owner = Uuid::new_v4();
        let tx = primary.begin().await?;
        tx.execute("CREATE TABLE items AS SELECT 41 AS n", ())
            .await?;
        tx.execute(
            "CREATE TABLE padding AS SELECT zeroblob(262144) AS body",
            (),
        )
        .await?;
        let base = tx.commit().await?;
        let tip = primary.execute("UPDATE items SET n=42", ()).await?;
        let mut slots = Vec::new();
        for receipt in [base, tip] {
            let known = primary.record_bytes(receipt.revision).await?.unwrap();
            let mut extended = known.to_vec();
            extended.extend_from_slice(&[0x78, 0x01]); // Optional field 15 beyond this reader's schema.
            assert_eq!(
                Record::decode(&extended, receipt.revision)?.encode()?,
                known
            );
            let slot = Bytes::from(extended);
            primary
                .store
                .put(
                    &primary.canonical_record_path(receipt.revision),
                    slot.clone().into(),
                )
                .await?;
            slots.push(slot);
        }
        // Exercise retry after the grouped PUT landed but before its marker.
        let staged = copy_group(&primary, &archive, None, 0, CopyMode::PackBackup)
            .await?
            .unwrap();
        assert!(staged.is_patch());
        let confirmed = confirm_pending_group(&primary, &archive, None)
            .await?
            .unwrap();
        assert_eq!(confirmed.receipt, tip);
        assert!(archive.confirmed_snapshot_tip().await?.unwrap() == confirmed);
        let marker = super::super::receipt_path(&archive, tip.revision);
        let tag = archive.store.get(&marker).await?.bytes().await?;
        assert_eq!(tag, signature(&archive, b"through", &slots[1]));
        assert_ne!(tag, signature(&archive, b"through", &confirmed.encode()?));

        let mut history = History::default();
        history.push(primary.record(base.revision).await?.unwrap())?;
        history.push(confirmed.clone())?;
        assert!(
            publish_from(
                &primary,
                &archive,
                owner,
                None,
                &history,
                &mut SnapshotCache::default()
            )
            .await?
        );
        let envelope = archive
            .store
            .get(&archive_path(&archive).child("read-snapshot"))
            .await?
            .bytes()
            .await?;
        let raw = Snapshot::decode(envelope.slice(32..))?;
        assert_eq!(
            (raw.checkpoint, raw.tip),
            (slots[0].clone(), slots[1].clone())
        );
        assert_eq!(
            read_snapshot(&archive, None).await?.unwrap().1.revision(),
            tip.revision
        );
        restored.claim_direct_storage().await?;
        assert!(restore_archive(&restored, &archive).await?.unwrap() == confirmed);
        for receipt in [base, tip] {
            assert_eq!(
                restored.record_bytes(receipt.revision).await?,
                primary.record_bytes(receipt.revision).await?
            );
        }
        let tx = restored.begin().await?;
        let mut rows = tx.query("SELECT n FROM items", ()).await?;
        assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 42);

        // Even a validly framed group with the same known fields must fail the
        // original receipt if a single unknown metadata byte was changed.
        let mut changed = slots[1].to_vec();
        *changed.last_mut().unwrap() = 2;
        slots[1] = changed.into();
        let changed_group = crate::commit_group::encode(&archive, base.revision, &slots)?;
        archive
            .store
            .put(
                &archive.canonical_record_path(base.revision),
                changed_group.into(),
            )
            .await?;
        assert!(archive.confirmed_snapshot_tip().await.is_err());
        assert!(
            super::super::confirmed_group(&archive, base.revision, tip.revision)
                .await
                .is_err()
        );
        archive.store.delete(&marker).await?;
        assert!(
            confirm_pending_group(&primary, &archive, None)
                .await
                .is_err()
        );
        assert!(super::super::get_small(&archive, &marker).await?.is_none());
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn bundled_pages_serve_the_exact_tip_and_never_cross_a_successor() -> Result<()> {
        let local = database();
        let archive = database();
        let owner = Uuid::new_v4();
        let tx = local.begin().await?;
        tx.execute("CREATE TABLE private_catalog AS SELECT 1 AS n", ())
            .await?;
        tx.execute(
            "CREATE TABLE padding AS SELECT zeroblob(262144) AS body",
            (),
        )
        .await?;
        tx.commit().await?;
        let base = copy_next(&local, &archive, None, 0).await?.unwrap();
        confirm_receipt(&archive, &base).await?;
        let mut history = History::default();
        history.push(base.clone())?;
        let mut cache = SnapshotCache::default();
        assert!(publish_from(&local, &archive, owner, None, &history, &mut cache).await?);
        let (_, original) = read_snapshot(&archive, None).await?.unwrap();
        // Page one holds the schema. Page two is the small table's root.
        let original_pages = original.read_pages.as_ref().unwrap();
        assert!(original_pages.contains_key(&0) && original_pages.contains_key(&1));
        let tx = local.begin().await?;
        tx.execute("UPDATE private_catalog SET n=2", ()).await?;
        tx.execute("CREATE TABLE private_discounts AS SELECT 3 AS n", ())
            .await?;
        tx.commit().await?;
        let tip = copy_next(&local, &archive, Some(&base), 0).await?.unwrap();
        assert!(tip.is_patch());
        confirm_receipt(&archive, &tip).await?;
        history.push(tip.clone())?;
        assert!(publish_from(&local, &archive, owner, None, &history, &mut cache).await?);
        let (_, changed) = read_snapshot(&archive, None).await?.unwrap();
        assert_ne!(changed.read_pages.as_ref().unwrap()[&1], original_pages[&1]);

        let path = archive_path(&archive).child("read-snapshot");
        let signed = archive.store.get(&path).await?.bytes().await?;
        assert!(!signed.windows(15).any(|v| v == b"private_catalog"));
        let mut corrupt = signed.to_vec();
        *corrupt.last_mut().unwrap() ^= 1;
        archive.store.put(&path, corrupt.into()).await?;
        assert!(read_snapshot(&archive, None).await.is_err());

        // Falling back to a newer canonical suffix invalidates every packed
        // page, including pages overwritten or truncated by that suffix.
        let advanced = archive.at_confirmed_tip(&tip, original.clone()).await?;
        assert!(
            advanced
                .pinned_history
                .as_ref()
                .unwrap()
                .read_pages
                .is_none()
        );
        let mut resized = original.clone();
        let chunk = crate::patch::RANGE;
        for len in [chunk, 2 * chunk] {
            let parent = resized.last().unwrap().receipt;
            let mut record = Record {
                receipt: Receipt {
                    revision: parent.revision + 1,
                    id: Uuid::new_v4(),
                },
                payload: Payload::Checkpoint,
                ranges: None,
                sha256: [0; 32],
            };
            let mut patch = crate::patch::Patch {
                parent,
                len,
                preserved: chunk,
                indices: vec![],
                inline: None,
                hashes: Bytes::new(),
                mac: Bytes::new(),
            };
            patch.sign(&archive, &record, &[]);
            record.payload = Payload::Patch(patch);
            resized.push(record)?;
        }
        let file = archive.working_image("regrown", &resized)?;
        assert!(
            file.read_chunk(&file.file, chunk, chunk as usize)?
                .as_slice()
                .iter()
                .all(|&b| b == 0)
        );
        archive.store.delete(&base.path(&archive.prefix)).await?;
        let cold = archive.at_confirmed_tip(&base, original).await?;
        // These statements need only the encrypted schema and table roots.
        // They must still work with the checkpoint image deleted.
        let old = cold.begin_cached_read(&Default::default()).await?;
        let mut rows = old.query("SELECT n FROM private_catalog", ()).await?;
        assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 1);
        for budget in [0, 1 << 20] {
            let cold = archive
                .clone()
                .with_read_cache_bytes(budget)
                .at_confirmed_tip(&tip, changed.clone())
                .await?;
            let tx = cold.begin_cached_read(&Default::default()).await?;
            let mut rows = tx
                .query(
                    "SELECT a.n + b.n FROM private_catalog a, private_discounts b",
                    (),
                )
                .await?;
            assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 5);
        }
        Ok(())
    }

    #[test]
    fn packed_pages_reject_duplicates_oversize_partial_and_out_of_bounds_ranges() {
        const R: usize = crate::patch::RANGE as usize;
        for (indices, len) in [
            (vec![0, 0], 2 * R),
            (vec![0], R - 1),
            (vec![1], R),
            ((0..49).collect(), 49 * R),
        ] {
            assert!(pages::unpack(indices, vec![0; len].into(), R as u64).is_err());
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cold_join_reuses_the_upper_tree_and_all_small_lookup_leaves() -> Result<()> {
        use turso::core::{
            CipherMode, EncryptionContext, EncryptionKey, storage::sqlite3_ondisk::PageType,
        };

        let db = database();
        let tx = db.begin().await?;
        // These roots occur first in sqlite_schema but contain no rows.
        // They must not crowd the later post and author trees out of the snapshot.
        for i in 0..8 {
            tx.execute(
                &format!("CREATE TABLE unused_{i}(id INTEGER PRIMARY KEY)"),
                (),
            )
            .await?;
        }
        for sql in [
            "CREATE TABLE authors(id INTEGER PRIMARY KEY,name TEXT)",
            "CREATE TABLE posts(id INTEGER PRIMARY KEY,author_id INTEGER,title TEXT,body BLOB)",
            "CREATE INDEX authors_posts ON posts(author_id,id DESC)",
            "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<1024) INSERT INTO authors SELECT i,printf('author-%d',i) FROM n",
            "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<6144) INSERT INTO posts SELECT i,1+(i*37)%1024,printf('post-%d',i),CAST(printf('%0896x',i) AS BLOB) FROM n",
        ] {
            tx.execute(sql, ()).await?;
        }
        let receipt = tx.commit().await?;
        let record = db.record(receipt.revision).await?.unwrap();
        confirm_receipt(&db, &record).await?;
        let mut baseline = History::default();
        baseline.push(record.clone())?;
        assert!(publish(&db, Uuid::new_v4(), None, &baseline).await?);
        let (_, indexed) = read_snapshot(&db, None).await?.unwrap();
        let pages = indexed.read_pages.as_ref().unwrap();
        assert!(pages.range(1..=8).next().is_none());
        let crypto =
            EncryptionContext::new(CipherMode::Aes256Gcm, &EncryptionKey::new_256(db.key), 4096)?;
        let path = record.path(&db.prefix);
        let mut image = db.store.get(&path).await?.bytes().await?.to_vec();
        let mut upper = 0;
        for (&index, bytes) in pages.range(4..) {
            // Damage the checkpoint copies so SQL must use the signed pages.
            let plain = crypto.decrypt_page(bytes, index as usize + 1)?;
            if matches!(
                PageType::try_from(plain[0])?,
                PageType::IndexInterior | PageType::TableInterior
            ) {
                upper += 1;
            }
            image[index as usize * 4096 + 128] ^= 1;
        }
        assert!(upper >= 2);
        db.store.put(&path, image.into()).await?;
        for statement in [
            "SELECT title FROM posts WHERE id=3511",
            "SELECT title,name FROM posts JOIN authors ON authors.id=posts.author_id WHERE posts.id=3511",
        ] {
            let cold = db.at_confirmed_tip(&record, indexed.clone()).await?;
            let tx = cold.begin_cached_read(&Default::default()).await?;
            let mut rows = tx.query(statement, ()).await?;
            assert_eq!(rows.next().await?.unwrap().get::<String>(0)?, "post-3511");
            // Without the hints, the very same SQL needs the checkpoint range
            // containing the damaged interior node and must fail verification.
            let ordinary = db.at_confirmed_tip(&record, baseline.clone()).await?;
            let read = async {
                let tx = ordinary.begin_cached_read(&Default::default()).await?;
                let mut rows = tx.query(statement, ()).await?;
                rows.next().await?;
                Ok::<_, anyhow::Error>(())
            };
            assert!(read.await.is_err());
        }
        db.store.delete(&path).await?;
        let cold = db.at_confirmed_tip(&record, indexed).await?;
        let tx = cold.begin_cached_read(&Default::default()).await?;
        let mut rows = tx
            .query("SELECT sum(length(name)) FROM authors", ())
            .await?;
        let expected: i64 = (1..=1024)
            .map(|id| format!("author-{id}").len() as i64)
            .sum();
        assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, expected);
        // The large fact table still requires demand reads.
        assert!(
            async {
                let mut rows = tx.query("SELECT sum(length(title)) FROM posts", ()).await?;
                rows.next().await?;
                Ok::<_, crate::Error>(())
            }
            .await
            .is_err()
        );
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn read_snapshot_covers_only_a_confirmed_tip_and_preserves_range_owners() -> Result<()> {
        let source = database();
        let archive = database();
        let owner = Uuid::new_v4();
        let name = Some("tenant");
        let seed = source.begin().await?;
        seed.execute(
            "CREATE TABLE items(id INTEGER PRIMARY KEY, marker INTEGER)",
            (),
        )
        .await?;
        seed.execute(
            "CREATE TABLE padding AS SELECT zeroblob(262144) AS body",
            (),
        )
        .await?;
        let schema = seed.commit().await?;
        let mut history = History::default();
        let base = copy_next(&source, &archive, None, 0).await?.unwrap();
        assert_eq!(base.receipt, schema);
        confirm_receipt(&archive, &base).await?;
        history.push(base)?;
        assert!(publish(&archive, owner, name, &history).await?);
        let (id, snapshot) = read_snapshot(&archive, name).await?.unwrap();
        assert_eq!(id, owner);
        assert_eq!(snapshot.checkpoint_receipt(), Some(schema));

        for row in 0..8 {
            let receipt = source
                .execute("INSERT INTO items(marker) VALUES (?1)", [row])
                .await?;
            let tip = copy_next(&source, &archive, history.last(), 0)
                .await?
                .unwrap();
            assert_eq!(tip.receipt, receipt);
            history.push(tip.clone())?;
            if row == 7 {
                assert!(publish(&archive, owner, name, &history).await.is_err());
                let (_, old) = read_snapshot(&archive, name).await?.unwrap();
                assert_eq!(old.revision(), schema.revision);
            }
            confirm_receipt(&archive, &tip).await?;
        }
        assert!(history.last().unwrap().is_patch());
        assert!(publish(&archive, owner, name, &history).await?);
        let (_, indexed) = read_snapshot(&archive, name).await?.unwrap();
        assert_eq!(
            indexed.last().unwrap().receipt,
            history.last().unwrap().receipt
        );
        assert_eq!(indexed.checkpoint_receipt(), Some(schema));
        let len = history
            .checkpoint_record()
            .unwrap()
            .ranges
            .as_ref()
            .unwrap()
            .len;
        let overlay = history.overlay(&archive, len)?;
        for page in 0..overlay.len.div_ceil(crate::patch::RANGE) {
            assert_eq!(indexed.range_owner(page), history.range_owner(page));
        }
        assert!(
            read_snapshot(&archive, Some("another-tenant"))
                .await
                .is_err()
        );

        let path = archive_path(&archive).child("read-snapshot");
        let mut bytes = archive.store.get(&path).await?.bytes().await?.to_vec();
        bytes[32] ^= 1;
        archive.store.put(&path, bytes.into()).await?;
        assert!(read_snapshot(&archive, name).await.is_err());
        archive
            .store
            .put(&path, vec![0; MAX_BYTES + 1].into())
            .await?;
        assert!(read_snapshot(&archive, name).await.is_err());
        archive.store.delete(&path).await?;
        assert!(read_snapshot(&archive, name).await?.is_none());
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn read_snapshot_retries_on_a_quiet_archive_without_another_notification() -> Result<()> {
        let source = database();
        let archive = database();
        let schema = source.execute("CREATE TABLE ledger(n INTEGER)", ()).await?;
        let checkpoint = copy_next(&source, &archive, None, 0).await?.unwrap();
        let owner = Uuid::new_v4();
        let (send, changes) = watch::channel(None);
        let indexing = run(&source, &archive, owner, None, changes);
        let verify = async {
            send.send(Some(Confirmed {
                checkpoint: Some(schema),
                tip: schema,
            }))?;
            // The worker detects the missing confirmation and retries this
            // same target. No new local revision or watch update follows.
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert!(read_snapshot(&archive, None).await?.is_none());
            confirm_receipt(&archive, &checkpoint).await?;
            tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    if let Some((id, h)) = read_snapshot(&archive, None).await? {
                        assert_eq!(id, owner);
                        assert_eq!(h.last().unwrap().receipt, schema);
                        return Ok(());
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await?
        };
        tokio::select! {
            () = indexing => panic!("archive worker stopped"),
            result = verify => result,
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn read_snapshot_finishes_a_large_confirmed_target_while_writes_advance() -> Result<()> {
        use crate::{commit_group, patch::Patch};
        use object_store::throttle::{ThrottleConfig, ThrottledStore};
        let store: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let local = Database::new(store.clone(), "shop".into(), [19; 32]);
        let archive = database();
        let owner = Uuid::new_v4();
        let seed = database();
        let first = seed.execute("CREATE TABLE ledger(n INTEGER)", ()).await?;
        let base = seed.record(first.revision).await?.unwrap();
        let len = base.ranges.as_ref().unwrap().len;
        let mut previous = first;
        let busy = MAX_SCAN + 4;
        let final_revision = busy + 4;
        let mut targets = Vec::new();
        let mut slots = Vec::new();
        let mut start = 1;
        for revision in 1..=final_revision {
            let record = if revision == 1 {
                base.clone()
            } else {
                let mut record = Record {
                    receipt: Receipt {
                        revision,
                        id: Uuid::new_v4(),
                    },
                    sha256: [1; 32],
                    ranges: None,
                    payload: Payload::Checkpoint,
                };
                let mut patch = Patch {
                    parent: previous,
                    inline: None,
                    preserved: len,
                    len,
                    indices: vec![],
                    hashes: Bytes::new(),
                    mac: Bytes::new(),
                };
                patch.sign(&local, &record, &[]);
                record.payload = Payload::Patch(patch);
                record
            };
            previous = record.receipt;
            slots.push(Bytes::from(record.encode()?));
            if slots.len() == commit_group::capacity(start)
                || revision == busy
                || revision == final_revision
            {
                let group = commit_group::encode(&local, start, &slots)?;
                local
                    .store
                    .put(&local.canonical_record_path(start), group.into())
                    .await?;
                slots.clear();
                start = revision + 1;
            }
            if revision == busy || revision == final_revision {
                let slot = local.record_bytes(revision).await?.unwrap();
                super::super::confirm_slot(&archive, revision, &slot).await?;
                targets.push(Confirmed {
                    checkpoint: Some(first),
                    tip: previous,
                });
            }
        }
        let paced = Database::new(
            Arc::new(ThrottledStore::new(
                store,
                ThrottleConfig {
                    wait_get_per_call: Duration::from_millis(1),
                    ..Default::default()
                },
            )),
            "shop".into(),
            [19; 32],
        );
        let (send, receiver) = watch::channel(None);
        send.send(Some(targets[0]))?;
        let mut worker = std::pin::pin!(run(&paced, &archive, owner, None, receiver));
        // Start the first target, then advance the watermark while the worker
        // is blocked on its first journal GET and before its 512-slot yield.
        assert!(futures_util::poll!(&mut worker).is_pending());
        send.send(Some(targets[1]))?;
        let observe = async {
            for target in targets {
                loop {
                    if let Some((_, history)) = read_snapshot(&archive, None).await?
                        && history.revision() >= target.tip.revision
                    {
                        assert_eq!(history.last().unwrap().receipt, target.tip);
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }
            Ok(())
        };
        tokio::select! {
            () = worker => panic!("archive worker stopped"),
            result = tokio::time::timeout(Duration::from_secs(8), observe) => result?,
        }
    }
}
