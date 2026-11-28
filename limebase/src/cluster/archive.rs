//! The quorum is authoritative. R2 receives complete, immutable publication
//! groups in order. A receipt is archived only after its payloads and group
//! are durable. Restoring an empty quorum uses the same checks in reverse.
use std::{future::Future, sync::Arc};
use uuid::Uuid;

use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use futures_util::TryStreamExt;
use hmac::{Hmac, Mac};
use object_store::path::Path;
use sha2::Sha256;

use super::{IDLE_INTERVAL, Shared, TICK};
use crate::{Database, History, Receipt, Record, commit_group, storage::Payload};

fn signature(db: &Database, purpose: &[u8], value: &[u8]) -> Bytes {
    let mut mac = Hmac::<Sha256>::new_from_slice(&db.key).expect("32-byte database key");
    mac.update(b"limebase/quorum-archive/v1\0");
    mac.update(purpose);
    mac.update(&[0]);
    mac.update(db.prefix.as_ref().as_bytes());
    mac.update(&[0]);
    mac.update(value);
    Bytes::copy_from_slice(&mac.finalize().into_bytes())
}

async fn get_small(db: &Database, path: &Path) -> Result<Option<Bytes>> {
    match db.store.get(path).await {
        Ok(object) => {
            ensure!(
                object.meta.size <= 128,
                "oversized archive marker at {path}"
            );
            Ok(Some(object.bytes().await?))
        }
        Err(object_store::Error::NotFound { .. }) => Ok(None),
        Err(err) => Err(err.into()),
    }
}

async fn immutable(db: &Database, path: &Path, bytes: Bytes) -> Result<()> {
    if let Err(error) = db.create_immutable(path, bytes.clone()).await {
        let Ok(existing) = db.store.get(path).await else {
            return Err(error.into());
        };
        ensure!(
            existing.meta.size == bytes.len() as u64 && existing.bytes().await? == bytes,
            "conflicting immutable object at {path}"
        );
        db.confirm_local_object(path).await?;
    }
    Ok(())
}

fn archive_path(db: &Database) -> Path {
    db.prefix.child("archive")
}

fn receipt_path(db: &Database, revision: u64) -> Path {
    archive_path(db)
        .child("through")
        .child(format!("{revision:020}"))
}

async fn confirm_receipt(db: &Database, record: &Record) -> Result<()> {
    let path = receipt_path(db, record.receipt.revision);
    immutable(db, &path, signature(db, b"through", &record.encode()?)).await
}

async fn verify_receipt(db: &Database, record: &Record) -> Result<()> {
    let revision = record.receipt.revision;
    let stored = get_small(db, &receipt_path(db, revision)).await?;
    ensure!(
        stored == Some(signature(db, b"through", &record.encode()?)),
        "archive receipt mismatch at {revision}"
    );
    Ok(())
}

async fn largest_number(db: &Database, prefix: &Path) -> Result<u64> {
    let mut objects = db.store.list(Some(prefix));
    let mut max = 0;
    while let Some(meta) = objects.try_next().await? {
        let name = meta
            .location
            .filename()
            .context("missing archive object name")?;
        let revision: u64 = name.parse().context("invalid archive object name")?;
        ensure!(
            revision > 0 && name == format!("{revision:020}"),
            "invalid archive revision"
        );
        max = max.max(revision);
    }
    Ok(max)
}

async fn archive_tip(db: &Database) -> Result<Option<Record>> {
    let through = archive_path(db).child("through");
    let revision = largest_number(db, &through).await?;
    if revision == 0 {
        return Ok(None);
    }
    let record = db
        .record(revision)
        .await?
        .context("archive is missing its confirmed revision")?;
    verify_receipt(db, &record).await?;
    Ok(Some(record))
}

// Keep the source's physical group boundary. Replaying the same group after a
// lost PUT reply, failover, or interrupted restore produces identical bytes.
async fn copy_next(
    src: &Database,
    dst: &Database,
    previous: Option<&Record>,
    confirmed_through: u64,
) -> Result<Option<Record>> {
    let start = previous
        .map_or(0, |r| r.receipt.revision)
        .checked_add(1)
        .context("archive revision overflow")?;
    let Some(group) = src.physical_group(src.store.as_ref(), start).await? else {
        return Ok(None);
    };
    let mut records = Vec::with_capacity(group.slots.len());
    for revision in start..=group.end() {
        let record = Record::decode(group.member(revision)?, revision)?;
        History::check_successor(records.last().or(previous), &record)?;
        if let Payload::Patch(patch) = &record.payload {
            patch.verify(src, &record)?;
        }
        records.push(record);
    }
    // Authenticate the group before installing any immutable bytes in a new
    // authority. An interrupted archival PUT can leave a complete tail group
    // beyond the last confirmation, which still passes the ordinary checks.
    if start <= confirmed_through {
        ensure!(
            group.end() <= confirmed_through,
            "archive confirmation falls inside a group"
        );
        verify_receipt(src, records.last().context("empty archive group")?).await?;
    }
    for record in &records {
        if record.inline_payload().is_none() {
            let bytes = record.read_verified(src).await?;
            if let Some(map) = record.ranges.as_ref().filter(|m| m.blocks.is_empty()) {
                ensure!(
                    crate::patch::manifest(src, record, &bytes).as_ref() == Some(map),
                    "invalid checkpoint range map"
                );
            }
            dst.install_replica_index(record, &bytes).await?;
            immutable(dst, &record.path(&dst.prefix), bytes).await?;
        }
    }
    let bytes = match group.slots.as_slice() {
        [only] => only.clone(),
        slots => commit_group::encode(dst, start, slots)?,
    };
    immutable(dst, &dst.canonical_record_path(start), bytes).await?;
    dst.remember_publication(start, group.end());
    Ok(records.pop())
}

async fn ensure_archive(db: &Database, name: Option<&str>, create: bool) -> Result<()> {
    let path = archive_path(db).child("identity");
    let expected = signature(db, b"identity", name.unwrap_or_default().as_bytes());
    if let Some(tag) = get_small(db, &path).await? {
        ensure!(tag == expected, "archive name, key or prefix mismatch");
    } else {
        ensure!(create, "missing archive identity");
        ensure!(
            largest_number(db, &db.prefix.child("commits")).await? == 0
                && largest_number(db, &archive_path(db).child("through")).await? == 0,
            "archive identity missing for a populated database"
        );
        immutable(db, &path, expected).await?;
    }
    Ok(())
}

fn initialized(db: &Database, bytes: &[u8]) -> Result<()> {
    let split = bytes
        .len()
        .checked_sub(32)
        .context("short initialization marker")?;
    let (encoded, tag) = bytes.split_at(split);
    ensure!(
        signature(db, b"initialized", encoded).as_ref() == tag,
        "invalid quorum initialization marker"
    );
    let epoch: Option<Receipt> = serde_json::from_slice(encoded)?;
    ensure!(
        *db.restored_epoch.get_or_init(|| epoch) == epoch,
        "quorum bootstrap epoch changed"
    );
    Ok(())
}

pub(super) async fn prepare_direct(root: &Database, db: &Database) -> Result<()> {
    root.claim_direct_storage().await?;
    db.claim_direct_storage().await?;
    Ok(())
}

pub(super) async fn prepare(
    authority: &Database,
    archive: &Database,
    name: Option<&str>,
    deployment: impl Future<Output = Result<Uuid>>,
) -> Result<()> {
    let marker = authority.prefix.child("quorum-initialized");
    if let Some(marker) = get_small(authority, &marker).await? {
        return initialized(authority, &marker);
    }
    archive.claim_archive_storage(deployment.await?).await?;
    ensure_archive(archive, name, true).await?;
    let confirmed = archive_tip(archive).await?;
    let last_group = largest_number(archive, &archive.prefix.child("commits")).await?;
    let confirmed_through = confirmed.as_ref().map_or(0, |r| r.receipt.revision);
    let mut previous = None;
    while let Some(next) =
        copy_next(archive, authority, previous.as_ref(), confirmed_through).await?
    {
        previous = Some(next);
    }
    let restored = previous.as_ref().map_or(0, |r| r.receipt.revision);
    ensure!(
        restored >= last_group && restored >= confirmed_through,
        "gap in archived history after revision {restored}"
    );
    if let Some(known) = confirmed {
        ensure!(
            authority.receipt_at(known.receipt.revision).await? == Some(known.receipt),
            "restore checkpoint differs"
        );
    }
    if restored > 0 {
        // Authenticate the reconstructed database before admitting SQL.
        let tx = authority.begin().await?;
        let mut rows = tx.query("SELECT count(*) FROM sqlite_schema", ()).await?;
        ensure!(
            rows.next().await?.is_some(),
            "restored schema is unreadable"
        );
    }
    if authority
        .record(restored.checked_add(1).context("revision overflow")?)
        .await?
        .is_some()
    {
        // Another member may have finished restoration and started serving SQL.
        let winner = get_small(authority, &marker)
            .await?
            .context("unmarked quorum history extends beyond archive")?;
        return initialized(authority, &winner);
    }
    let epoch = previous.as_ref().and_then(|record| record.epoch);
    let mut bytes = serde_json::to_vec(&epoch)?;
    bytes.extend(signature(authority, b"initialized", &bytes));
    let bytes = Bytes::from(bytes);
    immutable(authority, &marker, bytes.clone()).await?;
    initialized(authority, &bytes)
}

pub(super) async fn run(state: Arc<Shared>, authority: Database, archive: Database) {
    let mut roles = state.elected.subscribe();
    loop {
        let epoch = match roles.wait_for(|role| role.writer.is_some()).await {
            Ok(role) => role.epoch,
            Err(_) => return,
        };
        let backup = async {
            let mut delay = TICK;
            loop {
                let result = publish(&state, &authority, &archive).await;
                if let Err(err) = result {
                    eprintln!("Archive paused for {}: {err:#}", authority.prefix);
                }
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(IDLE_INTERVAL);
            }
        };
        tokio::select! {
            biased;
            change = roles.wait_for(|r| r.epoch != epoch || r.writer.is_none()) => if change.is_err() { return },
            () = backup => unreachable!(),
        }
    }
}

async fn publish(state: &Shared, authority: &Database, archive: &Database) -> Result<()> {
    let quorum = state
        .control()
        .quorum
        .as_ref()
        .context("archive requires a quorum")?;
    archive
        .verify_archive_storage(quorum.archive_id().await?)
        .await?;
    ensure_archive(
        archive,
        state.name.as_ref().map(|name| name.as_str()),
        false,
    )
    .await?;
    let mut tip = archive_tip(archive).await?;
    if let Some(ref record) = tip {
        ensure!(
            authority.record(record.receipt.revision).await?.as_ref() == Some(record),
            "archive diverges from quorum history"
        );
    }
    state.archived.send_replace(tip.as_ref().map(|r| r.receipt));
    let mut changes = authority.subscribe_publications();
    loop {
        changes.borrow_and_update();
        let Some(next) = copy_next(authority, archive, tip.as_ref(), 0).await? else {
            // Writes through another handle or a cancelled notification can
            // still advance the authoritative store.
            let _ = tokio::time::timeout(IDLE_INTERVAL, changes.changed()).await;
            continue;
        };
        let receipt = next.receipt;
        confirm_receipt(archive, &next).await?;
        state.archived.send_replace(Some(receipt));
        tip = Some(next);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::{
        ObjectStore,
        memory::InMemory,
        throttle::{ThrottleConfig, ThrottledStore},
    };

    async fn prepare(authority: &Database, archive: &Database) -> Result<()> {
        super::prepare(
            authority,
            archive,
            None,
            std::future::ready(Ok(Uuid::from_u128(17))),
        )
        .await
    }

    fn database(store: Arc<dyn ObjectStore>) -> Database {
        Database::new(store, "shop".into(), [19; 32]).with_paged_checkpoints()
    }

    #[tokio::test]
    async fn archive_is_exclusive_to_its_named_database_and_cluster() -> Result<()> {
        let archive = database(Arc::new(InMemory::new()));
        let claim = |name, id| {
            let archive = archive.clone();
            async move {
                let primary = database(Arc::new(InMemory::new()));
                super::prepare(&primary, &archive, Some(name), std::future::ready(Ok(id))).await
            }
        };
        let cluster = Uuid::new_v4();
        claim("orders", cluster).await?;
        assert!(claim("reports", cluster).await.is_err());
        assert!(claim("orders", Uuid::new_v4()).await.is_err());
        claim("orders", cluster).await?;
        let direct = database(Arc::new(InMemory::new()));
        direct.execute("CREATE TABLE accounts(id)", ()).await?;
        assert!(
            super::prepare(
                &database(Arc::new(InMemory::new())),
                &direct,
                Some("orders"),
                std::future::ready(Ok(cluster))
            )
            .await
            .is_err()
        );
        Ok(())
    }

    #[tokio::test]
    async fn initialized_quorum_can_resume_without_contacting_the_archive() -> Result<()> {
        let db = database(Arc::new(InMemory::new()));
        let bucket = Arc::new(ThrottledStore::new(
            InMemory::new(),
            ThrottleConfig::default(),
        ));
        let archive = database(bucket.clone());
        prepare(&db, &archive).await?;
        bucket.config_mut(|cfg| cfg.wait_get_per_call = std::time::Duration::from_secs(60));
        tokio::time::timeout(
            std::time::Duration::from_millis(200),
            prepare(&db, &archive),
        )
        .await??;
        let empty = database(Arc::new(InMemory::new()));
        assert!(
            tokio::time::timeout(
                std::time::Duration::from_millis(50),
                prepare(&empty, &archive)
            )
            .await
            .is_err()
        );
        assert!(
            get_small(&empty, &empty.prefix.child("quorum-initialized"))
                .await?
                .is_none()
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_new_quorum_can_elect_a_writer_after_losing_all_voter_disks() -> Result<()> {
        let archive = database(Arc::new(InMemory::new()));
        let before = database(Arc::new(InMemory::new()));
        prepare(&before, &archive).await?;
        async fn elect(db: &Database) -> Result<crate::ClusterLeadership> {
            let mut election = crate::ClusterElection::new(
                db,
                "deployment".into(),
                "http://writer.test".into(),
                std::time::Duration::from_secs(6),
            )?;
            Ok(election.tick(true).await?.leadership.unwrap())
        }
        let old = elect(&before).await?;
        let (writer, _) = old.adopt(&before).await?;
        let last = writer
            .execute("CREATE TABLE payments AS SELECT 42 AS id", ())
            .await?;
        let mut previous = None;
        while let Some(next) = copy_next(&before, &archive, previous.as_ref(), 0).await? {
            previous = Some(next);
        }
        assert_eq!(previous.unwrap().receipt, last);
        let restored = database(Arc::new(InMemory::new()));
        prepare(&restored, &archive).await?;
        let new = elect(&restored).await?;
        assert_eq!(new.epoch().revision, old.epoch().revision);
        assert_ne!(new.epoch(), old.epoch());
        let (writer, _) = new.adopt(&restored).await?;
        writer
            .execute("INSERT INTO payments VALUES (43)", ())
            .await?;
        let tx = writer.begin().await?;
        let mut rows = tx.query("SELECT sum(id) FROM payments", ()).await?;
        assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 85);
        Ok(())
    }

    #[tokio::test]
    async fn interrupted_restore_replays_groups_on_both_sides_of_a_lookup_window() -> Result<()> {
        let source = database(Arc::new(InMemory::new()));
        let archive = database(Arc::new(InMemory::new()));
        prepare(&source, &archive).await?;
        let mut receipts = vec![
            source
                .execute("CREATE TABLE ledger(id INTEGER)", ())
                .await?,
        ];
        for id in 1..19 {
            receipts.push(
                source
                    .execute("INSERT INTO ledger VALUES (?1)", [id])
                    .await?,
            );
        }
        // Use actual SQL records arranged in the largest legal first group
        // and a partial next window. Different groups must keep their keys.
        for window in receipts.chunks(commit_group::WINDOW as usize) {
            let start = window[0].revision;
            let mut slots = Vec::new();
            for receipt in window {
                let path = source.canonical_record_path(receipt.revision);
                slots.push(source.store.get(&path).await?.bytes().await?);
                source.store.delete(&path).await?;
            }
            let group = commit_group::encode(&source, start, &slots)?;
            immutable(&source, &source.canonical_record_path(start), group).await?;
        }
        let mut previous = None;
        while let Some(next) = copy_next(&source, &archive, previous.as_ref(), 0).await? {
            confirm_receipt(&archive, &next).await?;
            previous = Some(next);
        }
        let restored = database(Arc::new(InMemory::new()));
        // A crash committed one restored group but missed its initialization marker.
        assert_eq!(
            copy_next(&archive, &restored, None, 0)
                .await?
                .unwrap()
                .receipt,
            receipts[15]
        );
        prepare(&restored, &archive).await?;
        for start in [1, 17] {
            let key = source.canonical_record_path(start);
            assert_eq!(
                source.store.get(&key).await?.bytes().await?,
                restored.store.get(&key).await?.bytes().await?
            );
        }
        for receipt in receipts {
            assert_eq!(restored.receipt_at(receipt.revision).await?, Some(receipt));
        }
        let tx = restored.begin().await?;
        let mut rows = tx.query("SELECT count(*), sum(id) FROM ledger", ()).await?;
        let row = rows.next().await?.unwrap();
        assert_eq!((row.get::<i64>(0)?, row.get::<i64>(1)?), (18, 171));
        Ok(())
    }

    #[tokio::test]
    async fn repairing_a_confirmed_group_restores_on_the_same_quorum() -> Result<()> {
        let archive = database(Arc::new(InMemory::new()));
        let source = database(Arc::new(InMemory::new()));
        prepare(&source, &archive).await?;
        source
            .execute("CREATE TABLE ledger AS SELECT 42 AS amount", ())
            .await?;
        let first = copy_next(&source, &archive, None, 0).await?.unwrap();
        confirm_receipt(&archive, &first).await?;
        source.execute("INSERT INTO ledger VALUES (1)", ()).await?;
        let next = copy_next(&source, &archive, Some(&first), 0)
            .await?
            .unwrap();
        confirm_receipt(&archive, &next).await?;

        // Swap a confirmed slot AND its external ciphertext for a complete,
        // valid checkpoint from a different history with the same key/prefix.
        let fork = database(Arc::new(InMemory::new()));
        fork.execute("CREATE TABLE other AS SELECT 99 AS amount", ())
            .await?;
        let other = fork.record(1).await?.unwrap();
        let path = other.path(&archive.prefix);
        let slot = archive.canonical_record_path(1);
        archive
            .store
            .put(&path, other.read_verified(&fork).await?.into())
            .await?;
        archive.store.put(&slot, other.encode()?.into()).await?;
        let restored = database(Arc::new(InMemory::new()));
        assert!(prepare(&restored, &archive).await.is_err());
        assert!(restored.record(1).await?.is_none());
        assert!(matches!(
            restored.store.head(&path).await,
            Err(object_store::Error::NotFound { .. })
        ));
        archive.store.put(&slot, first.encode()?.into()).await?;
        prepare(&restored, &archive).await?;
        assert_eq!(
            restored.receipt_at(next.receipt.revision).await?,
            Some(next.receipt)
        );
        let tx = restored.begin().await?;
        let mut rows = tx.query("SELECT sum(amount) FROM ledger", ()).await?;
        assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 43);
        Ok(())
    }

    #[tokio::test]
    async fn archive_recovers_its_complete_prefix_and_rejects_divergence_or_holes() -> Result<()> {
        let source = database(Arc::new(InMemory::new()));
        let disk = tempfile::tempdir()?;
        let archive = Database::new_local(
            Arc::new(object_store::local::LocalFileSystem::new_with_prefix(
                disk.path(),
            )?),
            source.prefix.clone(),
            source.key,
        );
        prepare(&source, &archive).await?;
        source
            .execute("CREATE TABLE orders(id INTEGER PRIMARY KEY, body BLOB)", ())
            .await?;
        let first = copy_next(&source, &archive, None, 0).await?.unwrap();
        confirm_receipt(&archive, &first).await?;
        let newest = source
            .execute("INSERT INTO orders VALUES (17, randomblob(180000))", ())
            .await?;
        let next = copy_next(&source, &archive, Some(&first), 0)
            .await?
            .unwrap();
        assert_eq!(next.receipt, newest);
        // A crash after the slot but before the receipt marker retries the same transfer.
        assert_eq!(
            copy_next(&source, &archive, Some(&first), 0)
                .await?
                .unwrap()
                .receipt,
            next.receipt
        );
        confirm_receipt(&archive, &next).await?;
        let restored = database(Arc::new(InMemory::new()));
        prepare(&restored, &archive).await?;
        assert_eq!(restored.receipt_at(newest.revision).await?, Some(newest));
        let tx = restored.begin().await?;
        let mut rows = tx
            .query("SELECT length(body) FROM orders WHERE id=17", ())
            .await?;
        assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 180000);

        let wrong = database(Arc::new(InMemory::new()));
        wrong
            .execute("CREATE TABLE elsewhere(id INTEGER)", ())
            .await?;
        assert!(prepare(&wrong, &archive).await.is_err());
        assert!(
            get_small(&wrong, &wrong.prefix.child("quorum-initialized"))
                .await?
                .is_none()
        );

        let corrupt = database(Arc::new(InMemory::new()));
        ensure_archive(&corrupt, None, true).await?;
        copy_next(&source, &corrupt, None, 0).await?;
        copy_next(&source, &corrupt, Some(&first), 0).await?;
        confirm_receipt(&corrupt, &next).await?;
        // A later valid watermark cannot conceal a missing confirmation inside
        // the archived chain, even when all of the commit objects are present.
        let empty = database(Arc::new(InMemory::new()));
        assert!(prepare(&empty, &corrupt).await.is_err());
        confirm_receipt(&corrupt, &first).await?;
        corrupt
            .store
            .delete(&corrupt.canonical_record_path(first.receipt.revision))
            .await?;
        let empty = database(Arc::new(InMemory::new()));
        assert!(prepare(&empty, &corrupt).await.is_err());
        assert!(
            get_small(&empty, &empty.prefix.child("quorum-initialized"))
                .await?
                .is_none()
        );
        Ok(())
    }
}
