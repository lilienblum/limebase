//! R2 receives immutable publication groups in order from the authoritative
//! writer disk. Restore verifies the same records and confirmed receipts.
use std::{sync::Arc, time::Instant};
use uuid::Uuid;

use crate::archive_reader::{
    archive_path, archive_tip, get_small, largest_after, receipt_path, signature, verify_receipt,
};
use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use object_store::path::Path;

use super::{IDLE_INTERVAL, Shared, TICK};
use crate::{Database, History, Receipt, Record, commit_group, storage::Payload};

mod backup;
use backup::BackupRequests;
pub use backup::BackupResult;
pub(super) use backup::{BackupHandle, backup_channel};
mod fixed;
pub(in crate::cluster) mod prefetch;
mod read_snapshot;
#[cfg(feature = "http")]
pub(super) use fixed::fixed_identity;
pub(super) use fixed::{
    WriterArchiveChanged, bind_backup, bind_read_disk, bind_stream, fixed_archive_id,
    prepare_fixed_writer, prepare_transferred_writer, read_binding, restore_fenced_writer,
    verified_read_snapshot, verified_read_tip, verify_stream_proof, writer_proof,
};
pub(super) use read_snapshot::read_snapshot;

pub(super) async fn immutable(db: &Database, path: &Path, bytes: Bytes) -> Result<()> {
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

async fn confirm_slot(db: &Database, revision: u64, slot: &[u8]) -> Result<()> {
    // Decoding and re-encoding protobuf can discard optional fields or
    // reorder a valid wire representation. Sign the installed bytes.
    immutable(
        db,
        &receipt_path(db, revision),
        signature(db, b"through", slot),
    )
    .await
}

#[cfg(test)]
async fn confirm_receipt(db: &Database, record: &Record) -> Result<()> {
    let revision = record.receipt.revision;
    let slot = db
        .record_bytes(revision)
        .await?
        .context("missing fixture slot")?;
    ensure!(
        Record::decode(&slot, revision)? == *record,
        "fixture slot mismatch"
    );
    confirm_slot(db, revision, &slot).await
}

pub(super) async fn verify_local_journal(db: &Database) -> Result<()> {
    if db.journal_may_have_gap().await? {
        // Only real sealed frames appear in this listing. Check their logical
        // prefix without checkpoint hints, independent of physical group sizes.
        let last = largest_after(db, &db.prefix.child("commits"), 0).await?;
        let mut history = History::default();
        db.scan_through(&mut history, last).await?;
        ensure!(
            history.revision() == last,
            "gap in retained journal after revision {} before durable revision {last}",
            history.revision()
        );
    }
    Ok(())
}

/// Verify a whole physical group before exposing any of its logical records
/// to a replica. A valid latest receipt cannot hide a missing earlier marker.
pub(super) async fn confirmed_group(
    db: &Database,
    revision: u64,
    through: u64,
) -> Result<commit_group::Group> {
    let group = db
        .canonical_group(db.store.as_ref(), revision)
        .await?
        .context("missing confirmed archive group")?;
    verify_group(db, group, through, None).await
}

async fn verify_group(
    db: &Database,
    group: commit_group::Group,
    through: u64,
    end_receipt: Option<Result<Bytes>>,
) -> Result<commit_group::Group> {
    let end = group.end();
    ensure!(end <= through, "group exceeds confirmed archive watermark");
    let slot = group.member(end)?;
    if let Some(stored) = end_receipt {
        crate::archive_reader::check_receipt(db, end, slot, Some(stored?))?;
    } else {
        verify_receipt(db, end, slot).await?;
    }
    Record::decode(slot, end)?;
    Ok(group)
}

const HINT_INTERVAL: u64 = 256;

async fn write_hint(db: &Database, revision: u64) -> Result<()> {
    let mut bytes = revision.to_be_bytes().to_vec();
    bytes.extend(signature(db, b"tip", &bytes));
    db.store
        .put(&archive_path(db).child("tip"), bytes.into())
        .await?;
    Ok(())
}

async fn advance_hint(db: &Database, previous: u64, revision: u64) {
    if (previous == 0 || previous / HINT_INTERVAL != revision / HINT_INTERVAL)
        && let Err(err) = write_hint(db, revision).await
    {
        db.warn(
            module_path!(),
            format_args!("Cannot update archive hint for {}: {err:#}", db.prefix),
        );
    }
}

// Keep the source's physical group boundary. Replaying the same group after a
// lost PUT reply, failover, or interrupted restore produces identical bytes.
pub(super) async fn copy_next(
    src: &Database,
    dst: &Database,
    previous: Option<&Record>,
    confirmed_through: u64,
) -> Result<Option<Record>> {
    copy_group(src, dst, previous, confirmed_through, CopyMode::Exact).await
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum CopyMode {
    Exact,
    Reconcile,
    PackBackup,
}

async fn copy_group(
    src: &Database,
    dst: &Database,
    previous: Option<&Record>,
    confirmed_through: u64,
    mode: CopyMode,
) -> Result<Option<Record>> {
    let start = previous
        .map_or(0, |r| r.receipt.revision)
        .checked_add(1)
        .context("archive revision overflow")?;
    let Some(group) = next_group(src, start, mode).await? else {
        return Ok(None);
    };
    Ok(
        install_group(src, dst, previous, start, &group, confirmed_through, mode)
            .await?
            .pop(),
    )
}

async fn next_group(
    src: &Database,
    start: u64,
    mode: CopyMode,
) -> Result<Option<commit_group::Group>> {
    let Some(mut group) = src.canonical_group(src.store.as_ref(), start).await? else {
        return Ok(None);
    };
    if mode == CopyMode::PackBackup {
        // The local journal can produce many small groups while a single bucket
        // PUT is in flight. Pack already present slots up to the format boundary.
        // A sparse workload publishes immediately, without a batching timer.
        while group.slots.len() < commit_group::capacity(group.start) {
            let next = group
                .end()
                .checked_add(1)
                .context("archive revision overflow")?;
            let Some(successor) = src.physical_group(src.store.as_ref(), next).await? else {
                break;
            };
            group.slots.extend(successor.slots);
        }
    }
    Ok(Some(group))
}

async fn install_group(
    src: &Database,
    dst: &Database,
    previous: Option<&Record>,
    start: u64,
    group: &commit_group::Group,
    confirmed_through: u64,
    mode: CopyMode,
) -> Result<Vec<Record>> {
    let mut records = Vec::with_capacity(group.slots.len());
    for revision in start..=group.end() {
        let record = Record::decode(group.member(revision)?, revision)?;
        History::check_successor(records.last().or(previous), &record)?;
        if revision == start
            && mode == CopyMode::Reconcile
            && record.is_checkpoint()
            && let Some(parent) = previous
        {
            src.verify_checkpoint_predecessor(group, parent.receipt)
                .await?;
        }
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
        verify_receipt(src, group.end(), group.member(group.end())?).await?;
    }
    for record in &records {
        if record.inline_payload().is_none() {
            if mode == CopyMode::Reconcile && dst.restore_archive_image(src, record).await? {
                continue;
            }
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
    let mut missing = start;
    if mode == CopyMode::Reconcile {
        // Replicas may have stored each revision separately even when the
        // writer archived them in a single group. Compare logical records.
        for record in &records {
            let revision = record.receipt.revision;
            match dst.record_bytes(revision).await? {
                Some(existing) => {
                    ensure!(
                        existing == *group.member(revision)?,
                        "recovered writer differs from archive at revision {revision}"
                    );
                    missing = revision
                        .checked_add(1)
                        .context("archive revision overflow")?;
                }
                None => break,
            }
        }
        for revision in missing.saturating_add(1)..=group.end() {
            ensure!(
                dst.record(revision).await?.is_none(),
                "gap in recovered writer at {missing}"
            );
        }
    }
    if missing <= group.end() {
        let slots = &group.slots[(missing - group.start) as usize..];
        let bytes = match slots {
            [only] => only.clone(),
            slots => commit_group::encode(dst, missing, slots)?,
        };
        immutable(dst, &dst.canonical_record_path(missing), bytes).await?;
        dst.remember_publication(missing, group.end());
    }
    Ok(records)
}

async fn ensure_archive(db: &Database, name: Option<&str>, create: bool) -> Result<()> {
    let path = archive_path(db).child("identity");
    let expected = signature(db, b"identity", name.unwrap_or_default().as_bytes());
    if let Some(tag) = get_small(db, &path).await? {
        ensure!(tag == expected, "archive name, key or prefix mismatch");
    } else {
        ensure!(create, "missing archive identity");
        ensure!(
            largest_after(db, &db.prefix.child("commits"), 0).await? == 0
                && largest_after(db, &archive_path(db).child("through"), 0).await? == 0,
            "archive identity missing for a populated database"
        );
        immutable(db, &path, expected).await?;
    }
    Ok(())
}

async fn restore_archive(authority: &Database, archive: &Database) -> Result<Option<Record>> {
    let (confirmed, _) = archive_tip(archive).await?;
    let confirmed_through = confirmed.as_ref().map_or(0, |r| r.receipt.revision);
    let last_group =
        largest_after(archive, &archive.prefix.child("commits"), confirmed_through).await?;
    let mut previous = prefetch::restore(authority, archive, confirmed_through).await?;
    while let Some(next) = copy_group(
        archive,
        authority,
        previous.as_ref(),
        confirmed_through,
        CopyMode::Reconcile,
    )
    .await?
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
    {
        // A stopped replica can have a newer tail than R2. Verify it from
        // the beginning of that suffix rather than trusting its tip or index.
        let last_local = largest_after(authority, &authority.prefix.child("commits"), 0).await?;
        let mut revision = restored;
        while let Some(next) = authority
            .record(revision.checked_add(1).context("revision overflow")?)
            .await?
        {
            History::check_successor(previous.as_ref(), &next)?;
            if let Payload::Patch(patch) = &next.payload {
                patch.verify(authority, &next)?;
            }
            next.read_verified(authority).await?;
            revision = next.receipt.revision;
            previous = Some(next);
        }
        ensure!(
            revision >= last_local,
            "gap in recovered writer after revision {revision}"
        );
    }
    if previous.is_some() {
        // Authenticate the reconstructed database before admitting SQL.
        let tx = authority.begin().await?;
        let mut rows = tx.query("SELECT count(*) FROM sqlite_schema", ()).await?;
        ensure!(
            rows.next().await?.is_some(),
            "restored schema is unreadable"
        );
    }
    Ok(previous)
}

// Commit records have no wall-clock timestamp. A verified local position R
// observed at t proves all revisions through R existed by t. Keep that bound
// until the archive has covered R. Coalesced notifications and a restart can
// underestimate age, but never count an attempted or unobserved write.
#[derive(Default)]
pub(super) struct Progress {
    confirmed: Option<u64>,
    applied: Option<(u64, Instant)>,
    pending: Option<(u64, Instant)>,
}

impl Progress {
    pub(super) fn applied(&mut self, revision: u64) {
        if self.applied.is_none_or(|(prior, _)| revision > prior) {
            self.applied = Some((revision, Instant::now()));
            self.observe();
        }
    }

    fn observe(&mut self) {
        let (Some(confirmed), Some((applied, seen))) = (self.confirmed, self.applied) else {
            return;
        };
        if self.pending.is_none_or(|(rev, _)| rev <= confirmed) {
            self.pending = (applied > confirmed).then_some((applied, seen));
        }
    }

    fn confirm(&mut self, revision: u64) {
        self.confirmed = Some(revision);
        self.observe();
    }

    pub(super) fn status(&self, now: Instant) -> (Option<u64>, Option<u64>) {
        let age = self.confirmed.zip(self.applied).map(|_| {
            self.pending.map_or(0, |(_, t)| {
                u64::try_from(now.saturating_duration_since(t).as_millis()).unwrap_or(u64::MAX)
            })
        });
        (self.confirmed, age)
    }
}

pub(super) async fn run_fixed(
    state: Arc<Shared>,
    authority: Database,
    archive: Database,
    verified_empty: bool,
    mut requests: BackupRequests,
) {
    if verified_empty {
        // A fresh bootstrap just inspected both full histories. Recheck the
        // remote identity and tip when there is actually something to archive.
        requests.confirm(&state, 0);
        let mut positions = state.position.subscribe();
        tokio::select! {
            result = positions.wait_for(Option::is_some) => if result.is_err() { return; },
            result = requests.requested.wait_for(|r| *r > 0) => if result.is_err() { return; },
        }
    }
    let mut delay = TICK;
    loop {
        if let Err(err) = publish(&state, &authority, &archive, &mut requests).await {
            requests.requested.borrow_and_update();
            requests.failed(&err);
            authority.warn(
                module_path!(),
                format_args!("Archive paused for {}: {err:#}", authority.prefix),
            );
        }
        tokio::select! {
            _ = tokio::time::sleep(delay) => (),
            result = requests.requested.changed() => if result.is_err() { return; },
        }
        delay = (delay * 2).min(IDLE_INTERVAL);
    }
}

async fn publish(
    state: &Shared,
    authority: &Database,
    archive: &Database,
    requests: &mut BackupRequests,
) -> Result<()> {
    let id = fixed_archive_id(authority, state.name.as_ref().map(|n| n.as_str()))
        .await?
        .context("fixed writer has no backup identity")?;
    archive.verify_archive_storage(id).await?;
    ensure_archive(
        archive,
        state.name.as_ref().map(|name| name.as_str()),
        false,
    )
    .await?;
    let (confirmed, changes) = tokio::sync::watch::channel(None);
    let name = state.name.as_ref().map(|name| name.as_str());
    tokio::select! {
        result = publish_groups(state, authority, archive, requests, &confirmed) => result,
        () = read_snapshot::run(authority, archive, id, name, changes) => Ok(()),
    }
}

async fn publish_groups(
    state: &Shared,
    authority: &Database,
    archive: &Database,
    requests: &mut BackupRequests,
    confirmed: &tokio::sync::watch::Sender<Option<read_snapshot::Confirmed>>,
) -> Result<()> {
    let (confirmed_tip, hint) = crate::archive_reader::archive_tip_with_slot(archive).await?;
    let mut checkpoint: Option<Receipt> = None;
    let mut tip = if let Some((record, confirmed_slot)) = confirmed_tip {
        let revision = record.receipt.revision;
        ensure!(
            authority.record_bytes(revision).await?.as_ref() == Some(&confirmed_slot),
            "archive diverges from writer history"
        );
        requests.confirm(state, record.receipt.revision);
        if record.is_checkpoint() {
            checkpoint = Some(record.receipt);
        }
        confirmed.send_replace(Some(read_snapshot::Confirmed {
            checkpoint,
            tip: record.receipt,
        }));
        advance_hint(archive, hint, record.receipt.revision).await;
        Some(record)
    } else {
        requests.confirm(state, 0);
        None
    };
    {
        // A crash after writing a group can leave its confirmation missing.
        // A manually recovered writer can group those same revisions differently.
        // Keep the existing object and confirm its exact verified contents.
        while let Some(next) = confirm_pending_group(authority, archive, tip.as_ref()).await? {
            requests.confirm(state, next.receipt.revision);
            if next.is_checkpoint() {
                checkpoint = Some(next.receipt);
            }
            confirmed.send_replace(Some(read_snapshot::Confirmed {
                checkpoint,
                tip: next.receipt,
            }));
            tip = Some(next);
        }
    }
    let mut positions = state.position.subscribe();
    loop {
        let archived = tip.as_ref().map_or(0, |r| r.receipt.revision);
        let local = positions.borrow_and_update().map_or(0, |r| r.revision);
        if local.max(*requests.requested.borrow_and_update()) <= archived {
            tokio::select! {
                result = positions.changed() => result?,
                result = requests.requested.changed() => result?,
            }
            continue;
        }
        let start = archived
            .checked_add(1)
            .context("archive revision overflow")?;
        let group = next_group(authority, start, CopyMode::PackBackup)
            .await?
            .context("local archive source is missing a committed revision")?;
        let mut records = install_group(
            authority,
            archive,
            tip.as_ref(),
            start,
            &group,
            0,
            CopyMode::PackBackup,
        )
        .await?;
        if let Some(base) = records.iter().rev().find(|r| r.is_checkpoint()) {
            checkpoint = Some(base.receipt);
        }
        let next = records.pop().context("empty archive group")?;
        let receipt = next.receipt;
        confirm_slot(archive, receipt.revision, group.member(receipt.revision)?).await?;
        requests.confirm(state, receipt.revision);
        confirmed.send_replace(Some(read_snapshot::Confirmed {
            checkpoint,
            tip: receipt,
        }));
        let previous = tip.as_ref().map_or(0, |r| r.receipt.revision);
        advance_hint(archive, previous, receipt.revision).await;
        tip = Some(next);
    }
}

async fn confirm_pending_group(
    authority: &Database,
    archive: &Database,
    tip: Option<&Record>,
) -> Result<Option<Record>> {
    let start = tip
        .map_or(0, |r| r.receipt.revision)
        .checked_add(1)
        .context("archive revision overflow")?;
    let Some(group) = archive
        .physical_group(archive.store.as_ref(), start)
        .await?
    else {
        return Ok(None);
    };
    let mut previous = tip.cloned();
    for revision in start..=group.end() {
        let slot = group.member(revision)?;
        let record = Record::decode(slot, revision)?;
        History::check_successor(previous.as_ref(), &record)?;
        ensure!(
            authority.record_bytes(revision).await?.as_ref() == Some(slot),
            "unconfirmed archive group differs from writer at revision {revision}"
        );
        record.read_verified(archive).await?;
        previous = Some(record);
    }
    confirm_slot(archive, group.end(), group.member(group.end())?).await?;
    Ok(previous)
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::{
        ObjectStore,
        memory::InMemory,
        throttle::{ThrottleConfig, ThrottledStore},
    };

    fn database(store: Arc<dyn ObjectStore>) -> Database {
        Database::new(store, "shop".into(), [19; 32]).with_paged_checkpoints()
    }

    #[tokio::test]
    async fn archive_replay_can_publish_inline_prefix_before_fetching_large_payload() -> Result<()>
    {
        use crate::replica::ReadReplica;

        let db = database(Arc::new(InMemory::new()));
        let first = db.execute("CREATE TABLE items(body BLOB)", ()).await?;
        let small = db.execute("INSERT INTO items VALUES (X'01')", ()).await?;
        let large = db
            .execute("INSERT INTO items VALUES (zeroblob(524288))", ())
            .await?;
        let record = db.record(large.revision).await?.unwrap();
        assert!(record.inline_payload().is_none());
        let group = commit_group::Group {
            start: small.revision,
            slots: vec![
                db.record_bytes(small.revision).await?.unwrap(),
                db.record_bytes(large.revision).await?.unwrap(),
            ],
        };
        db.store.delete(&record.path(&db.prefix)).await?;
        let local = database(Arc::new(InMemory::new()));
        let mut replica = ReadReplica::open(local.clone()).await?;
        let base = commit_group::Group {
            start: first.revision,
            slots: vec![db.record_bytes(first.revision).await?.unwrap()],
        };
        replica.apply_archive_batch(&db, &base, &local).await?;
        assert_eq!(
            replica.apply_archive_batch(&db, &group, &local).await?,
            small
        );
        assert!(
            replica
                .apply_archive_batch(&db, &group, &local)
                .await
                .is_err()
        );
        assert_eq!(replica.position(), Some(small));
        Ok(())
    }

    #[test]
    fn observed_age_follows_only_verified_unarchived_revisions() {
        let now = Instant::now();
        let later = now + std::time::Duration::from_secs(3);
        let mut progress = Progress {
            applied: Some((15, now)),
            ..Default::default()
        };
        progress.observe();
        assert_eq!(progress.status(now), (None, None));
        progress.confirm(5);
        progress.applied = Some((20, now + TICK));
        progress.confirm(12);
        assert_eq!(progress.status(later), (Some(12), Some(3000)));
        // Revisions through 15 were observed by 'now'. The best remaining
        // bound is the observation of the newer local position.
        progress.confirm(15);
        assert_eq!(progress.status(later), (Some(15), Some(2000)));
        progress.confirm(21);
        assert_eq!(progress.status(later + TICK), (Some(21), Some(0)));
    }

    #[tokio::test]
    async fn restart_lists_only_the_suffix_after_a_verified_hint() -> Result<()> {
        let store = Arc::new(ThrottledStore::new(
            InMemory::new(),
            ThrottleConfig::default(),
        ));
        let db = database(store.clone());
        let source = database(Arc::new(InMemory::new()));
        prepare_fixed_writer(&source, &db, None, "standalone").await?;
        source
            .execute("CREATE TABLE ledger(id INTEGER PRIMARY KEY)", ())
            .await?;
        let mut previous = None;
        // Fill over one S3 listing page with individually confirmed SQL commits.
        let checkpoint = 4 * HINT_INTERVAL;
        for revision in 1..=checkpoint + 2 {
            if revision > 1 {
                let tx = source.begin_concurrent().await?;
                tx.execute("INSERT INTO ledger VALUES (?1)", [revision as i64])
                    .await?;
                assert_eq!(tx.commit().await?.revision, revision);
            }
            let next = copy_next(&source, &db, previous.as_ref(), 0)
                .await?
                .unwrap();
            confirm_receipt(&db, &next).await?;
            let prior = previous.as_ref().map_or(0, |r| r.receipt.revision);
            advance_hint(&db, prior, next.receipt.revision).await;
            previous = Some(next);
        }
        let expected = previous.unwrap().receipt;
        let reopened = database(store.clone());
        store.config_mut(|cfg| cfg.wait_list_per_entry = std::time::Duration::from_millis(5));
        let (tip, after) = tokio::time::timeout(TICK, archive_tip(&reopened)).await??;
        assert_eq!(after, checkpoint);
        assert_eq!(tip.unwrap().receipt, expected);
        store.config_mut(|cfg| cfg.wait_list_per_entry = std::time::Duration::ZERO);
        let path = archive_path(&db).child("tip");
        store.delete(&path).await?;
        assert_eq!(archive_tip(&reopened).await?.0.unwrap().receipt, expected);
        // A torn, forged, or validly signed but unconfirmed hint cannot hide
        // existing commits or invent a higher watermark.
        for bad in [vec![1; 1024], vec![0; 40]] {
            store.put(&path, bad.into()).await?;
            assert_eq!(archive_tip(&reopened).await?.0.unwrap().receipt, expected);
        }
        write_hint(&db, expected.revision + 1).await?;
        assert_eq!(archive_tip(&reopened).await?.0.unwrap().receipt, expected);
        let restored = database(Arc::new(InMemory::new()));
        restore_fenced_writer(&restored, &reopened, None, "standalone", None).await?;
        assert_eq!(
            restored.receipt_at(expected.revision).await?,
            Some(expected)
        );
        let tx = restored.begin().await?;
        let mut rows = tx.query("SELECT id FROM ledger ORDER BY id", ()).await?;
        for id in 2..=expected.revision {
            assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, id as i64);
        }
        assert!(rows.next().await?.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn interrupted_restore_replays_groups_on_both_sides_of_a_lookup_window() -> Result<()> {
        let source = database(Arc::new(InMemory::new()));
        let archive = database(Arc::new(InMemory::new()));
        prepare_fixed_writer(&source, &archive, None, "standalone").await?;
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
        restored.claim_direct_storage().await?;
        assert_eq!(
            copy_next(&archive, &restored, None, 0)
                .await?
                .unwrap()
                .receipt,
            receipts[15]
        );
        restore_fenced_writer(&restored, &archive, None, "standalone", None).await?;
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
    async fn repairing_a_confirmed_group_allows_restore() -> Result<()> {
        let archive = database(Arc::new(InMemory::new()));
        let source = database(Arc::new(InMemory::new()));
        prepare_fixed_writer(&source, &archive, None, "standalone").await?;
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
        assert!(
            restore_fenced_writer(&restored, &archive, None, "standalone", None)
                .await
                .is_err()
        );
        assert!(restored.record(1).await?.is_none());
        assert!(matches!(
            restored.store.head(&path).await,
            Err(object_store::Error::NotFound { .. })
        ));
        archive.store.put(&slot, first.encode()?.into()).await?;
        restore_fenced_writer(&restored, &archive, None, "standalone", None).await?;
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
        prepare_fixed_writer(&source, &archive, None, "standalone").await?;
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
        restore_fenced_writer(&restored, &archive, None, "standalone", None).await?;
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
        assert!(
            restore_fenced_writer(&wrong, &archive, None, "standalone", None)
                .await
                .is_err()
        );
        assert!(
            get_small(&wrong, &wrong.prefix.child("fixed-initialized"))
                .await?
                .is_none()
        );

        let corrupt = database(Arc::new(InMemory::new()));
        let bootstrap = database(Arc::new(InMemory::new()));
        prepare_fixed_writer(&bootstrap, &corrupt, None, "standalone").await?;
        copy_next(&source, &corrupt, None, 0).await?;
        copy_next(&source, &corrupt, Some(&first), 0).await?;
        confirm_receipt(&corrupt, &next).await?;
        write_hint(&corrupt, next.receipt.revision).await?;
        // A later valid watermark cannot conceal a missing confirmation inside
        // the archived chain, even when all of the commit objects are present.
        let empty = database(Arc::new(InMemory::new()));
        assert!(
            restore_fenced_writer(&empty, &corrupt, None, "standalone", None)
                .await
                .is_err()
        );
        assert!(
            confirmed_group(&corrupt, first.receipt.revision, next.receipt.revision)
                .await
                .is_err()
        );
        confirm_receipt(&corrupt, &first).await?;
        assert_eq!(
            confirmed_group(&corrupt, first.receipt.revision, next.receipt.revision)
                .await?
                .end(),
            first.receipt.revision
        );
        assert!(
            confirmed_group(&corrupt, next.receipt.revision, first.receipt.revision)
                .await
                .is_err()
        );
        corrupt
            .store
            .delete(&corrupt.canonical_record_path(first.receipt.revision))
            .await?;
        let empty = database(Arc::new(InMemory::new()));
        assert!(
            restore_fenced_writer(&empty, &corrupt, None, "standalone", None)
                .await
                .is_err()
        );
        assert!(
            get_small(&empty, &empty.prefix.child("fixed-initialized"))
                .await?
                .is_none()
        );
        Ok(())
    }
}
