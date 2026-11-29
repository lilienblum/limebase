//! R2 receives immutable publication groups in order from the authoritative
//! disk or quorum. Restore verifies the same records and confirmed receipts.
use std::{future::Future, sync::Arc, time::Instant};
use uuid::Uuid;

use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use futures_util::TryStreamExt;
use hmac::{Hmac, Mac};
use object_store::path::Path;
use sha2::Sha256;

use super::{IDLE_INTERVAL, Shared, TICK};
use crate::{Database, History, Receipt, Record, commit_group, storage::Payload};

mod fixed;
pub(super) use fixed::{
    WriterArchiveChanged, bind_backup, bind_stream, fixed_archive_id, prepare_fixed,
    prepare_fixed_writer, writer_proof,
};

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

async fn largest_after(db: &Database, prefix: &Path, after: u64) -> Result<u64> {
    let mut offset = (after > 0).then(|| prefix.child(format!("{after:020}")));
    let mut objects = match &offset {
        Some(key) => db.store.list_with_offset(Some(prefix), key),
        None => db.store.list(Some(prefix)),
    };
    let mut max = after;
    loop {
        let meta = match objects.try_next().await {
            Ok(Some(meta)) => meta,
            Ok(None) => return Ok(max),
            Err(err) if offset.take().is_some() => {
                // Some S3-compatible services reject StartAfter. The optional
                // hint must still allow the ordinary full-list recovery path.
                db.warn(
                    module_path!(),
                    format_args!("Cannot list archive suffix at {prefix}: {err}"),
                );
                objects = db.store.list(Some(prefix));
                continue;
            }
            Err(err) => return Err(err.into()),
        };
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
}

async fn confirmed_record(db: &Database, revision: u64) -> Result<Record> {
    let record = db
        .record(revision)
        .await?
        .context("archive is missing its confirmed revision")?;
    verify_receipt(db, &record).await?;
    Ok(record)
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

async fn read_hint(db: &Database) -> Result<Option<Record>> {
    let Some(bytes) = get_small(db, &archive_path(db).child("tip")).await? else {
        return Ok(None);
    };
    ensure!(bytes.len() == 40, "invalid archive hint length");
    let (revision, tag) = bytes.split_at(8);
    ensure!(
        signature(db, b"tip", revision).as_ref() == tag,
        "invalid archive hint tag"
    );
    let revision = u64::from_be_bytes(revision.try_into()?);
    ensure!(revision > 0, "invalid archive hint revision");
    Ok(Some(confirmed_record(db, revision).await?))
}

// The mutable hint is only a verified lower bound. A delayed PUT from an old
// writer or a crash between the marker and hint can always leave it behind.
async fn archive_tip(db: &Database) -> Result<(Option<Record>, u64)> {
    let hint = match read_hint(db).await {
        Ok(hint) => hint,
        Err(err) => {
            db.warn(
                module_path!(),
                format_args!("Ignoring archive hint for {}: {err:#}", db.prefix),
            );
            None
        }
    };
    let after = hint.as_ref().map_or(0, |r| r.receipt.revision);
    let revision = largest_after(db, &archive_path(db).child("through"), after).await?;
    if revision == after {
        Ok((hint, after))
    } else {
        Ok((Some(confirmed_record(db, revision).await?), after))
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

#[derive(PartialEq, Eq)]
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
    let mut missing = start;
    if mode == CopyMode::Reconcile {
        // Replicas may have stored each revision separately even when the
        // writer archived them in a single group. Compare logical records.
        for record in &records {
            let revision = record.receipt.revision;
            match dst.record(revision).await? {
                Some(existing) => {
                    ensure!(
                        existing == *record,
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
            largest_after(db, &db.prefix.child("commits"), 0).await? == 0
                && largest_after(db, &archive_path(db).child("through"), 0).await? == 0,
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
    let previous = restore_archive(authority, archive, false).await?;
    let restored = previous.as_ref().map_or(0, |r| r.receipt.revision);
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

async fn restore_archive(
    authority: &Database,
    archive: &Database,
    reconcile_existing: bool,
) -> Result<Option<Record>> {
    let (confirmed, _) = archive_tip(archive).await?;
    let confirmed_through = confirmed.as_ref().map_or(0, |r| r.receipt.revision);
    let last_group =
        largest_after(archive, &archive.prefix.child("commits"), confirmed_through).await?;
    let mut previous = None;
    while let Some(next) = copy_group(
        archive,
        authority,
        previous.as_ref(),
        confirmed_through,
        if reconcile_existing {
            CopyMode::Reconcile
        } else {
            CopyMode::Exact
        },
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
    if reconcile_existing {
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

pub(super) async fn run(state: Arc<Shared>, authority: Database, archive: Database) {
    let mut roles = state.elected.subscribe();
    loop {
        let epoch = match roles.wait_for(|role| role.writer.is_some()).await {
            Ok(role) => role.epoch,
            Err(_) => return,
        };
        tokio::select! {
            biased;
            change = roles.wait_for(|r| r.epoch != epoch || r.writer.is_none()) => if change.is_err() { return },
            () = run_writer(&state, &authority, &archive, false) => return,
        }
        *state.archive_progress.lock().unwrap() = Progress::default();
    }
}

pub(super) async fn run_fixed(state: Arc<Shared>, authority: Database, archive: Database) {
    run_writer(&state, &authority, &archive, true).await;
}

async fn run_writer(state: &Shared, authority: &Database, archive: &Database, fixed: bool) {
    let backup = async {
        let mut delay = TICK;
        loop {
            if let Err(err) = publish(state, authority, archive, fixed).await {
                authority.warn(
                    module_path!(),
                    format_args!("Archive paused for {}: {err:#}", authority.prefix),
                );
            }
            tokio::time::sleep(delay).await;
            delay = (delay * 2).min(IDLE_INTERVAL);
        }
    };
    let observe = async {
        let mut positions = state.position.subscribe();
        loop {
            if let Some(receipt) = *positions.borrow_and_update() {
                let mut progress = state.archive_progress.lock().unwrap();
                progress.applied = Some((receipt.revision, Instant::now()));
                progress.observe();
            }
            if positions.changed().await.is_err() {
                return;
            }
        }
    };
    tokio::select! {
        () = backup => unreachable!(),
        () = observe => (),
    }
}

async fn publish(
    state: &Shared,
    authority: &Database,
    archive: &Database,
    fixed: bool,
) -> Result<()> {
    let id = if fixed {
        fixed_archive_id(authority, state.name.as_ref().map(|n| n.as_str()))
            .await?
            .context("fixed writer has no backup identity")?
    } else {
        state
            .control()
            .quorum
            .as_ref()
            .context("archive requires a quorum")?
            .archive_id()
            .await?
    };
    archive.verify_archive_storage(id).await?;
    ensure_archive(
        archive,
        state.name.as_ref().map(|name| name.as_str()),
        false,
    )
    .await?;
    let (mut tip, hint) = archive_tip(archive).await?;
    if let Some(ref record) = tip {
        ensure!(
            authority.record(record.receipt.revision).await?.as_ref() == Some(record),
            "archive diverges from writer history"
        );
        advance_hint(archive, hint, record.receipt.revision).await;
    }
    state
        .archive_progress
        .lock()
        .unwrap()
        .confirm(tip.as_ref().map_or(0, |r| r.receipt.revision));
    if fixed {
        // A crash after writing a group can leave its confirmation missing.
        // A manually recovered writer can group those same revisions differently.
        // Keep the existing object and confirm its exact verified contents.
        while let Some(next) = pending_archive_group(authority, archive, tip.as_ref()).await? {
            confirm_receipt(archive, &next).await?;
            state
                .archive_progress
                .lock()
                .unwrap()
                .confirm(next.receipt.revision);
            tip = Some(next);
        }
    }
    let mut changes = authority.subscribe_publications();
    loop {
        changes.borrow_and_update();
        let mode = if fixed {
            CopyMode::PackBackup
        } else {
            CopyMode::Exact
        };
        let Some(next) = copy_group(authority, archive, tip.as_ref(), 0, mode).await? else {
            // Writes through another handle or a cancelled notification can
            // still advance the authoritative store.
            let _ = tokio::time::timeout(IDLE_INTERVAL, changes.changed()).await;
            continue;
        };
        let receipt = next.receipt;
        confirm_receipt(archive, &next).await?;
        state
            .archive_progress
            .lock()
            .unwrap()
            .confirm(receipt.revision);
        let previous = tip.as_ref().map_or(0, |r| r.receipt.revision);
        advance_hint(archive, previous, receipt.revision).await;
        tip = Some(next);
    }
}

async fn pending_archive_group(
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
        let record = Record::decode(group.member(revision)?, revision)?;
        History::check_successor(previous.as_ref(), &record)?;
        ensure!(
            authority.record(revision).await?.as_ref() == Some(&record),
            "unconfirmed archive group differs from writer at revision {revision}"
        );
        record.read_verified(archive).await?;
        previous = Some(record);
    }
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
        prepare(&source, &db).await?;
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
        prepare(&restored, &reopened).await?;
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
        write_hint(&corrupt, next.receipt.revision).await?;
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
