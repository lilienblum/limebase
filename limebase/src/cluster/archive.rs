//! Archive identity, backup requests, and native confirmation progress.
use super::*;
use crate::archive_reader::{get_small, signature};
use crate::native_archive::NativeArchive;
use bytes::Bytes;
use object_store::{ObjectStoreExt, path::Path};

mod backup;
pub use backup::BackupResult;
pub(super) use backup::{BackupHandle, backup_channel};
mod fixed;
pub(super) use fixed::{
    WriterArchiveChanged, bind_stream, fixed_archive_id, fixed_identity, verify_stream_proof,
    writer_proof,
};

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

pub(super) async fn verified_tip(archive: &Database) -> Result<(Uuid, Option<Receipt>)> {
    let owner = archive
        .read_owner()
        .await?
        .context("missing archive owner")?;
    ensure!(
        owner.get_version_num() == 4,
        "expected native archive owner"
    );
    let tip = NativeArchive::new(archive, owner)
        .tip()
        .await?
        .context("no confirmed native checkpoint")?;
    Ok((owner, tip.receipt()))
}

pub(super) async fn run_fixed(state: Arc<Shared>, db: Database, requests: backup::BackupRequests) {
    let (notify, mut pending) = watch::channel(());
    let cleanup = async {
        while pending.changed().await.is_ok() {
            while let Err(err) = db.prune_scheduled_backups(&state.archive).await {
                db.warn(
                    module_path!(),
                    format_args!("Scheduled archive pruning failed: {err:#}"),
                );
                // An idle writer has no checkpoint timer to retry interrupted cleanup.
                tokio::time::sleep(IDLE_INTERVAL).await;
                pending.borrow_and_update();
            }
        }
    };
    // A slow restore must not stop log streaming. Coalesce multiple due
    // cleanups into one pass. Both futures die with the writer worker.
    let publish = async {
        if state.name.as_ref().is_some_and(DatabaseName::is_kv) {
            checkpoint_backups(&state, &db, requests, notify).await;
        } else {
            stream_backups(&state, &db, requests, notify).await;
        }
    };
    tokio::select! {
        () = publish => (),
        () = cleanup => (),
    }
}

// KV pays for one checkpoint per dirty interval. Live peer replication
// subscribes independently. Even failed uploads must never produce log tails.
async fn checkpoint_backups(
    state: &Shared,
    db: &Database,
    mut requests: backup::BackupRequests,
    cleanup: watch::Sender<()>,
) {
    let schedule = state.control.schedule.unwrap_or(BackupSchedule {
        interval: Duration::from_secs(3600),
        prune: false,
    });
    let mut changes = db.subscribe_publications();
    let primary = db.native_primary.as_ref().expect("fixed native writer");
    let mut previous_checkpoint = 0;
    loop {
        // Reconcile once on startup, even if no client returns after a crash.
        requests.requested.borrow_and_update();
        let covered = match db.backup_full_if_changed(&state.archive).await {
            Ok(receipt) => receipt.map_or(0, |r| r.revision),
            Err(err) => {
                requests.failed(&err);
                db.warn(
                    module_path!(),
                    format_args!("KV checkpoint failed: {err:#}"),
                );
                tokio::select! {
                    _ = tokio::time::sleep(schedule.interval.min(IDLE_INTERVAL)) => (),
                    result = requests.requested.changed() => if result.is_err() { return; },
                }
                continue;
            }
        };
        requests.confirm(state, covered);
        if schedule.prune {
            let checkpoint = state
                .archive
                .publications
                .native_archive_checkpoint
                .load(std::sync::atomic::Ordering::Relaxed);
            if checkpoint > previous_checkpoint {
                previous_checkpoint = checkpoint;
                cleanup.send_replace(());
            }
        }
        loop {
            // Subscribe before checking the revision. A write during upload
            // counts towards the next interval. Pruning alone never starts it.
            changes.borrow_and_update();
            if primary
                .last_application_write()
                .await
                .is_some_and(|r| r > covered)
            {
                tokio::select! {
                    _ = tokio::time::sleep(schedule.interval) => (),
                    result = requests.requested.changed() => if result.is_err() { return; },
                }
                break;
            }
            tokio::select! {
                result = changes.changed() => if result.is_err() { return; },
                result = requests.requested.changed() => {
                    if result.is_err() { return; }
                    break;
                }
            }
        }
    }
}

async fn stream_backups(
    state: &Shared,
    db: &Database,
    mut requests: backup::BackupRequests,
    cleanup: watch::Sender<()>,
) {
    let mut changes = db.subscribe_publications();
    let primary = db.native_primary.as_ref().expect("fixed native writer");
    let schedule = state.control.schedule;
    let mut covered = 0;
    let mut next = None;
    let mut startup = schedule;
    let mut batch = false;
    let mut previous_checkpoint = 0;
    loop {
        changes.borrow_and_update();
        // Arm once on the first application write. Further writes must not
        // postpone the deadline, and receipt pruning must never rearm it.
        if let Some(schedule) = schedule
            && next.is_none()
            && primary
                .last_application_write()
                .await
                .is_some_and(|r| r > covered)
        {
            next = Some(tokio::time::Instant::now() + schedule.interval);
        }
        if batch {
            // Coalesce commits, but never delay a scheduled or explicit backup.
            batch = false;
            let end = tokio::time::Instant::now() + TICK;
            tokio::select! {
                _ = tokio::time::sleep_until(next.unwrap_or(end).min(end)) => (),
                result = requests.requested.changed() => if result.is_err() { return; },
            }
        }
        requests.requested.borrow_and_update();
        let due = schedule.filter(|_| next.is_some_and(|at| tokio::time::Instant::now() >= at));
        let result = if let Some(schedule) = due {
            match db.scheduled_checkpoint(&state.archive).await {
                Ok(receipt) => {
                    // A write racing the upload can already be waiting on
                    // changes. Only credit the confirmed checkpoint.
                    covered = receipt.map_or(0, |r| r.revision);
                    next = None;
                    Ok(receipt)
                }
                Err(err) => {
                    // Retry a missed full promptly, even on a daily schedule.
                    next = Some(tokio::time::Instant::now() + schedule.interval.min(IDLE_INTERVAL));
                    // A busy checkpoint must not prevent publishing an ordinary tail.
                    db.warn(
                        module_path!(),
                        format_args!("Scheduled checkpoint failed: {err:#}"),
                    );
                    db.backup(&state.archive).await
                }
            }
        } else if let Some(schedule) = startup.filter(|_| next.is_none()) {
            db.resume_scheduled_stream(&state.archive)
                .await
                .map(|(receipt, pending)| {
                    if pending {
                        next = Some(tokio::time::Instant::now() + schedule.interval);
                    }
                    receipt
                })
        } else {
            db.backup(&state.archive).await
        };
        match result {
            Ok(receipt) => {
                startup = None;
                requests.confirm(state, receipt.map_or(0, |r| r.revision));
                if schedule.is_some_and(|s| s.prune) {
                    // Replay limits can rotate a generation before the timer.
                    let checkpoint = state
                        .archive
                        .publications
                        .native_archive_checkpoint
                        .load(std::sync::atomic::Ordering::Relaxed);
                    if due.is_some() || checkpoint > previous_checkpoint {
                        previous_checkpoint = checkpoint;
                        cleanup.send_replace(());
                    }
                }
            }
            Err(err) => {
                requests.failed(&err);
                db.warn(
                    module_path!(),
                    format_args!("Native archive backup: {err:#}"),
                );
                tokio::select! {
                    _ = tokio::time::sleep(IDLE_INTERVAL) => (),
                    result = requests.requested.changed() => if result.is_err() {return;},
                }
                continue;
            }
        }
        tokio::select! {
            _ = tokio::time::sleep_until(next.unwrap_or_else(tokio::time::Instant::now)), if next.is_some() => (),
            result = requests.requested.changed() => if result.is_err() { return; },
            result = changes.changed() => {
                if result.is_err() {return;}
                batch = true;
            },
        }
    }
}
