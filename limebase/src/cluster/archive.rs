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

pub(super) async fn run_fixed(
    state: Arc<Shared>,
    db: Database,
    mut requests: backup::BackupRequests,
) {
    let mut changes = db.subscribe_publications();
    loop {
        requests.requested.borrow_and_update();
        changes.borrow_and_update();
        match db.backup_native(&state.archive).await {
            Ok(receipt) => requests.confirm(&state, receipt.map_or(0, |r| r.revision)),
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
            result = requests.requested.changed() => if result.is_err() { return; },
            result = changes.changed() => {
                if result.is_err() {return;}
                // Batch bursts while keeping an explicit backup request responsive.
                tokio::select! {
                    _ = tokio::time::sleep(TICK) => (),
                    result = requests.requested.changed() => if result.is_err() {return;},
                }
            },
        }
    }
}
