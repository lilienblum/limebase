//! Pack adjacent local publications into one compatible bucket publication.
//! A retry may choose a different batch size. The immutable winning batch is
//! the cursor only after all its slots match whole local groups byte-for-byte.
use std::sync::atomic::Ordering;

use crate::{
    Database, Error, History, Receipt, Record, Result,
    checkpoint_index::CheckpointIndex,
    commit_group::{self, Group},
};

struct Batch {
    group: Group,
    history: History,
    checkpoint: Option<Receipt>,
    index_due: bool,
}

impl Database {
    // Never split a local group, including when a caller requests its middle.
    async fn local_batch(&self, start: u64, target: u64) -> Result<Option<Group>> {
        let Some(mut batch) = self.physical_group(self.store.as_ref(), start).await? else {
            return Ok(None);
        };
        let limit = commit_group::capacity(start);
        while batch.slots.len() < limit && batch.end() < target {
            let Some(next) = self
                .physical_group(self.store.as_ref(), batch.end() + 1)
                .await?
            else {
                break;
            };
            batch.slots.extend(next.slots);
        }
        Ok(Some(batch))
    }

    async fn prepare_backup(
        &self,
        remote: &Database,
        history: &History,
        group: Group,
        copy_payloads: bool,
    ) -> Result<Batch> {
        let mut batch = Batch {
            history: history.clone(),
            group,
            index_due: false,
            checkpoint: None,
        };
        for revision in batch.group.start..=batch.group.end() {
            let record = Record::decode(batch.group.member(revision)?, revision)?;
            if record.epoch != self.writer_epoch || record.cluster_epoch.is_some() {
                return Err(Error::Invalid(
                    "unexpected epoch in local writer journal".into(),
                ));
            }
            if let crate::storage::Payload::Patch(patch) = &record.payload {
                patch.verify(self, &record)?;
            }
            if copy_payloads && record.inline_payload().is_none() {
                let payload = record.read_verified(self).await?;
                if remote.track_uploads {
                    remote.ensure_import_intent(&record).await?;
                }
                remote.install_replica_index(&record, &payload).await?;
                super::copy_immutable(remote, &record.path(&self.prefix), payload).await?;
            }
            if record.is_checkpoint() && record.ranges.is_some() {
                batch.checkpoint = Some(record.receipt);
            }
            batch.index_due |= Database::index_due(&record);
            batch.history.push(record)?;
            batch.history.compact(self)?;
        }
        Ok(batch)
    }

    async fn publish_backup(
        &self,
        remote: &Database,
        history: &History,
        group: Group,
    ) -> Result<Batch> {
        let start = group.start;
        let path = self.canonical_record_path(start);
        let bytes = match group.slots.as_slice() {
            [only] => only.clone(),
            slots => commit_group::encode(remote, start, slots)?,
        };
        let batch = self.prepare_backup(remote, history, group, true).await?;
        let Err(err) = remote.create_immutable(&path, bytes).await else {
            return Ok(batch);
        };
        let Some(winner) = remote.physical_group(remote.store.as_ref(), start).await? else {
            return Err(err.into());
        };
        if winner.slots == batch.group.slots {
            remote.confirm_local_object(&path).await?;
            return Ok(batch);
        }

        // A lost reply or concurrent recovery can leave a shorter OR longer
        // group here. A differently grouped prefix is compatible only if it
        // ends on a local physical group boundary and every encoded slot agrees.
        let local = self.local_batch(start, winner.end()).await?;
        if local.is_none_or(|group| group.slots != winner.slots) {
            self.local_commits
                .as_ref()
                .expect("local writer")
                .diverged
                .store(true, Ordering::Release);
            return Err(Error::Invalid(format!(
                "conflicting bucket publication at {path}"
            )));
        }
        remote.confirm_local_object(&path).await?;
        self.prepare_backup(remote, history, winner, false).await
    }

    pub(crate) async fn upload_through(&self, target: u64) -> Result<Receipt> {
        self.upload(target, false).await
    }

    pub(super) async fn upload(&self, target: u64, live_writer: bool) -> Result<Receipt> {
        let outbox = self.local_commits.as_ref().expect("local writer");
        let mut history = outbox.upload.lock().await;
        let remote = &outbox.remote;
        let mut verified_grant = false;
        while history.revision() < target {
            let start = history.revision() + 1;
            // New commits may have landed during the preceding PUT. Fill this
            // window at dispatch, but release the lock once the original target
            // is covered. Explicit receipt pushes keep their requested cutoff.
            let through = if live_writer {
                target.max(self.attempted_revision())
            } else {
                target
            };
            let Some(group) = self.local_batch(start, through).await? else {
                break;
            };
            // A running writer already holds a bounded grant from a successful
            // conditional lease renewal. The create-only slot still competes
            // with a successor's transfer. Recovery and drain verify remotely.
            let granted_locally = live_writer && self.check_local_admission().is_ok();
            if !verified_grant && !granted_locally {
                self.cluster_leadership
                    .as_ref()
                    .expect("adopted writer")
                    .verify()
                    .await?;
                verified_grant = true;
            }
            let batch = self.publish_backup(remote, &history, group).await?;
            let tip = batch.history.last().expect("uploaded group").receipt;
            remote.remember_publication(start, tip.revision);
            *history = batch.history;
            outbox.synced.send_replace(tip);
            remote
                .epoch_cache
                .lock()
                .unwrap()
                .remember(history.metadata_cursor());
            remote
                .publications
                .attempted_revision
                .fetch_max(tip.revision, Ordering::Release);
            remote.publications.changed.send_replace(());
            if let Some(checkpoint) = batch.checkpoint {
                CheckpointIndex::shared(remote).save(checkpoint).await;
            }
            if batch.index_due {
                remote.schedule_recovery_index(&history);
            }
        }
        Ok(history.last().expect("remote epoch").receipt)
    }
}
