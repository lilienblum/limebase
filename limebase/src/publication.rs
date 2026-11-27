//! Preparing immutable objects and publishing the numbered commit slot.

use std::sync::atomic::Ordering;

use object_store::{ObjectStore, PutMode};
use sha2::{Digest, Sha256};

use crate::{
    ClusterLeadership, Database, Error, PreparedCommit, Receipt, Result, Transaction,
    checkpoint_index::CheckpointIndex,
    image::CommitPayload,
    storage::{Payload, Record},
};

impl Database {
    pub(crate) async fn create_immutable(
        &self,
        path: &object_store::path::Path,
        bytes: bytes::Bytes,
    ) -> object_store::Result<()> {
        #[cfg(not(target_arch = "wasm32"))]
        if let Some(object) = self.local_object(path)? {
            return object.create(bytes).await;
        }
        self.store
            .put_opts(path, bytes.into(), PutMode::Create.into())
            .await?;
        Ok(())
    }

    // Observing bytes after an ambiguous create does not prove their local
    // directory entry reached disk. Complete the barrier before confirming.
    pub(crate) async fn confirm_local_object(
        &self,
        _path: &object_store::path::Path,
    ) -> object_store::Result<()> {
        #[cfg(not(target_arch = "wasm32"))]
        if let Some(object) = self.local_object(_path)? {
            object.confirm().await?;
        }
        Ok(())
    }

    /// Wake a replication worker after a publication attempt through this handle or its clones.
    /// Notifications can coalesce. The numbered slots remain the durable cursor.
    pub fn subscribe_publications(&self) -> tokio::sync::watch::Receiver<()> {
        self.publications.changed.subscribe()
    }

    /// Highest slot whose publication has finished or has an uncertain outcome
    /// through this handle. A mirror caught up to this slot can sleep until notified.
    pub fn attempted_revision(&self) -> u64 {
        self.publications.attempted_revision.load(Ordering::Acquire)
    }
}

impl Transaction {
    pub(super) async fn prepare(self) -> Result<PreparedCommit> {
        if self.db.is_read_only() {
            return Err(Error::ReadOnly);
        }
        self.check_epoch(self.db.writer_epoch)?;
        let epoch = self.observed_epoch;
        self.prepare_for(epoch, false).await
    }

    pub(super) fn check_epoch(&self, expected: Option<Receipt>) -> Result<()> {
        if self.observed_epoch != expected {
            return Err(Error::Fenced {
                expected,
                current: self.observed_epoch,
            });
        }
        Ok(())
    }

    pub(super) async fn prepare_for(
        self,
        epoch: Option<Receipt>,
        transfer: bool,
    ) -> Result<PreparedCommit> {
        // Turso's COMMIT is private. The public commit point is the slot PUT below.
        self.connection.execute("COMMIT", ()).await?;
        self.checkpoint_wal().await?;
        let payload = self.image.commit_payload(self.parent)?;
        self.prepare_payload(epoch, transfer, payload).await
    }

    pub(super) async fn prepare_payload(
        self,
        epoch: Option<Receipt>,
        transfer: bool,
        payload: CommitPayload,
    ) -> Result<PreparedCommit> {
        let bytes = bytes::Bytes::from(payload.bytes);
        let mut record = Record {
            cluster_epoch: if transfer {
                self.db
                    .cluster_leadership
                    .as_ref()
                    .map(ClusterLeadership::epoch)
            } else {
                None
            },
            epoch,
            ranges: None,
            payload: Payload::Checkpoint,
            receipt: self.receipt,
            sha256: Sha256::digest(&bytes).into(),
        };
        if let Some((mut patch, hashes)) = payload.patch {
            if bytes.len() <= Record::MAX_INLINE_BYTES {
                patch.inline = Some(bytes.clone());
            }
            patch.sign(&self.db, &record, &hashes);
            record.payload = Payload::Patch(patch);
        }
        #[cfg(not(target_arch = "wasm32"))]
        let record = if self.db.paged && record.is_checkpoint() {
            Record {
                ranges: crate::patch::manifest(&self.db, &record, &bytes),
                ..record
            }
        } else {
            record
        };
        let prepared = PreparedCommit {
            db: self.db,
            _permit: self.permit,
            record,
        };
        if prepared.record.inline_payload().is_none() {
            prepared.upload_payload(bytes).await?;
        }
        Ok(prepared)
    }
}

impl PreparedCommit {
    async fn upload_payload(&self, bytes: bytes::Bytes) -> Result<()> {
        let record = &self.record;
        if self.db.track_uploads {
            self.db.track_upload(record).await?;
        }
        let path = record.path(&self.db.prefix);
        if let Err(upload_error) = self.db.create_immutable(&path, bytes).await {
            // The store may have persisted the payload before the reply was lost.
            // Publish only if the immutable object contains the intended bytes.
            match record.read_verified(&self.db).await {
                Ok(_) => self.db.confirm_local_object(&path).await?,
                Err(error @ Error::Invalid(_)) => return Err(error),
                Err(_) => return Err(upload_error.into()),
            }
        }
        Ok(())
    }
}

// A cancelled PUT can still reach storage. Wake the mirror even if the
// publication future is dropped or its confirmation read fails.
struct PublicationAttempt<'a>(&'a PreparedCommit);

impl Drop for PublicationAttempt<'_> {
    fn drop(&mut self) {
        let db = &self.0.db;
        db.publications
            .attempted_revision
            .fetch_max(self.0.record.receipt.revision, Ordering::Release);
        db.publications.changed.send_replace(());
    }
}

impl PreparedCommit {
    pub(super) async fn publish(&self) -> Result<Receipt> {
        self.publish_slot().await?;
        if Database::index_due(&self.record) {
            let mut history = self.db.read_cache.lock().unwrap().metadata_cursor();
            if history.revision().checked_add(1) == Some(self.record.receipt.revision) {
                let _ = history.push(self.record.clone());
            }
            if history
                .last()
                .is_some_and(|r| r.receipt == self.record.receipt)
            {
                #[cfg(not(target_arch = "wasm32"))]
                self.db.schedule_recovery_index(&history);
                #[cfg(target_arch = "wasm32")]
                self.db.write_recovery_index(&history).await;
            }
        }
        Ok(self.record.receipt)
    }

    /// Return the canonical checkpoint record if its flat range map was replaced by a signed root.
    pub(super) async fn publish_slot(&self) -> Result<Option<Record>> {
        let receipt = self.record.receipt;
        // Publish the immutable index blocks before exposing their signed root.
        let external = self.db.external_checkpoint(&self.record).await?;
        let bytes = bytes::Bytes::from(external.as_ref().unwrap_or(&self.record).encode()?);
        // A cached writer can outlive its cluster role, including while the
        // successor is still restoring this database. Check immediately before
        // the slot PUT. A racing takeover is ordered by the immutable slot.
        if let Some(grant) = &self.db.cluster_leadership {
            grant.verify().await?;
        }
        let _attempt = PublicationAttempt(self);
        match self
            .db
            .create_immutable(&self.db.record_path(receipt.revision), bytes.clone())
            .await
        {
            Ok(_) => {
                #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
                if self.db.cluster_leadership.is_some()
                    && let Payload::Patch(patch) = &self.record.payload
                    && patch.inline.is_some()
                {
                    *self.db.publications.last_inline.lock().unwrap() =
                        Some(crate::replica::InlinePublication {
                            parent: patch.parent,
                            receipt,
                            slot: bytes,
                        });
                }
            }
            // A retry can observe a conflict after the original PUT succeeded.
            // Read the slot before deciding what happened to this transaction.
            Err(source) => match self.db.receipt_at(receipt.revision).await {
                Ok(Some(existing)) if existing == receipt => {}
                Ok(Some(_)) => return Err(Error::Conflict(receipt.revision)),
                _ => return Err(Error::OutcomeUnknown { receipt, source }),
            },
        }
        if self.db.cluster_leadership.is_some() {
            // The next route can start at our confirmed slot. It still probes
            // the authority for a successor in case a different writer took over.
            self.db
                .epoch_cache
                .lock()
                .unwrap()
                .follow_publication(external.as_ref().unwrap_or(&self.record));
        }
        if self.db.paged && self.record.ranges.is_some() && self.record.is_checkpoint() {
            CheckpointIndex::shared(&self.db).save(receipt).await;
        }
        Ok(external)
    }
}
