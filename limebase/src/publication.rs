//! Preparing immutable objects and publishing the numbered commit slot.

use std::sync::atomic::Ordering;

use object_store::{ObjectStore, PutMode};
use sha2::{Digest, Sha256};

use crate::{
    ClusterLeadership, Database, Error, PreparedCommit, Receipt, Result, Transaction,
    checkpoint_index::CheckpointIndex,
    patch,
    storage::{Payload, Record},
};

impl Database {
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
        #[cfg(not(target_arch = "wasm32"))]
        if let (Some(file), Some(parent)) = (&self.image.patch_file, self.parent) {
            let (patch, bytes, hashes) = file.patch(parent, self.image.io.as_ref())?;
            return self
                .prepare_payload(epoch, transfer, bytes, Some((patch, hashes)))
                .await;
        }
        let bytes = self.image.bytes()?;
        self.prepare_payload(epoch, transfer, bytes, None).await
    }

    pub(super) async fn prepare_payload(
        self,
        epoch: Option<Receipt>,
        transfer: bool,
        bytes: Vec<u8>,
        patch: Option<(patch::Patch, Vec<u8>)>,
    ) -> Result<PreparedCommit> {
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
        if let Some((mut patch, hashes)) = patch {
            patch.sign(&self.db, &record, &hashes);
            record.payload = Payload::Patch(patch);
        }
        #[cfg(not(target_arch = "wasm32"))]
        let record = if self.db.paged && record.is_checkpoint() {
            Record {
                ranges: patch::manifest(&self.db, &record, &bytes),
                ..record
            }
        } else {
            record
        };
        if self.db.track_uploads {
            self.db.track_upload(&record).await?;
        }
        if let Err(upload_error) = self
            .db
            .store
            .put_opts(
                &record.path(&self.db.prefix),
                bytes.into(),
                PutMode::Create.into(),
            )
            .await
        {
            // The store may have persisted the payload before the reply was lost.
            // Publish only if the immutable object contains the intended bytes.
            match record.read_verified(&self.db).await {
                Ok(_) => {}
                Err(error @ Error::Invalid(_)) => return Err(error),
                Err(_) => return Err(upload_error.into()),
            }
        }
        Ok(PreparedCommit {
            db: self.db,
            _permit: self.permit,
            record,
        })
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
        let receipt = self.record.receipt;
        // Publish the immutable index blocks before exposing their signed root.
        let bytes = match self.db.external_checkpoint(&self.record).await? {
            Some(record) => record.encode()?,
            None => self.record.encode()?,
        };
        // A cached writer can outlive its cluster role, including while the
        // successor is still restoring this database. Check immediately before
        // the slot PUT. A racing takeover is ordered by the immutable slot.
        if let Some(grant) = &self.db.cluster_leadership {
            grant.verify().await?;
        }
        let _attempt = PublicationAttempt(self);
        match self
            .db
            .store
            .put_opts(
                &self.db.record_path(receipt.revision),
                bytes.into(),
                PutMode::Create.into(),
            )
            .await
        {
            Ok(_) => {}
            // A retry can observe a conflict after the original PUT succeeded.
            // Read the slot before deciding what happened to this transaction.
            Err(source) => match self.db.receipt_at(receipt.revision).await {
                Ok(Some(existing)) if existing == receipt => {}
                Ok(Some(_)) => return Err(Error::Conflict(receipt.revision)),
                _ => return Err(Error::OutcomeUnknown { receipt, source }),
            },
        }
        if self.db.paged && self.record.ranges.is_some() && self.record.is_checkpoint() {
            CheckpointIndex::shared(&self.db).save(receipt).await;
        }
        self.db.index_published_patch(&self.record).await;
        Ok(receipt)
    }
}
