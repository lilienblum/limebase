//! Preparing immutable objects and publishing the numbered commit slot.

use std::sync::atomic::Ordering;

use object_store::{ObjectStore, PutMode, PutOptions};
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
        self.create_with_options(path, bytes, PutMode::Create.into())
            .await
    }

    async fn create_with_options(
        &self,
        path: &object_store::path::Path,
        bytes: bytes::Bytes,
        options: PutOptions,
    ) -> object_store::Result<()> {
        #[cfg(not(target_arch = "wasm32"))]
        if let Some(object) = self.local_object(path)? {
            return object.create(bytes).await;
        }
        self.store.put_opts(path, bytes.into(), options).await?;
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
        self.db.claim_direct_storage().await?;
        let bytes = bytes::Bytes::from(payload.bytes);
        let mut record = Record {
            cluster_epoch: if transfer {
                self.db
                    .cluster_leadership
                    .as_deref()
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

    pub(super) async fn publish_slot(&self) -> Result<Option<Record>> {
        let external = self.db.external_checkpoint(&self.record).await?;
        let record = external.as_ref().unwrap_or(&self.record);
        let slot = bytes::Bytes::from(record.encode()?);
        self.publish_bytes(self, &slot).await?;
        self.confirmed_record(record, &slot).await;
        self.db
            .remember_publication(record.receipt.revision, record.receipt.revision);
        Ok(external)
    }

    // Only the create at the first revision can make any member visible. A
    // retry after an ambiguous failure confirms the exact complete publication.
    async fn publish_bytes(&self, last: &PreparedCommit, bytes: &bytes::Bytes) -> Result<()> {
        let db = &self.db;
        let path = db.record_path(self.record.receipt.revision);
        let options = if let Some(grant) = &db.cluster_leadership {
            #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
            db.check_writer_incarnation()?;
            grant.publication_options(db).await?
        } else {
            PutMode::Create.into()
        };
        let _attempt = PublicationAttempt(last);
        if let Err(source) = db.create_with_options(&path, bytes.clone(), options).await {
            #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
            if let object_store::Error::Precondition { source, .. } = &source
                && let Some(changed) = source.downcast_ref::<crate::cluster::LeaseChanged>()
            {
                return Err(Error::Fenced {
                    expected: db.cluster_leadership.as_ref().map(|grant| grant.epoch()),
                    current: changed.0,
                });
            }
            let observed = db.store.get(&path).await;
            if let Ok(object) = observed
                && let Ok(observed) = object.bytes().await
            {
                if observed == *bytes {
                    if let Err(source) = db.confirm_local_object(&path).await {
                        return Err(Error::OutcomeUnknown {
                            receipt: self.record.receipt,
                            source,
                        });
                    }
                    return self.confirm_admission();
                }
                if let Ok(Some(existing)) = db.receipt_at(self.record.receipt.revision).await
                    && existing != self.record.receipt
                {
                    return Err(Error::Conflict(self.record.receipt.revision));
                }
            }
            return Err(Error::OutcomeUnknown {
                receipt: self.record.receipt,
                source,
            });
        }
        self.confirm_admission()
    }

    fn confirm_admission(&self) -> Result<()> {
        #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
        if let Err(err) = self.db.check_writer_incarnation() {
            return Err(Error::OutcomeUnknown {
                receipt: self.record.receipt,
                source: object_store::Error::Generic {
                    store: "cluster writer",
                    source: Box::new(err),
                },
            });
        }
        Ok(())
    }

    async fn confirmed_record(&self, record: &Record, _slot: &bytes::Bytes) {
        let db = &self.db;
        if db.cluster_leadership.is_some() {
            #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
            if let Payload::Patch(patch) = &record.payload
                && patch.inline.is_some()
            {
                *db.publications.last_inline.lock().unwrap() =
                    Some(crate::replica::InlinePublication {
                        parent: patch.parent,
                        receipt: record.receipt,
                        slot: _slot.clone(),
                    });
            }
            db.epoch_cache.lock().unwrap().follow_publication(record);
        }
        if db.paged && record.ranges.is_some() && record.is_checkpoint() {
            CheckpointIndex::shared(db).save(record.receipt).await;
        }
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub(super) async fn publish_group(group: &mut [PreparedCommit]) -> Result<()> {
        if group.len() == 1 {
            if let Some(external) = group[0].publish_slot().await? {
                group[0].record = external;
            }
            return Ok(());
        }
        let mut slots = Vec::with_capacity(group.len());
        for item in &mut *group {
            if let Some(external) = item.db.external_checkpoint(&item.record).await? {
                item.record = external;
            }
            slots.push(bytes::Bytes::from(item.record.encode()?));
        }
        let first = &group[0];
        let start = first.record.receipt.revision;
        let bytes = crate::commit_group::encode(&first.db, start, &slots)?;
        first
            .publish_bytes(group.last().expect("nonempty group"), &bytes)
            .await?;
        for (item, slot) in group.iter().zip(&slots) {
            item.confirmed_record(&item.record, slot).await;
        }
        first.db.remember_publication(
            start,
            group
                .last()
                .expect("nonempty group")
                .record
                .receipt
                .revision,
        );
        Ok(())
    }
}

#[cfg(not(target_arch = "wasm32"))]
mod exclusive;
#[cfg(not(target_arch = "wasm32"))]
pub(crate) use exclusive::ExclusiveGroup;

#[cfg(not(target_arch = "wasm32"))]
pub(crate) fn member_error(cause: std::sync::Arc<Error>, receipt: Receipt) -> Error {
    match cause.as_ref() {
        Error::Conflict(revision) => Error::Conflict(*revision),
        Error::Fenced { expected, current } => Error::Fenced {
            expected: *expected,
            current: *current,
        },
        Error::OutcomeUnknown { .. } => Error::OutcomeUnknown {
            receipt,
            source: object_store::Error::Generic {
                store: "group publication",
                source: Box::new(cause),
            },
        },
        Error::Invalid(reason) => Error::Invalid(reason.clone()),
        _ => Error::Storage(object_store::Error::Generic {
            store: "group publication",
            source: Box::new(cause),
        }),
    }
}
