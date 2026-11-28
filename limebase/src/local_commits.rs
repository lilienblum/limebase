//! A database writer's local journal is also its ordered bucket upload queue.
//! The transfer record is always bucket durable. A separate directory per epoch
//! prevents a returning, superseded writer from extending its replacement's log.
use std::{
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use bytes::Bytes;
use object_store::path::Path as ObjectPath;
use sha2::{Digest, Sha256};

use crate::{
    ClusterLeadership, Database, Error, History, Receipt, Record, Result, commit_group,
    local_publication,
};

pub(super) struct Outbox {
    remote: Database,
    floor: Receipt,
    // An upload can complete remotely before the process learns its outcome.
    // Only this in-memory cursor moves; the immutable bucket log is the restart cursor.
    synced: tokio::sync::watch::Sender<Receipt>,
    upload: tokio::sync::Mutex<History>,
    prune: prune::Maintenance,
    diverged: AtomicBool,
}

const MAX_PENDING_REVISIONS: u64 = 1024;

impl ClusterLeadership {
    pub(crate) fn with_local_admission(
        mut self,
        admission: Arc<dyn Fn() -> bool + Send + Sync>,
    ) -> Self {
        self.local_admission = Some(admission);
        self
    }

    fn check_admission(&self) -> Result<()> {
        if !self.local_admission.as_ref().is_some_and(|valid| valid()) {
            return Err(Error::Fenced {
                expected: Some(self.epoch()),
                current: None,
            });
        }
        Ok(())
    }

    pub(crate) async fn adopt_local(
        &self,
        authority: &Database,
        writer_root: &Path,
    ) -> Result<(Database, Receipt)> {
        self.check_admission()?;
        let (remote, epoch) = self.adopt_after_draining(authority, writer_root).await?;
        let (_, history) = remote.scan_history(&remote.read_cache).await?;
        if history.last().and_then(|r| r.epoch) != Some(epoch) {
            return Err(Error::Fenced {
                expected: Some(epoch),
                current: history.last().and_then(|r| r.epoch),
            });
        }
        let dir = epoch_directory(authority, writer_root, epoch);
        let writer = self.open_journal(&remote, &dir, epoch, history).await?;
        self.check_admission()?;
        Ok((writer, epoch))
    }

    pub(crate) async fn adopt_after_draining(
        &self,
        authority: &Database,
        writer_root: &Path,
    ) -> Result<(Database, Receipt)> {
        let namespace = journal_namespace(authority, writer_root);
        if !namespace.try_exists()? {
            return self.adopt(authority).await;
        }
        // Before a new transfer consumes the next bucket slot, replay a surviving
        // journal only if its original epoch is still the bucket's active epoch.
        let (_, history) = authority.scan_history(&authority.read_cache).await?;
        if let Some(epoch) = history.last().and_then(|r| r.epoch) {
            let dir = epoch_directory(authority, writer_root, epoch);
            if dir.try_exists()? {
                let previous = self.open_journal(authority, &dir, epoch, history).await?;
                previous.upload_through(u64::MAX).await?;
            }
        }
        let (db, epoch) = self.adopt(authority).await?;
        prune::Maintenance::new(namespace).schedule(&db, epoch);
        Ok((db, epoch))
    }

    async fn open_journal(
        &self,
        remote: &Database,
        dir: &Path,
        epoch: Receipt,
        history: History,
    ) -> Result<Database> {
        let floor = history.last().expect("database epoch has a slot").receipt;
        let namespace = dir
            .parent()
            .expect("epoch has namespace directory")
            .to_owned();
        let (store, lock) = prune::open(dir.to_owned()).await?;
        let mut local = Database::new_local(store.clone(), remote.prefix.clone(), remote.key);
        local
            .publications
            .journal_lease
            .set(lock)
            .expect("fresh local handle");
        // Verify the durable branch point before accepting any suffix. A restored
        // or copied directory cannot supply commits on a different bucket history.
        let anchor = local.prefix.child("writer-base-v1");
        let base = match local.store.get(&anchor).await {
            Ok(existing) => serde_json::from_slice(&existing.bytes().await?)
                .map_err(|e| Error::Invalid(format!("invalid local journal base: {e}")))?,
            Err(object_store::Error::NotFound { .. }) => {
                let bytes = Bytes::from(serde_json::to_vec(&floor).expect("receipt encodes"));
                copy_immutable(&local, &anchor, bytes).await?;
                floor
            }
            Err(err) => return Err(err.into()),
        };
        if base.revision < epoch.revision
            || base.revision > floor.revision
            || remote.receipt_at(base.revision).await? != Some(base)
        {
            return Err(Error::Invalid(
                "local journal base differs from bucket history".into(),
            ));
        }
        if floor != base {
            // The remote cursor always lands at the end of a physical local
            // publication, which may have started earlier in this fixed window.
            let start = floor.revision - (floor.revision - 1) % commit_group::WINDOW;
            let mut matched = false;
            for revision in (start.max(base.revision + 1)..=floor.revision).rev() {
                if let Some(group) = local.physical_group(local.store.as_ref(), revision).await? {
                    if group.end() == floor.revision {
                        matched = Record::decode(group.member(floor.revision)?, floor.revision)?
                            .receipt
                            == floor;
                    }
                    break;
                }
            }
            if !matched {
                // A synchronized process can have served the rest of this
                // same term directly from the bucket, or a restored disk can
                // stop at an earlier, already uploaded group.
                let last = prune::last_receipt(&local, epoch.id, base).await?;
                if last.revision >= floor.revision
                    || remote.receipt_at(last.revision).await? != Some(last)
                {
                    return Err(Error::Invalid(
                        "local journal diverged from bucket cursor".into(),
                    ));
                }
            }
        }

        local.store = Arc::new(
            local_publication::JournalStore::new(
                store,
                remote.prefix.clone(),
                local.publications.clone(),
            )
            .with_remote_base(floor.revision, remote.store.clone()),
        );
        local.read_cache_bytes = remote.read_cache_bytes;
        local.paged = remote.paged;
        local.track_uploads = remote.track_uploads;
        local.writer_epoch = Some(epoch);
        local.cluster_leadership = Some(Arc::new(self.clone()));
        // Retain the replica's verified page cache. Its fallback must also see
        // payloads published locally since the last bucket upload.
        local.writer_cache = remote.writer_cache.as_ref().map(|cache| {
            let mut cache = (**cache).clone();
            cache.bucket = local.store.clone();
            Arc::new(cache)
        });
        let group = remote
            .canonical_group(remote.store.as_ref(), floor.revision)
            .await?
            .ok_or_else(|| Error::Invalid("missing database journal base".into()))?;
        local.remember_publication(group.start, group.end());
        local
            .epoch_cache
            .lock()
            .unwrap()
            .remember(history.metadata_cursor());
        local.read_cache.lock().unwrap().remember(history.clone());
        local
            .publications
            .attempted_revision
            .store(floor.revision, Ordering::Release);
        local.local_commits = Some(Arc::new(Outbox {
            remote: remote.clone(),
            floor,
            synced: tokio::sync::watch::Sender::new(floor),
            upload: tokio::sync::Mutex::new(history.metadata_cursor()),
            prune: prune::Maintenance::new(namespace),
            diverged: AtomicBool::new(false),
        }));
        Ok(local)
    }
}

fn epoch_directory(db: &Database, root: &Path, epoch: Receipt) -> PathBuf {
    journal_namespace(db, root).join(epoch.id.to_string())
}

fn journal_namespace(db: &Database, root: &Path) -> PathBuf {
    let mut namespace = Sha256::new();
    namespace.update(b"limebase/local-writer/v1\0");
    namespace.update(db.key);
    namespace.update(db.prefix.as_ref().as_bytes());
    root.join(hex::encode(namespace.finalize()))
}

impl Database {
    pub(crate) fn commit_store(&self) -> &Database {
        self.local_commits
            .as_ref()
            .map_or(self, |outbox| &outbox.remote)
    }

    pub(crate) fn has_local_commits(&self) -> bool {
        self.local_commits.is_some()
    }

    pub(crate) fn synced_local_position(&self) -> Option<Receipt> {
        self.local_commits
            .as_ref()
            .map(|outbox| *outbox.synced.borrow())
    }

    #[cfg(feature = "http")]
    pub(crate) async fn wait_for_bucket_revision(&self, revision: u64) -> Result<Receipt> {
        let outbox = self.local_commits.as_ref().expect("local writer");
        let mut synced = outbox.synced.subscribe();
        let tip = synced
            .wait_for(|tip| tip.revision >= revision)
            .await
            .map_err(|_| Error::Invalid("bucket sync stopped".into()))?;
        Ok(*tip)
    }

    pub(super) fn check_local_admission(&self) -> Result<()> {
        if let Some(outbox) = &self.local_commits {
            if outbox.diverged.load(Ordering::Acquire) {
                return Err(Error::Fenced {
                    expected: self.writer_epoch,
                    current: None,
                });
            }
            self.cluster_leadership
                .as_ref()
                .expect("adopted writer")
                .check_admission()?;
        }
        Ok(())
    }

    pub(super) fn check_upload_capacity(&self, revision: u64) -> Result<()> {
        if self
            .synced_local_position()
            .is_some_and(|tip| revision.saturating_sub(tip.revision) > MAX_PENDING_REVISIONS)
        {
            return Err(Error::UploadBacklog);
        }
        Ok(())
    }

    pub(super) fn remote_base_object(&self, path: &ObjectPath) -> Option<&Database> {
        let outbox = self.local_commits.as_ref()?;
        local_publication::slot_revision(&self.prefix, path)
            .filter(|r| *r <= outbox.floor.revision)
            .map(|_| &outbox.remote)
    }

    /// Drain through the head known when this call began. A failed or cancelled
    /// attempt resumes from the last confirmed group and reconciles a lost reply.
    pub(crate) async fn flush_local_commits(&self) -> Result<Receipt> {
        if let Some(outbox) = &self.local_commits {
            outbox.prune.schedule(
                &outbox.remote,
                self.writer_epoch.expect("local writer epoch"),
            );
        }
        let mut target = self.attempted_revision();
        let synced = self.synced_local_position().expect("local writer").revision;
        if target <= synced
            && let Some(next) = synced.checked_add(1)
            && let Some(group) = self.physical_group(self.store.as_ref(), next).await?
        {
            // An earlier handle of this same term, or a cancelled blocking
            // append, can outlive the task that delivered the notification.
            target = self.published_tip_after(group.end()).await?;
        }
        self.upload_through(target).await
    }
}

async fn copy_immutable(db: &Database, path: &ObjectPath, bytes: Bytes) -> Result<()> {
    if let Err(error) = db.create_immutable(path, bytes.clone()).await {
        let object = match db.store.get(path).await {
            Ok(object) => object,
            Err(_) => return Err(error.into()),
        };
        if object.meta.size != bytes.len() as u64 || object.bytes().await? != bytes {
            return Err(Error::Invalid(format!(
                "conflicting immutable object at {path}"
            )));
        }
        db.confirm_local_object(path).await?;
    }
    Ok(())
}

mod prune;
#[cfg(test)]
mod tests;
mod upload;
