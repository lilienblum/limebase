use super::Shared;
use crate::cluster::Cluster;
use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};
use std::time::Duration;
use tokio::sync::watch;

const BACKUP_LIMIT: Duration = Duration::from_secs(120);

/// The writer revision captured by a backup request and the confirmed
/// object-storage checkpoint that covers it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackupResult {
    pub target_revision: u64,
    pub archived_revision: u64,
}

#[derive(Default)]
struct Checkpoint {
    confirmed: Option<u64>,
    failure: Option<String>,
}

#[derive(Clone)]
pub(in crate::cluster) struct BackupHandle {
    requested: watch::Sender<u64>,
    checkpoint: watch::Receiver<Checkpoint>,
}

pub(in crate::cluster) struct BackupRequests {
    pub(super) requested: watch::Receiver<u64>,
    checkpoint: watch::Sender<Checkpoint>,
}

// Both channels belong to one writer activation. Dropping that archive worker
// closes its waiters even when the same machine becomes writer again.
pub(in crate::cluster) fn backup_channel() -> (BackupHandle, BackupRequests) {
    let (request, requested) = watch::channel(0);
    let (checkpoint, replies) = watch::channel(Checkpoint::default());
    (
        BackupHandle {
            requested: request,
            checkpoint: replies,
        },
        BackupRequests {
            requested,
            checkpoint,
        },
    )
}

impl BackupRequests {
    pub(super) fn confirm(&self, state: &Shared, revision: u64) {
        state.archive_progress.lock().unwrap().confirm(revision);
        self.checkpoint.send_modify(|checkpoint| {
            checkpoint.confirmed = Some(revision);
            checkpoint.failure = None;
        });
    }

    pub(super) fn failed(&self, error: &anyhow::Error) {
        self.checkpoint.send_modify(|checkpoint| {
            checkpoint.failure = Some(format!("{error:#}"));
        });
    }
}

impl BackupHandle {
    async fn wait(mut self, target_revision: u64) -> Result<BackupResult> {
        ensure!(!self.requested.is_closed(), "backup worker stopped");
        let covered = |revision: Option<u64>| {
            revision
                .filter(|r| *r >= target_revision)
                .map(|archived_revision| BackupResult {
                    target_revision,
                    archived_revision,
                })
        };
        if let Some(result) = covered(self.checkpoint.borrow_and_update().confirmed) {
            return Ok(result);
        }
        // Even a retry for the same revision should wake the worker from backoff.
        self.requested
            .send_modify(|r| *r = (*r).max(target_revision));
        loop {
            self.checkpoint
                .changed()
                .await
                .context("backup worker stopped")?;
            let checkpoint = self.checkpoint.borrow_and_update();
            if let Some(result) = covered(checkpoint.confirmed) {
                return Ok(result);
            }
            if let Some(error) = &checkpoint.failure {
                bail!("archive could not confirm revision {target_revision}: {error}");
            }
        }
    }
}

impl Cluster {
    /// Wake the writer's background archive and wait for its confirmed history
    /// to cover the local head captured for this call. New writes keep running.
    /// A timeout or disconnected caller leaves the archive worker running.
    pub async fn backup(&self) -> Result<BackupResult> {
        let state = &self.0.state;
        let mut role = state.role_changed.subscribe();
        state.authority.check_health()?;
        ensure!(state.is_writer(), "backup must run on the current writer");
        let (generation, db, handle) = state
            .with_writer(|w| (w.generation, w.db.clone(), w.backup.clone()))
            .context("writer is recovering")?;
        let wait = async {
            let target = db.committed_head().await?.map_or(0, |r| r.revision);
            let result = handle.wait(target).await?;
            ensure!(
                state.is_writer() && state.authority.generation() == generation,
                "writer changed during backup"
            );
            Ok(result)
        };
        tokio::select! {
            biased;
            _ = role.changed() => bail!("writer changed during backup"),
            result = tokio::time::timeout(BACKUP_LIMIT, wait) => {
                result.context("backup timed out after 120 seconds; the archive continues in the background")?
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        Database,
        cluster::{ClusterConfig, WriterGrant},
    };
    use futures_util::{FutureExt, poll};
    use object_store::{ObjectStore, limit::LimitStore, memory::InMemory, path::Path};
    use std::sync::Arc;
    use url::Url;
    use uuid::Uuid;

    #[tokio::test]
    async fn retry_at_the_same_revision_wakes_the_worker_after_a_failed_attempt() -> Result<()> {
        let (handle, mut worker) = backup_channel();
        let mut first = std::pin::pin!(handle.clone().wait(7));
        assert!(poll!(first.as_mut()).is_pending());
        assert_eq!(*worker.requested.borrow_and_update(), 7);
        worker.failed(&anyhow::anyhow!("bucket unavailable"));
        assert!(
            first
                .now_or_never()
                .unwrap()
                .unwrap_err()
                .to_string()
                .contains("bucket unavailable")
        );

        let mut retry = std::pin::pin!(handle.wait(7));
        assert!(poll!(retry.as_mut()).is_pending());
        assert!(worker.requested.has_changed()?);
        assert_eq!(*worker.requested.borrow_and_update(), 7);
        // Closing a retired worker must also release all of its waiters.
        drop(worker);
        assert!(
            retry
                .now_or_never()
                .unwrap()
                .unwrap_err()
                .to_string()
                .contains("backup worker stopped")
        );
        Ok(())
    }

    #[tokio::test]
    async fn concurrent_backups_cover_their_captured_heads_and_stop_on_handoff() -> Result<()> {
        tokio::time::timeout(Duration::from_secs(10), exercise_worker()).await?
    }

    async fn exercise_worker() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let store = Arc::new(LimitStore::new(InMemory::new(), 1));
        let gate_key = Path::from("test/gate");
        store.put(&gate_key, vec![1].into()).await?;
        let archive = Database::new(store.clone(), "shop".into(), [19; 32]);
        let source = Url::parse("http://source.test/")?;
        let cluster = Cluster::open_configured(
            archive.clone(),
            ClusterConfig::new(source.clone(), dir.path(), "peers"),
        )?;
        let state = &cluster.0.state;
        state.prepared.subscribe().wait_for(|ready| *ready).await?;
        assert_eq!(
            cluster.backup().await?,
            BackupResult {
                target_revision: 0,
                archived_revision: 0
            }
        );
        let (writer, mut requested) = state
            .with_writer(|w| (w.db.clone(), w.backup.requested.subscribe()))
            .unwrap();

        // An unread GET holds the store's only permit. Both local writes can
        // finish while the one archive worker and its callers are blocked.
        let gate = store.get(&gate_key).await?;
        writer
            .execute("CREATE TABLE ledger(id INTEGER PRIMARY KEY)", ())
            .await?;
        state.position.send_replace(None);
        let backup = || {
            let cluster = cluster.clone();
            tokio::spawn(async move { cluster.backup().await })
        };
        let first = backup();
        requested.wait_for(|r| *r == 1).await?;
        let later = writer.execute("INSERT INTO ledger VALUES (17)", ()).await?;
        let second = backup();
        requested.wait_for(|r| *r == 2).await?;
        assert!(!first.is_finished() && !second.is_finished());
        drop(gate);
        let first = first.await??;
        let second = second.await??;
        assert_eq!((first.target_revision, second.target_revision), (1, 2));
        assert!(first.archived_revision >= first.target_revision);
        assert_eq!(second.archived_revision, later.revision);
        assert_eq!(
            super::super::archive_tip(&archive)
                .await?
                .0
                .unwrap()
                .receipt,
            later
        );

        let _gate = store.get(&gate_key).await?;
        let tail = writer.execute("INSERT INTO ledger VALUES (23)", ()).await?;
        let pending = backup();
        requested.wait_for(|r| *r == tail.revision).await?;
        let outgoing = WriterGrant {
            source,
            source_id: state.authority.disk_id(),
            target: Url::parse("http://destination.test/")?,
            target_id: Uuid::new_v4(),
            generation: 1,
            archive_id: super::super::fixed_archive_id(&writer, None)
                .await?
                .unwrap(),
            receipt: Some(tail),
        };
        writer.pause_publications().await?.retire();
        state.authority.relinquish(&outgoing)?;
        state.role_changed.send_replace(());
        assert!(
            pending
                .await?
                .unwrap_err()
                .to_string()
                .contains("writer changed")
        );
        assert!(
            cluster
                .backup()
                .await
                .unwrap_err()
                .to_string()
                .contains("current writer")
        );
        Ok(())
    }
}
