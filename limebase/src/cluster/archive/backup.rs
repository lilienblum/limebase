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

// Dropping the archive worker releases all waiting backup requests.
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
    /// Apply or preview a bounded prefix prune on the active writer.
    /// See [crate::Database::prune_commit_receipts] for the automatic boundary.
    pub async fn prune_commit_receipts(&self, apply: bool) -> Result<crate::ReceiptPruneReport> {
        let state = &self.0.state;
        state.authority.check_health()?;
        ensure!(
            state.is_writer(),
            "receipt pruning requires the active writer"
        );
        let db = state
            .with_writer(|w| w.db.clone())
            .context("writer is recovering")?;
        db.prune_commit_receipts(&state.archive, apply).await
    }

    /// Wake the writer's background archive and wait for its confirmed history
    /// to cover the local head captured for this call. New writes keep running.
    /// A timeout or disconnected caller leaves the archive worker running.
    pub async fn backup(&self) -> Result<BackupResult> {
        let state = &self.0.state;
        state.authority.check_health()?;
        ensure!(state.is_writer(), "backup must run on the current writer");
        let (db, handle) = state
            .with_writer(|w| (w.db.clone(), w.backup.clone()))
            .context("writer is recovering")?;
        let wait = async {
            let target = db.committed_head().await?.map_or(0, |r| r.revision);
            handle.wait(target).await
        };
        tokio::time::timeout(BACKUP_LIMIT, wait).await.context(
            "backup timed out after 120 seconds; the archive continues in the background",
        )?
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Database, cluster::ClusterConfig};
    use futures_util::{FutureExt, poll};
    use object_store::{ObjectStoreExt, limit::LimitStore, memory::InMemory, path::Path};
    use std::sync::Arc;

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
    async fn concurrent_backups_cover_their_captured_heads_and_stop_with_the_worker() -> Result<()>
    {
        tokio::time::timeout(Duration::from_secs(10), exercise_worker()).await?
    }

    async fn exercise_worker() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let store = Arc::new(LimitStore::new(InMemory::new(), 1));
        let gate_key = Path::from("test/gate");
        store.put(&gate_key, vec![1].into()).await?;
        let archive = Database::new(store.clone(), "shop".into(), [19; 32]);
        let cluster =
            Cluster::open_configured(archive.clone(), ClusterConfig::fixed(dir.path(), "peers")?)?;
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
            super::super::verified_tip(&archive).await?.1.unwrap(),
            later
        );

        let _gate = store.get(&gate_key).await?;
        let tail = writer.execute("INSERT INTO ledger VALUES (23)", ()).await?;
        let pending = backup();
        requested.wait_for(|r| *r == tail.revision).await?;
        let workers = std::mem::take(&mut *cluster.0.tasks.lock().unwrap());
        for worker in &workers {
            worker.abort();
        }
        for worker in workers {
            let _ = worker.await;
        }
        assert!(
            pending
                .await?
                .unwrap_err()
                .to_string()
                .contains("backup worker stopped")
        );
        assert!(
            cluster
                .backup()
                .await
                .unwrap_err()
                .to_string()
                .contains("backup worker stopped")
        );
        Ok(())
    }
}
