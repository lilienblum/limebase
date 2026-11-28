//! Explicit storage synchronization uses the same journal and replica as background work.
use super::*;
use std::future::Future;
use tokio::sync::{Mutex, oneshot};

const REQUEST_INTERVAL: Duration = Duration::from_secs(1);

pub(crate) type PullRequest = oneshot::Sender<Result<Option<Receipt>>>;

#[derive(Debug, thiserror::Error)]
pub enum SyncError {
    #[error("sync already running or requested too recently")]
    Throttled,
    #[error("the requested commit is absent from this database history")]
    ReceiptMismatch,
}

#[derive(Default)]
pub(crate) struct SyncGate(Mutex<Option<Instant>>);

impl SyncGate {
    // Keep no waiter queue. Each admitted caller gets its own fresh observation.
    pub(crate) async fn run<T>(&self, action: impl Future<Output = Result<T>>) -> Result<T> {
        let mut last = self.0.try_lock().map_err(|_| SyncError::Throttled)?;
        if last.is_some_and(|at| at.elapsed() < REQUEST_INTERVAL) {
            return Err(SyncError::Throttled.into());
        }
        *last = Some(Instant::now());
        tokio::time::timeout(Duration::from_secs(30), action).await?
    }
}

async fn stored_head(db: &Database) -> Result<Option<Receipt>> {
    Ok(db.ownership_head().await?.map(|(head, _)| head))
}

async fn confirm(db: &Database, receipt: Receipt) -> Result<Receipt> {
    if db.receipt_at(receipt.revision).await? != Some(receipt) {
        return Err(SyncError::ReceiptMismatch.into());
    }
    Ok(receipt)
}

impl Cluster {
    /// Publish through the leader's committed head at admission. Later writes do not extend the wait.
    pub async fn push(&self) -> Result<Receipt> {
        self.push_request(None, false).await
    }

    /// Confirm this exact commit in storage, including after a change of leader.
    pub async fn push_through(&self, receipt: Receipt) -> Result<Receipt> {
        self.push_request(Some(receipt), false).await
    }

    pub(crate) async fn push_request(
        &self,
        requested: Option<Receipt>,
        forwarded: bool,
    ) -> Result<Receipt> {
        let state = &self.0.state;
        state
            .push_gate
            .run(async {
                let (route, head) = self.route_with_head().await?;
                match route {
                    Route::Remote(peer) => {
                        ensure!(!forwarded, "leader changed during push");
                        let mut request = self
                            .sql_client()
                            .post(peer.join("v1/push")?)
                            .header(FORWARDED, "1");
                        if let Some(receipt) = requested {
                            request = request.json(&receipt);
                        }
                        let reply = request.send().await?;
                        match reply.status() {
                            StatusCode::TOO_MANY_REQUESTS => {
                                return Err(SyncError::Throttled.into());
                            }
                            StatusCode::CONFLICT => return Err(SyncError::ReceiptMismatch.into()),
                            _ => (),
                        }
                        let confirmed: Receipt = reply.error_for_status()?.json().await?;
                        ensure!(
                            requested.is_none_or(|r| r == confirmed),
                            "leader returned a different receipt"
                        );
                        Ok(confirmed)
                    }
                    Route::Local { db, .. } => {
                        let head = head.context("missing writer head")?;
                        let target = requested.unwrap_or(head);
                        db.push_target(head, target).await
                    }
                }
            })
            .await
    }

    /// Bring this member's replica through a fresh observation of the authoritative store.
    /// The receipt can be used as a minimum revision on subsequent replica reads.
    pub async fn pull(&self) -> Result<Option<Receipt>> {
        let state = &self.0.state;
        state
            .pull_gate
            .run(async {
                let Some(target) = stored_head(&state.bucket_reader).await? else {
                    return Ok(None);
                };
                if state
                    .local_position()
                    .is_some_and(|p| p == target || p.revision > target.revision)
                {
                    return Ok(Some(target));
                }
                let (reply, done) = oneshot::channel();
                state
                    .pulls
                    .try_send(reply)
                    .map_err(|_| anyhow::anyhow!("replica sync unavailable"))?;
                let applied = done.await??.context("replica has no verified snapshot")?;
                ensure!(
                    state.local_position().is_some()
                        && (applied == target || applied.revision > target.revision),
                    "replica has not reached the requested snapshot"
                );
                Ok(Some(target))
            })
            .await
    }
}

impl Database {
    /// Flush committed writes to the configured authoritative store. An empty store returns None.
    pub async fn push(&self) -> Result<Option<Receipt>> {
        self.push_request(None).await
    }

    /// Flush and verify a particular commit, identified by both its revision and UUID.
    pub async fn push_through(&self, receipt: Receipt) -> Result<Receipt> {
        self.push_request(Some(receipt))
            .await?
            .context("empty database")
    }

    pub(crate) async fn push_request(&self, requested: Option<Receipt>) -> Result<Option<Receipt>> {
        self.publications
            .push_gate
            .run(async {
                ensure!(
                    !self.read_only && self.pinned_history.is_none(),
                    "push requires a writable database"
                );
                let Some(head) = stored_head(self).await? else {
                    if requested.is_some() {
                        return Err(SyncError::ReceiptMismatch.into());
                    }
                    return Ok(None);
                };
                self.push_target(head, requested.unwrap_or(head))
                    .await
                    .map(Some)
            })
            .await
    }

    async fn push_target(&self, head: Receipt, target: Receipt) -> Result<Receipt> {
        if target.revision > head.revision || (target.revision == head.revision && target != head) {
            return Err(SyncError::ReceiptMismatch.into());
        }
        if self.has_local_commits() {
            let synced = self.upload_through(target.revision).await?;
            ensure!(
                synced.revision >= target.revision,
                "upload stopped before requested revision"
            );
        }
        confirm(self.commit_store(), target).await
    }

    /// Refresh the published head for a direct store handle. Use Cluster::pull for a managed replica.
    pub async fn pull(&self) -> Result<Option<Receipt>> {
        self.publications
            .pull_gate
            .run(async {
                ensure!(
                    !self.read_only && self.pinned_history.is_none(),
                    "pull a replica through its cluster"
                );
                stored_head(self.commit_store()).await
            })
            .await
    }
}
