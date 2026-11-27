//! One heartbeat object per writer epoch. The epoch transfer in the commit log
//! grants ownership. Heartbeats only advertise the owner and detect silence.
use std::time::{Duration, Instant};

use object_store::path::Path;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{Database, Error, Receipt, Result};

/// The result of one successful observation. A missing leader indicates an election.
pub struct ElectionStatus {
    /// Address advertised by the current owner. Check against the configured peers before use.
    pub leader: Option<String>,
    /// Last observed ownership generation in the authoritative commit log.
    pub epoch: Option<Receipt>,
    /// Present only on the process which successfully acquired this epoch.
    pub writer: Option<Database>,
    /// Round-trip time for a small object request to the authoritative store.
    pub probe_latency: Duration,
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
struct Heartbeat {
    node: String,
    nonce: Uuid,
}

/// The original single-database election protocol. For a deployment serving
/// one or more databases with one shared lease, use [`crate::ClusterElection`].
/// Stop existing election drivers before switching protocols.
///
/// Drive this once per heartbeat interval on every node, including followers.
/// Give `preferred` to the reachable candidate with the best recent bucket latency.
/// Conflicting preferences are safe: both candidates contend for the same fenced epoch.
///
/// Followers time silence on their own monotonic clocks. A paused writer can
/// briefly overlap with a takeover attempt, but only the commit-log epoch can
/// authorize writes. Steady-state followers only fetch the small heartbeat.
pub struct LeaderElection {
    db: Database,
    node: String,
    timeout: Duration,
    epoch: Option<Receipt>,
    owns_epoch: bool,
    heartbeat: Option<Heartbeat>,
    last_change: Instant,
}

impl LeaderElection {
    /// Open an election for one authoritative database. Restarting at the same
    /// address creates a follower until it can win a new generation.
    pub fn new(authority: Database, node: String, timeout: Duration) -> Result<Self> {
        if authority.is_read_only() {
            return Err(Error::ReadOnly);
        }
        if node.trim().is_empty() || node.len() > 2048 || timeout.is_zero() {
            return Err(Error::Invalid("invalid election address or timeout".into()));
        }
        Ok(Self {
            db: authority,
            node,
            timeout,
            epoch: None,
            owns_epoch: false,
            heartbeat: None,
            last_change: Instant::now(),
        })
    }

    fn observe_epoch(&mut self, epoch: Option<Receipt>) {
        if self.epoch != epoch {
            self.epoch = epoch;
            self.owns_epoch = false;
            self.heartbeat = None;
            self.last_change = Instant::now();
        }
    }

    fn heartbeat_path(&self, epoch: Receipt) -> Path {
        self.db
            .prefix
            .child("cluster")
            .child("v1")
            .child(epoch.id.to_string())
    }

    async fn heartbeat(&self, epoch: Receipt) -> Result<Option<Heartbeat>> {
        let object = match self.db.store.get(&self.heartbeat_path(epoch)).await {
            Ok(object) => object,
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            Err(err) => return Err(err.into()),
        };
        if object.meta.size > 16 * 1024 {
            return Err(Error::Invalid("oversized cluster heartbeat".into()));
        }
        serde_json::from_slice(&object.bytes().await?)
            .map(Some)
            .map_err(|err| Error::Invalid(format!("cluster heartbeat: {err}")))
    }

    fn status(&self, live: bool, probe_latency: Duration) -> ElectionStatus {
        ElectionStatus {
            leader: self
                .heartbeat
                .as_ref()
                .filter(|_| live)
                .map(|h| h.node.clone()),
            epoch: self.epoch,
            writer: self
                .epoch
                .filter(|_| self.owns_epoch && live)
                .map(|e| self.db.clone().with_primary_epoch(e)),
            probe_latency,
        }
    }

    async fn renew(&mut self, epoch: Receipt) -> Result<ElectionStatus> {
        let beat = Heartbeat {
            node: self.node.clone(),
            nonce: Uuid::new_v4(),
        };
        let bytes = serde_json::to_vec(&beat).map_err(|err| Error::Invalid(err.to_string()))?;
        // A late PUT by a paused or fenced process cannot overwrite a successor's address.
        let start = Instant::now();
        self.db
            .store
            .put(&self.heartbeat_path(epoch), bytes.into())
            .await?;
        let latency = start.elapsed();
        self.heartbeat = Some(beat);
        self.last_change = Instant::now();
        Ok(self.status(true, latency))
    }

    /// Probe storage and maintain or acquire leadership. After a storage error
    /// the caller should suspend leader routing and retry. Publishing database
    /// changes still verifies the epoch independently of this loop.
    pub async fn tick(&mut self, preferred: bool) -> Result<ElectionStatus> {
        self.drive(preferred, None, async { false }).await
    }

    /// Contest a live incumbent only for the specified generation. The caller
    /// must establish that a majority of its fixed membership cannot reach the
    /// writer and can reach this candidate. Poll `confirm` for fresh majority
    /// approval after preparing the checkpoint, immediately before publication.
    pub async fn replace_unreachable(
        &mut self,
        expected: Receipt,
        confirm: impl Future<Output = bool>,
    ) -> Result<ElectionStatus> {
        self.drive(false, Some(expected), confirm).await
    }

    async fn drive(
        &mut self,
        preferred: bool,
        replacement: Option<Receipt>,
        confirm: impl Future<Output = bool>,
    ) -> Result<ElectionStatus> {
        if self.epoch.is_none() || self.owns_epoch {
            let current = self.db.cluster_epoch().await?;
            self.observe_epoch(current);
        }
        if let Some(epoch) = self.epoch.filter(|_| self.owns_epoch) {
            return self.renew(epoch).await;
        }

        let start = Instant::now();
        let beat = if let Some(epoch) = self.epoch {
            self.heartbeat(epoch).await?
        } else {
            // A database may have data even before its first ownership transfer.
            // Time a single small request during candidate discovery as well.
            match self.db.store.head(&self.db.record_path(1)).await {
                Ok(_) | Err(object_store::Error::NotFound { .. }) => {}
                Err(err) => return Err(err.into()),
            }
            None
        };
        let latency = start.elapsed();
        if beat != self.heartbeat {
            self.heartbeat = beat;
            self.last_change = Instant::now();
        }
        let live = self.epoch.is_some() && self.last_change.elapsed() < self.timeout;
        let replace = replacement.is_some() && replacement == self.epoch;
        if live && !replace {
            return Ok(self.status(true, latency));
        }

        // A successor can be alive in a new generation even if the heartbeat
        // we're watching has gone silent. Inspect the commit log before racing.
        if self.epoch.is_some() {
            let current = self.db.cluster_epoch().await?;
            if current != self.epoch {
                self.observe_epoch(current);
                return Ok(self.status(false, latency));
            }
        }
        if preferred || replace {
            let transfer = async {
                let pending = self.db.prepare_epoch_transfer(self.epoch).await?;
                // Reading history and uploading a checkpoint can outlive the
                // voters' observations. Only the following slot PUT fences.
                if replace && !confirm.await {
                    return Ok(None);
                }
                // A paused incumbent may have resumed during recovery. A
                // silence-only campaign has no authorization to replace it.
                if !replace && let Some(epoch) = self.epoch {
                    let current = self.heartbeat(epoch).await?;
                    if current != self.heartbeat {
                        self.heartbeat = current;
                        self.last_change = Instant::now();
                        return Ok(None);
                    }
                }
                pending.publish().await.map(Some)
            };
            match transfer.await {
                Ok(Some(epoch)) => {
                    self.observe_epoch(Some(epoch));
                    self.owns_epoch = true;
                    return self.renew(epoch).await;
                }
                Err(Error::Fenced { current, .. }) => self.observe_epoch(current),
                // A busy incumbent can publish another transaction first. Keep
                // advertising it while the caller gathers fresh observations.
                Ok(None) | Err(Error::Conflict(_)) => {}
                Err(err) => return Err(err),
            }
        }
        Ok(self.status(
            self.epoch.is_some() && self.last_change.elapsed() < self.timeout,
            latency,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::local::LocalFileSystem;
    use std::sync::Arc;

    fn expire(election: &mut LeaderElection) {
        election.last_change = Instant::now() - election.timeout;
    }

    #[tokio::test]
    async fn competing_promotions_preserve_commits_and_fence_the_departed_owner() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let store = Arc::new(LocalFileSystem::new_with_prefix(dir.path())?);
        let open = |name: &str| {
            LeaderElection::new(
                Database::new(store.clone(), Path::from("notes"), [42; 32]),
                name.into(),
                Duration::from_secs(30),
            )
        };
        let mut lax = open("lax")?;
        let mut tko = open("tko")?;
        let (a, b) = tokio::join!(lax.tick(true), tko.tick(true));
        let (a, b) = (a?, b?);
        assert_ne!(a.writer.is_some(), b.writer.is_some());
        let (mut leader, mut follower, first) = if let Some(writer) = a.writer {
            (lax, tko, writer)
        } else {
            (tko, lax, b.writer.unwrap())
        };
        first
            .execute("CREATE TABLE notes AS SELECT 42 AS answer", ())
            .await?;
        let original_epoch = leader.epoch;
        // A faster candidate leaves a responsive incumbent alone.
        for _ in 0..3 {
            assert!(leader.tick(false).await?.writer.is_some());
            let status = follower.tick(true).await?;
            assert_eq!(status.leader.as_ref(), Some(&leader.node));
            assert_eq!(status.epoch, original_epoch);
            assert!(status.writer.is_none());
        }
        let pending = first.begin().await?;
        pending.execute("UPDATE notes SET answer = 0", ()).await?;
        expire(&mut follower);
        let promoted = follower.tick(true).await?;
        assert_ne!(promoted.epoch, original_epoch);
        let next = promoted.writer.unwrap();
        assert!(matches!(pending.commit().await, Err(Error::Conflict(_))));
        assert!(matches!(
            first.execute("UPDATE notes SET answer = 0", ()).await,
            Err(Error::Fenced { .. })
        ));
        let tx = next.begin().await?;
        let mut rows = tx.query("SELECT answer FROM notes", ()).await?;
        assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 42);
        let status = leader.tick(true).await?;
        assert!(status.writer.is_none());
        assert_eq!(status.leader.as_ref(), Some(&follower.node));
        assert_eq!(status.epoch, promoted.epoch);
        Ok(())
    }

    #[tokio::test]
    async fn live_takeover_rechecks_approval_and_retries_publication_conflicts() -> Result<()> {
        let db = Database::new(
            Arc::new(object_store::memory::InMemory::new()),
            Path::from("contested"),
            [8; 32],
        );
        let open =
            |node: &str| LeaderElection::new(db.clone(), node.into(), Duration::from_secs(30));
        let mut incumbent = open("first")?;
        let mut candidate = open("second")?;
        let status = incumbent.tick(true).await?;
        let original = status.epoch.unwrap();
        let writer = status.writer.unwrap();
        candidate.tick(false).await?;
        // A recovered route withdraws authorization while the candidate
        // prepares the checkpoint. No ownership record is published.
        let aborted = candidate
            .replace_unreachable(original, async { false })
            .await?;
        assert_eq!(aborted.leader.as_deref(), Some("first"));
        assert_eq!(db.cluster_epoch().await?, Some(original));
        // A concurrent acknowledged commit wins the exact slot prepared for
        // promotion. Its data must be included in the next transfer attempt.
        let conflict = candidate
            .replace_unreachable(original, async {
                writer
                    .execute("CREATE TABLE notes AS SELECT 7 AS n", ())
                    .await
                    .unwrap();
                true
            })
            .await?;
        assert_eq!(conflict.leader.as_deref(), Some("first"));
        assert!(conflict.writer.is_none());
        let promoted = candidate
            .replace_unreachable(original, async { true })
            .await?;
        let tx = promoted.writer.unwrap().begin().await?;
        assert_eq!(
            tx.query("SELECT n FROM notes", ())
                .await?
                .next()
                .await?
                .unwrap()
                .get::<i64>(0)?,
            7
        );

        // Approval of the former incumbent carries no weight in its successor's epoch.
        let mut other = open("third")?;
        let stale = other
            .replace_unreachable(original, async { panic!("stale vote") })
            .await?;
        assert!(stale.writer.is_none());
        assert_eq!(stale.epoch, promoted.epoch);
        Ok(())
    }

    #[tokio::test]
    async fn restart_and_silent_generations_never_inherit_someone_elses_epoch() -> Result<()> {
        let db = Database::new(
            Arc::new(object_store::memory::InMemory::new()),
            Path::from("notes"),
            [3; 32],
        );
        let open =
            || LeaderElection::new(db.clone(), "same-address".into(), Duration::from_secs(30));
        let mut before = open()?;
        let first = before.tick(true).await?.epoch;
        let mut restarted = open()?;
        let status = restarted.tick(true).await?;
        assert_eq!(status.epoch, first);
        assert_eq!(status.leader.as_deref(), Some("same-address"));
        assert!(status.writer.is_none());
        // A candidate crashed just after the transfer, before announcing its address.
        let silent = db.promote(first).await?;
        expire(&mut restarted);
        let changed = restarted.tick(true).await?;
        assert_eq!(changed.epoch, Some(silent));
        assert!(changed.leader.is_none() && changed.writer.is_none());
        assert!(restarted.tick(true).await?.writer.is_none());
        expire(&mut restarted);
        let recovered = restarted.tick(true).await?;
        assert!(recovered.writer.is_some());
        assert_ne!(recovered.epoch, Some(silent));
        assert!(before.tick(true).await?.writer.is_none());
        Ok(())
    }
}
