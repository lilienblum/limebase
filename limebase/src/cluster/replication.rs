//! Database adoption, replica recovery and background replication.

use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::{Context, Result};
use tokio::sync::watch;

use super::{DatabaseRole, IDLE_INTERVAL, Route, Shared, TICK, stream};
use crate::{Database, ReadReplica};

// A slow database recovers in its own task. Changes of the node lease cancel
// pending recovery and remove old routes before another grant can be installed.
pub(super) async fn adopt(state: Arc<Shared>, authority: Database) {
    let mut roles = state.control().elected.subscribe();
    loop {
        let (leader, epoch, lease) = {
            let view = roles.borrow_and_update();
            (
                view.leader.as_ref().map(|url| state.database_url(url)),
                view.epoch,
                view.leadership.clone(),
            )
        };
        state.elected.send_replace(DatabaseRole {
            leader: leader.clone(),
            epoch,
            writer: None,
            adoption_failed: false,
        });
        if let Some(lease) = lease {
            let recover = async {
                // An old SQL session must stay fenced even if this same bucket
                // term is later re-adopted after a transient election failure.
                let incarnation = Arc::new(());
                // A live owner can be replaced by a quorum. Its last successful
                // renewal may still authorize local I/O for one bounded interval.
                if state.writer_root.is_some() && lease.epoch().revision > 1 {
                    tokio::time::sleep(super::LOCAL_GRANT).await;
                }
                let mut delay = TICK;
                loop {
                    // Adoption still verifies against the bucket. Once fenced,
                    // this writer can reuse the same local bytes as replica SQL.
                    let writer = match &state.writer_root {
                        Some(root) => {
                            let control = Arc::downgrade(&state.coordinator.0.state);
                            let active = Arc::downgrade(&incarnation);
                            let term = lease.epoch();
                            let guarded = lease.clone().with_local_admission(Arc::new(move || {
                                active.upgrade().is_some()
                                    && control
                                        .upgrade()
                                        .is_some_and(|control| control.admits_local(term))
                            }));
                            match authority.clone().with_replica_cache(&state.local) {
                                Ok(db)
                                    if state.control().durability
                                        == super::CommitDurability::Local =>
                                {
                                    guarded.adopt_local(&db, root).await
                                }
                                Ok(db) => guarded.adopt_after_draining(&db, root).await,
                                Err(err) => Err(err),
                            }
                        }
                        None => lease.adopt(&authority).await.and_then(|(db, epoch)| {
                            Ok((db.with_replica_cache(&state.local)?, epoch))
                        }),
                    };
                    match writer {
                        Ok(writer) => {
                            if writer.0.has_local_commits() {
                                *state.last_local_writer.lock().unwrap() = Some(writer.0.clone());
                            }
                            state.elected.send_replace(DatabaseRole {
                                leader,
                                epoch,
                                writer: Some(writer.clone()),
                                adoption_failed: false,
                            });
                            if writer.0.has_local_commits() {
                                sync_bucket(&writer.0).await;
                            }
                            break;
                        }
                        Err(err) => {
                            state.elected.send_if_modified(|view| {
                                !std::mem::replace(&mut view.adoption_failed, true)
                            });
                            eprintln!(
                                "Could not acquire database {}: {err}",
                                authority.storage_prefix()
                            );
                            retry_after(&mut delay).await;
                        }
                    }
                }
            };
            tokio::select! {
                biased;
                _ = roles.changed() => continue,
                _ = recover => (),
            }
        }
        let _ = roles.changed().await;
    }
}

// The on-disk log owns pending work. Notifications only shorten the interval
// before an upload; coalesced notifications and restarts lose no queued slots.
async fn sync_bucket(writer: &Database) {
    let mut commits = writer.subscribe_publications();
    let mut delay = TICK;
    loop {
        commits.borrow_and_update();
        if let Err(err) = writer.flush_local_commits().await {
            eprintln!("Bucket sync paused for {}: {err}", writer.storage_prefix());
            retry_after(&mut delay).await;
            continue;
        }
        delay = TICK;
        // A cancelled local append may have landed without waking this task.
        let _ = tokio::time::timeout(IDLE_INTERVAL, commits.changed()).await;
    }
}

// Keep disk availability independent of a pending peer request or bucket
// operation. An idle, fully caught-up replica can lose its disk as well.
pub(super) async fn monitor_local_storage(state: Arc<Shared>) {
    let mut ticks = tokio::time::interval(IDLE_INTERVAL);
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        ticks.tick().await;
        state.local_reads.sweep();
        state.bucket_reads.sweep();
        let position = *state.position.borrow();
        if let Some(position) = position {
            *state.local_probe_started.lock().unwrap() = Some(Instant::now());
            let _ = state.local.check_replica_storage(position).await;
            *state.local_probe_started.lock().unwrap() = None;
        }
    }
}

async fn retry_after(delay: &mut Duration) {
    tokio::time::sleep(*delay).await;
    *delay = (*delay * 2).min(IDLE_INTERVAL);
}

pub(super) async fn warm_seed(state: Arc<Shared>) {
    let mut position = state.position.subscribe();
    if position.wait_for(Option::is_some).await.is_err() {
        return;
    }
    // Give the first SQL requests a head start on an empty disk. Both roles
    // keep this same local replica, including through election and failover.
    tokio::time::sleep(TICK).await;
    let mut delay = TICK;
    let mut progress = crate::ReplicaWarmup::new(&state.local);
    loop {
        let Ok(permit) = state.control().seed_download.acquire().await else {
            return;
        };
        let result = progress.download().await;
        drop(permit);
        match result {
            Ok(()) => break,
            Err(err) => {
                eprintln!("Seed download paused for {}: {err}", state.node);
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(Duration::from_secs(60));
            }
        }
    }
    state
        .seed_download_complete
        .store(true, std::sync::atomic::Ordering::Release);
}

pub(super) async fn replicate(
    state: Arc<Shared>,
    authority: Database,
    mut pulls: tokio::sync::mpsc::Receiver<super::sync::PullRequest>,
) {
    let mut commits = authority.subscribe_publications();
    let mut roles = state.elected.subscribe();
    let mut delay = TICK;
    let mut replica = loop {
        // The durable checkpoint can initialize a replica before discovery
        // finds a reachable peer.
        let open = async {
            let mut replica = ReadReplica::resume_cluster(&authority, state.local.clone()).await?;
            state.position.send_replace(replica.position());
            let result = replica.catch_up_from(&authority).await;
            state.position.send_replace(replica.position());
            result?;
            crate::Result::Ok(replica)
        };
        match open.await {
            Ok(replica) => break replica,
            Err(err) => {
                eprintln!("Cannot verify local replica: {err}");
                retry_after(&mut delay).await;
            }
        }
    };
    loop {
        let follow = async {
            let elected = {
                let view = roles.borrow_and_update();
                view.route(&state.node).zip(view.epoch)
            };
            let Some((route, epoch)) = elected else {
                let _ = roles.changed().await;
                return;
            };
            // A paused peer or bucket read can hold a feed open after failover.
            // Applying a frame is restartable from the replica's durable cursor.
            let before = replica.position();
            let result = tokio::select! {
                biased;
                _ = roles.wait_for(|view| view.ends_replication(&route, epoch)) => return,
                result = advance(&state, &authority, &route, &mut commits, &mut replica) => result,
            };
            if result.is_ok() || replica.position() != before {
                delay = TICK;
            }
            if let Err(err) = result {
                if matches!(route, Route::Remote(_)) {
                    state.control().hint();
                    // A disconnected or out-of-date peer cannot fill a gap. Use
                    // the durable log, then subscribe from our last verified slot.
                    if let Err(catchup) = replica.catch_up_from(&authority).await {
                        eprintln!("Bucket catch-up paused for {}: {catchup}", state.node);
                    }
                    state.position.send_replace(replica.position());
                }
                eprintln!(
                    "Cluster replication paused at {:?}: {err:#}",
                    replica.position()
                );
                retry_after(&mut delay).await;
            }
        };
        tokio::select! {
            biased;
            Some(mut reply) = pulls.recv() => {
                // One task owns the mutable replica cursor. Resume its normal stream
                // from the last installed slot even if the requester disconnects.
                let result = tokio::select! {
                    biased;
                    _ = reply.closed() => None,
                    result = replica.catch_up_from(&authority) => Some(result),
                };
                state.position.send_replace(replica.position());
                if let Some(result) = result {
                    let _ = reply.send(result.map_err(Into::into));
                }
            }
            _ = follow => (),
        }
    }
}

async fn advance(
    state: &Shared,
    authority: &Database,
    route: &Route,
    commits: &mut watch::Receiver<()>,
    replica: &mut ReadReplica,
) -> Result<()> {
    if replica.position().is_none() {
        let position = replica
            .seed_from(authority)
            .await?
            .context("waiting for a database checkpoint")?;
        state.position.send_replace(Some(position));
        return Ok(());
    }
    match route {
        Route::Remote(_) if state.control().single_node => {
            tokio::time::sleep(IDLE_INTERVAL).await;
            Ok(())
        }
        Route::Remote(url) => stream::follow(state, url, replica).await,
        Route::Local { db, .. } => {
            commits.borrow_and_update();
            let after = replica.position();
            // A follower's durable history must survive a lost writer disk.
            // Advance this stream only through commits confirmed in the bucket.
            if db
                .synced_local_position()
                .is_some_and(|synced| after.is_some_and(|r| r.revision >= synced.revision))
            {
                let _ = commits.changed().await;
                return Ok(());
            }
            if let Some(change) = db.change_for_local_mirror(after).await? {
                let position = replica.apply_change(change.clone()).await?;
                state.feed_cache.remember(after, change);
                state.position.send_replace(Some(position));
            } else if after.map_or(0, |p| p.revision) < authority.attempted_revision() {
                // A cancelled or unconfirmed slot PUT may still become visible.
                let _ = tokio::time::timeout(IDLE_INTERVAL, commits.changed()).await;
            } else {
                let _ = commits.changed().await;
            }
            Ok(())
        }
    }
}
