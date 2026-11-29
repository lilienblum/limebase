//! Voting windows and the coordinator election loop.

use std::{collections::HashMap, sync::Arc, time::Instant};

use futures_util::{StreamExt, stream};
use reqwest::Url;
use tokio::sync::watch;
use uuid::Uuid;

use super::{BallotBox, Control, Elected, FAILOVER, Proposal, TICK, Vote};
use crate::{ClusterElection, Receipt, cluster::discovery};

/// Pull the candidate's challenge, then deliver a fresh vote in the same
/// direction as SQL forwarding. The candidate need not be able to initiate a
/// connection back to this voter.
#[derive(Clone, PartialEq, Eq)]
struct FailureWindow {
    epoch: Receipt,
    version: Receipt,
    leader: Url,
    since: Instant,
}

async fn approve(state: &Control, peer: &Url, window: &FailureWindow) -> Option<u64> {
    let status = state.peer_status(peer).await?;
    if status.leaving {
        return None;
    }
    let offer = status.campaign?;
    let directory = state.authoritative_directory()?;
    if !state.is_active_voter(&directory)
        || offer.proposal.directory != directory.version
        || !directory
            .members
            .get(&status.id)
            .is_some_and(|member| member.voter && member.address.as_deref() == Some(peer.as_str()))
        || offer.proposal.candidate != peer.as_str()
        || offer.proposal.incumbent != window.leader.as_str()
        || offer.proposal.epoch != window.epoch
        || directory.version != window.version
        || !state.sql_ingress_ready(&state.probe_url(peer)).await
    {
        return None;
    }
    // A probe can complete after a healthy sample, membership change or
    // generation transfer. Check the exact local failure window again.
    {
        let view = state.elected.borrow();
        if !state.ballots.lock().unwrap().as_ref().is_some_and(|b| {
            b.fresh(&view)
                && b.since == window.since
                && b.proposal.directory == window.version
                && b.proposal.epoch == window.epoch
        }) || !state
            .authoritative_directory()
            .is_some_and(|d| d.version == window.version)
        {
            return None;
        }
    }
    let vote = Vote {
        voter: state.id,
        proposal: offer.proposal,
    };
    let url = peer.join("cluster/v1/vote").ok()?;
    state
        .client
        .post(url)
        .bearer_auth(&state.secret)
        .timeout(TICK)
        .json(&vote)
        .send()
        .await
        .ok()?
        .error_for_status()
        .ok()?;
    status.latency_us
}

/// Keep observing the outgoing route while a large promotion checkpoint is
/// being prepared. Votes are collected only after sustained failure.
pub(in crate::cluster) async fn monitor_writer(state: Arc<Control>) {
    let (windows, current) = watch::channel(None);
    tokio::join!(
        observe_writer(&state, windows),
        vote_in_windows(&state, current)
    );
}

async fn observe_writer(state: &Control, windows: watch::Sender<Option<FailureWindow>>) {
    let mut hints = state.hints.subscribe();
    let mut timer = tokio::time::interval(TICK);
    timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! { _ = timer.tick() => (), _ = hints.changed() => () }
        let next = sample_failure(state).await;
        windows.send_if_modified(|current| {
            let changed = *current != next;
            *current = next;
            changed
        });
    }
}

async fn sample_failure(state: &Control) -> Option<FailureWindow> {
    let incumbent = state.remote_incumbent();
    let directory = state.authoritative_directory();
    let failed = match (&incumbent, &directory) {
        (Some((leader, epoch)), Some(d)) if state.is_active_voter(d) => {
            !state.serving_coordinator(leader, *epoch).await
        }
        // A disconnected stream still checks the current peer on learners.
        (Some((leader, epoch)), _) => {
            state.serving_coordinator(leader, *epoch).await;
            false
        }
        _ => false,
    };
    let mut ballots = state.ballots.lock().unwrap();
    if !failed {
        *ballots = None;
        return None;
    }
    let (leader, epoch) = incumbent?;
    let version = directory?.version;
    let sampled = Instant::now();
    if let Some(b) = ballots.as_mut()
        && b.proposal.epoch == epoch
        && b.proposal.directory == version
        && b.proposal.incumbent == leader.as_str()
        && sampled.duration_since(b.sampled) < FAILOVER
    {
        b.sampled = sampled;
        return (sampled.duration_since(b.since) >= FAILOVER).then_some(FailureWindow {
            epoch,
            version,
            leader,
            since: b.since,
        });
    }
    *ballots = Some(BallotBox {
        proposal: Proposal {
            epoch,
            directory: version,
            incumbent: leader.to_string(),
            candidate: state.node.to_string(),
            challenge: Uuid::new_v4(),
        },
        since: sampled,
        sampled,
        issued: sampled,
        voters: HashMap::new(),
    });
    None
}

async fn vote_in_windows(state: &Control, mut windows: watch::Receiver<Option<FailureWindow>>) {
    loop {
        let window = windows.borrow_and_update().clone();
        if let Some(window) = window {
            tokio::select! {
                _ = windows.changed() => continue,
                _ = canvass(state, &window) => (),
            }
        }
        let _ = windows.changed().await;
    }
}

// Keep looking for all eligible candidates even if an entire batch times out.
// Refresh the best available candidate's approval during long sweeps. Incoming
// ballots and incumbent sampling remain independent of both sets of probes.
async fn canvass(state: &Control, window: &FailureWindow) {
    let Some(directory) = state
        .authoritative_directory()
        .filter(|d| d.version == window.version)
    else {
        return;
    };
    let mut peers: Vec<_> = directory
        .members
        .iter()
        .filter(|(id, m)| **id != state.id && m.voter)
        .filter_map(|(_, m)| Url::parse(m.address.as_deref()?).ok())
        .filter(|peer| peer != &window.leader)
        .collect();
    peers.sort();
    let split = peers.partition_point(|p| p < &state.node);
    peers.rotate_left(split);
    peers.sort_by_key(|peer| state.leader_rank(peer));
    let best = std::sync::Mutex::new(None::<(usize, u64, Url)>);
    let sweep = async {
        loop {
            let mut checks = stream::iter(peers.clone())
                .map(|peer| async move {
                    let score = approve(state, &peer, window).await?;
                    Some((state.leader_rank(&peer), score, peer))
                })
                .buffer_unordered(8);
            while let Some(result) = checks.next().await {
                if let Some(candidate) = result {
                    let mut best = best.lock().unwrap();
                    if best.as_ref().is_none_or(|current| &candidate < current) {
                        *best = Some(candidate);
                    }
                }
            }
            tokio::time::sleep(TICK).await;
        }
    };
    let renew = async {
        loop {
            tokio::time::sleep(TICK).await;
            let preferred = best.lock().unwrap().clone();
            if let Some((_, _, peer)) = preferred
                && approve(state, &peer, window).await.is_none()
            {
                let mut best = best.lock().unwrap();
                if best
                    .as_ref()
                    .is_some_and(|(_, _, current)| *current == peer)
                {
                    *best = None;
                }
            }
        }
    };
    tokio::join!(sweep, renew);
}

async fn preferred_replacement(
    state: &Control,
    leader: &Url,
    epoch: Receipt,
    version: Receipt,
    score: u64,
) -> bool {
    if !state.majority(epoch, version) {
        return false;
    }
    let Some(since) = state.ballots.lock().unwrap().as_ref().map(|b| b.since) else {
        return false;
    };
    state
        .preferred_candidate(Some(leader), since + 2 * FAILOVER, score, |peer| {
            peer.directory_version == Some(version)
                && peer.campaign.is_some_and(|c| {
                    c.majority
                        && c.proposal.epoch == epoch
                        && c.proposal.incumbent == leader.as_str()
                        && c.proposal.candidate == peer.node
                })
        })
        .await
}

// Move the final regular poll to expiry rather than polling just before it.
// The fresh bucket read will see any renewal before the node can campaign.
pub(super) fn next_probe_at(scheduled: Instant, expiry: Option<Instant>) -> Instant {
    expiry
        .filter(|deadline| (scheduled..scheduled + TICK).contains(deadline))
        .unwrap_or(scheduled)
}

pub(in crate::cluster) async fn elect(state: Arc<Control>, mut election: ClusterElection) {
    let started = Instant::now();
    let mut last_incumbent = started;
    let mut vacancy_since = None;
    let mut hints = state.hints.subscribe();
    let mut next_probe = started;
    loop {
        let due = next_probe_at(next_probe, election.incumbent_deadline());
        tokio::select! {
            _ = tokio::time::sleep_until(due.into()) => next_probe = Instant::now() + TICK,
            _ = hints.changed() => (),
        }
        let (previous, incumbent, epoch) = {
            let view = state.elected.borrow();
            (view.latency_us, view.leader.clone(), view.epoch)
        };
        if incumbent.is_some() {
            last_incumbent = Instant::now();
        }
        let directory = state.authoritative_directory().map(|d| d.version);
        // A stalled request must not keep the controller asleep after the
        // authority recovers. A candidate also needs time for peer preference.
        let budget = if incumbent.as_ref() == Some(&state.node) {
            FAILOVER
        } else {
            3 * FAILOVER
        };
        let tick = async {
            match (previous, incumbent.as_ref(), epoch, directory) {
                _ if state.quorum.is_some() => {
                    let active = state.quorum.as_ref().and_then(|store| store.active());
                    election
                        .tick_quorum(active.and_then(|node| node.leader_term()))
                        .await
                }
                _ if state.single_node => election.tick(true).await,
                (Some(score), Some(leader), Some(epoch), Some(version))
                    if preferred_replacement(&state, leader, epoch, version, score).await =>
                {
                    election
                        .replace_unreachable(epoch, version, async {
                            state.majority(epoch, version)
                        })
                        .await
                }
                (Some(score), _, _, _)
                    if started.elapsed() >= 2 * TICK
                        && !state.leaving.load(std::sync::atomic::Ordering::Acquire) =>
                {
                    election
                        .tick_if_preferred(async {
                            let since = if state.preferred_leaders.is_empty() {
                                last_incumbent
                            } else {
                                *vacancy_since.get_or_insert_with(Instant::now)
                            };
                            state
                                .preferred_candidate(None, since + FAILOVER, score, |_| true)
                                .await
                        })
                        .await
                }
                _ => election.tick(false).await,
            }
        };
        let result = tokio::time::timeout(budget, tick)
            .await
            .unwrap_or_else(|_| {
                Err(
                    std::io::Error::new(std::io::ErrorKind::TimedOut, "election request timed out")
                        .into(),
                )
            });
        match result {
            Ok(status) => {
                if status.leader.is_some() {
                    vacancy_since = None;
                }
                let sample = status.probe_latency.as_micros().min(u64::MAX as u128) as u64;
                let latency_us = previous.map_or(sample, |prev| {
                    ((u128::from(prev) * 3 + u128::from(sample)) / 4) as u64
                });
                state.observe_directory(status.directory);
                let leader = status.leader.and_then(|id| {
                    let mut url = Url::parse(&id).ok()?;
                    discovery::normalize(&mut url).ok()?;
                    Some(url)
                });
                state.update_role(Elected {
                    leader,
                    epoch: status.epoch,
                    leadership: status.leadership,
                    latency_us: Some(latency_us),
                    last_sample: Some(Instant::now()),
                });
            }
            Err(err) => {
                state.update_role(Elected::default());
                state
                    .authority_root
                    .warn(module_path!(), format_args!("Cluster election: {err}"));
            }
        }
    }
}
