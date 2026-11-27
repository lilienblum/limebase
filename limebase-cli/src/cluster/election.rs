//! Direct peer observations authorize a live-writer takeover. The conditional
//! slot publication remains the sole authority that grants a new epoch.
use super::*;

use std::collections::HashMap;
use uuid::Uuid;

/// A challenge is valid only during this candidate's bounded observation
/// window. The receiver never compares clocks between machines.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Proposal {
    epoch: Receipt,
    incumbent: String,
    candidate: String,
    challenge: Uuid,
}

#[derive(Serialize, Deserialize)]
pub(super) struct Campaign {
    proposal: Proposal,
    majority: bool,
}

pub(super) struct BallotBox {
    proposal: Proposal,
    since: Instant,
    sampled: Instant,
    issued: Instant,
    voters: HashMap<String, Instant>,
}

impl BallotBox {
    fn fresh(&self, view: &Elected) -> bool {
        self.sampled.duration_since(self.since) >= FAILOVER
            && self.sampled.elapsed() < FAILOVER
            && Some(self.proposal.epoch) == view.epoch
            && Some(self.proposal.incumbent.as_str()) == view.leader.as_ref().map(Url::as_str)
    }

    fn record(&mut self, vote: Vote, members: &[String]) -> bool {
        if vote.members != members
            || members.binary_search(&vote.voter).is_err()
            || vote.voter == self.proposal.candidate
            || vote.voter == self.proposal.incumbent
            || vote.proposal != self.proposal
            || self.issued.elapsed() >= FAILOVER
        {
            return false;
        }
        self.voters.insert(vote.voter, self.issued + FAILOVER);
        true
    }

    fn majority(&self, members: usize) -> bool {
        // Self has directly observed the failed writer route for a full timeout.
        let votes = 1 + self
            .voters
            .values()
            .filter(|expires| **expires > Instant::now())
            .count();
        members > 1 && votes > members / 2
    }
}

#[derive(Serialize, Deserialize)]
pub(super) struct Vote {
    voter: String,
    members: Vec<String>,
    proposal: Proposal,
}

#[derive(Serialize, Deserialize)]
pub(super) struct Writer {
    node: String,
    members: Vec<String>,
    epoch: Receipt,
}

impl Shared {
    fn remote_incumbent(&self) -> Option<(Url, Receipt)> {
        let view = self.elected.borrow();
        let leader = view.leader.as_ref()?;
        (leader != &self.node).then_some((leader.clone(), view.epoch?))
    }

    async fn local_writer(&self) -> Option<Receipt> {
        let Route::Local { db, epoch } = self.route()? else {
            return None;
        };
        verify_writer_epoch(&db, epoch, TICK).await.ok()?;
        Some(epoch)
    }

    async fn peer_get<T: serde::de::DeserializeOwned>(&self, url: &Url, path: &str) -> Option<T> {
        self.client
            .get(url.join(path).ok()?)
            .bearer_auth(&self.secret)
            .timeout(TICK)
            .send()
            .await
            .ok()?
            .error_for_status()
            .ok()?
            .json()
            .await
            .ok()
    }

    async fn peer_writer(&self, url: &Url) -> Option<Receipt> {
        let writer: Writer = self.peer_get(url, "cluster/v1/writer").await?;
        (writer.node == url.as_str() && writer.members == self.members).then_some(writer.epoch)
    }

    async fn serving_writer(&self, url: &Url, epoch: Receipt) -> bool {
        if self.sql_token.get().is_some() {
            return self.probe_sql_writer(url, epoch).await;
        }
        self.peer_writer(url).await == Some(epoch)
    }

    /// A cold proxy can use an authenticated peer's verified writer role
    /// before its own authoritative history scan has reached the current epoch.
    pub(super) async fn discover_writer(&self) -> Option<Url> {
        use futures_util::{StreamExt, stream::FuturesUnordered};
        let mut probes: FuturesUnordered<_> = self
            .peers
            .iter()
            .map(|url| async move {
                let epoch = self.peer_writer(url).await?;
                if self.sql_token.get().is_some() && !self.probe_sql_writer(url, epoch).await {
                    return None;
                }
                Some(url.clone())
            })
            .collect();
        while let Some(result) = probes.next().await {
            if result.is_some() {
                return result;
            }
        }
        None
    }

    pub(super) async fn peer_status(&self, url: &Url) -> Option<PeerStatus> {
        let reply: PeerStatus = self.peer_get(url, "cluster/v1/status").await?;
        (reply.node == url.as_str()).then_some(reply)
    }

    async fn survey(&self, exclude: Option<&Url>) -> Vec<PeerStatus> {
        futures_util::future::join_all(
            self.peers
                .iter()
                .filter(|peer| Some(*peer) != exclude)
                .map(|peer| self.peer_status(peer)),
        )
        .await
        .into_iter()
        .flatten()
        .collect()
    }

    pub(super) fn campaign(&self, view: &Elected) -> Option<Campaign> {
        let mut ballots = self.ballots.lock().unwrap();
        let ballot = ballots.as_mut().filter(|ballot| ballot.fresh(view))?;
        if ballot.issued.elapsed() >= FAILOVER / 2 {
            ballot.proposal.challenge = Uuid::new_v4();
            ballot.issued = Instant::now();
        }
        Some(Campaign {
            majority: ballot.majority(self.members.len()),
            proposal: ballot.proposal.clone(),
        })
    }

    fn majority(&self, epoch: Receipt) -> bool {
        let view = self.elected.borrow();
        self.campaign(&view)
            .is_some_and(|offer| offer.proposal.epoch == epoch && offer.majority)
    }
}

impl Cluster {
    pub(crate) async fn leader_ready(&self) -> bool {
        let state = &self.0.state;
        if let Some((url, epoch)) = state.remote_incumbent() {
            state.serving_writer(&url, epoch).await
        } else if state.route().is_none() {
            state.discover_writer().await.is_some()
        } else {
            state.local_writer().await.is_some()
        }
    }
}

/// This probe runs the same authoritative epoch check as admitting forwarded
/// leader SQL. A stale router that merely names the expected leader fails it.
pub(super) async fn writer_probe(
    State(cluster): State<Cluster>,
) -> Result<Json<Writer>, StatusCode> {
    let state = &cluster.0.state;
    let epoch = state
        .local_writer()
        .await
        .ok_or(StatusCode::SERVICE_UNAVAILABLE)?;
    Ok(Json(Writer {
        node: state.node.to_string(),
        members: state.members.clone(),
        epoch,
    }))
}

/// Peers are mutually trusted replication-token holders. Check the membership,
/// voter identity, target generation and receiver-issued challenge. Replaying
/// an accepted ballot cannot extend its life past the original challenge.
pub(super) async fn vote(State(cluster): State<Cluster>, Json(vote): Json<Vote>) -> StatusCode {
    let state = &cluster.0.state;
    let view = state.elected.borrow();
    let mut ballots = state.ballots.lock().unwrap();
    let Some(ballot) = ballots.as_mut().filter(|ballot| ballot.fresh(&view)) else {
        return StatusCode::CONFLICT;
    };
    if ballot.record(vote, &state.members) {
        StatusCode::NO_CONTENT
    } else {
        StatusCode::CONFLICT
    }
}

/// Pull the candidate's challenge, then deliver a fresh vote in the same
/// direction as SQL forwarding. The candidate need not be able to initiate a
/// connection back to this voter.
async fn approve(state: &Shared, peer: &Url, leader: &Url, epoch: Receipt, sampled: Instant) {
    let Some(status) = state.peer_status(peer).await else {
        return;
    };
    let Some(offer) = status.campaign else { return };
    if status.members != state.members
        || offer.proposal.candidate != peer.as_str()
        || offer.proposal.incumbent != leader.as_str()
        || offer.proposal.epoch != epoch
        || !state.sql_ingress_ready(peer).await
        || sampled.elapsed() >= FAILOVER
    {
        return;
    }
    let vote = Vote {
        voter: state.node.to_string(),
        members: state.members.clone(),
        proposal: offer.proposal,
    };
    if let Ok(url) = peer.join("cluster/v1/vote") {
        let _ = state
            .client
            .post(url)
            .bearer_auth(&state.secret)
            .timeout(TICK)
            .json(&vote)
            .send()
            .await;
    }
}

/// Keep observing the outgoing route while a large promotion checkpoint is
/// being prepared. Votes are collected only after sustained failure.
pub(super) async fn monitor_writer(state: Arc<Shared>) {
    let mut timer = tokio::time::interval(TICK);
    timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        timer.tick().await;
        let Some((leader, epoch)) = state.remote_incumbent() else {
            *state.ballots.lock().unwrap() = None;
            continue;
        };
        if state.serving_writer(&leader, epoch).await {
            *state.ballots.lock().unwrap() = None;
            continue;
        }
        let sampled = Instant::now();
        {
            let mut ballots = state.ballots.lock().unwrap();
            if let Some(ballot) = ballots.as_mut()
                && ballot.proposal.epoch == epoch
                && ballot.proposal.incumbent == leader.as_str()
                && sampled.duration_since(ballot.sampled) < FAILOVER
            {
                ballot.sampled = sampled;
                if sampled.duration_since(ballot.since) < FAILOVER {
                    continue;
                }
            } else {
                *ballots = Some(BallotBox {
                    proposal: Proposal {
                        epoch,
                        incumbent: leader.to_string(),
                        candidate: state.node.to_string(),
                        challenge: Uuid::new_v4(),
                    },
                    since: sampled,
                    sampled,
                    issued: sampled,
                    voters: HashMap::new(),
                });
                continue;
            }
        }
        futures_util::future::join_all(
            state
                .peers
                .iter()
                .filter(|peer| **peer != leader)
                .map(|peer| approve(&state, peer, &leader, epoch, sampled)),
        )
        .await;
    }
}

async fn preferred_replacement(state: &Shared, leader: &Url, epoch: Receipt, score: u64) -> bool {
    if !state.majority(epoch) {
        return false;
    }
    if state
        .ballots
        .lock()
        .unwrap()
        .as_ref()
        .is_some_and(|ballot| ballot.since.elapsed() >= 2 * FAILOVER)
    {
        return true;
    }
    state.survey(Some(leader)).await.into_iter().all(|peer| {
        peer.members != state.members
            || !peer.campaign.is_some_and(|c| {
                c.majority
                    && c.proposal.epoch == epoch
                    && c.proposal.incumbent == leader.as_str()
                    && c.proposal.candidate == peer.node
            })
            || peer
                .latency_us
                .is_none_or(|other| (score, state.node.as_str()) <= (other, peer.node.as_str()))
    })
}

pub(super) async fn elect(state: Arc<Shared>, mut election: LeaderElection) {
    let started = Instant::now();
    let mut last_incumbent = started;
    let mut timer = tokio::time::interval(TICK);
    timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        timer.tick().await;
        let (previous, incumbent, epoch) = {
            let view = state.elected.borrow();
            (view.latency_us, view.leader.clone(), view.epoch)
        };
        if incumbent.is_some() {
            last_incumbent = Instant::now();
        }
        let result = match (previous, incumbent.as_ref(), epoch) {
            (Some(score), Some(leader), Some(epoch))
                if preferred_replacement(&state, leader, epoch, score).await =>
            {
                election
                    .replace_unreachable(epoch, async { state.majority(epoch) })
                    .await
            }
            (Some(score), None, _) if started.elapsed() >= 2 * TICK => {
                let preferred = last_incumbent.elapsed() >= FAILOVER
                    || state.survey(None).await.iter().all(|peer| {
                        peer.latency_us.is_none_or(|other| {
                            (score, state.node.as_str()) <= (other, peer.node.as_str())
                        })
                    });
                election.tick(preferred).await
            }
            _ => election.tick(false).await,
        };
        match result {
            Ok(status) => {
                let sample = status.probe_latency.as_micros().min(u64::MAX as u128) as u64;
                let latency_us = previous.map_or(sample, |prev| {
                    ((u128::from(prev) * 3 + u128::from(sample)) / 4) as u64
                });
                let leader = status.leader.and_then(|id| {
                    state
                        .peers
                        .iter()
                        .chain([&state.node])
                        .find(|url| url.as_str() == id)
                        .cloned()
                });
                state.elected.send_replace(Elected {
                    leader,
                    epoch: status.epoch,
                    writer: status.writer.zip(status.epoch),
                    latency_us: Some(latency_us),
                    last_sample: Some(Instant::now()),
                });
            }
            Err(err) => {
                state.elected.send_replace(Elected::default());
                eprintln!("Cluster election: {err}");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn repeated_or_stale_votes_cannot_supply_a_majority() {
        let members: Vec<String> = ["a", "b", "c", "d", "e"].map(str::to_string).into();
        let now = Instant::now();
        let proposal = Proposal {
            epoch: Receipt {
                revision: 42,
                id: Uuid::new_v4(),
            },
            incumbent: "a".into(),
            candidate: "c".into(),
            challenge: Uuid::new_v4(),
        };
        let mut ballots = BallotBox {
            proposal: proposal.clone(),
            since: now - FAILOVER,
            sampled: now,
            issued: now,
            voters: HashMap::new(),
        };
        let vote = |voter: &str| Vote {
            voter: voter.into(),
            members: members.clone(),
            proposal: proposal.clone(),
        };
        assert!(ballots.record(vote("b"), &members));
        assert!(ballots.record(vote("b"), &members));
        for invalid in ["a", "c", "unknown"] {
            assert!(!ballots.record(vote(invalid), &members));
        }
        let mut stale = vote("d");
        stale.proposal.epoch.id = Uuid::new_v4();
        assert!(!ballots.record(stale, &members));
        let mut mismatch = vote("d");
        mismatch.members.pop();
        assert!(!ballots.record(mismatch, &members));
        assert!(!ballots.majority(5));
        assert!(ballots.record(vote("d"), &members));
        assert!(ballots.majority(5));
        ballots.proposal.challenge = Uuid::new_v4();
        assert!(!ballots.record(vote("e"), &members));
        for expiry in ballots.voters.values_mut() {
            *expiry = Instant::now();
        }
        assert!(!ballots.majority(5));
    }
}
