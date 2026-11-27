//! Direct peer observations authorize a live-writer takeover. The conditional
//! lease update grants one node generation for the deployment.
use super::*;

use futures_util::{StreamExt, stream};
use std::collections::HashMap;

/// A challenge is valid only during this candidate's bounded observation
/// window. The receiver never compares clocks between machines.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Proposal {
    epoch: Receipt,
    directory: Receipt,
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
    voters: HashMap<Uuid, Instant>,
}

impl BallotBox {
    fn fresh(&self, view: &Elected) -> bool {
        self.sampled.duration_since(self.since) >= FAILOVER
            && self.sampled.elapsed() < FAILOVER
            && Some(self.proposal.epoch) == view.epoch
            && Some(self.proposal.incumbent.as_str()) == view.leader.as_ref().map(Url::as_str)
    }

    fn record(&mut self, vote: Vote, directory: &ClusterDirectory) -> bool {
        let Some(address) = directory
            .members
            .get(&vote.voter)
            .filter(|m| m.voter)
            .and_then(|m| m.address.as_ref())
        else {
            return false;
        };
        if directory.version != self.proposal.directory
            || address == &self.proposal.candidate
            || address == &self.proposal.incumbent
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
    voter: Uuid,
    proposal: Proposal,
}

#[derive(Serialize, Deserialize)]
pub(super) struct Writer {
    pub(super) node: String,
    pub(super) id: Uuid,
    pub(super) deployment: String,
    pub(super) epoch: Receipt,
}

impl Control {
    fn remote_incumbent(&self) -> Option<(Url, Receipt)> {
        let view = self.elected.borrow();
        let leader = view.leader.as_ref()?;
        (leader != &self.node).then_some((leader.clone(), view.epoch?))
    }

    fn update_role(&self, next: Elected) {
        self.elected.send_if_modified(|previous| {
            let changed = previous.epoch != next.epoch
                || previous.leader != next.leader
                || previous.leadership.is_some() != next.leadership.is_some();
            *previous = next;
            changed
        });
    }

    fn owned_epoch(&self) -> Option<Receipt> {
        let view = self.elected.borrow();
        view.last_sample
            .filter(|sample| sample.elapsed() < FAILOVER)?;
        Some(view.leadership.as_ref()?.epoch())
    }

    pub(super) fn status(&self, database: Option<&Shared>, brief: bool) -> PeerStatus {
        let view = self.elected.borrow();
        let fresh = view
            .last_sample
            .is_some_and(|sample| sample.elapsed() < FAILOVER);
        let node = database.map_or(&self.node, |db| &db.node);
        let members = if brief {
            Vec::new()
        } else {
            let peers: Vec<_> = self
                .peer_addresses()
                .into_iter()
                .map(|(_, url)| match database {
                    Some(db) => db.database_url(&url),
                    None => url,
                })
                .collect();
            member_names(node, &peers)
        };
        let leader = view.leader.as_ref().filter(|_| fresh).map(|url| {
            database.map_or_else(|| url.to_string(), |db| db.database_url(url).to_string())
        });
        let position = database.and_then(Shared::local_position);
        PeerStatus {
            members,
            deployment: self.deployment.clone(),
            id: self.id,
            directory_version: self.directory().map(|d| d.version),
            leaving: self.leaving.load(std::sync::atomic::Ordering::Acquire),
            campaign: self.campaign(&view),
            node: node.to_string(),
            leader,
            latency_us: view.latency_us.filter(|_| fresh),
            local_ready: position.is_some(),
            applied_revision: position.map(|receipt| receipt.revision),
            seed_download_complete: database.map(|db| {
                db.seed_download_complete
                    .load(std::sync::atomic::Ordering::Acquire)
            }),
        }
    }

    fn probe_url(&self, url: &Url) -> Url {
        match &self.probe_mount {
            Some(name) => name.member_url(url).expect("validated HTTP base"),
            None => url.clone(),
        }
    }

    pub(super) async fn peer_get<T: serde::de::DeserializeOwned>(
        &self,
        url: &Url,
        path: &str,
    ) -> Option<T> {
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

    /// The campaign samples the authenticated SQL path and the incumbent's
    /// last successful renewal. Probing it adds no work to the bucket.
    async fn serving_coordinator(&self, url: &Url, epoch: Receipt) -> bool {
        if self.sql_token.get().is_some() {
            return self
                .probe_ingress(&self.probe_url(url), "coordinator", &epoch.id.to_string())
                .await;
        }
        let Some(writer): Option<Writer> = self.peer_get(url, "cluster/v1/coordinator").await
        else {
            return false;
        };
        writer.node == url.as_str()
            && self.address(writer.id).as_ref() == Some(url)
            && writer.epoch == epoch
    }

    pub(super) async fn peer_status(&self, url: &Url) -> Option<PeerStatus> {
        let reply: PeerStatus = self.peer_get(url, "cluster/v1/status?brief=true").await?;
        (reply.node == url.as_str() && reply.deployment == self.deployment).then_some(reply)
    }

    /// Stop as soon as a higher-priority candidate responds. Start after our
    /// own address so a simultaneous election spreads probes across members.
    async fn preferred_candidate(
        &self,
        exclude: Option<&Url>,
        deadline: Instant,
        outranks_us: impl Fn(PeerStatus) -> bool,
    ) -> bool {
        use futures_util::{StreamExt, stream::FuturesUnordered};
        if Instant::now() >= deadline {
            return true;
        }
        let mut addresses: Vec<_> = self
            .peer_addresses()
            .into_iter()
            .map(|(_, url)| url)
            .collect();
        addresses.sort();
        let start = addresses.partition_point(|peer| peer < &self.node);
        let mut peers = addresses[start..]
            .iter()
            .chain(&addresses[..start])
            .filter(|peer| Some(*peer) != exclude);
        let mut replies: FuturesUnordered<_> = peers
            .by_ref()
            .take(8)
            .map(|peer| self.peer_status(peer))
            .collect();
        // A mostly unreachable membership must still let a single surviving
        // node campaign when the existing preference grace period expires.
        tokio::time::timeout_at(deadline.into(), async {
            while let Some(reply) = replies.next().await {
                if reply.is_some_and(&outranks_us) {
                    return false;
                }
                if let Some(peer) = peers.next() {
                    replies.push(self.peer_status(peer));
                }
            }
            true
        })
        .await
        .unwrap_or(true)
    }

    pub(super) fn campaign(&self, view: &Elected) -> Option<Campaign> {
        let directory = self.authoritative_directory()?;
        if !self.is_active_voter(&directory) {
            return None;
        }
        let mut ballots = self.ballots.lock().unwrap();
        let ballot = ballots.as_mut().filter(|ballot| {
            ballot.fresh(view) && ballot.proposal.directory == directory.version
        })?;
        if ballot.issued.elapsed() >= FAILOVER / 2 {
            ballot.proposal.challenge = Uuid::new_v4();
            ballot.issued = Instant::now();
        }
        Some(Campaign {
            majority: ballot.majority(directory.members.values().filter(|m| m.voter).count()),
            proposal: ballot.proposal.clone(),
        })
    }

    fn majority(&self, epoch: Receipt, directory: Receipt) -> bool {
        let view = self.elected.borrow();
        self.campaign(&view).is_some_and(|offer| {
            offer.proposal.epoch == epoch && offer.proposal.directory == directory && offer.majority
        })
    }
}

impl Shared {
    pub(super) async fn local_writer(&self) -> Option<Receipt> {
        let (term, (db, epoch)) = {
            let role = self.elected.borrow();
            (role.epoch?, role.writer.clone()?)
        };
        self.verify_writer(term, &db, epoch, TICK).await.ok()?;
        Some(epoch)
    }

    async fn serving_writer(&self, url: &Url, id: Option<Uuid>) -> bool {
        let control = self.control();
        let Some(writer): Option<Writer> = control.peer_get(url, "cluster/v1/writer").await else {
            return false;
        };
        if writer.node != url.as_str()
            || writer.deployment != control.deployment
            || id.is_some_and(|id| id != writer.id)
        {
            return false;
        }
        control.sql_token.get().is_none() || control.probe_sql_writer(url, writer.epoch).await
    }

    /// Cold proxies can route via an authenticated, fenced writer while their
    /// own bucket connection is still opening.
    pub(super) async fn discover_writer(&self) -> Option<Url> {
        let control = self.control();
        let mut tried = 0;
        for snapshot in [control.directory(), control.routing_hint()]
            .into_iter()
            .flatten()
        {
            if snapshot.version.revision > tried {
                tried = snapshot.version.revision;
                if let Some(peer) = self.probe_writers(&snapshot).await {
                    return Some(peer);
                }
            }
        }
        let refreshed = control.refresh_routes(tried).await?;
        self.probe_writers(&refreshed).await
    }

    async fn probe_writers(&self, directory: &ClusterDirectory) -> Option<Url> {
        let routes: Vec<_> = directory
            .members
            .iter()
            .filter(|(id, _)| **id != self.control().id)
            .filter_map(|(id, m)| {
                Some((
                    *id,
                    self.database_url(&Url::parse(m.address.as_deref()?).ok()?),
                ))
            })
            .collect();
        let mut probes = stream::iter(routes)
            .map(|(id, peer)| async move {
                let ok = self.serving_writer(&peer, Some(id)).await;
                ok.then_some(peer)
            })
            .buffer_unordered(8);
        while let Some(result) = probes.next().await {
            if result.is_some() {
                return result;
            }
        }
        None
    }
}

impl Cluster {
    pub(crate) fn coordinator_epoch(&self) -> Option<Receipt> {
        self.0.state.control().owned_epoch()
    }

    pub(crate) async fn leader_ready(&self) -> bool {
        let state = &self.0.state;
        let route = state.elected.borrow().route(&state.node);
        match route {
            Some(Route::Remote(url)) => state.serving_writer(&url, None).await,
            Some(Route::Local { .. }) => state.local_writer().await.is_some(),
            None => state.discover_writer().await.is_some(),
        }
    }
}

pub(super) async fn coordinator_status(
    State(member): State<Coordinator>,
    Query(query): Query<StatusQuery>,
) -> Json<PeerStatus> {
    let control = &member.0.state;
    Json(control.status(None, query.brief))
}

pub(super) async fn coordinator_probe(
    State(member): State<Coordinator>,
) -> Result<Json<Writer>, StatusCode> {
    let state = &member.0.state;
    Ok(Json(Writer {
        node: state.node.to_string(),
        id: state.id,
        deployment: state.deployment.clone(),
        epoch: state.owned_epoch().ok_or(StatusCode::SERVICE_UNAVAILABLE)?,
    }))
}

/// Peers are mutually trusted replication-token holders. Check the membership,
/// voter identity, target generation and receiver-issued challenge. Replaying
/// an accepted ballot cannot extend its life past the original challenge.
pub(super) async fn vote(State(cluster): State<Coordinator>, Json(vote): Json<Vote>) -> StatusCode {
    let state = &cluster.0.state;
    let view = state.elected.borrow();
    let mut ballots = state.ballots.lock().unwrap();
    let Some(ballot) = ballots.as_mut().filter(|ballot| ballot.fresh(&view)) else {
        return StatusCode::CONFLICT;
    };
    let Some(directory) = state.authoritative_directory() else {
        return StatusCode::CONFLICT;
    };
    if state.is_active_voter(&directory)
        && ballot.proposal.directory == directory.version
        && ballot.record(vote, &directory)
    {
        StatusCode::NO_CONTENT
    } else {
        StatusCode::CONFLICT
    }
}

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
pub(super) async fn monitor_writer(state: Arc<Control>) {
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
    let best = std::sync::Mutex::new(None::<(u64, Url)>);
    let sweep = async {
        loop {
            let mut checks = stream::iter(peers.clone())
                .map(|peer| async move {
                    let score = approve(state, &peer, window).await?;
                    Some((score, peer))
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
            if let Some((_, peer)) = preferred
                && approve(state, &peer, window).await.is_none()
            {
                let mut best = best.lock().unwrap();
                if best.as_ref().is_some_and(|(_, current)| *current == peer) {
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
        .preferred_candidate(Some(leader), since + 2 * FAILOVER, |peer| {
            peer.directory_version == Some(version)
                && peer.campaign.is_some_and(|c| {
                    c.majority
                        && c.proposal.epoch == epoch
                        && c.proposal.incumbent == leader.as_str()
                        && c.proposal.candidate == peer.node
                })
                && peer
                    .latency_us
                    .is_some_and(|other| (other, peer.node.as_str()) < (score, state.node.as_str()))
        })
        .await
}

// Move the final regular poll to expiry rather than polling just before it.
// The fresh bucket read will see any renewal before the node can campaign.
fn next_probe_at(scheduled: Instant, expiry: Option<Instant>) -> Instant {
    expiry
        .filter(|deadline| (scheduled..scheduled + TICK).contains(deadline))
        .unwrap_or(scheduled)
}

pub(super) async fn elect(state: Arc<Control>, mut election: ClusterElection) {
    let started = Instant::now();
    let mut last_incumbent = started;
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
        let result = match (previous, incumbent.as_ref(), epoch, directory) {
            (Some(score), Some(leader), Some(epoch), Some(version))
                if preferred_replacement(&state, leader, epoch, version, score).await =>
            {
                election
                    .replace_unreachable_at(epoch, Some(version), async {
                        state.majority(epoch, version)
                    })
                    .await
            }
            (Some(score), _, _, _)
                if started.elapsed() >= 2 * TICK
                    && !state.leaving.load(std::sync::atomic::Ordering::Acquire) =>
            {
                election
                    .tick_if_preferred(state.preferred_candidate(
                        None,
                        last_incumbent + FAILOVER,
                        |peer| {
                            peer.latency_us.is_some_and(|other| {
                                (other, peer.node.as_str()) < (score, state.node.as_str())
                            })
                        },
                    ))
                    .await
            }
            _ => election.tick(false).await,
        };
        match result {
            Ok(status) => {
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
                eprintln!("Cluster election: {err}");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn align_only_the_last_probe_before_expiry() {
        let scheduled = Instant::now();
        let just_after = scheduled + Duration::from_millis(1);
        assert_eq!(next_probe_at(scheduled, Some(just_after)), just_after);
        for expiry in [None, Some(scheduled - TICK), Some(scheduled + TICK)] {
            assert_eq!(next_probe_at(scheduled, expiry), scheduled);
        }
    }

    #[test]
    fn repeated_or_stale_votes_cannot_supply_a_majority() {
        let ids = ["a", "b", "c", "d", "e", "unknown"].map(|_| Uuid::new_v4());
        let now = Instant::now();
        let proposal = Proposal {
            epoch: Receipt {
                revision: 42,
                id: Uuid::new_v4(),
            },
            directory: Receipt {
                revision: 1,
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
        let members = ClusterDirectory {
            version: proposal.directory,
            members: ids
                .into_iter()
                .zip(["a", "b", "c", "d", "e"])
                .map(|(id, address)| {
                    (
                        id,
                        ClusterMember {
                            voter: true,
                            address: Some(address.into()),
                        },
                    )
                })
                .collect(),
        };
        let vote = |i: usize| Vote {
            voter: ids[i],
            proposal: proposal.clone(),
        };
        assert!(ballots.record(vote(1), &members));
        assert!(ballots.record(vote(1), &members));
        for invalid in [0, 2, 5] {
            assert!(!ballots.record(vote(invalid), &members));
        }
        let mut stale = vote(3);
        stale.proposal.epoch.id = Uuid::new_v4();
        assert!(!ballots.record(stale, &members));
        let mut mismatch = vote(3);
        mismatch.proposal.directory.id = Uuid::new_v4();
        assert!(!ballots.record(mismatch, &members));
        assert!(!ballots.majority(5));
        assert!(ballots.record(vote(3), &members));
        assert!(ballots.majority(5));
        ballots.proposal.challenge = Uuid::new_v4();
        assert!(!ballots.record(vote(4), &members));
        for expiry in ballots.voters.values_mut() {
            *expiry = Instant::now();
        }
        assert!(!ballots.majority(5));
    }
}
