//! Direct peer observations authorize a live-writer takeover. The conditional
//! lease update grants one node generation for the deployment.
use super::*;

mod campaign;
pub(super) use campaign::{elect, monitor_writer};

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
pub struct Vote {
    voter: Uuid,
    proposal: Proposal,
}

#[derive(Serialize, Deserialize)]
pub struct Writer {
    pub(super) node: String,
    pub(super) id: Uuid,
    pub(super) deployment: String,
    pub(crate) epoch: Receipt,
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

    pub(super) fn owned_leadership(&self) -> Option<ClusterLeadership> {
        let view = self.elected.borrow();
        view.last_sample
            .filter(|sample| sample.elapsed() < FAILOVER)?;
        view.leadership.clone()
    }

    fn owned_epoch(&self) -> Option<Receipt> {
        self.owned_leadership().map(|lease| lease.epoch())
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
        let leader = self
            .fixed_writer
            .as_ref()
            .or_else(|| view.leader.as_ref().filter(|_| fresh))
            .map(|url| {
                database.map_or_else(|| url.to_string(), |db| db.database_url(url).to_string())
            });
        let position = database.and_then(Shared::local_position);
        let (archived_revision, oldest_unarchived_observed_ms) = database
            .filter(|db| db.elected.borrow().writer.is_some())
            .map(|db| db.archive_progress.lock().unwrap().status(Instant::now()))
            .unwrap_or_default();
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
            archived_revision,
            oldest_unarchived_observed_ms,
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

    fn leader_rank(&self, address: &Url) -> usize {
        self.preferred_leaders
            .get(address)
            .copied()
            .unwrap_or(self.preferred_leaders.len())
    }

    /// Before the first election the directory can be empty. Configured URLs
    /// can establish preference then, but confer no votes or lease authority.
    async fn preferred_candidate(
        &self,
        exclude: Option<&Url>,
        deadline: Instant,
        score: u64,
        eligible: impl Fn(PeerStatus) -> bool,
    ) -> bool {
        if Instant::now() >= deadline {
            return true;
        }
        let rank = self.leader_rank(&self.node);
        let mut peers: Vec<_> = self
            .preferred_leaders
            .iter()
            .filter(|(url, priority)| **priority < rank && Some(*url) != exclude)
            .map(|(url, &priority)| (priority, url.clone()))
            .collect();
        peers.sort_unstable_by_key(|(priority, _)| *priority);
        if rank == self.preferred_leaders.len() {
            let mut others: Vec<_> = self
                .peer_addresses()
                .into_iter()
                .map(|(_, url)| url)
                .filter(|url| Some(url) != exclude && !self.preferred_leaders.contains_key(url))
                .collect();
            others.sort();
            let start = others.partition_point(|peer| peer < &self.node);
            others.rotate_left(start);
            peers.extend(others.into_iter().map(|url| (rank, url)));
        }
        let mut replies = stream::iter(peers)
            .map(|(peer_rank, url)| async move {
                let peer = self.peer_status(&url).await?;
                let latency = peer.latency_us?;
                let better = (peer_rank, latency, &url) < (rank, score, &self.node);
                (better && !peer.leaving).then_some(peer)
            })
            .buffer_unordered(8);
        // Even inconsistent preference lists or an unresponsive preferred
        // candidate must eventually allow a survivor to acquire a vacant lease.
        tokio::time::timeout_at(deadline.into(), async {
            while let Some(reply) = replies.next().await {
                if reply.is_some_and(&eligible) {
                    return false;
                }
            }
            true
        })
        .await
        .unwrap_or(true)
    }

    pub(super) fn campaign(&self, view: &Elected) -> Option<Campaign> {
        let directory = self.authoritative_directory()?;
        if self.leaving.load(std::sync::atomic::Ordering::Acquire)
            || !self.is_active_voter(&directory)
        {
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
        if self.control().fixed_writer.is_none() {
            self.verify_writer(term, &db, epoch, TICK).await.ok()?;
        }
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
    pub fn coordinator_epoch(&self) -> Option<Receipt> {
        self.0.state.control().owned_epoch()
    }

    pub async fn leader_ready(&self) -> bool {
        let state = &self.0.state;
        if state.control().quorum.is_some() || state.control().fixed_writer.is_some() {
            return match tokio::time::timeout(TICK, self.route()).await {
                Ok(Ok(Route::Local { .. })) => true,
                Ok(Ok(Route::Remote(url))) => state.serving_writer(&url, None).await,
                _ => false,
            };
        }
        if self.single_node() {
            return state.local_writer().await.is_some();
        }
        let route = state.elected.borrow().route(&state.node);
        match route {
            Some(Route::Remote(url)) => state.serving_writer(&url, None).await,
            Some(Route::Local { .. }) => state.local_writer().await.is_some(),
            None => state.discover_writer().await.is_some(),
        }
    }
}

impl Coordinator {
    pub fn status(&self, brief: bool) -> PeerStatus {
        self.0.state.status(None, brief)
    }

    pub fn writer(&self) -> Option<Writer> {
        let state = &self.0.state;
        Some(Writer {
            node: state.node.to_string(),
            id: state.id,
            deployment: state.deployment.clone(),
            epoch: state.owned_epoch()?,
        })
    }

    /// Peers are mutually trusted replication-token holders. Check the membership,
    /// voter identity, target generation and receiver-issued challenge. Replaying
    /// an accepted ballot cannot extend its life past the original challenge.
    pub fn vote(&self, vote: Vote) -> StatusCode {
        let state = &self.0.state;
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
}

#[cfg(test)]
mod tests;
