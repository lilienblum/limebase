//! The roster assigns permanent IDs. Only committed ConfChangeV2 entries move votes.
//! Members outside the voting set remain Raft learners with their own durable logs.
use super::*;
use consensus::{Event, Group, Status};
use protobuf::Message as _;
use raft::{
    Changer, RawNode,
    prelude::{
        ConfChangeSingle, ConfChangeTransition, ConfChangeType, ConfChangeV2, ConfState, Entry,
    },
};
use std::sync::{Weak, mpsc::SyncSender};
use tokio::sync::{oneshot, watch};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Voters {
    One([u64; 1]),
    Three([u64; 3]),
}

impl Voters {
    fn new(ids: &[u64], n: u64) -> Result<Self> {
        ensure!(
            ids.iter().all(|id| (1..=n).contains(id)),
            "unknown member ID"
        );
        match *ids {
            [id] => Ok(Self::One([id])),
            [a, b, c] if a != b && a != c && b != c => {
                let mut ids = [a, b, c];
                ids.sort_unstable();
                Ok(Self::Three(ids))
            }
            _ => anyhow::bail!("expected one or three distinct voters"),
        }
    }
    fn ids(&self) -> &[u64] {
        match self {
            Self::One(v) => v,
            Self::Three(v) => v,
        }
    }
}

/// Committed voting addresses on this machine. Both sets need a majority
/// during a joint transition. The revision is the Raft configuration index.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct MembershipState {
    pub revision: u64,
    voters: Vec<Url>,
    outgoing: Option<Vec<Url>>,
}

impl MembershipState {
    pub fn voters(&self) -> &[Url] {
        &self.voters
    }
    pub fn outgoing(&self) -> Option<&[Url]> {
        self.outgoing.as_deref()
    }
    pub fn is_voter(&self, address: &Url) -> bool {
        self.voters.contains(address) || self.outgoing().is_some_and(|v| v.contains(address))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct VotingState {
    pub revision: u64,
    voters: Voters,
    outgoing: Option<Voters>,
}

impl VotingState {
    pub(super) fn describe(&self, endpoints: &Endpoints) -> MembershipState {
        let addresses = |ids: &[u64]| {
            ids.iter()
                .map(|&id| endpoints.voters[id as usize - 1].clone())
                .collect()
        };
        MembershipState {
            revision: self.revision,
            voters: addresses(self.voters()),
            outgoing: self.outgoing().map(addresses),
        }
    }

    pub fn voters(&self) -> &[u64] {
        self.voters.ids()
    }
    pub fn outgoing(&self) -> Option<&[u64]> {
        self.outgoing.as_ref().map(Voters::ids)
    }
    pub fn is_voter(&self, id: u64) -> bool {
        self.voters().contains(&id) || self.outgoing().is_some_and(|v| v.contains(&id))
    }

    pub(super) fn bootstrap(ids: &[u64], n: u64) -> Result<Self> {
        ensure!(
            n >= 3,
            "membership changes require at least three eligible machines"
        );
        Ok(Self {
            revision: 0,
            voters: Voters::new(ids, n)?,
            outgoing: None,
        })
    }

    pub(super) fn conf(self, n: u64) -> ConfState {
        let outgoing = self.outgoing().unwrap_or_default();
        ConfState {
            voters: self.voters().to_vec(),
            voters_outgoing: outgoing.to_vec(),
            learners_next: outgoing
                .iter()
                .copied()
                .filter(|id| !self.voters().contains(id))
                .collect(),
            learners: (1..=n).filter(|&id| !self.is_voter(id)).collect(),
            ..Default::default()
        }
    }

    pub(super) fn decode(revision: u64, bytes: &[u8], n: u64) -> Result<Self> {
        let actual = ConfState::parse_from_bytes(bytes)?;
        let state = Self {
            revision,
            voters: Voters::new(&actual.voters, n)?,
            outgoing: if actual.voters_outgoing.is_empty() {
                None
            } else {
                Some(Voters::new(&actual.voters_outgoing, n)?)
            },
        };
        ensure!(
            normalized(actual) == state.conf(n),
            "invalid durable Raft membership"
        );
        Ok(state)
    }
}

fn normalized(mut conf: ConfState) -> ConfState {
    conf.voters.sort_unstable();
    conf.voters_outgoing.sort_unstable();
    conf.learners.sort_unstable();
    conf.learners_next.sort_unstable();
    conf
}

/// Local control handle returned alongside a running member's router.
/// Dropping this handle never stops a committed joint transition.
#[derive(Clone)]
pub struct Membership {
    events: Weak<SyncSender<Event>>,
    status: watch::Receiver<Status>,
    topology: Topology,
}

impl Membership {
    pub(super) fn new(group: &Group, topology: &Topology) -> Self {
        Self {
            events: Arc::downgrade(&group.events),
            status: group.status.clone(),
            topology: topology.clone(),
        }
    }

    /// Observe this machine through the same local snapshot as [Topology::status].
    pub fn status(&self) -> NodeStatus {
        self.topology.describe(Status::observe(&self.status))
    }

    /// Local observation. Use the elected leader to submit a change.
    pub fn current(&self) -> Result<MembershipState> {
        let s = self.status();
        ensure!(s.state != NodeState::Stopped, "membership worker stopped");
        s.membership.context("membership worker stopped")
    }

    pub fn leader(&self) -> Option<Url> {
        self.status().leader
    }

    /// Eligible machines outside both voting sets.
    pub fn learners(&self) -> Result<Vec<Url>> {
        let active = self.topology.active();
        let s = Status::observe(&self.status);
        ensure!(!s.stopped, "membership worker stopped");
        let current = s.membership.context("missing membership")?;
        Ok(active
            .endpoints
            .voters
            .iter()
            .enumerate()
            .filter(|(i, _)| !current.is_voter(*i as u64 + 1))
            .map(|(_, url)| url.clone())
            .collect())
    }

    fn send(&self, event: Event) -> Result<()> {
        self.events
            .upgrade()
            .context("member stopped")?
            .try_send(event)
            .map_err(|_| anyhow::anyhow!("member unavailable or overloaded"))
    }

    /// Replace the voting set using a revision from `current()`. All other
    /// eligible machines are learners. Call on the current leader only. A timeout
    /// after submission is ambiguous. Inspect the latest committed state.
    pub async fn reload(&self, revision: u64, voters: &[Url]) -> Result<MembershipState> {
        // Resolve the entire request against one routing snapshot. A later move
        // cannot retarget an in-flight proposal to a different machine.
        let active = self.topology.active();
        let peers = &active.endpoints.voters;
        let target = Voters::new(
            &topology::resolve_voters(peers, voters)?,
            peers.len() as u64,
        )?;
        let state = tokio::time::timeout(Duration::from_secs(30), self.change(revision, target))
            .await
            .context("membership timeout, check committed membership before retrying")??;
        Ok(state.describe(&self.topology.active().endpoints))
    }

    async fn change(&self, revision: u64, target: Voters) -> Result<VotingState> {
        let initial = self.current()?;
        ensure!(
            initial.revision == revision && initial.outgoing.is_none(),
            "stale or joint membership"
        );
        let status = *self.status.borrow();
        ensure!(status.ready, "send the change to the elected leader");
        // A fresh commit proves the old quorum is live. The new voters must
        // actually replicate this entry, so stale progress cannot authorize them.
        let (tx, rx) = oneshot::channel();
        self.send(Event::Fence(status.term, tx))?;
        let fence = rx.await.context("membership fence failed")?;
        let index = loop {
            let (tx, rx) = oneshot::channel();
            self.send(Event::Change(Change {
                revision,
                target,
                term: status.term,
                fence,
                tx,
            }))?;
            if let Some(index) = rx.await.context("membership worker stopped")?? {
                break index;
            }
            tokio::time::sleep(Duration::from_millis(40)).await;
        };
        let mut state = self.status.clone();
        let committed = state
            .wait_for(|s| {
                s.stopped
                    || s.membership.is_none_or(|m| {
                        m.revision >= index && (m.outgoing.is_none() || m.voters != target)
                    })
            })
            .await
            .context("membership worker stopped")?
            .membership
            .context("member stopped")?;
        ensure!(
            committed.voters == target && committed.outgoing.is_none(),
            "membership changed concurrently"
        );
        Ok(committed)
    }
}

pub(super) struct Change {
    pub revision: u64,
    pub target: Voters,
    pub term: u64,
    pub fence: u64,
    pub tx: oneshot::Sender<Result<Option<u64>>>,
}

impl Change {
    pub(super) fn propose(
        self,
        node: &mut RawNode<Journal>,
        current: Option<VotingState>,
        ready: bool,
    ) {
        if self.tx.is_closed() {
            return;
        }
        let result = self.try_propose(node, current, ready);
        let _ = self.tx.send(result);
    }

    fn try_propose(
        &self,
        node: &mut RawNode<Journal>,
        current: Option<VotingState>,
        ready: bool,
    ) -> Result<Option<u64>> {
        let current = current.context("fixed voting set")?;
        let r = &node.raft;
        ensure!(
            ready && r.term == self.term,
            "leader changed during membership preflight"
        );
        ensure!(
            current.revision == self.revision
                && current.outgoing.is_none()
                && !r.has_pending_conf(),
            "stale or pending membership"
        );
        if self.target == current.voters {
            return Ok(Some(current.revision));
        }
        let caught_up = |id: &u64| r.prs().get(*id).is_some_and(|p| p.matched >= self.fence);
        let ids = self.target.ids();
        if ids.iter().filter(|id| caught_up(id)).count() <= ids.len() / 2
            || ids
                .iter()
                .any(|id| !current.voters().contains(id) && !caught_up(id))
        {
            return Ok(None);
        }
        let mut cc = ConfChangeV2::default();
        cc.set_transition(ConfChangeTransition::Explicit);
        for &id in ids.iter().filter(|id| !current.voters().contains(id)) {
            cc.mut_changes().push(ConfChangeSingle {
                node_id: id,
                change_type: ConfChangeType::AddNode,
                ..Default::default()
            });
        }
        for &id in current.voters().iter().filter(|id| !ids.contains(id)) {
            cc.mut_changes().push(ConfChangeSingle {
                node_id: id,
                change_type: ConfChangeType::AddLearnerNode,
                ..Default::default()
            });
        }
        // raft-rs sets pending_conf_index *before* checking the byte limit.
        // Avoid leaving a phantom pending change if the leader is saturated.
        if r.uncommitted_size() as u64 + u64::from(cc.compute_size()) > consensus::MAX_UNCOMMITTED {
            return Ok(None);
        }
        propose(node, cc).map(Some)
    }
}

// Record exactly the configuration that raft-rs will install. Store it in the
// entry itself, so the journal's commit index publishes it atomically.
fn propose(node: &mut RawNode<Journal>, cc: ConfChangeV2) -> Result<u64> {
    let changer = Changer::new(node.raft.prs());
    let (conf, _) = if cc.leave_joint() {
        changer.leave_joint()?
    } else {
        changer.enter_joint(false, &cc.changes)?
    };
    // The outer context keeps LeaveJoint's data empty. raft-rs always
    // admits an empty entry, even under uncommitted write backpressure.
    let context = normalized(conf.to_conf_state()).write_to_bytes()?;
    let index = node.raft.raft_log.last_index() + 1;
    node.propose_conf_change(context, cc)?;
    ensure!(
        node.raft.pending_conf_index == index,
        "configuration proposal rejected"
    );
    Ok(index)
}

pub(super) fn apply(node: &mut RawNode<Journal>, entry: &Entry, n: u64) -> Result<VotingState> {
    let cc = ConfChangeV2::parse_from_bytes(&entry.data)?;
    let state = VotingState::decode(entry.index, &entry.context, n)?;
    ensure!(
        normalized(node.apply_conf_change(&cc)?) == state.conf(n),
        "inconsistent membership transition"
    );
    Ok(state)
}

// Only an incoming leader exits joint consensus. This keeps the live leader
// in the final group. A replacement leader resumes this work after a crash.
pub(super) fn finish(node: &mut RawNode<Journal>, state: VotingState) -> Result<()> {
    let r = &node.raft;
    if state.outgoing.is_none() || r.has_pending_conf() || r.lead_transferee.is_some() {
        return Ok(());
    }
    if state.voters().contains(&r.id) {
        propose(node, ConfChangeV2::default())?;
    } else if let Some(&id) = state.voters().iter().find(|&&id| {
        r.prs().get(id).is_some_and(|p| {
            p.matched >= state.revision && p.committed_index >= state.revision && p.recent_active
        })
    }) {
        node.transfer_leader(id);
    }
    Ok(())
}

#[cfg(test)]
mod tests;
