//! Local observations only. A status sample never grants authority to serve a request.
use super::*;

/// Membership is independent of elections. The elected leader remains a voter.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum NodeRole {
    Voter,
    /// An eligible Raft member without a vote.
    Learner,
    /// An independent reader outside the Raft group.
    ReadReplica,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum NodeState {
    /// Awaiting the first commit, establishing leadership or catching up.
    Loading,
    /// Has local history and knows a leader. This does not prove freshness or quorum.
    Operating,
    /// Local history exists but there is currently no known leader.
    WaitingForLeader,
    /// The replication worker has exited. Restart the node before routing requests to it.
    Stopped,
}

/// A single in-memory observation of this node, shared by Rust and HTTP diagnostics.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct NodeStatus {
    pub role: NodeRole,
    pub state: NodeState,
    /// Current member address. Independent readers have no Raft address.
    pub address: Option<Url>,
    /// Last known leader, absent during discovery or election.
    pub leader: Option<Url>,
    /// This voter has won an election and committed an entry in its current term.
    #[serde(rename = "ready")]
    pub is_leader: bool,
    pub term: u64,
    pub committed: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub membership: Option<MembershipState>,
    /// Distance to the last observed leader position on a connected read replica.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub replica_lag_entries: Option<u64>,
}

impl consensus::Status {
    pub(super) fn stop(&mut self) {
        self.stopped = true;
        self.ready = false;
        self.leader = 0;
        self.replica_lag_entries = None;
    }

    pub(super) fn observe(rx: &tokio::sync::watch::Receiver<Self>) -> Self {
        let mut status = *rx.borrow();
        // A cancelled task or panicked worker can close the channel without
        // publishing a final value. Never report stale leadership in that case.
        if rx.has_changed().is_err() {
            status.stop();
        }
        status
    }
}

impl NodeStatus {
    pub(super) fn new(s: consensus::Status, endpoints: &Endpoints) -> Self {
        let role = if s.id == 0 {
            NodeRole::ReadReplica
        } else if s.membership.is_some_and(|m| !m.is_voter(s.id)) {
            NodeRole::Learner
        } else {
            NodeRole::Voter
        };
        let state = if s.stopped {
            NodeState::Stopped
        } else if s.committed == 0 {
            NodeState::Loading
        } else if s.leader == 0 {
            NodeState::WaitingForLeader
        } else if s.catching_up
            || (s.leader == s.id && !s.ready)
            || s.replica_lag_entries.is_some_and(|lag| lag > 0)
        {
            NodeState::Loading
        } else {
            NodeState::Operating
        };
        Self {
            role,
            state,
            address: endpoints.address(s.id),
            leader: endpoints.address(s.leader),
            is_leader: s.ready,
            term: s.term,
            committed: s.committed,
            membership: s.membership.map(|m| m.describe(endpoints)),
            replica_lag_entries: s.replica_lag_entries,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use consensus::Status;

    fn sample_status(s: Status) -> NodeStatus {
        let voters: Vec<Url> = (1..=3)
            .map(|i| format!("http://node-{i}").parse().unwrap())
            .collect();
        NodeStatus::new(
            s,
            &Endpoints {
                preferred: voters[0].clone(),
                voters,
                replicas: vec![],
            },
        )
    }

    #[test]
    fn a_learner_can_have_a_partial_log_while_loading() {
        let mut s = Status {
            id: 2,
            leader: 1,
            committed: 10,
            membership: Some(VotingState::bootstrap(&[1], 3).unwrap()),
            catching_up: true,
            ..Default::default()
        };
        let partial = sample_status(s);
        assert_eq!(partial.state, NodeState::Loading);
        assert_eq!(partial.role, NodeRole::Learner);
        s.catching_up = false;
        assert_eq!(sample_status(s).state, NodeState::Operating);
    }

    #[test]
    fn reader_must_install_the_advertised_prefix_before_becoming_operational() {
        let mut s = Status {
            leader: 1,
            committed: 10,
            replica_lag_entries: Some(2),
            ..Default::default()
        };
        assert_eq!(sample_status(s).state, NodeState::Loading);
        s.replica_lag_entries = Some(0);
        assert_eq!(sample_status(s).state, NodeState::Operating);
        s.leader = 0;
        s.replica_lag_entries = None;
        assert_eq!(sample_status(s).state, NodeState::WaitingForLeader);
    }

    #[test]
    fn closed_worker_never_advertises_stale_leadership() {
        let (tx, rx) = tokio::sync::watch::channel(Status {
            id: 2,
            leader: 2,
            committed: 7,
            ..Default::default()
        });
        let sample = || sample_status(Status::observe(&rx));
        assert_eq!(sample().state, NodeState::Loading);
        tx.send_modify(|s| s.ready = true);
        assert!(sample().is_leader);
        drop(tx);
        let stopped = sample();
        assert_eq!(stopped.state, NodeState::Stopped);
        assert_eq!(stopped.role, NodeRole::Voter);
        assert_eq!(stopped.address.unwrap().as_str(), "http://node-2/");
        assert!(stopped.leader.is_none());
        assert!(!stopped.is_leader);
    }
}
