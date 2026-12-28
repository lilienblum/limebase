//! Overlap up to two ReadIndex rounds. Readers arriving during a quorum
//! round trip can start a second round while later arrivals batch up.
//! Each confirmation applies only to requests sealed under its own key.
use super::consensus::Reply;
use std::time::{Duration, Instant};
use uuid::Uuid;

// Up to two full write groups may need to establish authority together.
// A stalled quorum still has bounded queues and at most two sealed rounds.
pub(super) const MAX_WAITERS: usize = 2 * crate::native_primary::RAFT_GROUP_SIZE;

pub(super) const MODE: raft::ReadOnlyOption = raft::ReadOnlyOption::Safe;

#[derive(Default)]
pub(super) struct Reads {
    waiting: Vec<Reply>,
    active: Vec<Round>,
    window: Duration,
    deadline: Option<Instant>,
}

struct Round {
    key: Vec<u8>,
    term: u64,
    sent: Instant,
    replies: Vec<Reply>,
}

impl Reads {
    pub fn enqueue(&mut self, reply: Reply) {
        // Bound the backlog even when peers are unreachable. Dropping the
        // sender rejects the request in Group::request, just like a stepdown.
        if self.waiting.len() < MAX_WAITERS && !reply.is_closed() {
            if self.waiting.is_empty() {
                self.deadline = (!self.window.is_zero()).then(|| Instant::now() + self.window);
            }
            self.waiting.push(reply);
        }
    }

    pub fn expire(&mut self) {
        self.waiting.retain(|tx| !tx.is_closed());
        self.active.retain_mut(|round| {
            round.replies.retain(|tx| !tx.is_closed());
            !round.replies.is_empty()
        });
    }

    pub fn clear(&mut self) {
        self.waiting.clear();
        self.active.clear();
        self.window = Duration::ZERO;
        self.deadline = None;
    }

    // No timer while both slots are occupied. A confirmation, a term change
    // or the regular tick will let the worker check for capacity again.
    pub fn next_round(&self) -> Option<Duration> {
        if self.active.len() >= 2 || self.waiting.is_empty() {
            return None;
        }
        Some(self.deadline.map_or(Duration::ZERO, |at| {
            at.saturating_duration_since(Instant::now())
        }))
    }

    pub fn seal(&mut self, term: u64) -> Option<Vec<u8>> {
        if self.next_round() != Some(Duration::ZERO) {
            return None;
        }
        let key = Uuid::new_v4().as_bytes().to_vec();
        self.active.push(Round {
            key: key.clone(),
            term,
            sent: Instant::now(),
            replies: std::mem::take(&mut self.waiting),
        });
        Some(key)
    }

    pub fn confirm(&mut self, key: &[u8], term: u64, index: u64) {
        if let Some(i) = self.active.iter().position(|r| r.key == key) {
            let round = self.active.swap_remove(i);
            if round.term == term {
                // When callers arrive in bursts, avoid spending both in-flight
                // slots on the first few arrivals. Only delay a future round,
                // and never extend its deadline when more requests join.
                // Skip fast local rounds. Otherwise budget about 4% of the
                // last quorum round, capped at half a millisecond.
                let elapsed = round.sent.elapsed();
                self.window = if round.replies.len() > 1 && elapsed >= Duration::from_millis(2) {
                    (elapsed / 24).min(Duration::from_micros(500))
                } else {
                    Duration::ZERO
                };
                for reply in round.replies {
                    let _ = reply.send(index);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use raft::{RawNode, ReadOnlyOption, storage::MemStorage};
    use tokio::sync::oneshot::{channel, error::TryRecvError};

    fn leader(option: ReadOnlyOption) -> RawNode<MemStorage> {
        let mut node = RawNode::new(
            &raft::Config {
                id: 1,
                check_quorum: true,
                read_only_option: option,
                ..Default::default()
            },
            MemStorage::new_with_conf_state((vec![1, 2, 3], vec![])),
            &slog::Logger::root(slog::Discard, slog::o!()),
        )
        .unwrap();
        node.raft.become_candidate();
        node.raft.become_leader();
        // Commit the current-term no-op.
        let last = node.raft.raft_log.last_index();
        node.raft.raft_log.commit_to(last);
        node
    }

    #[test]
    fn delayed_heartbeat_from_a_protobuf_2_voter_cannot_confirm_a_later_read() {
        use crate::ha::consensus::parse;

        // MsgHeartbeatResponse from voter 2 to leader 1, term 1, encoded
        // with raft 0.7.0 and protobuf 2.28. The last byte is the read key.
        let ack = |key| parse(&[0x08, 9, 0x10, 1, 0x18, 2, 0x20, 1, 0x62, 1, key], 1, 3).unwrap();
        let mut node = leader(MODE);
        node.read_index(vec![b'a']);
        node.read_index(vec![b'b']);
        node.step(ack(b'a')).unwrap();
        node.step(ack(b'a')).unwrap();
        assert_eq!(node.raft.read_states.len(), 1);
        assert_eq!(node.raft.read_states[0].request_ctx.as_slice(), b"a");
        node.step(ack(b'b')).unwrap();
        assert_eq!(node.raft.read_states.len(), 2);
        assert_eq!(node.raft.read_states[1].request_ctx.as_slice(), b"b");
    }

    #[test]
    fn a_paused_leader_cannot_answer_a_new_read_without_its_peers() {
        fn immediate_answer(option: ReadOnlyOption) -> bool {
            // A suspended process observes neither ticks nor a new election.
            let mut node = leader(option);
            node.read_index(b"after pause".to_vec());
            !node.ready().take_read_states().is_empty()
        }
        assert!(immediate_answer(ReadOnlyOption::LeaseBased));
        assert!(!immediate_answer(MODE));
    }

    #[test]
    fn a_burst_has_one_fixed_deadline_and_still_needs_its_own_quorum() {
        let mut reads = Reads::default();
        let (a, mut first) = channel();
        let (b, mut second) = channel();
        reads.enqueue(a);
        reads.enqueue(b);
        let old = reads.seal(7).unwrap();
        reads.active[0].sent -= Duration::from_secs(1);
        reads.confirm(&old, 7, 41);
        assert_eq!(first.try_recv(), Ok(41));
        assert_eq!(second.try_recv(), Ok(41));
        assert_eq!(reads.window, Duration::from_micros(500));

        // Use a long artificial window so the assertions don't depend on
        // the scheduler. Expire the deadline by hand instead of sleeping.
        reads.window = Duration::from_secs(30);
        let (tx, mut late) = channel();
        reads.enqueue(tx);
        let deadline = reads.deadline;
        let (tx, mut another) = channel();
        reads.enqueue(tx);
        assert_eq!(reads.deadline, deadline);
        assert!(reads.next_round().unwrap() > Duration::ZERO);
        assert!(reads.seal(7).is_none());
        reads.deadline = Some(Instant::now());
        let new = reads.seal(7).unwrap();
        reads.confirm(&old, 7, 41);
        assert_eq!(late.try_recv(), Err(TryRecvError::Empty));
        assert_eq!(another.try_recv(), Err(TryRecvError::Empty));
        reads.confirm(&new, 7, 42);
        assert_eq!(late.try_recv(), Ok(42));
        assert_eq!(another.try_recv(), Ok(42));
    }

    #[test]
    fn a_lone_confirmation_and_stepdown_both_reset_the_window() {
        let mut reads = Reads::default();
        let (tx, mut first) = channel();
        reads.enqueue(tx);
        let key = reads.seal(7).unwrap();
        reads.active[0].sent -= Duration::from_secs(1);
        reads.confirm(&key, 7, 23);
        assert_eq!(first.try_recv(), Ok(23));
        assert_eq!(reads.window, Duration::ZERO);

        reads.window = Duration::from_secs(30);
        let (tx, mut pending) = channel();
        reads.enqueue(tx);
        reads.clear();
        assert_eq!(pending.try_recv(), Err(TryRecvError::Closed));
        assert!(reads.next_round().is_none());
        let (tx, _rx) = channel();
        reads.enqueue(tx);
        assert!(reads.seal(8).is_some());
    }

    #[test]
    fn quorum_reply_cannot_admit_a_late_request() {
        let mut reads = Reads::default();
        let (a, mut first) = channel();
        let (b, mut second) = channel();
        let (c, mut late) = channel();
        reads.enqueue(a);
        reads.enqueue(b);
        let key = reads.seal(7).unwrap();
        reads.enqueue(c);
        let next = reads.seal(7).unwrap();
        reads.confirm(&key, 7, 45);
        assert_eq!(first.try_recv(), Ok(45));
        assert_eq!(second.try_recv(), Ok(45));
        assert_eq!(late.try_recv(), Err(TryRecvError::Empty));
        reads.confirm(&key, 7, 46);
        assert_eq!(late.try_recv(), Err(TryRecvError::Empty));
        reads.confirm(&next, 7, 48);
        assert_eq!(late.try_recv(), Ok(48));
    }

    #[test]
    fn a_third_round_waits_for_either_confirmation() {
        let mut reads = Reads::default();
        let (a, mut first) = channel();
        let (b, mut second) = channel();
        let (c, mut last) = channel();
        reads.enqueue(a);
        let start = reads.seal(7).unwrap();
        reads.enqueue(b);
        let next = reads.seal(7).unwrap();
        reads.enqueue(c);
        assert!(reads.seal(7).is_none());
        reads.confirm(&next, 7, 50);
        assert_eq!(second.try_recv(), Ok(50));
        assert_eq!(first.try_recv(), Err(TryRecvError::Empty));
        assert_eq!(last.try_recv(), Err(TryRecvError::Empty));
        let end = reads.seal(7).unwrap();
        reads.confirm(&start, 7, 48);
        assert_eq!(first.try_recv(), Ok(48));
        assert_eq!(last.try_recv(), Err(TryRecvError::Empty));
        reads.confirm(&end, 7, 51);
        assert_eq!(last.try_recv(), Ok(51));
    }

    #[test]
    fn stepdown_cancellation_and_wrong_term_fail_closed() {
        let mut reads = Reads::default();
        let (tx, mut a) = channel();
        reads.enqueue(tx);
        let old = reads.seal(1).unwrap();
        let (tx, mut b) = channel();
        reads.enqueue(tx);
        let other = reads.seal(1).unwrap();
        let (tx, mut waiting) = channel();
        reads.enqueue(tx);
        reads.clear();
        assert_eq!(a.try_recv(), Err(TryRecvError::Closed));
        assert_eq!(b.try_recv(), Err(TryRecvError::Closed));
        assert_eq!(waiting.try_recv(), Err(TryRecvError::Closed));
        let (tx, rx) = channel();
        reads.enqueue(tx);
        let canceled = reads.seal(2).unwrap();
        let (tx, mut current) = channel();
        reads.enqueue(tx);
        let key = reads.seal(2).unwrap();
        drop(rx);
        reads.expire();
        assert_eq!(reads.active.len(), 1);
        reads.confirm(&old, 2, 10);
        reads.confirm(&other, 2, 10);
        reads.confirm(&canceled, 2, 10);
        assert_eq!(current.try_recv(), Err(TryRecvError::Empty));
        reads.confirm(&key, 3, 11);
        assert_eq!(current.try_recv(), Err(TryRecvError::Closed));
    }
}
