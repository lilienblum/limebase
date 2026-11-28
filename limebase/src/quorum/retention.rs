//! OpenRaft protects logs used by append streams. While sending a snapshot it
//! has no append stream yet, so also reserve the suffix needed after install.
use std::{
    collections::HashMap,
    sync::{Mutex, Weak},
    time::{Duration, Instant},
};

use openraft::{RaftMetrics, async_runtime::WatchReceiver};
use uuid::Uuid;

use super::{Service, TypeConfig};

const REPLAY_IDLE: Duration = Duration::from_secs(30);
// Keep a recent window for ordinary follower catch-up, as OpenRaft does by default.
const KEEP_LOGS: u64 = 1000;

struct Pin {
    transfer: Uuid,
    term: u64,
    through: u64,
    // The sending future owns the pin during local encoding and across
    // individually time-limited chunk requests. After installation, actual
    // log matching must advance to renew it.
    replay_progress: Option<Instant>,
}

#[derive(Default)]
pub(super) struct Retention(Mutex<State>);

#[derive(Default)]
struct State {
    requested: Option<u64>,
    pins: HashMap<u64, Pin>,
}

impl Retention {
    pub(super) fn begin(&self, peer: u64, transfer: Uuid, term: u64, through: u64) -> bool {
        let mut state = self.0.lock().unwrap();
        // A new snapshot may have been published between obtaining the file
        // from the state machine and entering full_snapshot(). Retry with the
        // latest file if the core already has a purge request beyond this one.
        if state.requested.is_some_and(|index| index > through) {
            return false;
        }
        // One streaming session per peer. A retiring worker must not replace
        // the pin of a newer leader or release a concurrent sender's suffix.
        if state.pins.get(&peer).is_some_and(|pin| {
            pin.term > term
                || (pin.term == term && (pin.replay_progress.is_none() || pin.through > through))
        }) {
            return false;
        }
        state.pins.insert(
            peer,
            Pin {
                transfer,
                term,
                through,
                replay_progress: None,
            },
        );
        true
    }

    pub(super) fn finish(&self, peer: u64, transfer: Uuid, installed: bool) {
        let mut state = self.0.lock().unwrap();
        if let Some(pin) = state.pins.get_mut(&peer)
            && pin.transfer == transfer
        {
            if installed {
                pin.replay_progress = Some(Instant::now());
            } else {
                state.pins.remove(&peer);
            }
        }
    }

    fn purge_bound(&self, metrics: &RaftMetrics<TypeConfig>, now: Instant) -> Option<u64> {
        let target = metrics.snapshot?.index.checked_sub(KEEP_LOGS)?;
        let mut state = self.0.lock().unwrap();
        state.pins.retain(|peer, pin| {
            if metrics.current_term > pin.term {
                return false;
            }
            let Some(last_progress) = &mut pin.replay_progress else {
                return true;
            };
            let matched = metrics
                .replication
                .as_ref()
                .and_then(|all| all.get(peer))
                .and_then(Option::as_ref);
            if let Some(id) = matched
                && metrics.current_term == pin.term
                && id.index > pin.through
            {
                pin.through = id.index;
                *last_progress = now;
                if pin.through >= target {
                    return false;
                }
            }
            now.duration_since(*last_progress) < REPLAY_IDLE
        });
        let safe = state
            .pins
            .values()
            .fold(target, |bound, pin| bound.min(pin.through));
        if state.requested.max(metrics.purged.map(|id| id.index)) >= Some(safe) {
            return None;
        }
        // A transfer racing the queued trigger must see its bound even when
        // OpenRaft defers the actual purge for an ongoing append stream.
        state.requested = Some(safe);
        Some(safe)
    }
}

pub(super) async fn purge(node: Weak<Service>) {
    let mut interval = tokio::time::interval(Duration::from_secs(1));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        interval.tick().await;
        let Some(service) = node.upgrade() else { break };
        let metrics = service.raft.metrics();
        let cutoff = {
            let current = metrics.borrow_watched();
            if current.running_state.is_err() {
                break;
            }
            service
                .network
                .retention
                .purge_bound(&current, Instant::now())
        };
        if let Some(cutoff) = cutoff
            && service.raft.trigger().purge_log(cutoff).await.is_err()
        {
            break;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use openraft::testing::log_id;
    use std::collections::BTreeMap;

    #[test]
    fn idle_replay_expires_and_a_superseded_sender_cannot_release_its_successor() {
        let retention = Retention::default();
        let mut m = RaftMetrics::<TypeConfig>::new_initial(1);
        m.current_term = 2;
        m.snapshot = Some(log_id::<TypeConfig>(2, 1, 3000));
        let first = Uuid::new_v4();
        let second = Uuid::new_v4();
        assert!(retention.begin(2, first, 1, 50));
        assert!(retention.begin(2, second, 2, 200));
        assert!(!retention.begin(2, Uuid::new_v4(), 1, 50));
        assert!(!retention.begin(2, Uuid::new_v4(), 2, 200));
        retention.finish(2, first, false);
        assert_eq!(retention.purge_bound(&m, Instant::now()), Some(200));
        assert!(!retention.begin(3, Uuid::new_v4(), 2, 100));

        retention.finish(2, second, true);
        let now = Instant::now();
        m.replication = Some(BTreeMap::from([(2, Some(log_id::<TypeConfig>(2, 1, 500)))]));
        assert_eq!(retention.purge_bound(&m, now + REPLAY_IDLE / 2), Some(500));
        assert_eq!(retention.purge_bound(&m, now + REPLAY_IDLE), None);
        assert_eq!(retention.purge_bound(&m, now + 2 * REPLAY_IDLE), Some(2000));
    }
}
