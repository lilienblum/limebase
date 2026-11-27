//! Reachability observations are local. Only the lease owner may propose removing
//! a route, with corroboration from an independent member at the same directory revision.
use super::*;
use futures_util::{StreamExt, stream::FuturesUnordered};
use std::collections::{BTreeMap, BTreeSet};

const SUSPECT_FOR: Duration = Duration::from_secs(15);
const MAX_CHECKS: usize = 4;

// A responding witness needs an uninterrupted observation window even if it
// was found on the last probe of the search. Later replies do not extend it.
fn inspection_deadline(search_until: Instant, first_response: Option<Instant>) -> Instant {
    first_response.map_or(search_until, |start| start + SUSPECT_FOR + FAILOVER)
}

struct Failure {
    version: Receipt,
    address: String,
    since: Instant,
    last: Instant,
}

#[derive(Default)]
pub(super) struct Observations(std::sync::Mutex<BTreeMap<Uuid, Failure>>);

impl Observations {
    fn record(&self, id: Uuid, version: Receipt, address: &str, reachable: bool, now: Instant) {
        let mut entries = self.0.lock().unwrap();
        entries.retain(|_, f| now.duration_since(f.last) < FAILOVER && f.version == version);
        if reachable {
            entries.remove(&id);
        } else {
            let f = entries.entry(id).or_insert_with(|| Failure {
                version,
                address: address.to_string(),
                since: now,
                last: now,
            });
            if f.address != address {
                f.address = address.to_string();
                f.since = now;
            }
            f.last = now;
        }
    }

    fn stale(&self, id: Uuid, version: Receipt, address: &str, now: Instant) -> bool {
        self.0.lock().unwrap().get(&id).is_some_and(|f| {
            f.version == version
                && f.address == address
                && now.duration_since(f.since) >= SUSPECT_FOR
                && now.duration_since(f.last) < FAILOVER
        })
    }
}

#[derive(Serialize, Deserialize)]
struct Identity {
    id: Uuid,
    node: String,
}

#[derive(Serialize, Deserialize)]
struct Probe {
    version: Receipt,
    member: Uuid,
}

pub(super) fn routes() -> Router<Coordinator> {
    Router::new()
        .route("/cluster/v1/identity", get(identity))
        .route("/cluster/v1/observe", post(observe))
}

async fn identity(State(coordinator): State<Coordinator>) -> Json<Identity> {
    let state = &coordinator.0.state;
    Json(Identity {
        id: state.id,
        node: state.node.to_string(),
    })
}

async fn observe(State(coordinator): State<Coordinator>, Json(probe): Json<Probe>) -> StatusCode {
    let state = &coordinator.0.state;
    let Some(directory) = state.directory().filter(|d| d.version == probe.version) else {
        return StatusCode::CONFLICT;
    };
    let Some(address) = directory
        .members
        .get(&probe.member)
        .and_then(|m| m.address.as_deref())
    else {
        return StatusCode::NOT_FOUND;
    };
    if state
        .check_address(probe.member, directory.version, address)
        .await
    {
        StatusCode::OK
    } else if state.stale(probe.member, address) {
        StatusCode::NO_CONTENT
    } else {
        StatusCode::ACCEPTED
    }
}

impl Control {
    pub(super) fn stale(&self, id: Uuid, address: &str) -> bool {
        self.directory().is_some_and(|d| {
            self.maintenance
                .stale(id, d.version, address, Instant::now())
        })
    }

    async fn check_address(&self, id: Uuid, version: Receipt, address: &str) -> bool {
        let reachable = if let Ok(url) = Url::parse(address) {
            self.peer_get::<Identity>(&url, "cluster/v1/identity")
                .await
                .is_some_and(|peer| peer.id == id && peer.node == url.as_str())
        } else {
            false
        };
        if self.directory().is_some_and(|d| d.version == version) {
            self.maintenance
                .record(id, version, address, reachable, Instant::now());
        }
        reachable
    }

    async fn ask_witness(&self, address: &str, probe: &Probe) -> Option<StatusCode> {
        let endpoint = Url::parse(address).ok()?.join("cluster/v1/observe").ok()?;
        self.client
            .post(endpoint)
            .bearer_auth(&self.secret)
            .timeout(2 * TICK)
            .json(probe)
            .send()
            .await
            .ok()
            .map(|r| r.status())
    }

    async fn inspect_member(
        &self,
        directory: Arc<ClusterDirectory>,
        id: Uuid,
        last_witness: Uuid,
    ) -> Option<Uuid> {
        let member = &directory.members[&id];
        let Some(address) = member.address.as_deref() else {
            // A second, quorum-approved change retires a voter whose route was removed.
            let _ = self
                .change(directory.version, id, member.clone(), None, None)
                .await;
            return None;
        };
        let mut witnesses = directory
            .members
            .range((
                std::ops::Bound::Excluded(last_witness),
                std::ops::Bound::Unbounded,
            ))
            .chain(directory.members.range(..=last_witness))
            .filter(|(other, _)| **other != id && **other != self.id)
            .filter_map(|(id, m)| Some((*id, m.address.as_deref()?)))
            .cycle();
        let mut witness = witnesses.next();
        let mut attempted = None;
        let probe = Probe {
            version: directory.version,
            member: id,
        };
        // Bound each investigation. Failed addresses are revisited by the sweep.
        let search_until = Instant::now() + SUSPECT_FOR * 2;
        let mut first_response = None;
        while Instant::now() < inspection_deadline(search_until, first_response)
            && self.membership_lease().is_some()
            && self
                .directory()
                .is_some_and(|current| current.version == directory.version)
        {
            if self.check_address(id, directory.version, address).await {
                break;
            }
            let Some((witness_id, peer)) = witness else {
                break;
            };
            attempted = Some(witness_id);
            match self.ask_witness(peer, &probe).await {
                Some(StatusCode::OK) => break,
                Some(StatusCode::NO_CONTENT) if self.stale(id, address) => {
                    let next = member.voter.then_some(ClusterMember {
                        voter: true,
                        address: None,
                    });
                    let _ = self
                        .change(
                            directory.version,
                            id,
                            member.clone(),
                            next,
                            Some(witness_id),
                        )
                        .await;
                    break;
                }
                Some(StatusCode::ACCEPTED | StatusCode::NO_CONTENT) => {
                    first_response.get_or_insert_with(Instant::now);
                }
                _ => {
                    first_response = None;
                    witness = witnesses.next();
                }
            }
            tokio::time::sleep(TICK).await;
        }
        attempted
    }
}

pub(super) async fn maintain(state: Arc<Control>) {
    let mut interval = tokio::time::interval(TICK);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut cursor = Uuid::nil();
    let mut active = BTreeSet::new();
    let mut last_witness = BTreeMap::new();
    let mut work = FuturesUnordered::new();
    loop {
        tokio::select! {
            Some((done, witness)) = work.next(), if !work.is_empty() => {
                active.remove(&done);
                if let Some(witness) = witness {
                    last_witness.insert(done, witness);
                } else {
                    last_witness.remove(&done);
                }
            },
            _ = interval.tick() => {
                if active.len() >= MAX_CHECKS || state.membership_lease().is_none() { continue }
                let Some(directory) = state.directory() else { continue };
                last_witness.retain(|id, _| directory.members.contains_key(id));
                let mut eligible = directory.members.keys().copied().filter(|id| *id != state.id && !active.contains(id));
                let next = eligible.clone().find(|id| *id > cursor).or_else(|| eligible.next());
                if let Some(id) = next {
                    cursor = id;
                    active.insert(id);
                    let control = &state;
                    let previous = last_witness.get(&id).copied().unwrap_or_default();
                    work.push(async move { (id, control.inspect_member(directory, id, previous).await) });
                }
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn a_witness_found_late_gets_time_to_corroborate() {
        let start = Instant::now();
        let search_until = start + SUSPECT_FOR * 2;
        let found = search_until - TICK;
        assert_eq!(inspection_deadline(search_until, None), search_until);
        assert!(inspection_deadline(search_until, Some(found)) > found + SUSPECT_FOR);
    }

    #[test]
    fn stale_addresses_require_sustained_fresh_revision_specific_observations() {
        let observations = Observations::default();
        let id = Uuid::new_v4();
        let v = Receipt {
            revision: 1,
            id: Uuid::new_v4(),
        };
        let start = Instant::now();
        for t in 0..=SUSPECT_FOR.as_secs() {
            let now = start + Duration::from_secs(t);
            observations.record(id, v, "west", false, now);
            assert_eq!(
                observations.stale(id, v, "west", now),
                t == SUSPECT_FOR.as_secs()
            );
        }
        let now = start + SUSPECT_FOR;
        assert!(!observations.stale(id, v, "east", now));
        assert!(!observations.stale(id, Receipt { revision: 2, ..v }, "west", now));
        assert!(!observations.stale(id, v, "west", now + FAILOVER));
        observations.record(id, v, "west", true, now);
        assert!(!observations.stale(id, v, "west", now));
    }
}
