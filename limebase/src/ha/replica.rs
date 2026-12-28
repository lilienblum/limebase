//! Non-voting readers pull durable, committed entries. No voter tracks their
//! progress. A reader below the trim floor installs an authenticated snapshot.
use super::*;
use crate::http::{authorized, unauthorized};
use axum::{
    body::Body,
    extract::{Path as Params, Request, State},
    http::StatusCode,
    response::{IntoResponse, Response},
};
use consensus::Status;
use hmac::{Hmac, KeyInit, Mac};
use prost::Message as _;
use raft::prelude::{Entry, HardState};
use service::Node;
use sha2::Sha256;
use tokio::sync::watch;

const SNAPSHOT: &str = "x-limebase-reseed";
const PROBE: &str = "x-limebase-probe";
const MAX_FRAME: usize = consensus::MAX_PAYLOAD + 128 * 1024;
const POLL: Duration = Duration::from_secs(8);

// Readers have the database key but never need a Raft voting credential.
// Bind the ordered set and allowlist so a misrouted reader fails closed.
pub(super) fn credential(cfg: &LocalConfig) -> Result<String> {
    let mut mac = Hmac::<Sha256>::new_from_slice(&cfg.key)?;
    mac.update(b"limebase/read-replica/v2");
    mac.update(cfg.cluster_id.as_bytes());
    mac.update(&serde_json::to_vec(&(
        &cfg.peers,
        cfg.databases
            .iter()
            .map(DatabaseName::as_str)
            .collect::<Vec<_>>(),
    ))?);
    Ok(hex::encode(mac.finalize().into_bytes()))
}

// Knowing the bearer token alone must not allow forging journal contents.
fn key(
    secret: &[u8; 32],
    auth: &str,
    donor: u64,
    after: u64,
    nonce: Uuid,
    snapshot: bool,
) -> Hmac<Sha256> {
    let label = format!("follow/v1:{auth}:{donor}:{after}:{nonce}:{snapshot}");
    let derived = Hmac::<Sha256>::new_from_slice(secret)
        .expect("32-byte database key")
        .chain_update(label.as_bytes())
        .finalize()
        .into_bytes();
    Hmac::new_from_slice(&derived).expect("32-byte reader key")
}

fn header(status: Status) -> Vec<u8> {
    let mut data = status.term.to_le_bytes().to_vec();
    data.extend_from_slice(&status.committed.to_le_bytes());
    data
}

fn sign(mut bytes: Vec<u8>, mac: Hmac<Sha256>) -> Vec<u8> {
    let tag = mac.chain_update(&bytes).finalize().into_bytes();
    bytes.extend_from_slice(&tag);
    bytes
}

pub(super) async fn serve(
    State(node): State<Arc<Node>>,
    Params((after, nonce)): Params<(u64, Uuid)>,
    req: Request,
) -> Response {
    if !authorized(req.headers(), &node.reader_auth) {
        return unauthorized();
    }
    let mut watch = node.group.status.clone();
    let probe = req.headers().contains_key(PROBE);
    if !probe {
        // Idle subscribers hold no journal transaction or writer lock.
        let _ =
            tokio::time::timeout(POLL, watch.wait_for(|s| !s.ready || s.committed != after)).await;
    }
    let status = *watch.borrow();
    if !status.ready || after > status.committed {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    let journal = node.group.journal.clone();
    let auth = |full| {
        key(
            &node.cfg.key,
            &node.reader_auth,
            status.id,
            after,
            nonce,
            full,
        )
    };
    let signing = auth(false);
    if probe || status.committed == after {
        // Advertise the leader immediately, even before a large bootstrap.
        return sign(header(status), signing).into_response();
    }
    let result = tokio::task::spawn_blocking(move || batch(&journal, status, after, signing)).await;
    match result {
        Ok(Ok(Some(data))) => data.into_response(),
        Ok(Ok(None)) => {
            let Ok(slot) = node.reader_snapshots.clone().try_acquire_owned() else {
                return StatusCode::TOO_MANY_REQUESTS.into_response();
            };
            // Unlike voter disk repair, a read-only copy needs no new quorum
            // fence. Everything in the snapshot has already committed.
            let mut response = repair::stream(
                node.group.journal.clone(),
                status.committed,
                status.term,
                auth(true),
                slot,
            );
            response
                .headers_mut()
                .insert(SNAPSHOT, "1".parse().unwrap());
            response
        }
        _ => StatusCode::SERVICE_UNAVAILABLE.into_response(),
    }
}

fn batch(
    journal: &Journal,
    status: Status,
    after: u64,
    key: Hmac<Sha256>,
) -> Result<Option<Vec<u8>>> {
    let c = journal.reader()?;
    let hard = storage::hard_state(&c)?;
    ensure!(
        hard.term == status.term && hard.commit >= status.committed,
        "voter changed"
    );
    let floor: u64 = c.query_row("SELECT floor FROM state", [], |r| r.get(0))?;
    if after < floor {
        return Ok(None);
    }
    let mut bytes = header(status);
    let mut query = c.prepare("SELECT entry FROM log WHERE i>? AND i<=? ORDER BY i LIMIT 256")?;
    let mut rows = query.query(journal_db::params![after, status.committed])?;
    while let Some(row) = rows.next()? {
        let data = row.blob(0)?;
        if bytes.len() + 4 + data.len() + 32 > MAX_FRAME {
            break;
        }
        bytes.extend_from_slice(&u32::try_from(data.len())?.to_le_bytes());
        bytes.extend_from_slice(data);
    }
    ensure!(bytes.len() > 16, "missing committed entry");
    Ok(Some(sign(bytes, key)))
}

fn apply(
    journal: &Journal,
    prior: Status,
    key: Hmac<Sha256>,
    frame: Bytes,
) -> Result<(HardState, u64)> {
    use bytes::Buf;
    ensure!(
        (48..=MAX_FRAME).contains(&frame.len()),
        "invalid reader frame"
    );
    let (body, tag) = frame.split_at(frame.len() - 32);
    key.chain_update(body)
        .verify_slice(tag)
        .map_err(|_| anyhow::anyhow!("invalid reader signature"))?;
    let mut body = body;
    let term = body.get_u64_le();
    let head = body.get_u64_le();
    ensure!(term >= prior.term && term > 0, "reader term regressed");
    let mut index = prior.committed;
    let mut entries = Vec::new();
    while !body.is_empty() {
        ensure!(body.len() >= 4, "short reader frame");
        let n = body.get_u32_le() as usize;
        let (entry, rest) = body.split_at_checked(n).context("short reader entry")?;
        let entry = Entry::decode(entry)?;
        index = index.checked_add(1).context("reader index overflow")?;
        ensure!(
            entry.index == index && entry.term > 0 && entry.term <= term,
            "broken reader suffix"
        );
        entries.push(entry);
        body = rest;
    }
    ensure!(
        head >= index && (prior.leader == 0 || index > prior.committed || head == index),
        "invalid advertised commit"
    );
    let h = HardState {
        term,
        commit: index,
        ..Default::default()
    };
    if !entries.is_empty() || prior.term != term {
        journal.save(&entries, Some(&h))?;
    }
    Ok((h, head - index))
}

pub(super) fn follow(
    cfg: &LocalConfig,
    journal: Journal,
    auth: String,
    topology: &Topology,
) -> Result<Group> {
    let h = journal.hard()?;
    let (state, status) = watch::channel(Status {
        term: h.term,
        committed: h.commit,
        ..Default::default()
    });
    let mut routes = topology.subscribe();
    let n = cfg.peers.len();
    let secret = cfg.key;
    let disk = journal.clone();
    tokio::spawn(async move {
        let mut i = routes.borrow().preferred_id as usize - 1;
        while !state.is_closed() {
            let prior = *state.borrow();
            let donor = i as u64 + 1;
            let pull = fetch(&mut routes, &secret, &auth, donor, prior, &disk);
            let result = tokio::select! {
                _ = state.closed() => break,
                result = pull => result,
            };
            match result {
                Ok(None) => {
                    // Probe the new origin immediately without waiting for the old long poll.
                    state.send_replace(Status {
                        leader: 0,
                        replica_lag_entries: None,
                        ..prior
                    });
                }
                Ok(Some((h, lag))) => {
                    state.send_replace(Status {
                        leader: donor,
                        replica_lag_entries: Some(lag),
                        committed: h.commit,
                        term: h.term,
                        ..Default::default()
                    });
                }
                Err(err) => {
                    log::debug!("Replica follow from voter {donor}: {err:#}");
                    state.send_replace(Status {
                        leader: 0,
                        replica_lag_entries: None,
                        ..prior
                    });
                    i = (i + 1) % n;
                    tokio::time::sleep(Duration::from_millis(150)).await;
                }
            }
        }
    });
    // There is no Raft worker, proposal receiver, or archive exporter here.
    let (events, _) = std::sync::mpsc::sync_channel(0);
    Ok(Group {
        pending_reads: Default::default(),
        events: Arc::new(events),
        status,
        journal,
        archived: Default::default(),
    })
}

async fn fetch(
    routes: &mut watch::Receiver<Arc<topology::Active>>,
    secret: &[u8; 32],
    auth: &str,
    donor: u64,
    prior: Status,
    journal: &Journal,
) -> Result<Option<(HardState, u64)>> {
    let active = routes.borrow_and_update().clone();
    let i = donor as usize - 1;
    let peer = &active.endpoints.voters[i];
    let nonce = Uuid::new_v4();
    let after = prior.committed;
    let url = peer.join(&format!("cluster/v1/raft/follow/{after}/{nonce}"))?;
    let mut request = active.clients.stream.post(url).bearer_auth(auth);
    if prior.leader == 0 {
        request = request.header(PROBE, "1");
    }
    // Only interrupt the request before headers. Once a journal install has
    // begun, observe its durable result before requesting another suffix.
    let response = tokio::select! {
        _ = routes.wait_for(|next| next.endpoints.voters[i] != *peer) => return Ok(None),
        result = tokio::time::timeout(POLL + Duration::from_secs(3), request.send()) => result??,
    };
    ensure!(
        response.status() == StatusCode::OK,
        "voter returned {}",
        response.status()
    );
    let snapshot = response.headers().contains_key(SNAPSHOT);
    let signing = key(secret, auth, donor, after, nonce, snapshot);
    let disk = journal.clone();
    if snapshot {
        Ok(Some((
            repair::receive_replica(disk, signing, response).await?,
            0,
        )))
    } else {
        let frame =
            axum::body::to_bytes(Body::from_stream(response.bytes_stream()), MAX_FRAME).await?;
        tokio::task::spawn_blocking(move || apply(&disk, prior, signing, frame))
            .await?
            .map(Some)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::test_key;
    use raft::Storage;

    #[test]
    fn only_accept_the_signed_contiguous_committed_prefix() -> Result<()> {
        let root = tempfile::tempdir()?;
        let voter = Journal::open(root.path(), 3, &test_key())?;
        let entries = [1, 2, 3].map(|index| Entry {
            index,
            term: 2,
            ..Default::default()
        });
        voter.save(
            &entries,
            Some(&HardState {
                term: 2,
                commit: 2,
                ..Default::default()
            }),
        )?;
        let source = Status {
            term: 2,
            committed: 2,
            ..Default::default()
        };
        let reader_dir = tempfile::tempdir()?;
        let reader = Journal::open(reader_dir.path(), 0, &test_key())?;
        let secret = test_key();
        let auth = hex::encode(test_key());
        let nonce = Uuid::new_v4();
        let signing = || key(&secret, &auth, 1, 0, nonce, false);
        let data = batch(&voter, source, 0, signing())?.unwrap();
        let mut damaged = data.clone();
        damaged[16] ^= 1;
        let prior = Status::default();
        assert!(apply(&reader, prior, signing(), damaged.into()).is_err());
        for wrong in [
            key(&secret, &auth, 1, 0, Uuid::new_v4(), false),
            key(&test_key(), &auth, 1, 0, nonce, false),
            key(&secret, &hex::encode(test_key()), 1, 0, nonce, false),
        ] {
            assert!(apply(&reader, prior, wrong, data.clone().into()).is_err());
        }
        let gap = batch(&voter, source, 1, signing())?.unwrap();
        assert!(apply(&reader, prior, signing(), gap.into()).is_err());
        assert_eq!(reader.last_index()?, 0);
        let (h, lag) = apply(&reader, prior, signing(), data.clone().into())?;
        assert_eq!((h.commit, lag, reader.last_index()?), (2, 0, 2));
        assert!(apply(&reader, source, signing(), data.into()).is_err());
        assert_eq!(reader.hard()?, h);
        Ok(())
    }
}
