//! Authenticated request/reply RPCs between the fixed, enrolled voters.
use super::{Network, Quorum, TypeConfig, snapshot::SnapshotFile};
use anyhow::{Context, Result, ensure};
use openraft::{
    BasicNode, OptionalSend, RPCTypes, RaftNetworkFactory, RaftNetworkV2,
    errors::{RPCError, ReplicationClosed, StreamingError, Timeout, Unreachable},
    network::RPCOption,
    raft::{
        AppendEntriesRequest, AppendResult, SnapshotResponse, StreamAppendResult,
        TransferLeaderRequest, TransferLeaderResponse, VoteRequest, VoteResponse,
    },
    type_config::alias::{SnapshotOf, VoteOf},
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{collections::HashMap, future::Future, sync::Arc, time::Duration};
use tokio::sync::Semaphore;
use uuid::Uuid;

mod transfer;
pub(super) use transfer::Inbox;
use transfer::{Chunk, Start};

// Storage caps each append batch at 64 MiB. Leave room for RPC framing.
pub(crate) const MAX_PEER_BYTES: usize = 65 * 1024 * 1024;
const MAX_REPLY: usize = 64 * 1024;

#[derive(Serialize, Deserialize)]
enum Rpc {
    Append(AppendEntriesRequest<TypeConfig>),
    Vote(VoteRequest<TypeConfig>),
    PreVote(VoteRequest<TypeConfig>),
    TransferLeader(TransferLeaderRequest<TypeConfig>),
    Start(Start),
    Chunk(Chunk),
    Abort(Uuid),
}

impl Rpc {
    fn action(&self) -> RPCTypes {
        match self {
            Self::Append(_) => RPCTypes::AppendEntries,
            Self::Vote(_) | Self::PreVote(_) => RPCTypes::Vote,
            Self::TransferLeader(_) => RPCTypes::TransferLeader,
            _ => RPCTypes::InstallSnapshot,
        }
    }
}

// Both request and response identify the deployment, sender and intended recipient.
// Check this prefix before deserializing or handing anything to the local Raft core.
fn packet(group: [u8; 32], from: u64, to: u64, value: &impl Serialize) -> Result<Vec<u8>> {
    let mut bytes = Vec::from(group);
    bytes.extend_from_slice(&from.to_le_bytes());
    bytes.extend_from_slice(&to.to_le_bytes());
    let bytes = postcard::to_extend(value, bytes)?;
    ensure!(bytes.len() <= MAX_PEER_BYTES, "quorum RPC too large");
    Ok(bytes)
}

fn unpack(bytes: &[u8], group: [u8; 32], local: u64, voters: usize) -> Result<(u64, &[u8])> {
    ensure!(bytes.len() <= MAX_PEER_BYTES, "quorum RPC too large");
    let bytes = super::payload(group, bytes)?;
    let (from, bytes) = bytes.split_first_chunk::<8>().context("missing sender")?;
    let (to, body) = bytes
        .split_first_chunk::<8>()
        .context("missing recipient")?;
    let from = u64::from_le_bytes(*from);
    ensure!(
        u64::from_le_bytes(*to) == local
            && super::voter_slot(from, voters).is_some()
            && super::voter_slot(from, voters) != super::voter_slot(local, voters),
        "quorum RPC addressed to different member"
    );
    Ok((from, body))
}

pub(super) struct Factory {
    id: u64,
    network: Arc<Network>,
    lanes: HashMap<u64, Arc<Lanes>>,
}

impl Factory {
    pub(super) fn new(id: u64, network: Arc<Network>) -> Self {
        Self {
            id,
            network,
            lanes: HashMap::new(),
        }
    }
}

struct Lanes {
    control: Semaphore,
    append: Semaphore,
    snapshot: Semaphore,
}

impl Default for Lanes {
    fn default() -> Self {
        Self {
            control: Semaphore::new(4),
            append: Semaphore::new(1),
            snapshot: Semaphore::new(2),
        }
    }
}

#[derive(Clone)]
pub(super) struct Peer {
    local: u64,
    target: u64,
    network: Arc<Network>,
    lanes: Arc<Lanes>,
}

impl RaftNetworkFactory<TypeConfig> for Factory {
    type Network = Peer;

    // OpenRaft creates separate heartbeat, replication and snapshot workers. The shared
    // reqwest pool can open concurrent HTTP/1 connections and multiplex HTTP/2 RPCs.
    async fn new_client(&mut self, target: u64, _node: &BasicNode) -> Peer {
        Peer {
            local: self.id,
            target,
            network: self.network.clone(),
            lanes: self.lanes.entry(target).or_default().clone(),
        }
    }
}

impl Peer {
    async fn call<T: DeserializeOwned>(
        &self,
        rpc: Rpc,
        ttl: Duration,
    ) -> Result<T, RPCError<TypeConfig>> {
        let action = rpc.action();
        let lane = match &rpc {
            Rpc::Append(req) if !req.entries.is_empty() => &self.lanes.append,
            Rpc::Start(_) | Rpc::Chunk(_) | Rpc::Abort(_) => &self.lanes.snapshot,
            _ => &self.lanes.control,
        };
        let send = async {
            let _permit = lane.try_acquire().context("peer RPC capacity exhausted")?;
            let url = super::voter_slot(self.target, self.network.urls.len())
                .and_then(|i| self.network.urls.get(i))
                .context("target outside fixed quorum roster")?;
            let body = packet(self.network.group, self.local, self.target, &rpc)?;
            let mut response = self
                .network
                .client
                .post(format!("{url}/cluster/quorum/message"))
                .bearer_auth(&self.network.token)
                .body(body)
                .send()
                .await?
                .error_for_status()?;
            let mut data = Vec::new();
            while let Some(chunk) = response.chunk().await? {
                ensure!(
                    data.len() + chunk.len() <= MAX_REPLY,
                    "oversized quorum RPC response"
                );
                data.extend_from_slice(&chunk);
            }
            let (from, body) = unpack(
                &data,
                self.network.group,
                self.local,
                self.network.urls.len(),
            )?;
            ensure!(from == self.target, "unexpected quorum RPC responder");
            Ok::<_, anyhow::Error>(postcard::from_bytes(body)?)
        };
        tokio::time::timeout(ttl, send)
            .await
            .map_err(|_| {
                RPCError::Timeout(Timeout {
                    action,
                    id: self.local,
                    target: self.target,
                    timeout: ttl,
                })
            })?
            .map_err(|err| RPCError::Unreachable(Unreachable::from_string(format!("{err:#}"))))
    }
}

impl RaftNetworkV2<TypeConfig> for Peer {
    type SnapshotData = SnapshotFile;

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<AppendResult<TypeConfig>, RPCError<TypeConfig>> {
        // OpenRaft supplies a heartbeat interval even for nonempty log batches.
        // Give a data transfer time to finish while the separate heartbeat
        // worker continues checking leadership on the shorter deadline.
        let timeout = if rpc.entries.is_empty() {
            option.soft_ttl()
        } else {
            option.soft_ttl().max(Duration::from_secs(2))
        };
        let result: StreamAppendResult<TypeConfig> = self.call(Rpc::Append(rpc), timeout).await?;
        Ok(result.map_err(Into::into))
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        self.call(Rpc::Vote(rpc), option.soft_ttl()).await
    }

    async fn pre_vote(
        &mut self,
        rpc: VoteRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        self.call(Rpc::PreVote(rpc), option.soft_ttl()).await
    }

    async fn transfer_leader(
        &mut self,
        rpc: TransferLeaderRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<TransferLeaderResponse<TypeConfig>, RPCError<TypeConfig>> {
        self.call(Rpc::TransferLeader(rpc), option.soft_ttl()).await
    }

    async fn full_snapshot(
        &mut self,
        vote: VoteOf<TypeConfig>,
        snapshot: SnapshotOf<TypeConfig, SnapshotFile>,
        cancel: impl Future<Output = ReplicationClosed> + OptionalSend + 'static,
        option: RPCOption,
    ) -> Result<SnapshotResponse<TypeConfig>, StreamingError<TypeConfig>> {
        tokio::select! {
            biased;
            closed = cancel => Err(closed.into()),
            result = self.send_snapshot(vote, snapshot, option) => result,
        }
    }
}

impl Quorum {
    pub async fn receive(&self, bytes: &[u8]) -> Result<Vec<u8>> {
        let service = &self.0;
        let group = service.network.group;
        let (from, body) = unpack(bytes, group, service.id, service.network.urls.len())?;
        ensure!(!service.disk.retired(from), "retired voter incarnation");
        let rpc: Rpc = postcard::from_bytes(body)?;
        let raft = &service.raft;
        let check = |vote: &VoteOf<TypeConfig>| {
            ensure!(
                vote.leader_id.voted_for == from,
                "quorum vote sender mismatch"
            );
            Ok::<_, anyhow::Error>(())
        };
        match rpc {
            Rpc::Append(req) => {
                check(&req.vote)?;
                let result: StreamAppendResult<TypeConfig> =
                    raft.append_entries(req).await?.map_err(Into::into);
                packet(group, service.id, from, &result)
            }
            Rpc::Vote(req) => {
                check(&req.vote)?;
                packet(group, service.id, from, &raft.vote(req).await?)
            }
            Rpc::PreVote(req) => {
                check(&req.vote)?;
                packet(group, service.id, from, &raft.pre_vote(req).await?)
            }
            Rpc::TransferLeader(req) => {
                check(req.from_leader())?;
                packet(
                    group,
                    service.id,
                    from,
                    &raft.handle_transfer_leader(req).await?,
                )
            }
            Rpc::Start(start) => {
                check(&start.vote)?;
                service.inbox.start(from, start).await?;
                packet(group, service.id, from, &())
            }
            Rpc::Chunk(chunk) => {
                let response = match service.inbox.push(from, chunk).await? {
                    Some((vote, snapshot)) => {
                        Some(raft.install_full_snapshot(vote, snapshot).await?)
                    }
                    None => None,
                };
                packet(group, service.id, from, &response)
            }
            Rpc::Abort(id) => {
                service.inbox.abort(from, id);
                packet(group, service.id, from, &())
            }
        }
    }
}

#[cfg(test)]
pub(crate) fn test_vote_packet(
    deployment: Uuid,
    urls: &[&str],
    from: u64,
    to: u64,
) -> Result<Vec<u8>> {
    use sha2::{Digest, Sha256};
    let group = Sha256::digest(postcard::to_allocvec(&(
        "limebase/openraft/v1",
        deployment,
        urls,
    ))?)
    .into();
    packet(
        group,
        from,
        to,
        &Rpc::PreVote(VoteRequest::new(openraft::Vote::new(1, from), None)),
    )
}

#[cfg(test)]
mod cluster_tests;
#[cfg(test)]
mod tests;
