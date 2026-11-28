//! Fixed-membership Raft group for conditional object publication. A successful mutation
//! is the result of applying a committed Raft entry. Peers acknowledge append only after
//! their stable store has persisted both the entries and the current vote.
mod blob;
pub(crate) use blob::{MAX_PARTS, PART_BYTES};
mod disk;
mod driver;
mod peer;
pub(crate) use driver::campaign_delay_ticks;
mod snapshot;

use std::{
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use reqwest::{Client, Url};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::sync::{mpsc, oneshot};
use uuid::Uuid;

pub const MAX_MESSAGE_BYTES: usize = 128 * 1024 * 1024;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
const MAILBOX: usize = 256;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Condition {
    Any,
    Absent,
    Version(u64),
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Command {
    Stage {
        #[serde(with = "serde_bytes")]
        value: Vec<u8>,
    },
    Assemble {
        key: String,
        condition: Condition,
        parts: Vec<u64>,
    },
    ReadPart {
        key: String,
        version: u64,
        part: u64,
    },
    Put {
        key: String,
        #[serde(with = "serde_bytes")]
        value: Vec<u8>,
        condition: Condition,
    },
    Delete {
        key: String,
        condition: Condition,
    },
    Get {
        key: String,
    },
    List {
        prefix: String,
        after: Option<String>,
    },
}

impl Command {
    // A deterministic request error must never enter Raft: every voter would
    // otherwise encounter the same invalid operation when replaying its log.
    fn validate(&self) -> Result<()> {
        let key = match self {
            Self::Put { key, value, .. } => {
                ensure!(value.len() <= driver::MAX_OBJECT, "quorum object too large");
                key
            }
            Self::Stage { value } => {
                ensure!(
                    !value.is_empty() && value.len() <= blob::PART_BYTES,
                    "invalid blob part"
                );
                return Ok(());
            }
            Self::Assemble { key, parts, .. } => {
                ensure!(
                    !parts.is_empty()
                        && parts.len() <= blob::MAX_PARTS
                        && parts.windows(2).all(|p| p[0] < p[1]),
                    "invalid staged parts"
                );
                key
            }
            Self::Get { key } | Self::ReadPart { key, .. } | Self::Delete { key, .. } => key,
            Self::List { prefix, after } => {
                ensure!(
                    after.as_ref().is_none_or(|k| k.len() <= 16 * 1024),
                    "invalid quorum list cursor"
                );
                prefix
            }
        };
        ensure!(
            key.len() <= 16 * 1024 && !key.starts_with('!'),
            "invalid or reserved quorum object key"
        );
        Ok(())
    }
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Object {
    pub key: String,
    pub version: u64,
    #[serde(with = "serde_bytes")]
    pub value: Vec<u8>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Meta {
    pub key: String,
    pub version: u64,
    pub size: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Outcome {
    Large(Meta),
    Part(#[serde(with = "serde_bytes")] Vec<u8>),
    Stored(u64),
    Precondition,
    Missing,
    Object(Object),
    Objects { entries: Vec<Meta>, more: bool },
    Deleted,
}

type Reply = oneshot::Sender<Result<Outcome>>;
enum Event {
    Peer(raft::eraftpb::Message),
    Install(raft::eraftpb::Message, snapshot::Spool),
    Client(Uuid, Command, Reply),
    Unreachable(u64),
    Snapshot(u64, bool),
}

struct Network {
    group: [u8; 32],
    urls: Vec<String>,
    client: Client,
    token: String,
}

#[derive(Default)]
struct Authority {
    leader_id: AtomicU64,
    local_term: AtomicU64,
}

struct Service {
    inbox: snapshot::Inbox,
    id: u64,
    authority: Arc<Authority>,
    network: Arc<Network>,
    events: mpsc::Sender<Event>,
    task: tokio::task::JoinHandle<()>,
}
impl Drop for Service {
    fn drop(&mut self) {
        self.task.abort();
    }
}

#[derive(Clone)]
pub struct Quorum(Arc<Service>);

/// Opening stable state is separate from joining the network. A voter cannot
/// vote until the deployment registry binds its URL to this disk incarnation.
pub(crate) struct VoterDisk {
    disk: disk::Disk,
    id: u64,
    urls: Vec<String>,
    group: [u8; 32],
}

impl VoterDisk {
    pub(crate) const FILENAME: &str = "quorum.redb";

    pub(crate) fn open(
        dir: &Path,
        local: &str,
        voters: Vec<String>,
        deployment: Uuid,
        bootstrap: bool,
    ) -> Result<Self> {
        fn canonical(url: &str) -> Result<String> {
            let uri = Url::parse(url)?;
            ensure!(
                matches!(uri.scheme(), "http" | "https")
                    && uri.has_host()
                    && uri.username().is_empty()
                    && uri.password().is_none()
                    && uri.query().is_none()
                    && uri.fragment().is_none(),
                "invalid quorum voter URL"
            );
            Ok(uri.as_str().trim_end_matches('/').to_owned())
        }
        let mut urls = voters
            .iter()
            .map(|url| canonical(url))
            .collect::<Result<Vec<_>>>()?;
        urls.sort_unstable();
        ensure!(
            urls.len() >= 3
                && urls.len() % 2 == 1
                && !urls.windows(2).any(|pair| pair[0] == pair[1]),
            "quorum requires an odd number of at least three distinct fixed voters"
        );
        ensure!(
            !deployment.is_nil(),
            "quorum requires a deployment identity"
        );
        let local = canonical(local)?;
        let id = urls
            .iter()
            .position(|u| u == &local)
            .context("local node missing from quorum")? as u64
            + 1;
        let group: [u8; 32] = Sha256::digest(postcard::to_allocvec(&(
            "limebase/raft/v1",
            deployment,
            &urls,
        ))?)
        .into();
        let disk = disk::Disk::open(dir, id, group, bootstrap, urls.len())?;
        Ok(Self {
            disk,
            id,
            urls,
            group,
        })
    }

    pub(crate) fn incarnation(&self) -> Uuid {
        self.disk.incarnation
    }

    pub(crate) fn join(
        self,
        token: String,
        client: Client,
        campaign_delay_ticks: usize,
    ) -> Result<Quorum> {
        ensure!(!token.is_empty(), "missing quorum peer credentials");
        let Self {
            disk,
            id,
            urls,
            group,
        } = self;
        let authority = Arc::new(Authority::default());
        let (events, rx) = mpsc::channel(MAILBOX);
        let network = Arc::new(Network {
            group,
            urls,
            client,
            token,
        });
        let task = driver::start(
            id,
            disk,
            rx,
            events.downgrade(),
            authority.clone(),
            network.clone(),
            campaign_delay_ticks,
        )?;
        Ok(Quorum(Arc::new(Service {
            inbox: Default::default(),
            id,
            authority,
            network,
            events,
            task,
        })))
    }
}

impl Quorum {
    pub fn node_id(&self) -> u64 {
        self.0.id
    }

    pub fn leader_id(&self) -> Option<u64> {
        match self.0.authority.leader_id.load(Ordering::Acquire) {
            0 => None,
            id => Some(id),
        }
    }

    /// Current local leader term, including during an unobserved partition. A
    /// linearizable operation must still obtain a ReadIndex or commit a proposal.
    pub fn leader_term(&self) -> Option<u64> {
        match self.0.authority.local_term.load(Ordering::Acquire) {
            0 => None,
            term => Some(term),
        }
    }

    pub async fn execute(&self, command: Command) -> Result<Outcome> {
        let id = self.leader_id().context("quorum election in progress")?;
        if id == self.node_id() {
            return self.execute_local(command).await;
        }
        command.validate()?;
        let url = &self.0.network.urls[id as usize - 1];
        let body = envelope(self.0.network.group, &postcard::to_allocvec(&command)?)?;
        let mut response = self
            .0
            .network
            .client
            .post(format!("{url}/cluster/quorum/execute"))
            .bearer_auth(&self.0.network.token)
            .timeout(REQUEST_TIMEOUT)
            .body(body)
            .send()
            .await?
            .error_for_status()?;
        let mut data = Vec::new();
        while let Some(chunk) = response.chunk().await? {
            ensure!(
                data.len() + chunk.len() <= MAX_MESSAGE_BYTES,
                "quorum reply too large"
            );
            data.extend_from_slice(&chunk);
        }
        Ok(postcard::from_bytes(payload(self.0.network.group, &data)?)?)
    }

    /// Run only on the leader. Leadership loss or timeout can leave a mutation's
    /// outcome unknown; the caller must resolve it through its conditional receipt.
    pub async fn execute_local(&self, command: Command) -> Result<Outcome> {
        command.validate()?;
        let (tx, rx) = oneshot::channel();
        self.0
            .events
            .try_send(Event::Client(Uuid::new_v4(), command, tx))
            .map_err(|_| anyhow::anyhow!("quorum service busy or stopped"))?;
        tokio::time::timeout(REQUEST_TIMEOUT, rx)
            .await
            .context("quorum request timed out")?
            .context("quorum stopped")?
    }

    pub async fn execute_rpc(&self, bytes: &[u8]) -> Result<Vec<u8>> {
        let command = postcard::from_bytes(payload(self.0.network.group, bytes)?)?;
        let out = self.execute_local(command).await?;
        envelope(self.0.network.group, &postcard::to_allocvec(&out)?)
    }

    pub async fn receive(&self, bytes: &[u8]) -> Result<()> {
        let data = payload(self.0.network.group, bytes)?;
        let (tag, body) = data.split_first().context("missing quorum message type")?;
        if *tag == 1 {
            if let Some((msg, file)) = self.0.inbox.push(body, |msg| self.validate_peer(msg))? {
                self.0
                    .events
                    .try_send(Event::Install(msg, file))
                    .map_err(|_| anyhow::anyhow!("quorum busy installing snapshot"))?;
            }
            return Ok(());
        }
        ensure!(*tag == 0, "invalid quorum message");
        let msg = decode::<raft::eraftpb::Message>(body)?;
        self.validate_peer(&msg)?;
        ensure!(
            msg.get_msg_type() != raft::eraftpb::MessageType::MsgSnapshot,
            "snapshot requires chunk protocol"
        );
        self.0
            .events
            .try_send(Event::Peer(msg))
            .map_err(|_| anyhow::anyhow!("quorum service busy or stopped"))
    }
    fn validate_peer(&self, msg: &raft::eraftpb::Message) -> Result<()> {
        use raft::eraftpb::MessageType::*;
        ensure!(
            msg.to == self.node_id()
                && msg.from != msg.to
                && (1..=self.0.network.urls.len() as u64).contains(&msg.from),
            "quorum message addressed to different member"
        );
        ensure!(
            matches!(
                msg.get_msg_type(),
                MsgAppend
                    | MsgAppendResponse
                    | MsgRequestVote
                    | MsgRequestVoteResponse
                    | MsgHeartbeat
                    | MsgHeartbeatResponse
                    | MsgRequestPreVote
                    | MsgRequestPreVoteResponse
                    | MsgSnapshot
            ),
            "invalid peer message type"
        );
        Ok(())
    }
}

fn envelope(group: [u8; 32], data: &[u8]) -> Result<Vec<u8>> {
    ensure!(
        32 + data.len() <= MAX_MESSAGE_BYTES,
        "quorum message too large"
    );
    let mut out = Vec::with_capacity(32 + data.len());
    out.extend_from_slice(&group);
    out.extend_from_slice(data);
    Ok(out)
}

fn payload(group: [u8; 32], bytes: &[u8]) -> Result<&[u8]> {
    ensure!(
        bytes.len() <= MAX_MESSAGE_BYTES && bytes.starts_with(&group),
        "invalid quorum deployment or message length"
    );
    Ok(&bytes[32..])
}

fn decode<M: protobuf::Message + Default>(bytes: &[u8]) -> protobuf::ProtobufResult<M> {
    let mut msg = M::default();
    msg.merge_from_bytes(bytes)?;
    Ok(msg)
}
