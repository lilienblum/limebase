//! Fixed-size Raft group for conditional object publication. A successful mutation
//! is the result of applying a committed Raft entry. Peers acknowledge append only after
//! their stable store has persisted both the entries and the current vote.
mod blob;
pub(crate) use blob::{MAX_PARTS, PART_BYTES};
mod disk;
use disk::LogCommand;
mod driver;
mod membership;
pub(crate) use membership::{
    MAX_VOTER_ID, Replacement, ReplacementReply, ReplacementStatus, voter_slot,
};
mod peer;
pub(crate) use driver::campaign_delay_ticks;
#[cfg(feature = "http")]
pub(crate) use peer::MAX_PEER_BYTES;
#[cfg(test)]
pub(crate) use peer::test_vote_packet;
mod retention;
mod snapshot;

use std::{fmt, path::Path, sync::Arc, time::Duration};

use anyhow::{Context, Result, ensure};
use openraft::{Instant, ReadPolicy, async_runtime::WatchReceiver};
use reqwest::{Client, Url};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::sync::Semaphore;
use uuid::Uuid;

pub const MAX_MESSAGE_BYTES: usize = 128 * 1024 * 1024;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
const MAILBOX: usize = 256;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct LeaseGuard {
    pub key: String,
    pub epoch: crate::Receipt,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Condition {
    Any,
    Absent,
    Version(u64),
    AbsentWithLease(LeaseGuard),
}

#[derive(Clone, Serialize, Deserialize)]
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

impl fmt::Display for Command {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Stage { .. } => "stage",
            Self::Assemble { .. } => "assemble",
            Self::ReadPart { .. } => "read part",
            Self::Put { .. } => "put",
            Self::Delete { .. } => "delete",
            Self::Get { .. } => "get",
            Self::List { .. } => "list",
        })
    }
}

impl fmt::Debug for Command {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

impl Command {
    fn lease_guard(&self) -> Option<&LeaseGuard> {
        match self {
            Self::Put {
                condition: Condition::AbsentWithLease(guard),
                ..
            }
            | Self::Assemble {
                condition: Condition::AbsentWithLease(guard),
                ..
            }
            | Self::Delete {
                condition: Condition::AbsentWithLease(guard),
                ..
            } => Some(guard),
            _ => None,
        }
    }

    fn payload_bytes(&self) -> usize {
        let bytes = match self {
            Self::Stage { value } => value.len(),
            Self::Put { key, value, .. } => key.len() + value.len(),
            Self::Assemble { key, parts, .. } => {
                key.len() + std::mem::size_of_val(parts.as_slice())
            }
            Self::Delete { key, .. } | Self::Get { key } | Self::ReadPart { key, .. } => key.len(),
            Self::List { prefix, after } => prefix.len() + after.as_ref().map_or(0, String::len),
        };
        bytes + self.lease_guard().map_or(0, |guard| guard.key.len())
    }

    // A deterministic request error must never enter Raft: every voter would
    // otherwise encounter the same invalid operation when replaying its log.
    fn validate(&self) -> Result<()> {
        if let Some(guard) = self.lease_guard() {
            ensure!(
                !guard.key.is_empty()
                    && guard.key.len() <= 16 * 1024
                    && !guard.key.starts_with('!')
                    && guard.epoch.revision > 0
                    && !guard.epoch.id.is_nil()
                    && !matches!(self, Self::Delete { .. }),
                "invalid quorum publication guard"
            );
        }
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
    LeaseChanged(Option<crate::Receipt>),
}

// SQL leases use the numeric Raft term as their fencing token. Each term
// must therefore have at most one leader.
openraft::declare_raft_types!(
    TypeConfig:
        D = LogCommand,
        R = Outcome,
        LeaderId = openraft::impls::leader_id_std::LeaderId<u64, u64>,
);
type LocalRaft = openraft::Raft<TypeConfig, disk::Disk>;

struct Network {
    retention: retention::Retention,
    group: [u8; 32],
    urls: Vec<String>,
    client: Client,
    token: String,
}

struct Service {
    inbox: peer::Inbox,
    id: u64,
    raft: LocalRaft,
    disk: disk::Disk,
    network: Arc<Network>,
    requests: Semaphore,
}

#[derive(Clone)]
pub struct Quorum(Arc<Service>);

tokio::task_local! {
    // All reads in one metadata operation see the same applied log prefix.
    // Bind it to this service instance, including when multiple clusters share a runtime.
    static READ_VIEW: (Quorum, Arc<disk::ObjectView>);
}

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
        Self::open_with_id(dir, local, voters, deployment, bootstrap, None)
    }

    pub(crate) fn open_with_id(
        dir: &Path,
        local: &str,
        voters: Vec<String>,
        deployment: Uuid,
        bootstrap: bool,
        replacement_id: Option<u64>,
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
            "limebase/openraft/v1",
            deployment,
            &urls,
        ))?)
        .into();
        let id = if let Some(candidate) = replacement_id {
            ensure!(
                candidate > urls.len() as u64
                    && voter_slot(candidate, urls.len()) == Some(id as usize - 1),
                "replacement ID belongs to a different voter slot"
            );
            candidate
        } else {
            id
        };
        let disk = disk::Disk::open(dir, id, group, bootstrap, urls.len())?;
        Ok(Self {
            disk,
            id,
            urls,
            group,
        })
    }

    pub(crate) fn existing_id(dir: &Path) -> Result<u64> {
        disk::Disk::registered_id(dir)
    }

    pub(crate) fn incarnation(&self) -> Uuid {
        self.disk.incarnation
    }

    pub(crate) async fn join(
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
        let network = Arc::new(Network {
            retention: Default::default(),
            group,
            urls,
            client,
            token,
        });
        let raft = driver::start(id, &disk, network.clone(), campaign_delay_ticks).await?;
        let service = Arc::new(Service {
            inbox: Default::default(),
            id,
            raft,
            disk,
            network,
            requests: Semaphore::new(MAILBOX),
        });
        tokio::spawn(retention::purge(Arc::downgrade(&service)));
        let node = Quorum(service);
        node.recover_joint_membership();
        Ok(node)
    }
}

impl Quorum {
    pub fn node_id(&self) -> u64 {
        self.0.id
    }

    pub fn leader_id(&self) -> Option<u64> {
        self.observed_leader().map(|(id, _)| id)
    }

    /// Last observed local leadership. A linearizable operation must still
    /// obtain a ReadIndex or commit a proposal.
    pub fn leader_term(&self) -> Option<u64> {
        self.observed_leader()
            .filter(|(id, _)| *id == self.node_id())
            .map(|(_, term)| term)
    }

    pub(crate) fn observed_leader(&self) -> Option<(u64, u64)> {
        let metrics = self.0.raft.metrics();
        let current = metrics.borrow_watched();
        current.running_state.as_ref().ok()?;
        let leader = current.current_leader?;
        if leader == self.node_id() {
            // OpenRaft stops accepting writes when its quorum lease expires,
            // but retains the Leader role. Stop advertising a SQL writer then.
            let lease = Duration::from_millis(self.0.raft.config().election_timeout_max);
            if !current.state.is_leader() || current.last_quorum_acked?.elapsed() >= lease {
                return None;
            }
        }
        Some((leader, current.current_term))
    }

    pub(crate) fn voter_url(&self, id: u64) -> Result<&str> {
        voter_slot(id, self.0.network.urls.len())
            .and_then(|i| self.0.network.urls.get(i))
            .map(String::as_str)
            .context("unknown quorum voter")
    }

    /// Prove leadership once, then pin the applied state for a multi-object read.
    /// The scope ends before SQL execution, publication or a later request.
    pub(crate) async fn with_read_view<T>(
        &self,
        read: impl Future<Output = crate::Result<T>>,
    ) -> crate::Result<T> {
        let open = async {
            let permit = self
                .0
                .requests
                .try_acquire()
                .context("quorum service busy")?;
            self.0
                .raft
                .ensure_linearizable(ReadPolicy::ReadIndex)
                .await?;
            let disk = self.0.disk.clone();
            let view = tokio::task::spawn_blocking(move || disk.object_view()).await??;
            Ok::<_, anyhow::Error>((permit, view))
        };
        let (_permit, view) = tokio::time::timeout(REQUEST_TIMEOUT, open)
            .await
            .context("quorum read timed out")
            .and_then(|result| result)
            .map_err(|source| object_store::Error::Generic {
                store: "quorum read",
                source: source.into(),
            })?;
        READ_VIEW.scope((self.clone(), Arc::new(view)), read).await
    }

    pub async fn execute(&self, command: Command) -> Result<Outcome> {
        if let Some(view) = READ_VIEW
            .try_with(|(node, view)| Arc::ptr_eq(&self.0, &node.0).then(|| view.clone()))
            .ok()
            .flatten()
        {
            command.validate()?;
            return tokio::task::spawn_blocking(move || view.query(&command)).await?;
        }
        let id = self.leader_id().context("quorum election in progress")?;
        if id == self.node_id() {
            return self.execute_local(command).await;
        }
        command.validate()?;
        let url = self.voter_url(id)?;
        let body = envelope(self.0.network.group, &command)?;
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
        // The mailbox admits up to 256 calls or 64 MiB of value payloads.
        let value_bytes = command.payload_bytes();
        let unit = 2 * driver::MAX_OBJECT / MAILBOX;
        let permits = value_bytes.div_ceil(unit).max(1) as u32;
        let _request = self
            .0
            .requests
            .try_acquire_many(permits)
            .context("quorum service busy")?;
        tokio::time::timeout(REQUEST_TIMEOUT, async {
            match command {
                Command::Get { .. } | Command::List { .. } | Command::ReadPart { .. } => {
                    self.0
                        .raft
                        .ensure_linearizable(ReadPolicy::ReadIndex)
                        .await?;
                    let disk = self.0.disk.clone();
                    tokio::task::spawn_blocking(move || disk.query(&command)).await?
                }
                _ => Ok(self
                    .0
                    .raft
                    .client_write(LogCommand::Inline(command))
                    .await?
                    .data),
            }
        })
        .await
        .context("quorum request timed out")?
    }

    pub async fn execute_rpc(&self, bytes: &[u8]) -> Result<Vec<u8>> {
        let command = postcard::from_bytes(payload(self.0.network.group, bytes)?)?;
        let out = self.execute_local(command).await?;
        envelope(self.0.network.group, &out)
    }
}

fn envelope(group: [u8; 32], value: &impl Serialize) -> Result<Vec<u8>> {
    let out = postcard::to_extend(value, group.to_vec())?;
    ensure!(out.len() <= MAX_MESSAGE_BYTES, "quorum message too large");
    Ok(out)
}

fn payload(group: [u8; 32], bytes: &[u8]) -> Result<&[u8]> {
    ensure!(
        bytes.len() <= MAX_MESSAGE_BYTES && bytes.starts_with(&group),
        "invalid quorum deployment or message length"
    );
    Ok(&bytes[32..])
}
