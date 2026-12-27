//! Mutable network addresses are independent of the journal, vote and guard identities.
use super::*;
use reqwest::{Client, Url};
use std::{collections::HashSet, sync::atomic::AtomicUsize};
use tokio::sync::watch;

/// A complete replacement for the live network configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Endpoints {
    /// Reachable origins in original ID order. With dynamic membership this
    /// includes all eligible learners, including demoted voters.
    pub voters: Vec<Url>,
    /// One-based voter ID. Transfer still requires a healthy, caught-up target.
    pub preferred: u64,
    /// Optional read endpoints for the embedding application's service discovery.
    /// Readers pull from voters independently of this list.
    pub replicas: Vec<Url>,
}

pub(super) fn validate_origins<'a>(origins: impl Iterator<Item = &'a Url>) -> Result<()> {
    let mut seen = HashSet::new();
    for url in origins {
        ensure!(
            seen.insert(url)
                && url.host().is_some()
                && url.username().is_empty()
                && url.password().is_none()
                && url.query().is_none()
                && url.fragment().is_none()
                && url.path() == "/"
                && (url.scheme() == "http"
                    || (url.scheme() == "https" && cfg!(feature = "replication-tls"))),
            "expected distinct HTTP(S) origins without credentials, paths, queries or fragments"
        );
    }
    Ok(())
}

impl Endpoints {
    fn validate(&self) -> Result<()> {
        ensure!(
            matches!(self.voters.len(), 1 | 3..)
                && (1..=self.voters.len() as u64).contains(&self.preferred),
            "expected one or at least three member endpoints and a valid preferred ID"
        );
        validate_origins(self.voters.iter().chain(&self.replicas))
    }

    fn check_ids(&self, old: &[Url]) -> Result<()> {
        ensure!(
            self.voters.len() == old.len(),
            "reload cannot change Raft membership"
        );
        for (i, url) in old.iter().enumerate() {
            ensure!(
                self.voters[i] == *url || !self.voters.contains(url),
                "reload cannot reorder voter IDs"
            );
            ensure!(
                url.scheme() != "https" || self.voters[i].scheme() == "https",
                "reload cannot downgrade voter transport"
            );
        }
        Ok(())
    }
}

// Separate connections keep a large append or reader transfer off the control path.
// Construct these before publishing, including TLS setup for newly added HTTPS origins.
pub(super) struct Clients {
    pub forward: Client,
    pub stream: Client,
    pub control: Client,
    pub append: Client,
}

impl Clients {
    fn new(origins: &[Url]) -> Result<Self> {
        let raft = || {
            peer_client(origins)
                .timeout(Duration::from_secs(15))
                .build()
        };
        Ok(Self {
            forward: peer_client(origins).build()?,
            stream: peer_client(origins)
                .read_timeout(Duration::from_secs(30))
                .build()?,
            control: raft()?,
            append: raft()?,
        })
    }
}

pub(super) struct Active {
    pub endpoints: Endpoints,
    pub clients: Arc<Clients>,
}

/// A cloneable, process-local handle. Attach it to a voter or reader via
/// `router_with_topology`. All existing router clones observe one publication.
/// Hosts distribute updates to each process and supply the latest addresses at startup.
#[derive(Clone)]
pub struct Topology {
    tx: watch::Sender<Arc<Active>>,
    next: Arc<AtomicUsize>,
    // A routing handle can be shared. Never pick an arbitrary node or keep
    // a router (and therefore its database lock) alive just for observation.
    nodes: Arc<std::sync::Mutex<Vec<std::sync::Weak<service::Node>>>>,
}

impl Topology {
    /// Create a handle from the current directory of trusted origins.
    pub fn new(endpoints: Endpoints) -> Result<Self> {
        endpoints.validate()?;
        let clients = Arc::new(Clients::new(&endpoints.voters)?);
        let (tx, _) = watch::channel(Arc::new(Active { endpoints, clients }));
        Ok(Self {
            tx,
            next: Default::default(),
            nodes: Default::default(),
        })
    }

    /// Replace all addresses and the leadership preference together. Validation
    /// or client setup errors leave the old configuration in service. This is
    /// local routing, never a vote transfer or a Raft membership operation.
    pub fn reload(&self, endpoints: Endpoints) -> Result<()> {
        endpoints.validate()?;
        let old = self.active();
        endpoints.check_ids(&old.endpoints.voters)?;
        ensure!(
            endpoints
                .voters
                .iter()
                .all(|v| !old.endpoints.replicas.contains(v))
                && old
                    .endpoints
                    .voters
                    .iter()
                    .all(|v| !endpoints.replicas.contains(v)),
            "reload cannot swap voters and read replicas"
        );
        if old.endpoints == endpoints {
            return Ok(());
        }
        let clients = if old.endpoints.voters == endpoints.voters {
            old.clients.clone()
        } else {
            Arc::new(Clients::new(&endpoints.voters)?)
        };
        // A concurrent publication must not invalidate the checks above.
        let published = self.tx.send_if_modified(|current| {
            if !Arc::ptr_eq(&old, current) {
                return false;
            }
            *current = Arc::new(Active { endpoints, clients });
            true
        });
        ensure!(
            published,
            "concurrent topology update, reload the latest configuration"
        );
        Ok(())
    }

    /// Take a consistent snapshot of the currently published configuration.
    pub fn current(&self) -> Endpoints {
        self.active().endpoints.clone()
    }

    /// Observe one running local node without contacting a peer or opening a database.
    /// Use one topology per node. Returns an error before a router is attached,
    /// after shutdown or if this handle controls multiple local nodes.
    pub fn status(&self) -> Result<NodeStatus> {
        let nodes = self.nodes.lock().unwrap();
        let mut live = nodes.iter().filter_map(std::sync::Weak::upgrade);
        let node = live.next().context("no local node attached")?;
        ensure!(
            live.next().is_none(),
            "multiple local nodes share this topology"
        );
        Ok(consensus::Status::observe(&node.group.status).into())
    }

    pub(super) fn attach(&self, node: &Arc<service::Node>) {
        let mut nodes = self.nodes.lock().unwrap();
        nodes.retain(|n| n.strong_count() > 0);
        nodes.push(Arc::downgrade(node));
    }

    /// Round-robin selection for explicit, potentially stale `-replica` reads.
    /// This is discovery only. The host is responsible for health checks.
    pub fn next_replica(&self) -> Option<Url> {
        let active = self.active();
        let replicas = &active.endpoints.replicas;
        if replicas.is_empty() {
            return None;
        }
        Some(replicas[self.next.fetch_add(1, Ordering::Relaxed) % replicas.len()].clone())
    }

    pub(super) fn check(&self, peers: &[Url]) -> Result<()> {
        self.active().endpoints.check_ids(peers)
    }

    pub(super) fn active(&self) -> Arc<Active> {
        self.tx.borrow().clone()
    }

    pub(super) fn subscribe(&self) -> watch::Receiver<Arc<Active>> {
        self.tx.subscribe()
    }
}

impl Config {
    /// Make a live handle initialized from the immutable bootstrap configuration.
    pub fn topology(&self) -> Result<Topology> {
        Topology::new(Endpoints {
            voters: self.peers.clone(),
            preferred: self.preferred,
            replicas: vec![],
        })
    }
}

impl ReplicaConfig {
    /// Make a live handle initialized from this reader's bootstrap voter list.
    pub fn topology(&self) -> Result<Topology> {
        Topology::new(Endpoints {
            voters: self.peers.clone(),
            preferred: 1,
            replicas: vec![],
        })
    }
}
