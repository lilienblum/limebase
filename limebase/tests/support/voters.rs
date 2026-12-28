//! Fresh, independent on-disk voters with real loopback Raft transport.
use anyhow::{Result, bail};
use axum::serve::ListenerExt;
use limebase::ha::{Config, Topology};
use reqwest::Url;
use std::{path::Path, time::Duration};
use tokio::{net::TcpListener, task::JoinSet, time::sleep};
use uuid::Uuid;

pub struct Voters {
    pub nodes: Vec<Topology>,
    pub peers: Vec<Url>,
    pub key: [u8; 32],
    pub token: String,
    _servers: JoinSet<std::io::Result<()>>,
}

impl Voters {
    pub async fn start(dir: &Path, cluster_id: Uuid) -> Result<Self> {
        let mut key = [0; 32];
        let mut peer_secret = [0; 32];
        getrandom::fill(&mut key)?;
        getrandom::fill(&mut peer_secret)?;
        let token = Uuid::new_v4().to_string();
        let mut listeners = Vec::new();
        let mut peers = Vec::new();
        for _ in 0..3 {
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            peers.push(Url::parse(&format!("http://{}", listener.local_addr()?))?);
            listeners.push(listener);
        }
        let mut nodes = Vec::new();
        let mut servers = JoinSet::new();
        for (i, listener) in listeners.into_iter().enumerate() {
            let config = Config {
                cluster_id,
                address: peers[i].clone(),
                preferred: peers[0].clone(),
                peers: peers.clone(),
                directory: dir.join(format!("voter-{i}")),
                key,
                peer_secret: Some(peer_secret),
                client_token: token.clone(),
                archive: None,
                interval: None,
                prune: false,
                limits: Default::default(),
                databases: vec!["bench".parse()?],
            };
            let node = config.topology()?;
            let router = config.initialize_voter(&node)?;
            // Match the server's TCP settings for small Raft replies.
            let listener = listener.tap_io(|socket| {
                let _ = socket.set_nodelay(true);
            });
            servers.spawn(async move { axum::serve(listener, router).await });
            nodes.push(node);
        }
        let cluster = Self {
            nodes,
            peers,
            key,
            token,
            _servers: servers,
        };
        cluster.wait_for_leader(0).await?;
        Ok(cluster)
    }

    pub async fn wait_for_leader(&self, i: usize) -> Result<()> {
        for _ in 0..500 {
            if self.nodes[i].status()?.is_leader
                && self.nodes.iter().all(|node| {
                    node.status()
                        .is_ok_and(|s| s.leader.as_ref() == Some(&self.peers[i]))
                })
            {
                return Ok(());
            }
            sleep(Duration::from_millis(20)).await;
        }
        bail!("no agreement on leader {i}")
    }
}
