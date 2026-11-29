//! Node-level lease and peer routes shared by every database on this member.
use super::*;

impl Coordinator {
    #[cfg(feature = "http")]
    pub(crate) fn fixed(&self) -> bool {
        self.0.state.fixed_writer.is_some()
    }

    /// Whether this transport needs to register the two authenticated quorum peer routes.
    pub fn has_quorum(&self) -> bool {
        self.0.state.quorum.is_some()
    }

    pub(crate) async fn quorum(&self) -> anyhow::Result<&crate::quorum::Quorum> {
        self.0
            .state
            .quorum
            .as_ref()
            .context("quorum is not configured")?
            .node()
            .await
    }

    pub(crate) async fn quorum_deployment(&self) -> Result<quorum_store::Deployment> {
        self.0
            .state
            .quorum
            .as_ref()
            .context("quorum is not configured")?
            .deployment()
            .await
    }

    pub(crate) async fn replace_voter(
        &self,
        request: &crate::quorum::Replacement,
    ) -> Result<crate::quorum::ReplacementReply> {
        self.0
            .state
            .quorum
            .as_ref()
            .context("quorum is not configured")?
            .replace(request)
            .await
    }

    /// Handle a binary POST to `/cluster/quorum/message` and return its binary reply.
    /// Custom transports must verify the cluster replication bearer token before
    /// invoking this method. SQL client tokens do not authorize peer traffic.
    pub async fn receive_quorum_message(&self, body: &[u8]) -> Result<Vec<u8>> {
        self.quorum().await?.receive(body).await
    }

    /// Handle a binary POST to `/cluster/quorum/execute` and return its binary reply.
    /// This is an internal voter RPC. Require the cluster replication bearer token.
    pub async fn execute_quorum_request(&self, body: &[u8]) -> Result<Vec<u8>> {
        self.quorum().await?.execute_rpc(body).await
    }

    pub(crate) fn new(
        authority: &Database,
        deployment_prefix: object_store::path::Path,
        mut config: ClusterConfig,
        probe_mount: Option<DatabaseName>,
    ) -> Result<Self> {
        let transport = match config.transport.as_ref() {
            Some(peer) => peer.clone(),
            None => PeerTransport::from_builder(PeerTransport::direct_builder)?,
        };
        let mut leader_ranks = std::collections::HashMap::new();
        for (rank, url) in config.preferred_leaders.iter_mut().enumerate() {
            discovery::normalize(url).context("invalid preferred leader URL")?;
            ensure!(
                leader_ranks.insert(url.clone(), rank).is_none(),
                "duplicate preferred leader: {url}"
            );
        }
        ensure!(
            config.replace_voter.is_none() || !config.voters.is_empty(),
            "replacement requires configured voters"
        );
        let quorum = if config.voters.is_empty() {
            None
        } else {
            ensure!(!config.single_node, "single node cannot configure a quorum");
            Some(Arc::new(quorum_store::QuorumStore::new(
                &config,
                authority,
                transport.control.clone(),
            )?))
        };
        let ClusterConfig {
            mut node_url,
            mut writer_url,
            bucket_election,
            replica_directory,
            preferred_leaders,
            replication_token,
            transport: _,
            voters: _,
            replace_voter: _,
            single_node,
        } = config;
        validate_token(&replication_token)?;
        discovery::normalize(&mut node_url)?;
        ensure!(
            !single_node || preferred_leaders.is_empty(),
            "preferred leaders require a multi-node cluster"
        );
        let fixed = quorum.is_none() && !bucket_election;
        ensure!(
            fixed || writer_url.is_none(),
            "fixed writer URL conflicts with an elected topology"
        );
        ensure!(
            !fixed || preferred_leaders.is_empty(),
            "preferred leaders require an elected topology"
        );
        if let Some(url) = &mut writer_url {
            discovery::normalize(url).context("invalid fixed writer URL")?;
            ensure!(
                url != &node_url,
                "a replica must point to a different writer"
            );
            ensure!(!single_node, "standalone writer cannot specify an upstream");
        }
        let deployment = deployment_prefix.to_string();
        let coordination = quorum.as_ref().map(|store| {
            authority.on_replicated_store(store, object_store::path::Path::from("coordination"))
        });
        let election = (!fixed)
            .then(|| {
                ClusterElection::new(
                    coordination.as_ref().unwrap_or(authority),
                    deployment_prefix,
                    node_url.to_string(),
                    FAILOVER,
                )
            })
            .transpose()?;
        let id = discovery::node_id(&replica_directory)?;
        let state = Arc::new(Control {
            fixed_writer: fixed.then(|| writer_url.unwrap_or_else(|| node_url.clone())),
            authority_root: authority.clone(),
            quorum,
            preferred_leaders: leader_ranks,
            single_node,
            probe_mount,
            id,
            maintenance: Default::default(),
            changes: Default::default(),
            leaving: Default::default(),
            deployment,
            directory: Default::default(),
            hints: watch::Sender::new(()),
            seed_download: tokio::sync::Semaphore::new(1),
            last_hint: Default::default(),
            ballots: Default::default(),
            node: node_url,
            secret: replication_token,
            sql_token: Default::default(),
            client: transport.control,
            sql_client: transport.sql,
            elected: watch::Sender::new(Elected::default()),
        });
        let mut tasks = Vec::new();
        if let Some(election) = election {
            tasks.push(tokio::spawn(elect(state.clone(), election)));
        }
        if !fixed && !single_node {
            tasks.extend([
                tokio::spawn(monitor_writer(state.clone())),
                tokio::spawn(discovery::discover(state.clone())),
                tokio::spawn(maintenance::maintain(state.clone())),
            ]);
        }
        Ok(Self(Arc::new(Runtime { state, tasks })))
    }
}

impl Control {
    /// A candidate might be reachable on its peer routes while its public SQL
    /// path is blocked. Probe that path before endorsing its advertised base URL.
    pub(super) async fn sql_ingress_ready(&self, url: &Url) -> bool {
        self.sql_token.get().is_none() || self.probe_ingress(url, "ingress", url.as_str()).await
    }

    pub(super) async fn probe_ingress(&self, url: &Url, kind: &str, expected: &str) -> bool {
        let Some(token) = self.sql_token.get() else {
            return false;
        };
        // Reuse this connection when the next application request is forwarded.
        self.sql_client
            .post(url.join("v1/pipeline").expect("validated HTTP base"))
            .bearer_auth(token)
            .timeout(TICK)
            .header(WRITER_PROBE, kind)
            .json(&serde_json::json!({"requests":[]}))
            .send()
            .await
            .ok()
            .is_some_and(|reply| {
                reply.status() == StatusCode::NO_CONTENT
                    && reply
                        .headers()
                        .get(WRITER_PROBE)
                        .is_some_and(|value| value.as_bytes() == expected.as_bytes())
            })
    }

    /// Exercise the same public path and client credentials used by a forwarded
    /// query. A read-only Hrana control request completes without opening SQL.
    pub(super) async fn probe_sql_writer(&self, url: &Url, epoch: Receipt) -> bool {
        let Some(token) = self.sql_token.get() else {
            return false;
        };
        let Ok(endpoint) = url.join("v1/pipeline") else {
            return false;
        };
        let Ok(reply) = self
            .sql_client
            .post(endpoint)
            .bearer_auth(token)
            .timeout(TICK)
            .header(FORWARDED, "1")
            .header(WRITER_PROBE, "1")
            .json(&serde_json::json!({"requests":[{"type":"get_autocommit"}]}))
            .send()
            .await
        else {
            return false;
        };
        if !reply.status().is_success()
            || reply
                .headers()
                .get(WRITER_PROBE)
                .and_then(|v| v.to_str().ok())
                != Some(epoch.id.to_string().as_str())
        {
            return false;
        }
        reply
            .json::<serde_json::Value>()
            .await
            .ok()
            .is_some_and(|body| body["results"][0]["response"]["is_autocommit"] == true)
    }
}
