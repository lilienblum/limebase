//! Node-level lease and peer routes shared by every database on this member.
use super::*;

impl Coordinator {
    pub(crate) fn new(
        authority: &Database,
        deployment_prefix: object_store::path::Path,
        config: ClusterConfig,
        probe_mount: Option<DatabaseName>,
    ) -> Result<Self> {
        let ClusterConfig {
            mut node_url,
            replica_directory,
            preferred_leaders,
            replication_token,
            transport,
            commit_durability: durability,
            single_node,
        } = config;
        validate_token(&replication_token)?;
        discovery::normalize(&mut node_url)?;
        ensure!(
            !single_node || preferred_leaders.is_empty(),
            "preferred leaders require a multi-node cluster"
        );
        let mut leader_ranks = std::collections::HashMap::new();
        for (rank, mut url) in preferred_leaders.into_iter().enumerate() {
            discovery::normalize(&mut url).context("invalid preferred leader URL")?;
            ensure!(
                leader_ranks.insert(url.clone(), rank).is_none(),
                "duplicate preferred leader: {url}"
            );
        }
        let deployment = deployment_prefix.to_string();
        let election =
            ClusterElection::new(authority, deployment_prefix, node_url.to_string(), FAILOVER)?;
        let transport = match transport {
            Some(peer) => peer,
            None => PeerTransport::from_builder(PeerTransport::direct_builder)?,
        };
        let id = discovery::node_id(&replica_directory)?;
        let state = Arc::new(Control {
            preferred_leaders: leader_ranks,
            durability,
            single_node,
            probe_mount,
            id,
            maintenance: Default::default(),
            changes: Default::default(),
            leaving: Default::default(),
            draining: Default::default(),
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
        let mut tasks = vec![tokio::spawn(elect(state.clone(), election))];
        if !single_node {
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
        self.client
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
            .client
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
