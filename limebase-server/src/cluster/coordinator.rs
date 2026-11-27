//! Node-level lease and peer routes shared by every database on this member.
use super::*;

impl Coordinator {
    pub(crate) fn new(
        authority: &Database,
        deployment_prefix: object_store::path::Path,
        root: &Path,
        config: MemberConfig,
        probe_mount: Option<DatabaseName>,
    ) -> Result<Self> {
        let MemberConfig {
            node: mut node_url,
            token: replication_token,
            transport,
        } = config;
        validate_token(&replication_token)?;
        discovery::normalize(&mut node_url)?;
        let deployment = deployment_prefix.to_string();
        let election =
            ClusterElection::new(authority, deployment_prefix, node_url.to_string(), FAILOVER)?;
        let id = discovery::node_id(root)?;
        let state = Arc::new(Control {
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
        let tasks = vec![
            tokio::spawn(elect(state.clone(), election)),
            tokio::spawn(monitor_writer(state.clone())),
            tokio::spawn(discovery::discover(state.clone())),
            tokio::spawn(maintenance::maintain(state.clone())),
        ];
        Ok(Self(Arc::new(Runtime { state, tasks })))
    }

    pub(crate) fn peer_router(&self) -> Router {
        self.control_routes(true)
    }

    pub(super) fn control_routes(&self, include_status: bool) -> Router {
        let mut routes = maintenance::routes()
            .route("/cluster/v1/coordinator", get(election::coordinator_probe))
            .route("/cluster/v1/vote", post(vote))
            .route("/cluster/v1/directory", get(discovery::get_directory))
            .route("/cluster/v1/join", post(discovery::join))
            .route("/cluster/v1/leave", post(discovery::depart))
            .route("/cluster/v1/endorse", post(discovery::endorse));
        if include_status {
            routes = routes.route("/cluster/v1/status", get(election::coordinator_status));
        }
        routes
            .route_layer(middleware::from_fn_with_state(
                Arc::new(self.0.state.secret.clone()),
                crate::http::authorize,
            ))
            .with_state(self.clone())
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
            .post(url.join("v3/pipeline").expect("validated HTTP base"))
            .bearer_auth(token)
            .timeout(TICK)
            .header(crate::cluster_http::WRITER_PROBE, kind)
            .json(&serde_json::json!({"requests":[]}))
            .send()
            .await
            .ok()
            .is_some_and(|reply| {
                reply.status() == StatusCode::NO_CONTENT
                    && reply
                        .headers()
                        .get(crate::cluster_http::WRITER_PROBE)
                        .is_some_and(|value| value.as_bytes() == expected.as_bytes())
            })
    }

    /// Exercise the same public path and client credentials used by a forwarded
    /// query. A read-only Hrana control request completes without opening SQL.
    pub(super) async fn probe_sql_writer(&self, url: &Url, epoch: Receipt) -> bool {
        let Some(token) = self.sql_token.get() else {
            return false;
        };
        let Ok(endpoint) = url.join("v3/pipeline") else {
            return false;
        };
        let Ok(reply) = self
            .client
            .post(endpoint)
            .bearer_auth(token)
            .timeout(TICK)
            .header(crate::cluster_http::FORWARDED, "1")
            .header(crate::cluster_http::WRITER_PROBE, "1")
            .json(&serde_json::json!({"requests":[{"type":"get_autocommit"}]}))
            .send()
            .await
        else {
            return false;
        };
        if !reply.status().is_success()
            || reply
                .headers()
                .get(crate::cluster_http::WRITER_PROBE)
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
