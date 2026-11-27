use std::time::Duration;

use anyhow::{Result, ensure};
use axum::Router;
use limebase::{Database, ReadReplica};
use reqwest::{Client, StatusCode, Url, redirect::Policy};

/// One publication per response supplies backpressure and bounds in-flight work.
pub struct Follower {
    client: Client,
    endpoint: Url,
    token: String,
}

impl Follower {
    pub fn new(mut primary: Url, token: String) -> Result<Self> {
        ensure!(
            matches!(primary.scheme(), "http" | "https"),
            "expected an HTTP(S) primary"
        );
        ensure!(
            primary.scheme() != "https" || cfg!(any(feature = "replication-tls", feature = "s3")),
            "HTTPS replication requires a build with TLS support"
        );
        primary
            .path_segments_mut()
            .expect("HTTP base URL")
            .pop_if_empty()
            .extend(["replication", "v1", "next"]);
        primary.set_query(None);
        primary.set_fragment(None);
        let client = Client::builder()
            .redirect(Policy::none())
            .connect_timeout(Duration::from_secs(10))
            .read_timeout(Duration::from_secs(60))
            .build()?;
        Ok(Self {
            client,
            endpoint: primary,
            token,
        })
    }

    pub fn start_named(self, db: Database, client_token: String) -> Router {
        let (routes, serve) = limebase_server::recovering_replica_router(client_token);
        tokio::spawn(async move {
            let mut retry = Duration::from_secs(1);
            let replica = loop {
                match ReadReplica::open(db.clone()).await {
                    Ok(replica) => break replica,
                    Err(err) => {
                        eprintln!(
                            "Cannot recover local replica {}: {err}",
                            db.storage_prefix()
                        );
                        tokio::time::sleep(retry).await;
                        retry = (retry * 2).min(Duration::from_secs(30));
                    }
                }
            };
            self.run(replica, serve).await;
        });
        routes
    }

    async fn advance(&self, replica: &mut ReadReplica) -> Result<bool> {
        let response = self
            .client
            .post(self.endpoint.clone())
            .bearer_auth(&self.token)
            .json(&replica.position())
            .send()
            .await?;
        if response.status() == StatusCode::NO_CONTENT {
            return Ok(false);
        }
        ensure!(
            response.status() == StatusCode::OK,
            "primary returned {}",
            response.status()
        );
        replica.apply(response.bytes().await?).await?;
        Ok(true)
    }

    pub async fn run(self, mut replica: ReadReplica, on_snapshot: impl FnOnce(&ReadReplica)) {
        let mut retry = Duration::from_secs(1);
        let mut on_snapshot = Some(on_snapshot);
        loop {
            // An empty directory has no verified view of the primary yet.
            if replica.position().is_some()
                && let Some(ready) = on_snapshot.take()
            {
                ready(&replica);
            }
            match self.advance(&mut replica).await {
                Ok(changed) => {
                    retry = Duration::from_secs(1);
                    if !changed {
                        tokio::time::sleep(retry).await;
                    }
                }
                Err(err) => {
                    eprintln!("Replication paused at {:?}: {err}", replica.position());
                    tokio::time::sleep(retry).await;
                    retry = (retry * 2).min(Duration::from_secs(30));
                }
            }
        }
    }
}
