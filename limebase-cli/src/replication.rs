use std::time::Duration;

use anyhow::{Result, ensure};
use limebase::ReadReplica;
use reqwest::{Client, StatusCode, Url, redirect::Policy};

/// One publication per response supplies backpressure and bounds in-flight work.
pub struct Follower {
    client: Client,
    endpoint: Url,
    token: String,
    replica: ReadReplica,
}

impl Follower {
    pub fn new(mut primary: Url, token: String, replica: ReadReplica) -> Result<Self> {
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
            replica,
        })
    }

    async fn advance(&mut self) -> Result<bool> {
        let response = self
            .client
            .post(self.endpoint.clone())
            .bearer_auth(&self.token)
            .json(&self.replica.position())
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
        self.replica.apply(response.bytes().await?).await?;
        Ok(true)
    }

    pub async fn run(mut self) {
        let mut retry = Duration::from_secs(1);
        loop {
            match self.advance().await {
                Ok(changed) => {
                    retry = Duration::from_secs(1);
                    if !changed {
                        tokio::time::sleep(retry).await;
                    }
                }
                Err(err) => {
                    eprintln!("Replication paused at {:?}: {err}", self.replica.position());
                    tokio::time::sleep(retry).await;
                    retry = (retry * 2).min(Duration::from_secs(30));
                }
            }
        }
    }
}
