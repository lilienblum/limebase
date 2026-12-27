use std::time::Duration;

use anyhow::{Result, bail};
use limebase::cluster::{BackupResult, DatabaseName};
use reqwest::{Method, Response, Url};

#[derive(clap::Args)]
pub(crate) struct Target {
    /// SQL or KV mount URL, or the server URL when using --database or --kv.
    #[arg(long, default_value = "http://127.0.0.1:8080/")]
    url: Url,
    #[command(flatten)]
    store: crate::StoreSelector,
}

impl Target {
    fn endpoint(&self, action: &str) -> Result<Url> {
        let url = crate::tools::endpoint(self.url.clone(), &[])?;
        if let Some(name) = &self.store.kv {
            return name.control_url(&name.member_url(&url)?, action);
        }
        if self.store.database.is_none() {
            let mut segments = url.path().trim_end_matches('/').rsplit('/');
            let last = segments.next().unwrap_or_default();
            if segments.next() == Some("kv") {
                return DatabaseName::kv(last)?.control_url(&url, action);
            }
        }
        let base = crate::tools::sql_url(url, self.store.database.as_ref())?;
        crate::tools::endpoint(base, &["cluster", "v1", action])
    }

    async fn request(&self, method: Method, action: &str, timeout: Duration) -> Result<Response> {
        let url = self.endpoint(action)?;
        let response = crate::tools::http_client()?
            .request(method, url)
            .bearer_auth(crate::env_setting("LIMEBASE_AUTH_TOKEN")?)
            .timeout(timeout)
            .send()
            .await?;
        let status = response.status();
        if !status.is_success() {
            let message = response.text().await?;
            bail!("{action} failed ({status}) {message}");
        }
        Ok(response)
    }

    pub(crate) async fn backup(self) -> Result<()> {
        let result: BackupResult = self
            .request(Method::POST, "backup", Duration::from_secs(130))
            .await?
            .json()
            .await?;
        println!("{}", serde_json::to_string(&result)?);
        Ok(())
    }

    pub(crate) async fn status(self, json: bool) -> Result<()> {
        let report: serde_json::Value = self
            .request(Method::GET, "diagnostics", Duration::from_secs(15))
            .await?
            .json()
            .await?;
        if json {
            println!("{}", serde_json::to_string_pretty(&report)?);
        } else if report["storage_mode"] == "raft" {
            let node = &report["raft"];
            let role = match node["role"].as_str() {
                Some("read-replica") => String::from("Read replica"),
                Some("learner") => format!("Learner {}", node["id"]),
                Some("voter") => format!("Voter {}", node["id"]),
                _ => bail!("unknown Raft role"),
            };
            let state = node["state"].as_str().unwrap_or("unknown");
            let leader = match node["leader"].as_u64() {
                Some(id) if id > 0 => id.to_string(),
                _ => "unknown".to_owned(),
            };
            println!(
                "{role} ({state})  Leader {leader}  Term {}  Committed index {}",
                node["term"], node["committed"]
            );
            println!(
                "Revision {}  Archived {}  Archive time (Unix µs) {}",
                report["applied_revision"], report["archived_revision"], report["archived_micros"]
            );
        } else if report["storage_mode"] == "direct" {
            println!("Writer  local (direct storage)");
            println!("Committed revision  {}", report["applied_revision"]);
            println!("Backup  no separate archive configured");
        } else {
            bail!("unknown storage mode");
        }
        Ok(())
    }
}
