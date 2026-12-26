use std::time::Duration;

use anyhow::{Result, bail};
use limebase::cluster::{ArchiveCheckpoint, BackupResult, ClusterDiagnostics, DatabaseName};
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
            println!(
                "Voter {}  Leader {}  Term {}  Committed index {}",
                report["raft"]["id"],
                report["raft"]["leader"],
                report["raft"]["term"],
                report["raft"]["committed"]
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
            print_cluster(serde_json::from_value(report)?);
        }
        Ok(())
    }
}

fn print_cluster(report: ClusterDiagnostics) {
    println!("Current writer  {}", report.writer);
    match report.archive {
        ArchiveCheckpoint::Writer { revision } => {
            println!("Backup  revision {revision} (last confirmed by writer)")
        }
        ArchiveCheckpoint::Archive { revision } => {
            println!("Backup  revision {revision} (verified from archive)")
        }
        ArchiveCheckpoint::Unknown { reason } => println!("Backup  unknown ({reason})"),
    }
    for member in report.members {
        let is_writer = member.node == report.writer;
        let role = if is_writer { "Writer" } else { "Replica" };
        match member.status {
            Some(status) => {
                let applied = status
                    .applied_revision
                    .map_or_else(|| "unknown".to_owned(), |r| r.to_string());
                let readiness = if is_writer {
                    if status.write_ready {
                        "accepting writes"
                    } else {
                        "writes unavailable"
                    }
                } else if status.local_ready {
                    "local reads ready"
                } else {
                    "local reads unavailable"
                };
                println!("{role}  {}  applied {applied}  {readiness}", member.node);
                if let Some(revision) = status.archive_read_revision {
                    println!("  Cached archive snapshot  {revision}");
                }
                if let Some(age) = status.oldest_unarchived_observed_ms.filter(|age| *age > 0) {
                    println!("  Oldest observed unarchived work  {age} ms");
                }
            }
            None => println!(
                "{role}  {}  unknown ({})",
                member.node,
                member.error.as_deref().unwrap_or("no status")
            ),
        }
    }
}
