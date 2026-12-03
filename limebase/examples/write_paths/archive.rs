//! Optional archive workers and verification route for the loopback benchmark.
use anyhow::{Context, Result, anyhow, ensure};
use axum::{
    Json, Router,
    extract::{Path as RoutePath, State},
    http::StatusCode,
    routing::get,
};
use futures_util::TryStreamExt;
use limebase::{ArchiveReplica, Database, Receipt, open_local_store};
use object_store::{ObjectStore, path::Path as Key};
use serde::Serialize;
use std::{
    path::Path,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::sync::watch;

#[derive(Clone, Default, Serialize)]
struct Progress {
    receipt: Option<Receipt>,
    calls: u64,
    advances: u64,
    confirmed_ms: u64,
}
type Updates = watch::Receiver<Result<Progress, String>>;

async fn poll<F: Future<Output = Result<Option<Receipt>>>>(
    changes: watch::Sender<Result<Progress, String>>,
    mut run: impl FnMut() -> F,
) {
    let mut progress = Progress::default();
    loop {
        tokio::time::sleep(Duration::from_millis(100)).await;
        match run().await {
            Ok(receipt) => {
                progress.calls += 1;
                if progress.receipt != receipt {
                    progress.advances += 1;
                    progress.receipt = receipt;
                    progress.confirmed_ms = SystemTime::now()
                        .duration_since(UNIX_EPOCH)
                        .unwrap()
                        .as_millis() as u64;
                }
                if changes.send(Ok(progress.clone())).is_err() {
                    return;
                }
            }
            Err(error) => {
                let _ = changes.send(Err(format!("{error:#}")));
                return;
            }
        }
    }
}

async fn through(mut updates: Updates, target: Receipt) -> Result<Progress> {
    let reached = updates
        .wait_for(|result| match result {
            Ok(p) => p.receipt.is_some_and(|r| r.revision >= target.revision),
            Err(_) => true,
        })
        .await?
        .clone()
        .map_err(anyhow::Error::msg)?;
    ensure!(
        reached.receipt == Some(target),
        "receipt differs from primary"
    );
    Ok(reached)
}

#[derive(Clone)]
struct Archive {
    primary: Database,
    replica: Arc<ArchiveReplica>,
    backup: Updates,
    refresh: Option<Updates>,
    store: Arc<dyn ObjectStore>,
    prefix: Key,
}

#[derive(Serialize)]
struct Check {
    backup: Progress,
    reader: Option<Progress>,
    objects: usize,
    bytes: u64,
}

impl Archive {
    async fn check(&self, expected_rows: usize) -> Result<Check> {
        let target = self
            .primary
            .receipt_at(self.primary.attempted_revision())
            .await?
            .context("primary has no receipt")?;
        let backup = through(self.backup.clone(), target).await?;
        let reader = match &self.refresh {
            Some(updates) => Some(through(updates.clone(), target).await?),
            None => {
                ensure!(
                    self.replica.refresh().await? == Some(target),
                    "archive differs from primary"
                );
                None
            }
        };
        let snapshot = self
            .replica
            .snapshot()
            .await?
            .context("missing replica snapshot")?;
        ensure!(
            snapshot.receipt() == Some(target),
            "reader differs from primary"
        );
        let row = snapshot
            .query(super::VERIFY, ())
            .await?
            .next()
            .await?
            .context("missing verification")?;
        super::verify_row(&row, expected_rows)?;
        let mut list = self.store.list(Some(&self.prefix));
        let (mut objects, mut bytes) = (0, 0);
        while let Some(item) = list.try_next().await? {
            objects += 1;
            bytes += item.size;
        }
        Ok(Check {
            backup,
            reader,
            objects,
            bytes,
        })
    }
}

pub(super) async fn routes(
    primary: Database,
    dir: &Path,
    storage: &str,
    live_reader: bool,
) -> Result<Router> {
    let prefix = Key::from(uuid::Uuid::new_v4().to_string());
    let (archive, store): (_, Arc<dyn ObjectStore>) = match storage {
        "local" => {
            let store = Arc::new(open_local_store(dir.join("archive"))?);
            (
                Database::new_local(store.clone(), prefix.clone(), super::KEY),
                store,
            )
        }
        #[cfg(feature = "s3")]
        "rustfs" => {
            let endpoint = std::env::var("LIMEBASE_BENCH_RUSTFS_ENDPOINT")?;
            let url = url::Url::parse(&endpoint)?;
            ensure!(
                url.scheme() == "http" && url.host_str() == Some("127.0.0.1"),
                "expected a local RustFS endpoint"
            );
            let store = Arc::new(
                object_store::aws::AmazonS3Builder::new()
                    .with_endpoint(endpoint)
                    .with_allow_http(true)
                    .with_bucket_name(std::env::var("LIMEBASE_BENCH_RUSTFS_BUCKET")?)
                    .with_region("us-east-1")
                    .with_access_key_id(std::env::var("LIMEBASE_BENCH_RUSTFS_ACCESS_KEY_ID")?)
                    .with_secret_access_key(std::env::var(
                        "LIMEBASE_BENCH_RUSTFS_SECRET_ACCESS_KEY",
                    )?)
                    .build()?,
            );
            (
                Database::new(store.clone(), prefix.clone(), super::KEY),
                store,
            )
        }
        _ => return Err(anyhow!("unknown archive backend {storage}")),
    };
    primary.backup_native(&archive).await?;
    let replica = Arc::new(archive.open_archive_replica(dir.join("reader")).await?);
    let (tx, backup) = watch::channel(Ok(Progress::default()));
    let writer = primary.clone();
    tokio::spawn(async move {
        poll(tx, || writer.backup_native(&archive)).await;
    });
    let refresh = if live_reader {
        replica.refresh().await?;
        let r = replica.clone();
        let (tx, updates) = watch::channel(Ok(Progress::default()));
        tokio::spawn(async move {
            poll(tx, || r.refresh()).await;
        });
        Some(updates)
    } else {
        None
    };
    let state = Archive {
        primary,
        replica,
        backup,
        refresh,
        store,
        prefix,
    };
    Ok(Router::new()
        .route(
            "/bench/check/{rows}",
            get(
                |State(state): State<Archive>, RoutePath(rows): RoutePath<usize>| async move {
                    state
                        .check(rows)
                        .await
                        .map(Json)
                        .map_err(|error| (StatusCode::INTERNAL_SERVER_ERROR, format!("{error:#}")))
                },
            ),
        )
        .with_state(state))
}
