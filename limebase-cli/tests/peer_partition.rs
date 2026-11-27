//! Keep the incumbent connected to storage while progressively partitioning
//! the peer HTTP network. All three members have identical static membership.
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use anyhow::{Result, ensure};
use axum::{
    Router,
    extract::{Request, State},
    middleware::{self, Next},
    response::{IntoResponse, Response},
};
use limebase::Database;
use limebase_server::cluster::{Cluster, Route};
use object_store::{memory::InMemory, path::Path};
use reqwest::{Client, StatusCode, Url};
use tokio::{
    net::TcpListener,
    time::{sleep, timeout},
};

fn sql_gate(cluster: &Cluster, blocked: &Arc<AtomicBool>) -> Result<Router> {
    async fn gate(
        State(blocked): State<Arc<AtomicBool>>,
        request: Request,
        next: Next,
    ) -> Response {
        if request.uri().path() == "/v3/pipeline" && blocked.load(Ordering::Relaxed) {
            return StatusCode::SERVICE_UNAVAILABLE.into_response();
        }
        next.run(request).await
    }
    Ok(cluster
        .router("sql".into())?
        .layer(middleware::from_fn_with_state(blocked.clone(), gate)))
}

async fn wait_writer(cluster: &Cluster) -> Result<Database> {
    Ok(timeout(Duration::from_secs(20), async {
        loop {
            if let Ok(Route::Local { db, .. }) = cluster.route().await {
                return db;
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await?)
}

#[tokio::test(flavor = "multi_thread")]
async fn one_way_majority_replaces_a_live_writer_but_a_single_voter_cannot() -> Result<()> {
    let mut listeners = Vec::new();
    let mut urls = Vec::new();
    for i in 0..3 {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        urls.push(Url::parse(&format!(
            "http://{}/members/{i}/",
            listener.local_addr()?
        ))?);
        listeners.push(Some(listener));
    }
    let root = tempfile::tempdir()?;
    let store = Arc::new(InMemory::new());
    let db = || Database::new(store.clone(), Path::from("partition"), [42; 32]);
    let open = |i: usize| {
        Cluster::open(
            db(),
            root.path().join(i.to_string()),
            urls[i].clone(),
            urls.iter()
                .filter(|peer| **peer != urls[i])
                .cloned()
                .collect(),
            "peers".into(),
        )
    };
    // Start the incumbent ahead of its followers so its identity is fixed.
    let incumbent = open(0).await?;
    let block_writer = Arc::new(AtomicBool::new(false));
    let incumbent_server = tokio::spawn(
        axum::serve(
            listeners[0].take().unwrap(),
            Router::new().nest(urls[0].path(), sql_gate(&incumbent, &block_writer)?),
        )
        .into_future(),
    );
    let writer = wait_writer(&incumbent).await?;
    writer
        .execute("CREATE TABLE notes AS SELECT 42 AS answer", ())
        .await?;
    let original_epoch = writer.cluster_epoch().await?;
    let voter = open(1).await?;
    // This member has no incoming listener on its advertised origin. It can
    // still forward through the incumbent and later send votes to node 2.
    let admin = TcpListener::bind("127.0.0.1:0").await?;
    let ingress = Url::parse(&format!("http://{}", admin.local_addr()?))?;
    let readiness = ingress.join("/ready/leader")?;
    let admin_server = tokio::spawn(axum::serve(admin, voter.router("sql".into())?).into_future());
    drop(listeners[1].take());
    let client = Client::new();
    timeout(Duration::from_secs(10), async {
        loop {
            if client
                .get(readiness.clone())
                .send()
                .await?
                .status()
                .is_success()
            {
                break;
            }
            sleep(Duration::from_millis(100)).await;
        }
        anyhow::Ok(())
    })
    .await??;

    // Block only the forwarded SQL path. Authenticated election and replica
    // traffic still reaches the original process and it still renews storage.
    block_writer.store(true, Ordering::Relaxed);
    let status = client
        .get(urls[0].join("cluster/v1/status")?)
        .bearer_auth("peers")
        .send()
        .await?;
    ensure!(status.status().is_success());
    let peer_role = client
        .get(urls[0].join("cluster/v1/writer")?)
        .bearer_auth("peers")
        .send()
        .await?;
    assert!(peer_role.status().is_success());
    assert_eq!(
        client.get(readiness.clone()).send().await?.status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    // Longer than two failover timeouts: the only voter must leave the live
    // heartbeat alone, even after the candidate-ranking grace period expires.
    sleep(Duration::from_secs(14)).await;
    assert_eq!(writer.cluster_epoch().await?, original_epoch);
    writer.execute("UPDATE notes SET answer = 43", ()).await?;

    // B can reach C, but C cannot reach B. C must collect B's vote along B's
    // outgoing path. Waiting for C to fetch B's observations would deadlock.
    let candidate = open(2).await?;
    let block_candidate = Arc::new(AtomicBool::new(true));
    let candidate_server = tokio::spawn(
        axum::serve(
            listeners[2].take().unwrap(),
            Router::new().nest(urls[2].path(), sql_gate(&candidate, &block_candidate)?),
        )
        .into_future(),
    );
    // Reaching C's peer protocol alone cannot authorize it. C's SQL path has
    // to accept the probe from the same voter that will forward client writes.
    sleep(Duration::from_secs(10)).await;
    assert_eq!(writer.cluster_epoch().await?, original_epoch);
    block_candidate.store(false, Ordering::Relaxed);
    let next = wait_writer(&candidate).await?;
    assert_ne!(next.cluster_epoch().await?, original_epoch);
    let tx = next.begin().await?;
    let mut rows = tx.query("SELECT answer FROM notes", ()).await?;
    assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 43);
    assert!(matches!(
        writer.execute("UPDATE notes SET answer = 0", ()).await,
        Err(limebase::Error::Fenced { .. })
    ));
    timeout(Duration::from_secs(12), async {
        loop {
            if matches!(voter.route().await, Ok(Route::Remote(url)) if url == urls[2])
                && client
                    .get(readiness.clone())
                    .send()
                    .await?
                    .status()
                    .is_success()
            {
                break;
            }
            sleep(Duration::from_millis(100)).await;
        }
        anyhow::Ok(())
    })
    .await??;
    let reply: serde_json::Value = client.post(ingress.join("/v3/pipeline")?).bearer_auth("sql")
        .json(&serde_json::json!({"requests":[{"type":"execute","stmt":{"sql":"SELECT answer FROM notes"}}]}))
        .send().await?.error_for_status()?.json().await?;
    assert_eq!(
        reply["results"][0]["response"]["result"]["rows"][0][0]["value"],
        "43"
    );
    admin_server.abort();
    candidate_server.abort();
    incumbent_server.abort();
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn cold_proxy_discovers_the_writer_before_its_bucket_scan_completes() -> Result<()> {
    use object_store::throttle::{ThrottleConfig, ThrottledStore};
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let origin = Url::parse(&format!("http://{}", listener.local_addr()?))?;
    let primary_url = origin.join("apps/west/db/")?;
    let cold_url = origin.join("foobar/")?;
    let root = tempfile::tempdir()?;
    let store: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
    let prefix = Path::from("cold");
    let primary_store = Arc::new(ThrottledStore::new(
        store.clone(),
        ThrottleConfig::default(),
    ));
    let primary = Cluster::open(
        Database::new(primary_store.clone(), prefix.clone(), [10; 32]),
        root.path().join("writer"),
        origin.join("apps/west/db")?,
        vec![cold_url.clone()],
        "peers".into(),
    )
    .await?;
    let block_sql = Arc::new(AtomicBool::new(false));
    let slow = ThrottledStore::new(
        store,
        ThrottleConfig {
            wait_get_per_call: Duration::from_secs(60),
            ..Default::default()
        },
    );
    let cold = Cluster::open(
        Database::new(Arc::new(slow), prefix, [10; 32]),
        root.path().join("cold"),
        cold_url.clone(),
        vec![primary_url.clone()],
        "peers".into(),
    )
    .await?;
    let host = Router::new()
        .route(
            "/ready",
            axum::routing::get(|| async { "host application" }),
        )
        .nest("/apps/west/db", sql_gate(&primary, &block_sql)?)
        .nest("/foobar", cold.router("sql".into())?);
    let server = tokio::spawn(axum::serve(listener, host).into_future());
    let writer = wait_writer(&primary).await?;
    let commit = writer
        .execute("CREATE TABLE notes AS SELECT 17 AS val", ())
        .await?;
    let client = Client::builder().timeout(Duration::from_secs(3)).build()?;
    assert_eq!(
        client
            .get(origin.join("ready")?)
            .send()
            .await?
            .text()
            .await?,
        "host application"
    );
    let status: serde_json::Value = client
        .get(cold_url.join("cluster/v1/status")?)
        .bearer_auth("peers")
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(status["node"], cold_url.as_str());
    assert_eq!(
        status["members"],
        serde_json::json!([primary_url.as_str(), cold_url.as_str()])
    );
    assert!(status["leader"].is_null() && status["latency_us"].is_null());
    let role = client
        .get(cold_url.join("cluster/v1/writer")?)
        .bearer_auth("peers")
        .send()
        .await?;
    assert_eq!(role.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(
        matches!(timeout(Duration::from_secs(3),cold.route()).await??, Route::Remote(url) if url == primary_url)
    );
    assert!(
        client
            .get(cold_url.join("ready/leader")?)
            .send()
            .await?
            .status()
            .is_success()
    );
    let result: serde_json::Value = client.post(cold_url.join("v3/pipeline")?).bearer_auth("sql")
        .json(&serde_json::json!({"requests":[{"type":"execute","stmt":{"sql":"SELECT val FROM notes"}}]}))
        .send().await?.error_for_status()?.json().await?;
    assert_eq!(
        result["results"][0]["response"]["result"]["rows"][0][0]["value"],
        "17"
    );

    block_sql.store(true, Ordering::Relaxed);
    assert!(
        timeout(Duration::from_secs(3), cold.route())
            .await?
            .is_err()
    );
    assert_eq!(
        client
            .get(cold_url.join("ready/leader")?)
            .send()
            .await?
            .status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    block_sql.store(false, Ordering::Relaxed);

    // Only the peer's verified replica can serve SQL once its bucket also stalls.
    timeout(Duration::from_secs(10), async {
        while primary
            .local_position()
            .is_none_or(|pos| pos.revision < commit.revision)
        {
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await?;
    primary_store.config_mut(|config| config.wait_get_per_call = Duration::from_secs(60));
    assert!(cold.local_position().is_none());
    assert_eq!(
        client
            .get(cold_url.join("ready/leader")?)
            .send()
            .await?
            .status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(
        client.get(cold_url.join("ready")?).send().await?.status(),
        StatusCode::NO_CONTENT
    );
    let reply: serde_json::Value = client.post(cold_url.join("v3/pipeline")?).bearer_auth("sql")
        .header("x-limebase-read", "replica")
        .header("x-limebase-min-revision", commit.revision)
        .json(&serde_json::json!({"requests":[{"type":"execute","stmt":{"sql":"SELECT val FROM notes"}}]}))
        .send().await?.error_for_status()?.json().await?;
    assert_eq!(
        reply["results"][0]["response"]["result"]["rows"][0][0]["value"],
        "17"
    );

    block_sql.store(true, Ordering::Relaxed);
    assert_eq!(
        client.get(cold_url.join("ready")?).send().await?.status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    server.abort();
    Ok(())
}
