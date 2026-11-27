//! Slow down checkpoint bytes while small control requests keep working.
use std::{sync::Arc, time::Duration};

use anyhow::{Result, anyhow};
use limebase::Database;
use limebase_server::cluster::Cluster;
use object_store::{
    ObjectStore,
    memory::InMemory,
    path::Path,
    throttle::{ThrottleConfig, ThrottledStore},
};
use reqwest::{Client, Response, StatusCode, Url};
use serde_json::{Value, json};
use tokio::{
    net::TcpListener,
    time::{sleep, timeout},
};

async fn member(
    listener: TcpListener,
    cluster: &Cluster,
) -> Result<tokio::task::JoinHandle<std::io::Result<()>>> {
    let router = cluster.router("client".into())?;
    Ok(tokio::spawn(axum::serve(listener, router).into_future()))
}

async fn sql(
    client: &Client,
    url: &Url,
    stmt: &str,
    mode: &str,
    min: Option<u64>,
    baton: Option<&str>,
) -> Result<Response> {
    let mut req = client
        .post(url.join("/v3/pipeline")?)
        .bearer_auth("client")
        .header("x-limebase-read", mode)
        .json(&json!({"baton":baton, "requests":[{"type":"execute","stmt":{"sql":stmt}}]}));
    if let Some(min) = min {
        req = req.header("x-limebase-min-revision", min);
    }
    Ok(req.send().await?)
}

async fn wait_ready(client: &Client, url: &Url, endpoint: &str) -> Result<()> {
    timeout(Duration::from_secs(15), async {
        loop {
            if client.get(url.join(endpoint)?).send().await?.status() == StatusCode::NO_CONTENT {
                return anyhow::Ok(());
            }
            sleep(Duration::from_millis(40)).await;
        }
    })
    .await??;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn stalled_epoch_check_rejects_sql_before_dispatch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let store = Arc::new(ThrottledStore::new(
        InMemory::new(),
        ThrottleConfig::default(),
    ));
    let db = Database::new(store.clone(), Path::from("admission"), [42; 32]);
    db.execute("CREATE TABLE notes (id INTEGER)", ()).await?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let url = Url::parse(&format!("http://{}", listener.local_addr()?))?;
    let cluster = Cluster::open(db, root.path(), url.clone(), vec![], "peers".into()).await?;
    let server = member(listener, &cluster).await?;
    let client = Client::new();
    wait_ready(&client, &url, "ready/leader").await?;

    // The elected role is still cached when the bucket suddenly stops answering.
    store.config_mut(|cfg| cfg.wait_get_per_call = Duration::from_secs(60));
    let rejected = timeout(
        Duration::from_secs(9),
        sql(
            &client,
            &url,
            "INSERT INTO notes VALUES (1)",
            "leader",
            None,
            None,
        ),
    )
    .await??;
    assert_eq!(rejected.status(), StatusCode::SERVICE_UNAVAILABLE);

    // Healthy metadata reads can exceed a health probe's one-second budget.
    // Slow payload and commit-slot uploads also get to finish after admission.
    store.config_mut(|cfg| {
        cfg.wait_get_per_call = Duration::from_millis(1100);
        cfg.wait_put_per_call = Duration::from_millis(1100);
    });
    let committed = sql(
        &client,
        &url,
        "INSERT INTO notes VALUES (2)",
        "leader",
        None,
        None,
    )
    .await?
    .error_for_status()?;
    assert!(
        committed
            .headers()
            .contains_key("x-limebase-commit-revision")
    );
    store.config_mut(|cfg| *cfg = ThrottleConfig::default());
    let result: Value = sql(&client, &url, "SELECT id FROM notes", "leader", None, None)
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(
        result["results"][0]["response"]["result"]["rows"],
        json!([[{"type":"integer","value":"2"}]])
    );
    server.abort();
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn local_disk_loss_withdraws_readiness_until_the_snapshot_verifies_again() -> Result<()> {
    let root = tempfile::tempdir()?;
    let db = Database::new(Arc::new(InMemory::new()), Path::from("notes"), [42; 32])
        .with_read_cache_bytes(0);
    db.execute("CREATE TABLE notes AS SELECT 1 AS n", ())
        .await?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let url = Url::parse(&format!("http://{}", listener.local_addr()?))?;
    let cluster = Cluster::open(db, root.path(), url.clone(), vec![], "peers".into()).await?;
    let server = member(listener, &cluster).await?;
    let client = Client::new();
    wait_ready(&client, &url, "ready/leader").await?;
    let limebase_server::cluster::Route::Local { epoch, .. } = cluster.route().await? else {
        unreachable!()
    };
    timeout(Duration::from_secs(10), async {
        while cluster.local_position() != Some(epoch) {
            sleep(Duration::from_millis(40)).await;
        }
    })
    .await?;

    let images = root.path().join("notes/images");
    let saved = root.path().join("saved-images");
    std::fs::rename(&images, &saved)?;
    // No query observes the disk loss first. Health checks and peer status
    // must withdraw an idle replica even when no additional commits arrive.
    timeout(Duration::from_secs(12), async {
        while client
            .get(url.join("ready/local")?)
            .send()
            .await?
            .status()
            .is_success()
        {
            sleep(Duration::from_millis(50)).await;
        }
        anyhow::Ok(())
    })
    .await??;
    let status: Value = client
        .get(url.join("/cluster/v1/status")?)
        .bearer_auth("peers")
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(status["local_ready"], false);
    assert!(status["applied_revision"].is_null());
    assert_eq!(
        sql(&client, &url, "SELECT n FROM notes", "local", None, None)
            .await?
            .status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(
        client.get(url.join("ready/leader")?).send().await?.status(),
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        client.get(url.join("ready")?).send().await?.status(),
        StatusCode::NO_CONTENT
    );

    // Restoring the filenames alone must not re-advertise damaged bytes.
    std::fs::create_dir(&images)?;
    let checkpoint = epoch.id.to_string();
    let valid = std::fs::read(saved.join(&checkpoint))?;
    std::fs::write(images.join(&checkpoint), vec![0; valid.len()])?;
    assert!(
        cluster
            .local_database()
            .check_replica_storage(epoch)
            .await
            .is_err()
    );
    assert!(cluster.local_position().is_none());
    std::fs::write(images.join(&checkpoint), valid)?;
    wait_ready(&client, &url, "ready/local").await?;
    assert_eq!(cluster.local_position(), Some(epoch));
    // A failed embedded open withdraws the same position immediately.
    std::fs::remove_file(images.join(&checkpoint))?;
    assert!(cluster.local_database().begin().await.is_err());
    assert!(cluster.local_position().is_none());
    server.abort();
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn cold_node_proxies_and_reports_its_replica_separately() -> Result<()> {
    let root = tempfile::tempdir()?;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let db = |store| Database::new(store, Path::from("notes"), [42; 32]);
    let source = db(store.clone());
    source
        .execute("CREATE TABLE notes AS SELECT zeroblob(262144) AS body", ())
        .await?;
    let fast_listener = TcpListener::bind("127.0.0.1:0").await?;
    let slow_listener = TcpListener::bind("127.0.0.1:0").await?;
    let blocked_listener = TcpListener::bind("127.0.0.1:0").await?;
    let url = |listener: &TcpListener| -> Result<Url> {
        Ok(Url::parse(&format!("http://{}", listener.local_addr()?))?)
    };
    let (fast_url, slow_url) = (url(&fast_listener)?, url(&slow_listener)?);
    let blocked_url = url(&blocked_listener)?;
    // The control path still responds on this peer, but its SQL route is gone.
    // Its advertised revision would otherwise qualify it for every replica read.
    let mut members = [fast_url.as_str(), slow_url.as_str(), blocked_url.as_str()];
    members.sort();
    let status = json!({"members": members, "node": blocked_url.as_str(),
                        "local_ready": true, "applied_revision": u64::MAX});
    let blocked_router = axum::Router::new().route(
        "/cluster/v1/status",
        axum::routing::get(move || async move { axum::Json(status) }),
    );
    let blocked_task = tokio::spawn(axum::serve(blocked_listener, blocked_router).into_future());
    let fast = Cluster::open(
        source,
        root.path().join("fast"),
        fast_url.clone(),
        vec![slow_url.clone(), blocked_url.clone()],
        "peers".into(),
    )
    .await?;
    let fast_task = member(fast_listener, &fast).await?;
    let client = Client::builder().timeout(Duration::from_secs(5)).build()?;
    wait_ready(&client, &fast_url, "ready/leader").await?;
    wait_ready(&client, &fast_url, "ready/local").await?;

    let delayed = Arc::new(ThrottledStore::new(
        store,
        ThrottleConfig {
            wait_get_per_byte: Duration::from_micros(200),
            ..Default::default()
        },
    ));
    let slow = Cluster::open(
        db(delayed),
        root.path().join("slow"),
        slow_url.clone(),
        vec![fast_url.clone(), blocked_url],
        "peers".into(),
    )
    .await?;
    let slow_task = member(slow_listener, &slow).await?;
    let query = "SELECT count(*) FROM notes";
    assert_eq!(
        client
            .get(slow_url.join("ready/local")?)
            .send()
            .await?
            .status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(
        sql(&client, &slow_url, query, "local", None, None)
            .await?
            .status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert!(slow.local_database().begin().await.is_err());
    let read: Value = sql(&client, &slow_url, query, "replica", None, None)
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(
        read["results"][0]["response"]["result"]["rows"][0][0]["value"],
        "1"
    );
    wait_ready(&client, &slow_url, "ready/leader").await?;

    let begin: Value = sql(&client, &fast_url, "BEGIN", "local", None, None)
        .await?
        .error_for_status()?
        .json()
        .await?;
    let baton = begin["baton"]
        .as_str()
        .ok_or_else(|| anyhow!("missing transaction baton"))?;
    assert_eq!(
        sql(
            &client,
            &slow_url,
            query,
            "replica",
            Some(u64::MAX),
            Some(baton)
        )
        .await?
        .status(),
        StatusCode::CONFLICT
    );
    let write = sql(
        &client,
        &slow_url,
        "INSERT INTO notes VALUES (NULL)",
        "leader",
        None,
        None,
    )
    .await?
    .error_for_status()?;
    let commit: u64 = write.headers()["x-limebase-commit-revision"]
        .to_str()?
        .parse()?;
    timeout(Duration::from_secs(5), async {
        while fast.local_position().is_none_or(|r| r.revision < commit) {
            sleep(Duration::from_millis(30)).await;
        }
    })
    .await?;
    assert_eq!(
        sql(
            &client,
            &slow_url,
            query,
            "replica",
            Some(commit),
            Some(baton)
        )
        .await?
        .status(),
        StatusCode::CONFLICT
    );
    let read: Value = sql(&client, &slow_url, query, "replica", Some(commit), None)
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(
        read["results"][0]["response"]["result"]["rows"][0][0]["value"],
        "2"
    );
    assert_eq!(
        sql(&client, &slow_url, query, "replica", Some(commit + 1), None)
            .await?
            .status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    fast_task.abort();
    slow_task.abort();
    blocked_task.abort();
    Ok(())
}
