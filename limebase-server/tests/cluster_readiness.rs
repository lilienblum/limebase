//! Slow down checkpoint bytes while small control requests keep working.
use std::{sync::Arc, time::Duration};

use anyhow::{Result, anyhow};
use limebase::{
    Database, ReadReplica,
    cluster::{Cluster, CommitDurability, PeerTransport, Route},
};
use object_store::{
    ObjectStore,
    local::LocalFileSystem,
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
    let endpoint = if mode == "leader" {
        url.join("v1/pipeline")?
    } else {
        url.join(&format!("{mode}/v1/pipeline"))?
    };
    let mut req = client
        .post(endpoint)
        .bearer_auth("client")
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
async fn bucket_durability_rejects_sql_when_its_epoch_check_stalls() -> Result<()> {
    let root = tempfile::tempdir()?;
    let store = Arc::new(ThrottledStore::new(
        InMemory::new(),
        ThrottleConfig::default(),
    ));
    let db = Database::new(store.clone(), Path::from("admission"), [42; 32]);
    db.execute("CREATE TABLE notes (id INTEGER)", ()).await?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let url = Url::parse(&format!("http://{}", listener.local_addr()?))?;
    let cluster = Cluster::open_with_durability(
        db,
        root.path(),
        url.clone(),
        "peers".into(),
        PeerTransport::from_builder(PeerTransport::direct_builder)?,
        CommitDurability::Bucket,
    )?;
    let server = member(listener, &cluster).await?;
    let client = Client::new();
    wait_ready(&client, &url, "ready/leader").await?;
    let warm: Value = sql(&client, &url, "SELECT id FROM notes", "leader", None, None)
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(warm["results"][0]["type"], "ok");

    // The elected role is still cached when the bucket suddenly stops answering.
    store.config_mut(|cfg| cfg.wait_get_per_call = Duration::from_secs(60));
    let rejected = timeout(Duration::from_secs(9), async {
        tokio::try_join!(
            sql(
                &client,
                &url,
                "INSERT INTO notes VALUES (1)",
                "leader",
                None,
                None
            ),
            sql(&client, &url, "SELECT id FROM notes", "leader", None, None),
        )
    })
    .await??;
    assert_eq!(rejected.0.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(rejected.1.status(), StatusCode::SERVICE_UNAVAILABLE);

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
async fn local_acknowledgments_stop_when_lease_renewals_stall() -> Result<()> {
    let root = tempfile::tempdir()?;
    let store = Arc::new(ThrottledStore::new(
        InMemory::new(),
        ThrottleConfig::default(),
    ));
    let db = Database::new(store.clone(), Path::from("lease-expiry"), [42; 32]);
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let url = Url::parse(&format!("http://{}", listener.local_addr()?))?;
    let cluster = Cluster::open(db, root.path(), url.clone(), "peers".into()).await?;
    let server = member(listener, &cluster).await?;
    let client = Client::new();
    wait_ready(&client, &url, "ready/leader").await?;
    let created = sql(
        &client,
        &url,
        "CREATE TABLE notes(id INTEGER)",
        "leader",
        None,
        None,
    )
    .await?;
    assert!(created.headers().contains_key("x-limebase-commit-revision"));

    store.config_mut(|cfg| cfg.wait_put_per_call = Duration::from_secs(60));
    let warm = sql(&client, &url, "SELECT id FROM notes", "leader", None, None).await?;
    assert_eq!(warm.status(), StatusCode::OK);
    timeout(Duration::from_secs(6), async {
        while cluster.leader_ready().await {
            sleep(Duration::from_millis(40)).await;
        }
    })
    .await?;
    for stmt in ["SELECT id FROM notes", "INSERT INTO notes VALUES (1)"] {
        let rejected = sql(&client, &url, stmt, "leader", None, None).await?;
        assert_eq!(rejected.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert!(
            !rejected
                .headers()
                .contains_key("x-limebase-commit-revision")
        );
    }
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
    let cluster = Cluster::open(db, root.path(), url.clone(), "peers".into()).await?;
    let server = member(listener, &cluster).await?;
    let client = Client::new();
    wait_ready(&client, &url, "ready/leader").await?;
    let Route::Local { epoch, .. } = cluster.route().await? else {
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
    let read: Value = sql(&client, &url, "SELECT n FROM notes", "replica", None, None)
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(
        read["results"][0]["response"]["result"]["rows"][0][0]["value"],
        "1"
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
    std::fs::create_dir_all(&images)?;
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
async fn restart_repairs_a_truncated_mirror_slot_after_authority_recovers() -> Result<()> {
    let root = tempfile::tempdir()?;
    let store = Arc::new(InMemory::new());
    let authority =
        Database::new(store.clone(), Path::from("notes"), [42; 32]).with_paged_checkpoints();
    let first = authority
        .execute("CREATE TABLE notes(n INTEGER)", ())
        .await?;
    let disk = Arc::new(LocalFileSystem::new_with_prefix(root.path())?);
    let mut mirror = ReadReplica::open_for(&authority, disk).await?;
    assert_eq!(mirror.seed_from(&authority).await?, Some(first));
    let tip = authority
        .execute("INSERT INTO notes VALUES (6)", ())
        .await?;
    assert_eq!(mirror.catch_up_from(&authority).await?, Some(tip));
    drop(mirror);

    let slot = Path::from(format!("notes/commits/{:020}", tip.revision));
    let original = store.get(&slot).await?.bytes().await?;
    let local_slot = root.path().join(slot.as_ref());
    std::fs::write(&local_slot, &original[..3])?;
    // The authority also has damage. Leave the node running as the bucket is
    // restored so verification, retries and readiness use the normal cluster path.
    store.put(&slot, original.slice(..2).into()).await?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let url = Url::parse(&format!("http://{}", listener.local_addr()?))?;
    let node = Cluster::open(authority, root.path(), url.clone(), "peers".into()).await?;
    let server = member(listener, &node).await?;
    let id = node.node_id();
    let client = Client::new();
    for _ in 0..3 {
        assert_eq!(
            client.get(url.join("ready/local")?).send().await?.status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
        sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(std::fs::read(&local_slot)?, &original[..3]);
    assert_eq!(store.get(&slot).await?.bytes().await?, original.slice(..2));
    store.put(&slot, original.clone().into()).await?;
    wait_ready(&client, &url, "ready/local").await?;
    assert_eq!(std::fs::read(&local_slot)?, original);
    assert_eq!(
        std::fs::read_to_string(root.path().join(".limebase-node-id"))?.trim(),
        id.to_string()
    );
    let tx = node.local_database().begin().await?;
    let mut rows = tx.query("SELECT n FROM notes", ()).await?;
    assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 6);
    server.abort();
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn restarted_member_recovers_missed_epochs_without_sql_or_a_peer_stream() -> Result<()> {
    let store = Arc::new(InMemory::new());
    let authority = Database::new(store.clone(), Path::from("notes"), [42; 32]);
    let first = authority
        .execute("CREATE TABLE notes(n INTEGER PRIMARY KEY)", ())
        .await?;
    let root = tempfile::tempdir()?;
    let disk = Arc::new(LocalFileSystem::new_with_prefix(root.path())?);
    let mut replica = ReadReplica::open_for(&authority, disk.clone()).await?;
    replica
        .apply_change(authority.change_after(None).await?.unwrap())
        .await?;
    assert_eq!(replica.position(), Some(first));
    drop(replica);

    let missed = authority
        .execute("INSERT INTO notes VALUES (1)", ())
        .await?;
    let epoch = authority.promote(None).await?;
    let writer = authority.clone().with_primary_epoch(epoch);
    writer.execute("INSERT INTO notes VALUES (2)", ()).await?;
    let next_epoch = writer.handoff().await?;
    let tip = authority
        .clone()
        .with_primary_epoch(next_epoch)
        .execute("INSERT INTO notes VALUES (3)", ())
        .await?;

    // Later complete checkpoints exist. A missing intermediate payload still
    // cannot advance the durable cursor past the last verified revision.
    let missing = Path::from(format!("notes/images/{}", missed.id));
    let valid = store.get(&missing).await?.bytes().await?;
    store.delete(&missing).await?;
    let mut replica = ReadReplica::open_for(&authority, disk).await?;
    assert!(replica.catch_up_from(&authority).await.is_err());
    assert_eq!(replica.position(), Some(first));
    drop(replica);
    store.put(&missing, valid.into()).await?;

    // Start only the background tasks: no HTTP listener, SQL requests or live peers.
    let node = Cluster::open(
        authority,
        root.path(),
        Url::parse("http://127.0.0.1:1")?,
        "peers".into(),
    )
    .await?;
    timeout(Duration::from_secs(12), async {
        while node
            .local_position()
            .is_none_or(|p| p.revision < tip.revision)
        {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await?;
    let tx = node.local_database().begin().await?;
    let mut rows = tx.query("SELECT n FROM notes ORDER BY n", ()).await?;
    for expected in 1..=3 {
        assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, expected);
    }
    assert!(rows.next().await?.is_none());
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn follower_recovers_a_missing_historical_replay_payload_from_the_bucket() -> Result<()> {
    let store = Arc::new(InMemory::new());
    let database = || Database::new(store.clone(), Path::from("notes"), [42; 32]);
    let source = database();
    let cursor = source
        .execute("CREATE TABLE notes AS SELECT 1 AS n", ())
        .await?;
    let missing = source.execute("INSERT INTO notes VALUES (2)", ()).await?;

    // Persist different cursors before either process starts. The historical
    // change on the writer can only be replayed from disk, outside its feed cache.
    let writer_dir = tempfile::tempdir()?;
    let follower_dir = tempfile::tempdir()?;
    for (dir, tip) in [(&writer_dir, missing), (&follower_dir, cursor)] {
        let disk = Arc::new(LocalFileSystem::new_with_prefix(dir.path())?);
        let mut replica = ReadReplica::open_for(&source, disk).await?;
        while replica.position() != Some(tip) {
            let change = source.change_after(replica.position()).await?.unwrap();
            replica.apply_change(change).await?;
        }
    }
    let writer_listener = TcpListener::bind("127.0.0.1:0").await?;
    let follower_listener = TcpListener::bind("127.0.0.1:0").await?;
    let writer_url = Url::parse(&format!("http://{}", writer_listener.local_addr()?))?;
    let follower_url = Url::parse(&format!("http://{}", follower_listener.local_addr()?))?;
    let writer = Cluster::open(
        source,
        writer_dir.path(),
        writer_url.clone(),
        "peers".into(),
    )
    .await?;
    let writer_server = member(writer_listener, &writer).await?;
    let client = Client::new();
    wait_ready(&client, &writer_url, "ready/leader").await?;
    let Route::Local { epoch, .. } = writer.route().await? else {
        unreachable!()
    };
    timeout(Duration::from_secs(10), async {
        while writer.local_position() != Some(epoch) {
            sleep(Duration::from_millis(40)).await;
        }
    })
    .await?;

    // The newer ownership checkpoint still serves the writer's current state.
    // Only a reader replaying the change after `cursor` encounters the gap.
    let payload = format!("notes/images/{}", missing.id);
    let bytes = std::fs::read(writer_dir.path().join(&payload))?;
    std::fs::remove_file(writer_dir.path().join(&payload))?;
    writer.local_database().check_replica_storage(epoch).await?;
    let response = client
        .post(writer_url.join("cluster/v1/stream")?)
        .bearer_auth("peers")
        .json(&cursor)
        .send()
        .await?;
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);

    let follower = Cluster::open(
        database(),
        follower_dir.path(),
        follower_url.clone(),
        "peers".into(),
    )
    .await?;
    let follower_server = member(follower_listener, &follower).await?;
    timeout(Duration::from_secs(15), async {
        while follower.local_position() != Some(epoch) {
            sleep(Duration::from_millis(40)).await;
        }
    })
    .await?;
    assert_eq!(std::fs::read(follower_dir.path().join(payload))?, bytes);
    let rows: Value = sql(
        &client,
        &follower_url,
        "SELECT n FROM notes ORDER BY n",
        "replica",
        Some(epoch.revision),
        None,
    )
    .await?
    .error_for_status()?
    .json()
    .await?;
    assert_eq!(
        rows["results"][0]["response"]["result"]["rows"],
        json!([
            [{"type":"integer","value":"1"}], [{"type":"integer","value":"2"}]
        ])
    );
    follower_server.abort();
    writer_server.abort();
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn cold_node_reads_from_storage_and_keeps_batons_on_their_owner() -> Result<()> {
    let root = tempfile::tempdir()?;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let db = |store| Database::new(store, Path::from("notes"), [42; 32]);
    let source = db(store.clone());
    source
        .execute("CREATE TABLE notes AS SELECT zeroblob(262144) AS body", ())
        .await?;
    let fast_listener = TcpListener::bind("127.0.0.1:0").await?;
    let slow_listener = TcpListener::bind("127.0.0.1:0").await?;
    let url = |listener: &TcpListener| -> Result<Url> {
        Ok(Url::parse(&format!("http://{}", listener.local_addr()?))?)
    };
    let (fast_url, slow_url) = (url(&fast_listener)?, url(&slow_listener)?);
    let fast = Cluster::open(
        source,
        root.path().join("fast"),
        fast_url.clone(),
        "peers".into(),
    )
    .await?;
    let fast_task = member(fast_listener, &fast).await?;
    let client = Client::builder().timeout(Duration::from_secs(5)).build()?;
    wait_ready(&client, &fast_url, "ready/leader").await?;
    wait_ready(&client, &fast_url, "ready/local").await?;

    // A damaged local marker keeps the mirror unavailable while S3 is healthy.
    // The fresh read must execute on this member, even with a healthy writer elsewhere.
    let slow_dir = root.path().join("slow");
    let seed_dir = slow_dir.join("notes/replica-seed-v1");
    std::fs::create_dir_all(&seed_dir)?;
    std::fs::write(seed_dir.join("base"), b"incomplete local state")?;
    let connection = Arc::new(ThrottledStore::new(store, ThrottleConfig::default()));
    let slow = Cluster::open(
        db(connection.clone()),
        &slow_dir,
        slow_url.clone(),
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
    assert!(slow.local_database().begin().await.is_err());
    wait_ready(&client, &slow_url, "ready").await?;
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

    let rejected: Value = sql(
        &client,
        &slow_url,
        "INSERT INTO notes VALUES (NULL)",
        "replica",
        None,
        None,
    )
    .await?
    .error_for_status()?
    .json()
    .await?;
    assert_eq!(rejected["results"][0]["error"]["code"], "SQLITE_READONLY");

    let begin: Value = sql(&client, &slow_url, "BEGIN", "replica", None, None)
        .await?
        .error_for_status()?
        .json()
        .await?;
    let baton = begin["baton"]
        .as_str()
        .ok_or_else(|| anyhow!("missing transaction baton"))?;
    assert!(baton.starts_with(&format!("{}.replica.", slow.node_id())));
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
    // With no usable mirror, a prior bucket-backed snapshot and its cached
    // pages can serve another read through a metadata outage on this member.
    connection.config_mut(|cfg| cfg.wait_get_per_call = Duration::from_secs(60));
    let offline_client = Client::builder().timeout(Duration::from_secs(12)).build()?;
    let cached: Value = sql(
        &offline_client,
        &slow_url,
        query,
        "replica",
        Some(commit),
        None,
    )
    .await?
    .error_for_status()?
    .json()
    .await?;
    assert_eq!(
        cached["results"][0]["response"]["result"]["rows"][0][0]["value"],
        "2"
    );
    assert_eq!(
        client.get(slow_url.join("ready")?).send().await?.status(),
        StatusCode::NO_CONTENT
    );
    fast_task.abort();
    slow_task.abort();
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn durable_sql_on_a_stalled_follower_reads_the_writer_and_confirms_its_commits() -> Result<()>
{
    use axum::{
        extract::Request,
        middleware::{self, Next},
    };
    use limebase::Receipt;

    let root = tempfile::tempdir()?;
    let store = Arc::new(InMemory::new());
    let database = || Database::new(store.clone(), Path::from("sync"), [42; 32]);
    let primary_listener = TcpListener::bind("127.0.0.1:0").await?;
    let primary_url = Url::parse(&format!("http://{}", primary_listener.local_addr()?))?;
    let primary = Cluster::open(
        database(),
        root.path().join("a"),
        primary_url.clone(),
        "peers".into(),
    )
    .await?;
    let stalled = Arc::new(tokio::sync::Notify::new());
    let signal = stalled.clone();
    let router = primary.router("client".into())?.layer(middleware::from_fn(
        move |req: Request, next: Next| {
            let signal = signal.clone();
            async move {
                if req.uri().path() == "/cluster/v1/stream" {
                    signal.notify_one();
                    std::future::pending::<()>().await;
                }
                next.run(req).await
            }
        },
    ));
    let primary_task = tokio::spawn(axum::serve(primary_listener, router).into_future());
    let client = Client::new();
    wait_ready(&client, &primary_url, "ready/leader").await?;
    sql(
        &client,
        &primary_url,
        "CREATE TABLE notes(n INTEGER)",
        "durable",
        None,
        None,
    )
    .await?
    .error_for_status()?;

    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let url = Url::parse(&format!("http://{}", listener.local_addr()?))?;
    let follower = Cluster::open(
        database(),
        root.path().join("b"),
        url.clone(),
        "peers".into(),
    )
    .await?;
    let task = member(listener, &follower).await?;
    timeout(Duration::from_secs(25), stalled.notified()).await?;
    wait_ready(&client, &url, "ready/local").await?;

    let write = sql(
        &client,
        &url,
        "INSERT INTO notes VALUES (42)",
        "durable",
        None,
        None,
    )
    .await?
    .error_for_status()?;
    let receipt = Receipt {
        revision: write.headers()["x-limebase-commit-revision"]
            .to_str()?
            .parse()?,
        id: write.headers()["x-limebase-commit-id"].to_str()?.parse()?,
    };
    assert_eq!(
        database().receipt_at(receipt.revision).await?,
        Some(receipt)
    );
    assert!(follower.local_position().unwrap().revision < receipt.revision);
    let read: Value = sql(&client, &url, "SELECT n FROM notes", "durable", None, None)
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(
        read["results"][0]["response"]["result"]["rows"][0][0]["value"],
        "42"
    );

    for path in ["v1/push", "v1/pull"] {
        assert_eq!(
            client.post(url.join(path)?).send().await?.status(),
            StatusCode::NOT_FOUND
        );
    }
    let peer_push = client
        .post(primary_url.join("cluster/v1/push")?)
        .bearer_auth("client")
        .json(&receipt)
        .send()
        .await?;
    assert_eq!(peer_push.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(follower.push_through(receipt).await?, receipt);
    assert_eq!(follower.pull().await?, Some(receipt));
    assert_eq!(follower.local_position(), Some(receipt));
    let tx = follower.local_database().begin().await?;
    let mut rows = tx.query("SELECT n FROM notes", ()).await?;
    assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 42);
    let rejected = client
        .post(url.join("durable/v1/pipeline")?)
        .json(&json!({"requests":[]}))
        .send()
        .await?;
    assert_eq!(rejected.status(), StatusCode::UNAUTHORIZED);

    sleep(Duration::from_millis(1100)).await;
    let other = Receipt {
        id: Default::default(),
        ..receipt
    };
    let mismatch = follower.push_through(other).await.unwrap_err();
    assert!(matches!(
        mismatch.downcast_ref(),
        Some(limebase::cluster::SyncError::ReceiptMismatch)
    ));
    task.abort();
    primary_task.abort();
    Ok(())
}
