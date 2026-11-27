//! Exercise the embedding API with different storage latencies for two peers.
use std::{collections::BTreeMap, sync::Arc, time::Duration};

use anyhow::Result;
use limebase::Database;
use limebase_server::{
    cluster::{Cluster, Route},
    databases::{ClusterDatabases, DatabaseName, cluster_router},
};
use object_store::{
    memory::InMemory,
    path::Path,
    throttle::{ThrottleConfig, ThrottledStore},
};
use reqwest::Url;
use tokio::{net::TcpListener, time::timeout};

#[test]
fn named_member_urls_resolve_relative_client_requests() -> Result<()> {
    let name: DatabaseName = "orders".parse()?;
    for base in ["https://example.test/app", "https://example.test/app/"] {
        let member = name.member_url(&Url::parse(base)?)?;
        assert_eq!(
            member.join("v3/pipeline")?.as_str(),
            "https://example.test/app/databases/orders/v3/pipeline"
        );
    }
    Ok(())
}

#[tokio::test]
async fn named_clusters_reject_overlapping_histories_before_opening_members() -> Result<()> {
    let store = Arc::new(InMemory::new());
    let member = Url::parse("http://example.test/db")?;
    let temp = tempfile::tempdir()?;
    let replica_dir = temp.path().join("replica");
    for second in ["notes", "notes/commits/subtree"] {
        let databases = BTreeMap::from([
            (
                "orders".parse()?,
                Database::new(store.clone(), Path::from("notes"), [42; 32]),
            ),
            (
                "reports".parse()?,
                Database::new(store.clone(), Path::from(second), [42; 32]),
            ),
        ]);
        let result = cluster_router(databases, &replica_dir, &member, "clients", "peers").await;
        assert!(matches!(result, Err(err) if err.to_string().contains("overlap")));
        assert!(!replica_dir.exists());
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn case_distinct_store_prefixes_have_independent_local_replicas() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let base = Url::parse(&format!("http://{}", listener.local_addr()?))?;
    let dir = tempfile::tempdir()?;
    let store = Arc::new(InMemory::new());
    let mut databases = BTreeMap::new();
    let cases = [
        ("orders", "Tenants/Orders", 10),
        ("reports", "tenants/orders", 20),
    ];
    for (name, prefix, value) in cases {
        let db = Database::new(store.clone(), Path::from(prefix), [42; 32]);
        db.execute(
            &format!("CREATE TABLE notes AS SELECT {value} AS value"),
            (),
        )
        .await?;
        databases.insert(name.parse()?, db);
    }
    let coordination = Database::new(store.clone(), Path::from("deployment"), [42; 32]);
    let routes = cluster_router(
        ClusterDatabases::new(coordination, databases),
        dir.path(),
        &base,
        "clients",
        "peers",
    )
    .await?;
    let server = tokio::spawn(axum::serve(listener, routes).into_future());
    let client = reqwest::Client::new();
    for (name, prefix, value) in cases {
        let url = name.parse::<DatabaseName>()?.member_url(&base)?;
        timeout(Duration::from_secs(15), async {
            while client.get(url.join("ready/local")?).send().await?.status() != 204 {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            anyhow::Ok(())
        })
        .await??;
        let query = serde_json::json!({
            "requests": [{"type": "execute", "stmt": {"sql": "SELECT value FROM notes"}}]
        });
        let result = client
            .post(url.join("replica/v3/pipeline")?)
            .bearer_auth("clients")
            .json(&query)
            .send()
            .await?
            .error_for_status()?
            .json::<serde_json::Value>()
            .await?;
        assert_eq!(
            result["results"][0]["response"]["result"]["rows"][0][0]["value"],
            value.to_string()
        );
        assert!(dir.path().join(name).join(prefix).is_dir());
    }
    server.abort();
    Ok(())
}

#[tokio::test]
async fn implicit_coordination_requires_a_stable_store_and_parent() -> Result<()> {
    let store = Arc::new(InMemory::new());
    let base = Url::parse("https://example.test/db/")?;
    let temp = tempfile::tempdir()?;
    let local = temp.path().join("replica");
    for (other_store, other_prefix) in [
        (Arc::new(InMemory::new()), "tenant/reports"),
        (store.clone(), "elsewhere/reports"),
    ] {
        let databases = BTreeMap::from([
            (
                "orders".parse()?,
                Database::new(store.clone(), Path::from("tenant/orders"), [42; 32]),
            ),
            (
                "reports".parse()?,
                Database::new(other_store, Path::from(other_prefix), [42; 32]),
            ),
        ]);
        let router = cluster_router(databases, &local, &base, "clients", "peers").await;
        assert!(matches!(router, Err(e) if e.to_string().contains("shared coordination location")));
        assert!(!local.exists());
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_warming_database_keeps_its_own_readiness_on_a_shared_mount() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let base = Url::parse(&format!("http://{}/foobar/", listener.local_addr()?))?;
    let dir = tempfile::tempdir()?;
    let stalled = ThrottledStore::new(
        InMemory::new(),
        ThrottleConfig {
            wait_get_per_call: Duration::from_secs(120),
            ..Default::default()
        },
    );
    let coordination_store = Arc::new(InMemory::new());
    let databases = BTreeMap::from([
        (
            "orders".parse()?,
            Database::new(coordination_store.clone(), Path::from("orders"), [42; 32]),
        ),
        (
            "reports".parse()?,
            Database::new(Arc::new(stalled), Path::from("reports"), [42; 32]),
        ),
    ]);
    let coordination = Database::new(coordination_store, Path::default(), [42; 32]);
    let routes = cluster_router(
        ClusterDatabases::new(coordination, databases),
        dir.path(),
        &base,
        "clients",
        "peers",
    )
    .await?;
    let app = axum::Router::new().nest("/foobar", routes);
    let server = tokio::spawn(axum::serve(listener, app).into_future());
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()?;
    let orders = base.join("databases/orders/ready")?;
    timeout(Duration::from_secs(15), async {
        while client.get(orders.clone()).send().await?.status() != 204 {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        anyhow::Ok(())
    })
    .await??;
    assert_eq!(
        client
            .get(base.join("databases/reports/ready")?)
            .send()
            .await?
            .status(),
        503
    );
    assert_eq!(client.get(base.join("ready")?).send().await?.status(), 204);
    server.abort();
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unusable_replica_directory_only_withdraws_that_databases_local_reads() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let base = Url::parse(&format!("http://{}", listener.local_addr()?))?;
    let dir = tempfile::tempdir()?;
    std::fs::write(dir.path().join("damaged"), b"no directory here")?;
    let store = Arc::new(InMemory::new());
    let databases = BTreeMap::from(["damaged", "healthy"].map(|name| {
        (
            name.parse::<DatabaseName>().unwrap(),
            Database::new(store.clone(), Path::from(name), [42; 32]),
        )
    }));
    let routes = cluster_router(databases, dir.path(), &base, "clients", "peers").await?;
    let server = tokio::spawn(axum::serve(listener, routes).into_future());
    let client = reqwest::Client::new();
    let healthy = base.join("databases/healthy/ready/local")?;
    let damaged = base.join("databases/damaged/ready/local")?;
    timeout(Duration::from_secs(15), async {
        while client.get(healthy.clone()).send().await?.status() != 204 {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        anyhow::Ok(())
    })
    .await??;
    assert_eq!(client.get(damaged).send().await?.status(), 503);
    assert_eq!(client.get(base.join("ready")?).send().await?.status(), 204);
    server.abort();
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn embedded_peers_prefer_fast_storage_and_serve_reads_during_an_outage() -> Result<()> {
    let fast_listener = TcpListener::bind("127.0.0.1:0").await?;
    let slow_listener = TcpListener::bind("127.0.0.1:0").await?;
    let fast_url = Url::parse(&format!("http://{}", fast_listener.local_addr()?))?;
    let slow_url = Url::parse(&format!("http://{}", slow_listener.local_addr()?))?;
    let dir = tempfile::tempdir()?;
    let shared: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
    let throttled = |latency| {
        Arc::new(ThrottledStore::new(
            shared.clone(),
            ThrottleConfig {
                wait_get_per_call: Duration::from_millis(latency),
                wait_put_per_call: Duration::from_millis(latency),
                ..Default::default()
            },
        ))
    };
    let fast_store = throttled(1);
    let slow_store = throttled(40);
    let fast = Cluster::open(
        Database::new(fast_store.clone(), Path::from("notes"), [42; 32]),
        dir.path().join("fast"),
        fast_url.clone(),
        "peers".into(),
    )
    .await?;
    let slow = Cluster::open(
        Database::new(slow_store.clone(), Path::from("notes"), [42; 32]),
        dir.path().join("slow"),
        slow_url,
        "peers".into(),
    )
    .await?;
    let fast_server = tokio::spawn(axum::serve(fast_listener, fast.peer_router()).into_future());
    let slow_server = tokio::spawn(axum::serve(slow_listener, slow.peer_router()).into_future());
    let writer = timeout(Duration::from_secs(12), async {
        loop {
            if let Ok(Route::Local { db, .. }) = fast.route().await
                && matches!(slow.route().await, Ok(Route::Remote(url)) if url == fast_url)
            {
                break db;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await?;
    writer
        .execute("CREATE TABLE notes AS SELECT 42 AS answer", ())
        .await?;
    let local = slow.local_database();
    let read_local = || async {
        let tx = local.begin().await?;
        let mut rows = tx.query("SELECT answer FROM notes", ()).await?;
        anyhow::ensure!(rows.next().await?.unwrap().get::<i64>(0)? == 42);
        anyhow::Ok(())
    };
    timeout(Duration::from_secs(10), async {
        while read_local().await.is_err() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await?;
    let heartbeat = Path::from("notes/cluster/v2/lease");
    drop(fast);
    // Only the mounted router now owns the fast member. Observe two fresh
    // renewals to exclude a final heartbeat already in flight when we dropped it.
    let mut previous = shared.get(&heartbeat).await?.bytes().await?;
    timeout(Duration::from_secs(5), async {
        for _ in 0..2 {
            loop {
                let current = shared.get(&heartbeat).await?.bytes().await?;
                if current != previous {
                    previous = current;
                    break;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
        anyhow::Ok(())
    })
    .await??;
    assert!(matches!(slow.route().await?, Route::Remote(url) if url == fast_url));
    fast_store.config_mut(|cfg| {
        cfg.wait_get_per_call = Duration::from_secs(30);
        cfg.wait_put_per_call = Duration::from_secs(30);
    });
    slow_store.config_mut(|cfg| cfg.wait_get_per_call = Duration::from_secs(2));
    timeout(Duration::from_secs(1), read_local()).await??;
    // The former favorite still responds to peer HTTP, but its bucket probe
    // hangs. The survivor must eventually stop deferring to its previous score.
    slow_store.config_mut(|cfg| cfg.wait_get_per_call = Duration::from_millis(40));
    timeout(Duration::from_secs(20), async {
        while !matches!(slow.route().await, Ok(Route::Local { .. })) {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await?;
    fast_server.abort();
    slow_server.abort();
    Ok(())
}
