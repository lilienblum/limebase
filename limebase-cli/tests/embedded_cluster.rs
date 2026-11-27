//! Exercise the embedding API with different storage latencies for two peers.
use std::{sync::Arc, time::Duration};

use anyhow::Result;
use limebase::Database;
use limebase_server::cluster::{Cluster, Route};
use object_store::{
    memory::InMemory,
    path::Path,
    throttle::{ThrottleConfig, ThrottledStore},
};
use reqwest::Url;
use tokio::{net::TcpListener, time::timeout};

#[tokio::test]
async fn trailing_slash_aliases_cannot_count_as_separate_members() -> Result<()> {
    let node = Url::parse("http://example.test/nodes/west/")?;
    let peer = Url::parse("http://example.test/nodes/east")?;
    let dir = tempfile::tempdir()?;
    for peers in [
        vec![Url::parse("http://example.test/nodes/west")?],
        vec![peer, Url::parse("http://example.test/nodes/east/")?],
    ] {
        let result = Cluster::open(
            Database::new(Arc::new(InMemory::new()), Path::from("notes"), [42; 32]),
            dir.path(),
            node.clone(),
            peers,
            "peers".into(),
        )
        .await;
        assert!(matches!(result, Err(err) if err.to_string().contains("different member")));
    }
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
        vec![slow_url.clone()],
        "peers".into(),
    )
    .await?;
    let slow = Cluster::open(
        Database::new(slow_store.clone(), Path::from("notes"), [42; 32]),
        dir.path().join("slow"),
        slow_url,
        vec![fast_url.clone()],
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
    let heartbeat = Path::from(format!(
        "notes/cluster/v1/{}",
        writer.cluster_epoch().await?.unwrap().id
    ));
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
    fast_store.config_mut(|cfg| cfg.wait_get_per_call = Duration::from_secs(30));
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
