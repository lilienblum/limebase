//! Observe actual accepted sockets while a pair of production routers replicates many databases.
use super::super::*;
use axum::{
    Router,
    extract::Request,
    middleware::{self, Next},
    serve::ListenerExt,
};
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::net::TcpListener;

#[derive(Default)]
struct Traffic {
    accepts: AtomicUsize,
    streams: AtomicUsize,
    forwarded: AtomicUsize,
    http1: AtomicUsize,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_http2_connection_carries_a_hundred_database_streams_and_their_forwarded_writes()
-> Result<()> {
    const COUNT: usize = 100;
    let root = tempfile::tempdir()?;
    let store = Arc::new(object_store::memory::InMemory::new());
    let databases = |role: DatabaseRole| {
        (0..COUNT).map({
            let store = store.clone();
            move |number| {
                let name = format!("db-{number}");
                let archive = Database::new(store.clone(), name.clone().into(), [9; 32]);
                (
                    name.parse::<DatabaseName>().unwrap(),
                    archive,
                    role.clone(),
                    vec![],
                )
            }
        })
    };
    let writer = TcpListener::bind("127.0.0.1:0").await?;
    let replica = TcpListener::bind("127.0.0.1:0").await?;
    let origin = |listener: &TcpListener| -> Result<Url> {
        Ok(format!("http://{}/", listener.local_addr()?).parse()?)
    };
    let writer_url = origin(&writer)?;
    let replica_url = origin(&replica)?;
    let config = |url: Url, directory: &str| -> Result<_> {
        let mut config = ClusterConfig::new(url, root.path().join(directory), "peers");
        config.transport = Some(PeerTransport::direct_http2()?);
        Ok(config)
    };
    let writers = Cluster::open_named(
        databases(DatabaseRole::Writer),
        config(writer_url.clone(), "writer")?,
    )?;
    tokio::time::timeout(Duration::from_secs(30), async {
        while writers.iter().any(|(_, node)| !node.status().write_ready) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await?;
    let mount = |dbs: &[(DatabaseName, Cluster)]| -> Result<Router> {
        let mut router = Router::new();
        for (name, db) in dbs {
            let db = crate::http::MountedSql::cluster(db.clone());
            router = router.merge(db.named_router(name, "clients".into())?);
        }
        Ok(router)
    };
    let traffic = Arc::new(Traffic::default());
    let measured = mount(&writers)?.layer(middleware::from_fn({
        let traffic = traffic.clone();
        move |req: Request, next: Next| {
            if req.version() != axum::http::Version::HTTP_2 {
                traffic.http1.fetch_add(1, Ordering::SeqCst);
            }
            if req.uri().path().ends_with("/cluster/v1/stream") {
                traffic.streams.fetch_add(1, Ordering::SeqCst);
            }
            if req.uri().path().ends_with("/v1/pipeline")
                && req.headers().contains_key("x-limebase-forwarded")
            {
                traffic.forwarded.fetch_add(1, Ordering::SeqCst);
            }
            next.run(req)
        }
    }));
    let listener = writer.tap_io({
        let traffic = traffic.clone();
        move |_| {
            traffic.accepts.fetch_add(1, Ordering::SeqCst);
        }
    });
    let a = tokio::spawn(axum::serve(listener, measured).into_future());
    let followers = Cluster::open_named(
        databases(DatabaseRole::Replica(writer_url)),
        config(replica_url.clone(), "replica")?,
    )?;
    let b = tokio::spawn(axum::serve(replica, mount(&followers)?).into_future());
    tokio::time::timeout(Duration::from_secs(30), async {
        while traffic.streams.load(Ordering::SeqCst) < COUNT {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await?;
    let client = Client::new();
    let send = |name: &DatabaseName| {
        let target = name
            .member_url(&replica_url)
            .unwrap()
            .join("v1/pipeline")
            .unwrap();
        let client = &client;
        async move {
            let sql = serde_json::json!({"requests":[{"type":"execute","stmt":{"sql":"CREATE TABLE orders (id INTEGER)"}}]});
            let res = client
                .post(target)
                .bearer_auth("clients")
                .json(&sql)
                .send()
                .await?
                .error_for_status()?;
            ensure!(
                res.headers()
                    .get("x-limebase-commit-revision")
                    .is_some_and(|v| v == "1"),
                "failed write: {}",
                res.text().await?
            );
            Ok::<(), anyhow::Error>(())
        }
    };
    for batch in followers.chunks(10) {
        futures_util::future::try_join_all(batch.iter().map(|(name, _)| send(name))).await?;
    }
    tokio::time::timeout(Duration::from_secs(30), async {
        while followers
            .iter()
            .any(|(_, node)| node.local_position().is_none_or(|r| r.revision != 1))
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await?;
    assert_eq!(traffic.http1.load(Ordering::SeqCst), 0);
    assert!(traffic.streams.load(Ordering::SeqCst) >= COUNT);
    assert_eq!(traffic.forwarded.load(Ordering::SeqCst), COUNT);
    assert_eq!(traffic.accepts.load(Ordering::SeqCst), 1);
    a.abort();
    b.abort();
    for (_, node) in writers.iter().chain(&followers) {
        node.stop_workers().await;
    }
    Ok(())
}

#[tokio::test]
async fn rotating_a_peer_token_revokes_open_streams_and_the_same_router_requires_the_new_token()
-> Result<()> {
    let disk = tempfile::tempdir()?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let url: Url = format!("http://{}/", listener.local_addr()?).parse()?;
    let archive = Database::new(
        Arc::new(object_store::memory::InMemory::new()),
        "orders".into(),
        [7; 32],
    );
    let db = Cluster::open_configured(
        archive,
        ClusterConfig::new(url.clone(), disk.path(), "original"),
    )?;
    let server = tokio::spawn(axum::serve(listener, db.peer_router()).into_future());
    tokio::time::timeout(Duration::from_secs(5), async {
        while !db.primary_ready().await {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    let http = Client::new();
    let stream = |secret: &str, cursor: Vec<u8>| {
        http.post(url.join("cluster/v1/stream").unwrap())
            .bearer_auth(secret)
            .header("content-type", "application/octet-stream")
            .body(cursor)
            .send()
    };
    let first = stream("original", vec![])
        .await?
        .error_for_status()?
        .bytes()
        .await?;
    let len = u16::from_be_bytes(first[..2].try_into()?) as usize;
    let cursor = first[2..2 + len].to_vec();
    let active = stream("original", cursor.clone());
    tokio::pin!(active);
    db.rotate_replication_token("original")?;
    assert!(db.rotate_replication_token(" ").is_err());
    assert!(
        tokio::time::timeout(Duration::from_millis(50), &mut active)
            .await
            .is_err()
    );
    db.rotate_replication_token("replaced")?;
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(1), active)
            .await??
            .status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        stream("original", cursor).await?.status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(stream("replaced", vec![]).await?.status(), StatusCode::OK);
    server.abort();
    db.stop_workers().await;
    Ok(())
}
