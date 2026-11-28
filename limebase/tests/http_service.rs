#![cfg(all(feature = "http", not(target_arch = "wasm32")))]

use std::{net::SocketAddr, sync::Arc};

use axum::{Router, routing::get};
use hyper::{
    Request, Response,
    body::Incoming,
    server::conn::http1,
    service::{Service, service_fn},
};
use hyper_util::rt::TokioIo;
use limebase::{
    Database, Limebase, LimebaseConfig,
    object_store::{memory::InMemory, path::Path},
};
use reqwest::Client;
use serde_json::{Value, json};
use tokio::net::TcpListener;

fn database(store: &Arc<InMemory>, prefix: &str) -> Database {
    Database::new(store.clone(), Path::from(prefix), [42; 32])
}

async fn query(addr: SocketAddr, mount: &str) -> anyhow::Result<Value> {
    let reply = Client::new()
        .post(format!("http://{addr}{mount}/v1/pipeline"))
        .bearer_auth("client")
        .json(&json!({"requests":[{"type":"execute","stmt":{"sql":"SELECT 42","want_rows":true}}]}))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    Ok(reply)
}

#[tokio::test(flavor = "multi_thread")]
async fn axum_mount_preserves_host_routes_and_database_names() -> anyhow::Result<()> {
    let store = Arc::new(InMemory::new());
    let config = LimebaseConfig::new(database(&store, "app"), "client")
        .with_database_names(["notes".parse()?])?;
    let service = Limebase::open(config).await?;
    let app = Router::new()
        .route("/health", get(|| async { "host is up" }))
        .nest("/tenant/storage", service.router());
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let server = tokio::spawn(axum::serve(listener, app).into_future());

    assert_eq!(
        reqwest::get(format!("http://{addr}/health"))
            .await?
            .text()
            .await?,
        "host is up"
    );
    let reply = query(addr, "/tenant/storage/databases/notes").await?;
    assert_eq!(
        reply["results"][0]["response"]["result"]["rows"][0][0]["value"],
        "42"
    );
    service.shutdown().await?;
    server.abort();
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn hyper_host_serves_its_own_route_and_forwards_sql() -> anyhow::Result<()> {
    let db = database(&Arc::new(InMemory::new()), "notes");
    let service = Limebase::open(LimebaseConfig::new(db, "client")).await?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let http = service.hyper_service();
    let host = service_fn(move |request: Request<Incoming>| {
        let http = http.clone();
        async move {
            if request.uri().path() == "/health" {
                return Ok(Response::new("ready".into()));
            }
            http.call(request).await
        }
    });
    let server = tokio::spawn(async move {
        for _ in 0..2 {
            let (socket, _) = listener.accept().await?;
            http1::Builder::new()
                .keep_alive(false)
                .serve_connection(TokioIo::new(socket), host.clone())
                .await?;
        }
        anyhow::Ok(())
    });
    assert_eq!(
        reqwest::get(format!("http://{addr}/health"))
            .await?
            .text()
            .await?,
        "ready"
    );
    let reply = query(addr, "").await?;
    assert_eq!(
        reply["results"][0]["response"]["result"]["rows"][0][0]["value"],
        "42"
    );
    server.await??;
    service.shutdown().await
}

#[tokio::test]
async fn standalone_named_routes_require_separate_histories() -> anyhow::Result<()> {
    let store = Arc::new(InMemory::new());
    let mut config = LimebaseConfig::new(database(&store, "app"), "client");
    config.add_database("one".parse()?, database(&store, "app/notes"))?;
    config.add_database("two".parse()?, database(&store, "app/notes"))?;
    let result = Limebase::open(config).await;
    assert!(
        result
            .err()
            .is_some_and(|e| e.to_string().contains("overlap"))
    );
    Ok(())
}

#[tokio::test]
async fn named_databases_can_use_the_root_of_separate_stores() -> anyhow::Result<()> {
    let first = Arc::new(InMemory::new());
    let second = Arc::new(InMemory::new());
    let mut config = LimebaseConfig::new(database(&first, "coordination"), "client");
    config.add_database("one".parse()?, database(&first, ""))?;
    config.add_database("two".parse()?, database(&second, ""))?;
    Limebase::open(config).await?.shutdown().await
}

#[tokio::test]
async fn named_databases_reject_separate_clients_for_one_local_history() -> anyhow::Result<()> {
    use limebase::object_store::local::LocalFileSystem;

    let dir = tempfile::tempdir()?;
    let open = || -> anyhow::Result<_> {
        Ok(Database::new_local(
            Arc::new(LocalFileSystem::new_with_prefix(dir.path())?),
            Path::default(),
            [42; 32],
        ))
    };
    let mut config = LimebaseConfig::new(open()?, "client");
    config.add_database("one".parse()?, open()?)?;
    config.add_database("two".parse()?, open()?)?;
    assert!(
        Limebase::open(config)
            .await
            .err()
            .is_some_and(|e| e.to_string().contains("overlap"))
    );
    Ok(())
}

#[tokio::test]
async fn named_embedded_service_mounts_public_throttled_sync_controls() -> anyhow::Result<()> {
    let root = database(&Arc::new(InMemory::new()), "test");
    let config = LimebaseConfig::new(root, "client")
        .with_database_names(["notes".parse()?, "orders".parse()?])?;
    let service = Limebase::open(config).await?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let app = Router::new().nest("/app", service.router());
    let server = tokio::spawn(axum::serve(listener, app).into_future());
    let client = Client::new();
    let base = format!("http://{addr}/app/databases/notes");
    let calls = (0..16).map(|_| client.post(format!("{base}/v1/push")).send());
    let mut accepted = 0;
    for reply in futures_util::future::try_join_all(calls).await? {
        match reply.status() {
            reqwest::StatusCode::OK => {
                accepted += 1;
                assert_eq!(reply.json::<Value>().await?, Value::Null);
            }
            reqwest::StatusCode::TOO_MANY_REQUESTS => {
                assert_eq!(reply.headers()["retry-after"], "1")
            }
            other => panic!("unexpected sync status {other}"),
        }
    }
    assert_eq!(accepted, 1);
    assert!(
        client
            .post(format!("{base}/v1/pull"))
            .send()
            .await?
            .status()
            .is_success()
    );
    assert!(
        client
            .post(format!("http://{addr}/app/databases/orders/v1/push"))
            .send()
            .await?
            .status()
            .is_success()
    );
    assert_eq!(
        client
            .post(format!("{base}/v1/push"))
            .body("invalid receipt")
            .send()
            .await?
            .status(),
        400
    );
    assert_eq!(
        client.get(format!("{base}/v1/pull")).send().await?.status(),
        405
    );
    server.abort();
    Ok(())
}
