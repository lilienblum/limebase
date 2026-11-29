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

#[tokio::test]
async fn embedded_services_send_background_warnings_to_their_own_loggers() -> anyhow::Result<()> {
    use limebase::{ClusterConfig, log, object_store::ObjectStore};
    use tokio::sync::mpsc;

    struct Capture(mpsc::UnboundedSender<String>);
    impl log::Log for Capture {
        fn enabled(&self, meta: &log::Metadata<'_>) -> bool {
            meta.level() == log::Level::Warn && meta.target() == "limebase::cluster"
        }
        fn log(&self, record: &log::Record<'_>) {
            assert!(self.enabled(record.metadata()));
            assert_eq!(record.module_path(), Some(record.target()));
            assert!(record.file().is_some() && record.line().is_some());
            let _ = self.0.send(record.args().to_string());
        }
        fn flush(&self) {}
    }

    let store = Arc::new(InMemory::new());
    let dir = tempfile::tempdir()?;
    let mut services = Vec::new();
    for prefix in ["first", "second"] {
        // Force a real warning in the named database's background preparation.
        let marker = Path::from(format!("{prefix}/notes/storage-owner"));
        store.put(&marker, "invalid".into()).await?;
        let (tx, rx) = mpsc::unbounded_channel();
        let db = database(&store, prefix);
        let logger = Arc::new(Capture(tx));
        let mut config = if prefix == "first" {
            LimebaseConfig::new(db.with_logger(logger), "client")
                .with_database_names(["notes".parse()?])?
        } else {
            LimebaseConfig::new(db, "client")
                .with_logger(logger)
                .with_database_names(["notes".parse()?])?
        };
        config.cluster = Some(ClusterConfig::single_node(dir.path().join(prefix))?);
        services.push((prefix, Limebase::open(config).await?, rx));
    }
    for (prefix, _service, mut rx) in services {
        let warning = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv()).await?;
        let warning = warning.expect("service logger dropped");
        assert!(
            warning.contains(&format!("Preparing database {prefix}/notes:")),
            "{warning}"
        );
        assert!(
            warning.contains("invalid storage ownership marker"),
            "{warning}"
        );
    }
    Ok(())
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
async fn named_sql_uses_the_configured_authority() -> anyhow::Result<()> {
    let store = Arc::new(InMemory::new());
    let root = database(&store, "test");
    let authority = database(&store, "notes");
    let mut config = LimebaseConfig::new(root, "client");
    config.add_database("notes".parse()?, database(&store, "notes"))?;
    config.add_database(
        "replica".parse()?,
        limebase::ReadReplica::local_handle(&authority, Arc::new(InMemory::new())),
    )?;
    let service = Limebase::open(config).await?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let app = Router::new().nest("/app", service.router());
    let server = tokio::spawn(axum::serve(listener, app).into_future());
    let client = Client::new();
    let base = format!("http://{addr}/app/databases/notes");
    for old in ["push", "pull"] {
        assert_eq!(
            client
                .post(format!("{base}/v1/{old}"))
                .send()
                .await?
                .status(),
            404
        );
    }
    for path in ["pipeline", "cursor"] {
        assert_eq!(
            client
                .post(format!("{base}/durable/v1/{path}"))
                .bearer_auth("client")
                .send()
                .await?
                .status(),
            404
        );
    }
    let sql = |statement: &str| {
        client
            .post(format!("{base}/v1/pipeline"))
            .bearer_auth("client")
            .json(&json!({"requests":[{"type":"execute","stmt":{"sql":statement}}]}))
    };
    let reply = sql("CREATE TABLE notes(n INTEGER)")
        .send()
        .await?
        .error_for_status()?;
    let receipt = limebase::Receipt {
        revision: reply.headers()["x-limebase-commit-revision"]
            .to_str()?
            .parse()?,
        id: reply.headers()["x-limebase-commit-id"].to_str()?.parse()?,
    };
    assert_eq!(authority.receipt_at(receipt.revision).await?, Some(receipt));
    authority
        .execute("INSERT INTO notes VALUES (42)", ())
        .await?;
    let result: Value = sql("SELECT n FROM notes")
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(
        result["results"][0]["response"]["result"]["rows"][0][0]["value"],
        "42"
    );
    assert_eq!(
        client
            .post(format!(
                "http://{addr}/app/databases/replica/durable/v1/pipeline"
            ))
            .bearer_auth("client")
            .send()
            .await?
            .status(),
        404
    );
    server.abort();
    Ok(())
}

#[tokio::test]
async fn standalone_replica_is_read_only_and_cannot_consume_a_writer_baton() -> anyhow::Result<()> {
    let db = database(&Arc::new(InMemory::new()), "batons");
    db.execute("CREATE TABLE events(n INTEGER)", ()).await?;
    let service = Limebase::open(LimebaseConfig::new(db, "client")).await?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let base = format!("http://{}", listener.local_addr()?);
    let server = tokio::spawn(axum::serve(listener, service.router()).into_future());
    let client = Client::new();
    let post = |profile: &str, route: &str, payload: Value| {
        client
            .post(format!("{base}{profile}/v1/{route}"))
            .bearer_auth("client")
            .json(&payload)
    };
    let begin = json!({"requests":[
        {"type":"execute","stmt":{"sql":"BEGIN"}},
        {"type":"execute","stmt":{"sql":"INSERT INTO events VALUES (1)"}}
    ]});
    let opened: Value = post("", "pipeline", begin)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let baton = opened["baton"].as_str().unwrap();
    let commit = json!({"baton":baton,"batch":{"steps":[{"stmt":{"sql":"COMMIT"}}]}});
    assert_eq!(
        post("/replica", "cursor", commit.clone())
            .send()
            .await?
            .status(),
        400
    );
    let committed = post("", "cursor", commit)
        .send()
        .await?
        .error_for_status()?;
    assert!(committed.headers().contains_key("x-limebase-commit-id"));
    let reply: Value = post(
        "/replica",
        "pipeline",
        json!({"requests":[
            {"type":"execute","stmt":{"sql":"INSERT INTO events VALUES (2)"}},
            {"type":"execute","stmt":{"sql":"SELECT count(*) FROM events"}}
        ]}),
    )
    .send()
    .await?
    .error_for_status()?
    .json()
    .await?;
    assert_eq!(reply["results"][0]["error"]["code"], "SQLITE_READONLY");
    assert_eq!(
        reply["results"][1]["response"]["result"]["rows"][0][0]["value"],
        "1"
    );
    service.shutdown().await?;
    server.abort();
    Ok(())
}
