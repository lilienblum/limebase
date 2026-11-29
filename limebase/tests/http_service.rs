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
    ClusterConfig, Database, DatabaseConfig, Limebase, LimebaseConfig, log,
    object_store::{ObjectStore, memory::InMemory, path::Path},
};
use reqwest::Client;
use serde_json::{Value, json};
use tokio::{net::TcpListener, sync::mpsc};

fn database(store: &Arc<InMemory>, prefix: &str) -> Database {
    Database::new(store.clone(), Path::from(prefix), [42; 32])
}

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

#[tokio::test]
async fn embedded_services_send_background_warnings_to_their_own_loggers() -> anyhow::Result<()> {
    let store = Arc::new(InMemory::new());
    let dir = tempfile::tempdir()?;
    let mut services = Vec::new();
    for prefix in ["first", "second"] {
        // Force a real warning in the named database's background preparation.
        let marker = Path::from(format!("{prefix}/notes/storage-owner"));
        store.put(&marker, "invalid".into()).await?;
        let (tx, rx) = mpsc::unbounded_channel();
        let db = database(&store, &format!("{prefix}/notes"));
        let logger = Arc::new(Capture(tx));
        let mut config = LimebaseConfig::new().with_client_token("client");
        let db = if prefix == "first" {
            db.with_logger(logger)
        } else {
            config = config.with_logger(logger);
            db
        };
        config.set_databases([DatabaseConfig::leader("notes", db)])?;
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

#[tokio::test]
async fn replacing_named_mounts_preserves_client_auth_logging_and_peer_settings()
-> anyhow::Result<()> {
    let store = Arc::new(InMemory::new());
    let dir = tempfile::tempdir()?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let base = format!("http://{addr}");
    let (tx, mut warnings) = mpsc::unbounded_channel();
    let mut config = LimebaseConfig::new()
        .with_client_token("mount-client")
        .with_logger(Arc::new(Capture(tx)));
    config.set_databases([DatabaseConfig::leader("old", database(&store, "old"))])?;
    config.cluster = Some(ClusterConfig::new(base.parse()?, dir.path(), "mount-peers"));
    store
        .put(&Path::from("current/storage-owner"), "invalid".into())
        .await?;
    config.set_databases([
        DatabaseConfig::leader("current", database(&store, "current")),
        DatabaseConfig::leader("healthy", database(&store, "healthy")),
    ])?;
    let service = Limebase::open(config).await?;
    let server = tokio::spawn(axum::serve(listener, service.router()).into_future());
    let client = Client::new();
    let status = |name: &str| {
        client.get(format!(
            "{base}/databases/{name}/cluster/v1/status?brief=true"
        ))
    };
    assert_eq!(
        status("old")
            .bearer_auth("mount-peers")
            .send()
            .await?
            .status(),
        404
    );
    let status: Value = status("healthy")
        .bearer_auth("mount-peers")
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(status["node"], format!("{base}/databases/healthy/"));
    let sql = || {
        client
            .post(format!("{base}/databases/healthy/v1/pipeline"))
            .json(&json!({"requests":[{"type":"execute","stmt":{"sql":"SELECT 42"}}]}))
    };
    assert_eq!(sql().send().await?.status(), 401);
    let reply: Value = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let response = sql().bearer_auth("mount-client").send().await?;
            if response.status() != 503 {
                return response.error_for_status()?.json().await;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await??;
    assert_eq!(
        reply["results"][0]["response"]["result"]["rows"][0][0]["value"],
        "42"
    );
    let warning = tokio::time::timeout(std::time::Duration::from_secs(5), warnings.recv())
        .await?
        .unwrap();
    assert!(
        warning.contains("Preparing database current:")
            && warning.contains("invalid storage ownership marker"),
        "{warning}"
    );
    server.abort();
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
    let mut config = LimebaseConfig::new().with_client_token("client");
    config.set_databases([DatabaseConfig::leader(
        "notes",
        database(&store, "app/notes"),
    )])?;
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
    server.abort();
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn hyper_host_serves_its_own_route_and_forwards_sql() -> anyhow::Result<()> {
    let db = database(&Arc::new(InMemory::new()), "notes");
    let mut config = LimebaseConfig::new().with_client_token("client");
    config.set_database(db);
    let service = Limebase::open(config).await?;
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
    Ok(())
}

#[tokio::test]
async fn standalone_named_routes_require_separate_histories() -> anyhow::Result<()> {
    let store = Arc::new(InMemory::new());
    let mut config = LimebaseConfig::new().with_client_token("client");
    config.set_databases([
        DatabaseConfig::leader("one", database(&store, "app/notes")),
        DatabaseConfig::leader("two", database(&store, "app/notes")),
    ])?;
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
    let mut config = LimebaseConfig::new().with_client_token("client");
    config.set_databases([
        DatabaseConfig::leader("one", database(&first, "")),
        DatabaseConfig::leader("two", database(&second, "")),
    ])?;
    Limebase::open(config).await?;
    Ok(())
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
    let mut config = LimebaseConfig::new().with_client_token("client");
    config.set_databases([
        DatabaseConfig::leader("one", open()?),
        DatabaseConfig::leader("two", open()?),
    ])?;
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
    let authority = database(&store, "notes");
    let mut config = LimebaseConfig::new().with_client_token("client");
    config.set_databases([
        DatabaseConfig::leader("notes", database(&store, "notes")),
        DatabaseConfig::leader(
            "replica",
            limebase::ReadReplica::local_handle(&authority, Arc::new(InMemory::new())),
        ),
    ])?;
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
    let mut config = LimebaseConfig::new().with_client_token("client");
    config.set_database(db);
    let service = Limebase::open(config).await?;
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
    server.abort();
    Ok(())
}

#[tokio::test]
async fn invalid_database_lists_leave_the_previous_mounts_in_place() -> anyhow::Result<()> {
    let store = Arc::new(InMemory::new());
    let db = || database(&store, "notes");
    let mut config = LimebaseConfig::new().with_client_token("client");
    config.set_databases([])?;
    config.set_databases([DatabaseConfig::leader("notes", db())])?;
    assert!(
        config
            .set_databases([DatabaseConfig::leader("../notes", db())])
            .is_err()
    );
    assert!(
        config
            .set_databases([
                DatabaseConfig::leader("duplicate", db()),
                DatabaseConfig::leader("duplicate", db())
            ])
            .is_err()
    );
    let service = Limebase::open(config).await?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let server = tokio::spawn(axum::serve(listener, service.router()).into_future());
    assert_eq!(
        query(addr, "/databases/notes").await?["results"][0]["response"]["result"]["rows"][0][0]["value"],
        "42"
    );
    assert_eq!(
        reqwest::get(format!("http://{addr}/databases/duplicate/ready"))
            .await?
            .status(),
        404
    );
    server.abort();
    Ok(())
}

#[tokio::test]
async fn archive_cannot_share_a_journal_or_page_cache_in_another_mount() -> anyhow::Result<()> {
    use limebase::{ClusterConfig, object_store::local::LocalFileSystem};
    for name in ["data", "read-cache"] {
        let dir = tempfile::tempdir()?;
        let archive_path = dir.path().join("one").join(name);
        std::fs::create_dir_all(&archive_path)?;
        let local = Database::new_local(
            Arc::new(LocalFileSystem::new_with_prefix(archive_path)?),
            Path::default(),
            [42; 32],
        );
        let mut config = LimebaseConfig::new().with_client_token("client");
        config.set_databases([
            DatabaseConfig::leader("one", database(&Arc::new(InMemory::new()), "remote")),
            DatabaseConfig::leader("two", local),
        ])?;
        config.cluster = Some(ClusterConfig::single_node(dir.path().into())?);
        assert!(
            matches!(Limebase::open(config).await, Err(err) if err.to_string().contains("overlaps shared storage"))
        );
    }
    Ok(())
}
