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
    Database, DatabaseConfig, Limebase, LimebaseConfig,
    object_store::{memory::InMemory, path::Path},
};
use reqwest::Client;
use serde_json::{Value, json};
use tokio::net::TcpListener;

fn test_key() -> [u8; 32] {
    let parts = [
        uuid::Uuid::new_v4().into_bytes(),
        uuid::Uuid::new_v4().into_bytes(),
    ];
    parts.as_flattened().try_into().unwrap()
}

fn database(store: &Arc<InMemory>, prefix: &str) -> Database {
    Database::new(store.clone(), Path::from(prefix), [42; 32])
}

#[tokio::test]
async fn kv_requires_a_local_disk() {
    let config = LimebaseConfig::new().with_client_token("client");
    let catalog = database(&Arc::new(InMemory::new()), "catalog");
    let error = Limebase::kv_router(config, catalog, vec![])
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("KV requires a native disk catalog")
    );
}

#[tokio::test]
async fn on_demand_native_databases_are_isolated_and_reopen() -> anyhow::Result<()> {
    use axum::body::{Body, to_bytes};
    use tower_service::Service as TowerService;

    async fn sql(router: &mut Router, mount: &str, sql: &str) -> anyhow::Result<Value> {
        let request = Request::post(format!("{mount}/v1/pipeline"))
            .header("authorization", "Bearer client")
            .header("content-type", "application/json")
            .body(Body::from(
                json!({"requests":[{"type":"execute","stmt":{"sql":sql}} ,{"type":"close"}]})
                    .to_string(),
            ))?;
        let response = TowerService::call(router, request).await?;
        assert_eq!(response.status(), 200, "{mount}/v1/pipeline");
        let bytes = to_bytes(response.into_body(), 8192).await?;
        let value: Value = serde_json::from_slice(&bytes)?;
        let result = &value["results"][0];
        anyhow::ensure!(result["type"] == "ok", "SQL failed: {result}");
        Ok(result["response"]["result"].clone())
    }

    let disk = tempfile::tempdir()?;
    let key = test_key();
    for restart in [false, true] {
        let catalog = Database::open_catalog(disk.path(), key)?;
        let config = LimebaseConfig::new().with_client_token("client");
        let mut router = Limebase::on_demand_router(config, catalog).await?;
        let response = TowerService::call(
            &mut router,
            Request::post("/v1/pipeline").body(Body::empty())?,
        )
        .await?;
        assert_eq!(response.status(), 404);
        for (mount, replica, id) in [
            ("/sql/replica", "/sql/replica-replica", 17),
            ("/sql/notes-replica-1", "/sql/notes-replica-1-replica", 23),
            ("/sql/shops", "/sql/shops-replica", 32),
            ("/sql/cluster", "/sql/cluster-replica", 44),
            ("/sql/ready", "/sql/ready-replica", 49),
            ("/sql/v1", "/sql/v1-replica", 55),
        ] {
            if !restart {
                sql(
                    &mut router,
                    mount,
                    "CREATE TABLE items(id INTEGER PRIMARY KEY)",
                )
                .await?;
                sql(
                    &mut router,
                    mount,
                    &format!("INSERT INTO items VALUES({id})"),
                )
                .await?;
            }
            let result = sql(&mut router, replica, "SELECT id FROM items").await?;
            assert_eq!(result["rows"][0][0]["value"], id.to_string());
        }
        let name = disk.path().join("sql/shops");
        assert!(name.join("data/main.db").is_file());
        assert!(!disk.path().join("data").exists());
    }
    Ok(())
}

#[tokio::test]
async fn native_foreign_key_inspection_keeps_the_transaction_enforcing_constraints()
-> anyhow::Result<()> {
    use axum::body::{Body, to_bytes};
    use tower_service::Service as TowerService;

    let disk = tempfile::tempdir()?;
    let key = test_key();
    let db = Database::open(disk.path(), key).await?;
    let mut config = LimebaseConfig::new().with_client_token("client");
    config.set_databases([DatabaseConfig::new("main", db.clone())])?;
    let service = Limebase::open(config).await?;
    let execute = |sql: &str| json!({"type":"execute","stmt":{"sql":sql}});
    let request = Request::post("/sql/main/v3/pipeline")
        .header("authorization", "Bearer client")
        .header("content-type", "application/json")
        .body(Body::from(
            json!({"requests":[
                execute("CREATE TABLE parent(id INTEGER PRIMARY KEY)"),
                execute("CREATE TABLE child(parent_id REFERENCES parent(id))"),
                execute("PRAGMA foreign_keys=ON"),
                execute("BEGIN IMMEDIATE"),
                json!({"type":"describe", "sql":"PRAGMA main.foreign_keys(OFF)"}),
                execute("EXPLAIN PRAGMA foreign_keys=OFF"),
                execute("EXPLAIN PRAGMA synchronous=OFF"),
                execute("INSERT INTO child VALUES (99)"),
                execute("ROLLBACK"),
                json!({"type":"close"}),
            ]})
            .to_string(),
        ))?;

    let response = TowerService::call(&mut service.router(), request).await?;
    assert_eq!(response.status(), 200);
    let body: Value = serde_json::from_slice(&to_bytes(response.into_body(), 16_384).await?)?;
    let results = body["results"].as_array().unwrap();
    for index in [0, 1, 2, 3, 4, 5, 8, 9] {
        assert_eq!(results[index]["type"], "ok", "{}", results[index]);
    }
    assert_eq!(results[4]["response"]["result"]["cols"], json!([]));
    assert!(
        !results[5]["response"]["result"]["rows"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    assert_eq!(results[6]["type"], "error");
    assert_eq!(results[7]["error"]["code"], "SQLITE_CONSTRAINT");

    let tx = db.begin().await?;
    assert!(tx.columns("PRAGMA foreign_keys=OFF").await.is_err());
    assert!(tx.run("EXPLAIN PRAGMA foreign_keys=OFF", ()).await.is_err());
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
    config.set_databases([DatabaseConfig::new("notes", database(&store, "app/notes"))])?;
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
    let reply = query(addr, "/tenant/storage/sql/notes").await?;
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
    config.set_databases([DatabaseConfig::new("notes", db)])?;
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
    let reply = query(addr, "/sql/notes").await?;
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
        DatabaseConfig::new("one", database(&store, "app/notes")),
        DatabaseConfig::new("two", database(&store, "app/notes")),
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
        DatabaseConfig::new("one", database(&first, "")),
        DatabaseConfig::new("two", database(&second, "")),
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
        DatabaseConfig::new("one", open()?),
        DatabaseConfig::new("two", open()?),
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
        DatabaseConfig::new("notes", database(&store, "notes")),
        DatabaseConfig::new(
            "local-copy",
            limebase::ReadReplica::local_handle(&authority, Arc::new(InMemory::new())),
        ),
    ])?;
    let service = Limebase::open(config).await?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let app = Router::new().nest("/app", service.router());
    let server = tokio::spawn(axum::serve(listener, app).into_future());
    let client = Client::new();
    let base = format!("http://{addr}/app/sql/notes");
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
            .post(format!("http://{addr}/app/local-copy/durable/v1/pipeline"))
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
    config.set_databases([DatabaseConfig::new("batons", db)])?;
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
    let opened: Value = post("/sql/batons", "pipeline", begin)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let baton = opened["baton"].as_str().unwrap();
    let commit = json!({"baton":baton,"batch":{"steps":[{"stmt":{"sql":"COMMIT"}}]}});
    assert_eq!(
        post("/sql/batons-replica", "cursor", commit.clone())
            .send()
            .await?
            .status(),
        400
    );
    let committed = post("/sql/batons", "cursor", commit)
        .send()
        .await?
        .error_for_status()?;
    assert!(committed.headers().contains_key("x-limebase-commit-id"));
    let reply: Value = post(
        "/sql/batons-replica",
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
    config.set_databases([DatabaseConfig::new("notes", db())])?;
    assert!(
        config
            .set_databases([DatabaseConfig::new("../notes", db())])
            .is_err()
    );
    assert!(
        config
            .set_databases([DatabaseConfig::new("NOTES", db())])
            .is_err()
    );
    assert!(
        config
            .set_databases([DatabaseConfig::new("notes-replica", db())])
            .is_err()
    );
    assert!(
        config
            .set_databases([
                DatabaseConfig::new("duplicate", db()),
                DatabaseConfig::new("duplicate", db())
            ])
            .is_err()
    );
    let service = Limebase::open(config).await?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let server = tokio::spawn(axum::serve(listener, service.router()).into_future());
    assert_eq!(
        query(addr, "/sql/notes").await?["results"][0]["response"]["result"]["rows"][0][0]["value"],
        "42"
    );
    assert_eq!(
        reqwest::get(format!("http://{addr}/sql/duplicate/ready"))
            .await?
            .status(),
        404
    );
    server.abort();
    Ok(())
}

#[tokio::test]
async fn pipeline_upserts_report_only_inserted_rowids() -> anyhow::Result<()> {
    check_upsert_rowids("pipeline").await
}

#[tokio::test]
async fn cursor_upserts_report_only_inserted_rowids() -> anyhow::Result<()> {
    check_upsert_rowids("cursor").await
}

async fn check_upsert_rowids(endpoint: &str) -> anyhow::Result<()> {
    use axum::body::{Body, to_bytes};
    use tower_service::Service as TowerService;

    let statements = [
        (
            "CREATE TABLE notes(id INTEGER PRIMARY KEY, body TEXT)",
            0,
            None,
        ),
        ("BEGIN IMMEDIATE", 0, None),
        ("INSERT INTO notes VALUES (0, 'zero')", 1, Some("0")),
        (
            "INSERT OR REPLACE INTO notes VALUES (0, 'still zero') RETURNING id",
            1,
            Some("0"),
        ),
        ("INSERT INTO notes VALUES (7, 'initial')", 1, Some("7")),
        (
            "INSERT INTO notes VALUES (7, 'updated') ON CONFLICT(id) DO UPDATE SET body=excluded.body",
            1,
            None,
        ),
        (
            "INSERT INTO notes VALUES (11, 'new'), (7, 'mixed') ON CONFLICT(id) DO UPDATE SET body=excluded.body",
            2,
            Some("11"),
        ),
        (
            "INSERT INTO notes VALUES (7, 'returned') ON CONFLICT(id) DO UPDATE SET body=excluded.body RETURNING id",
            1,
            None,
        ),
        (
            "INSERT INTO notes VALUES (12, 'new'), (7, 'mixed') ON CONFLICT(id) DO UPDATE SET body=excluded.body RETURNING id",
            2,
            Some("12"),
        ),
        ("COMMIT", 0, None),
    ];
    let disk = tempfile::tempdir()?;
    let key = test_key();
    let db = Database::open(disk.path(), key).await?;
    let mut config = LimebaseConfig::new().with_client_token("client");
    config.set_databases([DatabaseConfig::new("notes", db)])?;
    let mut router = Limebase::open(config).await?.router();
    let body = if endpoint == "pipeline" {
        let requests: Vec<_> = statements
            .iter()
            .map(|(sql, _, _)| json!({"type":"execute","stmt":{"sql":sql}}))
            .collect();
        json!({"requests":requests})
    } else {
        let steps: Vec<_> = statements
            .iter()
            .map(|(sql, _, _)| json!({"stmt":{"sql":sql}}))
            .collect();
        json!({"batch":{"steps":steps}})
    };
    let request = Request::post(format!("/sql/notes/v1/{endpoint}"))
        .header("authorization", "Bearer client")
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))?;
    let response = TowerService::call(&mut router, request).await?;
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 8192).await?;
    assert_eq!(
        status,
        200,
        "{endpoint}: {}",
        String::from_utf8_lossy(&bytes)
    );

    let results = if endpoint == "pipeline" {
        let mut body: Value = serde_json::from_slice(&bytes)?;
        std::mem::take(body["results"].as_array_mut().unwrap())
            .into_iter()
            .map(|mut entry| {
                assert_eq!(entry["type"], "ok", "{entry}");
                entry["response"]["result"].take()
            })
            .collect::<Vec<_>>()
    } else {
        let entries = serde_json::Deserializer::from_slice(&bytes).into_iter::<Value>();
        let mut results = Vec::new();
        for entry in entries {
            let entry = entry?;
            assert_ne!(entry["type"], "step_error", "{entry}");
            if entry["type"] == "step_end" {
                results.push(entry);
            }
        }
        results
    };
    assert_eq!(results.len(), statements.len(), "{endpoint}");
    for (result, (sql, count, rowid)) in results.iter().zip(statements) {
        assert_eq!(result["affected_row_count"], count, "{endpoint}: {sql}");
        assert_eq!(
            result["last_insert_rowid"],
            json!(rowid),
            "{endpoint}: {sql}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn hosted_hrana_isolates_tokens_and_bounds_pipelines_and_cursors() -> anyhow::Result<()> {
    use axum::body::{Body, to_bytes};
    use limebase::sql::QueryLimits;
    use tower_service::Service as TowerService;

    let store = Arc::new(InMemory::new());
    let mut config = LimebaseConfig::new().with_client_token("default");
    config.set_databases([
        DatabaseConfig::new("one", database(&store, "one"))
            .with_client_token("first")
            .with_query_limits(QueryLimits {
                max_result_bytes: 2048,
                statement_timeout: std::time::Duration::from_millis(50),
                ..Default::default()
            }),
        DatabaseConfig::new("two", database(&store, "two")).with_client_token("second"),
    ])?;
    let service = Limebase::open(config).await?;
    let mut router = service.router();
    for (name, token, status) in [
        ("one", Some("first"), 200),
        ("two", Some("second"), 200),
        ("one-replica", Some("second"), 401),
        ("one", None, 401),
        ("one", Some("default"), 401),
        ("two", Some("first"), 401),
    ] {
        for route in ["v2", "v3", "health"] {
            let mut req = Request::get(format!("/sql/{name}/{route}"));
            if let Some(token) = token {
                req = req.header("authorization", format!("Bearer {token}"));
            }
            let response = TowerService::call(&mut router, req.body(Body::empty())?).await?;
            assert_eq!(response.status(), status);
        }
    }
    let execute = |sql: &str| json!({"type":"execute", "stmt":{"sql":sql}});
    // A framing rejection should not need a readable replica snapshot.
    let req = Request::post("/sql/one-replica/v3/pipeline")
        .header("authorization", "Bearer first")
        .header("x-limebase-min-revision", u64::MAX)
        .header("content-type", "application/json")
        .body(Body::from(
            json!({"requests": vec![execute("SELECT 1"); 8]}).to_string(),
        ))?;
    let response = TowerService::call(&mut router, req).await?;
    assert_eq!(response.status(), 413);
    let body: Value = serde_json::from_slice(&to_bytes(response.into_body(), 2048).await?)?;
    assert_eq!(body["code"], "SQLITE_TOOBIG");
    let scan = "WITH RECURSIVE t(x) AS (VALUES(0) UNION ALL SELECT x+1 FROM t WHERE x<100000000) SELECT sum(x) FROM t";
    let blob = "SELECT zeroblob(600)";
    for version in ["v2", "v3"] {
        let req = Request::post(format!("/sql/one/{version}/pipeline"))
            .header("authorization", "Bearer first")
            .header("content-type", "application/json")
            .body(Body::from(
                json!({"requests":[execute(blob), execute(blob), execute(scan)]}).to_string(),
            ))?;
        let response = TowerService::call(&mut router, req).await?;
        let body: Value = serde_json::from_slice(&to_bytes(response.into_body(), 2048).await?)?;
        let results = &body["results"];
        assert_eq!(results[0]["type"], "ok", "{body}");
        assert_eq!(results[1]["error"]["code"], "SQLITE_TOOBIG", "{body}");
        assert_eq!(results[2]["error"]["code"], "SQLITE_INTERRUPT", "{body}");
    }
    for sql in [
        "SELECT zeroblob(200) UNION ALL SELECT zeroblob(1600)",
        "INSERT INTO notes VALUES (1),(2) RETURNING zeroblob(600)",
    ] {
        let mut steps = vec![];
        if sql.starts_with("INSERT") {
            steps.push(json!({"stmt":{"sql":"CREATE TABLE notes(id INTEGER PRIMARY KEY)"}}));
        }
        steps.push(json!({"stmt":{"sql":sql}}));
        let req = Request::post("/sql/one/v3/cursor")
            .header("authorization", "Bearer first")
            .header("content-type", "application/json")
            .body(Body::from(json!({"batch":{"steps":steps}}).to_string()))?;
        let response = TowerService::call(&mut router, req).await?;
        let bytes = to_bytes(response.into_body(), 2048).await?;
        let lines = serde_json::Deserializer::from_slice(&bytes)
            .into_iter::<Value>()
            .collect::<Result<Vec<_>, _>>()?;
        assert_eq!(
            lines.last().unwrap()["error"]["code"],
            "SQLITE_TOOBIG",
            "{lines:?}"
        );
        assert_eq!(
            lines.iter().any(|v| v["type"] == "row"),
            !sql.starts_with("INSERT")
        );
    }
    let tx = service.begin("one").await?;
    assert!(tx.run("SELECT * FROM notes", ()).await?.rows().is_empty());
    Ok(())
}

#[tokio::test]
async fn retained_mount_rotates_credentials_on_probes_and_pipelines() -> anyhow::Result<()> {
    use axum::body::Body;
    use tower_service::Service as TowerService;

    let store = Arc::new(InMemory::new());
    let db = database(&store, "rotated");
    let config = |token: &str| -> anyhow::Result<_> {
        let mut config = LimebaseConfig::new().with_client_token("default");
        config
            .set_databases([DatabaseConfig::new("rotated", db.clone()).with_client_token(token)])?;
        Ok(config)
    };
    let service = Limebase::open(config("before")?).await?;
    let mut router = service.router();
    for (current, stale) in [("before", "after"), ("after", "before")] {
        if current == "after" {
            service.reconfigure(config(current)?).await?;
        }
        for (token, expected) in [(current, 200), (stale, 401), ("default", 401)] {
            for name in ["rotated", "rotated-replica"] {
                for path in ["health", "v2", "v3", "v3/pipeline"] {
                    let uri = format!("/sql/{name}/{path}");
                    let (request, body) = if path == "v3/pipeline" {
                        (
                            Request::post(&uri).header("content-type", "application/json"),
                            Body::from(
                                r#"{"requests":[{"type":"execute","stmt":{"sql":"SELECT 1"}}]}"#,
                            ),
                        )
                    } else {
                        (Request::get(&uri), Body::empty())
                    };
                    let req = request
                        .header("authorization", format!("Bearer {token}"))
                        .body(body)?;
                    let response = TowerService::call(&mut router, req).await?;
                    assert_eq!(response.status(), expected, "{uri} during {current}");
                }
            }
        }
    }
    Ok(())
}
