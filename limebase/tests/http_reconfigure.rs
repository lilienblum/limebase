#![cfg(all(feature = "http", not(target_arch = "wasm32")))]

use std::{sync::Arc, time::Duration};

use anyhow::{Context, Result, ensure};
use axum::Router;
use limebase::{
    ClusterConfig, Database, DatabaseConfig, Limebase, LimebaseConfig,
    object_store::{
        ObjectStore, ObjectStoreExt,
        memory::InMemory,
        path::Path,
        throttle::{ThrottleConfig, ThrottledStore},
    },
};
use reqwest::{Client, Response, StatusCode, Url};
use serde_json::{Value, json};
use tokio::{net::TcpListener, time::timeout};

async fn query(
    client: &Client,
    url: &Url,
    token: &str,
    sql: &str,
    baton: Option<&str>,
) -> Result<Response> {
    Ok(client
        .post(url.join("v1/pipeline")?)
        .bearer_auth(token)
        .json(&json!({"baton":baton,"requests":[{"type":"execute","stmt":{"sql":sql}}]}))
        .send()
        .await?)
}

async fn result(reply: Response) -> Result<Value> {
    let response: Value = reply.error_for_status()?.json().await?;
    ensure!(response["results"][0]["type"] == "ok", "{response}");
    Ok(response)
}

async fn wait_for(client: &Client, url: &Url, field: &str, expected: Value) -> Result<()> {
    timeout(Duration::from_secs(10), async {
        loop {
            let status: Value = client
                .get(url.join("cluster/v1/status")?)
                .bearer_auth("peers")
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;
            if status[field] == expected {
                return anyhow::Ok(());
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_mounted_router_rotates_tokens_preserves_transactions_and_reopens_unarchived_data()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let host: Url = format!("http://{}/host/", listener.local_addr()?).parse()?;
    let cluster = ClusterConfig::new(host.clone(), root.path(), "peers");
    let backup: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let archive = Arc::new(ThrottledStore::new(
        backup.clone(),
        ThrottleConfig::default(),
    ));
    let orders = Database::new(archive.clone(), "orders".into(), [6; 32]);
    let ledger = Database::new(archive.clone(), "ledger".into(), [6; 32]);
    let config = |token: &str, mounts: Vec<(&str, &Database)>| -> Result<LimebaseConfig> {
        let mut config = LimebaseConfig::new()
            .with_client_token(token)
            .with_cluster(cluster.clone());
        config.set_databases(
            mounts
                .into_iter()
                .map(|(name, db)| DatabaseConfig::primary(name, db.clone())),
        )?;
        Ok(config)
    };

    let service = Limebase::open(config(
        "first",
        vec![("orders", &orders), ("ledger", &ledger)],
    )?)
    .await?;
    // The host installs its router only once.
    let server = tokio::spawn(
        axum::serve(listener, Router::new().nest("/host", service.router())).into_future(),
    );
    let client = Client::new();
    let a = host.join("sql/orders/")?;
    let b = host.join("sql/ledger/")?;
    for url in [&a, &b] {
        wait_for(&client, url, "write_ready", json!(true)).await?;
        let response = query(
            &client,
            url,
            "first",
            "CREATE TABLE entries(n INTEGER)",
            None,
        )
        .await?;
        let revision: u64 = response.headers()["x-limebase-commit-revision"]
            .to_str()?
            .parse()?;
        result(response).await?;
        wait_for(&client, url, "archived_revision", json!(revision)).await?;
    }

    let tx = result(query(&client, &a, "first", "BEGIN", None).await?).await?;
    let baton = tx["baton"].as_str().context("missing transaction baton")?;
    let tx = result(
        query(
            &client,
            &a,
            "first",
            "INSERT INTO entries VALUES (17)",
            Some(baton),
        )
        .await?,
    )
    .await?;
    let baton = tx["baton"].as_str().context("missing open transaction")?;
    // The test can inspect the underlying fixture, but every server-side archive
    // read, listing, or write outlasts the reconfiguration and restart deadlines.
    archive.config_mut(|c| {
        let paused = Duration::from_secs(60);
        c.wait_get_per_call = paused;
        c.wait_list_per_call = paused;
        c.wait_list_with_delimiter_per_call = paused;
        c.wait_put_per_call = paused;
        c.wait_delete_per_call = paused;
    });
    let ledger_tx = service.begin("ledger").await?;
    ledger_tx
        .execute("INSERT INTO entries VALUES (?)", [41])
        .await?;
    let native_revision = ledger_tx.commit().await?.revision;
    let response = query(
        &client,
        &b,
        "first",
        "UPDATE entries SET n=42 WHERE n=41",
        None,
    )
    .await?;
    let revision: u64 = response.headers()["x-limebase-commit-revision"]
        .to_str()?
        .parse()?;
    assert_eq!(revision, native_revision + 1);
    assert_eq!(
        result(response).await?["results"][0]["response"]["result"]["affected_row_count"],
        1
    );
    let confirmation = Path::from(format!("ledger/archive/through/{revision:020}"));
    assert!(matches!(
        backup.head(&confirmation).await,
        Err(limebase::object_store::Error::NotFound { .. })
    ));

    timeout(
        Duration::from_secs(5),
        service.reconfigure(config("second", vec![("orders", &orders)])?),
    )
    .await??;
    assert!(service.begin("ledger").await.is_err());
    assert_eq!(
        query(&client, &a, "first", "COMMIT", Some(baton))
            .await?
            .status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        query(&client, &b, "second", "SELECT 42", None)
            .await?
            .status(),
        StatusCode::NOT_FOUND
    );
    result(query(&client, &a, "second", "COMMIT", Some(baton)).await?).await?;
    let rows = result(query(&client, &a, "second", "SELECT n FROM entries", None).await?).await?;
    assert_eq!(
        rows["results"][0]["response"]["result"]["rows"][0][0]["value"],
        "17"
    );

    let invalid = config("rejected", vec![("orders", &orders), ("overlap", &orders)])?;
    assert!(service.reconfigure(invalid).await.is_err());
    assert_eq!(
        query(&client, &a, "rejected", "SELECT 1", None)
            .await?
            .status(),
        StatusCode::UNAUTHORIZED
    );
    result(query(&client, &a, "second", "SELECT 1", None).await?).await?;

    service.reconfigure(config("second", vec![])?).await?;
    assert_eq!(
        query(&client, &a, "second", "SELECT 1", None)
            .await?
            .status(),
        StatusCode::NOT_FOUND
    );
    let reopened = Database::new(archive.clone(), "ledger".into(), [6; 32]);
    service
        .reconfigure(config("second", vec![("ledger", &reopened)])?)
        .await?;
    wait_for(&client, &b, "write_ready", json!(true)).await?;
    let rows = result(query(&client, &b, "second", "SELECT n FROM entries", None).await?).await?;
    assert_eq!(
        rows["results"][0]["response"]["result"]["rows"][0][0]["value"],
        "42"
    );
    assert!(matches!(
        backup.head(&confirmation).await,
        Err(limebase::object_store::Error::NotFound { .. })
    ));
    archive.config_mut(|c| *c = ThrottleConfig::default());
    server.abort();
    Ok(())
}

#[tokio::test]
async fn changing_peer_mode_requires_unmounting() -> Result<()> {
    let root = tempfile::tempdir()?;
    let archive = Database::new(Arc::new(InMemory::new()), "orders".into(), [6; 32]);
    let config = |cluster, mounted: bool| -> Result<LimebaseConfig> {
        let mut config = LimebaseConfig::new()
            .with_client_token("client")
            .with_cluster(cluster);
        config
            .set_databases(mounted.then(|| DatabaseConfig::primary("orders", archive.clone())))?;
        Ok(config)
    };
    let fixed = ClusterConfig::fixed(root.path(), "peers")?;
    let advertised = ClusterConfig::new(fixed.node_url.clone(), root.path(), "peers");
    let service = Limebase::open(config(advertised, true)?).await?;

    let error = service
        .reconfigure(config(fixed.clone(), true)?)
        .await
        .expect_err("the mounted database still uses the advertised peer mode");
    assert!(error.to_string().contains("unmount the database"));

    service.reconfigure(config(fixed.clone(), false)?).await?;
    service.reconfigure(config(fixed, true)?).await?;
    Ok(())
}
