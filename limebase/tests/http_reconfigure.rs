#![cfg(all(feature = "http", not(target_arch = "wasm32")))]

use std::time::Duration;

use anyhow::{Context, Result, ensure};
use axum::Router;
use limebase::{Database, DatabaseConfig, Limebase, LimebaseConfig};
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

#[tokio::test]
async fn one_mounted_router_rotates_tokens_preserves_transactions_and_reopens_local_data()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let host: Url = format!("http://{}/host/", listener.local_addr()?).parse()?;
    let mut key = [0; 32];
    getrandom::fill(&mut key)?;
    let orders = Database::open(root.path().join("orders"), key).await?;
    let ledger = Database::open(root.path().join("ledger"), key).await?;
    let config = |token: &str, mounts: Vec<(&str, &Database)>| -> Result<LimebaseConfig> {
        let mut config = LimebaseConfig::new().with_client_token(token);
        config.set_databases(
            mounts
                .into_iter()
                .map(|(name, db)| DatabaseConfig::new(name, db.clone())),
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
        let response = query(
            &client,
            url,
            "first",
            "CREATE TABLE entries(n INTEGER)",
            None,
        )
        .await?;
        result(response).await?;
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
    drop(ledger);
    let reopened = Database::open(root.path().join("ledger"), key).await?;
    service
        .reconfigure(config("second", vec![("ledger", &reopened)])?)
        .await?;

    let rows = result(query(&client, &b, "second", "SELECT n FROM entries", None).await?).await?;
    assert_eq!(
        rows["results"][0]["response"]["result"]["rows"][0][0]["value"],
        "42"
    );
    server.abort();
    Ok(())
}
