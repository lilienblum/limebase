//! A host process configured by its parent through stdin. Run via the storage E2E suite.
#![cfg(feature = "s3")]

use std::{sync::Arc, time::Duration};

use anyhow::{Result, ensure};
use limebase::{
    ClusterConfig, Database, DatabaseConfig, Limebase, LimebaseConfig,
    cluster::{DatabaseName, PeerTransport, s3_archive_prefix},
    object_store::{StaticCredentialProvider, aws::AwsCredential, client::HttpClient, path::Path},
};
use reqwest::Url;
use serde::Deserialize;
use serde_json::json;
use tokio::{
    net::TcpListener,
    time::{sleep, timeout},
};

#[derive(Deserialize)]
struct Settings {
    bucket: String,
    region: String,
    endpoint: Option<String>,
    virtual_hosted_style_request: bool,
    access_key: String,
    secret_key: String,
    token: Option<String>,
    prefix: String,
    key: [u8; 32],
}

#[tokio::test]
#[ignore = "requires a scoped bucket configuration on stdin"]
async fn embedded_configuration() -> Result<()> {
    let settings: Settings = serde_json::from_reader(std::io::stdin().lock())?;
    let client = PeerTransport::direct_builder()
        .timeout(Duration::from_secs(30))
        .build()?;
    let store = Arc::new(
        limebase::s3_store_builder(
            &settings.bucket,
            &settings.region,
            settings.endpoint.as_deref(),
            Arc::new(StaticCredentialProvider::new(AwsCredential {
                key_id: settings.access_key,
                secret_key: settings.secret_key,
                token: settings.token,
            })),
            HttpClient::new(client.clone()),
        )
        .with_virtual_hosted_style_request(settings.virtual_hosted_style_request)
        .build()?,
    );
    let prefix = Path::parse(&settings.prefix)?;
    let open_direct = || Database::new(store.clone(), prefix.clone().join("direct"), settings.key);
    let db = open_direct();
    let tx = db.begin().await?;
    tx.execute("CREATE TEMP TABLE scratch AS SELECT 42 AS answer", ())
        .await?;
    tx.execute("CREATE TABLE notes AS SELECT * FROM scratch", ())
        .await?;
    let receipt = tx.commit().await?;
    assert_eq!(
        open_direct().receipt_at(receipt.revision).await?,
        Some(receipt)
    );

    let first = TcpListener::bind("127.0.0.1:0").await?;
    let second = TcpListener::bind("127.0.0.1:0").await?;
    let url = |listener: &TcpListener| -> Result<Url> {
        Ok(format!("http://{}/db/", listener.local_addr()?).parse()?)
    };
    let (a, b) = (url(&first)?, url(&second)?);
    let name: DatabaseName = "cluster".parse()?;
    let archive = name.storage_prefix(&s3_archive_prefix(&prefix));
    let dir = tempfile::tempdir()?;
    for (listener, address) in [(first, &a), (second, &b)] {
        let config = ClusterConfig::new(
            address.clone(),
            dir.path().join(address.port().unwrap().to_string()),
            "embedded-peers",
        );
        let mut config = LimebaseConfig::new()
            .with_client_token("embedded-client")
            .with_cluster(config);
        let db = Database::new(store.clone(), archive.clone(), settings.key);
        config.set_databases([if address == &b {
            DatabaseConfig::replica("cluster", db, a.clone())
        } else {
            DatabaseConfig::primary("cluster", db)
        }])?;
        let service = Limebase::open(config).await?;
        let routes = axum::Router::new().nest("/db", service.router());
        tokio::spawn(axum::serve(listener, routes).into_future());
    }
    timeout(Duration::from_secs(30), async {
        while !client
            .get(a.join("sql/cluster/ready/primary").unwrap())
            .send()
            .await
            .is_ok_and(|response| response.status() == 204)
        {
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await?;
    let sql = b.join("sql/cluster/v1/pipeline")?;
    let request = json!({
        "requests": [{"type":"execute","stmt":{"sql":"CREATE TABLE notes AS SELECT 42 AS answer"}},{"type":"execute","stmt":{"sql":"SELECT answer FROM notes"}},{"type":"close"}]
    });
    let result = client
        .post(sql)
        .bearer_auth("embedded-client")
        .json(&request)
        .send()
        .await?
        .error_for_status()?
        .json::<serde_json::Value>()
        .await?;
    ensure!(
        result["results"][1]["response"]["result"]["rows"][0][0]["value"] == "42",
        "forwarded SQL returned {result}"
    );
    Ok(())
}
