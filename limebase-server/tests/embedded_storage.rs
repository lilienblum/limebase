//! A host process configured by its parent through stdin. Run via the storage E2E suite.
#![cfg(feature = "s3")]

use std::{sync::Arc, time::Duration};

use anyhow::{Result, ensure};
use limebase::{
    Database,
    cluster::{DatabaseName, s3_archive_prefix},
    ha::{Config, ReplicaConfig},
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
    let client = reqwest::Client::builder()
        .no_proxy()
        // Use the host's own trust store even when SSL_CERT_FILE is invalid.
        .tls_certs_only(
            webpki_root_certs::TLS_SERVER_ROOT_CERTS
                .iter()
                .map(|der| reqwest::Certificate::from_der(der).expect("built-in CA")),
        )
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
        Ok(format!("http://{}/", listener.local_addr()?).parse()?)
    };
    let (a, b) = (url(&first)?, url(&second)?);
    let name: DatabaseName = "cluster".parse()?;
    let directory = tempfile::tempdir()?;
    let cluster_id = "2703c5fd-3c7f-4272-a968-c44337505e4a".parse()?;
    let peers = vec![a.clone()];
    let token = String::from("embedded-client");
    let writer = Config {
        cluster_id,
        address: a.clone(),
        preferred: a.clone(),
        peers: peers.clone(),
        directory: directory.path().join("one"),
        key: settings.key,
        peer_secret: None,
        client_token: token.clone(),
        archive: Some(Database::new(
            store,
            s3_archive_prefix(&prefix),
            settings.key,
        )),
        interval: None,
        prune: false,
        limits: Default::default(),
        databases: vec![name.clone()],
    }
    .router()?;
    let reader = ReplicaConfig {
        cluster_id,
        peers,
        directory: directory.path().join("reader"),
        key: settings.key,
        client_token: token.clone(),
        limits: Default::default(),
        databases: vec![name],
    }
    .router()?;
    tokio::spawn(axum::serve(first, writer).into_future());
    tokio::spawn(axum::serve(second, reader).into_future());
    timeout(Duration::from_secs(30), async {
        loop {
            let status = client
                .get(b.join("cluster/v1/raft/status")?)
                .bearer_auth(&token)
                .send()
                .await?
                .error_for_status()?
                .json::<serde_json::Value>()
                .await?;
            if status["leader"] == a.as_str() {
                break;
            }
            sleep(Duration::from_millis(25)).await;
        }
        Ok::<_, anyhow::Error>(())
    })
    .await??;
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
    client
        .post(b.join("sql/cluster/cluster/v1/backup")?)
        .bearer_auth(&token)
        .send()
        .await?
        .error_for_status()?;
    Ok(())
}
