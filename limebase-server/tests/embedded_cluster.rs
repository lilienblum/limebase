//! Public embedding API, with opposite roles on the same two mounted servers.
use std::{net::TcpListener, path::Path, sync::Arc, thread, time::Duration};

use anyhow::{Context, Result, ensure};
use limebase::{
    ClusterConfig, Database, DatabaseConfig, Limebase, LimebaseConfig, cluster::DatabaseName,
};
use object_store::{
    memory::InMemory,
    throttle::{ThrottleConfig, ThrottledStore},
};
use reqwest::{Client, StatusCode, Url};
use serde_json::{Value, json};
use tokio::{sync::oneshot, time::timeout};

struct Host {
    url: Url,
    socket: TcpListener,
}

impl Host {
    fn reserve(mount: &str) -> Result<Self> {
        let socket = TcpListener::bind("127.0.0.1:0")?;
        socket.set_nonblocking(true)?;
        let url = Url::parse(&format!("http://{}{mount}/", socket.local_addr()?))?;
        Ok(Self { url, socket })
    }

    async fn start(self, databases: Vec<DatabaseConfig>, disk: &Path) -> Result<Server> {
        let mut config = LimebaseConfig::new()
            .with_client_token("clients")
            .with_cluster(ClusterConfig::new(self.url.clone(), disk, "peers"));
        config.set_databases(databases)?;
        let (stop, stopped) = oneshot::channel();
        let (ready, started) = oneshot::channel();
        let mount = self.url.path().trim_end_matches('/').to_owned();
        let runtime = thread::spawn(move || -> Result<()> {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()?
                .block_on(async move {
                    let service = Limebase::open(config).await?;
                    let router = axum::Router::new().nest(&mount, service.router());
                    let listener = tokio::net::TcpListener::from_std(self.socket)?;
                    let _ = ready.send(());
                    tokio::select! {
                        result = axum::serve(listener, router).into_future() => result?,
                        _ = stopped => (),
                    }
                    Ok(())
                })
        });
        if started.await.is_err() {
            return Err(runtime.join().unwrap().unwrap_err());
        }
        Ok(Server { stop, runtime })
    }
}

// Dropping the runtime closes accepted keep-alive and replication connections
// as well as the listener. A surviving peer cannot use an old connection.
struct Server {
    stop: oneshot::Sender<()>,
    runtime: thread::JoinHandle<Result<()>>,
}

impl Server {
    fn stop(self) -> Result<()> {
        let _ = self.stop.send(());
        self.runtime.join().expect("HTTP host thread panicked")
    }
}

fn database() -> Database {
    // Intentionally identical prefixes/keys in different stores.
    Database::new(Arc::new(InMemory::new()), "tenant".into(), [32; 32])
}

fn mount(base: &Url, name: &str) -> Url {
    name.parse::<DatabaseName>()
        .unwrap()
        .member_url(base)
        .unwrap()
}

async fn request(
    client: &Client,
    db: &Url,
    replica: bool,
    stmt: &str,
    baton: Option<&str>,
) -> Result<reqwest::Response> {
    let path = if replica {
        "replica/v1/pipeline"
    } else {
        "v1/pipeline"
    };
    Ok(client
        .post(db.join(path)?)
        .bearer_auth("clients")
        .json(&json!({"baton":baton,"requests":[{"type":"execute","stmt":{"sql":stmt}}]}))
        .send()
        .await?)
}

async fn sql(
    client: &Client,
    db: &Url,
    replica: bool,
    statement: &str,
    baton: Option<&str>,
) -> Result<Value> {
    let body = request(client, db, replica, statement, baton)
        .await?
        .error_for_status()?
        .json::<Value>()
        .await?;
    ensure!(body["results"][0]["type"] == "ok", "{statement}: {body}");
    Ok(body)
}

fn number(body: &Value) -> Result<i64> {
    Ok(
        body["results"][0]["response"]["result"]["rows"][0][0]["value"]
            .as_str()
            .context("missing integer result")?
            .parse()?,
    )
}

fn baton(body: &Value) -> Result<&str> {
    body["baton"].as_str().context("missing transaction baton")
}

async fn wait_ready(client: &Client, db: &Url) -> Result<()> {
    timeout(Duration::from_secs(20), async {
        while client.get(db.join("ready/primary")?).send().await?.status() != 204 {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        anyhow::Ok(())
    })
    .await?
}

async fn wait_applied(client: &Client, db: &Url, revision: u64) -> Result<()> {
    timeout(Duration::from_secs(20), async {
        loop {
            let status = client
                .get(db.join("cluster/v1/status")?)
                .bearer_auth("peers")
                .send()
                .await?
                .error_for_status()?
                .json::<Value>()
                .await?;
            if status["applied_revision"]
                .as_u64()
                .is_some_and(|n| n >= revision)
            {
                return anyhow::Ok(());
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn opposite_named_writers_proxy_transactions_and_keep_independent_failure_domains()
-> Result<()> {
    let temp = tempfile::tempdir()?;
    let a = Host::reserve("/edge/west")?;
    let b = Host::reserve("/east")?;
    let c = Host::reserve("/unlisted")?;
    let (west, east, guest) = (a.url.clone(), b.url.clone(), c.url.clone());
    let (orders, users) = (database(), database());
    let a = a
        .start(
            vec![
                DatabaseConfig::primary("orders", orders.clone()).with_peers([east.clone()]),
                DatabaseConfig::replica("users", users.clone(), east.clone())
                    .with_peers([east.clone(), guest.clone()]),
            ],
            &temp.path().join("west"),
        )
        .await?;
    let b = b
        .start(
            vec![
                DatabaseConfig::replica("orders", orders.clone(), west.clone())
                    .with_peers([west.clone()]),
                DatabaseConfig::primary("users", users.clone())
                    .with_peers([west.clone(), guest.clone()]),
            ],
            &temp.path().join("east"),
        )
        .await?;
    let c = c
        .start(
            vec![
                DatabaseConfig::replica("orders", orders, west.clone()).with_peers([west.clone()]),
                DatabaseConfig::replica("users", users, east.clone())
                    .with_peers([east.clone(), west.clone()]),
            ],
            &temp.path().join("guest"),
        )
        .await?;
    let client = Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(5))
        .build()?;
    let (ao, au, bo, bu, co, cu) = (
        mount(&west, "orders"),
        mount(&west, "users"),
        mount(&east, "orders"),
        mount(&east, "users"),
        mount(&guest, "orders"),
        mount(&guest, "users"),
    );
    wait_ready(&client, &bo).await?;
    wait_ready(&client, &au).await?;
    sql(&client, &bo, false, "CREATE TABLE ledger(id INTEGER)", None).await?;
    sql(&client, &au, false, "CREATE TABLE users(id INTEGER)", None).await?;
    let txn = sql(&client, &bo, false, "BEGIN IMMEDIATE", None).await?;
    let insert = sql(
        &client,
        &ao,
        false,
        "INSERT INTO ledger VALUES (7)",
        Some(baton(&txn)?),
    )
    .await?;
    let commit = request(&client, &bo, false, "COMMIT", Some(baton(&insert)?))
        .await?
        .error_for_status()?;
    let rev = commit.headers()["x-limebase-commit-revision"]
        .to_str()?
        .parse()?;
    assert_eq!(commit.json::<Value>().await?["results"][0]["type"], "ok");
    let added = request(&client, &au, false, "INSERT INTO users VALUES (41)", None)
        .await?
        .error_for_status()?;
    let user_revision = added.headers()["x-limebase-commit-revision"]
        .to_str()?
        .parse()?;
    assert_eq!(added.json::<Value>().await?["results"][0]["type"], "ok");
    wait_applied(&client, &cu, user_revision).await?;
    wait_applied(&client, &bo, rev).await?;
    wait_applied(&client, &co, rev).await?;

    // A fresh Turso Sync client posts an empty protobuf message. Connecting
    // through either node must bootstrap the same named writer and revision.
    let bootstrap = |base: &Url| {
        client
            .post(base.join("pull-updates").unwrap())
            .bearer_auth("clients")
            .header("content-type", "application/protobuf")
            .send()
    };
    let direct = bootstrap(&ao).await?.error_for_status()?;
    let proxied = bootstrap(&bo).await?.error_for_status()?;
    assert_eq!(proxied.headers()["content-type"], "application/protobuf");
    let expected = direct.bytes().await?;
    assert!(expected.windows(6).any(|w| w == b"ledger"));
    assert_eq!(proxied.bytes().await?, expected);
    assert_ne!(
        bootstrap(&bu).await?.error_for_status()?.bytes().await?,
        expected
    );
    assert_eq!(
        client.post(bo.join("pull-updates")?).send().await?.status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        client
            .post(bo.join("replica/pull-updates")?)
            .bearer_auth("clients")
            .send()
            .await?
            .status(),
        StatusCode::NOT_FOUND
    );

    // A signed replica baton can be continued through another *listed* peer.
    let begin = sql(&client, &bo, true, "BEGIN", None).await?;
    let read = sql(
        &client,
        &ao,
        true,
        "SELECT id FROM ledger",
        Some(baton(&begin)?),
    )
    .await?;
    assert_eq!(number(&read)?, 7);
    assert_eq!(
        request(&client, &au, true, "SELECT 1", Some(baton(&read)?))
            .await?
            .status(),
        400
    );
    sql(&client, &bo, true, "ROLLBACK", Some(baton(&read)?)).await?;
    // The third replica is genuine and has the same database/token. Its
    // issued baton still cannot direct the west server to an unlisted host.
    let outside = sql(&client, &co, true, "BEGIN", None).await?;
    assert_eq!(
        request(&client, &ao, true, "SELECT 1", Some(baton(&outside)?))
            .await?
            .status(),
        400
    );
    sql(&client, &co, true, "ROLLBACK", Some(baton(&outside)?)).await?;
    // The same guest is explicitly allowed to own sessions for users on west.
    let guest_users = sql(&client, &cu, true, "BEGIN", None).await?;
    let continued = sql(
        &client,
        &au,
        true,
        "SELECT id FROM users",
        Some(baton(&guest_users)?),
    )
    .await?;
    assert_eq!(number(&continued)?, 41);
    sql(&client, &cu, true, "ROLLBACK", Some(baton(&continued)?)).await?;
    assert_eq!(client.get(east.join("ready")?).send().await?.status(), 204);
    assert_eq!(
        client
            .post(east.join("v1/pipeline")?)
            .send()
            .await?
            .status(),
        404
    );

    a.stop()?;
    let status = request(&client, &bo, false, "INSERT INTO ledger VALUES (8)", None)
        .await?
        .status();
    assert!(matches!(
        status,
        StatusCode::BAD_GATEWAY | StatusCode::SERVICE_UNAVAILABLE
    ));
    assert_eq!(
        number(&sql(&client, &bo, true, "SELECT sum(id) FROM ledger", None).await?)?,
        7
    );
    sql(&client, &bu, false, "INSERT INTO users VALUES (1)", None).await?;
    assert_eq!(
        number(&sql(&client, &bu, false, "SELECT sum(id) FROM users", None).await?)?,
        42
    );
    b.stop()?;
    c.stop()?;
    Ok(())
}

#[tokio::test]
async fn warm_database_stays_available_while_another_database_is_starting() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let node = Host::reserve("/mounted")?;
    let base = node.url.clone();
    let slow = ThrottledStore::new(
        InMemory::new(),
        ThrottleConfig {
            wait_get_per_call: Duration::from_secs(60),
            ..Default::default()
        },
    );
    let slow = Database::new(Arc::new(slow), "reports".into(), [4; 32]);
    let node = node
        .start(
            vec![
                DatabaseConfig::primary("orders", database()),
                DatabaseConfig::primary("reports", slow),
            ],
            dir.path(),
        )
        .await?;
    let client = Client::new();
    wait_ready(&client, &mount(&base, "orders")).await?;
    assert_eq!(
        client
            .get(mount(&base, "reports").join("ready/primary")?)
            .send()
            .await?
            .status(),
        503
    );
    assert_eq!(client.get(base.join("ready")?).send().await?.status(), 204);
    node.stop()
}

#[tokio::test]
async fn named_roles_reject_overlapping_storage_and_invalid_peer_lists() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let repeated = database();
    let mut config = LimebaseConfig::new().with_client_token("clients");
    config.set_databases([
        DatabaseConfig::primary("a", repeated.clone()),
        DatabaseConfig::primary("b", repeated),
    ])?;
    config.cluster = Some(ClusterConfig::single_node(temp.path().join("overlap"))?);
    assert!(matches!(Limebase::open(config).await, Err(e) if e.to_string().contains("overlap")));
    let node = Url::parse("http://a.test/root/")?;
    let peer = Url::parse("http://b.test/srv/")?;
    for (peers, expected) in [
        (vec![node.clone()], "only other servers"),
        (
            vec![peer.clone(), Url::parse("http://b.test/srv")?],
            "duplicate",
        ),
        (vec![Url::parse("http://c.test/")?], "writer must be in"),
    ] {
        let mut config = LimebaseConfig::new().with_client_token("clients");
        config.set_databases([
            DatabaseConfig::replica("data", database(), peer.clone()).with_peers(peers)
        ])?;
        config.cluster = Some(ClusterConfig::new(node.clone(), temp.path(), "peers"));
        assert!(matches!(Limebase::open(config).await, Err(e) if e.to_string().contains(expected)));
    }
    let mut global = LimebaseConfig::new().with_client_token("clients");
    global.set_databases([DatabaseConfig::primary("data", database())])?;
    global.cluster = Some(ClusterConfig::new(node, temp.path(), "peers").with_peers([peer]));
    assert!(matches!(Limebase::open(global).await,Err(e) if e.to_string().contains("peer")));
    Ok(())
}
