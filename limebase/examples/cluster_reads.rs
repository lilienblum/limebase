//! Compare the same hot, parameterized point read across the encrypted Turso
//! SDK, embedded Limebase, and a real three-voter loopback cluster.
//! cargo run --release -p limebase --no-default-features --features ha --example cluster_reads
#[path = "../tests/support/voters.rs"]
mod voters;

use anyhow::{Context, Result, ensure};
use limebase::{Database, ha::ClusterDatabase};
use reqwest::{Client, Url};
use serde_json::{Value, json};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{runtime::Handle, sync::Barrier, task::JoinSet, time::sleep};
use uuid::Uuid;
use voters::Voters;

const SQL: &str = "SELECT id, rev, value FROM items WHERE id=?1";
const KEYS: usize = 256;
const WARMUP: usize = 128;

#[derive(Clone)]
enum Source {
    Turso(turso::Database, bool),
    Standalone(Arc<Database>),
    Cluster(ClusterDatabase, bool),
    Http(Url, String),
}

fn verify(row: turso::Row, id: i64, value: &str) -> Result<()> {
    ensure!(row.get::<i64>(0)? == id);
    ensure!(row.get::<i64>(1)? == 1000 + id);
    ensure!(row.get::<String>(2)? == value);
    Ok(())
}

// Each client reuses a Turso connection or HTTP connection pool.
async fn open(
    source: Source,
    values: Arc<Vec<String>>,
    trial: usize,
    clients: usize,
    client: usize,
) -> Result<impl AsyncFn(usize) -> Result<()>> {
    let conn = if let Source::Turso(db, _) = &source {
        let conn = db.connect()?;
        conn.execute("PRAGMA temp_store=MEMORY", ()).await?;
        Some(conn)
    } else {
        None
    };
    let http = if let Source::Http(..) = &source {
        Some(Client::builder().no_proxy().http1_only().build()?)
    } else {
        None
    };
    let read = async move |i: usize| -> Result<()> {
        let key = ((i * clients + client) * 127 + trial * 43) % KEYS;
        let id = key as i64;
        let expected = &values[key];
        match &source {
            Source::Turso(_, explicit) => {
                let c = conn.as_ref().unwrap();
                if *explicit {
                    c.prepare_cached("BEGIN").await?.execute(()).await?;
                }
                let mut rows = c.prepare_cached(SQL).await?.query((id,)).await?;
                verify(rows.next().await?.context("missing row")?, id, expected)?;
                ensure!(rows.next().await?.is_none());
                drop(rows);
                if *explicit {
                    c.prepare_cached("ROLLBACK").await?.execute(()).await?;
                }
            }
            Source::Standalone(db) => {
                let mut rows = db.query(SQL, (id,)).await?;
                verify(rows.next().await?.context("missing row")?, id, expected)?;
                ensure!(rows.next().await?.is_none());
            }
            Source::Cluster(db, quorum) => {
                let mut rows = if *quorum {
                    db.query(SQL, (id,)).await?
                } else {
                    db.query_local(SQL, (id,)).await?
                };
                verify(rows.next().await?.context("missing row")?, id, expected)?;
                ensure!(rows.next().await?.is_none());
            }
            Source::Http(url, token) => {
                let body = json!({"requests":[
                    {"type":"execute","stmt":{"sql":SQL,"want_rows":true,
                        "args":[{"type":"integer","value":id.to_string()}]}},
                    {"type":"close"}
                ]});
                let response: Value = http
                    .as_ref()
                    .unwrap()
                    .post(url.clone())
                    .bearer_auth(token)
                    .json(&body)
                    .send()
                    .await?
                    .error_for_status()?
                    .json()
                    .await?;
                let rows = &response["results"][0]["response"]["result"]["rows"];
                ensure!(rows.as_array().is_some_and(|a| a.len() == 1), "{response}");
                ensure!(rows[0][0]["value"] == id.to_string());
                ensure!(rows[0][1]["value"] == (1000 + id).to_string());
                ensure!(rows[0][2]["value"] == expected.as_str());
            }
        }
        Ok(())
    };
    for i in 0..WARMUP {
        read(i).await?;
    }
    anyhow::Ok(read)
}

async fn measure(
    name: &'static str,
    source: Source,
    trial: usize,
    clients: usize,
    count: usize,
    values: Arc<Vec<String>>,
) -> Result<()> {
    let start = Arc::new(Barrier::new(clients));
    let mut workers = JoinSet::new();
    for client in 0..clients {
        let (start, source, values) = (start.clone(), source.clone(), values.clone());
        // A hot SDK lookup can complete without yielding. Give every client
        // an independent thread and keep server and Raft tasks on Tokio.
        workers.spawn_blocking(move || {
            Handle::current().block_on(async move {
                let setup = open(source, values, trial, clients, client).await;
                let mut samples = Vec::with_capacity(count / clients);
                // All workers reach this point even if setup returned an error.
                start.wait().await;
                let read = setup?;
                let begin = Instant::now();
                for i in 0..count / clients {
                    let t = Instant::now();
                    read(i).await?;
                    samples.push(t.elapsed().as_nanos() as u64);
                }
                anyhow::Ok((begin, Instant::now(), samples))
            })
        });
    }
    let mut samples = Vec::with_capacity(count);
    let mut first = None::<Instant>;
    let mut last = Instant::now();
    while let Some(worker) = workers.join_next().await {
        let (begin, end, times) = worker??;
        first = Some(first.map_or(begin, |t| t.min(begin)));
        last = last.max(end);
        samples.extend(times);
    }
    samples.sort_unstable();
    ensure!(samples.len() == count);
    let seconds = (last - first.unwrap()).as_secs_f64();
    let pct = |p: usize| samples[(p * count).div_ceil(100) - 1] as f64 / 1000.;
    println!(
        "{}",
        json!({
            "path":name,"trial":trial,"clients":clients,"count":count,
            "seconds":seconds,"reads_per_sec":count as f64/seconds,
            "p50_us":pct(50),"p95_us":pct(95),"p99_us":pct(99)
        })
    );
    Ok(())
}

#[tokio::main(worker_threads = 4)]
async fn main() -> Result<()> {
    let root = tempfile::tempdir()?;
    let voters = Voters::start(root.path(), Uuid::new_v4()).await?;
    let leader = voters.nodes[0].database("bench")?;
    let follower = voters.nodes[1].database("bench")?;
    let url = voters.peers[1].join("/sql/bench-replica/v3/pipeline")?;
    let standalone = Database::open(root.path().join("standalone"), voters.key).await?;
    let path = root.path().join("raw.db");
    let raw = turso::local::open_for_replication(
        turso::Builder::new_local(path.to_str().context("invalid path")?)
            .experimental_encryption(true)
            .with_encryption(turso::EncryptionOpts {
                cipher: "aes256gcm".into(),
                hexkey: hex::encode(voters.key),
            }),
    )
    .await?;
    let values = Arc::new((0..KEYS).map(|id| format!("{id:0128}")).collect::<Vec<_>>());
    let tuples = values
        .iter()
        .enumerate()
        .map(|(id, value)| format!("({id},{},'{value}')", 1000 + id))
        .collect::<Vec<_>>()
        .join(",");
    let conn = raw.connect()?;
    for sql in [
        "CREATE TABLE items(id INTEGER PRIMARY KEY, rev INTEGER, value TEXT)",
        &format!("INSERT INTO items VALUES {tuples}"),
    ] {
        conn.execute(sql, ()).await?;
        standalone.execute(sql, ()).await?;
        let receipt = leader.execute(sql, ()).await?;
        if sql.starts_with("INSERT") {
            tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    if let Ok(rows) = follower
                        .query_local_at_least(receipt.revision, SQL, (0,))
                        .await
                    {
                        ensure!(rows.receipt() == Some(receipt));
                        break anyhow::Ok(());
                    }
                    sleep(Duration::from_millis(20)).await;
                }
            })
            .await??;
        }
    }
    drop(conn);
    let mut cases = [
        ("turso", Source::Turso(raw.clone(), false)),
        ("turso_tx", Source::Turso(raw, true)),
        ("standalone", Source::Standalone(Arc::new(standalone))),
        ("native_follower", Source::Cluster(follower, false)),
        ("http_follower", Source::Http(url, voters.token.clone())),
        ("native_leader", Source::Cluster(leader.clone(), false)),
        ("native_quorum", Source::Cluster(leader, true)),
    ];
    for (clients, count) in [(1, 4096), (4, 12288), (16, 24576)] {
        for trial in 1..=cases.len() {
            for (name, source) in &cases {
                ensure!(voters.nodes[0].status()?.is_leader);
                measure(name, source.clone(), trial, clients, count, values.clone())
                    .await
                    .with_context(|| *name)?;
            }
            cases.rotate_left(1);
        }
    }
    Ok(())
}
