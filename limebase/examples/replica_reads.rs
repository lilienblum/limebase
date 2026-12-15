//! Exercise the real sparse range cache before and after reopening the same
//! directory. The origin is in memory. Delay is simulated per object read.
use anyhow::{Context, Result, ensure};
use futures_util::TryStreamExt;
use limebase::{Database, ReadReplica, Receipt};
use object_store::{
    ObjectStore,
    local::LocalFileSystem,
    memory::InMemory,
    throttle::{ThrottleConfig, ThrottledStore},
};
use serde_json::json;
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::task::JoinSet;
use uuid::Uuid;

const ROWS: usize = 32_768;
const CLIENTS: usize = 8;
const LOOKUPS: usize = 256;

async fn seed(archive: &Database) -> Result<Receipt> {
    let tx = archive.begin().await?;
    tx.execute(
        "CREATE TABLE orders(id INTEGER PRIMARY KEY, cents INTEGER, payload BLOB)",
        (),
    )
    .await?;
    tx.execute("INSERT INTO orders VALUES (0,100,zeroblob(1024))", ())
        .await?;
    let mut count = 1;
    while count < ROWS {
        let sql = format!(
            "INSERT INTO orders SELECT id+{count},100+((id+{count})*17)%20000,payload FROM orders"
        );
        ensure!(tx.execute(&sql, ()).await? == count as u64);
        count *= 2;
    }
    Ok(tx.commit().await?)
}

async fn measure(
    archive: &Database,
    receipt: Receipt,
    disk: Arc<LocalFileSystem>,
    trial: usize,
    phase: &str,
) -> Result<()> {
    let local = ReadReplica::on_demand_handle(archive, disk);
    let mut replica = ReadReplica::resume_for(archive, local.clone()).await?;
    ensure!(replica.seed_from(archive).await? == Some(receipt));
    let mut readers = Vec::new();
    for _ in 0..CLIENTS {
        readers.push(local.begin().await?);
    }
    let mut workers = JoinSet::new();
    let start = Instant::now();
    for (client, reader) in readers.into_iter().enumerate() {
        workers.spawn(async move {
            let mut samples = Vec::new();
            for i in (client..LOOKUPS).step_by(CLIENTS) {
                // Change the working set between trials, repeat it on reopen.
                let id = ((trial * 997 + i * 127) % ROWS) as i64;
                let begin = Instant::now();
                let mut rows = reader
                    .query("SELECT id, cents, payload FROM orders WHERE id=?", (id,))
                    .await?;
                let row = rows.next().await?.context("missing order")?;
                ensure!(row.get::<i64>(0)? == id);
                ensure!(row.get::<i64>(1)? == 100 + id * 17 % 20000);
                ensure!(row.get::<Vec<u8>>(2)? == [0; 1024]);
                ensure!(rows.next().await?.is_none());
                samples.push(begin.elapsed().as_secs_f64() * 1000.0);
            }
            anyhow::Ok(samples)
        });
    }
    let mut samples = Vec::new();
    while let Some(result) = workers.join_next().await {
        samples.extend(result??);
    }
    let seconds = start.elapsed().as_secs_f64();
    ensure!(samples.len() == LOOKUPS);
    samples.sort_unstable_by(f64::total_cmp);
    println!(
        "{}",
        json!({
            "phase": phase, "trial": trial, "clients": CLIENTS, "count": LOOKUPS,
            "seconds": seconds, "p95_ms": samples[(95 * LOOKUPS).div_ceil(100) - 1],
        })
    );
    Ok(())
}

#[tokio::main(worker_threads = 4)]
async fn main() -> Result<()> {
    let trials: usize = std::env::args()
        .nth(1)
        .context("pass the trial count")?
        .parse()?;
    let origin = Arc::new(ThrottledStore::new(
        InMemory::new(),
        ThrottleConfig::default(),
    ));
    let key = [Uuid::new_v4().into_bytes(), Uuid::new_v4().into_bytes()]
        .as_flattened()
        .try_into()?;
    let archive = Database::new(origin.clone(), "shop".into(), key).with_paged_checkpoints();
    let receipt = seed(&archive).await?;
    for delay in [0, 10] {
        origin.config_mut(|cfg| cfg.wait_get_per_call = Duration::from_millis(delay));
        for trial in 1..=trials {
            let dir = tempfile::tempdir()?;
            let disk = Arc::new(LocalFileSystem::new_with_prefix(dir.path())?);
            measure(
                &archive,
                receipt,
                disk.clone(),
                trial,
                &format!("sparse_cold_{delay}ms"),
            )
            .await?;
            let prefix = "shop/replica-ranges-v1".into();
            ensure!(
                disk.list(Some(&prefix)).try_next().await?.is_some(),
                "no sparse ranges cached"
            );
            measure(
                &archive,
                receipt,
                disk,
                trial,
                &format!("sparse_reopen_{delay}ms"),
            )
            .await?;
        }
    }
    Ok(())
}
