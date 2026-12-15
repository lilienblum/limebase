//! Read-only point lookups against one immutable receipt per backend.
//! Reopen keeps the OS cache warm. GET delay is simulated on an in-memory origin.
#[path = "replica_reads/store.rs"]
mod store;

use anyhow::{Context, Result, ensure};
use limebase::{ArchiveSnapshot, Database, ReadReplica, Receipt, Transaction};
use object_store::{local::LocalFileSystem, memory::InMemory};
use serde_json::json;
use std::{
    path::Path,
    sync::{Arc, atomic::Ordering::Relaxed},
    time::{Duration, Instant},
};
use store::{Counts, Probe};
use tokio::{sync::Barrier, task::JoinSet};
use uuid::Uuid;

const ROWS: usize = 32_768;
const CLIENTS: usize = 8;
const LOOKUPS: usize = 256;
const SQL: &str = "SELECT id, cents, payload FROM orders WHERE id=?";

struct Fixture {
    data: Arc<InMemory>,
    key: [u8; 32],
    receipt: Receipt,
}

async fn seed(native: bool) -> Result<Fixture> {
    let key = [Uuid::new_v4().into_bytes(), Uuid::new_v4().into_bytes()]
        .as_flattened()
        .try_into()?;
    let data = Arc::new(InMemory::new());
    let archive = Database::new(data.clone(), "shop".into(), key);
    let directory = tempfile::tempdir()?;
    let writer = if native {
        Database::open(directory.path(), key).await?
    } else {
        archive.clone().with_paged_checkpoints()
    };
    let tx = writer.begin().await?;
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
    let receipt = tx.commit().await?;
    if native {
        ensure!(writer.backup(&archive).await? == Some(receipt));
    }
    Ok(Fixture { data, key, receipt })
}

#[derive(Clone, Copy, Debug)]
enum Mode {
    Bypass,
    Sparse,
    Cold,
    Disk,
    Installed,
}

enum Reader {
    Paged(Box<Transaction>),
    Native(ArchiveSnapshot),
}

impl Reader {
    async fn check(&self, id: i64) -> Result<()> {
        let row = match self {
            Self::Paged(tx) => {
                let mut rows = tx.query(SQL, (id,)).await?;
                let row = rows.next().await?.context("missing paged row")?;
                ensure!(rows.next().await?.is_none());
                row
            }
            Self::Native(snapshot) => {
                let mut rows = snapshot.query(SQL, (id,)).await?;
                let row = rows.next().await?.context("missing native row")?;
                ensure!(rows.next().await?.is_none());
                row
            }
        };
        ensure!(row.get::<i64>(0)? == id);
        ensure!(row.get::<i64>(1)? == 100 + id * 17 % 20000);
        ensure!(row.get::<Vec<u8>>(2)? == [0; 1024]);
        Ok(())
    }
}

impl Fixture {
    async fn run(
        &self,
        path: &Path,
        mode: Mode,
        delay: Duration,
        pair: usize,
        reopen: bool,
    ) -> Result<()> {
        let origin = Arc::new(Counts::default());
        let disk = Arc::new(Counts::default());
        let start = Instant::now();
        let archive = Database::new(
            Arc::new(Probe {
                store: self.data.clone(),
                delay,
                bypass: false,
                native_cache: if matches!(mode, Mode::Disk) {
                    let cache = path.join("ranges");
                    std::fs::create_dir_all(&cache)?;
                    Some(LocalFileSystem::new_with_prefix(cache)?)
                } else {
                    None
                },
                counts: origin.clone(),
            }),
            "shop".into(),
            self.key,
        );
        let mut readers = Vec::new();
        match mode {
            Mode::Bypass | Mode::Sparse => {
                let local = ReadReplica::on_demand_handle(
                    &archive,
                    Arc::new(Probe {
                        store: Arc::new(LocalFileSystem::new_with_prefix(path)?),
                        delay: Duration::ZERO,
                        native_cache: None,
                        bypass: matches!(mode, Mode::Bypass),
                        counts: disk.clone(),
                    }),
                );
                let mut replica = ReadReplica::resume_for(&archive, local.clone()).await?;
                ensure!(replica.seed_from(&archive).await? == Some(self.receipt));
                for _ in 0..CLIENTS {
                    readers.push(Reader::Paged(Box::new(local.begin().await?)));
                }
            }
            Mode::Cold | Mode::Disk | Mode::Installed => {
                let replica = archive.open_archive_replica(path.join("reader")).await?;
                if matches!(mode, Mode::Installed) && !reopen {
                    ensure!(replica.refresh().await? == Some(self.receipt));
                }
                for _ in 0..CLIENTS {
                    let snapshot = replica.snapshot().await?.context("empty archive")?;
                    ensure!(snapshot.receipt() == Some(self.receipt));
                    readers.push(Reader::Native(snapshot));
                }
            }
        }
        let offset = pair * 997 % ROWS;
        readers[0].check(offset as i64).await?;
        let startup = start.elapsed();
        let before = origin.gets.load(Relaxed);
        let mut workers = JoinSet::new();
        let ready = Arc::new(Barrier::new(CLIENTS + 1));
        for (client, reader) in readers.into_iter().enumerate() {
            let ready = ready.clone();
            workers.spawn(async move {
                ready.wait().await;
                let mut samples = Vec::new();
                for i in (client..LOOKUPS).step_by(CLIENTS) {
                    // Same dispersed working set on each handle reopen and both arms.
                    let id = (offset + (i + 1) * 127) % ROWS;
                    let start = Instant::now();
                    reader.check(id as i64).await?;
                    samples.push(start.elapsed().as_nanos());
                }
                anyhow::Ok((samples, reader))
            });
        }
        let timed = Instant::now();
        ready.wait().await;
        let mut samples = Vec::new();
        // Keep transaction teardown out of the timed interval.
        let mut held = Vec::new();
        while let Some(result) = workers.join_next().await {
            let (latencies, reader) = result??;
            samples.extend(latencies);
            held.push(reader);
        }
        let seconds = timed.elapsed().as_secs_f64();
        let gets = origin.gets.load(Relaxed);
        let hits = disk.hits.load(Relaxed) + origin.hits.load(Relaxed);
        let puts = disk.puts.load(Relaxed) + origin.puts.load(Relaxed);
        ensure!(samples.len() == LOOKUPS);
        match mode {
            Mode::Bypass => ensure!(hits == 0 && puts > 0),
            Mode::Sparse | Mode::Disk if reopen => ensure!(hits > 0),
            Mode::Sparse | Mode::Disk => ensure!(puts > 0),
            Mode::Cold => ensure!(gets > before),
            Mode::Installed => ensure!(gets == before && (!reopen || gets == 0)),
        }
        println!(
            "{}",
            json!({
                "mode": format!("{mode:?}"), "pair": pair, "delay_ms": delay.as_millis(),
                "reopen": reopen, "receipt": self.receipt, "clients": CLIENTS, "startup_ns": startup.as_nanos(),
                "seconds": seconds, "samples_ns": samples, "gets": gets, "timed_gets": gets-before,
                "get_bytes": origin.bytes.load(Relaxed), "range_hits": hits, "range_put_attempts": puts,
            })
        );
        Ok(())
    }
}

#[tokio::main(worker_threads = 4)]
async fn main() -> Result<()> {
    let pairs: usize = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "8".into())
        .parse()?;
    ensure!((1..=32).contains(&pairs));
    for modes in [
        &[Mode::Bypass, Mode::Sparse][..],
        &[Mode::Cold, Mode::Disk, Mode::Installed][..],
    ] {
        let fixture = seed(matches!(modes[0], Mode::Cold)).await?;
        for delay in [Duration::ZERO, Duration::from_millis(10)] {
            for pair in 1..=pairs {
                let mut order = modes.to_vec();
                if pair % 2 == 0 {
                    order.swap(0, 1);
                }
                for mode in order {
                    let dir = tempfile::tempdir()?;
                    for reopen in [false, true] {
                        fixture.run(dir.path(), mode, delay, pair, reopen).await?;
                    }
                }
            }
        }
    }
    Ok(())
}
