//! Backend for the matched write-path benchmark, driven by e2e/bench/write-paths.ts.
#[path = "write_paths/archive.rs"]
mod archive;
#[path = "write_paths/reads.rs"]
mod reads;

use anyhow::{Context, Result, bail, ensure};
use limebase::{Database, DatabaseConfig, Limebase, LimebaseConfig};
use std::{
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::{sync::Barrier, task::JoinSet};
use turso::{Builder, Connection, EncryptionOpts};

const WRITERS: usize = 8;
const BATCH: usize = 16;
const SEEDED: usize = 1_024 * BATCH;
const WARMUP: usize = 512;
const TIMED: usize = 4_096;
const VERIFY: &str = "SELECT count(*), min(id), max(id), count(CASE WHEN customer != id % 1024 OR cents != 100 + id * 17 % 20000 THEN 1 END) FROM orders";
#[derive(Clone)]
enum Backend {
    Engine(turso::Database),
    Limebase(Arc<Database>),
}

async fn pragma(c: &Connection, sql: &str) -> Result<()> {
    let mut rows = c.query(sql, ()).await?;
    while rows.next().await?.is_some() {}
    Ok(())
}
async fn engine_connection(db: &turso::Database) -> Result<Connection> {
    let c = db.connect()?;
    c.busy_timeout(Duration::from_secs(30))?;
    for sql in [
        "PRAGMA temp_store=MEMORY",
        #[cfg(target_vendor = "apple")]
        "PRAGMA fullfsync=1",
        "PRAGMA synchronous=FULL",
        "PRAGMA mvcc_group_commit=1",
    ] {
        pragma(&c, sql).await?;
    }
    Ok(c)
}
impl Backend {
    async fn open(mode: &str, dir: &Path, key: [u8; 32]) -> Result<Self> {
        if mode == "embedded" {
            return Ok(Self::Limebase(Arc::new(Database::open(dir, key).await?)));
        }
        ensure!(mode == "turso", "unknown mode");
        let path = dir.join("main.db");
        let db = Builder::new_local(path.to_str().context("invalid benchmark path")?)
            .experimental_encryption(true)
            .with_encryption(EncryptionOpts {
                cipher: "aes256gcm".into(),
                hexkey: hex::encode(key),
            })
            .build()
            .await?;
        let anchor = db.connect()?;
        pragma(&anchor, "PRAGMA temp_store=MEMORY").await?;
        #[cfg(target_vendor = "apple")]
        pragma(&anchor, "PRAGMA fullfsync=1").await?;
        pragma(&anchor, "PRAGMA journal_mode=mvcc").await?;
        pragma(&anchor, "PRAGMA mvcc_checkpoint_threshold=-1").await?;
        let c = engine_connection(&db).await?;
        for (name, expected) in [
            ("temp_store", 2),
            #[cfg(target_vendor = "apple")]
            ("fullfsync", 1),
            ("synchronous", 2),
            ("mvcc_group_commit", 1),
        ] {
            let mut rows = c.query(&format!("PRAGMA {name}"), ()).await?;
            ensure!(
                rows.next()
                    .await?
                    .with_context(|| format!("missing PRAGMA {name}"))?
                    .get::<i64>(0)?
                    == expected,
                "unexpected {name}"
            );
        }
        Ok(Self::Engine(db))
    }
    async fn seed(&self) -> Result<()> {
        let mut statements = vec!["CREATE TABLE orders(id INTEGER PRIMARY KEY, customer INTEGER NOT NULL, cents INTEGER NOT NULL)".to_owned(),"CREATE INDEX orders_by_customer ON orders(customer, id DESC)".into()];
        for start in (0..SEEDED).step_by(128) {
            statements.push(insert(start, 128));
        }
        match self {
            Self::Engine(db) => {
                let c = engine_connection(db).await?;
                for sql in statements {
                    c.execute(&sql, ()).await?;
                }
            }
            Self::Limebase(db) => {
                for sql in statements {
                    db.execute(&sql, ()).await?;
                }
            }
        }
        self.verify(SEEDED).await
    }
    async fn verify(&self, expected: usize) -> Result<()> {
        let row = match self {
            Self::Engine(db) => engine_connection(db)
                .await?
                .query(VERIFY, ())
                .await?
                .next()
                .await?
                .context("missing verification")?,
            Self::Limebase(db) => db
                .query(VERIFY, ())
                .await?
                .next()
                .await?
                .context("missing verification")?,
        };
        verify_row(&row, expected)
    }
}

fn verify_row(row: &turso::Row, expected: usize) -> Result<()> {
    let actual: Vec<i64> = (0..4).map(|i| row.get(i)).collect::<turso::Result<_>>()?;
    ensure!(
        actual == [expected as i64, 0, expected as i64 - 1, 0],
        "unexpected ledger: {actual:?}"
    );
    Ok(())
}

fn insert(start: usize, n: usize) -> String {
    let values = (start..start + n)
        .map(|id| format!("({id},{},{})", id % 1024, 100 + id * 17 % 20000))
        .collect::<Vec<_>>();
    format!(
        "INSERT INTO orders(id,customer,cents) VALUES {}",
        values.join(",")
    )
}
async fn stage(db: Backend, first: usize, count: usize, mode: &str, label: &str) -> Result<()> {
    let ready = Arc::new(Barrier::new(WRITERS + 1));
    let next = Arc::new(AtomicUsize::new(0));
    let mut connections = Vec::with_capacity(WRITERS);
    for _ in 0..WRITERS {
        connections.push(match &db {
            Backend::Engine(db) => Some(engine_connection(db).await?),
            Backend::Limebase(_) => None,
        });
    }
    let mut workers = JoinSet::new();
    for persistent in connections {
        let (db, ready, next) = (db.clone(), ready.clone(), next.clone());
        let rt = tokio::runtime::Handle::current();
        workers.spawn_blocking(move || {
            rt.block_on(async move {
                ready.wait().await;
                ready.wait().await;
                let mut samples = Vec::new();
                loop {
                    let i = next.fetch_add(1, Ordering::Relaxed);
                    if i >= count {
                        break;
                    }
                    let start = Instant::now();
                    let id = first + i * BATCH;
                    let sql = [insert(id, BATCH / 2), insert(id + BATCH / 2, BATCH / 2)];
                    let (began, executed) = match &db {
                        Backend::Engine(_) => {
                            let c = persistent.as_ref().expect("engine connection");
                            c.execute("BEGIN CONCURRENT", ()).await?;
                            let began = Instant::now();
                            for s in &sql {
                                ensure!(c.execute(s, ()).await? == (BATCH / 2) as u64);
                            }
                            let executed = Instant::now();
                            c.execute("COMMIT", ()).await?;
                            (began, executed)
                        }
                        Backend::Limebase(db) => {
                            let tx = db.begin_concurrent().await?;
                            let began = Instant::now();
                            for s in &sql {
                                ensure!(tx.execute(s, ()).await? == (BATCH / 2) as u64);
                            }
                            let executed = Instant::now();
                            tx.commit().await?;
                            (began, executed)
                        }
                    };
                    let end = Instant::now();
                    samples.push([end - start, began - start, executed - began, end - executed]);
                }
                Ok::<_, anyhow::Error>(samples)
            })
        });
    }
    ready.wait().await;
    let start = Instant::now();
    ready.wait().await;
    let mut samples = Vec::new();
    while let Some(result) = workers.join_next().await {
        samples.extend(result??);
    }
    let seconds = start.elapsed().as_secs_f64();
    ensure!(samples.len() == count);
    samples.sort_unstable_by_key(|s| s[0]);
    let p95 = samples[(count * 95).div_ceil(100) - 1][0].as_secs_f64() * 1000.;
    let mean =
        |n: usize| samples.iter().map(|t| t[n].as_secs_f64()).sum::<f64>() * 1000. / count as f64;
    db.verify(first + count * BATCH).await?;
    println!(
        "{mode},{label},{count},{seconds:.6},{:.3},{p95:.3},{:.3},{:.3},{:.3}",
        (count * BATCH) as f64 / seconds,
        mean(1),
        mean(2),
        mean(3)
    );
    Ok(())
}
#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().collect();
    let (mode, dir, storage) = match args.as_slice() {
        [_, mode, dir] => (mode.as_str(), Path::new(dir), None),
        [_, mode, dir, storage] if matches!(mode.as_str(), "backup" | "reader") => {
            (mode.as_str(), Path::new(dir), Some(storage.as_str()))
        }
        _ => bail!("usage: write_paths MODE DIRECTORY [local|rustfs]"),
    };
    let key = ring::rand::generate::<[u8; 32]>(&ring::rand::SystemRandom::new())
        .map_err(|_| anyhow::anyhow!("generate benchmark encryption key"))?
        .expose();
    if mode == "http" || storage.is_some() {
        let data = if storage.is_some() {
            dir.join("primary")
        } else {
            dir.to_owned()
        };
        let db = Database::open(data, key).await?;
        let mut config = LimebaseConfig::new().with_client_token("shopping-test-only");
        config.set_databases([DatabaseConfig::primary("shop", db.clone())])?;
        let service = Limebase::open(config).await?;
        let mut router = service.router();
        if let Some(storage) = storage {
            router = router.merge(archive::routes(db, dir, storage, mode == "reader", key).await?);
        }
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        println!("http://{}", listener.local_addr()?);
        axum::serve(listener, router).await?;
    } else if mode == "turso-read" {
        let db = Backend::open("turso", dir, key).await?;
        db.seed().await?;
        let Backend::Engine(engine) = db else {
            unreachable!("turso mode opens the engine directly")
        };
        reads::run(&engine).await?;
    } else {
        let db = Backend::open(mode, dir, key).await?;
        db.seed().await?;
        stage(db.clone(), SEEDED, WARMUP, mode, "warmup").await?;
        stage(db, SEEDED + WARMUP * BATCH, TIMED, mode, "timed").await?;
    }
    Ok(())
}
