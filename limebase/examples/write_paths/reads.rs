use super::{BATCH, SEEDED, WRITERS, engine_connection};
use anyhow::{Context, Result, ensure};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Instant,
};
use tokio::task::JoinSet;

// Match shopping.ts: visit all 1,024 customers and consume every order in
// descending ID order. Keep one connection and prepared query per reader.
pub(super) async fn run(db: &turso::Database) -> Result<()> {
    let mut statements = Vec::new();
    for _ in 0..WRITERS {
        let connection = engine_connection(db).await?;
        statements.push(connection.prepare(
            "SELECT id,customer,cents FROM orders WHERE customer=? ORDER BY id DESC LIMIT ?",
        ).await?);
    }
    for (stage, count) in [("warmup", 2_048), ("timed", 65_536)] {
        let next = Arc::new(AtomicUsize::new(0));
        let mut workers = JoinSet::new();
        let start = Instant::now();
        for mut statement in statements.drain(..) {
            let next = next.clone();
            let runtime = tokio::runtime::Handle::current();
            workers.spawn_blocking(move || {
                runtime.block_on(async {
                    let mut samples = Vec::new();
                    loop {
                        let i = next.fetch_add(1, Ordering::Relaxed);
                        if i >= count {
                            break;
                        }
                        let begin = Instant::now();
                        let buyer = ((i * 101 + 113) % 1024) as i64;
                        let mut rows = statement.query((buyer, BATCH as i64)).await?;
                        for j in 0..BATCH {
                            let row = rows.next().await?.context("missing customer order")?;
                            let id = SEEDED as i64 - 1024 + buyer - j as i64 * 1024;
                            ensure!(
                                [row.get::<i64>(0)?, row.get(1)?, row.get(2)?]
                                    == [id, buyer, 100 + id * 17 % 20000],
                                "incorrect customer order"
                            );
                        }
                        ensure!(rows.next().await?.is_none(), "unexpected extra order");
                        samples.push(begin.elapsed());
                    }
                    Ok::<_, anyhow::Error>((statement, samples))
                })
            });
        }
        let mut latency = Vec::with_capacity(count);
        while let Some(result) = workers.join_next().await {
            let (statement, samples) = result??;
            statements.push(statement);
            latency.extend(samples);
        }
        let seconds = start.elapsed().as_secs_f64();
        ensure!(latency.len() == count, "missing read samples");
        latency.sort_unstable();
        let p95 = latency[(count * 95).div_ceil(100) - 1].as_secs_f64() * 1000.;
        let rows = count * BATCH;
        println!(
            "turso,{stage},{count},{rows},{seconds:.6},{:.3},{p95:.3}",
            rows as f64 / seconds
        );
    }
    Ok(())
}
