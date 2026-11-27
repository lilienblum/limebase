use std::error::Error;
use std::sync::{Barrier, OnceLock};
use std::thread;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::runtime::Handle;
use turso::{Connection, Database};

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Scenario<'a> {
    rounds: usize,
    workers: usize,
    load_window_ms: u64,
    warmup_commits: usize,
    writes_per_route: usize,
    batch_commits: i64,
    reads_per_route: usize,
    schema: &'a str,
    seed: &'a str,
    point_read: &'a str,
    update: &'a str,
    batch_update: &'a str,
    check: &'a str,
}

async fn verify(conn: &Connection, sql: &str, expected: &[i64]) -> turso::Result<()> {
    let mut rows = conn.query(sql, ()).await?;
    let row = rows.next().await?.expect("expected one result row");
    for (index, value) in expected.iter().enumerate() {
        assert_eq!(row.get::<i64>(index)?, *value);
    }
    assert!(rows.next().await?.is_none());
    Ok(())
}

#[derive(Clone, Copy)]
enum Phase {
    Read,
    Write,
}

#[derive(Serialize, Default)]
struct Load {
    successful: u64,
    busy: u64,
    seconds: f64,
}

fn under_load(
    db: &Database,
    scenario: Scenario,
    phase: Phase,
    hot_value: i64,
) -> turso::Result<Load> {
    let connections = (0..scenario.workers)
        .map(|_| {
            let conn = db.connect()?;
            conn.busy_timeout(Duration::ZERO)?;
            Ok(conn)
        })
        .collect::<turso::Result<Vec<_>>>()?;
    let gate = &Barrier::new(connections.len());
    let clock = &OnceLock::new();
    let runtime = &Handle::current();
    let window = Duration::from_millis(scenario.load_window_ms);
    // A synchronous filesystem call on one connection must not stall the other clients.
    thread::scope(|scope| {
        let mut workers = Vec::new();
        for (worker, conn) in connections.into_iter().enumerate() {
            workers.push(scope.spawn(move || {
                runtime.block_on(async {
                    let mut successful = 0;
                    let mut busy = 0;
                    let mut sequence = worker;
                    gate.wait();
                    let start = clock.get_or_init(Instant::now);
                    while start.elapsed() < window {
                        match phase {
                            Phase::Read => {
                                let id = 1 + (sequence * 997) % 2048;
                                sequence += scenario.workers;
                                let v = match id {
                                    1 => hot_value,
                                    2..=33 => scenario.batch_commits,
                                    _ => 0,
                                };
                                let sql = scenario.point_read.replace("?1", &id.to_string());
                                verify(&conn, &sql, &[v, 512]).await?;
                            }
                            Phase::Write => match conn.execute(scenario.update, ()).await {
                                Ok(changed) => assert_eq!(changed, 1),
                                Err(turso::Error::Busy(_)) => {
                                    busy += 1;
                                    continue;
                                }
                                Err(err) => return Err(err),
                            },
                        }
                        successful += 1;
                    }
                    Ok((successful, busy, start.elapsed()))
                })
            }));
        }
        let mut result = Load::default();
        for worker in workers {
            let (successful, busy, elapsed) = worker.join().expect("worker panicked")?;
            result.successful += successful;
            result.busy += busy;
            result.seconds = result.seconds.max(elapsed.as_secs_f64());
        }
        assert!(result.successful > 0);
        Ok(result)
    })
}

fn latencies(samples: &mut [Duration]) -> serde_json::Value {
    samples.sort_unstable();
    let percentile_ms = |p: usize| {
        let rank = (samples.len() * p).div_ceil(100);
        samples[rank - 1].as_secs_f64() * 1000.0
    };
    json!({ "n": samples.len(), "p50_ms": percentile_ms(50), "p95_ms": percentile_ms(95) })
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let scenario: Scenario = serde_json::from_str(include_str!("scenario.json"))?;
    let hot_read = scenario.point_read.replace("?1", "1");
    let mut read_times = Vec::new();
    let mut commit_times = Vec::new();
    let mut runs = Vec::new();
    let mut all_reads = Load::default();
    let mut all_writes = Load::default();
    for round in 1..=scenario.rounds {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("bench.db");
        let path = path.to_str().ok_or("invalid temporary database path")?;
        let db = turso::Builder::new_local(path).build().await?;
        let conn = db.connect()?;
        verify(&conn, "PRAGMA synchronous", &[2]).await?; // FULL
        conn.execute(scenario.schema, ()).await?;
        conn.execute(scenario.seed, ()).await?;
        let mut hot_value = 0;
        // The cluster times one commit and one read per ingress route in each pair.
        for i in 0..(scenario.warmup_commits + 2 * scenario.writes_per_route) {
            let start = Instant::now();
            assert_eq!(conn.execute(scenario.update, ()).await?, 1);
            if i >= scenario.warmup_commits {
                commit_times.push(start.elapsed());
            }
            hot_value += 1;
        }
        for _ in 0..scenario.batch_commits {
            assert_eq!(conn.execute(scenario.batch_update, ()).await?, 32);
        }
        for _ in 0..(2 * scenario.reads_per_route) {
            let start = Instant::now();
            verify(&conn, &hot_read, &[hot_value, 512]).await?;
            read_times.push(start.elapsed());
        }
        let reads = under_load(&db, scenario, Phase::Read, hot_value)?;
        let writes = under_load(&db, scenario, Phase::Write, hot_value)?;
        drop(conn);
        drop(db);
        let reopened = turso::Builder::new_local(path).build().await?;
        let expected = [
            2048,
            hot_value + writes.successful as i64 + 32 * scenario.batch_commits,
            2048 * 512,
        ];
        verify(&reopened.connect()?, scenario.check, &expected).await?;
        drop(reopened);
        dir.close()?;
        all_reads.successful += reads.successful;
        all_reads.seconds += reads.seconds;
        all_writes.successful += writes.successful;
        all_writes.busy += writes.busy;
        all_writes.seconds += writes.seconds;
        runs.push(json!({ "round": round, "reads": reads, "writes": writes }));
    }
    let report = json!({
        "backend": "local Turso",
        "milliseconds": { "pointRead": latencies(&mut read_times), "commit": latencies(&mut commit_times) },
        "readsPerSecond": all_reads.successful as f64 / all_reads.seconds,
        "commitsPerSecond": all_writes.successful as f64 / all_writes.seconds,
        "busyPercent": 100.0 * all_writes.busy as f64 / (all_writes.successful + all_writes.busy) as f64,
        "runs": runs,
    });
    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(())
}
