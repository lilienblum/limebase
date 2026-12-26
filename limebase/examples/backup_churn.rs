//! Compare the same encrypted foreground workload under different maintenance
//! policies. Set LIMEBASE_CHURN_BUCKET for an isolated, random S3 prefix
//! (standard AWS environment variables), otherwise use the supplied disk.
//! Usage: backup_churn DIRECTORY jobs|kv stream|full|prune COMMITS [STRIDE]
use anyhow::{Context, Result, bail, ensure};
use limebase::{Database, Kv, Receipt, object_store::local::LocalFileSystem};
use std::{sync::Arc, time::Instant};

#[derive(Clone)]
enum Workload {
    Jobs(Database),
    Kv(Kv),
}

impl Workload {
    async fn write(&self, i: i64) -> Result<()> {
        match self {
            Self::Jobs(db) => {
                let tx = db.begin().await.context("admit jobs writer")?;
                tx.execute("INSERT INTO jobs VALUES(?1,0,randomblob(512))", [i])
                    .await?;
                tx.execute("UPDATE jobs SET state=1 WHERE id=?1", [i - 16])
                    .await?;
                tx.execute("DELETE FROM jobs WHERE id=?1", [i - 64]).await?;
                tx.commit().await.context("commit transaction")?;
            }
            Self::Kv(kv) => {
                let mut tx = kv.begin_write().await.context("admit KV writer")?;
                tx.set(&format!("k{i}"), vec![i as u8; 512], None)
                    .await
                    .context("put KV value")?;
                if i >= 64 {
                    tx.remove(&format!("k{}", i - 64))
                        .await
                        .context("expire KV value")?;
                }
                tx.commit().await.context("commit transaction")?;
            }
        }
        Ok(())
    }

    async fn backup(&self, archive: &Database, full: bool) -> Result<Option<Receipt>> {
        // The server reschedules a busy checkpoint. This standalone writer
        // has no scheduler. Only retry a definite pre-publication timeout.
        let mut retries = 0;
        loop {
            match self.backup_once(archive, full).await {
                Err(error)
                    if retries < 4
                        && matches!(
                            error.downcast_ref::<limebase::Error>(),
                            Some(limebase::Error::CheckpointBusy)
                        ) =>
                {
                    eprintln!("busy checkpoint, retrying after backoff");
                    tokio::time::sleep(std::time::Duration::from_millis(50 << retries)).await;
                    retries += 1;
                }
                result => return result,
            }
        }
    }

    async fn backup_once(&self, archive: &Database, full: bool) -> Result<Option<Receipt>> {
        match (self, full) {
            (Self::Jobs(db), false) => db.backup(archive).await,
            (Self::Jobs(db), true) => db.backup_full(archive).await,
            (Self::Kv(kv), false) => kv.backup(archive).await,
            (Self::Kv(kv), true) => kv.backup_full(archive).await,
        }
    }

    async fn prune(&self, archive: &Database) -> Result<u64> {
        let mut total = 0;
        loop {
            let batch = match self {
                Self::Jobs(db) => db.prune_commit_receipts(archive, true).await?,
                Self::Kv(kv) => kv.prune_commit_receipts(archive, true).await?,
            };
            total += batch.count;
            if !batch.more {
                return Ok(total);
            }
            tokio::task::yield_now().await;
        }
    }

    async fn verify(&self, restored: &Database, count: i64) -> Result<()> {
        match self {
            Self::Jobs(_) => {
                let mut rows = restored
                    .query("SELECT id,state,length(payload) FROM jobs ORDER BY id", ())
                    .await?;
                for i in count - 64..count {
                    let row = rows.next().await?.context("missing job")?;
                    ensure!(
                        row.get::<i64>(0)? == i
                            && row.get::<i64>(1)? == i64::from(i < count - 16)
                            && row.get::<i64>(2)? == 512,
                        "restored job mismatch"
                    );
                }
                ensure!(rows.next().await?.is_none(), "surplus jobs");
            }
            Self::Kv(_) => {
                let mut rows = restored.query("SELECT key,value FROM kv", ()).await?;
                let mut seen = std::collections::BTreeSet::new();
                while let Some(row) = rows.next().await? {
                    let k = row.get::<String>(0)?;
                    let i = k.strip_prefix('k').context("bad key")?.parse::<i64>()?;
                    ensure!(
                        (count - 64..count).contains(&i)
                            && row.get::<Vec<u8>>(1)? == vec![i as u8; 512]
                            && seen.insert(i),
                        "restored key mismatch"
                    );
                }
                ensure!(seen.len() == 64, "missing keys");
            }
        }
        Ok(())
    }
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().collect();
    ensure!(
        (5..=6).contains(&args.len()),
        "expected DIRECTORY jobs|kv stream|full|prune COMMITS [STRIDE]"
    );
    let mode = args[3].as_str();
    let managed = mode != "stream";
    let pruning = mode == "prune";
    ensure!(matches!(mode, "stream" | "full" | "prune"), "unknown mode");
    let count = args[4].parse::<i64>()?;
    let stride = args
        .get(5)
        .map(|s| s.parse::<i64>())
        .transpose()?
        .unwrap_or(64);
    ensure!(
        count >= 64 && stride > 0 && count / stride >= 12,
        "use at least 64 writes and 12 strides"
    );
    let temp = tempfile::tempdir_in(&args[1])?;
    let path = temp.path();
    let key = ring::rand::generate::<[u8; 32]>(&ring::rand::SystemRandom::new())
        .map_err(|_| anyhow::anyhow!("generate backup benchmark key"))?
        .expose();
    #[cfg(feature = "s3")]
    let remote = std::env::var("LIMEBASE_CHURN_BUCKET")
        .ok()
        .map(|bucket| {
            let store = limebase::object_store::aws::AmazonS3Builder::from_env()
                .with_bucket_name(&bucket)
                .build()?;
            let prefix = format!("churn/{}", uuid::Uuid::new_v4());
            eprintln!("Testing s3://{bucket}/{prefix}");
            anyhow::Ok(Database::new(Arc::new(store), prefix.into(), key))
        })
        .transpose()?;
    #[cfg(not(feature = "s3"))]
    let remote = None;
    let archive = match remote {
        Some(db) => db,
        None => {
            let archive_dir = path.join("store");
            std::fs::create_dir(&archive_dir)?;
            Database::new_local(
                Arc::new(LocalFileSystem::new_with_prefix(&archive_dir)?),
                "bench".into(),
                key,
            )
        }
    };
    let source = path.join("writer");
    let work = match args[2].as_str() {
        "jobs" => {
            let db = Database::open(&source, key).await?;
            db.execute(
                "CREATE TABLE jobs(id INTEGER PRIMARY KEY,state INTEGER,payload BLOB)",
                (),
            )
            .await?;
            db.execute("CREATE INDEX ready ON jobs(state,id)", ())
                .await?;
            Workload::Jobs(db)
        }
        "kv" => Workload::Kv(Kv::open(&source, key).await?),
        _ => bail!("unknown workload"),
    };
    work.backup(&archive, managed).await?;
    let scratch = path.join("scratch");
    std::fs::create_dir(&scratch)?;
    let mut samples = Vec::new();
    // One task serializes publications. A bounded channel coalesces slow
    // uploads so object latency cannot throttle the foreground writer.
    let (updates, mut worker) = tokio::sync::watch::channel(0_i64);
    let background = tokio::spawn({
        let work = work.clone();
        let archive = archive.clone();
        async move {
            let mut fulls = 0;
            let mut passes = 0;
            let mut retired = 0;
            let mut removed = 0;
            let mut last = 0;
            while worker.changed().await.is_ok() {
                let step = *worker.borrow_and_update();
                let full = managed && step / 4 > last / 4;
                last = step;
                let _tip = work
                    .backup(&archive, full)
                    .await
                    .with_context(|| format!("backup at step {step}"))?
                    .context("empty backup")?;
                passes += 1;
                if full {
                    fulls += 1;
                    if pruning {
                        removed += work
                            .prune(&archive)
                            .await
                            .with_context(|| format!("receipt pruning at step {step}"))?;
                    }
                    retired += archive.prune_backups(&scratch, true).await?.bytes;
                }
            }
            anyhow::Ok((passes, fulls, removed, retired))
        }
    });
    let start = Instant::now();
    for i in 0..count {
        let t = Instant::now();
        if let Err(e) = work.write(i).await {
            drop(updates);
            let result = background.await?;
            eprintln!("Background result at foreground write {i}: {result:?}");
            return Err(e.context(format!("foreground write {i}")));
        }
        samples.push(t.elapsed().as_micros());
        if (i + 1) % stride == 0 {
            if background.is_finished() {
                background.await??;
                bail!("backup worker stopped before write {}", i + 1);
            }
            updates.send_replace((i + 1) / stride);
        }
    }
    let duration = start.elapsed();
    drop(updates);
    let (passes, fulls, removed, retired) = background.await??;
    let last = work.backup(&archive, false).await?;
    let drained = start.elapsed();
    let restored = archive.restore(&path.join("restore")).await?;
    ensure!(
        restored.latest_receipt().await? == last,
        "wrong restored head"
    );
    work.verify(&restored, count).await?;
    if managed && fulls > 1 {
        let fallback = archive
            .restore_previous_backup(&path.join("fallback"))
            .await?;
        let receipt = fallback.latest_receipt().await?.context("empty fallback")?;
        ensure!(
            Some(receipt.revision) <= last.map(|r| r.revision),
            "fallback ahead of restored tip"
        );
        ensure!(
            restored.receipt_at(receipt.revision).await? == Some(receipt),
            "fallback ancestry mismatch"
        );
    }
    samples.sort_unstable();
    let percentile = |percent: usize| samples[(samples.len() * percent).div_ceil(100) - 1];
    println!(
        "{},{},{},{:.1},{},{},{},{},{},{},{},{},{},{}",
        args[2],
        mode,
        count,
        count as f64 / duration.as_secs_f64(),
        percentile(50),
        percentile(95),
        percentile(99),
        percentile(100),
        (drained - duration).as_millis(),
        passes,
        fulls,
        removed,
        retired,
        std::fs::metadata(source.join("main.db"))?.len()
    );
    Ok(())
}
