//! Inject failures into the S3 client's HTTP transport, including after real
//! successful PUTs. The client still signs requests and the store enforces conditional writes.
#[cfg(not(target_arch = "wasm32"))]
mod index_blocks;

use super::*;
use object_store::{
    ClientOptions, RetryConfig,
    client::{
        HttpClient, HttpConnector, HttpError, HttpErrorKind, HttpRequest, HttpResponse,
        HttpService, ReqwestConnector,
    },
};
use std::{
    collections::VecDeque,
    io,
    sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};

#[derive(Debug, Clone, Copy)]
enum Fault {
    Unavailable,
    SlowDown,
    LosePutReply,
}

#[derive(Debug)]
struct Step {
    method: &'static str,
    suffix: String,
    fault: Fault,
}

#[derive(Debug, Default, Clone)]
struct Faults {
    steps: Arc<Mutex<VecDeque<Step>>>,
    gets: Arc<AtomicUsize>,
    puts: Arc<AtomicUsize>,
    #[cfg(not(target_arch = "wasm32"))]
    checkpoint_reads: Option<Arc<Mutex<index_blocks::Reads>>>,
}

impl Faults {
    fn inject(&self, method: &'static str, suffix: &str, fault: Fault) {
        self.steps.lock().unwrap().push_back(Step {
            method,
            suffix: suffix.into(),
            fault,
        });
    }

    fn take(&self, req: &HttpRequest) -> Option<Fault> {
        let mut steps = self.steps.lock().unwrap();
        let step = steps.front()?;
        if req.method().as_str() == step.method && req.uri().path().ends_with(&step.suffix) {
            steps.pop_front().map(|step| step.fault)
        } else {
            None
        }
    }

    fn assert_consumed(&self) {
        let steps = self.steps.lock().unwrap();
        assert!(
            steps.is_empty(),
            "expected HTTP requests still pending: {steps:?}"
        );
    }
}

impl HttpConnector for Faults {
    fn connect(&self, options: &ClientOptions) -> object_store::Result<HttpClient> {
        Ok(HttpClient::new(FaultyClient {
            upstream: ReqwestConnector::default().connect(options)?,
            faults: self.clone(),
        }))
    }
}

#[derive(Debug)]
struct FaultyClient {
    upstream: HttpClient,
    faults: Faults,
}

#[async_trait::async_trait]
impl HttpService for FaultyClient {
    async fn call(&self, req: HttpRequest) -> std::result::Result<HttpResponse, HttpError> {
        #[cfg(not(target_arch = "wasm32"))]
        if let Some(reads) = &self.faults.checkpoint_reads {
            reads.lock().unwrap().observe(&req);
        }
        if req.method() == "GET" && req.uri().path().contains("/limebase-tests/") {
            self.faults.gets.fetch_add(1, Ordering::Relaxed);
        }
        if req.method() == "PUT" {
            self.faults.puts.fetch_add(1, Ordering::Relaxed);
        }
        match self.faults.take(&req) {
            None => self.upstream.execute(req).await,
            Some(Fault::LosePutReply) => {
                let response = self.upstream.execute(req).await?;
                assert!(
                    response.status().is_success(),
                    "PUT failed upstream: {}",
                    response.status()
                );
                Err(HttpError::new(
                    HttpErrorKind::Timeout,
                    io::Error::from(io::ErrorKind::TimedOut),
                ))
            }
            Some(fault) => {
                let code = if matches!(fault, Fault::SlowDown) {
                    "SlowDown"
                } else {
                    "ServiceUnavailable"
                };
                let mut response = HttpResponse::new(
                    format!("<Error><Code>{code}</Code><Message>Injected</Message></Error>").into(),
                );
                *response.status_mut() = 503.try_into().unwrap();
                Ok(response)
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "writes to the configured S3-compatible test bucket"]
async fn s3_commit_faults() -> Result<()> {
    for paged in [false, true] {
        let prefix = s3_test_prefix();
        let faults = Faults::default();
        let open = || -> Result<Database> {
            let store = s3_test_builder()
                .with_http_connector(faults.clone())
                .with_retry(RetryConfig {
                    max_retries: 1,
                    ..Default::default()
                })
                .build()?;
            Ok(Database::new(Arc::new(store), prefix.clone(), KEY))
        };
        let db = open()?;
        let db = if paged {
            db.with_paged_checkpoints().with_cleanup_tracking()
        } else {
            db
        };
        let payload_dir = if paged { "patches" } else { "images" };
        seed_accounts(&db, paged).await?;
        if paged {
            let tx = db.begin_concurrent().await?;
            tx.execute("INSERT INTO padding VALUES(randomblob(20480))", ())
                .await?;
            let puts = faults.puts.load(Ordering::Relaxed);
            let receipt = tx.commit().await?;
            assert_eq!(faults.puts.load(Ordering::Relaxed) - puts, 1);
            let record = db.record(receipt.revision).await?.unwrap();
            let inline = record.inline_payload().expect("multi-page patch in slot");
            assert!(inline.len() > 16 * 1024 && inline.len() <= storage::Record::MAX_INLINE_BYTES);
            let recovered = open()?.begin().await?;
            let mut rows = recovered
                .query(
                    "SELECT count(*) FROM padding WHERE length(body) = 20480",
                    (),
                )
                .await?;
            assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 1);
        }

        // One provider throttle before upload, then both successful PUTs lose
        // their replies. Confirming the objects must acknowledge exactly once.
        let tx = db.begin().await?;
        tx.execute("UPDATE accounts SET balance = balance + 1", ())
            .await?;
        if paged {
            tx.execute(
                "INSERT INTO padding VALUES(randomblob(?))",
                [storage::Record::MAX_INLINE_BYTES as i64 + 4096],
            )
            .await?;
        }
        let receipt = tx.receipt();
        let payload = format!("/{payload_dir}/{}", receipt.id);
        let slot = format!("/commits/{:020}", receipt.revision);
        faults.inject("PUT", &payload, Fault::SlowDown);
        faults.inject("PUT", &payload, Fault::LosePutReply);
        faults.inject("PUT", &slot, Fault::LosePutReply);
        assert_eq!(tx.commit().await?, receipt);
        faults.assert_consumed();
        assert_eq!(balance(&open()?).await?, 11);

        // Both attempts fail before the payload is stored. The slot stays free.
        let tx = db.begin().await?;
        tx.execute("UPDATE accounts SET balance = 0", ()).await?;
        if paged {
            tx.execute(
                "INSERT INTO padding VALUES(randomblob(?))",
                [storage::Record::MAX_INLINE_BYTES as i64 + 4096],
            )
            .await?;
        }
        let receipt = tx.receipt();
        let payload = format!("/{payload_dir}/{}", receipt.id);
        for _ in 0..2 {
            faults.inject("PUT", &payload, Fault::Unavailable);
        }
        assert!(matches!(tx.commit().await, Err(Error::Storage(_))));
        faults.assert_consumed();
        assert_eq!(open()?.receipt_at(receipt.revision).await?, None);
        assert_eq!(balance(&open()?).await?, 11);

        // Exercise an ambiguous slot PUT with both possible durable outcomes.
        for published in [false, true] {
            let tx = db.begin().await?;
            tx.execute("UPDATE accounts SET balance = balance + 1", ())
                .await?;
            let receipt = tx.receipt();
            let slot = format!("/commits/{:020}", receipt.revision);
            if published {
                faults.inject("PUT", &slot, Fault::LosePutReply);
            } else {
                for _ in 0..2 {
                    faults.inject("PUT", &slot, Fault::Unavailable);
                }
            }
            for _ in 0..2 {
                faults.inject("GET", &slot, Fault::Unavailable);
            }
            assert!(
                matches!(tx.commit().await, Err(Error::OutcomeUnknown { receipt: r, .. }) if r == receipt)
            );
            faults.assert_consumed();
            let replacement = open()?;
            assert_eq!(
                replacement.receipt_at(receipt.revision).await?,
                published.then_some(receipt)
            );
            assert_eq!(
                balance(&replacement).await?,
                if published { 12 } else { 11 }
            );
        }
    }
    Ok(())
}

#[tokio::test]
#[ignore = "writes to the configured S3-compatible test bucket"]
async fn lost_cluster_lease_and_database_transfer_replies() -> Result<()> {
    let prefix = s3_test_prefix();
    let faults = Faults::default();
    let store = s3_test_builder()
        .with_http_connector(faults.clone())
        .with_retry(RetryConfig {
            max_retries: 0,
            ..Default::default()
        })
        .build()?;
    let db = Database::new(Arc::new(store), prefix.child("notes"), KEY);
    let open = || {
        ClusterElection::new(
            &db,
            prefix.clone(),
            "same-address".into(),
            std::time::Duration::from_secs(30),
        )
    };
    let mut election = open()?;
    let lease = "/cluster/v1/lease";
    faults.inject("PUT", lease, Fault::LosePutReply);
    faults.inject("GET", lease, Fault::Unavailable);
    assert!(matches!(election.tick(true).await, Err(Error::Storage(_))));
    faults.assert_consumed();
    // A restart at this address does not inherit the ambiguous claim. Its
    // original process recognizes the exact campaign once the store recovers.
    let status = open()?.tick(true).await?;
    assert!(status.leadership.is_none());
    let grant = election.tick(false).await?.leadership.unwrap();
    assert_eq!(status.epoch, Some(grant.epoch()));
    faults.inject("PUT", lease, Fault::LosePutReply);
    assert_eq!(
        election.tick(false).await?.leadership.unwrap().epoch(),
        grant.epoch()
    );
    faults.assert_consumed();

    // A lost directory publication reply resolves through its unique pointer.
    // Reading the same directory again costs only the ordinary lease probe.
    let members = std::collections::BTreeMap::from([(
        Uuid::new_v4(),
        ClusterMember {
            address: Some("https://one.example/tenant/".into()),
            voter: true,
        },
    )]);
    faults.inject("PUT", lease, Fault::LosePutReply);
    let directory = grant.update_directory(None, members).await?;
    faults.assert_consumed();
    let mut follower = open()?;
    let reads = faults.gets.load(Ordering::Relaxed);
    assert_eq!(follower.tick(false).await?.directory.unwrap(), directory);
    assert_eq!(faults.gets.load(Ordering::Relaxed) - reads, 2);
    assert_eq!(follower.tick(false).await?.directory.unwrap(), directory);
    assert_eq!(faults.gets.load(Ordering::Relaxed) - reads, 3);

    let slot = "/commits/00000000000000000001";
    faults.inject("PUT", slot, Fault::LosePutReply);
    faults.inject("GET", slot, Fault::Unavailable);
    let Err(Error::OutcomeUnknown { receipt, .. }) = grant.adopt(&db).await else {
        panic!("lost transfer receipt should be uncertain");
    };
    faults.assert_consumed();
    let (writer, adopted) = grant.adopt(&db).await?;
    assert_eq!(adopted, receipt);
    let before = faults.gets.load(Ordering::Relaxed);
    assert_eq!(writer.cluster_epoch().await?, Some(adopted));
    // The unconfirmed transfer must be read back before routing past it.
    assert_eq!(faults.gets.load(Ordering::Relaxed) - before, 2);

    let slot = writer
        .execute("CREATE TABLE orders(id INTEGER)", ())
        .await?;
    assert_eq!(slot.revision, 2);
    let before = faults.gets.load(Ordering::Relaxed);
    assert_eq!(writer.cluster_epoch().await?, Some(adopted));
    // A local ACK supplies its canonical slot. The vacant successor is still checked.
    assert_eq!(faults.gets.load(Ordering::Relaxed) - before, 1);
    faults.inject("GET", "/commits/00000000000000000003", Fault::Unavailable);
    assert!(matches!(
        writer.cluster_epoch().await,
        Err(Error::Storage(_))
    ));
    faults.assert_consumed();

    let independent = Database::new(db.store.clone(), db.prefix.clone(), KEY);
    let epoch = independent.promote(Some(adopted)).await?;
    assert_eq!(writer.cluster_epoch().await?, Some(epoch));
    Ok(())
}

#[tokio::test]
#[ignore = "writes to the configured S3-compatible test bucket"]
async fn warm_read_request_counts() -> Result<()> {
    let prefix = s3_test_prefix();
    let faults = Faults::default();
    let store = Arc::new(
        s3_test_builder()
            .with_http_connector(faults.clone())
            .with_retry(RetryConfig {
                max_retries: 0,
                ..Default::default()
            })
            .build()?,
    );
    let open = || Database::new(store.clone(), prefix.clone(), KEY);
    let writer = open();
    seed(&writer).await?;
    let second = writer
        .execute("UPDATE accounts SET balance = 11", ())
        .await?;
    let image = store
        .head(&prefix.child("images").child(second.id.to_string()))
        .await?
        .size as usize;

    for (budget, warm_gets) in [(0, 2), (image - 1, 2), (image, 1)] {
        let reader = open().with_read_cache_bytes(budget);
        let before = faults.gets.load(Ordering::Relaxed);
        assert_eq!(balance(&reader).await?, 11);
        let after = faults.gets.load(Ordering::Relaxed);
        assert_eq!(after - before, 4); // Two records, one absent slot and one payload.
        assert_eq!(balance(&reader.clone()).await?, 11);
        assert_eq!(faults.gets.load(Ordering::Relaxed) - after, warm_gets);
    }

    let reader = open();
    assert_eq!(balance(&reader).await?, 11);
    writer
        .execute("UPDATE accounts SET balance = 12", ())
        .await?;
    let before = faults.gets.load(Ordering::Relaxed);
    assert_eq!(balance(&reader).await?, 12);
    assert_eq!(faults.gets.load(Ordering::Relaxed) - before, 3);
    // A warm cache still has to establish freshness.
    faults.inject("GET", "/commits/00000000000000000004", Fault::Unavailable);
    assert!(matches!(reader.begin().await, Err(Error::Storage(_))));
    faults.assert_consumed();
    assert_eq!(balance(&reader).await?, 12);
    Ok(())
}

#[cfg(not(target_arch = "wasm32"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "writes to the configured S3-compatible test bucket"]
async fn adoption_with_old_read_and_route_cursors_uses_indexed_recovery() -> Result<()> {
    let faults = Faults::default();
    let store = Arc::new(
        s3_test_builder()
            .with_http_connector(faults.clone())
            .build()?,
    );
    let prefix = s3_test_prefix();
    let open = || Database::new(store.clone(), prefix.clone(), KEY).with_paged_checkpoints();
    let db = open();
    let survivor = open();
    seed(&db).await?;
    assert_eq!(balance(&survivor).await?, 10);
    assert_eq!(survivor.cluster_epoch().await?, None);
    let active = db.begin_concurrent().await?;
    for _ in 0..96 {
        let tx = db.begin_concurrent().await?;
        tx.execute("UPDATE accounts SET balance=balance+1", ())
            .await?;
        tx.commit().await?;
    }
    drop(active);
    let grant = crate::ClusterElection::new(
        &survivor,
        prefix,
        "survivor".into(),
        std::time::Duration::from_secs(30),
    )?
    .tick(true)
    .await?
    .leadership
    .unwrap();
    let before = faults.gets.load(Ordering::Relaxed);
    let (writer, epoch) = grant.adopt(&survivor).await?;
    assert_eq!(epoch.revision, 98);
    assert_eq!(writer.cluster_epoch().await?, Some(epoch));
    let tx = writer.begin_concurrent().await?;
    tx.execute("UPDATE accounts SET balance=balance+1", ())
        .await?;
    assert_eq!(tx.commit().await?.revision, 99);
    let reads = faults.gets.load(Ordering::Relaxed) - before;
    assert!(
        reads < 40,
        "adoption and first durable write used {reads} GETs"
    );
    assert_eq!(balance(&writer).await?, 107);
    assert_eq!(survivor.read_cache.lock().unwrap().revision(), 1);
    assert!(matches!(
        db.begin_concurrent().await,
        Err(Error::Fenced { .. })
    ));
    Ok(())
}

#[cfg(not(target_arch = "wasm32"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "writes to the configured S3-compatible test bucket"]
async fn replica_audit_reads_each_inherited_checkpoint_block_once() -> Result<()> {
    let prefix = s3_test_prefix();
    let faults = Faults::default();
    let store = Arc::new(
        s3_test_builder()
            .with_http_connector(faults.clone())
            .build()?,
    );
    let authority = Database::new(Arc::new(InMemory::new()), prefix, KEY).with_paged_checkpoints();
    let tip = seed_accounts(&authority, true).await?;
    let record = authority.record(tip.revision).await?.unwrap();
    let blocks = record
        .ranges
        .unwrap()
        .len
        .div_ceil(crate::patch::CHECKPOINT_RANGE);
    let local = crate::ReadReplica::local_handle(&authority, store).with_paged_checkpoints();
    let mut replica = crate::ReadReplica::resume_for(&authority, local.clone()).await?;
    replica
        .apply_change(authority.change_after(None).await?.unwrap())
        .await?;

    // Interleaved failures in two checkpoint blocks. Seventeen failures then
    // exceed the tracked set and force a complete physical audit.
    let pages_per_block = crate::patch::CHECKPOINT_RANGE / crate::patch::RANGE;
    for (failed, expected) in [
        (vec![0, pages_per_block, 1, pages_per_block + 1], 2),
        ((0..17).collect(), blocks),
    ] {
        for index in failed {
            local
                .replica_ready
                .as_ref()
                .unwrap()
                .record_range_failure(index);
        }
        let before = faults.gets.load(Ordering::Relaxed);
        local.check_replica_storage(tip).await?;
        assert_eq!(
            (faults.gets.load(Ordering::Relaxed) - before) as u64,
            expected
        );
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "writes to the configured S3-compatible test bucket"]
async fn checkpoint_index_restart_request_counts() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let prefix = s3_test_prefix();
    let faults = Faults::default();
    let store = Arc::new(
        s3_test_builder()
            .with_http_connector(faults.clone())
            .with_retry(RetryConfig {
                max_retries: 0,
                ..Default::default()
            })
            .build()?,
    );
    let open = || Database::new(store.clone(), prefix.clone(), KEY);
    let writer = open();
    seed_accounts(&writer, true).await?;
    for _ in 2..32 {
        writer
            .execute("UPDATE accounts SET balance = balance + 1", ())
            .await?;
    }
    let paged = writer.with_paged_checkpoints();
    paged
        .execute("UPDATE accounts SET balance = balance + 1", ())
        .await?;
    assert_eq!(
        balance(&open().with_checkpoint_index(dir.path())).await?,
        41
    );
    paged
        .execute("UPDATE accounts SET balance = 42", ())
        .await?;

    // Scan slots 1..=34 (or 32..=34 from the index), including the first
    // vacant slot. Only the checkpoint needs a separate payload GET.
    for (reader, expected_gets) in [(open(), 35), (open().with_checkpoint_index(dir.path()), 4)] {
        let before = faults.gets.load(Ordering::Relaxed);
        assert_eq!(balance(&reader).await?, 42);
        assert_eq!(faults.gets.load(Ordering::Relaxed) - before, expected_gets);
    }
    faults.inject("GET", "/commits/00000000000000000034", Fault::Unavailable);
    assert!(matches!(
        open().with_checkpoint_index(dir.path()).begin().await,
        Err(Error::Storage(_))
    ));
    faults.assert_consumed();
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "writes to the configured S3-compatible test bucket"]
async fn confirmed_local_writes_bound_strong_reads_and_evicted_writer_reopens() -> Result<()> {
    let faults = Faults::default();
    let store = Arc::new(
        s3_test_builder()
            .with_http_connector(faults.clone())
            .with_retry(RetryConfig {
                max_retries: 0,
                ..Default::default()
            })
            .build()?,
    );
    let db = Database::new(store, s3_test_prefix(), KEY).with_paged_checkpoints();
    seed(&db).await?;
    let pinned = db.begin_concurrent().await?;
    let stale = db.read_cache.lock().unwrap().clone();
    for _ in 2..=97 {
        let tx = db.begin_concurrent().await?;
        tx.execute("UPDATE accounts SET balance=balance+1", ())
            .await?;
        tx.commit().await?;
    }
    drop(pinned);
    assert!(db.mvcc.lock().await.upgrade().is_none());
    db.wait_for_index_worker().await;
    assert_eq!(db.read_cache.lock().unwrap().revision(), 96);
    let before = faults.gets.load(Ordering::Relaxed);
    db.scan_from(stale).await?;
    let full_scan = faults.gets.load(Ordering::Relaxed) - before;
    let before = faults.gets.load(Ordering::Relaxed);
    let snapshot = db.begin().await?;
    let mut rows = snapshot.query("SELECT balance FROM accounts", ()).await?;
    assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 106);
    let strong_read = faults.gets.load(Ordering::Relaxed) - before;
    let before = faults.gets.load(Ordering::Relaxed);
    let tx = db.begin_concurrent().await?;
    let mut rows = tx.query("SELECT balance FROM accounts", ()).await?;
    assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 106);
    let reopened = faults.gets.load(Ordering::Relaxed) - before;
    assert!(
        full_scan >= 96 && strong_read < 12 && reopened < 12,
        "full scan {full_scan} GETs, strong read {strong_read}, reopened {reopened}"
    );
    eprintln!("evicted writer after 96 commits: {full_scan} scan GETs, {reopened} indexed GETs");
    assert_eq!(db.read_cache.lock().unwrap().revision(), 97);
    faults.inject("GET", "/commits/00000000000000000098", Fault::Unavailable);
    assert!(matches!(db.begin().await, Err(Error::Storage(_))));
    faults.assert_consumed();
    Ok(())
}

#[cfg(not(target_arch = "wasm32"))]
#[tokio::test]
#[ignore = "writes to the configured S3-compatible test bucket"]
async fn s3_group_confirmation_reports_each_independent_outcome() -> Result<()> {
    for (put_fault, lose_confirmation) in [
        (Fault::LosePutReply, false),
        (Fault::LosePutReply, true),
        (Fault::Unavailable, true),
    ] {
        let faults = Faults::default();
        let store = Arc::new(
            s3_test_builder()
                .with_http_connector(faults.clone())
                .with_retry(RetryConfig {
                    max_retries: 0,
                    ..Default::default()
                })
                .build()?,
        );
        let prefix = s3_test_prefix();
        let open = || Database::new(store.clone(), prefix.clone(), KEY);
        let db = open();
        let seed = db.begin().await?;
        seed.execute("CREATE TABLE g(id INTEGER PRIMARY KEY, v INTEGER)", ())
            .await?;
        seed.execute("INSERT INTO g VALUES(1,0),(2,0)", ()).await?;
        seed.commit().await?;
        let first = db.begin_concurrent().await?;
        let second = db.begin_concurrent().await?;
        first.execute("UPDATE g SET v=1 WHERE id=1", ()).await?;
        second.execute("UPDATE g SET v=1 WHERE id=2", ()).await?;
        let ids = [first.receipt().id, second.receipt().id];
        let slot = "/commits/00000000000000000002";
        faults.inject("PUT", slot, put_fault);
        if lose_confirmation {
            faults.inject("GET", slot, Fault::Unavailable);
        }
        // Queue both clients before the current-thread runtime runs the worker.
        let mut first = std::pin::pin!(first.commit());
        let mut second = std::pin::pin!(second.commit());
        assert!(futures_util::poll!(&mut first).is_pending());
        assert!(futures_util::poll!(&mut second).is_pending());
        let (a, b) = tokio::join!(first, second);
        faults.assert_consumed();
        let cold = open();
        for (i, result) in [a, b].into_iter().enumerate() {
            let receipt = Receipt {
                id: ids[i],
                revision: 2 + i as u64,
            };
            if lose_confirmation {
                assert!(
                    matches!(result, Err(Error::OutcomeUnknown { receipt: r, .. }) if r == receipt)
                );
            } else {
                assert_eq!(result?, receipt);
            }
            assert_eq!(
                cold.receipt_at(receipt.revision).await?,
                matches!(put_fault, Fault::LosePutReply).then_some(receipt)
            );
        }
        let tx = cold.begin().await?;
        let mut rows = tx.query("SELECT sum(v) FROM g", ()).await?;
        assert_eq!(
            rows.next().await?.unwrap().get::<i64>(0)?,
            if matches!(put_fault, Fault::LosePutReply) {
                2
            } else {
                0
            }
        );
    }
    Ok(())
}
