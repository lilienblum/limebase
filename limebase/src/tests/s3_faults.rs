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

#[tokio::test]
#[ignore = "writes to the configured S3-compatible test bucket"]
async fn s3_commit_faults() -> Result<()> {
    for incremental in [false, true] {
        let prefix = s3_test_prefix();
        let faults = Faults::default();
        let open = || -> Result<Database> {
            let store = AmazonS3Builder::from_env()
                .with_http_connector(faults.clone())
                .with_retry(RetryConfig {
                    max_retries: 1,
                    ..Default::default()
                })
                .build()?;
            Ok(Database::new(Arc::new(store), prefix.clone(), KEY))
        };
        let db = open()?;
        let db = if incremental {
            db.with_incremental_writes()
        } else {
            db
        };
        let payload_dir = if incremental { "wal" } else { "images" };
        seed(&db).await?;

        // One provider throttle before upload, then both successful PUTs lose
        // their replies. Confirming the objects must acknowledge exactly once.
        let tx = db.begin().await?;
        tx.execute("UPDATE accounts SET balance = balance + 1", ())
            .await?;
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
    let store = AmazonS3Builder::from_env()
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
    let lease = "/cluster/v2/lease";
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
    assert_eq!(grant.adopt(&db).await?.1, receipt);
    assert!(db.receipt_at(2).await?.is_none());
    Ok(())
}

#[tokio::test]
#[ignore = "writes to the configured S3-compatible test bucket"]
async fn warm_read_request_counts() -> Result<()> {
    let prefix = s3_test_prefix();
    let faults = Faults::default();
    let store = Arc::new(
        AmazonS3Builder::from_env()
            .with_http_connector(faults.clone())
            .with_retry(RetryConfig {
                max_retries: 0,
                ..Default::default()
            })
            .build()?,
    );
    let open = || Database::new(store.clone(), prefix.clone(), KEY);
    let writer = open().with_incremental_writes();
    let first = seed(&writer).await?;
    let second = writer
        .execute("UPDATE accounts SET balance = 11", ())
        .await?;
    let image = store
        .head(&prefix.child("images").child(first.id.to_string()))
        .await?
        .size as usize;
    let wal = store
        .head(&prefix.child("wal").child(second.id.to_string()))
        .await?
        .size as usize;
    assert!(wal < image);

    for (budget, warm_gets) in [
        (0, 3),
        (wal, 2),
        (image, 2),
        (image + wal - 1, 2),
        (image + wal, 1),
    ] {
        let reader = open().with_read_cache_bytes(budget);
        let before = faults.gets.load(Ordering::Relaxed);
        assert_eq!(balance(&reader).await?, 11);
        let after = faults.gets.load(Ordering::Relaxed);
        assert_eq!(after - before, 5); // Two records, one absent slot and two payloads.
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

#[tokio::test]
#[ignore = "writes to the configured S3-compatible test bucket"]
async fn checkpoint_index_restart_request_counts() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let prefix = s3_test_prefix();
    let faults = Faults::default();
    let store = Arc::new(
        AmazonS3Builder::from_env()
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
    for _ in 2..=32 {
        writer
            .execute("UPDATE accounts SET balance = balance + 1", ())
            .await?;
    }
    assert_eq!(
        balance(&open().with_checkpoint_index(dir.path())).await?,
        41
    );
    writer
        .with_incremental_writes()
        .execute("UPDATE accounts SET balance = 42", ())
        .await?;

    for (reader, expected_gets) in [(open(), 36), (open().with_checkpoint_index(dir.path()), 5)] {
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
