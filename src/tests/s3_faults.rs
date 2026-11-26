//! Inject failures into the S3 client's HTTP transport, including after real
//! successful PUTs. The client still signs requests and the store enforces conditional writes.
use super::*;
use object_store::{
    ClientOptions, RetryConfig,
    client::{
        HttpClient, HttpConnector, HttpError, HttpErrorKind, HttpRequest, HttpResponse,
        HttpService, ReqwestConnector,
    },
};
use std::{collections::VecDeque, io, sync::Mutex};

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
struct Faults(Arc<Mutex<VecDeque<Step>>>);

impl Faults {
    fn inject(&self, method: &'static str, suffix: &str, fault: Fault) {
        self.0.lock().unwrap().push_back(Step {
            method,
            suffix: suffix.into(),
            fault,
        });
    }

    fn take(&self, req: &HttpRequest) -> Option<Fault> {
        let mut steps = self.0.lock().unwrap();
        let step = steps.front()?;
        if req.method().as_str() == step.method && req.uri().path().ends_with(&step.suffix) {
            steps.pop_front().map(|step| step.fault)
        } else {
            None
        }
    }

    fn assert_consumed(&self) {
        let steps = self.0.lock().unwrap();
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
        let prefix = Path::from("clionedb-tests").child(Uuid::new_v4().to_string());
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
