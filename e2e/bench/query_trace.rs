//! Attribute S3 calls to the benchmark's one-row SQL request. A spawned
//! election, replication, or warmup task does not inherit Tokio task-locals.
use axum::{extract::Request, middleware::Next, response::Response};
use object_store::{
    ClientOptions,
    client::{
        HttpClient, HttpConnector, HttpError, HttpRequest, HttpResponse, HttpService,
        ReqwestConnector,
    },
};

tokio::task_local!(static INDEXED_QUERY: ());

pub async fn scope(req: Request, next: Next) -> Response {
    if req.uri().path().ends_with("/replica/v1/pipeline") {
        INDEXED_QUERY.scope((), next.run(req)).await
    } else {
        next.run(req).await
    }
}

#[derive(Debug)]
pub struct QueryConnector;

impl HttpConnector for QueryConnector {
    fn connect(&self, options: &ClientOptions) -> object_store::Result<HttpClient> {
        Ok(HttpClient::new(Tagged(
            ReqwestConnector::default().connect(options)?,
        )))
    }
}

#[derive(Debug)]
struct Tagged(HttpClient);

#[async_trait::async_trait]
impl HttpService for Tagged {
    async fn call(&self, mut req: HttpRequest) -> Result<HttpResponse, HttpError> {
        if INDEXED_QUERY.try_with(|()| ()).is_ok() {
            req.headers_mut().insert(
                "x-limebase-bench-query",
                axum::http::HeaderValue::from_static("1"),
            );
        }
        self.0.execute(req).await
    }
}
