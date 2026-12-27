//! Create a shared object storage client from the embedding application's settings.
use object_store::{
    ClientOptions, Result,
    aws::{AmazonS3, AmazonS3Builder, AwsCredentialProvider},
    client::{HttpClient, HttpConnector},
};

#[derive(Debug)]
struct SuppliedClient(HttpClient);

impl HttpConnector for SuppliedClient {
    fn connect(&self, _: &ClientOptions) -> Result<HttpClient> {
        Ok(self.0.clone())
    }
}

/// Build a store for [`crate::Database::new`]. Supply the bucket's region, or
/// `auto` for R2. Passing `None` for the endpoint selects the regional AWS URL.
/// The host owns credential refresh and the HTTP client's TLS, proxy and timeout settings.
pub fn s3_store(
    bucket: &str,
    region: &str,
    endpoint: Option<&str>,
    credentials: AwsCredentialProvider,
    http: HttpClient,
) -> Result<AmazonS3> {
    s3_store_builder(bucket, region, endpoint, credentials, http).build()
}

/// Configure the storage endpoint and host-owned client before applying additional
/// provider settings, such as virtual-hosted addressing.
pub fn s3_store_builder(
    bucket: &str,
    region: &str,
    endpoint: Option<&str>,
    credentials: AwsCredentialProvider,
    http: HttpClient,
) -> AmazonS3Builder {
    // AWS supports DeleteObjects. Custom endpoints may only accept single deletes.
    let mut builder = AmazonS3Builder::new()
        .with_disable_bulk_delete(endpoint.is_some())
        .with_bucket_name(bucket)
        .with_region(region)
        .with_credentials(credentials)
        .with_http_connector(SuppliedClient(http));
    if let Some(endpoint) = endpoint {
        builder = builder.with_endpoint(endpoint);
    }
    builder
}
