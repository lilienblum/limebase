//! One connection pool per server configuration serves replication and forwarded SQL.

use std::{sync::Arc, time::Duration};

use anyhow::{Result, ensure};
use reqwest::{Client, Url};

/// Control replies are small. A peer URL may point at a different HTTP service.
pub(crate) async fn read_control_body(reply: &mut reqwest::Response) -> Result<Vec<u8>> {
    let mut body = Vec::new();
    while let Some(chunk) = reply.chunk().await? {
        ensure!(
            body.len() + chunk.len() <= 16 * 1024,
            "oversized peer reply"
        );
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

/// HTTP configuration shared by a member's peer probes, replication, and forwarded SQL.
#[derive(Clone)]
pub struct PeerTransport {
    pool: Arc<Client>,
}

impl PeerTransport {
    /// Start a direct connection using bundled public CA roots for HTTPS.
    /// Hosts can add their own roots or an explicit proxy to this builder.
    pub fn direct_builder() -> reqwest::ClientBuilder {
        let builder = Client::builder().no_proxy();
        #[cfg(feature = "replication-tls")]
        let builder = {
            // Configure roots per client. Enabling reqwest's bundled-roots feature
            // would also change the trust policy of the host's other HTTP clients.
            let mut builder = builder.use_rustls_tls().tls_built_in_root_certs(false);
            for certificate in webpki_root_certs::TLS_SERVER_ROOT_CERTS {
                let root = reqwest::Certificate::from_der(certificate)
                    .expect("compiled-in root certificate must be valid DER");
                builder = builder.add_root_certificate(root);
            }
            builder
        };
        builder
    }

    /// Use HTTP/2 prior knowledge for directly connected peers. Plaintext
    /// HTTP/1 proxies require the default transport instead.
    pub fn direct_http2() -> Result<Self> {
        Self::from_builder(|| Self::direct_builder().http2_prior_knowledge())
    }

    pub fn same_pool(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.pool, &other.pool)
    }

    pub(crate) fn client(&self) -> Client {
        self.pool.as_ref().clone()
    }

    /// Clones of the transport reuse the same sockets across database mounts.
    /// Forwarded writes never follow redirects or retry.
    pub fn from_builder(builder: impl FnOnce() -> reqwest::ClientBuilder) -> Result<Self> {
        let client = builder()
            .connect_timeout(Duration::from_secs(2))
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .build()?;
        Ok(Self {
            pool: Arc::new(client),
        })
    }
}

pub(super) fn normalize(url: &mut Url) -> Result<()> {
    ensure!(
        matches!(url.scheme(), "http" | "https")
            && url.host().is_some()
            && url.username().is_empty()
            && url.password().is_none()
            && url.query().is_none()
            && url.fragment().is_none()
            && url.as_str().len() <= 2048,
        "cluster addresses must be HTTP(S) base URLs without credentials, queries or fragments"
    );
    ensure!(
        url.scheme() != "https" || cfg!(feature = "replication-tls"),
        "HTTPS peers require a build with TLS support"
    );
    if !url.path().ends_with('/') {
        url.path_segments_mut().expect("HTTP base URL").push("");
    }
    Ok(())
}

#[cfg(all(test, feature = "http"))]
mod tests;
