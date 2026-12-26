//! Share HTTP/2 connections across replication subscriptions and forwarded SQL.

use std::{
    sync::{Arc, Mutex, Weak},
    time::Duration,
};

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
    pool: Arc<Pool>,
}

struct Pool {
    primary: Arc<Client>,
    extra: Mutex<Vec<Weak<Client>>>,
    build_h2: Option<Box<dyn Fn() -> Result<Client> + Send + Sync>>,
}

// Hyper's server admits 200 streams. Reserve room for forwarded requests,
// discovery, diagnostics and reconnects alongside long-lived subscriptions.
const SUBSCRIPTIONS: usize = 100;

fn build(builder: reqwest::ClientBuilder) -> Result<Client> {
    Ok(builder
        .connect_timeout(Duration::from_secs(2))
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .build()?)
}

impl PeerTransport {
    /// Start a direct connection using bundled public CA roots for HTTPS.
    /// Hosts can add their own roots or an explicit proxy to this builder.
    pub fn direct_builder() -> reqwest::ClientBuilder {
        let builder = Client::builder().no_proxy();
        #[cfg(feature = "replication-tls")]
        let builder = {
            // Keep bundled roots scoped to this client. Other clients can use
            // the platform verifier.
            let roots = webpki_root_certs::TLS_SERVER_ROOT_CERTS
                .iter()
                .map(|certificate| {
                    reqwest::Certificate::from_der(certificate)
                        .expect("compiled-in root certificate must be valid DER")
                });
            builder.tls_backend_rustls().tls_certs_only(roots)
        };
        builder
    }

    /// Use HTTP/2 prior knowledge for directly connected peers. Plaintext
    /// HTTP/1 proxies can use [Self::from_builder].
    pub fn direct_http2() -> Result<Self> {
        Self::http2_from_builder(Self::direct_builder)
    }

    /// Maintain bidirectional gRPC subscriptions on an HTTP/2 peer pool.
    /// Use a builder with the deployment's own TLS trust roots if needed.
    pub fn http2_from_builder(
        builder: impl Fn() -> reqwest::ClientBuilder + Send + Sync + 'static,
    ) -> Result<Self> {
        let create = move || {
            build(
                builder()
                    .http2_prior_knowledge()
                    .http2_keep_alive_interval(Duration::from_secs(15))
                    .http2_keep_alive_timeout(Duration::from_secs(10)),
            )
        };
        Ok(Self {
            pool: Arc::new(Pool {
                primary: Arc::new(create()?),
                extra: Mutex::new(Vec::new()),
                build_h2: Some(Box::new(create)),
            }),
        })
    }

    pub(super) fn duplex(&self) -> bool {
        self.pool.build_h2.is_some()
    }

    // One Arc per replica mount. Ordinary requests clone the underlying
    // reqwest client without claiming another long-lived subscription.
    pub(super) fn mount(&self, replica: bool) -> Result<Arc<Client>> {
        let Some(create) = self.pool.build_h2.as_ref().filter(|_| replica) else {
            return Ok(Arc::new(self.client()));
        };
        let mut extra = self.pool.extra.lock().unwrap();
        // The pool itself owns one reference to the first client.
        if Arc::strong_count(&self.pool.primary) <= SUBSCRIPTIONS {
            return Ok(self.pool.primary.clone());
        }
        extra.retain(|slot| slot.strong_count() > 0);
        if let Some(client) = extra
            .iter()
            .filter(|slot| slot.strong_count() < SUBSCRIPTIONS)
            .find_map(Weak::upgrade)
        {
            return Ok(client);
        }
        let client = Arc::new(create()?);
        extra.push(Arc::downgrade(&client));
        Ok(client)
    }

    pub fn same_pool(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.pool, &other.pool)
    }

    pub(crate) fn client(&self) -> Client {
        self.pool.primary.as_ref().clone()
    }

    /// Clones of the transport reuse the same sockets across database mounts.
    /// Forwarded writes never follow redirects or retry.
    pub fn from_builder(builder: impl FnOnce() -> reqwest::ClientBuilder) -> Result<Self> {
        Ok(Self {
            pool: Arc::new(Pool {
                primary: Arc::new(build(builder())?),
                extra: Mutex::new(Vec::new()),
                build_h2: None,
            }),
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
