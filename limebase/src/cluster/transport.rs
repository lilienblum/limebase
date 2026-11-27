//! Construct peer and forwarded-SQL HTTP clients with distinct timeouts.

use std::time::Duration;

use anyhow::Result;
use reqwest::Client;

/// HTTP configuration shared by a member's peer probes, replication, and forwarded SQL.
#[derive(Clone)]
pub struct PeerTransport {
    pub(super) control: Client,
    pub(super) sql: Client,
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

    /// Build both clients from host-supplied settings. Forwarded writes must never
    /// follow redirects or retry, even if the host configured other HTTP defaults.
    pub fn from_builder(builder: impl Fn() -> reqwest::ClientBuilder) -> Result<Self> {
        let peer = || {
            builder()
                .connect_timeout(Duration::from_secs(2))
                .redirect(reqwest::redirect::Policy::none())
                .retry(reqwest::retry::never())
        };
        Ok(Self {
            control: peer().read_timeout(Duration::from_secs(60)).build()?,
            // A SQL query can produce its first response byte only after committing.
            sql: peer().build()?,
        })
    }
}
