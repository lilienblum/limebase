//! Discover a fixed server roster from a trusted peer. Discovery never grants a vote.
use super::{Serve, decode_secret, encryption_key, env_setting};
use anyhow::{Context, Result, ensure};
use axum::{Router, body::Bytes, http::StatusCode, routing::post};
use hmac::{Hmac, KeyInit, Mac};
use reqwest::Url;
use sha2::Sha256;
use std::{
    fs,
    io::{Read, Write},
    path::PathBuf,
    time::Duration,
};
use uuid::Uuid;

const PATH: &str = "/cluster/v1/discovery";
const LIMIT: usize = 64 * 1024;
const TAG: usize = 32;

#[derive(serde::Serialize, serde::Deserialize)]
struct Roster {
    voters: Vec<Url>,
    preferred: Url,
    routes: Vec<String>,
}

// Only voters possess the Raft secret. A reader must never be able to
// redirect a voter's privileged traffic by signing an alternative roster.
fn credential(cluster: Uuid, reader: bool, secret: &[u8; 32]) -> Hmac<Sha256> {
    let mut ctx = Hmac::<Sha256>::new_from_slice(secret).expect("32-byte cluster secret");
    ctx.update(b"limebase/discovery/v1");
    ctx.update(cluster.as_bytes());
    ctx.update(&[u8::from(reader)]);
    Hmac::new_from_slice(&ctx.finalize().into_bytes()).expect("32-byte discovery key")
}

fn sign(key: &Hmac<Sha256>, mut bytes: Vec<u8>) -> Vec<u8> {
    let tag = key.clone().chain_update(&bytes).finalize().into_bytes();
    bytes.extend_from_slice(&tag);
    bytes
}

fn verify<'a>(key: &Hmac<Sha256>, frame: &'a [u8]) -> Result<&'a [u8]> {
    let (msg, tag) = frame.split_at(frame.len().saturating_sub(TAG));
    key.clone()
        .chain_update(msg)
        .verify_slice(tag)
        .map_err(|_| anyhow::anyhow!("invalid discovery signature"))?;
    Ok(msg)
}

// The roster is available even before the first election. A new voter
// must be able to fetch the configuration that forms the initial quorum.
pub fn advertise(args: &limebase::ha::Config, routes: &[String]) -> Result<Router> {
    let cluster = args.cluster_id;
    let reader_key = &args.key;
    let peer = args.peer_secret.as_ref();
    let reader = credential(cluster, true, reader_key);
    let voter = peer.map(|key| credential(cluster, false, key));
    let config = Bytes::from(serde_json::to_vec(&Roster {
        voters: args.peers.clone(),
        preferred: args.preferred.clone(),
        routes: routes.to_vec(),
    })?);
    let route = post(move |body: Bytes| {
        let (reader, voter, config) = (reader.clone(), voter.clone(), config.clone());
        async move {
            let denied = StatusCode::UNAUTHORIZED;
            if body.len() != 16 + TAG {
                return Err(denied);
            }
            let key = if verify(&reader, &body).is_ok() {
                &reader
            } else {
                let key = voter.as_ref().ok_or(denied)?;
                verify(key, &body).map_err(|_| denied)?;
                key
            };
            let mut response = body[..16].to_vec();
            response.extend_from_slice(&config);
            Ok(sign(key, response))
        }
    })
    .layer(axum::extract::DefaultBodyLimit::max(16 + TAG));
    Ok(Router::new().route(PATH, route))
}

pub struct Cache {
    path: PathBuf,
    frame: Vec<u8>,
}
impl Cache {
    pub fn persist(self) -> Result<()> {
        // The router now owns the directory lock and has checked the identity.
        let mut file = tempfile::NamedTempFile::new_in(self.path.parent().unwrap())?;
        file.write_all(&self.frame)?;
        file.as_file().sync_all()?;
        file.persist(self.path)?;
        Ok(())
    }
}

async fn fetch(client: &reqwest::Client, seed: &Url, key: &Hmac<Sha256>) -> Result<Vec<u8>> {
    let nonce = Uuid::new_v4();
    let mut response = client
        .post(seed.join(PATH)?)
        .body(sign(key, nonce.as_bytes().to_vec()))
        .send()
        .await?
        .error_for_status()?;
    let mut frame = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        ensure!(
            frame.len() + chunk.len() <= LIMIT,
            "oversized discovery response"
        );
        frame.extend_from_slice(&chunk);
    }
    ensure!(
        verify(key, &frame)?.starts_with(nonce.as_bytes()),
        "stale discovery response"
    );
    Ok(frame)
}

fn unavailable(error: &reqwest::Error) -> bool {
    // fetch only reads raw chunks. A decode error here means the HTTP body
    // was interrupted. Signature and roster checks use separate errors.
    error.is_request()
        || error.is_timeout()
        || error.is_decode()
        || matches!(
            error.status(),
            Some(
                StatusCode::BAD_GATEWAY
                    | StatusCode::SERVICE_UNAVAILABLE
                    | StatusCode::GATEWAY_TIMEOUT
            )
        )
}

pub async fn resolve(args: &mut Serve) -> Result<Option<Cache>> {
    if args.join.is_empty() {
        return Ok(None);
    }
    let cluster = args
        .cluster_id
        .as_deref()
        .context("missing cluster ID")?
        .parse()?;
    let (dir, secret) = if args.read_replica {
        ("limebase-reader", encryption_key()?)
    } else {
        ensure!(args.address.is_some(), "a joining voter needs --address");
        let name = "LIMEBASE_RAFT_TOKEN";
        ("limebase-raft", decode_secret(name, &env_setting(name)?)?)
    };
    let key = credential(cluster, args.read_replica, &secret);
    let path = args
        .dir
        .clone()
        .unwrap_or_else(|| dir.into())
        .join("working/discovery");
    for url in &args.join {
        ensure!(
            url.host().is_some()
                && url.username().is_empty()
                && url.password().is_none()
                && url.path() == "/"
                && url.query().is_none()
                && url.fragment().is_none()
                && (url.scheme() == "http"
                    || (cfg!(feature = "replication-tls") && url.scheme() == "https")),
            "--join requires an HTTP(S) origin"
        );
    }
    let client = super::tools::http_builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(Duration::from_secs(2))
        .timeout(Duration::from_secs(5))
        .build()?;
    let mut online = None;
    let mut unreachable = None;
    let mut rejected = None;
    for seed in &args.join {
        match fetch(&client, seed, &key).await {
            Ok(bytes) => {
                online = Some(bytes);
                break;
            }
            Err(e) if e.downcast_ref::<reqwest::Error>().is_some_and(unavailable) => {
                unreachable = Some(e);
            }
            Err(e) => rejected = Some(e),
        }
    }
    let fresh = online.is_some();
    let frame = match online {
        Some(bytes) => bytes,
        None => {
            // An explicit rejection or invalid signature must never be
            // hidden by a roster from a previous successful start.
            if let Some(error) = rejected {
                return Err(error.context("could not discover cluster from --join"));
            }
            let e = unreachable.context("missing discovery seed")?;
            let mut bytes = Vec::new();
            let Ok(file) = fs::File::open(&path) else {
                return Err(e.context("could not discover cluster from --join"));
            };
            file.take(LIMIT as u64 + 1).read_to_end(&mut bytes)?;
            eprintln!("Discovery failed ({e}), checking cached roster");
            bytes
        }
    };
    ensure!(
        frame.len() > 16 + TAG && frame.len() <= LIMIT,
        "invalid discovery response"
    );
    let config: Roster = serde_json::from_slice(&verify(&key, &frame)?[16..])?;
    ensure!(
        matches!(config.voters.len(), 1 | 3) && (args.read_replica || config.voters.len() == 3),
        "invalid discovery roster"
    );
    args.voter = config.voters;
    args.preferred_leader = Some(config.preferred);
    args.voter_route = config.routes;
    Ok(fresh.then_some(Cache { path, frame }))
}
