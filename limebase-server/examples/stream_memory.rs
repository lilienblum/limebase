//! Test-only HTTP/2 memory-profile endpoint. Run `python3 e2e/bench/stream-memory.py`
//! from the repository root. Its counting allocator is linked only into this
//! executable. The production library and server use their normal allocator.
use std::{
    alloc::{GlobalAlloc, Layout, System},
    collections::HashSet,
    net::SocketAddr,
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering::Relaxed},
    },
};

use anyhow::{Context, Result, ensure};
use axum::{
    Json, Router,
    extract::{ConnectInfo, Request, State},
    http::{StatusCode, Version},
    middleware::{Next, from_fn_with_state},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use limebase::{
    ClusterConfig, Database, DatabaseConfig, Limebase, LimebaseConfig, cluster::PeerTransport,
};
use object_store::local::LocalFileSystem;
use serde_json::json;

struct Measured;
static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);
fn added(n: usize) {
    let bytes = LIVE.fetch_add(n, Relaxed) + n;
    PEAK.fetch_max(bytes, Relaxed);
}

// All memory operations are forwarded to the normal process allocator. Track
// requested layouts only. Native libraries and allocator capacity are in RSS.
unsafe impl GlobalAlloc for Measured {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let p = unsafe { System.alloc(layout) };
        if !p.is_null() {
            added(layout.size());
        }
        p
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        LIVE.fetch_sub(layout.size(), Relaxed);
        unsafe { System.dealloc(ptr, layout) };
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, n: usize) -> *mut u8 {
        let p = unsafe { System.realloc(ptr, layout, n) };
        if !p.is_null() {
            if n >= layout.size() {
                added(n - layout.size());
            } else {
                LIVE.fetch_sub(layout.size() - n, Relaxed);
            }
        }
        p
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let p = unsafe { System.alloc_zeroed(layout) };
        if !p.is_null() {
            added(layout.size());
        }
        p
    }
}
#[global_allocator]
static ALLOCATOR: Measured = Measured;

#[derive(Default)]
struct Accepted {
    databases: HashSet<usize>,
    connections: HashSet<SocketAddr>,
    total: usize,
}

#[derive(Clone, Default)]
struct Probe {
    permitted: Arc<AtomicUsize>,
    accepted: Arc<Mutex<Accepted>>,
}

async fn gate_stream(State(probe): State<Probe>, req: Request, next: Next) -> Response {
    let path = req.uri().path();
    if !path.ends_with("/cluster/v1/stream") {
        return next.run(req).await;
    }
    let database = path
        .strip_prefix("/databases/t")
        .and_then(|path| path.split_once('/'))
        .and_then(|(name, _)| name.parse::<usize>().ok())
        .expect("fixture database");
    assert_eq!(req.version(), Version::HTTP_2);
    let peer = req.extensions().get::<ConnectInfo<SocketAddr>>().unwrap().0;
    if database >= probe.permitted.load(Relaxed) {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    let response = next.run(req).await;
    if response.status() == StatusCode::OK {
        let mut accepted = probe.accepted.lock().unwrap();
        accepted.databases.insert(database);
        accepted.connections.insert(peer);
        accepted.total += 1;
    }
    response
}

async fn measure(State(probe): State<Probe>) -> Json<serde_json::Value> {
    let accepted = probe.accepted.lock().unwrap();
    Json(json!({
        "live": LIVE.load(Relaxed),
        "peak": PEAK.load(Relaxed),
        "streams": accepted.databases.len(),
        "h2_connections": accepted.connections.len(),
        "subscriptions": accepted.total,
    }))
}

async fn permit(
    State(probe): State<Probe>,
    axum::extract::Path(n): axum::extract::Path<usize>,
) -> StatusCode {
    probe.permitted.store(n, Relaxed);
    StatusCode::NO_CONTENT
}

async fn reset_peak() -> StatusCode {
    PEAK.store(LIVE.load(Relaxed), Relaxed);
    StatusCode::NO_CONTENT
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let role = args.next().context("writer or replica")?;
    ensure!(
        matches!(role.as_str(), "writer" | "replica"),
        "expected writer or replica"
    );
    let dir = PathBuf::from(args.next().context("temporary workspace")?);
    let writer = args.next().context("writer URL")?.parse::<reqwest::Url>()?;
    let count = args.next().context("database count")?.parse::<usize>()?;
    let writer_addr = writer
        .socket_addrs(|| None)?
        .into_iter()
        .next()
        .context("missing writer address")?;
    ensure!(writer_addr.ip().is_loopback(), "probe requires loopback");
    let listener = tokio::net::TcpListener::bind(if role == "writer" {
        writer_addr
    } else {
        "127.0.0.1:0".parse()?
    })
    .await?;
    let addr = listener.local_addr()?;
    let mut cluster = ClusterConfig::new(
        format!("http://{addr}/").parse()?,
        dir.join(&role),
        "bench-peers",
    );
    cluster.transport = Some(PeerTransport::direct_http2()?);
    let archive = Arc::new(LocalFileSystem::new_with_prefix(dir.join("archive"))?);
    let mut config = LimebaseConfig::new()
        .with_client_token("bench-client")
        .with_cluster(cluster);
    config.set_databases((0..count).map(|i| {
        let name = format!("t{i}");
        let db = Database::new(archive.clone(), name.clone().into(), [42; 32]);
        if role == "writer" {
            DatabaseConfig::primary(name, db)
        } else {
            DatabaseConfig::replica(name, db, writer.clone())
        }
    }))?;
    let service = Limebase::open(config).await?;
    let probe = Probe::default();
    let metrics = Router::new()
        .route("/measure", get(measure))
        .route("/permit/{count}", post(permit))
        .route("/reset-peak", post(reset_peak))
        .with_state(probe.clone());
    let routes = service
        .router()
        .layer(from_fn_with_state(probe, gate_stream))
        .merge(metrics);
    println!("http://{addr}");
    axum::serve(
        listener,
        routes.into_make_service_with_connect_info::<SocketAddr>(),
    )
    .await?;
    Ok(())
}
