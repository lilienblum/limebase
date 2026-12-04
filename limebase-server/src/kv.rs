use std::{
    collections::HashMap,
    path::PathBuf,
    sync::{Arc, Mutex},
};

use axum::{
    Json, Router,
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    middleware,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use base64::prelude::{BASE64_STANDARD, Engine as _};
use limebase::kv::{KvMode, KvStore, Reply, archive};
use object_store::path::Path as ObjectPath;
use serde_json::{Value, json};
use tokio::sync::watch;

use crate::Connection;

type Mount = watch::Receiver<Option<Result<Arc<KvStore>, String>>>;

struct Catalog {
    root: PathBuf,
    prefix: ObjectPath,
    connection: Arc<Connection>,
    backup: bool,
    allowed: Vec<String>,
    mounts: Mutex<HashMap<String, Mount>>,
}

pub(crate) fn router(
    root: PathBuf,
    prefix: ObjectPath,
    token: String,
    connection: Arc<Connection>,
    backup: bool,
    allowed: Vec<String>,
) -> Router {
    let catalog = Arc::new(Catalog {
        root,
        prefix,
        connection,
        backup,
        allowed,
        mounts: Mutex::default(),
    });
    if backup {
        let catalog = catalog.clone();
        tokio::spawn(async move {
            if let Err(error) = catalog.resume_disk_uploads().await {
                eprintln!("KV backup startup: {error:#}");
            }
        });
    }
    Router::new()
        .route("/kv/{mode}/{name}", post(single))
        .route("/kv/{mode}/{name}/", post(single))
        .route("/kv/{mode}/{name}/pipeline", post(pipeline))
        .route("/kv/{mode}/{name}/status", get(status))
        .route_layer(middleware::from_fn_with_state(
            Arc::new(token),
            limebase::http::authorize,
        ))
        .with_state(catalog)
}

impl Catalog {
    fn allows(&self, name: &str) -> bool {
        self.allowed.is_empty() || self.allowed.iter().any(|allowed| allowed == name)
    }

    async fn resume_disk_uploads(self: &Arc<Self>) -> anyhow::Result<()> {
        let entries = match std::fs::read_dir(self.root.join("kv/disk")) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(error.into()),
        };
        for entry in entries {
            let entry = match entry {
                Ok(entry) => entry,
                Err(error) => {
                    eprintln!("cannot inspect KV disk entry: {error}");
                    continue;
                }
            };
            let filename = entry.file_name();
            let Some(name) = filename
                .to_str()
                .filter(|n| limebase::is_valid_store_name(n))
            else {
                continue;
            };
            if self.allows(name)
                && let Err(error) = self.resume_store(&entry, name).await
            {
                eprintln!("KV backup startup for {name}: {error:#}");
            }
        }
        Ok(())
    }

    async fn resume_store(
        self: &Arc<Self>,
        entry: &std::fs::DirEntry,
        name: &str,
    ) -> anyhow::Result<()> {
        if entry.path().join("CURRENT").try_exists()? {
            self.open("disk", KvMode::Disk, name).await?;
        }
        Ok(())
    }

    async fn open(
        self: &Arc<Self>,
        label: &str,
        mode: KvMode,
        name: &str,
    ) -> anyhow::Result<Arc<KvStore>> {
        let identity = format!("kv/{label}/{name}");
        let mut opening = {
            let mut mounts = self.mounts.lock().unwrap();
            let mount = mounts.entry(identity.clone()).or_insert_with(|| {
                let archive = self.backup.then(|| {
                    let prefix = self.prefix.clone().join("kv").join(label).join(name);
                    self.connection.open(prefix)
                });
                let path = self.root.join(&identity);
                let key = self.connection.key;
                let catalog = self.clone();
                let (sender, receiver) = watch::channel(None);
                // One worker owns recovery even if every waiting HTTP client disconnects.
                tokio::spawn(async move {
                    let result = archive::open(mode, path, key, identity.clone(), archive)
                        .await
                        .map_err(|error| format!("{error:#}"));
                    if result.is_err() {
                        catalog.mounts.lock().unwrap().remove(&identity);
                    }
                    sender.send_replace(Some(result));
                });
                receiver
            });
            if let Some(Ok(store)) = mount.borrow().as_ref() {
                return Ok(store.clone());
            }
            mount.clone()
        };
        let ready = opening.wait_for(Option::is_some).await?;
        ready.as_ref().unwrap().clone().map_err(anyhow::Error::msg)
    }
}

type Endpoint = Path<(String, String)>;

/// Report progress only for stores that have already been opened.
async fn status(State(catalog): State<Arc<Catalog>>, Path((mode, name)): Endpoint) -> Response {
    let mounts = catalog.mounts.lock().unwrap();
    if let Some(mount) = mounts.get(&format!("kv/{mode}/{name}"))
        && let Some(Ok(store)) = mount.borrow().as_ref()
    {
        Json(json!({"confirmed_sequence":store.confirmed_sequence(), "sequence":store.sequence(), "compacted_bytes":store.compacted_bytes()}))
            .into_response()
    } else {
        StatusCode::NOT_FOUND.into_response()
    }
}

async fn single(
    State(catalog): State<Arc<Catalog>>,
    Path(path): Endpoint,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    dispatch(catalog, path, headers, body, false).await
}

async fn pipeline(
    State(catalog): State<Arc<Catalog>>,
    Path(path): Endpoint,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    dispatch(catalog, path, headers, body, true).await
}

async fn dispatch(
    catalog: Arc<Catalog>,
    (mode, name): (String, String),
    headers: HeaderMap,
    body: Value,
    pipeline: bool,
) -> Response {
    let kind = match mode.as_str() {
        "disk" => KvMode::Disk,
        "memory" => KvMode::Memory,
        _ => return StatusCode::NOT_FOUND.into_response(),
    };
    if !limebase::is_valid_store_name(&name) {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error":"invalid store name"})),
        )
            .into_response();
    }
    if !catalog.allows(&name) {
        return StatusCode::NOT_FOUND.into_response();
    }
    let Value::Array(args) = body else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error":"expected a JSON array"})),
        )
            .into_response();
    };
    if pipeline && args.len() > 1024 {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error":"pipeline exceeds 1024 commands"})),
        )
            .into_response();
    }
    let store = match catalog.open(&mode, kind, &name).await {
        Ok(store) => store,
        Err(error) => {
            eprintln!("cannot open KV store: {error:#}");
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({"error":"store unavailable"})),
            )
                .into_response();
        }
    };
    let base64 = headers
        .get("upstash-encoding")
        .is_some_and(|v| v.as_bytes().eq_ignore_ascii_case(b"base64"));
    let result = tokio::task::spawn_blocking(move || {
        let mut replies = HttpReplies::new(pipeline, if pipeline { args.len() } else { 1 });
        if pipeline {
            for command in args {
                replies.push(execute(&store, command, base64));
            }
        } else {
            replies.push(execute(&store, Value::Array(args), base64));
        }
        replies
    })
    .await;
    match result {
        Ok(replies) => replies.finish(),
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
}

struct HttpReplies {
    bytes: Vec<u8>,
    pipeline: bool,
    first: bool,
    remaining: usize,
}

impl HttpReplies {
    fn new(pipeline: bool, remaining: usize) -> Self {
        Self {
            bytes: if pipeline { vec![b'['] } else { Vec::new() },
            pipeline,
            first: true,
            remaining,
        }
    }

    fn push(&mut self, value: Value) {
        if !self.first {
            self.bytes.push(b',');
        }
        self.first = false;
        self.remaining -= 1;
        let offset = self.bytes.len();
        if serde_json::to_writer(&mut *self, &value).is_err() {
            self.bytes.truncate(offset);
            self.bytes
                .extend_from_slice(br#"{"error":"HTTP reply budget exceeded"}"#);
        }
    }

    fn finish(mut self) -> Response {
        if self.pipeline {
            self.bytes.push(b']');
        }
        (
            [(axum::http::header::CONTENT_TYPE, "application/json")],
            self.bytes,
        )
            .into_response()
    }
}

// Reserve room for a count, status, or fallback error and comma for every
// remaining command, plus the closing bracket. A large read cannot hide a write acknowledgment.
impl std::io::Write for HttpReplies {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let limit = 32 * 1024 * 1024 - self.remaining * 64 - 1;
        if self.bytes.len().saturating_add(buf.len()) > limit {
            return Err(std::io::Error::other("reply too large"));
        }
        self.bytes.extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn execute(store: &KvStore, command: Value, base64: bool) -> Value {
    let Value::Array(args) = command else {
        return json!({"error":"expected a command array"});
    };
    let mut parts = Vec::with_capacity(args.len());
    for arg in args {
        parts.push(match arg {
            Value::String(s) => s.into_bytes(),
            Value::Number(_) | Value::Bool(_) => arg.to_string().into_bytes(),
            _ => return json!({"error":"expected string, number, or boolean command argument"}),
        });
    }
    match store.command(&parts) {
        Ok(Reply::Ok) => json!({"result":"OK"}),
        Ok(Reply::Count(n)) => json!({"result":n}),
        Ok(Reply::Value(None)) => json!({"result":null}),
        Ok(Reply::Value(Some(v))) if base64 => json!({"result":BASE64_STANDARD.encode(v)}),
        Ok(Reply::Value(Some(v))) => json!({"result":String::from_utf8_lossy(&v)}),
        Err(error) => json!({"error":error.to_string()}),
    }
}
