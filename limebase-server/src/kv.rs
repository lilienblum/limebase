mod live;
mod pattern;
pub(crate) use live::{PatternSubscription, Store, Subscription};

use anyhow::{Context, ensure};
use std::{
    collections::HashMap,
    path::PathBuf,
    sync::{Arc, Mutex},
};
use subtle::ConstantTimeEq;

use axum::{
    Json, Router,
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    middleware,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use base64::prelude::{BASE64_STANDARD, Engine as _};
use limebase::{
    cluster::DatabaseName,
    kv::{KvMode, Reply, archive},
};
use object_store::path::Path as ObjectPath;
use serde_json::{Value, json};
use tokio::sync::OnceCell;

use crate::Connection;

type Mount = Arc<OnceCell<Arc<Store>>>;

pub(crate) struct Catalog {
    token: Arc<String>,
    root: PathBuf,
    prefix: ObjectPath,
    connection: Arc<Connection>,
    backup: bool,
    allowed: Vec<DatabaseName>,
    mounts: Mutex<HashMap<String, Mount>>,
}

pub(crate) fn router(
    root: PathBuf,
    prefix: ObjectPath,
    token: String,
    connection: Arc<Connection>,
    backup: bool,
    allowed: Vec<DatabaseName>,
) -> (Router, Arc<Catalog>) {
    let token = Arc::new(token);
    let catalog = Arc::new(Catalog {
        token: token.clone(),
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
    let router = Router::new()
        .route("/kv/{mode}/{name}", post(single))
        .route("/kv/{mode}/{name}/", post(single))
        .route("/kv/{mode}/{name}/pipeline", post(pipeline))
        .route("/kv/{mode}/{name}/status", get(status))
        .route("/kv/{mode}/{name}/subscribe/{channel}", post(subscribe))
        .route_layer(middleware::from_fn_with_state(
            token,
            limebase::http::authorize,
        ))
        .with_state(catalog.clone());
    (router, catalog)
}

impl Catalog {
    pub(crate) async fn authenticate(
        &self,
        username: &[u8],
        password: &[u8],
    ) -> anyhow::Result<Arc<Store>> {
        ensure!(
            bool::from(self.token.as_bytes().ct_eq(password)),
            "WRONGPASS invalid username-password pair"
        );
        let (label, name) = std::str::from_utf8(username)?
            .split_once('/')
            .context("expected mode/name")?;
        let mode = match label {
            "memory" => KvMode::Memory,
            "disk" => KvMode::Disk,
            _ => anyhow::bail!("unknown store mode"),
        };
        let name = name.parse()?;
        ensure!(self.allows(&name), "unknown store");
        self.open(label, mode, &name).await
    }

    fn allows(&self, name: &DatabaseName) -> bool {
        self.allowed.is_empty() || self.allowed.contains(name)
    }

    async fn resume_disk_uploads(&self) -> anyhow::Result<()> {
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
            let Some(name) = entry.file_name().to_str().and_then(|n| n.parse().ok()) else {
                continue;
            };
            if self.allows(&name)
                && let Err(error) = self.resume_store(&entry, &name).await
            {
                eprintln!("KV backup startup for {}: {error:#}", name.as_str());
            }
        }
        Ok(())
    }

    async fn resume_store(
        &self,
        entry: &std::fs::DirEntry,
        name: &DatabaseName,
    ) -> anyhow::Result<()> {
        if entry.path().join("CURRENT").try_exists()? {
            self.open("disk", KvMode::Disk, name).await?;
        }
        Ok(())
    }

    async fn open(
        &self,
        label: &str,
        mode: KvMode,
        name: &DatabaseName,
    ) -> anyhow::Result<Arc<Store>> {
        let identity = format!("kv/{label}/{}", name.as_str());
        let mount = self
            .mounts
            .lock()
            .unwrap()
            .entry(identity.clone())
            .or_default()
            .clone();
        let prefix = self
            .prefix
            .clone()
            .join("kv")
            .join(label)
            .join(name.as_str());
        let store = mount
            .get_or_try_init(|| async {
                archive::open(
                    mode,
                    self.root.join(&identity),
                    self.connection.key,
                    prefix.to_string(),
                    self.backup.then(|| self.connection.open(prefix)),
                )
                .await
                .map(Store::new)
            })
            .await?;
        Ok(store.clone())
    }
}

type Endpoint = Path<(String, String)>;

/// Report progress only for stores that have already been opened.
async fn status(State(catalog): State<Arc<Catalog>>, Path((mode, name)): Endpoint) -> Response {
    let mounts = catalog.mounts.lock().unwrap();
    if let Some(store) = mounts
        .get(&format!("kv/{mode}/{name}"))
        .and_then(|cell| cell.get())
    {
        Json(json!({"confirmed_sequence":store.db.confirmed_sequence(), "sequence":store.db.sequence(), "compacted_bytes":store.db.compacted_bytes()}))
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
    let Ok(name) = name.parse::<DatabaseName>() else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error":"invalid store name"})),
        )
            .into_response();
    };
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
    let cmds = if pipeline {
        args
    } else {
        vec![Value::Array(args)]
    };
    // Run adjacent ordinary commands together, amortizing the blocking pool handoff.
    let mut pending = Vec::new();
    let mut replies = HttpReplies::new(pipeline);
    for cmd in cmds {
        let parsed = arguments(cmd);
        let waits = parsed
            .as_ref()
            .ok()
            .and_then(|args| args.first())
            .is_some_and(|c| live::blocking(c));
        if waits {
            replies = match drain(&store, &mut pending, replies, base64).await {
                Ok(replies) => replies,
                Err(_) => return StatusCode::INTERNAL_SERVER_ERROR.into_response(),
            };
            replies.push(response(store.execute(parsed.unwrap()).await, base64));
        } else {
            pending.push(parsed);
        }
    }
    match drain(&store, &mut pending, replies, base64).await {
        Ok(replies) => replies.finish(),
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
}

struct HttpReplies {
    bytes: Vec<u8>,
    pipeline: bool,
    first: bool,
}

impl HttpReplies {
    fn new(pipeline: bool) -> Self {
        Self {
            bytes: if pipeline { vec![b'['] } else { Vec::new() },
            pipeline,
            first: true,
        }
    }

    fn push(&mut self, value: Value) {
        if !self.first {
            self.bytes.push(b',');
        }
        self.first = false;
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

// Stop serialization at the limit. Up to 1024 small error placeholders may follow it.
impl std::io::Write for HttpReplies {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        if self.bytes.len().saturating_add(buf.len()) > 32 * 1024 * 1024 {
            return Err(std::io::Error::other("reply too large"));
        }
        self.bytes.extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

async fn drain(
    store: &Arc<Store>,
    pending: &mut Vec<anyhow::Result<Vec<Vec<u8>>>>,
    mut replies: HttpReplies,
    base64: bool,
) -> Result<HttpReplies, tokio::task::JoinError> {
    if pending.is_empty() {
        return Ok(replies);
    }
    let commands = std::mem::take(pending);
    let store = store.clone();
    tokio::task::spawn_blocking(move || {
        for args in commands {
            replies.push(response(args.and_then(|v| store.immediate(&v)), base64));
        }
        replies
    })
    .await
}

fn arguments(command: Value) -> anyhow::Result<Vec<Vec<u8>>> {
    let Value::Array(args) = command else {
        anyhow::bail!("expected a command array")
    };
    args.into_iter()
        .map(|arg| match arg {
            Value::String(s) => Ok(s.into_bytes()),
            Value::Number(_) | Value::Bool(_) => Ok(arg.to_string().into_bytes()),
            _ => anyhow::bail!("expected string, number, or boolean command argument"),
        })
        .collect()
}

fn response(result: anyhow::Result<Reply>, base64: bool) -> Value {
    let encode = |bytes: Vec<u8>| {
        if base64 {
            BASE64_STANDARD.encode(bytes)
        } else {
            String::from_utf8_lossy(&bytes).into_owned()
        }
    };
    fn item(reply: Reply, encode: &impl Fn(Vec<u8>) -> String) -> Value {
        match reply {
            Reply::Ok => json!("OK"),
            Reply::Value(v) => json!(v.map(encode)),
            Reply::Count(n) => json!(n),
            Reply::Array(items) => json!(items.into_iter().map(encode).collect::<Vec<_>>()),
            Reply::Nested(items) => {
                Value::Array(items.into_iter().map(|r| item(r, encode)).collect())
            }
            Reply::Status(v) => json!(String::from_utf8_lossy(&v)),
            Reply::Error(e) => json!({"error":e}),
        }
    }
    match result {
        Ok(Reply::Error(e)) => json!({"error":e}),
        Ok(r) => json!({"result":item(r,&encode)}),
        Err(e) => json!({"error":e.to_string()}),
    }
}

async fn subscribe(
    State(catalog): State<Arc<Catalog>>,
    Path((label, name, channel)): Path<(String, String, String)>,
) -> Response {
    use axum::response::sse::{Event, KeepAlive, Sse};
    use futures_util::{StreamExt, stream};
    let mode = match label.as_str() {
        "disk" => KvMode::Disk,
        "memory" => KvMode::Memory,
        _ => return StatusCode::NOT_FOUND.into_response(),
    };
    let Ok(name) = name.parse() else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    if !catalog.allows(&name) {
        return StatusCode::NOT_FOUND.into_response();
    }
    // The Upstash event encoding uses a comma-delimited channel in a single SSE data line.
    if channel.contains([',', '\n', '\r']) {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let store = match catalog.open(&label, mode, &name).await {
        Ok(store) => store,
        Err(error) => {
            eprintln!("cannot open KV store: {error:#}");
            return StatusCode::SERVICE_UNAVAILABLE.into_response();
        }
    };
    let subscription = store.subscribe(channel.as_bytes());
    let first = Event::default().data(format!("subscribe,{channel},1"));
    let stream = stream::once(async move { Ok::<_, std::io::Error>(first) }).chain(
        stream::try_unfold((subscription, channel), |(mut sub, channel)| async move {
            let value = sub.recv().await.map_err(std::io::Error::other)?;
            let value = std::str::from_utf8(&value).map_err(std::io::Error::other)?;
            let value = if value.contains(['\n', '\r']) {
                serde_json::to_string(value)?
            } else {
                value.to_owned()
            };
            Ok(Some((
                Event::default().data(format!("message,{channel},{value}")),
                (sub, channel),
            )))
        }),
    );
    Sse::new(stream)
        .keep_alive(KeepAlive::default())
        .into_response()
}
