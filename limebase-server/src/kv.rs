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
use limebase::{
    cluster::DatabaseName,
    kv::{KvMode, KvStore, Reply, archive},
};
use object_store::path::Path as ObjectPath;
use serde_json::{Value, json};
use tokio::sync::OnceCell;

use crate::Connection;

type Mount = Arc<OnceCell<Arc<KvStore>>>;

struct Catalog {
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
    ) -> anyhow::Result<Arc<KvStore>> {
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
            .get_or_try_init(|| {
                archive::open(
                    mode,
                    self.root.join(&identity),
                    self.connection.key,
                    prefix.to_string(),
                    self.backup.then(|| self.connection.open(prefix)),
                )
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
        if pipeline {
            Value::Array(
                args.into_iter()
                    .map(|v| execute(&store, v, base64))
                    .collect(),
            )
        } else {
            execute(&store, Value::Array(args), base64)
        }
    })
    .await;
    match result {
        Ok(result) => Json(result).into_response(),
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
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
