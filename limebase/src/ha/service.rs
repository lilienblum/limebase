use super::*;
use crate::http::{MountedSql, authorized, unauthorized};
use axum::{
    Json, Router,
    body::Body,
    extract::{Request, State},
    http::{Method, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use consensus::Event;
use hmac::{Hmac, KeyInit, Mac};
use std::collections::HashMap;
use tokio::sync::Mutex;
use tower::ServiceExt;

type Slot = Arc<Mutex<Option<Mount>>>;

pub(super) struct Node {
    pub cfg: Config,
    pub group: Group,
    pub(super) flush: tokio::sync::Notify,
    auth: String,
    client: reqwest::Client,
    slots: Mutex<HashMap<(String, bool), Slot>>,
    pub(super) recent: crate::native_archive::RecentPoints,
    pub(super) archives: std::sync::Mutex<HashMap<String, Database>>,
}

#[derive(Clone)]
pub(super) struct View {
    pub dir: Arc<tempfile::TempDir>,
    pub cursor: MvccLogCursor,
    pub owner: Uuid,
    pub index: u64,
    pub(super) checked_through: u64,
}

#[derive(Clone)]
pub(super) struct Mount {
    term: u64,
    pub db: Database,
    router: Router,
    view: Option<View>,
}
pub(super) fn name_of(path: &str) -> Result<DatabaseName> {
    let (kind, name) = path
        .trim_start_matches('/')
        .split_once('/')
        .context("missing database name")?;
    match kind {
        "kv" => DatabaseName::kv(name),
        "sql" => name.parse(),
        _ => anyhow::bail!("invalid database kind"),
    }
}

impl Config {
    /// Start one election group and return its application and peer routes.
    pub fn router(self) -> Result<Router> {
        let n = self.peers.len() as u64;
        ensure!(
            matches!(n, 1 | 3) && (1..=n).contains(&self.id) && (1..=n).contains(&self.preferred),
            "expected one or three voters with valid IDs"
        );
        ensure!(
            !self.cluster_id.is_nil() && self.peer_secret != self.key,
            "use a distinct Raft secret and cluster ID"
        );
        crate::cluster::validate_token(&self.client_token)?;
        ensure!(
            self.interval.is_none_or(|d| !d.is_zero()) && (!self.prune || self.interval.is_some()),
            "invalid backup settings"
        );
        for (i, url) in self.peers.iter().enumerate() {
            ensure!(
                !self.peers[..i].contains(url)
                    && url.host().is_some()
                    && url.username().is_empty()
                    && url.password().is_none()
                    && url.query().is_none()
                    && url.fragment().is_none()
                    && url.path() == "/"
                    && (url.scheme() == "http"
                        || (url.scheme() == "https" && cfg!(feature = "replication-tls"))),
                "expected distinct HTTP(S) voter origins"
            );
        }
        if let Some(db) = &self.archive {
            ensure!(self.key == db.key, "mismatched archive key");
            crate::cluster::check_storage_paths(&self.directory, [(None, db)])?;
        }
        crate::open_local_store(&self.directory)?;
        let mut mac = Hmac::<sha2::Sha256>::new_from_slice(&self.peer_secret)?;
        mac.update(b"limebase/voter/v2");
        mac.update(self.cluster_id.as_bytes());
        mac.update(&self.key);
        mac.update(&serde_json::to_vec(&(
            &self.peers,
            self.preferred,
            self.archive
                .as_ref()
                .map(|a| a.storage_prefix().to_string()),
            self.databases
                .iter()
                .map(DatabaseName::as_str)
                .collect::<Vec<_>>(),
        ))?);
        let auth = hex::encode(mac.finalize().into_bytes());
        use sha2::Digest;
        let identity = sha2::Sha256::digest(format!("{auth}:{}", self.id));
        let root = &self.directory;
        let lock = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(root.join(".raft.lock"))?;
        lock.try_lock().context("voter disk already in use")?;
        for e in std::fs::read_dir(root)? {
            let e = e?;
            ensure!(
                matches!(
                    e.file_name().to_str(),
                    Some(
                        ".raft.lock"
                            | "raft.sqlite"
                            | "raft.sqlite-wal"
                            | "raft.sqlite-shm"
                            | "working"
                            | "identity"
                    )
                ),
                "Raft requires a dedicated voter directory"
            );
        }
        let mark = root.join("identity");
        if mark.try_exists()? {
            ensure!(
                std::fs::read(&mark)? == identity.as_slice() && root.join("raft.sqlite").is_file(),
                "voter identity changed or journal was lost"
            );
        }
        let journal = Journal::open(root, n, &identity)?;
        if !mark.try_exists()? {
            use std::io::Write;
            let mut f = std::fs::File::create_new(mark)?;
            f.write_all(&identity)?;
            f.sync_all()?;
            crate::local_publication::open_directory(root)?.sync_all()?;
        }
        let scratch = root.join("working");
        std::fs::create_dir_all(&scratch)?;
        for item in std::fs::read_dir(&scratch)? {
            let item = item?;
            if item.file_type()?.is_dir() && item.file_name().to_string_lossy().starts_with(".tmp")
            {
                std::fs::remove_dir_all(item.path())?;
            }
        }
        let group = Group::start(&self, journal, auth.clone(), lock)?;
        let client = reqwest::Client::builder()
            .http2_prior_knowledge()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .connect_timeout(Duration::from_secs(2))
            .build()?;
        let node = Arc::new(Node {
            cfg: self,
            group,
            flush: Default::default(),
            auth,
            client,
            slots: Mutex::default(),
            recent: Default::default(),
            archives: Default::default(),
        });
        if node.cfg.archive.is_some() {
            backup::start(&node);
        }
        Ok(Router::new()
            .route("/cluster/v1/raft/step", post(step))
            .route("/cluster/v1/raft/status", get(status))
            .fallback(route)
            .with_state(node))
    }
}

async fn status(State(node): State<Arc<Node>>, req: Request) -> Response {
    if !authorized(req.headers(), &node.cfg.client_token) {
        return unauthorized();
    }
    #[derive(serde::Serialize)]
    struct Diagnostics {
        #[serde(flatten)]
        status: consensus::Status,
        voter_lag_entries: Option<Vec<u64>>,
        archive_lag_entries: Option<u64>,
        journal_bytes: Option<u64>,
    }

    // Metadata only. A health check must not queue behind the journal writer
    // or issue any requests to a possibly stalled object store.
    let bytes = |file| tokio::fs::metadata(node.cfg.directory.join(file));
    let (db, wal) = tokio::join!(bytes("raft.sqlite"), bytes("raft.sqlite-wal"));
    let wal_bytes = match wal {
        Ok(f) => Some(f.len()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Some(0),
        Err(_) => None,
    };
    let status = *node.group.status.borrow();
    Json(Diagnostics {
        status,
        voter_lag_entries: status.ready.then(|| {
            status.matched[..node.cfg.peers.len()]
                .iter()
                .map(|&index| status.committed.saturating_sub(index))
                .collect()
        }),
        archive_lag_entries: (status.ready && node.cfg.archive.is_some()).then(|| {
            status
                .committed
                .saturating_sub(node.group.archived.load(Ordering::Acquire))
        }),
        journal_bytes: db.ok().and_then(|f| f.len().checked_add(wal_bytes?)),
    })
    .into_response()
}

async fn step(State(node): State<Arc<Node>>, req: Request) -> Response {
    if !authorized(req.headers(), &node.auth) {
        return unauthorized();
    }
    let Ok(bytes) = axum::body::to_bytes(req.into_body(), 36 * 1024 * 1024).await else {
        return StatusCode::PAYLOAD_TOO_LARGE.into_response();
    };
    let Ok(message) = consensus::parse(&bytes, node.cfg.id, node.cfg.peers.len() as u64) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    match node.group.events.try_send(Event::Peer(message)) {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(_) => StatusCode::SERVICE_UNAVAILABLE.into_response(),
    }
}

impl Node {
    pub fn scratch(&self) -> PathBuf {
        self.cfg.directory.join("working")
    }
    pub(super) async fn mount(
        self: &Arc<Self>,
        name: &DatabaseName,
        reader: bool,
        term: u64,
    ) -> Result<Mount> {
        let key = name.mount_path();
        let cell = self
            .slots
            .lock()
            .await
            .entry((key.clone(), reader))
            .or_default()
            .clone();
        let mut slot = cell.lock_owned().await;
        if let Some(m) = slot.as_mut() {
            if !reader && m.term == term {
                return Ok(m.clone());
            }
            if let Some(view) = &mut m.view {
                // Sample before checking the journal. The watch advances
                // only after persistence. At an unchanged committed index,
                // a pinned view can serve without any journal I/O.
                let through = self.group.status.borrow().committed;
                if through <= view.checked_through
                    || self
                        .group
                        .journal
                        .latest(&key)?
                        .is_some_and(|(i, _)| i == view.index)
                {
                    view.checked_through = through;
                    return Ok(m.clone());
                }
            }
        }
        // The lock and initialization survive cancellation. A second request
        // must never build another writer while a seed proposal is in flight.
        let node = self.clone();
        let name = name.clone();
        tokio::spawn(async move { node.install(name, reader, term, key, slot).await }).await?
    }

    async fn install(
        self: &Arc<Self>,
        name: DatabaseName,
        reader: bool,
        term: u64,
        key: String,
        mut slot: tokio::sync::OwnedMutexGuard<Option<Mount>>,
    ) -> Result<Mount> {
        let scratch = self.scratch();
        let journal = self.group.journal.clone();
        let path = key.clone();
        let cache = slot.as_ref().and_then(|m| m.view.clone());
        let (dir, record) =
            tokio::task::spawn_blocking(move || journal.materialize(&path, &scratch, cache))
                .await??;
        let expected = record.as_ref().and_then(|(_, m)| m.receipt);
        let (db, view) = if reader {
            let (index, meta) = record.context("replica has no committed image")?;
            let cursor = meta.cursor()?;
            let engine = crate::native_archive::replica::io::open_voter(
                dir.path(),
                cursor.offset,
                &self.cfg.key,
            )
            .await?;
            let conn = engine.connect()?;
            let actual = conn
                .latest_mvcc_commit_receipt()?
                .map(|(revision, id)| Receipt {
                    revision,
                    id: Uuid::from_bytes(id),
                });
            ensure!(
                actual == expected
                    && matches!(conn.read_mvcc_replication_log(&cursor,0)?,
                    MvccLogRead::Batch{end, bytes} if end == cursor && bytes.is_empty()),
                "replica did not recover committed prefix"
            );
            let mut db = Database::new(
                Arc::new(object_store::memory::InMemory::new()),
                "view".into(),
                self.cfg.key,
            );
            db.read_only = true;
            db.native_reader = Some(Arc::new(crate::cluster::NativeRead::cold(engine, expected)));
            (
                db,
                Some(View {
                    dir,
                    index,
                    checked_through: index,
                    cursor,
                    owner: meta.owner,
                }),
            )
        } else {
            let tracking = tracking::Tracking::new(dir.path())?;
            let db = Database::open_voter(dir.path(), self.cfg.key, tracking.clone()).await?;
            ensure!(
                db.committed_head().await? == expected,
                "voter image did not recover the committed receipt"
            );
            let owner = match &record {
                Some((_, m)) => m.owner,
                None => {
                    if let Some(remote) = self.archive(&name) {
                        ensure!(
                            remote.read_owner().await?.is_none(),
                            "archive exists, use a fresh prefix"
                        );
                    }
                    Uuid::new_v4()
                }
            };
            let primary = db
                .native_primary
                .as_ref()
                .context("missing native writer")?;
            let feed = Feed {
                tracking,
                group: self.group.clone(),
                name: key.clone(),
                owner,
                term,
                dirty: record.as_ref().is_some_and(|(_, m)| m.dirty).into(),
                cursor: Default::default(),
                _temp: dir,
            };
            primary
                .quorum
                .set(feed)
                .map_err(|_| anyhow::anyhow!("writer already attached"))?;
            primary
                .backup_source
                .set(owner)
                .map_err(|_| anyhow::anyhow!("owner already set"))?;
            if let Some((_, m)) = &record
                && primary.resume_feed(m)?
            {
                // Already installed the exact encrypted log generation.
            } else {
                primary.publish_image(record.is_none()).await?;
            }
            (db, None)
        };
        let db = db.with_query_limits(self.cfg.limits);
        let router = if name.primitive == crate::cluster::Primitive::Kv {
            let (rw, ro) = crate::http::kv::routers(db.clone(), None);
            Router::new()
                .nest(&key, rw)
                .nest(&format!("{key}-replica"), ro)
        } else {
            MountedSql::standalone(db.clone()).named_router(&name, self.cfg.client_token.clone())?
        };
        let mount = Mount {
            term,
            db,
            router,
            view,
        };
        *slot = Some(mount.clone());
        Ok(mount)
    }

    pub(super) async fn active_writer(&self, key: &str) -> Option<Database> {
        let cell = self
            .slots
            .lock()
            .await
            .get(&(key.to_owned(), false))?
            .clone();
        let slot = cell.lock().await;
        let status = *self.group.status.borrow();
        slot.as_ref()
            .filter(|m| status.ready && m.term == status.term)
            .map(|m| m.db.clone())
    }
    async fn forward(&self, request: Request, leader: u64) -> Result<Response> {
        ensure!(
            leader != 0 && !request.headers().contains_key("x-limebase-hop"),
            "leader unavailable"
        );
        let origin = &self.cfg.peers[leader as usize - 1];
        let mut url = origin.clone();
        url.set_path(request.uri().path());
        url.set_query(request.uri().query());
        let (parts, body) = request.into_parts();
        let mut headers = parts.headers;
        for name in [
            header::HOST,
            header::CONNECTION,
            header::TRANSFER_ENCODING,
            header::UPGRADE,
            header::CONTENT_LENGTH,
        ] {
            headers.remove(name);
        }
        let body = axum::body::to_bytes(body, 16 * 1024 * 1024).await?;
        let response = self
            .client
            .request(parts.method, url)
            .headers(headers)
            .header("x-limebase-hop", "1")
            .body(body)
            .send()
            .await?;
        let response: axum::http::Response<reqwest::Body> = response.into();
        Ok(response.map(Body::new))
    }
}

async fn route(State(node): State<Arc<Node>>, req: Request) -> Response {
    if !authorized(req.headers(), &node.cfg.client_token) {
        return unauthorized();
    }
    match dispatch(node, req).await {
        Ok(r) => r,
        Err(err) => {
            log::warn!("Raft request failed: {err:#}");
            (StatusCode::SERVICE_UNAVAILABLE, "database unavailable").into_response()
        }
    }
}

async fn dispatch(node: Arc<Node>, request: Request) -> Result<Response> {
    let path = request.uri().path();
    let (kind, rest, control) = if let Some(kv) = path.strip_prefix("/cluster/v1/kv/") {
        ("kv", kv, true)
    } else if let Some(sql) = path.strip_prefix("/sql/") {
        ("sql", sql, false)
    } else if let Some(kv) = path.strip_prefix("/kv/") {
        ("kv", kv, false)
    } else {
        return Ok(StatusCode::NOT_FOUND.into_response());
    };
    let (raw, action) = rest.split_once('/').unwrap_or((rest, ""));
    let replica = raw.ends_with("-replica");
    let name = name_of(&format!(
        "/{kind}/{}",
        raw.strip_suffix("-replica").unwrap_or(raw)
    ))?;
    if !node.cfg.databases.is_empty()
        && !node
            .cfg
            .databases
            .iter()
            .any(|db| db.as_str() == name.as_str())
    {
        return Ok(StatusCode::NOT_FOUND.into_response());
    }
    let control = if control {
        Some(action)
    } else if kind == "sql" {
        action.strip_prefix("cluster/v1/")
    } else {
        None
    };
    let status = *node.group.status.borrow();
    if let Some("diagnostics" | "status") = control
        && *request.method() == Method::GET
    {
        return node.diagnostics(&name).await;
    }
    if !replica && !status.ready {
        ensure!(status.leader != node.cfg.id, "electing leader");
        return node.forward(request, status.leader).await;
    }
    if !replica {
        node.group.barrier(status.term).await?;
    }
    if let Some(action) = control {
        if !replica && action == "backup" && *request.method() == Method::POST {
            return node.backup(&name, status.term).await;
        }
        return Ok(StatusCode::NOT_FOUND.into_response());
    }
    let local = replica && !status.ready;
    let opened = node.mount(&name, local, status.term).await?;
    ensure!(
        local || {
            let s = *node.group.status.borrow();
            s.ready && s.term == status.term
        },
        "leadership changed"
    );
    let mut response = opened.router.oneshot(request).await?;
    if !replica
        && response.status().is_success()
        && kind == "sql"
        && let Some(revision) = response.headers().get(crate::http::COMMIT_REVISION)
        && let Ok(rev) = revision.to_str()?.parse::<u64>()
        && let Some(stamp) = node.group.journal.point(&name.mount_path(), rev)?
    {
        response
            .headers_mut()
            .insert("x-limebase-commit-micros", stamp.into());
    }
    Ok(response)
}
