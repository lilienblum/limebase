//! Open a [`Limebase`] service once and share it with the host's HTTP listener.
//! Use [`Limebase::hyper_service`] to forward Hyper requests or
//! [`Limebase::router`] to mount the service in an Axum application.
mod cluster;
mod cursor;
mod databases;
pub(crate) mod kv;
mod peers;
mod service;
pub use crate::cluster::ClusterConfig;
pub use service::{DatabaseConfig, Limebase, LimebaseConfig};

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use crate::sql::{
    Budget,
    hrana::{dispatch_with_budget, sql_error},
};
use anyhow::Result;
use axum::{
    Extension, Json, Router,
    extract::{FromRequestParts, Request, State},
    http::{HeaderMap, StatusCode, header, request::Parts},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use libsql_hrana::proto as p;
use subtle::ConstantTimeEq;
use uuid::Uuid;

use crate::sql::{Engine, Session};

// A streaming autocommit read keeps its continuation live until the body ends.
// Another request can consume that baton immediately, exactly once.
type Sessions = Mutex<HashMap<String, (Option<Instant>, Session)>>;

fn baton_expiry() -> Instant {
    Instant::now() + Duration::from_secs(30)
}

fn live(expiry: Option<Instant>) -> bool {
    expiry.is_none_or(|deadline| deadline > Instant::now())
}
pub(crate) struct Server {
    engine: Engine,
    sessions: Arc<Sessions>,
    baton_prefix: String,
}
pub(crate) type App = Arc<Server>;
pub(crate) type Failure = (StatusCode, String);

pub(crate) const COMMIT_ID: &str = "x-limebase-commit-id";
pub(crate) const COMMIT_REVISION: &str = "x-limebase-commit-revision";
const MIN_REVISION: &str = "x-limebase-min-revision";

fn minimum_revision(headers: &HeaderMap) -> Result<Option<u64>, Failure> {
    headers
        .get(MIN_REVISION)
        .map(|value| {
            value
                .to_str()
                .ok()
                .and_then(|s| s.parse().ok())
                .ok_or((StatusCode::BAD_REQUEST, "invalid minimum revision".into()))
        })
        .transpose()
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SqlEndpoint {
    Primary,
    Replica,
}

struct StandaloneMinimum(Option<u64>);

impl<S: Send + Sync> FromRequestParts<S> for StandaloneMinimum {
    type Rejection = Failure;

    async fn from_request_parts(parts: &mut Parts, _: &S) -> Result<Self, Failure> {
        // Cluster routing already selected a source that satisfies this header.
        let Some(endpoint) = parts.extensions.get::<SqlEndpoint>() else {
            return Ok(Self(None));
        };
        if parts.headers.contains_key(cluster::EXPECTED_ARCHIVE) {
            return Err((
                StatusCode::SERVICE_UNAVAILABLE,
                "standalone SQL has no fixed archive identity".into(),
            ));
        }
        let minimum = minimum_revision(&parts.headers)?;
        if minimum.is_some() && *endpoint == SqlEndpoint::Primary {
            return Err((
                StatusCode::BAD_REQUEST,
                "minimum revision requires a replica read".into(),
            ));
        }
        Ok(Self(minimum))
    }
}

#[derive(Clone)]
pub(crate) struct MountedSql {
    sql: Router,
    replica: Router,
    source: MountedDatabase,
}

#[derive(Clone)]
enum MountedDatabase {
    Standalone(App),
    Cluster(crate::cluster::Cluster),
}

impl MountedDatabase {
    fn cluster(&self) -> Option<&crate::cluster::Cluster> {
        match self {
            Self::Standalone(_) => None,
            Self::Cluster(cluster) => Some(cluster),
        }
    }
}

impl MountedSql {
    pub(crate) fn standalone(db: crate::Database) -> Self {
        let diagnostics_db = db.clone();
        let mut replica = db.clone();
        replica.read_only = true;
        let primary = Server::new(db, String::new());
        let replica = sql_routes()
            .layer(Extension(SqlEndpoint::Replica))
            .layer(Extension(Server::new(replica, "replica.".into())));
        let sql = sql_routes()
            .layer(Extension(SqlEndpoint::Primary))
            .layer(Extension(primary.clone()))
            .nest("/cluster/v1", direct_control_routes(diagnostics_db));
        Self {
            sql,
            replica,
            source: MountedDatabase::Standalone(primary),
        }
    }

    pub(crate) fn cluster(cluster: crate::cluster::Cluster) -> Self {
        let (sql, replica) = cluster::cluster_routers(cluster.clone());
        Self {
            sql,
            replica,
            source: MountedDatabase::Cluster(cluster),
        }
    }

    pub(crate) fn named_router(
        &self,
        name: &crate::cluster::DatabaseName,
        token: String,
    ) -> Result<Router> {
        let (sql, replica) = self.authenticated_routes(token)?;
        Ok(Router::new()
            .nest(&name.mount_path(), sql)
            .nest(&format!("/sql/{}", name.replica_segment()), replica))
    }

    fn authenticated_routes(&self, token: String) -> Result<(Router, Router)> {
        crate::cluster::validate_token(&token)?;
        let token = Arc::new(token);
        let probes = Router::new()
            .route("/v2", get(|| async { StatusCode::OK }))
            .route("/v3", get(|| async { StatusCode::OK }))
            .route("/health", get(|| async { StatusCode::OK }));
        let mut sql = self
            .sql
            .clone()
            .merge(probes.clone())
            .route_layer(middleware::from_fn_with_state(token.clone(), authorize));
        let replica = self
            .replica
            .clone()
            .merge(probes)
            .route_layer(middleware::from_fn_with_state(token.clone(), authorize));
        if let Some(cluster) = self.source.cluster() {
            let standalone = cluster.single_node().then_some(token);
            sql = sql.merge(peers::database_routes(cluster.clone(), standalone));
        }
        Ok((sql, replica))
    }
}

fn direct_control_routes(diagnostics_db: crate::Database) -> Router {
    Router::new()
        .route(
            "/diagnostics",
            get(move || {
                let db = diagnostics_db.clone();
                async move {
                    let head = db
                        .committed_head()
                        .await
                        .map_err(|err| (StatusCode::SERVICE_UNAVAILABLE, err.to_string()))?;
                    Ok::<_, Failure>(Json(serde_json::json!({
                        "storage_mode": "direct",
                        "applied_revision": head.map_or(0, |r| r.revision),
                    })))
                }
            }),
        )
        .route(
            "/backup",
            post(|| async {
                (
                    StatusCode::CONFLICT,
                    "no separate backup archive is configured",
                )
            }),
        )
}

pub(crate) fn sql_routes() -> Router {
    Router::new()
        .route("/v1/pipeline", post(pipeline::<false>))
        .route("/v2/pipeline", post(pipeline::<true>))
        .route("/v1/cursor", post(cursor::cursor))
        .route("/v3/pipeline", post(pipeline::<false>))
        .route("/v3/cursor", post(cursor::cursor))
}

/// Require the configured Limebase bearer token before dispatch.
pub async fn authorize(
    State(token): State<Arc<String>>,
    headers: HeaderMap,
    req: Request,
    next: Next,
) -> Response {
    if authorized(&headers, &token) {
        next.run(req).await
    } else {
        unauthorized()
    }
}

pub(crate) fn authorized(headers: &HeaderMap, token: &str) -> bool {
    let supplied = headers
        .get(header::AUTHORIZATION)
        .and_then(|h| h.to_str().ok())
        .and_then(|s| s.split_once(' '))
        .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("bearer"));
    supplied.is_some_and(|(_, value)| bool::from(token.as_bytes().ct_eq(value.as_bytes())))
}

pub(crate) fn unauthorized() -> Response {
    (
        StatusCode::UNAUTHORIZED,
        [(header::WWW_AUTHENTICATE, "Bearer")],
    )
        .into_response()
}

impl Server {
    pub(crate) fn new(db: crate::Database, baton_prefix: String) -> App {
        let app = Arc::new(Self {
            engine: Engine::for_server(db),
            sessions: Default::default(),
            baton_prefix,
        });
        let weak = Arc::downgrade(&app);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(5)).await;
                let Some(app) = weak.upgrade() else { break };
                // Active transactions retain their own generation. Release an
                // idle tenant's private writer images with the session sweep.
                app.engine.sweep_engines();
                app.sessions
                    .lock()
                    .unwrap()
                    .retain(|_, (expiry, _)| live(*expiry));
            }
        });
        app
    }

    /// Each request chooses its read source while all batons stay in one session table.
    pub(crate) fn replica_request(
        &self,
        db: crate::Database,
        first: Option<crate::Transaction>,
        baton_prefix: &str,
    ) -> App {
        Arc::new(Self {
            engine: Engine::with_snapshot(db, first),
            sessions: self.sessions.clone(),
            baton_prefix: baton_prefix.to_owned(),
        })
    }

    fn pinned_snapshot(
        &self,
        baton: &str,
        minimum: u64,
    ) -> Result<Option<(u64, crate::Database)>, Failure> {
        let sessions = self.sessions.lock().unwrap();
        let (_, session) = sessions
            .get(baton)
            .filter(|(expiry, _)| live(*expiry))
            .ok_or((StatusCode::BAD_REQUEST, "invalid or expired baton".into()))?;
        let Some((revision, db)) = session.snapshot() else {
            return Ok(None);
        };
        if revision < minimum {
            return Err((
                StatusCode::CONFLICT,
                "open transaction predates the requested revision".into(),
            ));
        }
        Ok(Some((revision, db.clone())))
    }

    async fn at_minimum(
        self: Arc<Self>,
        baton: Option<&str>,
        minimum: StandaloneMinimum,
    ) -> Result<App, Failure> {
        let Some(minimum) = minimum.0 else {
            return Ok(self);
        };
        if let Some(baton) = baton
            && self.pinned_snapshot(baton, minimum)?.is_some()
        {
            return Ok(self);
        }
        let unavailable = || {
            (
                StatusCode::SERVICE_UNAVAILABLE,
                "no readable snapshot at the requested revision".into(),
            )
        };
        let tx = self
            .engine
            .read_snapshot()
            .await
            .map_err(|_| unavailable())?;
        if tx.receipt().revision <= minimum {
            return Err(unavailable());
        }
        Ok(self.replica_request(self.engine.db.clone(), Some(tx), &self.baton_prefix))
    }

    fn take(&self, baton: Option<String>) -> Result<Session, Failure> {
        let Some(baton) = baton else {
            return Ok(Session::default());
        };
        let invalid = || (StatusCode::BAD_REQUEST, "invalid or expired baton".into());
        self.sessions
            .lock()
            .unwrap()
            .remove(&baton)
            .filter(|(expiry, _)| live(*expiry))
            .map(|(_, s)| s)
            .ok_or_else(invalid)
    }

    fn retain_until(&self, session: Session, expiry: Option<Instant>) -> Option<String> {
        if !session.needs_baton() {
            return None;
        }
        let baton = format!("{}{}", self.baton_prefix, Uuid::new_v4());
        self.sessions
            .lock()
            .unwrap()
            .insert(baton.clone(), (expiry, session));
        Some(baton)
    }

    fn retain(&self, session: Session) -> Option<String> {
        self.retain_until(session, Some(baton_expiry()))
    }
}

async fn pipeline<const GUARD_AUTOMATIC_ROLLBACK: bool>(
    Extension(app): Extension<App>,
    minimum: StandaloneMinimum,
    Json(body): Json<p::PipelineReqBody>,
) -> Result<Response, Failure> {
    let close = matches!(body.requests.last(), Some(p::StreamRequest::Close(_)));
    if body
        .requests
        .iter()
        .rev()
        .skip(1)
        .any(|r| matches!(r, p::StreamRequest::Close(_)))
    {
        return Err((
            StatusCode::BAD_REQUEST,
            "close must end the pipeline".into(),
        ));
    }
    let mut budget = Budget::new(app.engine.query_limits());
    if let Err(err) = budget
        .charge(128)
        .and_then(|_| budget.reserve_steps(body.requests.len()))
    {
        return Ok((StatusCode::PAYLOAD_TOO_LARGE, Json(sql_error(err))).into_response());
    }
    let app = app.at_minimum(body.baton.as_deref(), minimum).await?;
    let mut session = app.take(body.baton)?;
    session.closes_with_request = close;
    if GUARD_AUTOMATIC_ROLLBACK {
        session.guard_automatic_rollback();
    }
    let mut results = Vec::new();
    for request in body.requests {
        let response = dispatch_with_budget(&app.engine, &mut session, request, &mut budget).await;
        results.push(match response {
            Ok(response) => p::StreamResult::Ok { response },
            Err(err) => p::StreamResult::Error {
                error: budget.error(err),
            },
        });
    }
    let receipt = session.take_committed_receipt();
    let baton = if close { None } else { app.retain(session) };
    Ok(with_commit_receipt(
        Json(p::PipelineRespBody {
            baton,
            base_url: None,
            results,
        }),
        receipt,
    ))
}

fn with_commit_receipt(reply: impl IntoResponse, receipt: Option<crate::Receipt>) -> Response {
    let mut reply = reply.into_response();
    if let Some(receipt) = receipt {
        reply
            .headers_mut()
            .insert(COMMIT_REVISION, receipt.revision.into());
        reply.headers_mut().insert(
            COMMIT_ID,
            receipt.id.to_string().parse().expect("UUID header"),
        );
    }
    reply
}

#[cfg(test)]
pub(crate) use kv::routers as test_kv_routers;
