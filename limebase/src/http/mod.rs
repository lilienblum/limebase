//! Open a [`Limebase`] service once and share it with the host's HTTP listener.
//! Use [`Limebase::hyper_service`] to forward Hyper requests or
//! [`Limebase::router`] to mount the service in an Axum application.
mod cluster;
mod cursor;
mod databases;
mod peers;
mod service;
pub use crate::cluster::ClusterConfig;
pub use service::{DatabaseConfig, Limebase, LimebaseConfig};

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use crate::sql::hrana::{dispatch, sql_error};
use anyhow::Result;
use axum::{
    Extension, Json, Router,
    extract::{Request, State},
    http::{HeaderMap, StatusCode, header},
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

#[derive(Clone)]
pub(crate) struct MountedSql {
    sql: Router,
    pub(crate) cluster: Option<crate::cluster::Cluster>,
}

impl MountedSql {
    pub(crate) fn standalone(db: crate::Database) -> Self {
        let diagnostics_db = db.clone();
        let mut replica = db.clone();
        replica.read_only = true;
        let sql = sql_routes()
            .layer(Extension(Server::new(db, String::new())))
            .nest(
                "/replica",
                sql_routes().layer(Extension(Server::new(replica, "replica.".into()))),
            )
            .route(
                "/cluster/v1/diagnostics",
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
                "/cluster/v1/backup",
                post(|| async {
                    (
                        StatusCode::CONFLICT,
                        "no separate backup archive is configured",
                    )
                }),
            );
        Self { sql, cluster: None }
    }

    pub(crate) fn cluster(cluster: crate::cluster::Cluster) -> Self {
        Self {
            sql: cluster::cluster_router(cluster.clone()),
            cluster: Some(cluster),
        }
    }

    pub(crate) fn router(&self, token: String) -> Result<Router> {
        crate::cluster::validate_token(&token)?;
        let token = Arc::new(token);
        let mut sql = self
            .sql
            .clone()
            .route_layer(middleware::from_fn_with_state(token.clone(), authorize));
        if let Some(cluster) = &self.cluster {
            let standalone = cluster.single_node().then_some(token);
            sql = sql.merge(peers::database_routes(cluster.clone(), standalone));
        }
        Ok(sql)
    }
}

pub(crate) fn sql_routes() -> Router {
    Router::new()
        .route("/v1/pipeline", post(pipeline::<false>))
        .route("/v2/pipeline", post(pipeline::<true>))
        .route("/v1/cursor", post(cursor::cursor))
}

pub(crate) async fn authorize(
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

fn authorized(headers: &HeaderMap, token: &str) -> bool {
    let supplied = headers
        .get(header::AUTHORIZATION)
        .and_then(|h| h.to_str().ok())
        .and_then(|s| s.split_once(' '))
        .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("bearer"));
    supplied.is_some_and(|(_, value)| bool::from(token.as_bytes().ct_eq(value.as_bytes())))
}

fn unauthorized() -> Response {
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

    fn pinned_snapshot(&self, baton: &str) -> Result<Option<(u64, crate::Database)>, Failure> {
        self.sessions
            .lock()
            .unwrap()
            .get(baton)
            .filter(|(expiry, _)| live(*expiry))
            .map(|(_, session)| {
                session
                    .snapshot()
                    .map(|(revision, db)| (revision, db.clone()))
            })
            .ok_or((StatusCode::BAD_REQUEST, "invalid or expired baton".into()))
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

async fn pipeline<const V2: bool>(
    Extension(app): Extension<App>,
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
    let mut session = app.take(body.baton)?;
    if V2 {
        session.guard_automatic_rollback();
    }
    let mut results = Vec::new();
    for request in body.requests {
        let response = dispatch(&app.engine, &mut session, request).await;
        results.push(match response {
            Ok(response) => p::StreamResult::Ok { response },
            Err(err) => p::StreamResult::Error {
                error: sql_error(err),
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
