//! Open a [`Limebase`] service once and share it with the host's HTTP listener.
//! Use [`Limebase::hyper_service`] to forward Hyper requests or
//! [`Limebase::router`] to mount the service in an Axum application.
mod cluster;
mod databases;
mod peers;
mod service;
pub use service::{ClusterConfig, Limebase, LimebaseConfig};

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use crate::sql::hrana::{Batch, dispatch, sql_error};
use anyhow::Result;
use axum::{
    Extension, Json, Router,
    body::Body,
    extract::{Request, State},
    http::{HeaderMap, StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::post,
};
use libsql_hrana::proto as p;
use subtle::ConstantTimeEq;
use uuid::Uuid;

use crate::sql::{Engine, Session};

type Sessions = Mutex<HashMap<String, (Instant, Session)>>;
pub(crate) struct Server {
    engine: Engine,
    sessions: Arc<Sessions>,
    baton_prefix: String,
}
pub(crate) type App = Arc<Server>;
pub(crate) type Failure = (StatusCode, String);

pub(crate) const COMMIT_REVISION: &str = "x-limebase-commit-revision";

fn standalone_router(db: crate::Database, token: String) -> Router {
    let app = Server::new(db, String::new());
    sql_routes()
        .layer(Extension(app))
        .route_layer(middleware::from_fn_with_state(Arc::new(token), authorize))
}

pub(crate) fn sql_routes() -> Router {
    Router::new()
        .route("/v1/pipeline", post(pipeline))
        .route("/v1/cursor", post(cursor))
}

pub(crate) async fn authorize(
    State(token): State<Arc<String>>,
    headers: HeaderMap,
    req: Request,
    next: Next,
) -> Response {
    let supplied = headers
        .get(header::AUTHORIZATION)
        .and_then(|h| h.to_str().ok())
        .and_then(|s| s.split_once(' '))
        .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("bearer"));
    if supplied.is_some_and(|(_, value)| bool::from(token.as_bytes().ct_eq(value.as_bytes()))) {
        next.run(req).await
    } else {
        (
            StatusCode::UNAUTHORIZED,
            [(header::WWW_AUTHENTICATE, "Bearer")],
        )
            .into_response()
    }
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
                app.engine.sweep_warm_writer();
                app.sessions
                    .lock()
                    .unwrap()
                    .retain(|_, (expiry, _)| *expiry > Instant::now());
            }
        });
        app
    }

    /// Each request chooses its read source while all batons stay in one session table.
    pub(crate) fn replica_request(
        &self,
        db: crate::Database,
        first: Option<crate::Transaction>,
    ) -> App {
        Arc::new(Self {
            engine: Engine::with_snapshot(db, first),
            sessions: self.sessions.clone(),
            baton_prefix: self.baton_prefix.clone(),
        })
    }

    pub(crate) fn pinned_revision(&self, baton: &str) -> Result<Option<u64>, Failure> {
        self.sessions
            .lock()
            .unwrap()
            .get(baton)
            .filter(|(expiry, _)| *expiry > Instant::now())
            .map(|(_, session)| session.snapshot_revision())
            .ok_or((StatusCode::BAD_REQUEST, "invalid or expired baton".into()))
    }

    fn take(&self, baton: Option<String>) -> Result<Session, Failure> {
        let Some(baton) = baton else {
            return Ok(Session::default());
        };
        self.sessions
            .lock()
            .unwrap()
            .remove(&baton)
            .filter(|(expiry, _)| *expiry > Instant::now())
            .map(|(_, s)| s)
            .ok_or((StatusCode::BAD_REQUEST, "invalid or expired baton".into()))
    }

    fn retain(&self, session: Session) -> Option<String> {
        if session.autocommit() && session.stored.is_empty() {
            return None;
        }
        let baton = format!("{}{}", self.baton_prefix, Uuid::new_v4());
        self.sessions.lock().unwrap().insert(
            baton.clone(),
            (Instant::now() + Duration::from_secs(30), session),
        );
        Some(baton)
    }
}

async fn pipeline(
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
    let mut results = Vec::new();
    for request in body.requests {
        results.push(match dispatch(&app.engine, &mut session, request).await {
            Ok(response) => p::StreamResult::Ok { response },
            Err(err) => p::StreamResult::Error {
                error: sql_error(err),
            },
        });
    }
    let revision = session.committed_revision.take();
    let baton = if close { None } else { app.retain(session) };
    Ok(with_revision(
        Json(p::PipelineRespBody {
            baton,
            base_url: None,
            results,
        }),
        revision,
    ))
}

fn with_revision(reply: impl IntoResponse, revision: Option<u64>) -> Response {
    let mut reply = reply.into_response();
    if let Some(revision) = revision {
        reply.headers_mut().insert(COMMIT_REVISION, revision.into());
    }
    reply
}

async fn cursor(
    Extension(app): Extension<App>,
    Json(body): Json<p::CursorReqBody>,
) -> Result<Response, Failure> {
    let batch = Batch::new(body.batch).map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?;
    let mut session = app.take(body.baton)?;
    let batch = batch.execute(&app.engine, &mut session).await;
    let mut body = Vec::new();
    let mut line = |value: serde_json::Value| {
        serde_json::to_writer(&mut body, &value).expect("writing JSON to Vec");
        body.push(b'\n');
    };
    let revision = session.committed_revision.take();
    line(serde_json::json!({"baton":app.retain(session), "base_url":null}));
    for (step, (result, err)) in batch
        .step_results
        .into_iter()
        .zip(batch.step_errors)
        .enumerate()
    {
        if let Some(result) = result {
            line(serde_json::json!({"type":"step_begin","step":step,"cols":result.cols}));
            for row in result.rows {
                line(serde_json::json!({"type":"row","row":row}));
            }
            line(
                serde_json::json!({"type":"step_end","affected_row_count":result.affected_row_count,"last_insert_rowid":result.last_insert_rowid.map(|n| n.to_string())}),
            );
        } else if let Some(error) = err {
            line(serde_json::json!({"type":"step_error","step":step,"error":error}));
        }
    }
    Ok(with_revision(
        (
            [(header::CONTENT_TYPE, "application/x-ndjson")],
            Body::from(body),
        ),
        revision,
    ))
}
