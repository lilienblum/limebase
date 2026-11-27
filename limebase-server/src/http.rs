use std::{
    collections::HashMap,
    sync::{Arc, Mutex, OnceLock},
    time::{Duration, Instant},
};

use anyhow::{Result, bail, ensure};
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
use tokio::sync::Semaphore;
use turso_parser::parser::Parser;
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

pub fn router(db: limebase::Database, token: String, replication_token: Option<String>) -> Router {
    let app = Server::new(db, String::new());
    let mut routes = sql_routes()
        .layer(Extension(app.clone()))
        .route_layer(middleware::from_fn_with_state(Arc::new(token), authorize));
    if !app.engine.db.is_read_only()
        && let Some(token) = replication_token
    {
        routes = routes.merge(
            Router::new()
                .route("/replication/v1/next", post(next_change))
                .with_state(app)
                .route_layer(middleware::from_fn_with_state(Arc::new(token), authorize)),
        );
    }
    routes
}

/// Serve SQL after the caller has recovered the local read replica. Until then
/// authenticated SQL requests receive HTTP 503, independently of sibling routes.
pub fn recovering_replica_router(token: String) -> (Router, impl FnOnce(&limebase::ReadReplica)) {
    let ready = Arc::new(OnceLock::<App>::new());
    let routes = sql_routes()
        .route_layer(middleware::from_fn_with_state(ready.clone(), replica_ready))
        .route_layer(middleware::from_fn_with_state(Arc::new(token), authorize));
    (routes, move |replica| {
        ready.get_or_init(|| Server::new(replica.database().clone(), String::new()));
    })
}

async fn replica_ready(
    State(ready): State<Arc<OnceLock<App>>>,
    mut req: Request,
    next: Next,
) -> Response {
    let Some(app) = ready.get() else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            "local replica is recovering",
        )
            .into_response();
    };
    req.extensions_mut().insert(app.clone());
    next.run(req).await
}

pub(crate) fn sql_routes() -> Router {
    Router::new()
        .route("/v2/pipeline", post(pipeline))
        .route("/v3/pipeline", post(pipeline))
        .route("/v3/cursor", post(cursor))
}

async fn next_change(
    State(app): State<App>,
    Json(position): Json<Option<limebase::Receipt>>,
) -> Result<Response, Failure> {
    match app.engine.db.change_after(position).await {
        Ok(Some(change)) => {
            let chunks = change.into_chunks().map(Ok::<_, std::convert::Infallible>);
            Ok(Body::from_stream(futures_util::stream::iter(chunks)).into_response())
        }
        Ok(None) => Ok(StatusCode::NO_CONTENT.into_response()),
        Err(err @ limebase::Error::Conflict(_)) => Err((StatusCode::CONFLICT, err.to_string())),
        Err(err) => Err((StatusCode::INTERNAL_SERVER_ERROR, err.to_string())),
    }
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
    pub(crate) fn new(db: limebase::Database, baton_prefix: String) -> App {
        let app = Arc::new(Self {
            engine: Engine {
                db,
                writer: Arc::new(Semaphore::new(1)),
                first_read: None,
            },
            sessions: Default::default(),
            baton_prefix,
        });
        let weak = Arc::downgrade(&app);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(5)).await;
                let Some(app) = weak.upgrade() else { break };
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
        db: limebase::Database,
        first: Option<limebase::Transaction>,
    ) -> App {
        Arc::new(Self {
            engine: Engine {
                db,
                writer: self.engine.writer.clone(),
                first_read: first.map(|tx| Mutex::new(Some(tx))),
            },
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

fn sql_error(err: anyhow::Error) -> p::Error {
    let code = match err.downcast_ref::<limebase::Error>() {
        Some(limebase::Error::ReadOnly) => "SQLITE_READONLY",
        Some(limebase::Error::Conflict(_)) => "SQLITE_BUSY",
        Some(limebase::Error::Fenced { .. }) => "WRITER_FENCED",
        Some(limebase::Error::OutcomeUnknown { .. }) => "COMMIT_OUTCOME_UNKNOWN",
        _ if err.to_string() == "database is busy" => "SQLITE_BUSY",
        _ => "SQL_ERROR",
    };
    p::Error {
        code: code.into(),
        message: err.to_string(),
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

async fn dispatch(
    engine: &Engine,
    s: &mut Session,
    request: p::StreamRequest,
) -> Result<p::StreamResponse> {
    use p::{StreamRequest as Q, StreamResponse as R};
    Ok(match request {
        Q::Close(_) => R::Close(Default::default()),
        Q::GetAutocommit(_) => R::GetAutocommit(p::GetAutocommitStreamResp {
            is_autocommit: s.autocommit(),
        }),
        Q::Execute(q) => R::Execute(p::ExecuteStreamResp {
            result: s.execute(engine, q.stmt).await?,
        }),
        Q::Batch(q) => {
            validate_batch(&q.batch)?;
            R::Batch(p::BatchStreamResp {
                result: batch(engine, s, q.batch).await,
            })
        }
        Q::StoreSql(q) => {
            ensure!(!s.stored.contains_key(&q.sql_id), "duplicate SQL ID");
            s.stored.insert(q.sql_id, q.sql);
            R::StoreSql(Default::default())
        }
        Q::CloseSql(q) => {
            s.stored.remove(&q.sql_id);
            R::CloseSql(Default::default())
        }
        Q::Describe(q) => {
            let sql = s.sql(q.sql, q.sql_id)?;
            R::Describe(p::DescribeStreamResp {
                result: s.describe(engine, sql).await?,
            })
        }
        Q::Sequence(q) => {
            let sql = s.sql(q.sql, q.sql_id)?;
            let mut parser = Parser::new(sql.as_bytes());
            let mut start = 0;
            while parser.next_cmd()?.is_some() {
                let end = parser.offset();
                s.execute(engine, p::Stmt::new(&sql[start..end], false))
                    .await?;
                start = end;
            }
            R::Sequence(Default::default())
        }
        Q::None => bail!("unknown request type"),
    })
}

fn validate_batch(batch: &p::Batch) -> Result<()> {
    // Validate every reference before any step can change the database.
    fn validate(cond: &p::BatchCond, current: usize) -> Result<()> {
        use p::BatchCond as C;
        match cond {
            C::Ok { step } | C::Error { step } => {
                ensure!((*step as usize) < current, "invalid batch step");
            }
            C::Not { cond } => validate(cond, current)?,
            C::And(list) | C::Or(list) => {
                for cond in &list.conds {
                    validate(cond, current)?;
                }
            }
            C::IsAutocommit {} => {}
            C::None => bail!("missing condition"),
        }
        Ok(())
    }

    for (index, step) in batch.steps.iter().enumerate() {
        if let Some(cond) = &step.condition {
            validate(cond, index)?;
        }
    }
    Ok(())
}

fn condition(c: &p::BatchCond, result: &p::BatchResult, autocommit: bool) -> bool {
    use p::BatchCond as C;
    match c {
        C::Ok { step } => result.step_results[*step as usize].is_some(),
        C::Error { step } => result.step_errors[*step as usize].is_some(),
        C::Not { cond } => !condition(cond, result, autocommit),
        C::And(list) => list.conds.iter().all(|c| condition(c, result, autocommit)),
        C::Or(list) => list.conds.iter().any(|c| condition(c, result, autocommit)),
        C::IsAutocommit {} => autocommit,
        C::None => unreachable!("validated batch condition"),
    }
}

async fn batch(engine: &Engine, session: &mut Session, batch: p::Batch) -> p::BatchResult {
    let mut result = p::BatchResult::default();
    for step in batch.steps {
        let run = match step.condition {
            Some(c) => condition(&c, &result, session.autocommit()),
            None => true,
        };
        let (value, error) = if run {
            match session.execute(engine, step.stmt).await {
                Ok(value) => (Some(value), None),
                Err(e) => (None, Some(sql_error(e))),
            }
        } else {
            (None, None)
        };
        result.step_results.push(value);
        result.step_errors.push(error);
    }
    result
}

async fn cursor(
    Extension(app): Extension<App>,
    Json(body): Json<p::CursorReqBody>,
) -> Result<Response, Failure> {
    validate_batch(&body.batch).map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?;
    let mut session = app.take(body.baton)?;
    let batch = batch(&app.engine, &mut session, body.batch).await;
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
