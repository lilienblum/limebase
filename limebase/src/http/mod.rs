//! Open a [`Limebase`] service once and share it with the host's HTTP listener.
//! Use [`Limebase::hyper_service`] to forward Hyper requests or
//! [`Limebase::router`] to mount the service in an Axum application.
mod cluster;
mod cursor;
mod databases;
mod peers;
mod service;
#[cfg(test)]
mod tests;
pub use crate::cluster::ClusterConfig;
pub use service::{Limebase, LimebaseConfig};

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
    routing::post,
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
const DURABILITY: &str = "x-limebase-durability";

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(super) enum WritePolicy {
    #[default]
    Default,
    BucketHeader,
    DurableUrl,
}

impl WritePolicy {
    pub(super) fn from_headers(headers: &HeaderMap, durable_url: bool) -> Result<Self, Failure> {
        let mut values = headers.get_all(DURABILITY).iter();
        let value = values.next().map(|h| h.as_bytes());
        if values.next().is_none() {
            match (durable_url, value) {
                (true, None | Some(b"bucket")) => return Ok(Self::DurableUrl),
                (false, None | Some(b"local")) => return Ok(Self::Default),
                (false, Some(b"bucket")) => return Ok(Self::BucketHeader),
                _ => {}
            }
        }
        Err((
            StatusCode::BAD_REQUEST,
            "invalid durability for this connection URL".into(),
        ))
    }

    async fn confirmation_error(
        self,
        db: &crate::Database,
        receipt: Option<crate::Receipt>,
    ) -> Option<Response> {
        let receipt = receipt?;
        if self == Self::Default || !db.has_local_commits() {
            return None;
        }
        // The outbox advances only through contiguous, verified commits from this writer.
        let confirms = |tip: crate::Receipt| tip == receipt || tip.revision > receipt.revision;
        let synced = tokio::time::timeout(
            Duration::from_secs(30),
            db.wait_for_bucket_revision(receipt.revision),
        )
        .await;
        if matches!(synced, Ok(Ok(tip)) if confirms(tip))
            || db.synced_local_position().is_some_and(confirms)
        {
            return None;
        }
        Some(with_commit_receipt(
            (
                StatusCode::SERVICE_UNAVAILABLE,
                "local commit succeeded. Bucket confirmation is unavailable. Check the transaction before retrying.",
            ),
            Some(receipt),
        ))
    }
}

fn standalone_router(db: crate::Database, token: String) -> Router {
    // Direct writes publish to the configured authority before returning. A
    // managed writer or replica needs the cluster router to select the leader.
    let authoritative =
        !db.is_read_only() && db.writer_epoch.is_none() && db.pinned_history.is_none();
    let mut routes = sql_routes();
    if authoritative {
        routes = routes.nest(
            "/durable",
            sql_routes().route_layer(middleware::from_fn(
                |mut request: Request, next: Next| async move {
                    let policy = WritePolicy::from_headers(request.headers(), true)?;
                    request.extensions_mut().insert(policy);
                    Ok::<_, Failure>(next.run(request).await)
                },
            )),
        );
    }
    let app = Server::new(db, String::new());
    routes
        .layer(Extension(app))
        .route_layer(middleware::from_fn_with_state(Arc::new(token), authorize))
}

pub(crate) fn sql_routes() -> Router {
    Router::new()
        .route("/v1/pipeline", post(pipeline))
        .route("/v1/cursor", post(cursor::cursor))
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
            .filter(|(expiry, _)| live(*expiry))
            .map(|(_, session)| session.snapshot_revision())
            .ok_or((StatusCode::BAD_REQUEST, "invalid or expired baton".into()))
    }

    fn take(&self, baton: Option<String>, policy: WritePolicy) -> Result<Session, Failure> {
        let Some(baton) = baton else {
            return Ok(Session::default());
        };
        let invalid = || (StatusCode::BAD_REQUEST, "invalid or expired baton".into());
        let suffix = baton.strip_prefix(&self.baton_prefix).ok_or_else(invalid)?;
        if suffix.starts_with("durable.") != (policy == WritePolicy::DurableUrl) {
            return Err(invalid());
        }
        self.sessions
            .lock()
            .unwrap()
            .remove(&baton)
            .filter(|(expiry, _)| live(*expiry))
            .map(|(_, s)| s)
            .ok_or_else(invalid)
    }

    fn retain_until(
        &self,
        session: Session,
        expiry: Option<Instant>,
        policy: WritePolicy,
    ) -> Option<String> {
        if session.autocommit() && session.stored.is_empty() {
            return None;
        }
        let profile = if policy == WritePolicy::DurableUrl {
            "durable."
        } else {
            ""
        };
        let baton = format!("{}{profile}{}", self.baton_prefix, Uuid::new_v4());
        self.sessions
            .lock()
            .unwrap()
            .insert(baton.clone(), (expiry, session));
        Some(baton)
    }

    fn retain(&self, session: Session, policy: WritePolicy) -> Option<String> {
        self.retain_until(session, Some(baton_expiry()), policy)
    }
}

async fn pipeline(
    Extension(app): Extension<App>,
    head: Option<Extension<crate::snapshot::RoutedHead>>,
    policy: Option<Extension<WritePolicy>>,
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
    let mut head = head.filter(|_| body.baton.is_none());
    let policy = policy.map(|Extension(policy)| policy).unwrap_or_default();
    let mut session = app.take(body.baton, policy)?;
    let mut results = Vec::new();
    for request in body.requests {
        // The route's observation belongs only to this request's first
        // operation. Even a failed or skipped write consumes it.
        let response = match (head.take(), request) {
            (Some(Extension(head)), p::StreamRequest::Execute(q)) => session
                .execute_at(&app.engine, q.stmt, Some(&head))
                .await
                .map(|result| p::StreamResponse::Execute(p::ExecuteStreamResp { result })),
            (_, request) => dispatch(&app.engine, &mut session, request).await,
        };
        results.push(match response {
            Ok(response) => p::StreamResult::Ok { response },
            Err(err) => p::StreamResult::Error {
                error: sql_error(err),
            },
        });
    }
    let receipt = session.take_committed_receipt();
    if let Some(error) = policy.confirmation_error(&app.engine.db, receipt).await {
        return Ok(error);
    }
    let baton = if close {
        None
    } else {
        app.retain(session, policy)
    };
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
