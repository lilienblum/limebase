use anyhow::{Result, ensure};
use axum::{
    Router,
    extract::{Request, State},
    http::{Method, StatusCode},
    middleware,
    response::{IntoResponse, Response},
    routing::{any, get},
};
use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, RwLock},
};
use tokio::sync::OnceCell;
use tower_service::Service;

use super::{Limebase, LimebaseConfig, MountedSql};
use crate::{
    Database,
    cluster::{DatabaseName, Primitive, REPLICA_SUFFIX},
    http::{authorized, unauthorized},
};

struct Catalog {
    root: Database,
    primitive: Primitive,
    allowed: HashSet<String>,
    config: LimebaseConfig,
    mounts: RwLock<HashMap<String, Arc<OnceCell<Arc<Opened>>>>>,
}

struct Opened {
    router: Router,
}

impl Limebase {
    /// Open isolated named databases on first use from a shared storage handle.
    /// The credentials and storage apply to every generated mount.
    pub async fn on_demand_router(config: LimebaseConfig, root: Database) -> Result<Router> {
        let catalog = Catalog::open(config, root, Primitive::Sql, Vec::new()).await?;
        Ok(Router::new()
            .route("/ready", get(|| async { StatusCode::NO_CONTENT }))
            .fallback(dispatch)
            .with_state(catalog))
    }

    /// Serve private disk-backed KV mounts, including installed replica reads.
    pub async fn kv_router(
        config: LimebaseConfig,
        root: Database,
        allowed: Vec<DatabaseName>,
    ) -> Result<Router> {
        ensure!(
            root.native_catalog_directory.is_some(),
            "KV requires a native disk catalog"
        );
        let catalog = Catalog::open(config, root, Primitive::Kv, allowed).await?;
        Ok(Router::new()
            .route("/kv/{name}", any(dispatch))
            .route("/kv/{name}/", any(dispatch))
            .route("/kv/{name}/{*path}", any(dispatch))
            .route("/cluster/v1/kv/{name}/{*path}", any(dispatch))
            .with_state(catalog))
    }
}

impl Catalog {
    async fn open(
        config: LimebaseConfig,
        mut root: Database,
        primitive: Primitive,
        allowed: Vec<DatabaseName>,
    ) -> Result<Arc<Self>> {
        ensure!(
            config.databases.is_empty(),
            "on-demand routing requires an empty database list"
        );
        crate::cluster::validate_token(&config.client_token)?;
        config.validate()?;
        ensure!(
            !root.read_only
                && root.native_primary.is_none()
                && root.pinned_history.is_none()
                && root.replica_ready.is_none(),
            "on-demand names require a writable database store"
        );
        if let Some(logger) = &config.logger {
            root.logger = Some(logger.clone());
        }
        let catalog = Arc::new(Catalog {
            root,
            config,
            primitive,
            allowed: allowed
                .into_iter()
                .map(|name| name.as_str().to_owned())
                .collect(),
            mounts: RwLock::default(),
        });

        Ok(catalog)
    }

    fn allows(&self, name: &str) -> bool {
        self.allowed.is_empty() || self.allowed.contains(name)
    }

    fn creation_token(&self, method: &Method, path: &str, control: Option<&str>) -> Option<&str> {
        if control.is_some() {
            return None;
        }
        let client = match self.primitive {
            Primitive::Sql => {
                method == Method::POST
                    && matches!(
                        path,
                        "v1/pipeline" | "v2/pipeline" | "v1/cursor" | "v3/pipeline" | "v3/cursor"
                    )
            }
            Primitive::Kv => {
                !path.is_empty()
                    && matches!(
                        *method,
                        Method::GET | Method::HEAD | Method::PUT | Method::DELETE
                    )
            }
        };
        client.then_some(&self.config.client_token)
    }

    fn log_failure(&self, name: &DatabaseName, error: &anyhow::Error) {
        self.root.warn(
            module_path!(),
            format_args!("cannot open database {}: {error:#}", name.as_str()),
        );
    }

    fn database(&self, name: &DatabaseName) -> Database {
        let prefix = name.storage_prefix(self.root.storage_prefix());
        let mut db = match &self.root.local_store {
            Some(store) => Database::new_local(store.clone(), prefix, self.root.key),
            None => Database::new(self.root.store.clone(), prefix, self.root.key),
        }
        .with_read_cache_bytes(self.root.read_cache_bytes);
        db.query_limits = self.root.query_limits;
        db.logger.clone_from(&self.root.logger);
        self.config.prepare(&db)
    }

    async fn contains(&self, name: &DatabaseName) -> Result<bool> {
        if let Some(root) = &self.root.native_catalog_directory {
            return Ok(name
                .replica_directory(root)
                .join("data/main.db")
                .try_exists()?);
        }
        Ok(self.database(name).read_owner().await?.is_some())
    }

    async fn mount(&self, name: &DatabaseName) -> Result<Arc<Opened>> {
        let cell = self
            .mounts
            .write()
            .unwrap()
            .entry(name.as_str().to_owned())
            .or_default()
            .clone();
        let router = cell
            .get_or_try_init(|| async {
                let db = if let Some(root) = &self.root.native_catalog_directory {
                    self.config
                        .prepare(&self.root.open_native_named(root, name).await?)
                } else {
                    self.database(name)
                };
                if self.root.native_catalog_directory.is_none() {
                    db.claim_direct_storage().await?;
                }
                let token = self.config.client_token.clone();
                let router = match self.primitive {
                    Primitive::Sql => {
                        let mounted = MountedSql::standalone(db);
                        mounted.named_router(name, token)?
                    }
                    Primitive::Kv => {
                        let control = crate::http::direct_control_routes(db.clone()).route_layer(
                            middleware::from_fn_with_state(
                                Arc::new(token.clone()),
                                crate::http::authorize,
                            ),
                        );
                        let (writable, replica) = crate::http::kv::routers(db);
                        let auth =
                            middleware::from_fn_with_state(Arc::new(token), crate::http::authorize);
                        let mount = name.mount_path();
                        Router::new()
                            .nest(&mount, writable.route_layer(auth.clone()))
                            .nest(
                                &format!("{mount}{REPLICA_SUFFIX}"),
                                replica.route_layer(auth),
                            )
                            .nest(&format!("/cluster/v1/kv/{}", name.as_str()), control)
                    }
                };
                Ok::<_, anyhow::Error>(Arc::new(Opened { router }))
            })
            .await?;
        Ok(router.clone())
    }
}

async fn dispatch(State(catalog): State<Arc<Catalog>>, req: Request) -> Response {
    let uri = req.uri().path();
    let kv_control = catalog.primitive == Primitive::Kv && uri.starts_with("/cluster/v1/kv/");
    let prefix = match (catalog.primitive, kv_control) {
        (Primitive::Sql, _) => "/sql/",
        (Primitive::Kv, true) => "/cluster/v1/kv/",
        (Primitive::Kv, false) => "/kv/",
    };
    let Some(rest) = uri.strip_prefix(prefix) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let (name, path) = rest.split_once('/').unwrap_or((rest, ""));
    let control = match catalog.primitive {
        Primitive::Sql => path.strip_prefix("cluster/v1/"),
        Primitive::Kv => kv_control.then_some(path),
    };
    let replica_name = name.strip_suffix(REPLICA_SUFFIX);
    let replica = replica_name.is_some();
    let name = replica_name.unwrap_or(name);
    if replica && control.is_some() {
        return StatusCode::NOT_FOUND.into_response();
    }
    if !catalog.allows(name) {
        return StatusCode::NOT_FOUND.into_response();
    }
    if catalog.primitive == Primitive::Kv && control.is_none() {
        // Reject namespace operations and replica mutations before opening the store.
        let key_tail = path.rsplit('/').next().unwrap_or_default();
        let namespace =
            key_tail.is_empty() || key_tail == ":" || key_tail.eq_ignore_ascii_case("%3a");
        let replica_write = replica && matches!(*req.method(), Method::PUT | Method::DELETE);
        if namespace || replica_write {
            if !authorized(req.headers(), &catalog.config.client_token) {
                return unauthorized();
            }
            return if replica_write {
                (
                    StatusCode::METHOD_NOT_ALLOWED,
                    [(axum::http::header::ALLOW, "GET, HEAD")],
                )
                    .into_response()
            } else {
                StatusCode::METHOD_NOT_ALLOWED.into_response()
            };
        }
    }
    // Client protocol probes must not create an empty database.
    if catalog.primitive == Primitive::Sql
        && req.method() == Method::GET
        && matches!(path, "v2" | "v3" | "health")
    {
        return if authorized(req.headers(), &catalog.config.client_token) {
            StatusCode::OK.into_response()
        } else {
            unauthorized()
        };
    }
    let cached = catalog
        .mounts
        .read()
        .unwrap()
        .get(name)
        .and_then(|entry| entry.get())
        .cloned();
    let opened = if let Some(opened) = cached {
        opened
    } else {
        let Ok(name) = catalog.primitive.name(name) else {
            return StatusCode::BAD_REQUEST.into_response();
        };
        if let Some(token) = catalog.creation_token(req.method(), path, control) {
            if !authorized(req.headers(), token) {
                return unauthorized();
            }
        } else if !replica
            && matches!(
                (req.method(), control),
                (&Method::GET, Some("diagnostics")) | (&Method::POST, Some("backup"))
            )
        {
            let token = &catalog.config.client_token;
            if !authorized(req.headers(), token) {
                return unauthorized();
            }
            // Offline history may exist even though this process has never served the name.
            match catalog.contains(&name).await {
                Ok(true) => (),
                Ok(false) => return StatusCode::NOT_FOUND.into_response(),
                Err(error) => {
                    catalog.log_failure(&name, &error);
                    return StatusCode::SERVICE_UNAVAILABLE.into_response();
                }
            }
        } else {
            return StatusCode::NOT_FOUND.into_response();
        }
        match catalog.mount(&name).await {
            Ok(router) => router,
            Err(error) => {
                catalog.log_failure(&name, &error);
                return StatusCode::SERVICE_UNAVAILABLE.into_response();
            }
        }
    };
    opened
        .router
        .clone()
        .call(req)
        .await
        .expect("infallible database router")
}
