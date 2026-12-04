mod discovery;

use std::{
    collections::HashMap,
    io::ErrorKind,
    sync::{
        Arc, RwLock,
        atomic::{AtomicBool, Ordering},
    },
};

use anyhow::{Result, ensure};
use axum::{
    Router,
    extract::{Request, State},
    http::{Method, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
};
use tokio::sync::OnceCell;
use tower_service::Service;

use super::{Limebase, LimebaseConfig, MountedSql};
use crate::{
    Database,
    cluster::{Cluster, DatabaseName, REPLICA_SUFFIX},
    http::{authorized, unauthorized},
};

struct Catalog {
    root: Database,
    config: LimebaseConfig,
    epoch: uuid::Uuid,
    names: tokio::sync::watch::Sender<Vec<String>>,
    mounts: RwLock<HashMap<String, Arc<OnceCell<Arc<Opened>>>>>,
}

struct Opened {
    router: Router,
    member: Option<Cluster>,
    started: AtomicBool,
}

impl Limebase {
    /// Open isolated named databases on first use from a shared storage handle.
    /// The node's role, peer list, credentials and storage apply to every generated mount.
    pub async fn on_demand_router(
        mut config: LimebaseConfig,
        mut root: Database,
    ) -> Result<Router> {
        ensure!(
            config.databases.is_empty(),
            "on-demand routing requires an empty database list"
        );
        crate::cluster::validate_token(&config.client_token)?;
        config.validate()?;
        ensure!(
            !root.read_only
                && root.native_primary.is_none()
                && root.fixed_disk_lock.is_none()
                && root.pinned_history.is_none()
                && root.replica_ready.is_none(),
            "on-demand names require a writable database store"
        );
        ensure!(
            root.native_catalog_directory.is_none() || config.cluster.is_none(),
            "native local catalogs cannot participate in fixed-cluster replication"
        );
        if let Some(logger) = &config.logger {
            root.logger = Some(logger.clone());
        }
        if let Some(cluster) = config.cluster.take() {
            let cluster = cluster.with_shared_transport()?;
            cluster.validate_on_demand()?;
            config.cluster = Some(cluster);
        }
        let catalog = Arc::new(Catalog {
            root,
            config,
            epoch: uuid::Uuid::new_v4(),
            names: tokio::sync::watch::Sender::new(Vec::new()),
            mounts: RwLock::default(),
        });
        catalog.resume().await?;
        Ok(discovery::routes(&catalog)
            .route("/ready", get(|| async { StatusCode::NO_CONTENT }))
            .fallback(dispatch)
            .with_state(catalog))
    }
}

impl Catalog {
    async fn resume(&self) -> Result<()> {
        let Some(cluster) = &self.config.cluster else {
            return Ok(());
        };
        // Writers may still owe an asynchronous backup after a restart, even if no client returns.
        let entries = match std::fs::read_dir(
            cluster
                .replica_directory
                .join(crate::storage_owner::NAMED_DATABASES),
        ) {
            Ok(entries) => entries,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(e.into()),
        };
        for entry in entries {
            let entry = entry?;
            if entry.file_type()?.is_dir()
                && (DatabaseName::retained(&entry.path())?
                    || matches!(cluster.role, crate::cluster::DatabaseRole::Writer)
                        && entry.path().join("data/main.db").try_exists()?)
                && let Some(name) = entry
                    .file_name()
                    .to_str()
                    .and_then(|n| n.parse::<DatabaseName>().ok())
                && let Err(error) = self.mount(&name).await
            {
                self.log_failure(&name, &error);
            }
        }
        Ok(())
    }

    fn creation_token(&self, method: &Method, path: &str, replica: bool) -> Option<&str> {
        match (method, path, replica) {
            (
                &Method::POST,
                "v1/pipeline" | "v2/pipeline" | "v1/cursor" | "v3/pipeline" | "v3/cursor",
                _,
            ) => Some(&self.config.client_token),
            (&Method::GET, "cluster/v1/status", false)
            | (&Method::POST, "cluster/v1/stream", false) => match &self.config.cluster {
                Some(cluster) if !cluster.single_node => Some(&cluster.replication_token),
                _ => None,
            },
            _ => None,
        }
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
                let mounted = if let Some(root) = &self.root.native_catalog_directory {
                    let db = self.root.open_native_named(root, name).await?;
                    MountedSql::standalone(self.config.prepare(&db))
                } else {
                    let db = self.database(name);
                    if let Some(config) = &self.config.cluster {
                        MountedSql::cluster(Cluster::open_database(db, config, Some(name))?)
                    } else {
                        db.claim_direct_storage().await?;
                        MountedSql::standalone(db)
                    }
                };
                let router = mounted.named_router(name, self.config.client_token.clone())?;
                if self.config.cluster.as_ref().is_some_and(|c| !c.single_node) {
                    self.names
                        .send_modify(|names| names.push(name.as_str().to_owned()));
                }
                Ok::<_, anyhow::Error>(Arc::new(Opened {
                    router,
                    started: AtomicBool::new(mounted.source.cluster().is_none()),
                    member: mounted.source.cluster().cloned(),
                }))
            })
            .await?;
        Ok(router.clone())
    }
}

async fn dispatch(State(catalog): State<Arc<Catalog>>, req: Request) -> Response {
    let Some((name, path)) = req
        .uri()
        .path()
        .strip_prefix("/sql/")
        .and_then(|p| p.split_once('/'))
    else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let replica_name = name.strip_suffix(REPLICA_SUFFIX);
    let replica = replica_name.is_some();
    let name = replica_name.unwrap_or(name);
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
        let Ok(name) = name.parse::<DatabaseName>() else {
            return StatusCode::BAD_REQUEST.into_response();
        };
        if let Some(token) = catalog.creation_token(req.method(), path, replica) {
            if !authorized(req.headers(), token) {
                return unauthorized();
            }
        } else if !replica
            && matches!(
                (req.method(), path),
                (&Method::GET, "cluster/v1/diagnostics") | (&Method::POST, "cluster/v1/backup")
            )
        {
            let token = catalog
                .config
                .cluster
                .as_ref()
                .filter(|c| !c.single_node)
                .map_or(&catalog.config.client_token, |c| &c.replication_token);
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
    // Keep the mount alive if the creating client disconnects during recovery.
    // Concurrent first requests can wait on the same worker without replaying any SQL.
    if !opened.started.load(Ordering::Relaxed)
        && let Some(member) = &opened.member
        && catalog
            .creation_token(req.method(), path, replica)
            .is_some_and(|t| authorized(req.headers(), t))
        && member.wait_for_startup().await
    {
        opened.started.store(true, Ordering::Relaxed);
    }
    opened
        .router
        .clone()
        .call(req)
        .await
        .expect("infallible database router")
}
