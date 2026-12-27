mod on_demand;

use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::{Arc, RwLock},
};

use anyhow::{Result, ensure};
use axum::{Router, extract::Request};
use hyper_util::service::TowerToHyperService;
use tokio::sync::Mutex;
use tower_service::Service;

use crate::{
    Database,
    cluster::{DatabaseName, validate_token},
};

use super::{
    MountedSql,
    databases::{check_named_prefixes, with_readiness},
};

/// A standalone SQL database mounted on this service.
#[derive(Clone)]
pub struct DatabaseConfig {
    name: String,
    mount: Mount,
}

#[derive(Clone)]
struct Mount {
    client_token: Option<String>,
    db: Database,
}

impl DatabaseConfig {
    pub fn new(name: impl Into<String>, database: Database) -> Self {
        Self {
            name: name.into(),
            mount: Mount {
                client_token: None,
                db: database,
            },
        }
    }

    /// Require this credential on both endpoints of the mount. A configured
    /// service-wide token cannot access this mount unless the tokens match.
    pub fn with_client_token(mut self, token: impl Into<String>) -> Self {
        self.mount.client_token = Some(token.into());
        self
    }

    /// Set the SQL resource policy for this mount.
    pub fn with_query_limits(mut self, limits: crate::sql::QueryLimits) -> Self {
        self.mount.db = self.mount.db.with_query_limits(limits);
        self
    }
}

/// Desired configuration. Edit this value before opening or reconfiguring a service.
#[derive(Clone, Default)]
pub struct LimebaseConfig {
    databases: BTreeMap<DatabaseName, Mount>,
    client_token: String,
    query_limits: Option<crate::sql::QueryLimits>,
    logger: Option<Arc<dyn log::Log>>,

    pub checkpoint_index: Option<PathBuf>,
}

impl LimebaseConfig {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_client_token(mut self, token: impl Into<String>) -> Self {
        self.client_token = token.into();
        self
    }

    /// Override SQL limits on every mount, including on-demand databases.
    pub fn with_query_limits(mut self, limits: crate::sql::QueryLimits) -> Self {
        self.query_limits = Some(limits);
        self
    }

    /// Replace all named mounts atomically. An empty list removes all mounts.
    pub fn set_databases(
        &mut self,
        databases: impl IntoIterator<Item = DatabaseConfig>,
    ) -> Result<()> {
        let mut next = BTreeMap::new();
        for database in databases {
            let name = database.name.parse::<DatabaseName>()?;
            ensure!(
                next.insert(name, database.mount).is_none(),
                "duplicate database name: {}",
                database.name
            );
        }
        self.databases = next;
        Ok(())
    }

    /// Route diagnostics for this service and its background work to the host logger.
    pub fn with_logger(mut self, logger: Arc<dyn log::Log>) -> Self {
        self.logger = Some(logger);
        self
    }

    fn validate(&self) -> Result<()> {
        for mount in self.databases.values() {
            validate_token(mount.client_token.as_ref().unwrap_or(&self.client_token))?;
        }
        if !self.client_token.is_empty() {
            validate_token(&self.client_token)?;
        }
        let mounts = &self.databases;
        check_named_prefixes(mounts.values().map(|m| &m.db))?;
        Ok(())
    }

    fn prepare(&self, db: &Database) -> Database {
        let mut db = db.clone().with_paged_checkpoints().with_cleanup_tracking();
        if let Some(limits) = self.query_limits {
            db = db.with_query_limits(limits);
        }
        if let Some(logger) = &self.logger {
            db.logger = Some(logger.clone());
        }
        let index = self.checkpoint_index.clone();
        if let Some(path) = index {
            db = db.with_checkpoint_index(path);
        }
        db
    }
}

#[derive(Default)]
struct Deployment {
    config: LimebaseConfig,
    mounts: BTreeMap<DatabaseName, MountedSql>,
}

/// An embeddable service. Every router and Hyper service observes live configuration changes.
pub struct Limebase {
    deployment: Mutex<Deployment>,
    routes: Arc<RwLock<Router>>,
}

impl Limebase {
    pub async fn open(config: LimebaseConfig) -> Result<Self> {
        let service = Self {
            deployment: Mutex::new(Deployment::default()),
            routes: Arc::new(RwLock::new(Router::new())),
        };
        service.reconfigure(config).await?;
        Ok(service)
    }

    /// Publish the desired mounts and credentials together. Removed mounts immediately
    /// stop accepting requests.
    /// Retained mounts keep their SQL sessions. Local files and archives stay available.
    pub async fn reconfigure(&self, config: LimebaseConfig) -> Result<()> {
        config.validate()?;
        let mut current = self.deployment.lock().await;
        let mut next = BTreeMap::new();
        let mut additions = Vec::new();

        for (name, spec) in &config.databases {
            if let Some(running) = current.mounts.get(name) {
                let old = &current.config.databases[name];
                ensure!(
                    can_reuse(&current.config, &config, old, spec),
                    "unmount the database before changing its storage or local settings"
                );
                next.insert(name.clone(), running.clone());
            } else {
                additions.push((name.clone(), config.prepare(&spec.db)));
            }
        }
        if !additions.is_empty() {
            // A renamed mount cannot take over the outgoing owner's archive while
            // its requests and workers may still hold write handles.
            check_named_prefixes(
                current
                    .config
                    .databases
                    .values()
                    .map(|m| &m.db)
                    .chain(additions.iter().map(|(_, db)| db)),
            )?;
            for (name, db) in additions {
                if !db.is_read_only() && db.native_primary.is_none() {
                    db.claim_direct_storage().await?;
                }
                next.insert(name, MountedSql::standalone(db));
            }
        }
        let mut routes = Router::new();
        for (name, mounted) in &next {
            let token = config.databases[name]
                .client_token
                .as_ref()
                .unwrap_or(&config.client_token);
            routes = routes.merge(mounted.named_router(name, token.clone())?);
        }
        let routes = with_readiness(routes, !next.is_empty());
        // Everything fallible is validated before publishing. Request dispatch only
        // holds the lock long enough to select the handler, including for streaming SQL.
        let previous = {
            let mut active = self.routes.write().unwrap();
            std::mem::replace(&mut *active, routes)
        };
        drop(previous);
        current.mounts = next;
        current.config = config;

        Ok(())
    }

    /// Open a native transaction on a named database.
    pub async fn begin(&self, name: &str) -> Result<crate::Transaction> {
        let key = name.parse::<DatabaseName>()?;
        let source = self
            .deployment
            .lock()
            .await
            .mounts
            .get(&key)
            .ok_or_else(|| anyhow::anyhow!("database is not mounted"))?
            .source
            .clone();
        Ok(source.engine.db.begin().await?)
    }

    /// Mount the returned router once. It tracks reconfiguration of this service.
    pub fn router(&self) -> Router {
        let routes = self.routes.clone();
        Router::new().fallback(move |req: Request| {
            let response = routes.read().unwrap().clone().call(req);
            async move { response.await.expect("infallible HTTP router") }
        })
    }

    pub fn hyper_service(&self) -> TowerToHyperService<Router> {
        TowerToHyperService::new(self.router())
    }
}

fn same_arc<T: ?Sized>(a: &Option<Arc<T>>, b: &Option<Arc<T>>) -> bool {
    match (a, b) {
        (Some(a), Some(b)) => Arc::ptr_eq(a, b),
        (None, None) => true,
        _ => false,
    }
}

fn can_reuse(before: &LimebaseConfig, after: &LimebaseConfig, old: &Mount, new: &Mount) -> bool {
    old.db.shares_store_with(&new.db)
        && old.db.prefix == new.db.prefix
        && old.db.key == new.db.key
        && old.db.read_only == new.db.read_only
        && before.query_limits.unwrap_or(old.db.query_limits)
            == after.query_limits.unwrap_or(new.db.query_limits)
        && old.db.read_cache_bytes == new.db.read_cache_bytes
        && same_arc(&old.db.replica_ready, &new.db.replica_ready)
        && same_arc(&old.db.pinned_history, &new.db.pinned_history)
        && same_arc(&old.db.writer_cache, &new.db.writer_cache)
        && same_arc(&old.db.checkpoint_index, &new.db.checkpoint_index)
        && before.checkpoint_index == after.checkpoint_index
        && same_arc(&before.logger, &after.logger)
        && same_arc(&old.db.logger, &new.db.logger)
}
