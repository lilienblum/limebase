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
use url::Url;

use crate::{
    Database,
    cluster::{Cluster, ClusterConfig, DatabaseName, DatabaseRole, PeerTransport, validate_token},
};

use super::{
    MountedDatabase, MountedSql,
    databases::{check_named_prefixes, with_readiness},
};

/// One database and its role on this node. Peer URLs include the service mount.
#[derive(Clone)]
pub struct DatabaseConfig {
    name: String,
    mount: Mount,
}

#[derive(Clone)]
struct Mount {
    client_token: Option<String>,
    db: Database,
    role: DatabaseRole,
    peers: Vec<Url>,
}

impl DatabaseConfig {
    pub fn primary(name: impl Into<String>, database: Database) -> Self {
        Self {
            name: name.into(),
            mount: Mount {
                client_token: None,
                db: database,
                role: DatabaseRole::Writer,
                peers: Vec::new(),
            },
        }
    }

    pub fn replica(name: impl Into<String>, database: Database, primary: Url) -> Self {
        Self {
            name: name.into(),
            mount: Mount {
                client_token: None,
                db: database,
                role: DatabaseRole::Replica(primary),
                peers: Vec::new(),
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

    pub fn with_peers(mut self, peers: impl IntoIterator<Item = Url>) -> Self {
        self.mount.peers = peers.into_iter().collect();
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
    pub cluster: Option<ClusterConfig>,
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

    pub fn with_cluster(mut self, cluster: ClusterConfig) -> Self {
        self.cluster = Some(cluster);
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
        if let Some(cluster) = &self.cluster {
            ensure!(
                mounts.values().all(|m| m.db.native_primary.is_none()),
                "native local primaries cannot participate in fixed-cluster replication"
            );
            validate_token(&cluster.replication_token)?;
            if !mounts.is_empty() {
                ensure!(
                    matches!(cluster.role, DatabaseRole::Writer),
                    "configure each named database's role in the database list"
                );
                ensure!(
                    cluster.peers.is_empty(),
                    "configure peers on each named database"
                );
            }
            crate::cluster::check_storage_paths(
                &cluster.replica_directory,
                mounts.iter().map(|(name, m)| (Some(name), &m.db)),
            )?;
        } else {
            ensure!(
                mounts
                    .values()
                    .all(|m| matches!(m.role, DatabaseRole::Writer) && m.peers.is_empty()),
                "a replica or peer list requires peer configuration"
            );
        }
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
        let index = self.checkpoint_index.clone().or_else(|| {
            self.cluster
                .as_ref()
                .map(|c| c.replica_directory.join("checkpoint-index"))
        });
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
    default_transport: Option<PeerTransport>,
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
    /// stop accepting requests and their replication and backup workers are cancelled.
    /// Retained mounts keep their SQL sessions. Local files and archives stay available.
    pub async fn reconfigure(&self, config: LimebaseConfig) -> Result<()> {
        config.validate()?;
        let mut current = self.deployment.lock().await;
        let mut next = BTreeMap::new();
        let mut additions = Vec::new();
        let mut updated_peers = Vec::new();
        for (name, spec) in &config.databases {
            if let Some(running) = current.mounts.get(name) {
                let old = &current.config.databases[name];
                ensure!(
                    can_reuse(&current.config, &config, old, spec),
                    "unmount the database before changing its storage, role, transport or local settings"
                );
                if let Some(cluster) = running.source.cluster() {
                    updated_peers.push((
                        cluster.clone(),
                        cluster.validated_database_peers(spec.peers.clone())?,
                    ));
                }
                next.insert(name.clone(), running.clone());
            } else {
                additions.push((
                    name.clone(),
                    config.prepare(&spec.db),
                    spec.role.clone(),
                    spec.peers.clone(),
                ));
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
                    .chain(additions.iter().map(|(_, db, _, _)| db)),
            )?;
            if let Some(mut cluster) = config.cluster.clone() {
                if cluster.transport.is_none() {
                    if current.default_transport.is_none() {
                        current.default_transport =
                            Some(PeerTransport::from_builder(PeerTransport::direct_builder)?);
                    }
                    cluster.transport.clone_from(&current.default_transport);
                }
                for (name, db) in Cluster::open_named(additions.into_iter(), cluster)? {
                    next.insert(name, MountedSql::cluster(db));
                }
            } else {
                for (name, db, _, _) in additions {
                    if !db.is_read_only() && db.native_primary.is_none() {
                        db.claim_direct_storage().await?;
                    }
                    next.insert(name, MountedSql::standalone(db));
                }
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
        let routes = with_readiness(
            routes,
            next.values()
                .filter_map(|m| m.source.cluster().cloned())
                .collect(),
            !next.is_empty(),
        );
        let removed: Vec<_> = current
            .mounts
            .iter()
            .filter(|(name, _)| !next.contains_key(*name))
            .filter_map(|(_, mounted)| mounted.source.cluster().cloned())
            .collect();
        // Everything fallible is validated before publishing. Request dispatch only
        // holds the lock long enough to select the handler, including for streaming SQL.
        let previous = {
            let mut active = self.routes.write().unwrap();
            for (cluster, peers) in updated_peers {
                cluster.set_database_peers(peers);
                cluster
                    .rotate_replication_token(
                        &config
                            .cluster
                            .as_ref()
                            .expect("cluster configuration")
                            .replication_token,
                    )
                    .expect("prevalidated replication token");
            }
            std::mem::replace(&mut *active, routes)
        };
        drop(previous);
        current.mounts = next;
        current.config = config;
        futures_util::future::join_all(removed.iter().map(Cluster::stop_workers)).await;
        Ok(())
    }

    /// Open a native transaction on a named database. A primary uses
    /// its live Turso engine. A replica supplies a verified read-only snapshot.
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
        match source {
            MountedDatabase::Standalone(app) => Ok(app.engine.db.begin().await?),
            MountedDatabase::Cluster(cluster) => {
                cluster.wait_for_startup().await;
                match cluster.route()? {
                    crate::cluster::Route::Local { db } => Ok(db.begin().await?),
                    crate::cluster::Route::Remote(_) => cluster.begin_replica_read(0).await,
                }
            }
        }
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
    let same_node = match (&before.cluster, &after.cluster) {
        (None, None) => true,
        (Some(a), Some(b)) => {
            a.node_url == b.node_url
                && a.replica_directory == b.replica_directory
                && a.role == b.role
                && a.single_node == b.single_node
                && a.configured_only == b.configured_only
                && match (&a.transport, &b.transport) {
                    (None, None) => true,
                    (Some(a), Some(b)) => a.same_pool(b),
                    _ => false,
                }
        }
        _ => false,
    };
    same_node
        && old.role == new.role
        && old.db.shares_store_with(&new.db)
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
