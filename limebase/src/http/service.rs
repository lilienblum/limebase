use std::{
    collections::{BTreeMap, BTreeSet, btree_map::Entry},
    path::{Path, PathBuf},
    time::Duration,
};

use anyhow::{Context, Result, bail, ensure};
use axum::Router;
use hyper_util::service::TowerToHyperService;
use url::Url;

use crate::{
    Database,
    cluster::{
        Cluster, CommitDurability, DatabaseName, MemberConfig, PeerTransport, validate_token,
    },
};

use super::databases::{check_named_prefixes, local_directory, named_cluster_router};

/// Peer settings for a clustered service. The advertised URL includes the host application's mount.
pub struct ClusterConfig {
    pub node_url: Url,
    pub replica_directory: PathBuf,
    pub replication_token: String,
    /// Supply a client configured by the host to override the direct peer transport.
    pub transport: Option<PeerTransport>,
    pub commit_durability: CommitDurability,
    single_node: bool,
}

impl ClusterConfig {
    pub fn new(
        node_url: Url,
        replica_directory: impl Into<PathBuf>,
        replication_token: impl Into<String>,
    ) -> Self {
        Self {
            node_url,
            replica_directory: replica_directory.into(),
            replication_token: replication_token.into(),
            transport: None,
            commit_durability: CommitDurability::Local,
            single_node: false,
        }
    }
    /// Run one bucket-backed server with a persistent writer directory and no peer connections.
    pub fn single_node(directory: PathBuf) -> Result<Self> {
        let id = crate::cluster::node_id(&directory)?;
        let mut config = Self::new(
            Url::parse(&format!("http://{id}.invalid/"))?,
            directory,
            uuid::Uuid::new_v4().to_string(),
        );
        config.single_node = true;
        Ok(config)
    }
}

/// Storage and authentication supplied by the embedding application.
pub struct LimebaseConfig {
    database: Database,
    client_token: String,
    named: BTreeMap<DatabaseName, Database>,
    pub cluster: Option<ClusterConfig>,
    /// Optional local index directory. Cluster members default to an index beside their replica.
    pub checkpoint_index: Option<PathBuf>,
}

impl LimebaseConfig {
    pub fn new(database: Database, client_token: impl Into<String>) -> Self {
        Self {
            database,
            client_token: client_token.into(),
            named: BTreeMap::new(),
            cluster: None,
            checkpoint_index: None,
        }
    }

    /// Serve each name using a separate prefix below the root database, on its store
    /// and with its encryption key. Use `add_database` for individually configured handles.
    pub fn with_database_names(
        mut self,
        names: impl IntoIterator<Item = DatabaseName>,
    ) -> Result<Self> {
        for name in names {
            ensure!(
                !self.database.is_read_only() && self.database.writer_epoch.is_none(),
                "named database creation requires an authoritative root store handle"
            );
            let root = &self.database;
            let prefix = name.storage_prefix(root.storage_prefix());
            let db = match &root.local_store {
                Some(store) => Database::new_local(store.clone(), prefix, root.key),
                None => Database::new(root.store.clone(), prefix, root.key),
            }
            .with_read_cache_bytes(root.read_cache_bytes);
            self.add_database(name, db)?;
        }
        Ok(self)
    }

    /// Serve named handles under `/databases/NAME/`. Reuse the same object-store
    /// instance for handles targeting one bucket so overlapping prefixes can be detected.
    /// The original handle supplies the shared store and prefix for the cluster election.
    pub fn add_database(&mut self, name: DatabaseName, database: Database) -> Result<()> {
        match self.named.entry(name) {
            Entry::Vacant(entry) => {
                entry.insert(database);
                Ok(())
            }
            Entry::Occupied(_) => bail!("each database name must be unique"),
        }
    }
}

/// A running standalone SQL service or cluster member for a Hyper or Axum host.
pub struct Limebase {
    router: Router,
    members: Vec<Cluster>,
}

impl Limebase {
    pub async fn open(config: LimebaseConfig) -> Result<Self> {
        let LimebaseConfig {
            database,
            client_token,
            named,
            cluster,
            checkpoint_index,
        } = config;
        validate_token(&client_token)?;
        check_named_prefixes(&named)?;
        if let Some(cluster) = &cluster {
            check_replica_directory(&cluster.replica_directory, &database, &named)?;
        }
        let index = checkpoint_index.or_else(|| {
            cluster
                .as_ref()
                .map(|c| c.replica_directory.join("checkpoint-index"))
        });
        let prepare = |db: Database| {
            let db = db.with_paged_checkpoints().with_cleanup_tracking();
            match &index {
                Some(dir) => db.with_checkpoint_index(dir),
                None => db,
            }
        };
        let database = prepare(database);
        let named: BTreeMap<_, _> = named
            .into_iter()
            .map(|(name, db)| (name, prepare(db)))
            .collect();
        let Some(cluster) = cluster else {
            let router = if named.is_empty() {
                super::standalone_router(database, client_token)
            } else {
                named.into_iter().fold(Router::new(), |router, (name, db)| {
                    router.nest(
                        &name.mount_path(),
                        super::standalone_router(db, client_token.clone()),
                    )
                })
            };
            return Ok(Self {
                router,
                members: Vec::new(),
            });
        };
        let transport = match cluster.transport {
            Some(transport) => transport,
            None => PeerTransport::from_builder(PeerTransport::direct_builder)?,
        };
        let member_config = MemberConfig {
            node: cluster.node_url,
            token: cluster.replication_token,
            transport,
            durability: cluster.commit_durability,
            single_node: cluster.single_node,
        };
        let (router, members) = if named.is_empty() {
            let member = Cluster::open_member(database, &cluster.replica_directory, member_config)?;
            (member.router(client_token)?, vec![member])
        } else {
            named_cluster_router(
                &database,
                named,
                &cluster.replica_directory,
                &client_token,
                member_config,
            )?
        };
        Ok(Self { router, members })
    }

    /// Routes relative to the service root. Use `Router::nest` to mount below a path.
    pub fn router(&self) -> Router {
        self.router.clone()
    }

    /// Serve a Hyper 1.x connection or forward individual requests from a Hyper host.
    /// Request paths are relative to the Limebase mount, just like `router()`.
    pub fn hyper_service(&self) -> TowerToHyperService<Router> {
        TowerToHyperService::new(self.router())
    }

    /// Publish graceful cluster departure while the host can still serve peer requests.
    /// Standalone services have no peer state to release. Drop the routes when the listener stops.
    pub async fn shutdown(&self) -> Result<()> {
        if let Some(member) = self.members.first() {
            member.stop_local_admission();
            tokio::time::timeout(
                Duration::from_secs(120),
                futures_util::future::try_join_all(
                    self.members.iter().map(Cluster::drain_local_writer),
                ),
            )
            .await
            .context("timed out syncing local commits before departure")??;
            tokio::time::timeout(Duration::from_secs(5), member.depart())
                .await
                .context("cluster leave timed out")??;
        }
        Ok(())
    }
}

fn check_replica_directory(
    replica: &Path,
    database: &Database,
    named: &BTreeMap<DatabaseName, Database>,
) -> Result<()> {
    let stores: BTreeSet<_> = std::iter::once(database)
        .chain(named.values())
        .filter_map(|db| db.local_store.as_ref())
        .map(|store| local_directory(store, &Default::default()))
        .collect::<Result<_, _>>()?;
    if stores.is_empty() {
        return Ok(());
    }
    std::fs::create_dir_all(replica)?;
    let stores: BTreeSet<_> = stores
        .into_iter()
        .map(|root| root.canonicalize())
        .collect::<std::io::Result<_>>()?;
    ensure!(
        !stores.contains(&replica.canonicalize()?),
        "use separate directories for shared storage and the local replica"
    );
    for name in named.keys() {
        let path = name.replica_directory(replica);
        ensure!(
            !path.try_exists()? || !stores.contains(&path.canonicalize()?),
            "a named replica directory overlaps shared storage"
        );
    }
    Ok(())
}
