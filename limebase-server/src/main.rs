#[cfg(feature = "s3")]
mod bucket;
mod discovery;
mod management;
mod shutdown;
mod tools;
mod transfer;

use anyhow::{Context, Result, ensure};
use axum::serve::ListenerExt;
use base64::prelude::{BASE64_STANDARD, Engine as _};
use clap::{Parser, Subcommand};
#[cfg(feature = "s3")]
use limebase::cluster::s3_archive_prefix;
use limebase::{
    Database, DatabaseConfig, Limebase, LimebaseConfig, cluster::DatabaseName, sql::QueryLimits,
};
use object_store::{local::LocalFileSystem, path::Path};
use std::{borrow::Cow, env, path::PathBuf, sync::Arc};
use tokio::{net::TcpListener, task::JoinSet};
use turso_sdk_kit::rsapi::statement_cache;

#[derive(Parser)]
#[command(
    name = "limebase",
    version,
    about = "Serve Limebase databases over HTTP",
    args_conflicts_with_subcommands = true
)]
struct Cli {
    #[command(subcommand)]
    command: Option<Command>,
    #[command(flatten)]
    server: Serve,
}

#[derive(Subcommand)]
enum Command {
    /// Archive the writer's current committed revision and wait for confirmation.
    Backup {
        #[command(flatten)]
        target: management::Target,
    },
    /// Show the local role, committed revision and backup checkpoint.
    Status {
        #[command(flatten)]
        target: management::Target,
        /// Print the full report as JSON.
        #[arg(long)]
        json: bool,
    },
    /// Execute one SQL statement and print its result as JSON.
    #[cfg_attr(feature = "s3", command(group(clap::ArgGroup::new("storage-source").args(["dir", "bucket"]))))]
    Query {
        sql: String,
        #[command(flatten)]
        target: DatabaseTarget,
        /// Query a server or database at its HTTP(S) base URL.
        #[arg(long, conflicts_with_all = ["dir", "storage_prefix"])]
        #[cfg_attr(feature = "s3", arg(conflicts_with = "bucket"))]
        url: Option<reqwest::Url>,
    },
    /// Write an unencrypted database file that the Turso shell can open.
    #[cfg_attr(feature = "s3", command(group(clap::ArgGroup::new("storage-source").args(["dir", "bucket"]))))]
    Dump {
        /// New Turso database file. Keep it private.
        file: PathBuf,
        #[command(flatten)]
        target: DatabaseTarget,
    },
    /// Replace a standalone database.
    Import {
        /// Turso file or encrypted database directory. For local imports, set
        /// LIMEBASE_SOURCE_KEY to decrypt a file or use a different directory key.
        file: PathBuf,
        #[command(flatten)]
        target: LocalTarget,
    },
    /// Fork a confirmed backup to a new standalone database.
    Recover {
        /// Use an existing filesystem archive. The default source is LIMEBASE_STORAGE_BUCKET.
        #[arg(long)]
        archive_dir: Option<PathBuf>,
        /// Original storage prefix. S3 adds limebase/v1/ beneath it automatically.
        #[arg(long, value_name = "PREFIX")]
        storage_prefix: Option<String>,
        #[command(flatten)]
        store: StoreSelector,
        /// Fork the last confirmed SQL recovery point at or before this Unix microsecond or RFC3339 instant.
        #[arg(long, conflicts_with = "kv")]
        at: Option<String>,
        /// Destination for the restored standalone database. Each database needs a fresh directory.
        #[arg(long)]
        dir: PathBuf,
    },
    /// Inspect backup parts and optionally remove proven losing uploads.
    Cleanup {
        #[command(flatten)]
        storage: Storage,
        /// Filesystem archive to inspect.
        #[arg(long)]
        #[cfg_attr(
            feature = "s3",
            arg(conflicts_with = "bucket", required_unless_present = "bucket")
        )]
        #[cfg_attr(not(feature = "s3"), arg(required = true))]
        archive_dir: Option<PathBuf>,
        #[command(flatten)]
        store: StoreSelector,
        /// Delete payload parts proven unreachable by a confirmed upload.
        #[arg(long)]
        apply: bool,
    },
}

#[derive(clap::Args)]
struct StoreSelector {
    /// Select a SQL database (default: main).
    #[arg(long, value_name = "NAME")]
    database: Option<DatabaseName>,
    /// Select a KV store.
    #[arg(long, value_name = "NAME", value_parser = DatabaseName::kv, conflicts_with = "database")]
    kv: Option<DatabaseName>,
}

impl StoreSelector {
    fn into_name(self) -> DatabaseName {
        self.kv.or(self.database).unwrap_or_default()
    }
}

#[derive(clap::Args)]
struct Serve {
    /// Bootstrap origin. Supply one or three voters here, or use --join.
    #[arg(long, group = "bootstrap", requires = "cluster_id")]
    voter: Vec<reqwest::Url>,
    /// Discover the existing roster from a voter. Repeat for fallback seeds.
    #[arg(long, group = "bootstrap", requires = "cluster_id", value_name = "URL",
        conflicts_with_all = ["preferred_leader", "voter_route"])]
    join: Vec<reqwest::Url>,
    /// Follow the elected leader without joining the voting group.
    #[arg(long, requires="bootstrap", conflicts_with_all=["address", "init_voter", "preferred_leader", "voter_guard", "archive_dir", "storage_prefix", "full_backup_interval"])]
    #[cfg_attr(feature = "s3", arg(conflicts_with = "bucket"))]
    read_replica: bool,
    /// This machine's bootstrap URL. Required with three voters.
    #[arg(long, requires = "bootstrap", value_name = "URL")]
    address: Option<reqwest::Url>,
    /// Initialize a fresh unguarded voter once. Never use after disk loss.
    #[arg(long, requires = "bootstrap", conflicts_with = "voter_guard")]
    init_voter: bool,
    /// Move a bootstrap origin to a different address without changing its identity.
    #[arg(long, requires = "voter", value_name = "FROM=TO")]
    voter_route: Vec<String>,
    /// Unique UUID shared by all voters and read replicas.
    #[arg(long, requires = "bootstrap")]
    cluster_id: Option<String>,
    /// Preferred voter URL. Defaults to the first origin in canonical order.
    #[arg(long, requires = "voter")]
    preferred_leader: Option<reqwest::Url>,
    /// Independent durable directory for automatic repair of a lost voter volume.
    #[arg(long, requires = "bootstrap")]
    voter_guard: Option<PathBuf>,
    /// Provision a new guard on first boot only. Never use this to replace a disk.
    #[arg(long, requires = "voter_guard")]
    init_voter_guard: bool,
    /// Process-wide estimated byte budget for cached SQL programs. Zero disables retention.
    #[arg(long, env = "LIMEBASE_STATEMENT_CACHE_BYTES", default_value_t = statement_cache::DEFAULT_MAX_BYTES)]
    statement_cache_bytes: usize,
    /// Maximum bytes in a single SQL text or blob value.
    #[arg(long, env = "LIMEBASE_MAX_VALUE_BYTES", default_value_t = QueryLimits::default().max_value_bytes)]
    max_value_bytes: usize,
    /// Maximum bytes in one raw SQL result row.
    #[arg(long, env = "LIMEBASE_MAX_ROW_BYTES", default_value_t = QueryLimits::default().max_row_bytes)]
    max_row_bytes: usize,
    /// Maximum bytes in a buffered SQL response or one streamed row.
    #[arg(long, env = "LIMEBASE_MAX_RESULT_BYTES", default_value_t = QueryLimits::default().max_result_bytes)]
    max_result_bytes: usize,
    /// SQL statement timeout in seconds. Zero disables the deadline.
    #[arg(long, env = "LIMEBASE_STATEMENT_TIMEOUT", value_name = "SECONDS", default_value_t = QueryLimits::default().statement_timeout.as_secs() as u32)]
    statement_timeout: u32,
    /// Restrict SQL and KV service to these names. Omit to open stores on demand.
    #[arg(long = "database", value_name = "NAME")]
    databases: Vec<DatabaseName>,
    /// Address and port to bind. Repeat for multiple listeners. Use :PORT for all IPv4 interfaces.
    #[arg(long, default_value = "127.0.0.1:8080")]
    listen: Vec<String>,
    #[command(flatten)]
    storage: Storage,
    /// Full backup interval for changed stores. Voter SQL defaults to daily,
    /// KV defaults to hourly.
    #[arg(long, value_name = "SECONDS")]
    full_backup_interval: Option<std::num::NonZeroU32>,
    /// Keep two verified generations and retire older backup data and receipts.
    #[arg(long, requires = "full_backup_interval")]
    prune_backups: bool,
    /// Persistent data directory. Defaults to limebase-data, limebase-raft or limebase-reader by role.
    #[arg(long)]
    dir: Option<PathBuf>,
    /// Use a local filesystem archive for a replicated deployment.
    #[arg(long)]
    #[cfg_attr(feature = "s3", arg(conflicts_with = "bucket"))]
    archive_dir: Option<PathBuf>,
}

#[derive(clap::Args)]
struct Storage {
    /// Use the S3-compatible bucket named by LIMEBASE_STORAGE_BUCKET.
    #[cfg(feature = "s3")]
    #[arg(long)]
    bucket: bool,
    /// Parent prefix for archive objects. S3 adds limebase/v1/ beneath it automatically.
    #[arg(long, value_name = "PREFIX")]
    storage_prefix: Option<String>,
}

#[derive(clap::Args)]
struct LocalTarget {
    /// Local standalone directory.
    #[arg(long)]
    dir: Option<PathBuf>,
    /// Select a SQL database (default: main for a local disk or bucket).
    #[arg(long, value_name = "NAME")]
    database: Option<DatabaseName>,
}

#[derive(clap::Args)]
struct DatabaseTarget {
    #[command(flatten)]
    storage: Storage,
    #[command(flatten)]
    local: LocalTarget,
}

impl LocalTarget {
    fn root(&self) -> &std::path::Path {
        self.dir
            .as_deref()
            .unwrap_or(std::path::Path::new("limebase-data"))
    }
}

impl DatabaseTarget {
    fn name(&self) -> DatabaseName {
        self.local.database.clone().unwrap_or_default()
    }

    fn local_path(&self) -> Path {
        self.name().storage_prefix(&Path::default())
    }

    #[cfg(feature = "s3")]
    fn archive_path(&self) -> Result<Path> {
        Ok(self.name().storage_prefix(&self.storage.prefix()?))
    }

    fn connect(&self) -> Result<Connection> {
        #[cfg(feature = "s3")]
        if self.storage.bucket {
            return self.storage.connect(None);
        }
        ensure!(
            self.storage.storage_prefix.is_none(),
            "--storage-prefix requires --bucket"
        );
        Database::check_standalone_root(self.local.root())?;
        self.storage.connect(Some(self.local.root()))
    }
}

fn env_setting(name: &str) -> Result<String> {
    env::var(name).with_context(|| format!("set {name} to a valid UTF-8 value"))
}

fn decode_secret(name: &str, value: &str) -> Result<[u8; 32]> {
    let mut bytes = [0; 32];
    ensure!(
        BASE64_STANDARD.decode_slice(value, &mut bytes) == Ok(bytes.len()),
        "{name} must encode 32 bytes in standard padded Base64"
    );
    Ok(bytes)
}

fn encryption_key() -> Result<[u8; 32]> {
    decode_secret(
        "LIMEBASE_ENCRYPTION_KEY",
        &env_setting("LIMEBASE_ENCRYPTION_KEY")?,
    )
}

fn listen_address(listen: &str) -> Cow<'_, str> {
    match listen.strip_prefix(':') {
        Some(port) if !port.contains(':') => format!("0.0.0.0:{port}").into(),
        _ => listen.into(),
    }
}

#[tokio::main]
pub(crate) async fn main() -> Result<()> {
    let cli = Cli::parse();
    match cli.command {
        Some(Command::Backup { target }) => target.backup().await?,
        Some(Command::Status { target, json }) => target.status(json).await?,
        Some(Command::Query { sql, target, url }) => tools::query(sql, target, url).await?,
        Some(Command::Dump { file, target }) => transfer::dump(&file, target).await?,
        Some(Command::Import { file, target }) => transfer::import(&file, target).await?,
        Some(Command::Recover {
            archive_dir,
            storage_prefix,
            store,
            at,
            dir,
        }) => {
            let database = store.into_name();
            let namespace = Path::parse(storage_prefix.as_deref().unwrap_or_default())?;
            let key = encryption_key()?;
            let (backend, root) = match archive_dir {
                Some(path) => (
                    Backend::Local(Arc::new(LocalFileSystem::new_with_prefix(path)?)),
                    namespace,
                ),
                #[cfg(feature = "s3")]
                None => (bucket::from_env()?, s3_archive_prefix(&namespace)),
                #[cfg(not(feature = "s3"))]
                None => anyhow::bail!("recovery needs --archive-dir"),
            };
            let archive = Connection { backend, key }.open(database.storage_prefix(&root));
            ensure!(
                !dir.try_exists()? || std::fs::read_dir(&dir)?.next().is_none(),
                "voter recovery requires a fresh standalone directory"
            );
            let dest = database.replica_directory(&dir);
            limebase::open_local_store(&dest)?;
            let data = dest.join("data");
            let db = if let Some(target) = at {
                archive
                    .restore_at(&data, limebase::ha::parse_time(&target)?)
                    .await?
            } else {
                archive.restore_voter_backup(&data).await?
            };
            let position = db.latest_receipt().await?;
            println!(
                "Recovered through revision {}",
                position.map_or(0, |r| r.revision)
            );
        }
        Some(Command::Cleanup {
            storage,
            archive_dir,
            store,
            apply,
        }) => {
            let archive = storage
                .connect(archive_dir.as_deref())?
                .open(store.into_name().storage_prefix(&storage.prefix()?));
            let report = archive.cleanup_archive(apply).await?;
            println!(
                "published={} unreachable={} unresolved={} applied={apply}",
                report.published, report.unreachable, report.unresolved
            );
        }
        None => serve(cli.server).await?,
    }
    Ok(())
}

fn apply_routes(topology: &limebase::ha::Topology, routes: &[String]) -> Result<()> {
    if routes.is_empty() {
        return Ok(());
    }
    let mut endpoints = topology.current();
    let mut remaining = endpoints.voters.clone();
    for route in routes {
        let (from, to) = route
            .split_once('=')
            .context("expected --voter-route FROM=TO")?;
        let from: reqwest::Url = from.parse()?;
        let index = remaining
            .iter()
            .position(|p| *p == from)
            .context("expected a distinct bootstrap address")?;
        remaining.swap_remove(index);
        endpoints.move_address(&from, to.parse()?)?;
    }
    topology.reload(endpoints)
}

impl Serve {
    fn query_limits(&self) -> QueryLimits {
        QueryLimits {
            max_value_bytes: self.max_value_bytes,
            max_row_bytes: self.max_row_bytes,
            max_result_bytes: self.max_result_bytes,
            statement_timeout: std::time::Duration::from_secs(self.statement_timeout.into()),
        }
    }

    async fn router(self) -> Result<axum::Router> {
        #[cfg(feature = "s3")]
        let backed_up = self.storage.bucket;
        #[cfg(not(feature = "s3"))]
        let backed_up = false;
        let archived = backed_up || self.archive_dir.is_some();
        ensure!(
            archived
                || (self.full_backup_interval.is_none() && self.storage.storage_prefix.is_none()),
            "backup options require --archive-dir or --bucket"
        );
        let key = encryption_key()?;
        let limits = self.query_limits();
        let token = env_setting("LIMEBASE_AUTH_TOKEN")?;
        decode_secret("LIMEBASE_AUTH_TOKEN", &token)?;
        let diagnostics = axum::routing::get(statement_cache_stats).route_layer(
            axum::middleware::from_fn_with_state(
                Arc::new(token.clone()),
                limebase::http::authorize,
            ),
        );
        if self.read_replica {
            let reader = limebase::ha::ReplicaConfig {
                cluster_id: self.cluster_id.context("missing --cluster-id")?.parse()?,
                peers: self.voter,
                directory: self.dir.unwrap_or_else(|| PathBuf::from("limebase-reader")),
                key,
                client_token: token,
                limits,
                databases: self.databases,
            };
            let topology = reader.topology()?;
            apply_routes(&topology, &self.voter_route)?;
            return Ok(reader
                .router_with_topology(&topology)?
                .route("/v1/statement-cache", diagnostics));
        }
        if archived || !self.voter.is_empty() {
            let advertise = !self.voter.is_empty();
            let peers = if self.voter.is_empty() {
                vec!["http://localhost/".parse()?]
            } else {
                self.voter
            };
            ensure!(
                matches!(peers.len(), 1 | 3),
                "expected one or three --voter origins"
            );
            let address = self
                .address
                .or_else(|| (peers.len() == 1).then(|| peers[0].clone()))
                .context("supply --address for a voter or --read-replica for a reader")?;
            let preferred = self
                .preferred_leader
                .unwrap_or_else(|| peers.iter().min().unwrap().clone());
            let archive = if archived {
                Some(
                    self.storage
                        .connect(self.archive_dir.as_deref())?
                        .open(self.storage.prefix()?),
                )
            } else {
                None
            };
            let peer_secret = if peers.len() == 1 {
                None
            } else {
                let secret = env_setting("LIMEBASE_RAFT_TOKEN")?;
                ensure!(secret != token, "use a separate Raft token");
                Some(decode_secret("LIMEBASE_RAFT_TOKEN", &secret)?)
            };
            let raft = limebase::ha::Config {
                cluster_id: self
                    .cluster_id
                    .as_deref()
                    .unwrap_or("13b17521-78d9-409b-9f9d-829f10fa430a")
                    .parse()?,
                address,
                preferred,
                peers,
                directory: self.dir.unwrap_or_else(|| PathBuf::from("limebase-raft")),
                key,
                peer_secret,
                client_token: token,
                archive,
                interval: self
                    .full_backup_interval
                    .map(|s| std::time::Duration::from_secs(s.get().into())),
                prune: self.prune_backups,
                limits,
                databases: self.databases,
            };
            let discovery = advertise
                .then(|| discovery::advertise(&raft, &self.voter_route))
                .transpose()?;
            let topology = raft.topology()?;
            apply_routes(&topology, &self.voter_route)?;
            let raft = match self.voter_guard {
                Some(path) => {
                    raft.router_with_guard_and_topology(path, self.init_voter_guard, &topology)
                        .await?
                }
                None if self.init_voter => raft.initialize_voter(&topology)?,
                None => raft.router_with_topology(&topology)?,
            };
            let raft = match discovery {
                Some(router) => raft.merge(router),
                None => raft,
            };
            return Ok(raft.route("/v1/statement-cache", diagnostics));
        }
        let mut config = LimebaseConfig::new()
            .with_client_token(token.clone())
            .with_query_limits(self.query_limits());
        let on_demand = self.databases.is_empty();
        let disk_dir = self.dir.unwrap_or_else(|| PathBuf::from("limebase-data"));
        let catalog = Database::open_catalog(&disk_dir, key)?;
        if !on_demand {
            let mut seen = std::collections::BTreeSet::new();
            for name in &self.databases {
                ensure!(
                    seen.insert(name),
                    "duplicate database name: {}",
                    name.as_str()
                );
            }
            let mut databases = Vec::with_capacity(self.databases.len());
            for name in &self.databases {
                let db = Database::open_node(name.replica_directory(&disk_dir), key).await?;
                databases.push(DatabaseConfig::new(name.as_str(), db));
            }
            config.set_databases(databases)?;
        }
        let kv_config = LimebaseConfig::new().with_client_token(token);
        let kv = Limebase::kv_router(kv_config, catalog.clone(), self.databases).await?;
        let sql = if on_demand {
            Limebase::on_demand_router(config, catalog).await?
        } else {
            Limebase::open(config).await?.router()
        };
        Ok(sql.merge(kv).route("/v1/statement-cache", diagnostics))
    }
}

async fn statement_cache_stats() -> axum::Json<serde_json::Value> {
    let stats = statement_cache::stats();
    axum::Json(serde_json::json!({
        "max_bytes": stats.max_bytes,
        "retained_bytes": stats.retained_bytes,
        "hits": stats.hits,
        "misses": stats.misses,
        "evictions": stats.evictions,
        "compile_nanos": stats.compile_nanos,
    }))
}

async fn serve(mut args: Serve) -> Result<()> {
    ensure!(
        statement_cache::configure(args.statement_cache_bytes),
        "statement cache already initialized"
    );
    let mut listeners = Vec::with_capacity(args.listen.len());
    for address in &args.listen {
        let listener = TcpListener::bind(listen_address(address).as_ref())
            .await
            .with_context(|| format!("bind --listen {address}"))?;
        listeners.push((listener.local_addr()?, listener));
    }
    let cache = discovery::resolve(&mut args).await?;
    let has_peers = !args.voter.is_empty();
    let routes = args.router().await?;
    if let Some(cache) = cache {
        cache.persist()?;
    }
    let stop = shutdown::signal()?;
    let mut servers = JoinSet::new();
    for (bound, listener) in listeners {
        let routes = routes.clone();
        // A delayed small HTTP/2 response can stall the next Raft append.
        let listener = listener.tap_io(move |socket| {
            if has_peers {
                let _ = socket.set_nodelay(true);
            }
        });
        servers.spawn(async move { axum::serve(listener, routes).await });
        eprintln!("Serving limebase on http://{bound}");
    }
    tokio::select! {
        result = servers.join_next() => {
            let result = result.context("no HTTP listeners")?;
            result??;
        }
        result = stop => result?,
    }
    Ok(())
}

impl Storage {
    fn prefix(&self) -> Result<Path> {
        let root = Path::parse(self.storage_prefix.as_deref().unwrap_or_default())?;
        #[cfg(feature = "s3")]
        if self.bucket {
            return Ok(s3_archive_prefix(&root));
        }
        Ok(root)
    }

    fn connect(&self, directory: Option<&std::path::Path>) -> Result<Connection> {
        let key = encryption_key()?;
        #[cfg(feature = "s3")]
        if self.bucket {
            return Ok(Connection {
                backend: bucket::from_env()?,
                key,
            });
        }
        let directory = directory.unwrap_or(std::path::Path::new("limebase-data"));
        let backend = Backend::Local(Arc::new(limebase::open_local_store(directory)?));
        Ok(Connection { backend, key })
    }
}

#[derive(Clone)]
enum Backend {
    Local(Arc<LocalFileSystem>),
    #[cfg(feature = "s3")]
    Bucket {
        store: Arc<object_store::aws::AmazonS3>,
    },
}

#[derive(Clone)]
struct Connection {
    backend: Backend,
    key: [u8; 32],
}

impl Connection {
    fn open(&self, path: Path) -> Database {
        match &self.backend {
            Backend::Local(store) => Database::new_local(store.clone(), path, self.key),
            #[cfg(feature = "s3")]
            Backend::Bucket { store, .. } => Database::new(store.clone(), path, self.key),
        }
    }

    async fn database(&self, prefix: Path) -> Result<Database> {
        match &self.backend {
            Backend::Local(store) => {
                let directory = store.path_to_filesystem(&prefix)?;
                Ok(Database::open_node(directory, self.key).await?)
            }
            #[cfg(feature = "s3")]
            Backend::Bucket { .. } => {
                anyhow::bail!("a local disk is required for a writable database")
            }
        }
    }
}

#[cfg(test)]
mod cli_tests {
    use super::*;

    #[cfg(feature = "s3")]
    #[test]
    fn version_only_bucket_archives_below_the_configured_parent() {
        let storage = |bucket, prefix: Option<&str>| Storage {
            bucket,
            storage_prefix: prefix.map(str::to_owned),
        };
        for (prefix, root) in [
            (None, "limebase/v1"),
            (Some("apps/east/"), "apps/east/limebase/v1"),
        ] {
            let parent = storage(true, prefix).prefix().unwrap();
            assert_eq!(parent.as_ref(), root);
            assert_eq!(
                DatabaseName::default().storage_prefix(&parent).as_ref(),
                format!("{root}/sql/main")
            );
            assert_eq!(
                DatabaseName::kv("jobs")
                    .unwrap()
                    .storage_prefix(&parent)
                    .as_ref(),
                format!("{root}/kv/jobs")
            );
            assert_eq!(
                storage(false, prefix).prefix().unwrap().as_ref(),
                prefix.unwrap_or("").trim_end_matches('/')
            );
        }
    }

    #[test]
    fn scheduled_backup_flags_require_a_positive_interval_and_writer() {
        for args in [
            vec!["--prune-backups"],
            vec!["--full-backup-interval", "0"],
            vec![
                "--full-backup-interval",
                "45",
                "--primary-url",
                "https://primary.example/",
            ],
        ] {
            assert!(Cli::try_parse_from(std::iter::once("limebase").chain(args)).is_err());
        }
        let cli = Cli::try_parse_from([
            "limebase",
            "--archive-dir",
            "backup",
            "--full-backup-interval",
            "3600",
            "--prune-backups",
        ])
        .unwrap();
        assert_eq!(cli.server.full_backup_interval.unwrap().get(), 3600);
        assert!(cli.server.prune_backups);
        let default = Cli::try_parse_from(["limebase", "--archive-dir", "backup"]).unwrap();
        assert!(default.server.full_backup_interval.is_none());
        assert!(!default.server.prune_backups);
    }

    #[test]
    fn local_transfers_select_a_named_database() {
        for command in ["dump", "import"] {
            let cli = Cli::try_parse_from([
                "limebase",
                command,
                "notes.db",
                "--dir",
                "dev",
                "--database",
                "notes",
            ])
            .unwrap();
            let (file, target) = match cli.command {
                Some(Command::Dump { file, target }) => (file, target.local),
                Some(Command::Import { file, target }) => (file, target),
                _ => panic!("expected a database transfer"),
            };
            assert_eq!(file, PathBuf::from("notes.db"));
            assert_eq!(target.dir.as_deref(), Some(std::path::Path::new("dev")));
            assert_eq!(target.database.unwrap().as_str(), "notes");
        }
    }

    #[test]
    fn sql_limit_flags_override_each_budget() {
        let cli = Cli::try_parse_from([
            "limebase",
            "--max-value-bytes",
            "1024",
            "--max-row-bytes",
            "2048",
            "--max-result-bytes",
            "4096",
            "--statement-timeout",
            "0",
        ])
        .unwrap();
        assert_eq!(
            cli.server.query_limits(),
            QueryLimits {
                max_value_bytes: 1024,
                max_row_bytes: 2048,
                max_result_bytes: 4096,
                statement_timeout: std::time::Duration::ZERO,
            }
        );
        assert!(Cli::try_parse_from(["limebase", "--statement-timeout", "-1"]).is_err());
    }

    #[test]
    fn listen_accepts_repeated_addresses() {
        let parsed = Cli::try_parse_from([
            "limebase",
            "--listen",
            "127.0.0.1:8080",
            "--listen",
            "[::1]:8080",
            "--listen",
            ":8081",
        ])
        .unwrap();
        assert_eq!(
            parsed.server.listen,
            ["127.0.0.1:8080", "[::1]:8080", ":8081"]
        );

        assert_eq!(listen_address(":8081"), "0.0.0.0:8081");
    }

    #[test]
    fn reader_requires_voters_and_cannot_vote_or_export() {
        let reader = [
            "limebase",
            "--read-replica",
            "--cluster-id",
            "550e8400-e29b-41d4-a716-446655440000",
            "--voter",
            "http://localhost:8080/",
        ];
        assert!(Cli::try_parse_from(reader).unwrap().server.read_replica);
        let mut joined = reader;
        joined[4] = "--join";
        assert!(Cli::try_parse_from(joined).unwrap().server.read_replica);
        assert!(Cli::try_parse_from(["limebase", "--join", reader[5]]).is_err());
        for flag in ["--voter", "--preferred-leader", "--voter-route"] {
            let extra = [flag, reader[5]];
            assert!(
                Cli::try_parse_from(joined.into_iter().chain(extra)).is_err(),
                "{flag}"
            );
            let mut voter = joined.to_vec();
            voter.remove(1);
            voter.extend(["--address", reader[5]]);
            assert!(
                Cli::try_parse_from(voter.into_iter().chain(extra)).is_err(),
                "{flag}"
            );
        }
        assert!(Cli::try_parse_from(["limebase", "--read-replica"]).is_err());
        for other in [
            "--address",
            "--voter-guard",
            "--preferred-leader",
            "--archive-dir",
            "--full-backup-interval",
            "--storage-prefix",
        ] {
            assert!(Cli::try_parse_from(reader.into_iter().chain([other, "1"])).is_err());
        }
    }

    #[test]
    fn removed_topology_flags_are_rejected() {
        assert!(Cli::try_parse_from(["limebase", "--node-id", "1"]).is_err());
        assert!(Cli::try_parse_from(["limebase", "import", "db", "--bucket"]).is_err());
        for arg in [
            "--primary-url",
            "--preferred-primary",
            "--peer-http1",
            "--pitr",
        ] {
            assert!(Cli::try_parse_from(["limebase", arg]).is_err());
        }
        assert!(
            Cli::try_parse_from([
                "limebase",
                "recover",
                "--dir",
                "out",
                "--from-replica-dir",
                "old"
            ])
            .is_err()
        );
    }
}
