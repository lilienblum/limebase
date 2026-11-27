#[cfg(feature = "bench-s3-trace")]
#[path = "../../e2e/bench/query_trace.rs"]
mod query_trace;
mod shutdown;
mod tools;
mod transfer;

use anyhow::{Context, Result, ensure};
use axum::Router;
use base64::prelude::{BASE64_STANDARD, Engine as _};
use clap::{Parser, Subcommand};
use limebase::Database;
use limebase_server::{
    cluster::{Cluster, PeerTransport},
    databases::{self, DatabaseName},
};
use object_store::{local::LocalFileSystem, path::Path};
use std::{env, net::SocketAddr, path::PathBuf, sync::Arc};

#[derive(Parser)]
#[command(
    name = "limebase",
    version,
    about = "Serve databases over HTTP for Turso and libSQL clients",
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
    /// Execute one SQL statement and print its result as JSON.
    Query {
        sql: String,
        #[command(flatten)]
        target: DatabaseTarget,
        /// Query a server or database at its HTTP(S) base URL.
        #[arg(long, conflicts_with_all = ["data_dir", "prefix"])]
        #[cfg_attr(feature = "s3", arg(conflicts_with = "s3"))]
        url: Option<reqwest::Url>,
    },
    /// Save one committed snapshot to a new plaintext SQLite file. Rerun to resume.
    Dump {
        file: PathBuf,
        #[command(flatten)]
        target: DatabaseTarget,
    },
    /// Initialize an empty Limebase database from a local SQLite file. Rerun to resume.
    Import {
        file: PathBuf,
        #[command(flatten)]
        target: DatabaseTarget,
    },
    /// Inspect tracked uploads and optionally remove unreachable payloads.
    Cleanup {
        #[command(flatten)]
        target: DatabaseTarget,
        /// Delete proven losers and completed upload intents.
        #[arg(long)]
        apply: bool,
    },
}

#[derive(clap::Args)]
struct Serve {
    /// Serve this database at /databases/NAME/. Repeat for each configured database.
    #[arg(long = "database", value_name = "NAME")]
    databases: Vec<DatabaseName>,
    #[arg(long, default_value = "127.0.0.1:8080")]
    listen: SocketAddr,
    #[command(flatten)]
    storage: Storage,
    /// This node's directly reachable HTTP(S) base URL, including its mount path.
    #[arg(long)]
    node_url: Option<reqwest::Url>,
    /// Directory for this node's identity and local replica (default: ./replica).
    #[arg(long, requires = "node_url")]
    cluster_local_dir: Option<PathBuf>,
}

#[derive(clap::Args)]
struct Storage {
    /// Local object directory (default: ./limebase-data).
    #[arg(long)]
    data_dir: Option<PathBuf>,
    /// Use S3-compatible storage. Set AWS_BUCKET and configure AWS access in the environment.
    #[cfg(feature = "s3")]
    #[arg(long, conflicts_with = "data_dir")]
    s3: bool,
    /// Deployment storage prefix (default: storage root).
    #[arg(long)]
    prefix: Option<String>,
}

#[cfg(feature = "s3")]
fn s3_bucket() -> Result<String> {
    let name = env::var("AWS_BUCKET").context("set AWS_BUCKET when using --s3")?;
    ensure!(
        !matches!(name.as_str(), "" | "." | "..")
            && name
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'.' | b'-' | b'_')),
        "AWS_BUCKET must be a bucket name without a path (use --prefix for the storage path)"
    );
    Ok(name)
}

#[cfg(feature = "s3")]
fn parse_endpoint(value: &str) -> Result<reqwest::Url> {
    let url = reqwest::Url::parse(value)?;
    ensure!(
        matches!(url.scheme(), "http" | "https")
            && url.host().is_some()
            && url.username().is_empty()
            && url.password().is_none()
            && url.query().is_none()
            && url.fragment().is_none(),
        "expected an HTTP(S) endpoint without credentials, query, or fragment"
    );
    Ok(url)
}

#[derive(clap::Args)]
struct DatabaseTarget {
    #[command(flatten)]
    storage: Storage,
    /// Select a named database. Omit for a server with no declared names.
    #[arg(long, value_name = "NAME")]
    database: Option<DatabaseName>,
}

impl DatabaseTarget {
    fn path(&self) -> Result<Path> {
        let parent = self.storage.prefix()?;
        Ok(match &self.database {
            Some(name) => name.storage_prefix(&parent),
            None => parent,
        })
    }

    fn open(&self) -> Result<Database> {
        Ok(self.storage.connect()?.open(self.path()?))
    }
}

fn env_setting(primary: &str, previous: &str) -> Result<String> {
    env::var_os(primary)
        .or_else(|| env::var_os(previous))
        .with_context(|| format!("set {primary}"))?
        .into_string()
        .map_err(|_| anyhow::anyhow!("{primary} must be valid UTF-8"))
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    match cli.command {
        Some(Command::Query { sql, target, url }) => tools::query(sql, target, url).await?,
        Some(Command::Dump { file, target }) => transfer::dump(&file, target).await?,
        Some(Command::Import { file, target }) => transfer::import(&file, target).await?,
        Some(Command::Cleanup { target, apply }) => {
            let report = target.open()?.cleanup_uploads(apply).await?;
            println!(
                "published={} unreachable={} unresolved={} applied={apply}",
                report.published, report.unreachable, report.unresolved
            );
        }
        None => serve(cli.server).await?,
    }
    Ok(())
}

async fn serve(mut args: Serve) -> Result<()> {
    args.databases.sort();
    let names = &args.databases;
    ensure!(
        names.windows(2).all(|pair| pair[0] != pair[1]),
        "each --database name must be unique"
    );
    let token = env_setting("LIMEBASE_AUTH_TOKEN", "CLIONEDB_AUTH_TOKEN")?;
    ensure!(
        !token.is_empty() && token.bytes().all(|b| b.is_ascii_graphic()),
        "LIMEBASE_AUTH_TOKEN must be a nonempty token without whitespace"
    );
    let local = args
        .cluster_local_dir
        .as_deref()
        .unwrap_or(std::path::Path::new("replica"));
    if args.node_url.is_some()
        && let Some(shared) = args.storage.local_directory()?
    {
        std::fs::create_dir_all(local)?;
        std::fs::create_dir_all(&shared)?;
        let shared = shared.canonicalize()?;
        ensure!(
            local.canonicalize()? != shared,
            "use separate directories for shared storage and the local replica"
        );
        for name in names {
            let replica = name.replica_directory(local);
            ensure!(
                !replica.try_exists()? || replica.canonicalize()? != shared,
                "a named replica directory overlaps shared storage"
            );
        }
    }
    let database = args.storage.connect()?;
    let parent = args.storage.prefix()?;
    let index = if args.node_url.is_some() {
        local.join("checkpoint-index")
    } else {
        PathBuf::from("limebase-checkpoint-index")
    };
    let open = |prefix: Path| {
        database
            .open(prefix)
            .with_incremental_writes()
            .with_paged_checkpoints()
            .with_cleanup_tracking()
            .with_checkpoint_index(&index)
    };
    let listener = tokio::net::TcpListener::bind(args.listen).await?;
    let mut active_member = None;
    let app = if let Some(base) = &args.node_url {
        let secret = env::var("LIMEBASE_REPLICATION_TOKEN")
            .context("set LIMEBASE_REPLICATION_TOKEN for cluster traffic")?;
        // The standalone server uses the deployment's proxy and native CA settings.
        let transport = cli_peer_transport()?;
        let (routes, member) = if names.is_empty() {
            let member =
                Cluster::open_with_transport(open(parent), local, base.clone(), secret, transport)
                    .await?;
            (member.router(token)?, member)
        } else {
            let databases = names
                .iter()
                .map(|name| (name.clone(), open(name.storage_prefix(&parent))))
                .collect();
            databases::cluster_router_with_handle(
                databases::ClusterDatabases::new(open(parent), databases),
                local,
                base,
                &token,
                &secret,
                transport,
            )
            .await?
        };
        active_member = Some(member);
        let mount = base.path().trim_end_matches('/');
        if mount.is_empty() {
            routes
        } else {
            Router::new().without_v07_checks().nest(mount, routes)
        }
    } else {
        let mut app = Router::new();
        // With no declared names, mount at the root URL and use the prefix as supplied.
        let entries = names
            .iter()
            .map(Some)
            .chain(names.is_empty().then_some(None));
        for name in entries {
            let prefix = name.map_or_else(|| parent.clone(), |n| n.storage_prefix(&parent));
            let db = open(prefix);
            let routes = limebase_server::router(db, token.clone(), None);
            app = match name {
                Some(n) => app.nest(&n.mount_path(), routes),
                None => app.merge(routes),
            };
        }
        app
    };
    #[cfg(feature = "bench-s3-trace")]
    let app = app.layer(axum::middleware::from_fn(query_trace::scope));
    eprintln!("Serving limebase on http://{}", listener.local_addr()?);
    let server = axum::serve(listener, app);
    if let Some(member) = active_member {
        let stop = shutdown::signal()?;
        // Keep the listener available while peers verify this member's leave.
        tokio::select! {
            result = server.into_future() => result?,
            result = async {
                stop.await?;
                match tokio::time::timeout(std::time::Duration::from_secs(5), member.leave()).await {
                    Ok(Ok(())) => (),
                    Ok(Err(err)) => eprintln!("Could not publish cluster leave: {err}"),
                    Err(_) => eprintln!("Cluster leave timed out"),
                }
                anyhow::Ok(())
            } => result?,
        }
    } else {
        server.await?;
    }
    Ok(())
}

fn cli_peer_transport() -> Result<PeerTransport> {
    #[cfg(all(target_os = "macos", feature = "replication-tls"))]
    if env::var_os("SSL_CERT_FILE").is_none() && env::var_os("SSL_CERT_DIR").is_none() {
        use rustls_platform_verifier::BuilderVerifierExt;
        // Let Keychain verify the chain during TLS, including for HTTPS proxies.
        // Exporting every native trust anchor at startup costs a round of
        // Keychain calls per client, even when every peer speaks plain HTTP.
        let mut tls = rustls::ClientConfig::builder_with_provider(
            rustls::crypto::ring::default_provider().into(),
        )
        .with_safe_default_protocol_versions()?
        .with_platform_verifier()?
        .with_no_client_auth();
        #[cfg(feature = "s3")] // object_store enables reqwest HTTP/2
        tls.alpn_protocols.push(b"h2".to_vec());
        tls.alpn_protocols.push(b"http/1.1".to_vec());
        return PeerTransport::from_builder(|| {
            reqwest::Client::builder().use_preconfigured_tls(tls.clone())
        });
    }
    PeerTransport::from_builder(reqwest::Client::builder)
}

impl Storage {
    fn local_directory(&self) -> Result<Option<PathBuf>> {
        #[cfg(feature = "s3")]
        if self.s3 {
            return Ok(None);
        }
        let default = PathBuf::from("limebase-data");
        let previous = PathBuf::from("clionedb-data");
        Ok(Some(match &self.data_dir {
            Some(dir) => dir.clone(),
            None if !default.try_exists()? && previous.try_exists()? => previous,
            None => default,
        }))
    }

    fn prefix(&self) -> Result<Path> {
        Ok(Path::parse(self.prefix.as_deref().unwrap_or_default())?)
    }

    fn connect(&self) -> Result<Connection> {
        let secret = env_setting("LIMEBASE_ENCRYPTION_KEY", "CLIONEDB_ENCRYPTION_KEY")?;
        let mut key = [0; 32];
        ensure!(
            BASE64_STANDARD.decode_slice(secret, &mut key) == Ok(key.len()),
            "LIMEBASE_ENCRYPTION_KEY must encode 32 bytes in standard padded Base64"
        );
        let backend = match self.local_directory()? {
            #[cfg(feature = "s3")]
            None => {
                use object_store::aws::AmazonS3ConfigKey as Key;
                let bucket = s3_bucket()?;
                let mut builder =
                    object_store::aws::AmazonS3Builder::from_env().with_bucket_name(&bucket);
                #[cfg(feature = "bench-s3-trace")]
                {
                    builder = builder.with_http_connector(query_trace::QueryConnector);
                }
                if let Some(endpoint) =
                    env::var_os("AWS_ENDPOINT_URL").or_else(|| env::var_os("AWS_ENDPOINT"))
                {
                    let endpoint = parse_endpoint(
                        endpoint
                            .to_str()
                            .context("S3 endpoint must be valid UTF-8")?,
                    )?;
                    builder = builder.with_endpoint(endpoint.as_str().trim_end_matches('/'));
                }
                let endpoint = builder.get_config_value(&Key::Endpoint).unwrap_or_default();
                let region = builder
                    .get_config_value(&Key::Region)
                    .unwrap_or_else(|| "us-east-1".into());
                ensure!(!region.is_empty(), "AWS region must be nonempty");
                let virtual_host = builder
                    .get_config_value(&Key::VirtualHostedStyleRequest)
                    .unwrap_or_else(|| "false".into());
                Backend::Bucket {
                    store: Arc::new(builder.build()?),
                    address: [bucket, endpoint, region, virtual_host],
                }
            }
            #[cfg(not(feature = "s3"))]
            None => unreachable!("only S3 uses a remote directory"),
            Some(dir) => {
                std::fs::create_dir_all(&dir)?;
                Backend::Local(Arc::new(LocalFileSystem::new_with_prefix(dir)?))
            }
        };
        Ok(Connection { backend, key })
    }
}

enum Backend {
    Local(Arc<LocalFileSystem>),
    #[cfg(feature = "s3")]
    Bucket {
        store: Arc<object_store::aws::AmazonS3>,
        address: [String; 4],
    },
}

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

    fn multipart(&self) -> Option<&dyn object_store::multipart::MultipartStore> {
        match &self.backend {
            Backend::Local(_) => None,
            #[cfg(feature = "s3")]
            Backend::Bucket { store, .. } => Some(store.as_ref()),
        }
    }
}
