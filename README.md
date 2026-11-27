![Limebase. Turso, backed by your object storage.](docs/brand/readme-header.webp)

# Limebase

Limebase is a self-hosted SQL database built on [Turso](https://github.com/tursodatabase/turso) that keeps your data in an AWS S3-compatible bucket. Run it as a standalone server and connect over HTTP, or embed the Rust library in your own server and bring your own API.

In a cluster, any member can accept SQL requests. One elected leader publishes commits for all databases to the bucket, then pushes committed changes over streams opened by the replicas. If every server is lost, a new member can recover acknowledged writes from the bucket.

![The base URL routes SQL to the leader. At /replica/, the receiving member reads its local snapshot or opens the requested revision from S3.](docs/cluster-routing.svg)

## Start a server

From the repository root, install the `limebase` binary from the server crate.

```sh
cargo install --locked --path ./limebase-server
```

Start a single server backed by a local directory. Generate a 32-byte encryption key once and save its standard padded Base64 value for subsequent starts.

```sh
export LIMEBASE_AUTH_TOKEN=local-dev-token
export LIMEBASE_ENCRYPTION_KEY="$(openssl rand -base64 32)"
limebase
```

Install `@libsql/client` in your TypeScript app and run a query.

```ts
import { createClient } from "@libsql/client";

const db = createClient({
  url: "http://127.0.0.1:8080",
  authToken: "local-dev-token",
});

console.log((await db.execute("SELECT 1 AS ready")).rows);
db.close();
```

By default, `limebase` listens on `127.0.0.1:8080` and stores data under `./limebase-data`. Use `limebase --help` for deployment options.

Pass `--s3` to use the bucket named by `AWS_BUCKET`. The CLI uses local storage by default, even when AWS variables are set. Supply `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` through the environment, or use a workload role. Temporary credentials also take `AWS_SESSION_TOKEN`.

```sh
export AWS_BUCKET=my-limebase
export AWS_REGION=us-west-2
limebase --s3
```

The region defaults to `AWS_DEFAULT_REGION` or `us-east-1` when `AWS_REGION` is unset. For an S3-compatible provider, set `AWS_ENDPOINT_URL` to its endpoint (`AWS_ENDPOINT` is also accepted when `AWS_ENDPOINT_URL` is unset). For Cloudflare R2, set `AWS_REGION=auto` and `AWS_ENDPOINT_URL=https://ACCOUNT_ID.r2.cloudflarestorage.com`. For local RustFS over HTTP, also set `AWS_ALLOW_HTTP=true`.

## Query, dump, and import

```sh
limebase query --s3 --prefix tenants --database main 'SELECT count(*) FROM notes'
limebase query --url https://example.com/foobar/databases/main/replica/ 'SELECT * FROM notes LIMIT 10'
limebase dump --s3 --prefix tenants --database main ./debug.sqlite
sqlite3 -readonly ./debug.sqlite 'PRAGMA integrity_check'
limebase import --s3 --prefix tenants --database new ./existing.sqlite
```

`query` prints JSON with column names, rows, and the affected row count. Use the database's HTTP URL and `LIMEBASE_AUTH_TOKEN` for cluster writes. Direct storage queries and dumps also work with every server stopped. For direct bucket access, use the same S3 environment, `--prefix`, `--database`, and `LIMEBASE_ENCRYPTION_KEY` as the server. Use `--data-dir DIR` for local storage.

`dump` writes one committed revision, including its WAL or range updates, to a new **plaintext SQLite file**. The destination appears only when the dump is complete. Existing files are preserved.

`import` uses the `sqlite3` shell on PATH to capture a consistent snapshot, including committed SQLite WAL frames. It checks integrity and publishes one encrypted revision into an empty destination. Import accepts UTF-8 SQLite databases with schemas supported by Limebase's Turso engine. For a new deployment, import before starting the server. [SQLite snapshot semantics](https://www.sqlite.org/lang_vacuum.html#vacuum_with_an_into_clause)

**To resume an interrupted transfer, rerun the same command with the same storage settings.** Keep its private working directory until the command succeeds.

- **Dump** keeps progress beside the output in `<output>.limebase-dump/`. It verifies completed 4 MiB blocks and continues at the original revision, even after newer commits. Older checkpoints without range maps may need to be fetched again. The output filesystem must support hard links for atomic publication.
- **Import** keeps progress in `.limebase-import-*/` beside the input, or in the system temporary directory if the input directory is read-only. Once the snapshot is saved, the original file can change or move. Retries skip confirmed upload parts. If the bucket completed an upload but its reply was lost, Limebase reads the stored image to verify it before publishing. If the bucket expired the unfinished upload, Limebase uploads the saved image again.

Both working directories contain plaintext SQLite data and are removed on success. For import, allow space for the normalized snapshot and its encrypted copy. Interrupting snapshot creation or encryption restarts that local step. A bucket lifecycle rule for incomplete multipart uploads can reclaim parts if you discard an unfinished import's working directory.

## Serve multiple databases

Declare the names at startup. One server and port can serve both databases.

```sh
limebase --database main --database reports
```

Connect an SDK to `http://127.0.0.1:8080/databases/main/` or `http://127.0.0.1:8080/databases/reports/`, including the trailing slash. Each database has its own tables, transactions, commit revisions, and replication history. The CLI client token grants access to all configured databases, and the CLI uses the same encryption key for each. Unknown database URLs return HTTP 404.

By default these databases store objects under `main/` and `reports/` at the storage root. Set `--prefix tenants` to use `tenants/main/` and `tenants/reports/`. Existing named deployments that used the previous default can keep their data paths by setting `--prefix databases` before upgrading. Removing a name from startup configuration stops serving it and keeps its stored data.

In a cluster, declare the same names on each member and supply each member’s own base URL with `--node-url`. For a member mounted at `/foobar`, clients use `/foobar/databases/main/`. All databases share one elected leader. Once the cluster is caught up, each node makes one heartbeat request to the bucket per second. The leader conditionally renews the lease and each follower reads it. The request also measures that node’s storage latency. The common load-balancer check at `/foobar/ready` returns HTTP 204 while the node can serve any configured database. Use `/foobar/databases/main/ready` to check that database specifically. Give a fresh replacement the same names, bucket, parent prefix, and key to recover their contents.

To preview unreachable uploads in that bucket, run `limebase cleanup --s3 --prefix tenants --database reports`. Add `--apply` to remove proven losers and completed upload intents.

## Run a peer cluster

One member holds the writer role for every database in the cluster. Clients use one load-balanced hostname for both leader and replica SQL. Each member also has a directly reachable URL for forwarding and replication.

The leader uploads the encrypted payload and publishes its numbered commit record before acknowledging the write. An acknowledged write can survive the loss of every server even if no follower has applied it yet. Each follower opens a persistent HTTP stream to the leader. The leader sends the committed changes in order, and a disconnected follower resumes from the last revision it verified locally.

On every member, set the same `LIMEBASE_ENCRYPTION_KEY`, client `LIMEBASE_AUTH_TOKEN`, and separate `LIMEBASE_REPLICATION_TOKEN` for peer traffic. Start every member with `--s3` and configure its AWS environment to reach the same bucket.

Run this on each member with its own directly reachable `--node-url`.

```sh
limebase --listen 0.0.0.0:8080 --s3 \
  --node-url https://us-east.example.com
```

Without `--database` or `--prefix`, Limebase stores objects at the root of the bucket or local data directory. If you set `--prefix`, use the same value on all members. If an existing single-database deployment used the previous default, set `--prefix databases/main` on every member before upgrading, and use the same prefix for cleanup. Older named deployments rooted under `databases/` should pass `--prefix databases`.

Members discover the cluster from the bucket. Each node stores its identity and verified replica data under `./replica`. Set `--cluster-local-dir` to use an existing persistent directory. To move a member, stop the process, preserve that directory, and advertise the new URL. A fresh node joining during a bucket outage returns HTTP 503 at `/ready`, so a load balancer can keep routing to available peers. The example assumes HTTPS terminates at a proxy for each advertised address. For example, `--node-url https://example.com/foobar` mounts the CLI server at `/foobar`. Configure a reverse proxy to forward that path intact.

### Connect to the leader or a replica

Use one database URL on the load balancer. The base URL routes reads and writes to the elected leader. Append `replica/` for a read-only connection that may lag behind the leader.

```ts
const url = "https://example.com/foobar/databases/main/";
const writer = createClient({ url, authToken });
const reader = createClient({ url: url + "replica/", authToken });
```

For an unnamed cluster database at the host root, the two URLs are `https://db.example.com/` and `https://db.example.com/replica/`. **Keep the trailing slash with `@libsql/client`.** Given `…/main/replica`, the SDK drops the last segment when building its SQL request and sends it to the writable `…/main/` route.

A new replica read runs on the member that receives it. If its local snapshot is unavailable or behind the requested revision, the member opens a committed snapshot directly from the bucket. It fetches and verifies missing encrypted ranges on demand and caches them on disk. Older checkpoints and WAL segments with only a whole-object checksum require a full object read. [Cluster routing and storage recovery](docs/storage-format.md#automatic-cluster-ownership)

A transaction keeps its original node and snapshot across requests, including when the load balancer sends the next request elsewhere. If the executing node dies, start a new transaction.

Successful HTTP commits return `x-limebase-commit-revision`. Send that value as `x-limebase-min-revision` on a replica read to observe at least that revision. If the member cannot open a committed snapshot at or beyond that revision, it returns HTTP 503. A pinned read transaction keeps its original snapshot and returns HTTP 409 if the requested revision is newer.

If you use a load balancer, configure **`GET /ready` as its health check**. During a bucket outage, clients connected to `/replica/` can read data already present on a running member. A query that needs an uncached range can fail until the bucket returns. New leader requests, including writes, return HTTP 503 when the writer cannot verify ownership. Writes resume once the writer can commit to the bucket again.

`/ready` returns HTTP 204 if a member can open a local or bucket-backed replica snapshot, or reach the writer. It returns HTTP 503 when all three paths are unavailable. Use `/ready/leader` to monitor the writer path and `/ready/local` to monitor this member’s replica. A joining member can serve bucket-backed reads while its local replica warms up.

Members measure their own bucket latency. Lower latency gives a candidate priority during an election. A healthy leader keeps its role when another node measures a faster response. If the leader still reaches the bucket but a majority loses its SQL path, that majority can authorize a replacement that can reach the bucket. If the leader stops renewing its bucket heartbeat, a single survivor with bucket access can take over. The successor takes ownership of each database by publishing its new writer epoch in that database’s commit history. A ranged database can record this transfer with an empty patch. A damaged database can fail this step while the others resume writes. If a connection breaks during a write, check the outcome before retrying. [Storage and failover](docs/storage-format.md#automatic-cluster-ownership)

### Recover after losing every server

Start a new member with the **same bucket and encryption key**, an empty replica directory, and its own reachable address. Use the same storage prefix if the database lives under one. Restore the client and replication tokens from your deployment configuration. You can omit every old peer address.

```sh
limebase --listen 0.0.0.0:8080 --s3 \
  --node-url https://replacement.example.com
```

Update your DNS records or load balancer to direct clients to the replacement. Once the previous owner’s heartbeat goes silent, the replacement can claim the cluster lease, recover each declared database and accept writes as each one becomes ready. A still-active bucket owner keeps its epoch during a peerless recovery attempt. Additional nodes discover the replacement from the same bucket. If a majority of the original voter IDs were lost, a survivor can still replace a silent leader and serve writes. Replacing a leader that keeps renewing its lease during a network partition requires a majority of the recorded voters; preserve their node IDs for that case. Keep the database key outside the servers. For a new single-server deployment, `limebase --s3` runs without election or a replica directory. To recover a database previously owned by a cluster, use the replacement command above so the new member acquires a writer epoch.

For the earliest read, use the `/replica/` URL. The new member verifies a committed snapshot, opens its schema, and fetches the encrypted ranges the query touches. Default SQL, including plain `SELECT`, waits for a fenced leader. In five empty-disk Linux release runs against local RustFS, the first indexed replica read took **26 ms median** from process launch (22–89 ms). The same 17.8 MB fixture took **167 ms** on macOS with default trust settings. After an abrupt loss of every member, writes include a six-second lease observation. [Cold-start measurements](docs/rustfs-testing.md#empty-disk-indexed-read-and-write)

Once local reads are ready, each member downloads the rest of the live database in the background. The leader and followers both reuse the verified data on disk. On restart, the member catches up from its last verified receipt in S3 before resuming the live stream. A broken stream also triggers bucket catch-up. An interrupted download reuses saved ranges after restart. Allow disk space for the full database, replicated changes, and ongoing writes. The authenticated database status route (`GET /cluster/v1/status` under its mount) reports `seed_download_complete`. Older checkpoints without a range map require a full initial restore.

### Embed a member in another server

Pass the object store, storage prefix, and 32-byte encryption key to `Database::new`. For an automatic cluster backed by a shared filesystem, use `Database::new_local` with the configured `LocalFileSystem`. For other stores, the cluster lease requires atomic create and conditional replacement by version. The host also supplies replica directories, member URLs, and authentication tokens. Each SQL connection uses in-memory temporary storage by default. For an AWS S3-compatible bucket, `s3_store` accepts the host's credential provider and HTTP client.

```rust,ignore
use limebase::{Database, object_store::{StaticCredentialProvider, aws::AwsCredential, client::HttpClient}};
use std::sync::Arc;

let credentials = Arc::new(StaticCredentialProvider::new(AwsCredential {
    key_id: access_key_id, secret_key: secret_access_key, token: session_token,
}));
let http = limebase_server::cluster::PeerTransport::direct_builder()
    .timeout(std::time::Duration::from_secs(30))
    .build()?;
let store = Arc::new(limebase::s3_store(
    &bucket, &region, endpoint.as_deref(), credentials, HttpClient::new(http),
)?);
let database = Database::new(store.clone(), prefix, encryption_key);
```

Pass the region and endpoint URL required by your storage provider. For AWS's default regional endpoint, pass `None` as the endpoint. The HTTP client controls bucket TLS, proxying and timeouts. Embedded peer connections use direct routing and bundled public CA roots by default. For a private CA or explicit proxy, customize `PeerTransport::direct_builder()` in `PeerTransport::from_builder` and pass the transport to `Cluster::open_with_transport` or `cluster_router_with_transport`.

Limebase's environment-based deployment configuration lives in the standalone CLI. The embedded SQL engine, Turso 0.8.4, separately reads `TESTING` when sizing its buffer pool. [Turso database initialization](https://docs.rs/crate/turso_core/0.8.4/source/database.rs#742)

The `limebase-server` package exports the `limebase_server` Rust library. Each member advertises the full base URL that reaches its own router. Members can share a hostname when their paths route to different members. Give `Cluster::open` the same authoritative `limebase::Database` configuration as the other members, then nest its routes in the existing Axum application.

```rust,ignore
let cluster = limebase_server::cluster::Cluster::open(
    database, "./replica", "https://example.com/foobar".parse()?,
    replication_token,
).await?;
let app = app.nest("/foobar", cluster.router(client_token)?);
```

Clients use `https://example.com/foobar/` for leader SQL and `https://example.com/foobar/replica/` for replica SQL. The load balancer checks `GET /foobar/ready`. Limebase accepts member addresses with or without the final slash. For a member mounted at the host root, use `app.merge(cluster.router(client_token)?)`.

For multiple databases, build a map of names to handles on the same store and mount one router. With sibling storage prefixes the router places the cluster lease under their shared parent. Supply `ClusterDatabases::new(coordination, databases)` for a custom layout. The coordination handle selects a stable store and deployment prefix for every member. Reserve a separate deployment prefix for each independent cluster.

```rust,ignore
use limebase_server::databases::{DatabaseName, cluster_router};
use std::collections::BTreeMap;

let parent = limebase::object_store::path::Path::default();
let mut databases = BTreeMap::new();
for name in ["main", "reports"] {
    let name: DatabaseName = name.parse()?;
    let db = limebase::Database::new(store.clone(), name.storage_prefix(&parent), encryption_key);
    databases.insert(name, db);
}
let routes = cluster_router(
    databases, local_replica_dir, &node_url, &client_token, &replication_token,
).await?;
let app = app.nest("/foobar", routes);
```

A host with its own SQL API can mount `cluster.peer_router()`, use `cluster.begin_replica_read(minimum_revision).await` for local or bucket-backed reads, and call `cluster.route().await` for leader requests. The returned route contains the local fenced database or the address to forward to. With this setup, members probe the authenticated peer writer endpoint. Hosts that expose a separate SQL path should also check that path from the load balancer. Mounting `cluster.router(client_token)` enables end-to-end Hrana probes between members. [Embedded cluster API](limebase-server/src/cluster.rs)

New commit records, checkpoint indexes, cluster leases and membership snapshots use Protobuf. Small checkpoint indexes stay inline. For larger checkpoints, an indexed read fetches only the index blocks it touches. Readers accept existing MessagePack and JSON commit histories and legacy JSON cluster state. Stop older cluster members and upgrade all direct bucket readers before starting the new cluster. Its first heartbeat can publish the new lease format before the first SQL write. [Storage format](docs/storage-format.md#compatibility-contract)

When upgrading an S3 launch command, replace `--bucket NAME` with `--s3` and set `AWS_BUCKET=NAME`. Move any `--region` and `--endpoint` overrides to `AWS_REGION` and `AWS_ENDPOINT_URL`. Remove the old `serve` subcommand and peer addresses from older cluster commands. Keep the existing bucket, storage prefix and node directory. For an existing deployment, stop every old writer and cluster member before starting the discovery-enabled version. Older binaries can overwrite the directory pointer when they renew the lease and cannot read format-4 range updates. Restart each former `--replica-of` follower as a member with the authoritative bucket, its own `--node-url` and a dedicated replica directory. [Cluster upgrade and storage format](docs/storage-format.md#automatic-cluster-ownership)

## Performance

On one Apple M1 Pro, we ran the same SQL against embedded Turso 0.8.4 on local disk and a two-node Limebase cluster backed by RustFS. Each benchmark ran three rounds with 2,048 keys and 1 MiB of seeded payload. Turso timings cover an in-process call and local disk commits. Limebase timings include loopback HTTP and, for commits, publication to object storage.

| One client                                                 | Hot-key read, median / p95 | Single-row commit, median / p95 |
| ---------------------------------------------------------- | -------------------------: | ------------------------------: |
| Embedded Turso                                             |           0.011 / 0.014 ms |                0.065 / 0.098 ms |
| Limebase through the leader                                |             2.39 / 3.25 ms |                21.82 / 32.62 ms |
| Limebase through the replica (local read, forwarded write) |             1.13 / 1.41 ms |                21.04 / 29.83 ms |

Eight clients sustained **5,268 replica reads/s**. In those runs, after both nodes were killed, an empty replacement verified all acknowledged updates with a **leader-routed read** in **7.77–7.79 s**. Reproduce the comparison with `mise run bench turso` and `mise run bench s3`. Remote R2 measurements are pending. [Eight-writer contention, setup and detailed results](docs/rustfs-testing.md#cluster-benchmark)

Across 30 fresh macOS arm64 processes reading a 34 MiB checkpoint from local RustFS 1.0.7 over HTTP, the first indexed row through `/replica/` reached the client in **194 ms p95** from process launch. The node received **289,857 S3 response-body bytes** by that row. The query itself used **10 sequential S3 rounds** and fetched **2 of 5 index blocks**. Run `mise run bench cold` to repeat the measurement. [Cold indexed read benchmark](docs/rustfs-testing.md#cold-indexed-read-p95)

[MIT license](LICENSE)
