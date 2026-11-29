![Limebase. Turso, backed by your object storage.](docs/brand/readme-header.webp)

# Limebase

Limebase is a self-hosted SQL database built on Turso. Run the `limebase` CLI or embed the Rust crate in a Hyper or Axum application. Applications use one cluster address. Any member can proxy reads and writes on `/` to the elected writer. `/replica/` serves read-only snapshots that can lag.

## What happens when a server goes down?

With one or two servers backed by R2, every acknowledged write is recoverable from the bucket. With three voters on independent disks, every acknowledged write survives permanent loss of one voter. R2 receives backups in the background in the three-voter deployment.

| Scenario               | 1 server + R2                               | 2 servers + R2                                           | 3 voters + R2                                                    | What `/replica/` can read                               |
| ---------------------- | ------------------------------------------- | -------------------------------------------------------- | ---------------------------------------------------------------- | ------------------------------------------------------- |
| Healthy                | Each write waits for R2                     | Each write waits for R2                                  | Each write waits for two voter disks                             | A verified snapshot on any ready member                 |
| Writer down            | Pauses until restart or replacement from R2 | Survivor takes the bucket lease, then writes wait for R2 | Two survivors elect a writer, then writes wait for both disks    | Available snapshots on surviving members                |
| Follower down          | No follower                                 | Writer continues, waiting for R2                         | Writer continues, waiting for both live disks                    | Available snapshots on live members                     |
| R2 down                | Writes pause                                | Writes pause                                             | Writes continue, waiting for two disks                           | A running member can serve verified data it already has |
| One server and R2 down | Service pauses                              | Writes pause                                             | Two surviving voters can commit to both disks after any election | Verified data on a running survivor                     |

A process restart can reuse its intact volume. A single bucket-backed server restarting during an R2 outage needs storage access to verify its cache. After permanent disk loss, an empty one- or two-server replacement recovers from R2. In a three-voter group the two survivors keep serving and can bring an empty replacement up to date even while R2 is offline. [Member recovery](#recover-a-member)

For hot reads on one or two servers, use `/replica/` when a verified local snapshot is sufficient. A new strong read on `/` reuses warm SQL pages and checks the writer lease and current history in R2. If the requested revision or pages are unavailable, the replica read can fail until it catches up. The disk-only development server below relies on its single volume.

## Start a local server

Building the server requires Rust. The repository pins the toolchain with Mise. From the repository root, install the CLI and start a server. Generate the 32-byte encryption key once and save it for every restart.

```sh
cargo install --locked --path ./limebase-server
export LIMEBASE_AUTH_TOKEN=local-dev-token
export LIMEBASE_ENCRYPTION_KEY="$(openssl rand -base64 32)"
limebase
```

The server listens on `127.0.0.1:8080` and stores data in `./limebase-data`. In another shell, use the same client token to verify the connection.

```sh
export LIMEBASE_AUTH_TOKEN=local-dev-token
limebase query --url http://127.0.0.1:8080/ 'SELECT 1 AS ready'
```

The SQL HTTP API exposes `POST /v1/pipeline` for requests and `POST /v1/cursor` for NDJSON batch results. Read-only autocommit cursors stream rows as the client consumes them. A batch that may write or continue an open transaction finishes before sending its baton and commit revision. Large results from those batches spill to an encrypted temporary file.

```sh
curl http://127.0.0.1:8080/v1/pipeline \
  -H "Authorization: Bearer $LIMEBASE_AUTH_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"requests":[{"type":"execute","stmt":{"sql":"SELECT 1 AS ready"}},{"type":"close"}]}'
```

## Performance

On one M1 Pro with eight concurrent shoppers, standalone Limebase committed **1,024 two-item orders/s**, with **11.05 ms write p95** and **15.55 ms p99**. Before background journal preparation, the same workload measured 995 orders/s, 12.82 ms p95 and 19.06 ms p99. These are medians across four interleaved release runs per build. Each run recovered all 840 acknowledged orders after a process kill. [Local engine comparison and individual trials](docs/benchmarks/local-engines-2026-11-29.md#journal-rollover-during-sustained-writes)

In two earlier same-host Docker runs with three Linux voters and the archive offline, eight shoppers committed **357–359 orders/s at 26.7–32.7 ms write p95**. After killing the writer, the two surviving voters confirmed a new write within **1.95–2.43 seconds**. Starting an empty replacement at the original address restored the third vote in **0.96–1.00 seconds**. The replacement served the complete shopping ledger locally within **1.44–1.46 seconds** of launch. All three Docker volumes shared one physical SSD. [Docker failure drill, p99 and per-run results](docs/rustfs-testing.md#losing-a-voter-volume-in-docker)

With 16 shoppers writing to the leader and three voters communicating directly over Docker's network, Limebase committed **423 orders/s at 46 ms write p95**. Sending the requests through a follower reached **437/s at 46 ms p95**. These are medians across three runs per route. The survivors recovered **all 6,912 acknowledged orders** after writer disk loss with the archive offline. [Direct peer measurements and failover](docs/rustfs-testing.md#shopping-writes-with-a-direct-peer-network)

With 16 shoppers writing to the leader, adding **80 ms of peer round-trip delay** took quorum commits from **427/s at 45.8 ms p95** to **35.3/s at 558 ms p95**. The experimental async mode went from **460/s at 44.9 ms p95** to **39.8/s at 501 ms p95**. It responds after the leader flushes its own disk. A fault test lost an accepted write when that disk was destroyed before replication. The release uses quorum durability. [Matched durable and async results](docs/rustfs-testing.md#quorum-durability-versus-asynchronous-acknowledgment)

With 40 ms added per peer round trip, 16 shoppers writing to the leader reached **66.0/s at 307 ms p95**. With 120 ms added, they reached **21.7/s at 828 ms p95**. The previous release measured 28.9/s and 9.1/s respectively. The client ran next to its entry node. [Simulated regional latency and failover results](docs/rustfs-testing.md#writes-across-simulated-regions)

### Shopping workload against local libSQL (build `005e3f0`)

Eight concurrent shoppers sent the same SQL over HTTP through a loopback proxy on one Apple M1 Pro. For Limebase, the proxy distributed requests across all live members. For native libSQL, it forwarded requests to a single server with WAL and `synchronous=FULL`. A write is one committed two-item order. Each cell shows operations per second and client-observed p95 latency.

| Deployment                           | Hot catalog reads on `/` | Hot reads on `/replica/` | Committed order writes |
| ------------------------------------ | -----------------------: | -----------------------: | ---------------------: |
| Limebase, three voters               |        7,883/s · 1.65 ms |       10,263/s · 1.52 ms |       233/s · 53.80 ms |
| Limebase, two surviving voters       |        8,301/s · 1.44 ms |       13,640/s · 1.00 ms |       303/s · 37.95 ms |
| Native libSQL 0.24.32, single server |        3,606/s · 3.04 ms |                        — |       614/s · 16.17 ms |

Each deployment verified all 840 orders. The proxy used the same application URL before and after the leader was killed with archive access blocked. The first confirmed insert took 2.03 seconds, excluding load-balancer health detection. All voters shared one host and physical disk. [Workload, per-round results and direct-to-leader comparison](docs/rustfs-testing.md#shopping-through-one-application-url)

In the APAC R2 failure drills, the bucket-backed pair fenced a stale writer and recovered its five-payment ledger on an empty disk. The three-voter group recovered consecutive payments acknowledged by different followers after the leader was killed with R2 blocked. Once the archive caught up, an independent export recovered its full ledger and passed SQLite integrity checking. [Failure drills by deployment size](docs/rustfs-testing.md#failure-drills-by-deployment-size)

## Object storage

Start the server with `limebase --s3` to use Amazon S3, Cloudflare R2, or RustFS. The server and direct-storage CLI commands use the same settings.

| Setting                                                                | Value                                                                                                       |
| ---------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------- |
| `LIMEBASE_STORAGE_BUCKET`                                              | Required bucket name. Use `--storage-prefix` for a path inside it.                                          |
| `LIMEBASE_STORAGE_REGION`                                              | Signing region. Defaults to `us-east-1`. Set to `auto` for R2.                                              |
| `LIMEBASE_STORAGE_ENDPOINT`                                            | Custom endpoint, such as `https://ACCOUNT_ID.r2.cloudflarestorage.com`. Omit for the regional AWS endpoint. |
| `LIMEBASE_STORAGE_ACCESS_KEY_ID`, `LIMEBASE_STORAGE_SECRET_ACCESS_KEY` | Set both for explicit credentials.                                                                          |
| `LIMEBASE_STORAGE_SESSION_TOKEN`                                       | Session token for temporary explicit credentials.                                                           |
| `LIMEBASE_STORAGE_ALLOW_HTTP`                                          | Set to `true` for a plain HTTP endpoint such as local RustFS. Defaults to `false`.                          |
| `LIMEBASE_STORAGE_VIRTUAL_HOSTED_STYLE_REQUEST`                        | Set to `true` when a custom endpoint already includes the bucket in its hostname. Defaults to `false`.      |

On AWS, omit explicit credentials to use an EC2 instance profile, ECS task role, or EKS workload identity. The credential provider uses the role settings supplied by the platform.

A standalone S3 server confirms a transaction after publishing its commit record in the bucket. Keep its replica directory on a persistent volume to reuse cached pages after restart. The directory defaults to `./replica` and can be set with `--cluster-local-dir`.

Limebase stores encrypted patches of up to 64 KiB inside the commit object. Concurrent transactions can share a publication and each receives its own receipt. Larger changes upload a separate payload before publication. [Storage format](docs/storage-format.md#commit-records)

## Serve a cluster

### One or two servers using R2

Start one server with `limebase --s3 --cluster-local-dir ./replica`. For two, set the same `LIMEBASE_REPLICATION_TOKEN` on both and give each server its own reachable `--node-url` and persistent directory. Leave the voter list empty on both. For example, run this on node A and substitute node B’s URL on the other server.

```sh
limebase --s3 --listen 0.0.0.0:8080 --node-url https://node-a.example.com --cluster-local-dir ./replica
```

To grow an existing single server, restart it with its advertised URL and replication token, keeping its storage configuration, key and replica directory. Start the second member on an empty volume and add it to the application load balancer when ready. Both servers use the same bucket history through the transition. [One-to-two recovery test](e2e/single-durability.test.ts)

A populated bucket-backed database rejects switching its prefix to Raft by adding `--voter`. Moving it into a new voter group requires a separate migration. [Storage ownership](docs/storage-format.md#quorum-acknowledgments-and-the-s3-archive)

### Three or more Raft voters

Give every member the same bucket, prefix, encryption key, client token, and separate `LIMEBASE_REPLICATION_TOKEN` for peer traffic. Give each voter its own persistent directory on a separate machine and a URL that peers can reach directly. Run this command on the first member behind an HTTPS proxy. On the other two, change only `--node-url` and the path to their own volumes.

```sh
limebase --listen 0.0.0.0:8080 --s3 \
  --node-url https://node-a.example.com --cluster-local-dir ./replica \
  --voter https://node-a.example.com --voter https://node-b.example.com --voter https://node-c.example.com \
  --storage-prefix tenants --database main --database reports
```

The example stores the databases under `tenants/main/` and `tenants/reports/`. They share one elected leader and client token, and each has its own SQL tables and commit revisions. Declare the same names on every member. An unnamed database uses the storage prefix itself. The same `--storage-prefix` and `--database` flags work on a standalone server.

Set the same odd-sized list of voter URLs on every member. Each URL stays with its slot when you replace a disk. With three voters, a commit succeeds once two disks have persisted it. If the leader goes offline, the remaining two can elect a successor and recover all acknowledged writes even during an R2 outage. A lone survivor waits for a quorum before accepting writes. The elected SQL leader archives committed records to the bucket in order. Its database status reports the last confirmed archive revision in `archived_revision`. Once it has verified both the archive and its local replica, `oldest_unarchived_observed_ms` gives a lower bound on the age of the backlog observed by this writer. Zero means no known backlog. A newly elected writer needs time to establish that observation.

Optionally repeat `--preferred-leader URL` in priority order on every node. In a voter cluster each URL must be a configured voter. Higher-ranked voters start campaigning sooner when the leader is absent. Any voter with an up-to-date log can win a majority, and a returning preferred voter follows a healthy incumbent. The voter list remains fixed when preferences change. Embedded services use `ClusterConfig::voters` and `ClusterConfig::preferred_leaders`. Clusters configured without voters confirm writes directly in the shared bucket.

Point one application hostname at a load balancer that sends requests to healthy members. Use `/ready` to check the pool. Backends can use the same hostname across elections and transactions. Limebase uses the transaction baton to route each follow-up request, so the load balancer can distribute requests without session affinity.

| Cluster URL on the load balancer                              | Behavior                                                                             |
| ------------------------------------------------------------- | ------------------------------------------------------------------------------------ |
| `/databases/main/`                                            | Routes reads and writes to the elected leader.                                       |
| `/databases/main/replica/`                                    | Reads on the receiving member. Its snapshot can lag.                                 |
| `/ready`                                                      | Returns 204 when the member can serve at least one declared database, otherwise 503. |
| `/databases/main/ready/leader`, `/databases/main/ready/local` | Check the path to the writer or the local replica for this database.                 |

Append `v1/pipeline` or `v1/cursor` to the database URL. For an unnamed database, use `/` or `/replica/` as the base path. If the advertised URL includes a mount such as `/storage`, include it in the client and health-check paths and preserve it at the reverse proxy.

![How requests reach the leader, the local replica, or a snapshot in storage.](docs/cluster-routing.svg)

Followers keep a publication stream open to the leader. Raft RPCs and forwarded SQL use separate HTTP connection pools. Each follower uses its SQL pool to probe the current leader, so a subsequent request can reuse a warm connection. A write sent through a follower still makes a round trip to the leader and waits for the configured durability acknowledgment. If a forwarded request is awaiting headers when its observed writer epoch is superseded, the proxy can return HTTP 502. The write may already have committed. Reconcile it using its request ID.

### Transactions and replica reads

The SQL service uses row-level MVCC for autocommit `INSERT`, `UPDATE`, and `DELETE`. Use `BEGIN CONCURRENT` to let multi-statement transactions update independent rows at the same time. On `SQLITE_BUSY`, retry the whole transaction. Use `BEGIN IMMEDIATE` to reserve the writer for schema changes. For an imported SQLite table that has only SQLite’s AUTOINCREMENT sequence, standalone inserts use the exclusive writer automatically. Use `BEGIN IMMEDIATE` for explicit transactions that insert into that table.

A successful HTTP commit returns `x-limebase-commit-revision`. Send it as `x-limebase-min-revision` on a replica read to request a snapshot at or beyond that position. Replicas stream committed changes while older checkpoint pages continue downloading. A member returns HTTP 503 if it cannot open a verified snapshot at the requested revision. An open transaction stays on its original node and snapshot. Send its baton through the same connection URL. If the node holding an open transaction dies, start a new transaction after failover. If the commit response was lost, use the request ID to check the outcome first. Requesting a newer revision inside an open replica transaction returns 409.

### Retry an order after a lost response

Generate a unique request ID before checkout and keep it for every retry. Store the ID and the original order inputs together.

```sql
CREATE TABLE orders (
  id INTEGER PRIMARY KEY,
  request_id TEXT NOT NULL UNIQUE,
  quantity INTEGER NOT NULL
);
```

Send these statements to the application's default database URL for each attempt, binding the same request ID and quantity both times.

```sql
INSERT INTO orders(request_id, quantity) VALUES (?1, ?2)
ON CONFLICT(request_id) DO NOTHING;
SELECT id FROM orders WHERE request_id = ?1 AND quantity = ?2;
```

If the response is lost, repeat the pair. The lookup returns the original order ID even after failover. An empty result means the request ID was used with different inputs. Keep the request ID and its original inputs for the lifetime of the retry window. [Failover test](e2e/cluster.test.ts)

### Recover a member

**Process restart with its disk.** Restart a voter with its current volume at its original URL. Its persisted vote and log allow it to rejoin while R2 is unavailable.

**Permanent loss of one voter disk.** Find the lost voter's numeric ID using the authenticated `GET /cluster/quorum/status` on the survivors. The `voters` field lists the committed voting configurations. With one disk lost, its ID is the member absent from the survivors’ `node_id` values. Start the replacement on an empty volume at the lost voter's original URL with the same deployment flags and `--replace-voter <lost-id>`. The surviving majority admits the new disk as a learner, replicates the log and commits the new voting configuration. Once status shows a single configuration containing the new ID on all three nodes, the cluster can lose another voter. An ordinary restart of the replacement can omit `--replace-voter`. [Replacement failure drill](e2e/quorum.test.ts)

**Loss of all voter disks.** Recovery is limited to the history available in the archive. Fence the old deployment. Copy the encrypted per-database archive at the same prefix into a separate empty bucket, including `archive/`, `commits/`, payloads and checkpoint index blocks. Keep the original bucket's `storage-owner` and `quorum-members/` there. Start a fresh group with the same encryption key and database names, then verify the recovered ledger before switching application traffic.

Replica reads can start as soon as a snapshot is verified while the rest downloads in the background. In a cluster that commits directly to the bucket, restart using the original bucket, prefix, declared database names, key and tokens. Writes resume after the replacement acquires the lease and publishes a writer epoch for the database. If a connection breaks during a write, use the application's request ID or check application state before retrying. [Storage and recovery](docs/storage-format.md)

## Query, dump, import, and clean up

Use `query --url` for writes to a running cluster. Direct storage commands use the deployment’s encryption key and can run with all servers stopped. A bucket dump from a voter cluster contains only the history that has reached the archive. Send changes to a running voter cluster through the application's default database URL.

```sh
limebase query --url https://db.example.com/databases/main/ 'SELECT 1'
limebase dump --s3 --storage-prefix tenants --database main ./main.sqlite
sqlite3 -readonly ./main.sqlite 'PRAGMA integrity_check'
limebase import --s3 --storage-prefix tenants --database restored ./main.sqlite
limebase cleanup --s3 --storage-prefix tenants --database main
```

`dump` writes one committed revision to a new plaintext SQLite file. `import` requires the `sqlite3` executable on PATH and an empty destination database. To resume an interrupted transfer, keep its temporary working directory and rerun the same command. Both the working files and the dump contain plaintext. `cleanup` previews unreachable uploads. Add `--apply` to delete confirmed losing uploads and completed tracking records.

## Embed Limebase in Rust

Enable the `http` feature on the `limebase` crate. Open one service with a configured `Database` and client token. For shared local storage, construct the handle with `Database::new_local`. For object storage, pass the configured store, prefix, and 32-byte key to `Database::new`.

```rust
use limebase::{Limebase, LimebaseConfig};

let service = Limebase::open(LimebaseConfig::new(database, client_token)).await?;
```

To send Limebase warnings to the host application's logger, pass an `Arc<dyn limebase::log::Log>` when building the service. The logger receives records from every named database and background task in that service, and can filter by level or module target. Its callback runs on the task emitting the warning, so use a nonblocking sink. Without a supplied logger, Limebase writes its warnings to stderr. Direct Rust callers can also use `Database::with_logger`.

```rust
let config = LimebaseConfig::new(database, client_token).with_logger(app_logger.clone());
let service = Limebase::open(config).await?;
```

A Hyper 1.x host can serve the whole connection or forward selected requests with `hyper::service::Service::call`. Pass request paths relative to the Limebase mount.

```rust
use hyper::server::conn::http1;
use hyper_util::rt::TokioIo;

http1::Builder::new()
    .serve_connection(TokioIo::new(socket), service.hyper_service())
    .await?;
```

An Axum host can nest the router alongside its own routes.

```rust
use axum::{Router, routing::get};

let app: Router = Router::new()
    .route("/health", get(|| async { "ok" }))
    .nest("/storage", service.router());
```

For a cluster, set `config.cluster` to `Some(ClusterConfig::new(node_url, replica_dir, replication_token))` before opening the service. Enable `replication-tls` for HTTPS peers. The advertised URL must reach the mounted service. Keep the listener running during `service.shutdown().await` so peers can verify the departure. Use `let config = config.with_database_names(names)?;` to derive named databases from the root handle, or `config.add_database(name, handle)?` for individually configured stores. For direct Rust transactions, call `Database::begin_concurrent()` and use the receipt returned by `commit().await`. [Embedding tests](limebase/tests/http_service.rs)

## Development

With Docker running, use `mise run test` for the full suite. Build the Rust API reference with `cargo doc --locked --workspace --all-features --no-deps`. [Test commands](docs/rustfs-testing.md#run-the-tests) · [MIT license](LICENSE)
