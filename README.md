![Limebase. Turso, backed by your object storage.](docs/brand/readme-header.webp)

# Limebase

Limebase is a self-hosted SQL database built on Turso. Run the `limebase` CLI or embed the `limebase` Rust crate in a Hyper or Axum application. In a three-voter cluster, a successful write survives the loss of any one voter. Limebase archives committed data to S3 in the background. A standalone server can store its database on disk or directly in an S3-compatible bucket. Applications connect to the writer for reads and writes, or to a read-only replica for a snapshot that can lag.

## Start a local server

Building the server requires Rust and the Protocol Buffers compiler (`protoc`). The repository pins both with Mise. From the repository root, install the CLI and start a server. Generate the 32-byte encryption key once and save it for every restart.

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

### Shopping workload against local libSQL

Eight concurrent shoppers sent the same SQL over HTTP on one Apple M1 Pro. A write is a two-item order committed in one transaction. Each Limebase voter was a separate process with its own storage directory. The backup endpoint rejected requests throughout each timed run. Each result below shows operations per second and client-observed p95 latency.

| Deployment                                              | Hot catalog reads | Committed order writes |
| ------------------------------------------------------- | ----------------: | ---------------------: |
| Native libSQL 0.24.32, WAL with synchronous FULL        | 3,896/s · 2.73 ms |        618/s · 15.6 ms |
| Limebase, three live voters, leader URL                 | 7,561/s · 1.45 ms |        215/s · 60.2 ms |
| Limebase, same cluster, read-only replica URL           | 2,801/s · 3.40 ms |              Read-only |
| Limebase, two surviving voters after killing the leader | 7,543/s · 1.44 ms |        268/s · 46.1 ms |

Each read result covers 12,288 catalog queries across three rounds. Each write result covers 384 timed orders, and each cohort verified all 840 orders written by the full workload. With a single shopper the three-voter cluster delivered 39 writes/s at 42.9 ms p95. Native libSQL delivered 1,293/s at 1.16 ms. With eight shoppers, group commit reduced Limebase write p95 from 488 ms in the initial build to 60.2 ms. After a leader kill the survivors acknowledged their first new write in 2.08 seconds. All voters shared one host and physical disk. Cross-host latency and independent disk failures still need measurement. [Benchmark method and per-round results](docs/rustfs-testing.md#three-voter-shopping-workload-and-failover)

In a separate APAC R2 failure drill, a different follower persisted each of two consecutive payments. With the bucket blocked, the leader was killed and the two surviving disks recovered both payments. Once R2 returned and caught up, all voters were stopped and an independent export recovered the full five-payment ledger. [R2 failover test](e2e/quorum-r2.ts)

## Object storage

Start the server with `limebase --s3` to use Amazon S3, Cloudflare R2, or RustFS. The server and direct-storage CLI commands use the same settings.

| Setting                                                                | Value                                                                                                       |
| ---------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------- |
| `LIMEBASE_STORAGE_BUCKET`                                              | Required bucket name. Use `--prefix` for a path inside it.                                                  |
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

Give every member the same bucket, prefix, encryption key, client token, and separate `LIMEBASE_REPLICATION_TOKEN` for peer traffic. Give each voter its own persistent directory on a separate machine and a URL that peers can reach directly. Run this command on the first member behind an HTTPS proxy. On the other two, change only `--node-url` and the path to their own volumes.

```sh
limebase --listen 0.0.0.0:8080 --s3 \
  --node-url https://node-a.example.com --cluster-local-dir ./replica \
  --voter https://node-a.example.com --voter https://node-b.example.com --voter https://node-c.example.com \
  --prefix tenants --database main --database reports
```

The example stores the databases under `tenants/main/` and `tenants/reports/`. They share one elected leader and client token, and each has its own SQL tables and commit revisions. Declare the same names on every member. An unnamed database uses the storage prefix itself. The same `--prefix` and `--database` flags work on a standalone server.

Set the same fixed, odd-sized voter list on every member. With three voters, a commit succeeds once two disks have persisted it. If the leader goes offline, the remaining two can elect a successor and recover all acknowledged writes even during an R2 outage. A lone survivor waits for a quorum before accepting writes. The elected SQL leader archives committed records to the bucket in order. Its database status reports the last confirmed archive revision in `archived_revision`.

Optionally repeat `--preferred-leader URL` in priority order on every node. In a voter cluster each URL must be a configured voter. Higher-ranked voters start campaigning sooner when the leader is absent. Any voter with an up-to-date log can win a majority, and a returning preferred voter follows a healthy incumbent. The voter list remains fixed when preferences change. Embedded services use `ClusterConfig::voters` and `ClusterConfig::preferred_leaders`. Clusters configured without voters confirm writes directly in the shared bucket.

| Cluster URL on the load balancer                              | Behavior                                                                             |
| ------------------------------------------------------------- | ------------------------------------------------------------------------------------ |
| `/databases/main/`                                            | Routes reads and writes to the elected leader.                                       |
| `/databases/main/replica/`                                    | Reads on the receiving member. Its snapshot can lag.                                 |
| `/ready`                                                      | Returns 204 when the member can serve at least one declared database, otherwise 503. |
| `/databases/main/ready/leader`, `/databases/main/ready/local` | Check the path to the writer or the local replica for this database.                 |

Append `v1/pipeline` or `v1/cursor` to the database URL. For an unnamed database, use `/` or `/replica/` as the base path. If the advertised URL includes a mount such as `/storage`, include it in the client and health-check paths and preserve it at the reverse proxy.

![How requests reach the leader, the local replica, or a snapshot in storage.](docs/cluster-routing.svg)

### Transactions and replica reads

The SQL service uses row-level MVCC for autocommit `INSERT`, `UPDATE`, and `DELETE`. Use `BEGIN CONCURRENT` to let multi-statement transactions update independent rows at the same time. On `SQLITE_BUSY`, retry the whole transaction. Use `BEGIN IMMEDIATE` to reserve the writer for schema changes. For an imported SQLite table that has only SQLite’s AUTOINCREMENT sequence, standalone inserts use the exclusive writer automatically. Use `BEGIN IMMEDIATE` for explicit transactions that insert into that table.

A successful HTTP commit returns `x-limebase-commit-revision`. Send it as `x-limebase-min-revision` on a replica read to request a snapshot at or beyond that position. Replicas stream committed changes while older checkpoint pages continue downloading. A member returns HTTP 503 if it cannot open a verified snapshot at the requested revision. An open transaction stays on its original node and snapshot. Send its baton through the same connection URL. Requesting a newer revision inside that transaction returns 409.

### Retry an order after a lost response

Generate a unique request ID before checkout and keep it for every retry. Store the ID and the original order inputs together.

```sql
CREATE TABLE orders (
  id INTEGER PRIMARY KEY,
  request_id TEXT NOT NULL UNIQUE,
  quantity INTEGER NOT NULL
);
```

Send these statements to the leader URL for each attempt, binding the same request ID and quantity both times.

```sql
INSERT INTO orders(request_id, quantity) VALUES (?1, ?2)
ON CONFLICT(request_id) DO NOTHING;
SELECT id FROM orders WHERE request_id = ?1 AND quantity = ?2;
```

If the response is lost, repeat the pair. The lookup returns the original order ID even after failover. An empty result means the request ID was used with different inputs. Keep the request ID and its original inputs for the lifetime of the retry window. [Failover test](e2e/cluster.test.ts)

### Recover a member

Reattach a voter's **current, intact volume** at its original URL. A majority of registered disks can elect a writer while the backup bucket is unavailable. Raft votes must remain monotonic. An erased or rolled-back voter disk cannot safely resume that identity. The server rejects an empty replacement for a registered voter. Three voters tolerate the permanent loss of one while the two survivors remain available.

The current release uses fixed voting membership. To regain three-way redundancy after permanent disk loss, provision a fresh group. Quiesce application writes, wait until `archived_revision` covers the final committed receipt for every database, then stop and fence the old group. In a **separate empty bucket** copy the encrypted per-database archive at exactly the same prefix, including `archive/`, `commits/`, payloads and checkpoint index blocks. Leave the old deployment's `storage-owner` and `quorum-members/` registration records in the original bucket. Use the same encryption key and database names, fresh voter directories and a new voter configuration. Verify the recovered ledger before switching the application URL. After total disk loss, recovery ends at the last verified archive publication. A live membership replacement API would eliminate this maintenance window.

Replica reads can start as soon as a snapshot is verified while the rest downloads in the background. In a cluster that commits directly to the bucket, restart using the original bucket, prefix, declared database names, key and tokens. Writes resume after the replacement acquires the lease and publishes a writer epoch for the database. If a connection breaks during a write, use the application's request ID or check application state before retrying. [Storage and recovery](docs/storage-format.md)

## Query, dump, import, and clean up

Use `query --url` for writes to a running cluster. Direct storage commands use the deployment’s encryption key and can run with all servers stopped. A bucket dump from a voter cluster contains only the history that has reached the archive. Send changes to a running voter cluster through its writer URL.

```sh
limebase query --url https://db.example.com/databases/main/ 'SELECT 1'
limebase dump --s3 --prefix tenants --database main ./main.sqlite
sqlite3 -readonly ./main.sqlite 'PRAGMA integrity_check'
limebase import --s3 --prefix tenants --database restored ./main.sqlite
limebase cleanup --s3 --prefix tenants --database main
```

`dump` writes one committed revision to a new plaintext SQLite file. `import` requires the `sqlite3` executable on PATH and an empty destination database. To resume an interrupted transfer, keep its temporary working directory and rerun the same command. Both the working files and the dump contain plaintext. `cleanup` previews unreachable uploads. Add `--apply` to delete confirmed losing uploads and completed tracking records.

## Embed Limebase in Rust

Enable the `http` feature on the `limebase` crate. Open one service with a configured `Database` and client token. For shared local storage, construct the handle with `Database::new_local`. For object storage, pass the configured store, prefix, and 32-byte key to `Database::new`.

```rust
use limebase::{Limebase, LimebaseConfig};

let service = Limebase::open(LimebaseConfig::new(database, client_token)).await?;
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
