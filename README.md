![Limebase. Turso, backed by your object storage.](docs/brand/readme-header.webp)

# Limebase

Limebase is a self-hosted SQL database built on Turso. Run the `limebase` CLI or embed the `limebase` Rust crate in a Hyper or Axum application. Data lives in a local directory or an S3-compatible bucket. In a cluster, the elected leader publishes each commit to shared storage before acknowledging it. A replacement can recover acknowledged writes even if every member loses its disk.

## Start a local server

From the repository root, install the CLI and start a server. Generate the 32-byte encryption key once and save it for every restart.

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

### Shopping workload against Turso Cloud

Eight clients browsed an indexed catalog, fetched a customer's four newest orders, or checked out two items in one durable transaction. Each cell shows **completed operations/s · client p95** over three short rounds. The mixed workload used 50% browse, 25% history and 25% checkout.

| Workload       | Turso Free, Tokyo | Limebase, 32 ms client + 8 ms per bucket call | Limebase, 32 ms client only | Limebase, loopback |
| -------------- | ----------------: | --------------------------------------------: | --------------------------: | -----------------: |
| Browse catalog |       232 · 45 ms |                                   157 · 55 ms |                 215 · 41 ms |     5,185 · 1.7 ms |
| Order history  |       202 · 64 ms |                                   159 · 55 ms |                 206 · 41 ms |     3,793 · 3.1 ms |
| Checkout       |    8.3 · 1,166 ms |                                 17.9 · 446 ms |               74.8 · 134 ms |       89.9 · 98 ms |
| Mixed          |     52.6 · 452 ms |                                 71.3 · 277 ms |                 185 · 59 ms |        366 · 78 ms |

Turso was a live Tokyo database. Limebase used local RustFS on an Apple M1 Pro. The two delay models add 32 ms to each client response. One also adds 8 ms to every object-storage request, including lease checks and missing-object lookups. These are sensitivity tests. Regional Limebase and paid Turso plans remain unmeasured.

Against `a3b3583`, the bucket leader improved from **21.2 to 89.9 checkouts/s** on loopback. A bounded writer queue eliminated 240 busy retries across the workload, and every traced checkout fit in one durable commit PUT. Checkout p95 fell from 608 to 98 ms. Queuing raised p50 from 26 to 85 ms. An empty-disk replacement recovered all 216 acknowledged checkouts and passed SQLite's integrity check. [Method, per-round data and local-disk results](docs/rustfs-testing.md#commerce-comparison-with-turso-cloud)

### Point reads and single-row updates

These client-observed rates compare `167e8f2` and `a3b3583`, which introduced group commit and verified read-snapshot reuse. Each write increments one row in its own durable transaction. Each read fetches one user by primary key through the default strongly consistent HTTP endpoint.

| Storage              |  Cold reads/s | Cold writes/s |        Hot reads/s | Hot writes/s |
| -------------------- | ------------: | ------------: | -----------------: | -----------: |
| Local directory      | 247 → **173** |   74 → **66** | 5,960 → **22,414** | 88 → **275** |
| RustFS bucket leader | 179 → **269** |   34 → **62** |  1,535 → **3,651** | 66 → **266** |

**Hot** used eight clients for three ten-second windows per operation. **Cold** used one first request per process after a forced restart with its drive retained, 20 samples per operation. Cold rates are the reciprocal of mean first-request latency after readiness. The release builds ran on an Apple M1 Pro with 16 GiB RAM, with loopback HTTP and a local RustFS 1.0.7 container. The baseline was `167e8f2`.

Local first-request latency increased to **6.6 ms p95 for reads and 15.9 ms for writes**. Including process startup, those figures were **12.0 ms and 21.7 ms**. The bucket leader answered its first read and write in **6.9 ms and 17.3 ms p95** after readiness. Local timing starts at socket readiness. Bucket readiness includes election and database adoption. Restarting the sole voting member took about **6.3 s** from launch to response. These cold-start figures use loopback networking.

Both backends recovered the expected counters for all **16,511 acknowledged updates** after a final forced restart and passed SQLite integrity checks. A separate one-minute, two-node run placed **185 individually committed orders/s** through a follower while two clients read that replica. Writes took **76 ms p95** and **102 ms p99**. After both nodes were killed, an empty-disk replacement recovered all **11,132 orders**. Reproduce these runs with Docker, `mise run bench rates` and `mise run bench sustained`. [Benchmark method and SQL](docs/rustfs-testing.md#retained-drive-throughput)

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

Limebase stores encrypted patches of up to 64 KiB inside the commit object. Concurrent transactions can share one conditional bucket PUT, each with its own durable receipt. Larger changes upload a separate payload before publication. [Storage format](docs/storage-format.md#commit-records)

## Serve a cluster

Give every member the same bucket, prefix, encryption key, client token, and separate `LIMEBASE_REPLICATION_TOKEN` for peer traffic. Each member needs its own replica directory and a URL that peers can reach directly. For example, run this on the first member behind an HTTPS proxy, then start the others with their own advertised URLs.

```sh
limebase --listen 0.0.0.0:8080 --s3 \
  --node-url https://node-a.example.com --cluster-local-dir ./replica \
  --prefix tenants --database main --database reports
```

The example stores the databases under `tenants/main/` and `tenants/reports/`. They share one elected leader and client token, and each has its own SQL tables and commit revisions. Declare the same names on every member. An unnamed database uses the storage prefix itself. The same `--prefix` and `--database` flags work on a standalone server.

| Cluster URL on the load balancer                              | Behavior                                                                             |
| ------------------------------------------------------------- | ------------------------------------------------------------------------------------ |
| `/databases/main/`                                            | Routes reads and writes to the elected leader.                                       |
| `/databases/main/replica/`                                    | Reads on the receiving member. Its snapshot can lag.                                 |
| `/ready`                                                      | Returns 204 when the member can serve at least one declared database, otherwise 503. |
| `/databases/main/ready/leader`, `/databases/main/ready/local` | Check the path to the writer or the local replica for this database.                 |

Append `v1/pipeline` or `v1/cursor` to the database URL. For an unnamed database, use `/` and `/replica/` as the base paths. If the advertised URL includes a mount such as `/storage`, include it in the client and health-check paths and preserve it at the reverse proxy.

![How requests reach the leader, the local replica, or a snapshot in storage.](docs/cluster-routing.svg)

### Transactions and replica reads

The SQL service uses row-level MVCC for autocommit `INSERT`, `UPDATE`, and `DELETE`. Use `BEGIN CONCURRENT` to let multi-statement transactions update independent rows at the same time. On `SQLITE_BUSY`, retry the whole transaction. Use `BEGIN IMMEDIATE` to reserve the writer for schema changes. For an imported SQLite table that has only SQLite’s AUTOINCREMENT sequence, standalone inserts use the exclusive writer automatically. Use `BEGIN IMMEDIATE` for explicit transactions that insert into that table.

A successful HTTP commit returns `x-limebase-commit-revision`. Send it as `x-limebase-min-revision` on a replica read to see at least that revision. A member can open the committed snapshot from the bucket when its local copy is behind. It returns 503 if the requested snapshot is unavailable. An open transaction stays on its original node and snapshot. Send its baton through the same leader or replica path. Requesting a newer revision inside that transaction returns 409.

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

A restarting member reuses verified data from its replica directory. After losing every disk, run the same cluster command on a fresh member with its own reachable URL and empty replica directory. Restore the original bucket, prefix, declared database names, key, and tokens. Point the load balancer at the replacement. Peers discover one another through the bucket.

Replica reads can start as soon as a snapshot is verified, while the rest downloads in the background. Writes resume after the replacement claims the lease and publishes a writer epoch for the database. During a bucket outage, a running replica can read ranges it has already cached. If a connection breaks during a write, use the application's request ID or check application state before retrying. [Storage and recovery](docs/storage-format.md)

## Query, dump, import, and clean up

Use `query --url` for writes to a running cluster. Direct storage commands use the deployment’s encryption key and can run with all servers stopped.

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
