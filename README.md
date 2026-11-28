![Limebase. Turso, backed by your object storage.](docs/brand/readme-header.webp)

# Limebase

Limebase is a self-hosted SQL database built on Turso. Run the `limebase` CLI or embed the `limebase` Rust crate in a Hyper or Axum application. Data lives in a local directory or an S3-compatible bucket. A bucket-backed server acknowledges commits after flushing its local journal and copies them to object storage in the background. Use the `/durable/` connection URL for writes that must survive losing the writer and its disk immediately after acknowledgment.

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

### Hot Limebase versus local libSQL

Local libSQL is our target for warm application requests. Eight shoppers sent SQL over loopback HTTP to native libSQL Server (`sqld` 0.24.32) and Limebase. Each write is one committed two-item order. Four SQL statements change six rows. Limebase counts it when the client receives the commit acknowledgment after the writer flushes its local journal. R2 backup runs in the background. Each cell shows **operations/s · p95 response time**.

| Deployment                                   |    Catalog reads | Local write transactions |
| -------------------------------------------- | ---------------: | -----------------------: |
| Local libSQL, default (`synchronous=NORMAL`) |   3,102 · 4.6 ms |              573 · 15 ms |
| Local libSQL, strong (`synchronous=FULL`)    |   3,601 · 2.9 ms |              529 · 16 ms |
| Limebase + background R2, default            | 12,677 · 0.86 ms |              534 · 19 ms |

Queued orders now share a journal flush and reuse a verified writer image. This raised Limebase from 84 to 534 local write transactions/s. In a longer run, eight shoppers reached **562 writes/s** versus **529/s** for strong-mode libSQL. One shopper reached **147/s** versus **1,452/s**. Limebase fully flushes the Mac’s drive before acknowledgment. Both libSQL modes used WAL with `fullfsync` off. R2 caught up 24 s after the longer run, and an empty replacement recovered all 840 orders.

After a retained-drive restart, the first catalog read took 5 ms p95 and the first local write took 23 ms p95 once the R2 leader was ready. Including startup and election, those responses took 19 s and 25 s p95 across three restarts per operation. [Method](docs/rustfs-testing.md#hot-comparison-with-local-libsql) · [Per-round results](docs/benchmarks/commerce-grouped-writes-2026-11-28.csv)

At `540ef5e`, with eight shoppers, real APAC R2 and 30 ms of added client delay, the default URL delivered **171 local write transactions/s at 53 ms p95**. The durable URL delivered **6.7–6.8 bucket-confirmed transactions/s at 1.27–1.69 s p95**. Hot catalog reads on the durable URL took 36–40 ms p95. The first durable run stopped on HTTP 503. Both subsequent runs recovered all 216 orders on an empty drive. Reusing a valid leader grant and filling each upload at dispatch raised the eight-shopper result to **9.5 bucket-confirmed transactions/s at 1.01 s p95** on the same workload. That run also recovered all 216 orders. [Per-round measurements](docs/benchmarks/commerce-grouped-writes-2026-11-28.csv)

For a service that uses `/durable/` only for money, we ran 456 ordinary cart writes alongside 24 payments on APAC R2. Across two runs, cart responses took **14–25 ms p95** and full payment responses took **1.33–1.76 s p95**. In the traced run, cart changes reached R2 **1.36 s p95** after local commit. Limebase spent **38 ms p95** processing a payment after subtracting R2 waits. Both empty-disk replacements recovered every payment and all 48 ledger entries. [Timing breakdown and reproduction](docs/rustfs-testing.md#occasional-durable-payments)

### Hot and cold shopping requests

The earlier November 28 comparison ran the same indexed catalog browse and two-item checkout with Limebase `5626ea1`, SQLite 3.54.1, and Turso Cloud Free in Tokyo. Each hot cell shows **operations/s · p95 response time** with eight shoppers.

| Deployment                                        |       Hot browse |    Hot checkout |
| ------------------------------------------------- | ---------------: | --------------: |
| SQLite WAL/FULL, loopback                         | 25,091 · 0.36 ms |  5,926 · 2.3 ms |
| SQLite WAL/FULL, macOS fullfsync on, loopback     | 15,436 · 0.66 ms |     219 · 63 ms |
| Limebase standalone, loopback                     | 14,244 · 0.80 ms |    85.6 · 96 ms |
| Limebase + R2, local acknowledgment, loopback     | 14,998 · 0.69 ms |   83.8 · 103 ms |
| Limebase + R2, local acknowledgment, 30 ms added  |      234 · 35 ms |   77.4 · 123 ms |
| Limebase + R2, bucket acknowledgment, 30 ms added |      228 · 38 ms | 6.31 · 1,703 ms |
| Turso Cloud Free, Tokyo, real network             |      222 · 43 ms | 8.98 · 1,126 ms |

The added delay approximates the 30.2 ms median `SELECT 1` response from Tokyo. R2 traffic crossed the real network in both modes. With that client delay, local acknowledgment delivered **8.6× Turso's checkout throughput**. Waiting for R2 on every checkout delivered **70% of Turso's throughput**. The local mode can lose acknowledged writes if the writer's disk disappears before upload.

Cold throughput below counts **first requests/s** for one shopper. Each pair gives **browse / checkout**. Fresh connections go to a running service. The restart columns use a freshly launched server with its previous drive.

| Deployment                                    | Fresh connection, ops/s | After restart and readiness, ops/s | Launch to response, p95 |
| --------------------------------------------- | ----------------------: | ---------------------------------: | ----------------------: |
| SQLite WAL/FULL, loopback                     |           9,179 / 4,854 |                          823 / 692 |          16.7 / 16.2 ms |
| SQLite WAL/FULL, macOS fullfsync on, loopback |             2,384 / 194 |                          722 / 178 |          34.7 / 25.8 ms |
| Limebase standalone, loopback                 |            1,886 / 75.7 |                         310 / 68.7 |          10.3 / 22.1 ms |
| Limebase + R2, local acknowledgment, loopback |            1,978 / 73.4 |                         239 / 40.6 |       **26.6 / 34.2 s** |
| Turso Cloud Free, Tokyo                       |             7.59 / 4.20 |                        Unavailable |             Unavailable |

Once the R2 leader was ready, its first browse took **6 ms p95** and its first checkout **29 ms p95**. Startup dominated the outage. Separate runs with empty replacement drives took **13.5–21.5 s** from launch to the first successful catalog read. All three replacements recovered every checkout after the backup watermark was confirmed. Turso’s fresh HTTPS connection took **166 / 286 ms p95** for browse / checkout. Its managed server could not be restarted for this comparison. [Method and reproduction](docs/rustfs-testing.md#hot-and-cold-shopping-requests) · [Full results (CSV)](docs/benchmarks/commerce-hot-cold-5626ea1.csv)

### Earlier TurboLite and HaQLite comparison

Eight clients browsed an indexed catalog, fetched recent orders, or checked out two items in one transaction. The mixed workload was 50% browse, 25% order history and 25% checkout. Each cell shows **completed operations/s · p95 response time** over three short rounds. All R2 configurations used the same APAC bucket and Mac.

| Deployment and write acknowledgment                    |          Browse |   Order history | Two-item checkout |           Mixed |
| ------------------------------------------------------ | --------------: | --------------: | ----------------: | --------------: |
| Limebase, local journal + background R2                | 14,226 · 0.7 ms |  6,575 · 2.5 ms |     78.9 · 117 ms |     292 · 99 ms |
| TurboLite, local WAL + final R2 checkpoint             | 16,421 · 0.7 ms | 15,071 · 0.9 ms |       186 · 76 ms |     699 · 18 ms |
| HaQLite, Continuous mode + R2                          |  5,617 · 1.7 ms |  5,277 · 2.0 ms |       388 · 42 ms |  2,492 · 4.6 ms |
| Limebase, local journal + 32 ms simulated client delay |     233 · 35 ms |     220 · 39 ms |     73.0 · 129 ms |     191 · 57 ms |
| Turso Cloud Free, Tokyo                                |     232 · 45 ms |     202 · 64 ms |   8.27 · 1,166 ms |   52.6 · 452 ms |
| Prior Limebase, synchronous R2 (`a8ea37d`)             |   42.6 · 208 ms |   39.7 · 213 ms |  1.08 · 13,178 ms | 4.09 · 5,391 ms |

Turso's client crossed the network to Tokyo. The other SQL servers ran on the client’s Mac. The additional Limebase run injected a fixed 32 ms client delay while keeping storage traffic on real R2. Turso waits for remote durability. The new Limebase default flushes the writer’s disk before acknowledgment. [Turso durability](https://docs.turso.tech/cloud/durability)

Limebase recovered all 216 checkouts on an empty replacement after waiting for backup. The final drain took 9.3 seconds with loopback clients and 1.5 seconds with client delay. TurboLite also recovered all orders after an explicit final checkpoint. HaQLite verified the live ledger, but its restored copies did not pass our independent recovery check within the test window. HaQLite led on checkout and mixed throughput. TurboLite led on order-history reads. [Method and recovery results](docs/rustfs-testing.md#local-acknowledgments-on-apac-r2) · [Per-round measurements](docs/benchmarks/commerce-2026-11-28.csv)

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

Keep the local writer directory on a persistent volume. It defaults to `./replica` and can be set with `--cluster-local-dir`, including on a single-node S3 server. Use `--commit-durability bucket` or `LIMEBASE_COMMIT_DURABILITY=bucket` to wait for object storage on every write.

The writer uploads in revision order. The database status route, `GET /cluster/v1/status`, reports `bucket_synced_revision` on the local-acknowledgment leader. Authenticate with the replication token for a cluster or the client token for a single-node server. Up to 1,024 revisions can be pending before new writes receive a retryable busy error. A clean shutdown attempts to sync pending commits across the served databases before leaving. A replacement with an empty disk can recover through the last revision confirmed in the bucket. Unuploaded writes can also be lost during failover if another machine takes over before the original journal is replayed.

Limebase stores encrypted patches of up to 64 KiB inside the commit object. Concurrent transactions can share one conditional bucket PUT, each with its own durable receipt. Larger changes upload a separate payload before publication. [Storage format](docs/storage-format.md#commit-records)

### Choose durability by connection URL

Use the same SQL client and bearer token for both URLs. For example, an orders service can keep two connections to the same bucket-backed database.

| Base URL                     | Reads                   | Successful commit                                                                |
| ---------------------------- | ----------------------- | -------------------------------------------------------------------------------- |
| `/databases/orders/`         | Current leader snapshot | Flushed to the writer’s disk by default. Upload runs in the background.          |
| `/databases/orders/durable/` | Current leader snapshot | Confirmed in the configured bucket, including earlier revisions in that history. |

Send a payment transaction through the durable URL from `BEGIN` through `COMMIT`. Each SQL request uses the usual `v1/pipeline` or `v1/cursor` endpoint. The committing request itself waits for backup. This example assumes that each payment ID is unique.

```sh
limebase query --url https://db.example.com/databases/orders/durable/ \
  "INSERT INTO payments(id, amount_cents) VALUES ('payment-1042', 2500)"
```

A new read through either URL sees the leader’s committed state, which can include writes still waiting for upload. Only a committing request on the durable URL waits for upload. An open transaction keeps its snapshot. Continue its baton on the same connection URL. With a direct standalone store, commits wait for that store. A disk-only deployment persists to its local disk.

The server waits up to 30 seconds for bucket confirmation after a local commit. If confirmation is unavailable, it returns HTTP 503 with the local commit ID and revision in the response headers. The CLI prints both. Look up the application’s transaction ID before retrying. Clients using the ordinary cluster URL can also request the same commit guarantee with `x-limebase-durability: bucket` on the committing request. Embedded Rust callers can still explicitly sync using `push()`, `push_through(receipt)` and `pull()`.

## Serve a cluster

Give every member the same bucket, prefix, encryption key, client token, and separate `LIMEBASE_REPLICATION_TOKEN` for peer traffic. Each member needs its own replica directory and a URL that peers can reach directly. For example, run this on the first member behind an HTTPS proxy, then start the others with their own advertised URLs.

```sh
limebase --listen 0.0.0.0:8080 --s3 \
  --node-url https://node-a.example.com --cluster-local-dir ./replica \
  --preferred-leader https://node-a.example.com --preferred-leader https://node-b.example.com \
  --prefix tenants --database main --database reports
```

The example stores the databases under `tenants/main/` and `tenants/reports/`. They share one elected leader and client token, and each has its own SQL tables and commit revisions. Declare the same names on every member. An unnamed database uses the storage prefix itself. The same `--prefix` and `--database` flags work on a standalone server.

The optional `--preferred-leader` flags favor node A, then node B, during elections. Supply the same order on every member, using each node’s advertised URL including its mount path. If both nodes are offline, other members can take over using the usual bucket-latency ranking. A returning preferred node rejoins as a follower while the current leader is healthy. Preferences are best effort during partitions and preserve the lease and voting rules. Embedded services can set `ClusterConfig::preferred_leaders` to the same ordered URLs.

| Cluster URL on the load balancer                              | Behavior                                                                             |
| ------------------------------------------------------------- | ------------------------------------------------------------------------------------ |
| `/databases/main/`                                            | Routes reads and writes to the elected leader.                                       |
| `/databases/main/durable/`                                    | Routes to the leader and confirms commits in the bucket.                             |
| `/databases/main/replica/`                                    | Reads on the receiving member. Its snapshot can lag.                                 |
| `/ready`                                                      | Returns 204 when the member can serve at least one declared database, otherwise 503. |
| `/databases/main/ready/leader`, `/databases/main/ready/local` | Check the path to the writer or the local replica for this database.                 |

Append `v1/pipeline` or `v1/cursor` to the database URL. For an unnamed database, use `/`, `/durable/`, or `/replica/` as the base path. If the advertised URL includes a mount such as `/storage`, include it in the client and health-check paths and preserve it at the reverse proxy.

![How requests reach the leader, the local replica, or a snapshot in storage.](docs/cluster-routing.svg)

### Transactions and replica reads

The SQL service uses row-level MVCC for autocommit `INSERT`, `UPDATE`, and `DELETE`. Use `BEGIN CONCURRENT` to let multi-statement transactions update independent rows at the same time. On `SQLITE_BUSY`, retry the whole transaction. Use `BEGIN IMMEDIATE` to reserve the writer for schema changes. For an imported SQLite table that has only SQLite’s AUTOINCREMENT sequence, standalone inserts use the exclusive writer automatically. Use `BEGIN IMMEDIATE` for explicit transactions that insert into that table.

A successful HTTP commit returns `x-limebase-commit-revision`. Send it as `x-limebase-min-revision` on a replica read to request a snapshot at or beyond that position. Replicas stream bucket-confirmed commits while older checkpoint pages continue downloading. With local acknowledgment, a replica can temporarily return 503 until upload catches up. Use bucket durability when a read-your-writes guarantee must survive failover. A later leader can reuse the numeric position of a lost local-only write. A member can open the committed snapshot from the bucket when its local copy is behind. It returns 503 if the requested snapshot is unavailable. An open transaction stays on its original node and snapshot. Send its baton through the same connection URL. Requesting a newer revision inside that transaction returns 409.

### Retry an order after a lost response

Generate a unique request ID before checkout and keep it for every retry. For an order that must survive failover, request bucket durability on the commit that records it. Store the ID and the original order inputs together.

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
