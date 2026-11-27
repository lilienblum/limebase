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

Client-observed HTTP latency on November 28, 2026, with two release-mode Limebase nodes and a local RustFS 1.0.7 container on an Apple M1 Pro with 16 GiB RAM. Each round started with 2,048 users and 16,384 orders.

| Operation                                                        |  Median |     p95 |
| ---------------------------------------------------------------- | ------: | ------: |
| Get a user profile by ID                                         |  3.0 ms |  4.6 ms |
| Get a user and their five most recent orders in one indexed join |  3.4 ms |  5.0 ms |
| Update a user's display name                                     | 10.8 ms | 25.6 ms |
| Place an order                                                   | 10.9 ms | 19.2 ms |

One client sent requests directly to the leader. Each row summarizes 300 requests after warm-up across three rounds. Write latency includes publishing the commit to the bucket.

With eight clients sending writes through the follower, the cluster reached **119 durable updates/s** on independent rows at **82 ms p95**, including retries. Updating one shared row reached **117 updates/s** at **85 ms p95**. Each workload ran for ten seconds per round.

In a five-minute run, eight writers placed **28,041 individually committed orders** while two clients read from the follower. Write latency was **137 ms p95** and **180 ms p99**. An empty-disk replacement recovered every order after both nodes were killed. A separate one-minute run placing eight orders per transaction reached **512 orders/s** across **64 durable commits/s**. To reproduce locally, run `mise run bench s3` and `mise run bench sustained` with Docker running. [Benchmark method and SQL](docs/rustfs-testing.md#run-a-benchmark)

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

Limebase stores small encrypted updates directly in the numbered commit object. A patch of up to 16 KiB takes one publication PUT. Larger changes use a separate payload object. [Storage format](docs/storage-format.md#commit-records)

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
