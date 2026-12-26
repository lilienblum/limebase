![Limebase. Turso, backed by your object storage.](docs/brand/readme-header.webp)

# Limebase

Limebase is a self-hosted SQL database built on top of [Turso](https://github.com/tursodatabase/turso). Run one server, configure a fixed primary with asynchronous readers, or use [three Raft voters](docs/ha.md) for automatic failover. SQL supports streaming backups and point-in-time recovery. KV stores use full backups.

**Start v1 with a fresh writer directory.** You can reuse a v0 bucket and its `--storage-prefix` if the `limebase/v1/` subdirectory is unused. Use a fresh location for filesystem archives. Existing primary disks and backup chains cannot be upgraded in place. To keep SQL data, use the old binary for export and v1 for import. See [starting v1](docs/storage-format.md#starting-v1).

**Choosing a deployment.** The quickstart uses a fixed primary. Add `--pitr` with a fresh disk and archive for a one-voter SQL timeline. For HA use three `--voter` origins with a shared archive. [Setup, recovery and operating limits](docs/ha.md)

## Goals

- **Automatic backups.** Limebase saves writes to disk. With an archive configured, SQL streams committed changes and KV takes full backups of changed stores hourly by default.
- **Fast reads and writes.** Turso's row-level MVCC lets transactions update different rows at the same time. [Performance](#performance)
- **Reads close to users.** Replicas keep serving their local copy even if the primary goes down.
- **Many databases on one server.** Give each customer or project its own named database on demand.
- **Easy to integrate.** Import a Turso database, connect with Turso or libSQL clients, or embed Limebase in Rust. [Rust embedding](#embed-limebase-in-rust)

## Quickstart

Build v1 from this checkout and use the same build on every host, including recovery machines.

The CLI puts S3 archives under `limebase/v1/sql/<name>/` and `limebase/v1/kv/<name>/`. With `--storage-prefix prod`, the SQL database `main` uses `prod/limebase/v1/sql/main/`. Use the same parent prefix for backup and recovery. Limebase leaves older keys alone.

```sh
cargo build --locked --release -p limebase-server --bin limebase
export PATH="$PWD/target/release:$PATH"
limebase --version
```

`--listen` chooses the local bind address. On a replica, `--primary-url` gives the reachable address of its primary, such as a private DNS name or WireGuard IP.

```sh
export LIMEBASE_STORAGE_BUCKET=your-bucket-name
export LIMEBASE_STORAGE_REGION=us-east-1
export LIMEBASE_AUTH_TOKEN="$(openssl rand -base64 32)"
export LIMEBASE_ENCRYPTION_KEY="$(openssl rand -base64 32)"

# Optionally initialize a new bucket database from a Turso file
limebase import ./existing.db --database main --bucket --dir /mnt/limebase

# Export the confirmed revision to an unencrypted file. Keep it private.
limebase dump ./snapshot.db --database main --bucket
tursodb ./snapshot.db "SELECT name FROM sqlite_schema"

# Replace the main database on a stopped standalone development node
limebase import ./snapshot.db --database main --dir ./dev

# Primary server
limebase --listen :8080 --bucket --dir /mnt/limebase

# Replica host. Reuse the primary's bucket settings, auth token and encryption key.
limebase --listen :8080 --bucket --dir /mnt/limebase \
  --primary-url http://db.internal:8080
```

Connect your app to Limebase the same way you'd connect it to Turso Cloud.

```ts
import { connect } from "@tursodatabase/serverless";

const url = `${process.env.LIMEBASE_URL}/sql/main`;
const authToken = process.env.LIMEBASE_AUTH_TOKEN;

const db = connect({ url, authToken });
const dbReplica = connect({ url: `${url}-replica`, authToken });
```

Set `LIMEBASE_URL` to a server URL without a trailing slash, such as `http://db.internal:8080`. Every database has a name. Use `/sql/<name>/` for primary access and `/sql/<name>-replica/` for read-only queries that can lag. Database names cannot end in `-replica`. Point `LIMEBASE_URL` at a replica host to read from its local copy; a replica forwards requests to `/sql/<name>/` to the configured primary.

Install `unstorage` and use its HTTP driver to write a session with a 60-second TTL. Use `/kv/sessions-replica/` for read-only access on a replica. [KV API](docs/kv.md)

```ts
import { createStorage } from "unstorage";
import httpDriver from "unstorage/drivers/http";

const base = `${process.env.LIMEBASE_URL}/kv/sessions`;
const headers = { authorization: `Bearer ${process.env.LIMEBASE_AUTH_TOKEN}` };

const kvSessions = createStorage({
  driver: httpDriver({ base, headers }),
});
// Read-only; values may lag behind the primary.
const kvSessionsReplica = createStorage({
  driver: httpDriver({ base: `${base}-replica`, headers }),
});
await kvSessions.setItem("session:42", { user: "alice" }, { ttl: 60 });
console.log(await kvSessions.getItem("session:42"));
```

## What happens when a server goes down?

**Raft mode** acknowledges writes after a durable majority. If one node fails, the other two can elect a leader and continue. Clients must reach a surviving voter. A minority can serve stale local reads. Optional [voter guards](docs/ha.md#automatic-repair-after-one-voter-loses-its-disk) allow one lost data disk to rebuild from the surviving pair after restart.

Off-host backups run asynchronously. With one voter (`--pitr`) or three voters, SQL saves a compressed recovery point for each active interval between full backups. Background compaction bundles up to 64 confirmations while preserving the original recovery points. Recovery rounds down to the last confirmed point at or before the target. See [Raft and point-in-time recovery](docs/ha.md).

**Fixed-primary mode** uses one operator-selected writer per database. A successful write to `/sql/<name>/` has reached its persistent disk. Replication and backup run asynchronously. The table describes this mode.

| Scenario                             | Writes                                                                                                 | Reads at `/sql/<name>-replica/`                                                                                                    |
| ------------------------------------ | ------------------------------------------------------------------------------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------- |
| Primary process stops, disk survives | Pause until the primary reopens the same disk. Its acknowledged writes survive.                        | A healthy replica serves its verified local position.                                                                              |
| Replica stops                        | Continue after the primary flushes locally. A returning replica fetches missing history.               | Other healthy nodes, including the primary, serve reads.                                                                           |
| Bucket goes offline                  | An activated primary keeps writing. A connected replica can still fetch new commits directly.          | An installed replica serves locally. A new replica can seed from the reachable primary.                                            |
| Primary disk is lost                 | Fence the old primary, then explicitly restore a replacement. Writes resume at the recovered position. | A surviving replica can serve its installed position. While the bucket is also offline, its stopped disk can seed the replacement. |

Writes newer than both the surviving replica and the last confirmed backup can be lost with the primary disk. A replica that receives a request at `/sql/<name>/` forwards it to the database's configured primary. [Recovery procedure](#recover-the-writer)

## Performance

These measurements cover the fixed-primary path. Raft adds quorum round trips and checkpoint transfers.

These historical results predate the v1 format. Measure your workload and storage before sizing a deployment.

The benchmark used eight concurrent clients connected to the Limebase release server over loopback HTTP, with a live replica and a background filesystem backup. Read and write tests ran separately.

**Hot reads.** Each query fetched one customer's 16 latest orders. Read p95 includes receiving and checking all 16 rows.

| Database       | Read client and method                              | Hot read rows/s | Read p95 |
| -------------- | --------------------------------------------------- | --------------: | -------: |
| Limebase       | `@libsql/client` · `execute()`                      |         392,363 |  0.44 ms |
| Limebase       | `@tursodatabase/serverless` · `all()`               |         282,092 |  0.88 ms |
| Limebase       | `@tursodatabase/serverless` · `batch()`, one SELECT |         450,118 |  0.39 ms |
| Embedded Turso | Rust · prepared query                               |       1,274,609 |  0.12 ms |
| libSQL         | `@libsql/client` · `execute()`                      |          74,733 |  2.39 ms |
| PostgreSQL     | Bun SQL · native protocol                           |         858,728 |  0.21 ms |

The SDK's HTTP path accounts for part of the read gap. Turso's `all()` streams rows through `/v3/cursor`. Its `batch()` returns the same 16 rows in one buffered `/v3/pipeline` response. Both use one HTTP request per customer. The cursor request also includes a check of the transaction state. Embedded Turso runs in-process with prepared statements.

Limebase reuses up to eight idle read connections per primary for 60 seconds. Each reader can reuse compiled programs for repeated SELECTs of at most 4 KiB. Use bound parameters to reuse the same SQL text across requests. Each standalone read binds its own arguments and pins a fresh snapshot at the acknowledged commit boundary.

**Writes.** Each transaction inserted 16 distinct indexed orders. Write p95 includes the wait for commit acknowledgment.

| Database       | Write client     | Committed rows/s | Write p95 |
| -------------- | ---------------- | ---------------: | --------: |
| Limebase       | `@libsql/client` |           18,267 |  12.75 ms |
| Embedded Turso | Rust             |           14,094 |  13.15 ms |
| libSQL         | `@libsql/client` |            8,277 |  18.40 ms |
| PostgreSQL     | Bun SQL          |            7,303 |  26.81 ms |

Using the same libSQL client, Limebase served 5.3× as many hot read rows/s as libSQL. Limebase committed 30% more rows/s than embedded Turso on the write workload.

<details>
<summary>Benchmark setup and raw trials</summary>

Each figure is the median of three trials on one Apple M1 Pro with 16 GiB of RAM. Each trial started with 16,384 orders across 1,024 customers. The read test warmed up with 2,048 queries, then timed 65,536 primary queries rotating through all customers. The client checked every returned row and its order. Embedded Turso reused one prepared query per connection.

The write test warmed up with 512 transactions, then timed 4,096 transactions. Each transaction contained two eight-row inserts. Latency includes the wait for commit acknowledgment. Every write trial verified all 90,112 orders, including on each server's replica.

The HTTP client versions were `@libsql/client` 0.18.0 and `@tursodatabase/serverless` 1.4.1. Both stock Turso SDK read methods ran against the same seeded Limebase primary, using eight connections and alternating which method ran first. The libSQL server was sqld 0.24.32. PostgreSQL 18.7 used its native protocol over loopback TCP. All three servers acknowledged writes after a local flush and replicated asynchronously. Embedded Turso used eight persistent Rust connections to the Turso 0.8.4 fork used by Limebase at the time of the benchmark, with native MVCC group commit enabled. Limebase groups ready transactions before flushing the engine log.

Limebase and embedded Turso used database encryption and full device flushes. PostgreSQL used `synchronous_commit=on` and `wal_sync_method=fsync_writethrough`. libSQL used strong WAL durability with `synchronous=FULL` and the server's default `fullfsync=0`. The libSQL and PostgreSQL databases were unencrypted at the engine level.

After the final Limebase write acknowledgment, the replica exposed the verified commit in 223–264 ms and the filesystem backup confirmed it in 2.75–2.82 s.

```sh
bun e2e/bench/write-paths.ts --cluster  # also builds the release binaries used for reads
bun e2e/bench/server-write-controls.ts /path/to/sqld /path/to/postgres/bin
bun e2e/bench/reads.ts /path/to/sqld /path/to/postgres/bin
```

Rerun all three Limebase read benchmarks with `bun e2e/bench/reads.ts --limebase`. [Cursor profile](docs/benchmarks/cursor-reads.md) · [Hot-read trials](docs/benchmarks/hot-reads.csv) · [Turso SDK read trials](docs/benchmarks/limebase-turso-sdk-reads.csv) · [Limebase and Turso writes](docs/benchmarks/native-cluster-write-paths.csv) · [libSQL and PostgreSQL writes](docs/benchmarks/server-write-controls.csv)

</details>

## Recover the writer

Fence the old primary first. If its disk survived, attach it to the replacement and restart with the same key and storage settings. If the disk is lost, restore to a fresh directory using the original bucket and encryption key.

```sh
limebase recover --database main --dir /mnt/new-writer
```

For a filesystem archive, pass its original `--archive-dir` to `recover`. Use the original `--storage-prefix` and `--database` if they were set. Add `--from-replica-dir` if a stopped replica may have newer commits. When the bucket is unavailable, add `--offline` to explicitly recover only what the replica installed. Once the replacement is ready, repoint the primary DNS name or update each replica's `--primary-url`. [Storage format](docs/storage-format.md#commits-and-recovery)

## Embed Limebase in Rust

Open an encrypted Turso database with `Database::open(directory, key).await?`. Its Rust SQL methods and HTTP service share the primary's commit path. A configured cluster streams the same durable log to replicas and object storage. [Storage and backup](docs/storage-format.md#native-turso-commit-stream)

To use this checkout, point your project at the checkout. Cargo resolves the pinned Turso fork from crates.io. Replace `../limebase` with the path to the checkout.

```toml
[dependencies]
limebase = { path = "../limebase/limebase", features = ["http"] }
```

```rust
use limebase::{DatabaseConfig, Limebase, LimebaseConfig};

let mut config = LimebaseConfig::new().with_client_token(client_token);
config.set_databases([DatabaseConfig::primary("main", database)])?;
let service = Limebase::open(config).await?;
let app: axum::Router = axum::Router::new().nest("/db", service.router());
```

### Prepared statement cache

A primary reader remembers fingerprints of up to 128 recent candidates. The second successful prepare on that connection admits the program if it fits. A hit requires the exact SQL text and compatible connection settings. Each connection evicts its least recently used programs to stay within 64 entries and an estimated 512 KiB, including `BEGIN`, the snapshot query and `ROLLBACK`. Idle connections release their programs after 60 seconds.

The server shares a 64 MiB budget across databases. Set `--statement-cache-bytes` or `LIMEBASE_STATEMENT_CACHE_BYTES` to change it. Zero disables retention. When the budget is full, a reader can replace its own entries or execute without caching. The estimate includes SQL text, program arrays and an allowance for nested allocations. Active queries, allocator overhead and other database memory can raise process memory above this setting.

Send `GET /v1/statement-cache` to the server with the service bearer token for process-wide `max_bytes`, `retained_bytes`, `hits`, `misses`, `evictions` and `compile_nanos` (cumulative time preparing successful misses). These counters include internal statements. The response contains no SQL, arguments or rows.

Run `bun e2e/bench/statement-cache.ts target/release/limebase` to measure rotating and mixed queries against a release build. Supply a second binary path to compare builds on the same workloads.

### SQL limits and streaming

**Upgrading from 0.3.x.** The SQL service and embedded `sql::Session` now default to a 30-second statement timeout and 64 MiB each for a value, a raw row and a buffered result. Configure `sql::QueryLimits` with `Database::with_query_limits`, `DatabaseConfig::with_query_limits` or a service-wide `LimebaseConfig::with_query_limits` override. These settings leave KV and low-level transactions unchanged.

Before upgrading, check the largest values, rows and encoded responses your clients use. For example, to return a 100 MiB blob, allow room for the raw value, the row and the larger base64 response. The server accepts these overrides for both named and on-demand SQL databases. Flags take precedence over environment variables.

| Server flag           | Environment variable         | Default    |
| --------------------- | ---------------------------- | ---------- |
| `--max-value-bytes`   | `LIMEBASE_MAX_VALUE_BYTES`   | 67108864   |
| `--max-row-bytes`     | `LIMEBASE_MAX_ROW_BYTES`     | 67108864   |
| `--max-result-bytes`  | `LIMEBASE_MAX_RESULT_BYTES`  | 67108864   |
| `--statement-timeout` | `LIMEBASE_STATEMENT_TIMEOUT` | 30 seconds |

The timeout takes whole seconds. Zero disables the deadline. Live cursors and streaming sinks pause the deadline during row delivery. All fetches share the remaining time. Hosts should set a separate idle timeout for slow clients.

`Session::execute` collects rows. `Session::execute_to` awaits a `sql::ResultRows` consumer for each row. A streaming consumer can read a report larger than the buffer limit while keeping each row within the limit. [Run the example](limebase/examples/limited_sql.rs) with `cargo run --locked -p limebase --example limited_sql`. See [SQL execution limits](docs/storage-format.md#sql-execution-limits) for error codes, timing and memory accounting.

For explicit mounts, `DatabaseConfig::with_client_token` sets the only bearer token accepted on that database's primary and replica SQL routes. Mounts without an override use the service token. Supply a distinct token on every mount to isolate clients. On-demand catalogs share a service token.

## FAQ

**Does a write wait for the bucket?**
No. The primary acknowledges a write after the local device flush, so normal SQL latency does not include object storage. A background worker publishes signed confirmations after uploading the SQL log or a full KV checkpoint. During a bucket outage the primary keeps writing and the worker retries. Writes newer than the last confirmed backup and any surviving replica can be lost if the primary disk also fails. Run `limebase backup` (or `Cluster::backup()` in Rust) to wait for a confirmation covering the current committed position; it times out after 120 seconds, and the archive keeps running.

**How do I bound backup history for busy SQL and KV databases?**

On a primary with a bucket or filesystem archive, use `--full-backup-interval 21600 --prune-backups` for a six-hour schedule. Each database starts its timer on an application write. An idle store skips uploads. A KV restore from the bucket can lose changes since the last completed checkpoint. [KV backup policy](docs/kv.md#backups) The server keeps two verified generations and prunes older receipts automatically. In fixed-primary mode, log rotations can shorten the time window. In voter mode, only independent full images advance the retention floor. See [retention and engine requirements](docs/storage-format.md#optional-backup-retention).

**How do replicas receive new commits?**
By default the CLI multiplexes bidirectional gRPC streams over HTTP/2 to the primary. Use `--peer-http1` on replicas behind an HTTP/1 proxy. The primary sends new log entries as it commits, and the replica verifies, flushes and applies them locally. A replica that disconnects reconnects from its last installed position; when the primary is unreachable it can follow confirmed backups instead. When a replica has fallen behind retained receipts, new read-only requests go to the primary while the replica rebuilds from backup. Reads on `-replica` endpoints may lag, so use `/sql/<name>/` when you need read-your-writes.

**How do I create a database? Can I run many?**
The first SQL request to `/sql/<name>/` mounts that database on demand. Pass `--database <name>` to serve an explicit allowlist instead. Each database has its own primary state, replicas and archive prefix. The CLI shares one client token across databases. An embedded service can set a token per mount.

**How do I check whether backups are caught up?**
`limebase status` prints the current writer, the last revision confirmed by the archive, each member's applied revision, and the oldest observed unarchived work. When the confirmed revision matches the writer's committed revision, the archive has caught up. Use `--json` for scripts or monitoring.

**Can I use my existing Turso or libSQL client?**
Yes. Limebase serves Turso's HTTP API, so `@tursodatabase/serverless`, `@libsql/client`, and ORMs built on those drivers connect unchanged. Point the client at `/sql/<name>/`; no Turso account or cloud project is involved.

**Do I need S3?**
No. Any S3-compatible bucket works, and `--archive-dir` gives a replicated deployment a filesystem archive instead. Without either, the default server runs standalone. Raft can replicate between voters without an archive, but PITR then stays disabled. A replica needs the primary's URL, auth token and encryption key, and can keep following the primary during a bucket outage.

**Is my data encrypted?**
Limebase encrypts Turso database and log payloads with `LIMEBASE_ENCRYPTION_KEY`. Protect voter volumes as journal metadata, including database names and timestamps, remains visible. Keep the same key on every primary and replica and store a safe copy for recovery. **Files created by `limebase dump` are unencrypted.**

**How do I import or export a database?**
`limebase dump ./snapshot.db` writes a committed snapshot to a new, unencrypted Turso file. `limebase import ./snapshot.db --dir ./dev` replaces the selected standalone database, including its schema and rows. Stop the local server first. For an encrypted source, set `LIMEBASE_SOURCE_KEY` to the source's Base64 key. A database directory defaults to the destination key. [Database transfers](docs/storage-format.md#database-transfers)

**When should I use Raft?**
Use [three voters](docs/ha.md) when continued writes after one node fails justify the extra network and disk work. Each voter stores all databases. The fixed-primary service offers lower write latency and supports additional read replicas. A one-voter `--pitr` deployment provides timestamped SQL backups on a single host.

## License

MIT. See [LICENSE](LICENSE).
