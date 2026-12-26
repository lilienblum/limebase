![Limebase. Turso, backed by your object storage.](docs/brand/readme-header.webp)

# Limebase

Limebase is a self-hosted SQL and KV server built on [Turso](https://github.com/tursodatabase/turso). A cluster has **one or three voters, one elected leader and any number of non-voting read replicas**. [Set up voters and readers](docs/ha.md).

**Use fresh v1 disks.** The CLI keeps S3 backups under `limebase/v1/` inside your optional parent prefix. An older bucket is safe to reuse if that subtree is empty. Use a fresh filesystem archive. There is no in-place migration.

Use three voters for automatic failover. One voter can serve local readers and make backups but cannot fail over. A plain `limebase --dir ./dev` starts a standalone development database.

## Goals

- **Automatic backups.** Limebase saves writes to disk. With an archive configured, SQL streams committed changes and KV takes full backups of changed stores hourly by default.
- **Fast reads and writes.** Turso's row-level MVCC lets transactions update different rows at the same time. [Performance](#performance)
- **Reads close to users.** Replicas keep serving their local copy even if the leader goes down.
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

Use a private network or encrypted tunnel. Set the same client token and encryption key on every node. Save the key separately for recovery.

```sh
export LIMEBASE_STORAGE_BUCKET=your-bucket-name
export LIMEBASE_STORAGE_REGION=us-east-1
export LIMEBASE_AUTH_TOKEN="$(openssl rand -base64 32)"
export LIMEBASE_ENCRYPTION_KEY="$(openssl rand -base64 32)"

# Start one voter with SQL interval recovery and full KV backups
limebase --listen :8080 --bucket --dir /mnt/limebase
```

For static S3 credentials, set `LIMEBASE_STORAGE_ACCESS_KEY_ID` and `LIMEBASE_STORAGE_SECRET_ACCESS_KEY` on voters. Temporary credentials also take `LIMEBASE_STORAGE_SESSION_TOKEN`. For a custom provider set `LIMEBASE_STORAGE_ENDPOINT`. Store the encryption key separately from your backups. Journal metadata such as database names and commit positions is visible on disk.

To add read replicas, start with explicit voter addresses and a fresh cluster UUID. Follow the [reader setup](docs/ha.md#non-voting-read-replicas). Clients can connect to any reachable node.

```sh
# Export the confirmed revision to an unencrypted file. Keep it private.
limebase dump ./snapshot.db --database main --bucket
tursodb ./snapshot.db "SELECT name FROM sqlite_schema"

# Replace the main database on a stopped standalone development node
limebase import ./snapshot.db --database main --dir ./dev
```

Connect your app to Limebase the same way you'd connect it to Turso Cloud.

```ts
import { connect } from "@tursodatabase/serverless";

const url = `${process.env.LIMEBASE_URL}/sql/main`;
const authToken = process.env.LIMEBASE_AUTH_TOKEN;

const db = connect({ url, authToken });
const dbReplica = connect({ url: `${url}-replica`, authToken });
```

Set `LIMEBASE_URL` to a server URL without a trailing slash. Use `/sql/<name>/` for writes and strongly consistent reads. Use `/sql/<name>-replica/` for read-only queries that can tolerate lag.

Install `unstorage` and use its HTTP driver to write a session with a 60-second TTL. Use `/kv/sessions-replica/` for read-only access on a replica. [KV API](docs/kv.md)

```ts
import { createStorage } from "unstorage";
import httpDriver from "unstorage/drivers/http";

const base = `${process.env.LIMEBASE_URL}/kv/sessions`;
const headers = { authorization: `Bearer ${process.env.LIMEBASE_AUTH_TOKEN}` };

const kvSessions = createStorage({
  driver: httpDriver({ base, headers }),
});
// Read-only; values may lag behind the leader.
const kvSessionsReplica = createStorage({
  driver: httpDriver({ base: `${base}-replica`, headers }),
});
await kvSessions.setItem("session:42", { user: "alice" }, { ttl: 60 });
console.log(await kvSessions.getItem("session:42"));
```

## What happens when a server goes down?

**Three voters** acknowledge a write after two have stored it durably. Either surviving pair can elect a leader. Clients must reach a surviving endpoint. [Voter guards](docs/ha.md#automatic-repair-after-one-voter-loses-its-disk) let a lost voter disk rebuild from the surviving pair.

A read replica keeps its last verified data through a disconnection. It cannot take leadership or satisfy quorum. If it falls behind log cleanup, it installs a fresh committed image from the leader.

## Backups and recovery

With a bucket or filesystem archive, the leader publishes SQL recovery points asynchronously. Each interval combines repeated changes to the same pages. KV publishes full backups only. Changed SQL databases default to a daily full backup, KV to hourly. Idle databases skip scheduled backups.

A confirmed backup can lag acknowledged writes. Monitor the leader and use a fresh directory to restore.

```sh
limebase status --url http://127.0.0.1:8080 --database main --json
limebase backup --url http://127.0.0.1:8080 --database main
limebase recover --database main --dir ./restored
limebase --dir ./restored --listen :8181
```

Use `recover --at` to select a retained SQL point. The result is an independent standalone copy. Keep it separate from voter disks and the original backup chain. See [recovery and retention](docs/ha.md#recover-a-sql-point).

## Performance

Adding readers leaves quorum size unchanged. Each reader costs leader bandwidth and disk reads, especially during bootstrap. A single voting group covers all databases. See [performance tests and operating limits](docs/ha.md#operating-limits).

## Embed Limebase in Rust

Use `Database::open(directory, key).await?` for a standalone encrypted database. For a cluster, enable the `ha` feature and call `limebase::ha::Config::router()` for a voter or `limebase::ha::ReplicaConfig::router()` for a read replica in a Tokio runtime.

To [reload voter addresses, leader preference and replica discovery](docs/ha.md#live-routing-in-embedded-rust) without restarting the app, keep a `ha::Topology` handle and use `router_with_topology`.

To [promote and demote machines or switch between one and three voters](docs/ha.md#changing-votes-in-embedded-rust), provision the eligible machines with `router_with_membership`. Call `membership.reload(revision, &voter_ids).await?` on the elected leader.

To use this checkout, point your project at the checkout. Cargo resolves the pinned Turso fork from crates.io. Replace `../limebase` with the path to the checkout.

```toml
[dependencies]
limebase = { path = "../limebase/limebase", features = ["http"] }
```

```rust
use limebase::{DatabaseConfig, Limebase, LimebaseConfig};

let mut config = LimebaseConfig::new().with_client_token(client_token);
config.set_databases([DatabaseConfig::new("main", database)])?;
let service = Limebase::open(config).await?;
let app: axum::Router = axum::Router::new().nest("/db", service.router());
```

### Prepared statement cache

A leader reader remembers fingerprints of up to 128 recent candidates. The second successful prepare on that connection admits the program if it fits. A hit requires the exact SQL text and compatible connection settings. Each connection evicts its least recently used programs to stay within 64 entries and an estimated 512 KiB, including `BEGIN`, the snapshot query and `ROLLBACK`. Idle connections release their programs after 60 seconds.

The server shares a 64 MiB budget across databases. Set `--statement-cache-bytes` or `LIMEBASE_STATEMENT_CACHE_BYTES` to change it. Zero disables retention. When the budget is full, a reader can replace its own entries or execute without caching. The estimate includes SQL text, program arrays and an allowance for nested allocations. Active queries, allocator overhead and other database memory can raise process memory above this setting.

Send `GET /v1/statement-cache` to the server with the service bearer token for process-wide `max_bytes`, `retained_bytes`, `hits`, `misses`, `evictions` and `compile_nanos` (cumulative time preparing successful misses). These counters include internal statements. The response contains no SQL, arguments or rows.

Run `bun e2e/bench/statement-cache.ts target/release/limebase` to measure rotating and mixed queries against a release build. Supply a second binary path to compare builds on the same workloads.

### SQL limits and streaming

The SQL service and embedded `sql::Session` now default to a 30-second statement timeout and 64 MiB each for a value, a raw row and a buffered result. Configure `sql::QueryLimits` with `Database::with_query_limits`, `DatabaseConfig::with_query_limits` or a service-wide `LimebaseConfig::with_query_limits` override. These settings leave KV and low-level transactions unchanged.

Before upgrading, check the largest values, rows and encoded responses your clients use. For example, to return a 100 MiB blob, allow room for the raw value, the row and the larger base64 response. The server accepts these overrides for both named and on-demand SQL databases. Flags take precedence over environment variables.

| Server flag           | Environment variable         | Default    |
| --------------------- | ---------------------------- | ---------- |
| `--max-value-bytes`   | `LIMEBASE_MAX_VALUE_BYTES`   | 67108864   |
| `--max-row-bytes`     | `LIMEBASE_MAX_ROW_BYTES`     | 67108864   |
| `--max-result-bytes`  | `LIMEBASE_MAX_RESULT_BYTES`  | 67108864   |
| `--statement-timeout` | `LIMEBASE_STATEMENT_TIMEOUT` | 30 seconds |

The timeout takes whole seconds. Zero disables the deadline. Live cursors and streaming sinks pause the deadline during row delivery. All fetches share the remaining time. Hosts should set a separate idle timeout for slow clients.

`Session::execute` collects rows. `Session::execute_to` awaits a `sql::ResultRows` consumer for each row. A streaming consumer can read a report larger than the buffer limit while keeping each row within the limit. [Run the example](limebase/examples/limited_sql.rs) with `cargo run --locked -p limebase --example limited_sql`. See [SQL execution limits](docs/storage-format.md#sql-execution-limits) for error codes, timing and memory accounting.

For standalone mounts, `DatabaseConfig::with_client_token` sets the only bearer token accepted for the named database. Mounts without an override use the service token.

## Common questions

**Does a write wait for the bucket?**

The leader acknowledges a durable quorum commit. Backups run asynchronously. Opening a new store checks archive ownership. An unavailable archive delays cleanup and can eventually exhaust local disk.

**How do I limit backup storage?**

Use `--full-backup-interval 21600 --prune-backups` on every voter for a six-hour schedule and two verified full generations plus their dependent changes. Without pruning, history continues to grow.

**How do I create a database?**

The first request opens a name on demand. Use repeated `--database <name>` options on all nodes for an explicit allowlist. Every voter and read replica stores the whole group.

## License

MIT. See [LICENSE](LICENSE).
