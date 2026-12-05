![Limebase. Turso, backed by your object storage.](docs/brand/readme-header.webp)

# Limebase

Limebase is a self-hosted SQL database built on top of [Turso](https://github.com/tursodatabase/turso). Each database has a single primary that commits writes to a persistent volume. Read replicas follow the primary, while Limebase continuously backs up committed history to your S3-compatible bucket.

## Goals

- **Automatic backups.** Limebase saves writes to disk and automatically streams committed changes to your bucket.
- **Fast reads and writes.** Turso's row-level MVCC lets transactions update different rows at the same time. [Performance](#performance)
- **Reads close to users.** Replicas keep serving their local copy even if the primary goes down.
- **Many databases on one server.** Give each customer or project its own named database on demand.
- **Easy to integrate.** Import an existing SQLite database, connect with Turso or libSQL clients, or embed Limebase in Rust. [Rust embedding](#embed-limebase-in-rust)

## Quickstart

Install Limebase on both hosts.

```sh
curl --proto '=https' --tlsv1.2 -fsSL https://github.com/lilienblum/limebase/releases/latest/download/install.sh | sh
```

The installer uses `~/.local/bin` for the current user and `/usr/local/bin` when run as root. You can also download an archive or use the signed Packslip manifest from [GitHub Releases](https://github.com/lilienblum/limebase/releases).

`--listen` chooses the local bind address. On a replica, `--primary-url` gives the reachable address of its primary, such as a private DNS name or WireGuard IP.

```sh
export LIMEBASE_STORAGE_BUCKET=your-bucket-name
export LIMEBASE_STORAGE_REGION=us-east-1
export LIMEBASE_AUTH_TOKEN="$(openssl rand -base64 32)"
export LIMEBASE_ENCRYPTION_KEY="$(openssl rand -base64 32)"

# Import an existing SQLite database
limebase import ./existing.sqlite --database main --bucket --dir /mnt/limebase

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

A successful write to `/sql/<name>/` has reached the primary's persistent disk. Replication and backup run asynchronously. Each database has one operator-selected primary.

| Scenario                             | Writes                                                                                                 | Reads at `/sql/<name>-replica/`                                                                                                    |
| ------------------------------------ | ------------------------------------------------------------------------------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------- |
| Primary process stops, disk survives | Pause until the primary reopens the same disk. Its acknowledged writes survive.                        | A healthy replica serves its verified local position.                                                                              |
| Replica stops                        | Continue after the primary flushes locally. A returning replica fetches missing history.               | Other healthy nodes, including the primary, serve reads.                                                                           |
| Bucket goes offline                  | An activated primary keeps writing. A connected replica can still fetch new commits directly.          | An installed replica serves locally. A new replica can seed from the reachable primary.                                            |
| Primary disk is lost                 | Fence the old primary, then explicitly restore a replacement. Writes resume at the recovered position. | A surviving replica can serve its installed position. While the bucket is also offline, its stopped disk can seed the replacement. |

Writes newer than both the surviving replica and the last confirmed backup can be lost with the primary disk. A replica that receives a request at `/sql/<name>/` forwards it to the database's configured primary. [Recovery procedure](#recover-the-writer)

## Performance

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

The SDK's HTTP path accounts for part of the read gap. Turso's `all()` streams rows through `/v3/cursor`. Its `batch()` returns the same 16 rows in one buffered `/v3/pipeline` response. Both use one HTTP request per customer. The cursor request also includes a check of the transaction state. Embedded Turso runs in-process with prepared statements. Limebase reuses up to eight idle read connections per primary for 60 seconds. Each standalone read pins a fresh snapshot at the acknowledged commit boundary.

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

The HTTP client versions were `@libsql/client` 0.18.0 and `@tursodatabase/serverless` 1.4.1. Both stock Turso SDK read methods ran against the same seeded Limebase primary, using eight connections and alternating which method ran first. The libSQL server was sqld 0.24.32. PostgreSQL 18.7 used its native protocol over loopback TCP. All three servers acknowledged writes after a local flush and replicated asynchronously. Embedded Turso used eight persistent Rust connections to the same Turso 0.8.4 fork as Limebase, with native MVCC group commit enabled. Limebase groups ready transactions before flushing the engine log.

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

Open an encrypted Turso database with `Database::open_native_local(directory, key).await?`. Its Rust SQL methods and HTTP service share the primary's commit path. A configured cluster streams the same durable log to replicas and object storage. [Storage and backup](docs/storage-format.md#native-turso-commit-stream)

```sh
cargo add limebase --features http
```

```rust
use limebase::{DatabaseConfig, Limebase, LimebaseConfig};

let mut config = LimebaseConfig::new().with_client_token(client_token);
config.set_databases([DatabaseConfig::primary("main", database)])?;
let service = Limebase::open(config).await?;
let app: axum::Router = axum::Router::new().nest("/db", service.router());
```

## Prepare a release

Install the release tool once with `cargo install --locked release-plz --version 0.5.0`. From a clean checkout, create a branch from the current `master` and generate the shared workspace version and changelog locally:

```sh
git fetch origin master --tags
git switch -c release/next origin/master
release-plz update
git status --short
```

Review the changes to `Cargo.toml`, `Cargo.lock`, and `CHANGELOG.md`. Commit the generated changes and open a PR against `master` with a title such as `chore: release v0.2.2`. Merge after the required checks pass.

To publish, dispatch **Release server** and **Publish Rust library** from `master` at the same release commit. Both workflows require matching package versions and successful CI on that commit. The server workflow signs the CI-built archives and creates the version tag used by the next `release-plz update`.

## License

MIT. See [LICENSE](LICENSE).
