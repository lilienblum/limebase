![Limebase. Turso, backed by your object storage.](docs/brand/readme-header.webp)

# Limebase

Limebase serves [Turso](https://turso.com) SQL databases and RocksDB key-value stores over authenticated HTTP. Each SQL database has a single primary that commits writes to a persistent volume. Read replicas follow the primary, while Limebase continuously backs up committed history to your S3-compatible bucket.

## Goals

- **Automatic backups.** SQL and disk KV commit locally, and memory KV commits in RAM. With backups enabled, each streams committed changes to your bucket.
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

With `--dir /mnt/limebase --bucket --storage-prefix prod`, SQL data lives at `/mnt/limebase/sql/main/data/` and its backups use the bucket prefix `prod/sql/main/`. A disk KV store named `sessions` lives at `/mnt/limebase/kv/disk/sessions/` and backs up under `prod/kv/disk/sessions/`. The same archive keys apply to a filesystem archive selected with `--archive-dir`.

Connect your app to Limebase the same way you’d connect it to Turso Cloud.

```ts
import { connect } from "@tursodatabase/serverless";

const db = connect({
  url: process.env.LIMEBASE_URL,
  authToken: process.env.LIMEBASE_AUTH_TOKEN,
});

const dbReplica = connect({
  url: process.env.LIMEBASE_URL_REPLICA,
  authToken: process.env.LIMEBASE_AUTH_TOKEN,
});
```

Set `LIMEBASE_URL` to the server URL ending in `/sql/main/` and `LIMEBASE_URL_REPLICA` to the replica server URL ending in `/sql/main-replica/`. Every database has a name. Use `/sql/<name>/` for primary access and `/sql/<name>-replica/` for read-only queries at the replica’s installed position, which can lag behind the primary. SQL reserves the `-replica` suffix for replica reads. KV store names may end in `-replica`.

For KV, use Unstorage with its Upstash HTTP driver. Install `unstorage@1.17.6` and `@upstash/redis`. Choose `/kv/disk/sessions/` for local durability or `/kv/memory/sessions/` for an in-memory store. Clients using the same URL share its keys. [Unstorage driver](https://unstorage.unjs.io/drivers/upstash)

```ts
import { createStorage } from "unstorage";
import upstashDriver from "unstorage/drivers/upstash";

const sessions = createStorage({
  driver: upstashDriver({
    url: "http://localhost:8080/kv/disk/sessions/",
    token: process.env.LIMEBASE_AUTH_TOKEN!,
  }),
});
await sessions.setItem("session:42", { user: "alice" }, { ttl: 60 });
console.log(await sessions.getItem("session:42"));
```

Use `hasItem` to check a key and `removeItem` to delete it. TTLs are in seconds. [Supported methods and HTTP commands](docs/kv.md)

## What happens when a server goes down?

**Disk KV** acknowledges after a synchronous local RocksDB WAL write. A process restart with the disk intact preserves acknowledged writes. Losing that disk can lose every write since the last confirmed backup. **Memory KV** acknowledges after the write is visible in RAM. A process restart loses all changes since the last confirmed backup, or the entire store if backup was disabled.

With `--bucket` (or `--archive-dir` for a local archive), each store publishes encrypted checkpoints and contiguous WAL batches asynchronously. During bucket outages the running store keeps serving. To recover KV, fence the old writer and start the primary with the same encryption key and archive settings. Opening the same KV URL restores the last confirmed backup when the local data is absent. This requires access to the archive. Check progress with an authenticated GET to `/kv/<mode>/<name>/status` on an open store. The difference between `sequence` and `confirmed_sequence` counts unconfirmed RocksDB operations.

Disk checkpoints capture RocksDB files. Memory checkpoints copy encrypted records from a pinned RocksDB snapshot. If retained WAL cannot bridge the gap, the publisher takes a fresh checkpoint. Checkpoint files are uploaded in encrypted parts of up to 16 MiB. The signed manifest lists those parts in order and is published after all uploads finish. Once a replacement disk confirms a new backup, the old disk can no longer advance that archive. Local keys are keyed hashes, and values and TTLs are authenticated ciphertext in SSTs, WALs and checkpoints. Identical key accesses, record sizes, database names and sequence numbers can be observable. KV currently buffers a full checkpoint in RAM during capture and recovery, and retains historical archive objects, including abandoned uploads. Size the primary and bucket accordingly. KV endpoints run on the primary only.

A successful write to `/sql/<name>/` has reached the primary’s persistent disk. Replication and backup run asynchronously. Each database has one operator-selected primary.

| Scenario                             | Writes                                                                                                 | Reads at `/sql/<name>-replica/`                                                                                                    |
| ------------------------------------ | ------------------------------------------------------------------------------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------- |
| Primary process stops, disk survives | Pause until the primary reopens the same disk. Its acknowledged writes survive.                        | A healthy replica serves its verified local position.                                                                              |
| Replica stops                        | Continue after the primary flushes locally. A returning replica fetches missing history.               | Other healthy nodes, including the primary, serve reads.                                                                           |
| Bucket goes offline                  | An activated primary keeps writing. A connected replica can still fetch new commits directly.          | An installed replica serves locally. A new replica can seed from the reachable primary.                                            |
| Primary disk is lost                 | Fence the old primary, then explicitly restore a replacement. Writes resume at the recovered position. | A surviving replica can serve its installed position. While the bucket is also offline, its stopped disk can seed the replacement. |

Writes newer than both the surviving replica and the last confirmed backup can be lost with the primary disk. A replica that receives a request at `/sql/<name>/` forwards it to the database’s configured primary. [SQL recovery procedure](#recover-the-sql-writer)

## Performance

### SQL

Eight concurrent clients connected to the Limebase release server over loopback HTTP with a live replica and background filesystem backup. The read and write tests ran separately.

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

The write test warmed up with 512 transactions, then timed 4,096 transactions. Each transaction contained two eight-row inserts. Latency includes the wait for commit acknowledgment. Every write trial verified all 90,112 orders, including on each server’s replica.

The HTTP client versions were `@libsql/client` 0.18.0 and `@tursodatabase/serverless` 1.4.1. Both stock Turso SDK methods ran against the same seeded Limebase primary, using eight connections and alternating which method ran first. The libSQL server was sqld 0.24.32. PostgreSQL 18.7 used its native protocol over loopback TCP. All three servers acknowledged writes after a local flush and replicated asynchronously. Embedded Turso used eight persistent Rust connections to the same Turso 0.8.4 fork as Limebase, with native MVCC group commit enabled. Limebase groups ready transactions before flushing the engine log.

Limebase and embedded Turso used database encryption and full device flushes. PostgreSQL used `synchronous_commit=on` and `wal_sync_method=fsync_writethrough`. libSQL used strong WAL durability with `synchronous=FULL` and the server’s default `fullfsync=0`. The libSQL and PostgreSQL databases were unencrypted at the engine level.

After the final Limebase write acknowledgment, the replica exposed the verified commit in 223–264 ms and the filesystem backup confirmed it in 2.75–2.82 s.

```sh
bun e2e/bench/write-paths.ts --cluster  # also builds the release binaries used for reads
bun e2e/bench/server-write-controls.ts /path/to/sqld /path/to/postgres/bin
bun e2e/bench/reads.ts /path/to/sqld /path/to/postgres/bin
```

Rerun all three Limebase read rows with `bun e2e/bench/reads.ts --limebase`. [Cursor profile](docs/benchmarks/cursor-reads.md) · [Hot-read trials](docs/benchmarks/hot-reads.csv) · [Turso SDK read trials](docs/benchmarks/limebase-turso-sdk-reads.csv) · [Limebase and Turso writes](docs/benchmarks/native-cluster-write-paths.csv) · [libSQL and PostgreSQL writes](docs/benchmarks/server-write-controls.csv)

</details>

### KV

One trial on an Apple M1 Pro measured the release build of commit `ba42e53` using Bun 1.4.5. Throughput and p99 latency are measured at the client.

| Workload           | Disk ops/s | Disk p99 (ms) | Memory ops/s | Memory p99 (ms) | Redis ops/s | Redis p99 (ms) |
| ------------------ | ---------: | ------------: | -----------: | --------------: | ----------: | -------------: |
| Insert             |        204 |       113.465 |       64,443 |           0.620 |     118,015 |          0.544 |
| Overwrite          |        221 |        98.685 |       78,370 |           0.503 |     150,552 |          0.159 |
| 90% GET            |      2,253 |        79.726 |       48,415 |           0.923 |     126,474 |          0.179 |
| 90% SET            |        238 |       138.525 |       48,292 |           0.901 |     139,790 |          0.168 |
| Delete             |        226 |        98.098 |       77,828 |           0.386 |     144,890 |          0.154 |
| 60 s sustained SET |        210 |       198.392 |       78,876 |           0.528 |     163,704 |          0.177 |

During sustained writes, the largest sampled gap between local and confirmed sequences was 56 operations on disk and 1,176,989 in memory. After load stopped, the client observed full archive catch-up in 103 ms and 14,029 ms respectively. RocksDB's cumulative compaction output increased by 4.5 MB on disk and 1.35 GB in memory between the first and last samples. One pipeline can include several synchronous disk flushes, so disk latency includes time waiting for earlier commands. [Limebase raw results and five-second samples](docs/benchmarks/kv.jsonl) · [Redis raw results](docs/benchmarks/redis.jsonl)

The KV benchmark uses 16 concurrent operations from one stock client over loopback. Each key is 16 ASCII bytes and each value is 1,024 bytes. Inserts create 8,192 distinct keys. Overwrites and the two mixed workloads rotate through 4,096 existing keys. Each mixed workload runs 8,192 commands, with GET and SET in the stated proportions. Deletes remove all 8,192 inserted keys with `UNLINK`. The harness verifies their absence after the timed interval. A final 60-second SET run samples compaction bytes and the confirmed archive sequence every five seconds. Latency measures a client call through its verified response, including time spent waiting for a pipeline.

Limebase runs the release server with authenticated encryption, 4 MiB RocksDB write buffers, compression disabled, and background backup to a local filesystem archive. Unstorage 1.17.6 uses its stock Upstash driver with `@upstash/redis` 1.41.1, default HTTP encoding, and automatic pipelining. Disk mode synchronizes the WAL before acknowledging. Memory mode uses RocksDB's in-memory environment. Redis 8.2.3 runs natively on the same host with password authentication, RDB snapshots and AOF disabled, no encryption or backup, and Bun’s native Redis client over RESP. Each row compares end-to-end client paths.

```sh
mise exec -- cargo build --locked --release -p limebase-server
mise exec -- bun install --cwd e2e --frozen-lockfile
mise exec -- bun e2e/bench/kv.ts

# Start a dedicated, empty Redis 8.2.3 server in another terminal.
redis-server --bind 127.0.0.1 --port 16381 --save '' --appendonly no --requirepass limebase-bench
REDIS_URL=redis://:limebase-bench@127.0.0.1:16381 mise exec -- bun e2e/bench/kv.ts
```

## Recover the SQL writer

Fence the old primary first. If its disk survived, attach it to the replacement and restart with the same key and storage settings. If the disk is lost, restore to a fresh directory using the original bucket and encryption key.

```sh
limebase recover --database main --dir /mnt/new-writer
```

For a filesystem archive, pass its original `--archive-dir` to `recover`. For archive recovery, supply the original `--storage-prefix` and `--database` if set. Add `--from-replica-dir` if a stopped replica may have newer commits. When the bucket is unavailable, add `--offline` to recover its installed position using the archive identity recorded on disk. Once the replacement is ready, repoint the primary DNS name or update each replica's `--primary-url`. [Storage format](docs/storage-format.md#commits-and-recovery)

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

## License

MIT. See [LICENSE](LICENSE).
