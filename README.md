![Limebase. Turso, backed by your object storage.](docs/brand/readme-header.webp)

# Limebase

Limebase is a self-hosted SQL database built on Turso. Each database has one primary that commits writes to a persistent volume. Read replicas follow the primary, and Limebase continuously backs up committed history to your S3-compatible bucket. Run the CLI or embed the Rust service. Use `/` for current reads and writes, and `/replica/` for read-only queries.

Use `@libsql/client` for remote SQL. For an application that keeps a local database, Turso’s `@tursodatabase/sync` SDK can push offline edits to the same writer and pull changes made by other clients. [Local sync example](#sync-a-local-database)

## What happens when a server goes down?

| Scenario                                   | Writes on `/`                                                                                                                                      | Reads on a surviving `/replica/`                                                                              |
| ------------------------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------- |
| Healthy                                    | Each transaction waits for the writer's local disk flush.                                                                                          | Latest locally applied snapshot.                                                                              |
| Writer process or VM down, volume intact   | Pause. Restart the writer on its retained volume to recover local commits.                                                                         | Previously applied snapshot remains readable.                                                                 |
| Replica down                               | Continue at the writer. The replica catches up after restart.                                                                                      | Other ready replicas keep serving.                                                                            |
| R2 down, including while a replica is down | An initialized writer continues committing locally while disk space is available. Backup resumes when R2 returns.                                  | Ready replicas serve their snapshots and can follow a reachable writer.                                       |
| Writer and R2 down                         | Pause. A writer with an intact initialized volume can restart during the outage.                                                                   | A ready replica can serve its last applied snapshot.                                                          |
| Writer disk permanently lost               | Fence the old writer and restore a replacement. Replicas discover the chosen primary. R2 guarantees recovery through its last verified checkpoint. | Surviving replicas retain their applied history. A stopped replica can contribute a newer prefix to recovery. |

Use a dedicated, persistent data volume and configure it to survive VM deletion. On AWS set EBS `DeleteOnTermination=false`. On Google Cloud set the data disk's `autoDelete=false`. A replacement VM can then reuse the disk after the previous writer is stopped. [AWS volume retention](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/preserving-volumes-on-termination.html) · [Google Cloud disk retention](https://docs.cloud.google.com/compute/docs/disks/modify-persistent-disk)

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

### Connect from JavaScript or TypeScript

Run `npm install @libsql/client@0.18.0`. With the local server running and `LIMEBASE_AUTH_TOKEN` set in your shell, save this as `notes.mjs` and run `node notes.mjs`.

```js
import { createClient } from "@libsql/client";

const db = createClient({
  url: process.env.LIMEBASE_URL ?? "http://127.0.0.1:8080/",
  authToken: process.env.LIMEBASE_AUTH_TOKEN,
});

try {
  await db.execute(
    "CREATE TABLE IF NOT EXISTS notes (id INTEGER PRIMARY KEY, body TEXT)",
  );
  const saved = await db.execute("INSERT INTO notes (body) VALUES (?)", [
    "hello",
  ]);
  const { rows } = await db.execute("SELECT body FROM notes WHERE id = ?", [
    saved.lastInsertRowid,
  ]);
  console.log(rows[0].body); // hello
} finally {
  db.close();
}
```

Use the database’s HTTP(S) base URL. The main URL supports reads, writes, atomic `batch()` calls and interactive `transaction()` calls. For read-only queries that can lag, create a second client with a URL such as `https://replica.example.com/replica/`. Keep the trailing slash on every path, including named databases such as `https://db.example.com/databases/orders/`. The SDK appends its protocol path to this URL.

Use `await db.migrate(statements)` on the main URL for schema changes. Pass schema and data statements and let the SDK manage `BEGIN`, `COMMIT` and `ROLLBACK`. A failed statement rolls back the migration’s schema and data changes. The SDK disables foreign-key checks for the migration session. Each new session starts with checks off.

### Sync a local database

Install `@tursodatabase/sync@0.8.4` in a Node.js application. For this example, first create `notes` with the remote SQL example above. Each installation keeps its own database file. Use the writer's base URL, including the database mount when using named databases.

```js
import { connect } from "@tursodatabase/sync";

const db = await connect({
  path: "./field-notes.db",
  url: process.env.LIMEBASE_URL ?? "http://127.0.0.1:8080",
  authToken: process.env.LIMEBASE_AUTH_TOKEN,
});

try {
  await db.run("INSERT INTO notes (body) VALUES (?)", "Check the tide");
  await db.push();
  await db.pull();
  console.log(await db.all("SELECT id, body FROM notes ORDER BY id"));
} finally {
  await db.close();
}
```

The insert commits to the application's file. A successful push commits on the writer’s disk. The writer streams to server replicas and backs up asynchronously. Call `pull()` on each device when it needs remote changes. Give the database credential only to clients trusted with the whole database. The tested profile uses raw 4 KiB pages, including chunked bootstrap and incremental pulls. Imported SQLite databases with other page sizes support remote SQL and return HTTP 422 for device sync. [Official SDK interoperability tests](e2e/turso-sync.test.ts)

Devices can independently add the same nullable column across push batches. For constrained additions or non-NULL defaults on `STRICT` tables, apply the migration on the writer and pull it, or keep the matching `CREATE` and `ALTER` together in one local transaction. A conflicting push batch rolls back its data and sync progress marker together. Earlier accepted batches stay committed.

### Query over HTTP

The SDK uses `POST /v2/pipeline` (Hrana JSON). Direct HTTP clients can also use `POST /v1/pipeline` for requests and `POST /v1/cursor` for NDJSON batch results. Read-only autocommit cursors stream rows as the client consumes them. A batch that may write or continue an open transaction finishes before sending its baton and commit revision. Large results from those batches spill to an encrypted temporary file.

```sh
curl http://127.0.0.1:8080/v1/pipeline \
  -H "Authorization: Bearer $LIMEBASE_AUTH_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"requests":[{"type":"execute","stmt":{"sql":"SELECT 1 AS ready"}},{"type":"close"}]}'
```

## Performance

Each deployment ran a writer and a read-only replica on separate Docker Linux volumes on the same arm64 Mac. Shoppers sent product, catalog and order-history queries to the replica and four-statement, two-item orders to the writer. Both writers acknowledged locally. Object backup was paused during timing.

| Shoppers | Server   | Replica reads/s | Orders/s | Read p95 | Write p95 | Replica visibility p95 |
| -------: | -------- | --------------: | -------: | -------: | --------: | ---------------------: |
|        1 | libSQL   |             454 |      151 |  1.93 ms |   6.32 ms |            2,776.48 ms |
|        1 | Limebase |             388 |      129 |  1.57 ms |   7.54 ms |                8.24 ms |
|       16 | libSQL   |             665 |      222 |  3.42 ms | 116.94 ms |                5.99 ms |
|       16 | Limebase |           2,306 |      769 |  3.26 ms |  19.80 ms |               19.79 ms |
|       64 | libSQL   |             643 |      214 | 20.49 ms | 554.59 ms |               21.56 ms |
|       64 | Limebase |           3,140 |    1,047 |  3.42 ms |  65.73 ms |               20.48 ms |

Values are medians across three fresh deployments of each system. Each trial verified 9,216 timed orders and one setup order on both nodes. The last column measures the time from the writer’s response until a replica query returned that specific order. Limebase used encrypted journals. libSQL 0.24.32 used WAL and FULL synchronous. [Workload and reproduction](docs/rustfs-testing.md#mixed-shopping-performance) · [Per-trial results](docs/benchmarks/replica-shopping-freshness-2026-11-30.csv)

### Read-only performance on a warm replica

The same three shopping queries ran over loopback HTTP against `/replica/` with the writer idle. The replica served every query from its local snapshot. The benchmark verified every result and pooled three rounds at each reader count. [Replica measurements](docs/benchmarks/replica-reads-2026-11-30.csv)

| Concurrent readers | Reads/s | Read p95 |
| -----------------: | ------: | -------: |
|                  1 |   5,356 |  0.27 ms |
|                 16 |  22,233 |  1.27 ms |
|                 64 |  22,953 |  7.05 ms |

### Recovery and cold reads

The same R2 archive held 9,217 new orders. Each recovery method ran once. After reaching the final revision, both nodes restarted with R2 disconnected and returned the exact shopping ledger. The recovered writer also accepted the next transaction. [R2 results](docs/benchmarks/r2-archive-prefetch-2026-11-30.json)

| R2 recovery scenario                            | Sequential replay | Parallel replay (default) | Speedup |
| ----------------------------------------------- | ----------------: | ------------------------: | ------: |
| Restore a writer onto an empty disk             |          451.97 s |                   66.59 s |    6.8× |
| Catch up a replica that missed all 9,217 orders |          449.23 s |                   58.40 s |    7.7× |

A separate Docker RustFS test added 80 ms per bucket request. Fetching a journal group alongside its final confirmation reduced median recovery of 1,024 revisions from 3.38 s to 2.72 s. All twelve restores verified the exact ledger and accepted the next write with the bucket disconnected. [Restore measurements](docs/benchmarks/rustfs-primary-restore-2026-12-01.json)

With 16 active shoppers and local RustFS backup running, the earlier build averaged 521 writes/s and 38.6 ms write p95. The parallel-replay build averaged 490 writes/s and 41.0 ms write p95. Each figure averages two trials. The earlier build alone ranged from 488 to 555 writes/s. [Per-trial shopping results](docs/benchmarks/archive-ltx-shopping-2026-11-30.csv)

Limebase uses parallel archive replay for recovery. We dropped LTX after a trial saved 2.86 s on writer restore, added 6.00 s to replica catch-up and raised write p95 from 39.5 to 44.8 ms at 16 shoppers. [Recovery comparison](docs/rustfs-testing.md#why-limebase-uses-parallel-archive-replay)

An empty replica can read a small lookup table from its signed archive snapshot. On a **6.13 MiB R2 catalog** with the primary suspended, it fetched the post and joined its author locally. Each result is the median from HTTP listening to the verified row over six empty-disk starts per build and query. [Matched R2 traces](docs/benchmarks/r2-cold-lookup-leaves-2026-11-30.json)

| Cold query                | Upper B-tree pages | With small-table leaves | Database range GETs, before → after |
| ------------------------- | -----------------: | ----------------------: | ----------------------------------: |
| Post by ID                |             446 ms |                  400 ms |                               1 → 1 |
| Post joined to its author |             576 ms |                  386 ms |                               2 → 1 |

Both queries waited for four parallel metadata GETs followed by one database range GET. All 12 cold reads exceeded 200 ms on this route. Repeating either query took about 1 ms with zero bucket requests. An earlier reader on a 20.01 GiB R2 database measured 2.11 s for the post and 2.55 s for the join. The current reader's R2 results cover the small fixture. [Earlier large-database results](docs/benchmarks/r2-large-cold-2026-11-30.json)

On a 12.85 MiB Docker RustFS fixture with 80 ms added per range request, fetching page data and its checksum concurrently cut median time to the first verified row from 212 to 128 ms for a point lookup and from 303 to 214 ms for a join. [Matched local cold-read measurements](docs/benchmarks/cold-read-layout-2026-12-01.csv)

With the primary reachable over loopback, empty replicas returned the first indexed row in **55–62 ms** on smaller 1.07 and 12.76 MiB catalogs. With the primary suspended and R2 serving those catalogs, the same metric was **1.39–4.41 s**. [Small-catalog measurements](docs/benchmarks/r2-signed-snapshot-2026-11-30.json)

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

Run the writer with `--s3 --cluster-local-dir /var/lib/limebase`. A fresh volume needs access to the archive to initialize or restore. An initialized writer flushes commits locally and retries backup in order. Keep the encryption key and the volume across restarts.

Exclude the active database prefix from bucket expiration rules. A full restore fetches independent groups concurrently and verifies the history in revision order, including earlier commit records and confirmation markers. [Recovery benchmark](docs/rustfs-testing.md#why-limebase-uses-parallel-archive-replay)

## Serve a writer and replicas

Set the same storage bucket, prefix, encryption key, client token and `LIMEBASE_REPLICATION_TOKEN` on the participating nodes. Give each its own persistent data directory. Give each node a stable, unique advertised URL. Configure one initial writer per database. After a planned handoff, each retained disk remembers its role across restarts, including when the original command line stays the same.

```sh
# Writer
limebase --listen 0.0.0.0:8080 --node-url https://writer.example.com \
  --peer https://replica.example.com \
  --s3 --storage-prefix shop --cluster-local-dir /var/lib/limebase

# Each replica advertises its own URL and follows the same writer.
limebase --listen 0.0.0.0:8080 --node-url https://replica.example.com \
  --writer-url https://writer.example.com \
  --s3 --storage-prefix shop --cluster-local-dir /var/lib/limebase
```

| URL                              | Behavior                                                                                                                                                                                                       |
| -------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `/`                              | Read and write on the primary. A replica forwards requests to the primary.                                                                                                                                     |
| `/replica/`                      | On a ready primary, new reads use its local committed snapshot. A replica can serve an older applied snapshot, read a verified archive snapshot, or forward to the primary when it needs a newer revision.     |
| `/ready/primary`, `/ready/local` | Check primary availability or whether this node has applied local history.                                                                                                                                     |
| `/cluster/v1/status`             | Inspect `applied_revision`, `archived_revision` and `oldest_unarchived_observed_ms` on the primary. Authenticate with the replication token, or the client token on a single server without an advertised URL. |

The backlog age is a lower bound since the primary first observed unarchived work. An unknown archive position after a restart means the primary has yet to verify the backup. The primary and replicas reclaim old local journal segments in the background after verifying a local checkpoint and its archived history. A long-running read can hold an older segment open. Allow disk space for the database, checkpoints and any unarchived writes. [Journal retention](docs/storage-format.md#local-journal-retention) · [Measured disk growth](docs/rustfs-testing.md#local-journal-disk-growth)

Use `--database NAME` on every participating node to serve named databases at `/databases/NAME/` and `/databases/NAME/replica/`. Append `v1/pipeline` or `v1/cursor` to the chosen base URL.

### Check recovery progress or back up now

```sh
limebase status --url https://writer.example.com
limebase backup --url https://writer.example.com
```

Both commands default to `http://127.0.0.1:8080/` and accept `--database NAME`. Set `LIMEBASE_REPLICATION_TOKEN` for advertised nodes. For a standalone server, use `LIMEBASE_AUTH_TOKEN` and leave the replication token unset.

`status` shows the writer, its last confirmed backup revision, and the applied positions of this node and its configured peers. If the writer's checkpoint is unavailable, the contacted node tries to verify the archive directly. Unreachable peers and unverifiable checkpoints show up as unknown. Use `--json` for scripts. A standalone writer is identified as `local`. A disk-only server shows its local commit position.

To see all replicas from the writer, repeat `--peer URL` at startup with each replica’s base URL. An explicit peer list also limits eligible handoff destinations and session forwarding. Include the writer when setting this list on a replica.

`backup` captures the writer’s current commit revision, wakes its existing uploader, and waits until the archive confirms that revision. A replica bound to the same archive can forward the command. Success prints `target_revision` and `archived_revision`. If an existing confirmation already covers the target, the command returns immediately without contacting the bucket. New writes can commit throughout. If an upload fails, the writer changes, or the two-minute wait expires, the command exits with an error. Retrying is safe. The background backup continues on the active writer. A disk-only standalone server needs a separate archive configured before it can take a backup this way.

### Transactions and replica reads

The SQL service uses row-level MVCC for autocommit `INSERT`, `UPDATE`, and `DELETE`. Use `BEGIN CONCURRENT` to let multi-statement transactions update independent rows at the same time. On `SQLITE_BUSY`, retry the whole transaction. Use `BEGIN IMMEDIATE` to reserve the writer for schema changes. For an imported SQLite table that has only SQLite’s AUTOINCREMENT sequence, standalone inserts use the exclusive writer automatically. Use `BEGIN IMMEDIATE` for explicit transactions that insert into that table.

A successful HTTP commit returns `x-limebase-commit-revision`. Send it as `x-limebase-min-revision` on a replica read to request a snapshot at or beyond that position. A new replica streams the committed history in order. A member returns HTTP 503 if it cannot open a verified snapshot at the requested revision. An open transaction stays on its original node and snapshot. Send its baton through the same connection URL. If the node holding an open transaction dies, start a new transaction when the writer is available. If the commit response was lost, use the request ID to check the outcome first. Requesting a newer revision inside an open replica transaction returns 409.

An empty replica can serve `/replica/` while its local journal catches up. It can forward the query to the configured primary after checking its identity and revision, or fetch the encrypted pages it needs from a confirmed bucket snapshot. A warm primary can answer much sooner than several round trips to a remote bucket. The replica reports the available archive snapshot in `archive_read_revision` and the history applied to its own disk in `applied_revision`. The primary admits writes only after verifying its local state. [Cold-read and restore measurements](docs/rustfs-testing.md#empty-disk-reads-with-a-signed-archive-snapshot)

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

If the response is lost, repeat the pair. The lookup returns the original order ID if the transaction is present in the recovered history. An empty result means the request ID was used with different inputs. Keep the request ID and its original inputs for the lifetime of the retry window. [Writer recovery tests](e2e/fixed-writer.test.ts)

### Move a writer while both machines are reachable

Send one authenticated request to the **destination replica**. For an unnamed database, use `/cluster/v1/handoff` at the node root. An embedded host can call `Cluster::handoff().await` on the destination.

```sh
curl --fail-with-body -X POST \
  -H "Authorization: Bearer $LIMEBASE_REPLICATION_TOKEN" \
  https://replica.example.com/databases/orders/cluster/v1/handoff
```

The replica first catches up over the peer connection. The writer then pauses publication while the replica verifies the final receipt on disk. The writer records that it has stepped down, and the replica records its grant before opening for writes. HTTP 200 means the destination is ready. Restart any write transaction that was still open on the former writer. R2 can be offline throughout. Both nodes continue to serve the same SQL URLs. Replicas automatically find and follow the selected primary. A replica can learn the move from the previous primary, a configured peer that knows the selection, or the signed selection in the archive once the new primary has published it. If the archive is offline, a replica with a retained disk needs one such peer to be reachable. An explicit peer list must include the new primary.

If the request times out or its response is lost, repeat it on the same destination. Before the old writer grants ownership, an abandoned final pause expires after 15 seconds. After the grant, the old writer stays stepped down across restarts. If it crashed before delivering the grant, restart it on its original disk and retry. Each database moves independently.

### Recover the writer

**Retained disk.** Stop or fence the original instance, attach its volume to the replacement, and start Limebase with the same key, prefix, directory and writer URL. Replicas reconnect to that URL.

**Lost disk.** Disable the original writer and prevent it from restarting. If a handoff was interrupted, also fence its intended recipient before a forced replacement. Disaster recovery requires R2 even when a replica survives, because R2 can contain a newer checkpoint than that replica. Explicitly restore the latest verified backup into a new directory, then start the writer with that directory and the URL you supplied to `recover --node-url`. This can be a new URL. A normal startup on a blank disk cannot claim an existing archive. Keep the original database key and storage prefix. For named databases, repeat with `--database NAME` for each name.

```sh
limebase recover --s3 --storage-prefix shop \
  --node-url https://replacement.example.com --cluster-local-dir /mnt/new-writer
```

For a standalone writer, omit `--node-url`. If a stopped replica may have more recent commits, the recovery command can verify both surviving histories. Start with a fresh destination.

```sh
limebase recover --s3 --storage-prefix shop \
  --node-url https://replacement.example.com --from-replica-dir /mnt/surviving-replica \
  --cluster-local-dir /mnt/new-writer
```

The recovery command verifies both histories, rejects conflicting revisions, and installs the recovered directory after verification. Keep the source volume until you have checked the ledger. Acknowledgments sent after the newest surviving copy can be lost. Replicas can keep their original bootstrap URL. The recovery command publishes the selected primary’s URL and disk identity to the archive. A replica verifies and remembers that selection. When recovery rolls the database back, it can serve the verified archive while it checks its local history against the replacement. It resumes streaming from its last matching commit. If its local history diverges from the restored primary, keep that directory offline and start the replica with a fresh data directory. The same rule applies to a former writer’s disk that returns with additional commits. Keep any volume snapshot you want to inspect separately.

## Query, dump, import, and clean up

Use `query --url` for a running writer. Direct queries and dumps of a fixed writer’s bucket read through its last confirmed backup revision. Direct import targets a fresh standalone database.

```sh
limebase query --url https://db.example.com/databases/main/ 'SELECT 1'
limebase dump --s3 --storage-prefix tenants --database main ./main.sqlite
sqlite3 -readonly ./main.sqlite 'PRAGMA integrity_check'
limebase import --data-dir ./restored ./main.sqlite
limebase cleanup --s3 --storage-prefix tenants --database main
```

`dump` writes one committed revision to a new plaintext SQLite file. `import` requires the `sqlite3` executable on PATH and an empty destination database. To resume an interrupted transfer, keep its temporary working directory and rerun the same command. Both the working files and the dump contain plaintext. `cleanup` previews unreachable uploads. Add `--apply` to delete confirmed losing uploads and completed tracking records.

## Embed Limebase in Rust

Enable the `http` feature on the `limebase` crate. For a fixed writer with backups, construct the archive with `Database::new` using your object store, prefix and 32-byte key. Supply a persistent local directory so SQL commits go to its journal.

```rust
use limebase::{ClusterConfig, Limebase, LimebaseConfig};

let mut config = LimebaseConfig::new()
    .with_client_token(client_token)
    .with_cluster(ClusterConfig::single_node("/var/lib/limebase".into())?);
config.set_database(archive);
let service = Limebase::open(config).await?;
```

To send Limebase warnings to the host application's logger, pass an `Arc<dyn limebase::log::Log>` when building the service. The logger receives records from every named database and background task in that service, and can filter by level or module target. Its callback runs on the task emitting the warning, so use a nonblocking sink. Without a supplied logger, Limebase writes its warnings to stderr. Direct Rust callers can also use `Database::with_logger`.

```rust
let config = config.with_logger(app_logger.clone());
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

One process can lead one database and follow another. The node address, persistent directory and replication credentials are shared. Each database declares its own archive handle, role and peers. Here A leads orders with B and C as peers, and follows B for users.

```rust
use limebase::{ClusterConfig, DatabaseConfig, Limebase, LimebaseConfig};

let mut config = LimebaseConfig::new()
    .with_client_token(client_token)
    .with_cluster(ClusterConfig::new(node_a, local_dir, replication_token));

config.set_databases([
    DatabaseConfig::primary("orders", orders_archive)
        .with_peers([node_b.clone(), node_c]),
    DatabaseConfig::replica("users", users_archive, node_b.clone())
        .with_peers([node_b]),
])?;
let service = Limebase::open(config.clone()).await?;

// A mounted HTTP router picks up new credentials on the next request.
service.reconfigure(config.with_client_token(next_token)).await?;
```

Each node serves `/databases/NAME/` and `/databases/NAME/replica/`. Peer URLs include the server mount path. A supplied list restricts where that database can forward a session and must include its remote writer. With an empty list, a named mount can route to itself and its configured writer. The replication token authenticates peer traffic. The CLI applies one role across its database names.

`set_databases` replaces the list in a configuration value. Call `reconfigure` to apply the complete configuration to a running service. It preserves sessions for retained databases and withdraws removed mounts immediately. Already admitted requests may complete. Removed workers stop without waiting for R2. Their local journals remain available for remounting. Use a planned handoff to change the writer on live mounts. To change a mounted database’s archive or encryption key, unmount it first.

Pass the same `Arc<dyn ObjectStore>` to database handles that share a bucket. Each handle uses its own prefix. A two-node HTTP/2 test carried 100 databases’ replication streams and 100 forwarded writes on one TCP connection. Each database tracked its own applied revision. Enable `replication-tls` for HTTPS. For direct plaintext HTTP/2 connections, set `cluster.transport = Some(limebase::cluster::PeerTransport::direct_http2()?);` and use an HTTP/2-capable listener. [Connection-count test](limebase/src/cluster/transport/tests.rs)

For a single unnamed replica, use `ClusterConfig::new(node_url, local_dir, replication_token).follow(writer_url)`. An embedded service without cluster configuration publishes directly to its supplied store. Use `Database::new_local` for disk-only operation. [Mixed-role integration test](limebase-server/tests/embedded_cluster.rs) · [Embedding tests](limebase/tests/http_service.rs)

## Development

With Docker running, use `mise run test` for the full suite. Build the Rust API reference with `cargo doc --locked --workspace --all-features --no-deps`. [Test commands](docs/rustfs-testing.md#run-the-tests) · [MIT license](LICENSE)
