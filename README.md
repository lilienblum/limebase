![Limebase. Turso, backed by your object storage.](docs/brand/readme-header.webp)

# Limebase

Limebase is a self-hosted SQL database built on [Turso](https://github.com/tursodatabase/turso) that keeps your data in an AWS S3-compatible bucket. Run it as a standalone server and connect over HTTP, or embed the Rust library in your own server and bring your own API.

In a cluster, any member can accept SQL requests. One elected leader per database publishes commits to the bucket, and each member keeps a local read replica. If every server is lost, a new member can recover acknowledged writes from the bucket.

<picture>
  <source media="(prefers-reduced-motion: reduce)" srcset="docs/cluster-routing.svg">
  <img src="docs/cluster-routing.webp" alt="Clients reach cluster members through a load balancer or DNS. Followers forward leader requests, pull published changes and serve verified replica reads.">
</picture>

## Start a server

From the repository root, start a single server backed by a local directory. Generate the encryption key once and save it for subsequent starts.

```sh
export LIMEBASE_AUTH_TOKEN=local-dev-token
export LIMEBASE_ENCRYPTION_KEY="$(openssl rand -hex 32)"
cargo run --locked -p limebase-server -- serve --data-dir ./limebase-data
```

Install `@libsql/client` in your TypeScript app and run a query.

```ts
import { createClient } from "@libsql/client";

const db = createClient({
  url: "http://127.0.0.1:8080",
  authToken: "local-dev-token",
});

console.log((await db.execute("SELECT 1 AS ready")).rows);
db.close();
```

The commands below use the `limebase` binary. To install it from this checkout, run `cargo install --locked --path limebase-server`. For all storage and cluster options, run `limebase serve --help`.

## Serve multiple databases

Declare the names at startup. One server and port can serve both databases.

```sh
limebase serve --data-dir ./limebase-data --database main --database reports
```

Connect an SDK to `http://127.0.0.1:8080/databases/main/` or `http://127.0.0.1:8080/databases/reports/`, including the trailing slash. Each database has its own tables, transactions, commit revisions, and replication history. The CLI client token grants access to all configured databases, and the CLI uses the same encryption key for each. Unknown database URLs return HTTP 404.

By default these databases live at the object-store prefixes `databases/main` and `databases/reports`. In named mode, `--prefix tenants` selects `tenants/main` and `tenants/reports`. A server previously using the default prefix can reopen its existing data with `--database main`. Starting without any `--database` flags preserves the original root SQL URL and single-database prefix. Removing a name from startup configuration stops serving it and keeps its stored data.

In a cluster, declare the same names on each member and keep using member base URLs for `--node-url` and `--peer`. For a member mounted at `/foobar`, clients use `/foobar/databases/main/`. Each database runs its own election and replication loop, so background bucket probes increase with the number of configured databases. The common load-balancer check at `/foobar/ready` returns HTTP 204 while the node can serve any configured database. Use `/foobar/databases/main/ready` to check that database specifically. Give a fresh replacement the same names, bucket, parent prefix, and key to recover their contents.

For a manual read replica, declare the same names and pass the primary's base URL to `--replica-of`. Each named replica returns HTTP 503 until it has a verified local snapshot. Healthy databases can keep serving while another database recovers. Manual epoch and handoff commands operate on one database at a time. For maintenance, pass the database's full object prefix, for example `limebase epoch --s3 --prefix databases/reports`.

## Run a peer cluster

In the diagram, Singapore holds the writer role for one database. Any member can become its next leader. Clients can connect through a load balancer or a DNS hostname that resolves to multiple member IP addresses. That hostname can be a CNAME pointing to a name with multiple addresses. Each member also has a directly reachable URL for forwarding and replication.

The leader uploads the encrypted payload and publishes its numbered commit record before acknowledging the write. An acknowledged write can survive the loss of every server even if no follower has applied it yet. Followers long-poll the leader for committed changes.

On each CLI server, supply the same `LIMEBASE_ENCRYPTION_KEY`, `LIMEBASE_AUTH_TOKEN`, and a shared `LIMEBASE_REPLICATION_TOKEN` dedicated to peer traffic. Configure `AWS_BUCKET`, `AWS_REGION`, and credentials for the shared bucket. For R2, set `AWS_REGION=auto` and `AWS_ENDPOINT` to the account’s S3 endpoint.

For example, run this on the US East node. On the Singapore and Germany nodes, change `--node-url` to that member’s address and list the other two with `--peer`.

```sh
limebase serve --listen 0.0.0.0:8080 --s3 --prefix databases/main \
  --node-url https://us-east.example.com \
  --peer https://singapore.example.com --peer https://germany.example.com \
  --cluster-local-dir ./replica
```

All three members use the same bucket and storage prefix. Each has its own persistent replica directory. The example assumes HTTPS terminates at a proxy for each advertised address. `--node-url` and `--peer` also accept base URLs with paths. For example, `--node-url https://example.com/foobar` mounts the CLI server at `/foobar`. Configure a reverse proxy to forward that path intact.

| Client request                       | Where it runs                                                                                                                                     |
| ------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------- |
| Default or `x-limebase-read: leader` | Runs on the elected leader. A follower forwards the request once, including ordinary SELECTs.                                                     |
| Read with `x-limebase-read: local`   | The receiving node serves its verified local snapshot. It returns HTTP 503 while warming.                                                         |
| Read with `x-limebase-read: replica` | Uses the local snapshot if ready, or forwards once to a responding peer with a ready replica. Both replica modes are read-only and can lag.       |
| Next request in a transaction        | Its Hrana baton routes it to the original node even when another member receives the request. If the executing node dies, open a new transaction. |

Successful HTTP commits return `x-limebase-commit-revision`. Send that value as `x-limebase-min-revision` on a replica read to observe at least that revision. If no eligible replica has applied it yet, the server returns HTTP 503. A pinned read transaction keeps its original snapshot and returns HTTP 409 if the requested revision is newer.

If you use a load balancer, configure **`GET /ready` as its health check**. During a bucket outage, requests with `x-limebase-read: replica` can still read from a reachable verified copy. New leader requests, including writes, return HTTP 503 when the writer cannot verify ownership. Writes resume once the writer can commit to the bucket again.

`/ready` returns HTTP 204 if a member can serve local replica reads, forward replica reads to a ready peer, or reach the writer. It returns HTTP 503 when all three paths are unavailable. Use `/ready/leader` to monitor the writer path and `/ready/local` to monitor this member’s replica. A joining member can forward requests while its local replica warms up.

Members measure their own bucket latency. Lower latency gives a candidate priority during an election. A healthy leader keeps its role when another node measures a faster response. If the leader still reaches the bucket but a majority loses its SQL path, that majority can authorize a replacement that can reach the bucket. If the leader stops renewing its bucket heartbeat, a single survivor with bucket access can take over. A successful transfer fences the previous writer in the same durable history as SQL commits. If a connection breaks during a write, check the outcome before retrying. [Storage and failover](docs/storage-format.md#automatic-cluster-ownership)

### Recover after losing every server

Start a new member with the **original bucket, database prefix and encryption key**, an empty replica directory, and its own reachable address. Restore the client and replication tokens from your deployment configuration. You can omit every old peer address.

```sh
limebase serve --listen 0.0.0.0:8080 --s3 --prefix databases/main \
  --node-url https://replacement.example.com --cluster-local-dir ./replica
```

Point the load balancer at the replacement. Once it observes that the previous owner has stopped renewing, it restores the committed state, claims a new epoch and accepts writes. A still-active bucket owner keeps its epoch during a peerless recovery attempt. To rebuild a multi-node deployment, configure the new membership consistently on all participating nodes. Keep the database key outside the servers. For a new single-server deployment, `limebase serve --s3` runs without election or a replica directory. To recover a database previously owned by a cluster, use the replacement command above so the new member acquires a writer epoch.

If only a replica disk is lost, give the member an empty directory and its existing peer configuration. While it warms, it can forward leader requests and route replica reads to a ready peer. It installs the latest checkpoint and subsequent WAL for a selected revision, verifies them, then enables local reads. A restarted member with an existing replica checks its saved receipt against the bucket before serving that copy.

### Embed a member in another server

Pass the object store, storage prefix, and 32-byte encryption key to `Database::new`. The host also supplies replica directories, member URLs, and authentication tokens. Each SQL connection uses in-memory temporary storage by default. For S3 or R2, `s3_store` accepts the host's credential provider and HTTP client.

```rust,ignore
use limebase::{Database, object_store::{StaticCredentialProvider, aws::AwsCredential, client::HttpClient}};
use std::sync::Arc;

let credentials = Arc::new(StaticCredentialProvider::new(AwsCredential {
    key_id: access_key_id, secret_key: secret_access_key, token: session_token,
}));
let http = limebase_server::cluster::PeerTransport::direct_builder()
    .timeout(std::time::Duration::from_secs(30))
    .build()?;
let store = Arc::new(limebase::s3_store(
    &bucket, &region, endpoint.as_deref(), credentials, HttpClient::new(http),
)?);
let database = Database::new(store.clone(), prefix, encryption_key);
```

For Amazon S3, pass the bucket's region and `None` for the regional endpoint. For R2, pass `auto` and the account's HTTPS endpoint. The HTTP client controls bucket TLS, proxying and timeouts. Embedded peer connections use direct routing and bundled public CA roots by default. For a private CA or explicit proxy, customize `PeerTransport::direct_builder()` in `PeerTransport::from_builder` and pass the transport to `Cluster::open_with_transport` or `cluster_router_with_transport`.

Limebase's environment-based deployment configuration lives in the standalone CLI. The embedded SQL engine, Turso 0.8.4, separately reads `TESTING` when sizing its buffer pool. [Turso database initialization](https://docs.rs/crate/turso_core/0.8.4/source/database.rs#742)

The `limebase-server` package exports the `limebase_server` Rust library. Each member advertises the full base URL that reaches its own router. Members can share a hostname when their paths route to different members. Give `Cluster::open` the same authoritative `limebase::Database` configuration as the other members, then nest its routes in the existing Axum application.

```rust,ignore
let cluster = limebase_server::cluster::Cluster::open(
    database, "./replica", "https://example.com/foobar".parse()?,
    vec!["https://example.com/services/singapore/db".parse()?], replication_token,
).await?;
let app = app.nest("/foobar", cluster.router(client_token)?);
```

This member serves SQL at `/foobar/v3/pipeline` and its load-balancer check at `/foobar/ready`. Set an HTTP client's database URL to `https://example.com/foobar/` so relative requests resolve under the mount. Limebase accepts member addresses with or without the final slash. For a member mounted at the host root, use `app.merge(cluster.router(client_token)?)`.

For multiple databases, build a map of names to database handles at startup and mount one router. In this example `store` is the shared object store and `parent` is its `databases` prefix.

```rust,ignore
use limebase_server::databases::{DatabaseName, cluster_router};
use std::collections::BTreeMap;

let mut databases = BTreeMap::new();
for name in ["main", "reports"] {
    let name: DatabaseName = name.parse()?;
    let db = limebase::Database::new(store.clone(), name.storage_prefix(&parent), encryption_key);
    databases.insert(name, db);
}
let routes = cluster_router(
    databases, local_replica_dir, &node_url, &peers, &client_token, &replication_token,
).await?;
let app = app.nest("/foobar", routes);
```

A host with its own SQL API can mount `cluster.peer_router()`, use `cluster.local_database()` for replica reads, and call `cluster.route().await` for leader requests. The returned route contains the local fenced database or the address to forward to. With this setup, members probe the authenticated peer writer endpoint. Hosts that expose a separate SQL path should also check that path from the load balancer. Mounting `cluster.router(client_token)` enables end-to-end Hrana probes between members. [Embedded cluster API](limebase-server/src/cluster.rs)

For a fixed primary with manually configured read replicas, use `--replica-of`. The operator manages promotion and handoff in that deployment. [Manual writer ownership](docs/storage-format.md#manual-writer-ownership)

## Performance

With two Limebase processes and RustFS on one Apple M1 Pro, eight clients sustained **5,548 verified replica reads/s** across 2,048 keys. Three independent runs used incremental writes and 1 MiB of seeded payload.

| Local RustFS, one client                               |   Median |      p95 |
| ------------------------------------------------------ | -------: | -------: |
| Read one key from the replica                          |  1.06 ms |  1.36 ms |
| Read the same key from the leader                      |  2.19 ms |  2.76 ms |
| Commit a single-row update through the forwarding peer | 21.13 ms | 26.73 ms |

With eight clients continuously updating the same row, **54 commits/s** succeeded and **99.0%** of attempts returned `SQLITE_BUSY`. After both nodes were killed, a fresh process recovered all acknowledged updates in **7.82–7.84 s**. Remote R2 measurements are pending. Run `mise run bench s3` locally or `mise run bench r2` with R2 credentials. [Benchmark setup and detailed results](docs/rustfs-testing.md#cluster-benchmark)

## Development

On a fresh clone, trust the project with `mise trust`, then run `mise install`. This installs Rust with Cargo, rustfmt, and Clippy, plus Bun and hk. Rust builds also use your system's C compiler and linker, such as the Xcode Command Line Tools on macOS or `build-essential` on Ubuntu. [Pinned tool versions](mise.toml)

With Docker running, use `mise run test` to run the same checks as CI. It checks Rust formatting and lints, installs and type-checks the Bun test dependencies, and runs the Rust workspace, both SQL SDKs, and cluster failover and recovery tests against a disposable RustFS bucket. [Test scenarios](docs/rustfs-testing.md)

Run the storage end-to-end suite with `mise run e2e rustfs` locally, `mise run e2e s3` against an Amazon S3 test bucket, or `mise run e2e r2` against Cloudflare R2. Each cloud run reads credentials from the environment and cleans up its own prefix. [Cloud test configuration](docs/rustfs-testing.md#cloud-end-to-end-tests)

Run `mise exec -- hk install --mise` once per clone to install the pre-commit hook. It runs `bun fmt` on supported files and rustfmt on Rust sources, stages formatting changes, and restores any unstaged edits. [Hook configuration](hk.pkl) · [hk setup](https://hk.jdx.dev/getting_started)

[MIT license](LICENSE)
