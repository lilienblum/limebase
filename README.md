![limebase — Turso, backed by your object storage](docs/brand/readme-header.png)

# limebase

limebase is an embeddable Rust library for self-hosted Turso SQL databases. The goal is to replace any server and recover every acknowledged transaction using the organization's S3 or R2 bucket and database key. On `v0`, applications can embed the database directly or connect to the standalone server using Hrana over HTTP.

The bucket compatibility contract covers immutable publication records, encrypted checkpoint images and optional WAL segments. It includes a worked example that can be recovered with Turso and the original key. [Storage format and recovery](docs/storage-format.md#compatibility-contract)

Existing clionedb databases open with their original object prefix and key. The CLI accepts the previous `CLIONEDB_AUTH_TOKEN` and `CLIONEDB_ENCRYPTION_KEY` settings when the corresponding `LIMEBASE_*` variables are unset. For local storage it reuses `clionedb-data/` if `limebase-data/` is absent. If you used the previous quickstart, rename your existing `.clionedb-demo/` directory to `.limebase-demo/` before starting the demo so it reuses your keys and objects.

## Embed the library

Add the library directly to the host application's `Cargo.toml`:

```toml
[dependencies]
limebase = { git = "https://github.com/lilienblum/limebase.git", branch = "v0" }
```

The host provides an object store, a stable prefix per database and a 32-byte key. Import the storage types through `limebase::object_store` to use the version accepted by `Database::new`. For S3 or R2, use `limebase::object_store::aws::AmazonS3Builder` with the bucket's endpoint and credentials.

```rust
use std::sync::Arc;
use limebase::{Database, Result};
use limebase::object_store::{ObjectStore, path::Path};

async fn save_note(store: Arc<dyn ObjectStore>, key: [u8; 32]) -> Result<()> {
    let db = Database::new(store, Path::from("databases/notes"), key);
    let tx = db.begin().await?;
    tx.execute("CREATE TABLE IF NOT EXISTS notes(body TEXT)", ()).await?;
    tx.execute("INSERT INTO notes(body) VALUES (?)", ["first note"]).await?;
    tx.commit().await?;
    Ok(())
}
```

Platforms such as Tako can embed the Rust API in their database host and supply their own bindings, authorization and request routing. The same crate supplies commit and recovery semantics to the standalone server. [Tako](https://github.com/tako-sh/tako)

## Run a standalone server

Install the CLI with `cargo install --locked --git https://github.com/lilienblum/limebase.git --branch v0 limebase-cli`. This installs the `limebase` executable. Use `limebase serve --help` for storage, listening address and recovery options. The source quickstart below runs one server. Use one writable primary per database and add read replicas as needed. Assign separate prefixes to distribute independent databases across primaries. A replica serves its last applied revision while the primary is unavailable. A fresh replica starts empty and can accept reads before it catches up. The change feed buffers one full encrypted payload per in-flight revision. Operators promote a replacement against the authoritative bucket.

### Quickstart

Use a macOS or Linux shell with Git, current stable Rust and Cargo, a C toolchain, OpenSSL, and curl. Clone the repository once using a GitHub account with access.

```sh
git clone --branch v0 https://github.com/lilienblum/limebase.git
cd limebase
```

**Terminal 1** — paste this from the repository root to start the server. The first run builds the CLI and creates a bearer token and encryption key. Subsequent runs reuse them.

```sh
(
  set -eu
  umask 077
  mkdir -p .limebase-demo
  test -s .limebase-demo/token || openssl rand -base64 32 > .limebase-demo/token
  test -s .limebase-demo/key || openssl rand -base64 32 > .limebase-demo/key
  export LIMEBASE_AUTH_TOKEN="$(cat .limebase-demo/token)"
  export LIMEBASE_ENCRYPTION_KEY="$(cat .limebase-demo/key)"
  exec cargo run --locked -p limebase-cli --no-default-features -- serve --incremental --data-dir .limebase-demo/objects
)
```

**Terminal 2** — open a shell in the same repository directory. Once Terminal 1 prints `Serving limebase on http://127.0.0.1:8080`, paste this to create a table, insert one row, and read it back.

```sh
curl --fail --silent --show-error http://127.0.0.1:8080/v2/pipeline \
  -H "Authorization: Bearer $(cat .limebase-demo/token)" \
  -H 'Content-Type: application/json' --data-binary @- <<'JSON'
{"requests":[
  {"type":"execute","stmt":{"sql":"CREATE TABLE IF NOT EXISTS notes (id INTEGER PRIMARY KEY, body TEXT)"}},
  {"type":"execute","stmt":{"sql":"INSERT OR IGNORE INTO notes (id, body) VALUES (1, 'hello from limebase')"}},
  {"type":"execute","stmt":{"sql":"SELECT body FROM notes WHERE id = 1"}},
  {"type":"close"}
]}
JSON
```

The SELECT result contains `{"type":"text","value":"hello from limebase"}`. Press Ctrl-C in Terminal 1 to stop the server. Paste its startup block again to reopen the same database. Keep both the objects directory and the key to recover the data.

## Rust dependencies

We prefer Rust implementations when they offer comparable durability, security, performance and maintenance costs. For S3 and R2 we use Apache's `object_store`. Its create-only writes ensure that just one writer can claim a given commit slot. [S3 client choices](docs/storage-format.md#s3-client-choices)

The SQL engine, database-page encryption and Hrana server use Rust. On Linux, the pinned Turso 0.8.4 bindings also compile SimSIMD's C vector routines. The default `s3` Cargo feature adds `ring`, which compiles C and assembly for S3/R2 signing and TLS. The local quickstart omits that feature. An embedding application supplying its own object store can likewise set `default-features = false` on its `limebase` dependency.

In a separate Linux build, Turso 0.9.0-pre.6 with SIMD disabled built and tested the local CLI with both C and C++ compilers disabled. That engine read the frozen format-1 and format-2 histories. Turso 0.8.4 also recovered and extended fresh checkpoints and a WAL segment written by the prerelease. This experiment covered compatibility and recovery. Vector performance was unmeasured. [Turso crate features](https://docs.rs/crate/turso/0.9.0-pre.6/features)

## TODO

- [x] **Milestone 1 — durable SQL prototype.** Commit encrypted Turso data to an object store, then recover on empty local storage. Exercise explicit transactions, single-statement writes, rollback, competing commits and writer loss on both sides of publication.
- [x] Run a standalone, token-authenticated HTTP server from the unpublished CLI package. Test Turso and libSQL clients against a database created by the original v0 writer.
- [x] Exercise lost upload replies, throttling and storage outages through the S3 client for both formats on a local emulator.
- [x] Run the durability suite on live Cloudflare R2. Cover both formats with a conditional-write race, cold recovery and injected upload failures. Verify warm reads and checkpoint-index restarts against the same bucket.
- [x] Publish encrypted Turso WAL segments and periodic checkpoints. Test recovery across a format upgrade and measure commit latency, object requests and cold recovery on a local S3 emulator.
- [x] Reuse verified commit records, encrypted checkpoints and WAL segments across transactions in the same process. Check the next slot on each open so external commits become visible.
- [x] Resume the commit scan from a verified checkpoint using a disposable local index. Exercise restart with a missing, damaged or stale index.
- [x] Fetch verified checkpoint ranges on demand through Turso’s I/O interface for cold reads. Enable this with `--paged-checkpoints` or `Database::with_paged_checkpoints()`. [Recovery behavior](docs/storage-format.md#on-demand-checkpoint-reads)
- [x] Expose primary and read-replica roles in the library and make them configurable through the CLI. Stream published changes between nodes and resume each replica from its last applied position.
- [x] Publish ownership transfers in the same ordered log as commits. Fence former owners, drain healthy nodes and promote replacements after crashes.
- [x] Coalesce writes into group commits. Reclaim tracked losing uploads after verifying recovery from full-cluster loss.

Live AWS S3 qualification is deferred.

## How a commit becomes durable

Each transaction opens a private Turso database from its latest checkpoint and any published write-ahead log (WAL) segments. limebase injects a fresh `MemoryIO` with `Builder::with_io_impl()`. The caller supplies a stable object prefix and a 32-byte key. Turso encrypts database and WAL page contents. [Turso custom I/O](https://turso.tech/blog/turso-0.6.0)

1. Run SQL on the private connection. A single-statement write uses the same transaction path.
2. Execute Turso's local SQL `COMMIT`. Format 1 checkpoints every transaction. With incremental writes enabled, format 2 can publish just the new committed WAL frames. Large changes and periodic checkpoints publish a full encrypted image after the engine confirms its WAL checkpoint completed.
3. Upload the payload to a unique key. Create the next numbered publication record with `PutMode::Create`. It identifies the payload and its SHA-256 digest.
4. Return success once the record is published. A replacement verifies the latest checkpoint and each subsequent WAL segment, then lets Turso recover the transaction state using the database key.

The slot creation is the public commit point. A crash between payload upload and slot creation leaves an unreachable object. A crash after slot creation leaves a recoverable transaction, even if the client missed its reply. Save `tx.receipt()` before committing when this distinction matters. Compare it with `db.receipt_at(revision)` after reconnecting. A matching receipt confirms success, a different receipt means another transaction won, and an empty slot can still have a request in flight.

The first transaction on a new database handle scans numbered records from revision one or from a verified local checkpoint receipt. It fetches the latest checkpoint plus its WAL tail. Later transactions resume from the last verified revision and reuse cached encrypted bytes. A warm read that fits in the cache needs one GET to check for a new commit. Each open transaction keeps its own snapshot. Use a dedicated prefix on a strongly consistent store with atomic create-only writes. Keep its objects immutable and retain the encryption key outside the bucket. Commit metadata, including revision numbers and digests, is visible to bucket readers. SQL transaction boundaries are owned by `begin`, `commit` and `rollback`.

To enable incremental writes, upgrade every process that opens the prefix, then use `serve --incremental` or `Database::with_incremental_writes()`. The next successful write publishes format 2. Compatible writers continue that format across restarts, and older binaries reject it. Existing objects keep their original names and bytes. A fresh prefix or a format-1 database uses format 1 by default. [Storage formats and measurements](docs/storage-format.md)

## Primary and replicas

Set `LIMEBASE_ENCRYPTION_KEY` and the database prefix identically on all nodes. Give each replica its own local data directory. Set `LIMEBASE_REPLICATION_TOKEN` on the primary and replicas to authorize the change feed. Each server uses `LIMEBASE_AUTH_TOKEN` for its SQL clients. Use HTTPS across hosts.

```sh
# Primary, with the bucket configured through AWS environment variables
limebase serve --s3 --prefix databases/notes --promote-from unowned --handoff-on-shutdown

# Replica, on a separate host
limebase serve --replica-of https://primary.example.com --data-dir ./notes-replica --prefix databases/notes
```

Use `--promote-from unowned` once to activate ownership. On restart, attach the existing epoch. For planned handoff, stop the old primary gracefully and pass the successor epoch to its replacement. For crash recovery, read the current epoch from the bucket and promote explicitly. A replica may lag, so promotion always starts from the authoritative store. [Ownership protocol and commands](docs/storage-format.md#format-3-and-writer-ownership)

## Group commit and cleanup

An embedded host can share a `GroupWriter` among concurrent callers on a Tokio runtime. Set a maximum group size and a batching window. Submit single INSERT, UPDATE or DELETE statements. All statements in a group share one SQL transaction, one publication and one receipt. If any statement fails, the entire group rolls back. An interrupted publication returns the receipt for reconciliation with `Database::receipt_at`. Independent interactive transactions still use `Database::begin`.

To track abandoned payloads, enable `Database::with_cleanup_tracking()` or start the primary with `--track-uploads`. Preview with `limebase cleanup --s3 --prefix databases/notes`, then repeat with `--apply` to delete proven losers. Cleanup preserves every published revision and all uploads that could still win their slots. [Cleanup protocol](docs/storage-format.md#unreachable-uploads)

## Server configuration and SDKs

The CLI accepts a 32-byte encryption key in standard padded Base64 or 64-digit hex. Rotating the bearer token only changes client access.

The server listens on `http://127.0.0.1:8080` and serves the prefix `databases/main` by default. Use `--listen` and `--prefix` to select another address or database. Terminate TLS at your reverse proxy when serving remote clients.

**Run the demo on S3 or R2.** Export `AWS_BUCKET`, `AWS_REGION`, `AWS_ACCESS_KEY_ID`, and `AWS_SECRET_ACCESS_KEY` for a test bucket. For R2, set `AWS_REGION=auto` and `AWS_ENDPOINT` to the S3 API endpoint shown for your bucket. Stop the local server and run the following from the repository root. It starts a separate demo at the `databases/quickstart` prefix using the keys from Terminal 1. The same curl example works against it.

```sh
LIMEBASE_AUTH_TOKEN="$(cat .limebase-demo/token)" \
LIMEBASE_ENCRYPTION_KEY="$(cat .limebase-demo/key)" \
cargo run --locked -p limebase-cli -- serve --s3 --incremental --prefix databases/quickstart \
  --checkpoint-index .limebase-demo/index
```

To reopen an existing database, supply its exact bucket, prefix, and original encryption key. The server retains up to 16 MiB of verified payloads in memory by default. Set `--read-cache-bytes` to change the budget. Embedded applications can call `Database::with_read_cache_bytes()`. A budget of zero keeps just the commit metadata.

The optional `--checkpoint-index DIRECTORY` saves one 56-byte file per prefix on local disk. Embedded applications can use `Database::with_checkpoint_index(directory)`. A restarted server checks the saved checkpoint receipt against the bucket, then reads newer commits. A replacement can recover with an empty directory. [Restart behavior and request counts](docs/storage-format.md#local-checkpoint-index)

To use the Node.js SDK, install `@libsql/client` in your application and export its bearer token. For the local quickstart, run `export LIMEBASE_AUTH_TOKEN="$(cat .limebase-demo/token)"` from the repository root before starting the client.

```js
import { createClient } from "@libsql/client";

const db = createClient({
  url: "http://127.0.0.1:8080",
  authToken: process.env.LIMEBASE_AUTH_TOKEN,
});
await db.execute("CREATE TABLE IF NOT EXISTS notes(body TEXT)");
await db.execute({ sql: "INSERT INTO notes(body) VALUES (?)", args: ["first note"] });
console.log((await db.execute("SELECT body FROM notes")).rows);
db.close();
```

`@tursodatabase/serverless` also accepts this URL and token with `connect({ url, authToken })`. The CLI implements the JSON HTTP pipelines at `/v2/pipeline` and `/v3/pipeline`, plus the NDJSON cursor response at `/v3/cursor`. It supports parameterized queries, persistent schema and data changes, batches and interactive transactions. Idle transaction sessions expire after 30 seconds. Cursor responses currently buffer the result in memory. WebSockets, protobuf, savepoints, session settings and offline sync are outside this prototype.

Run the end-to-end tests from the repository root:

```sh
cargo build --locked -p limebase-cli
(cd e2e && bun install --frozen-lockfile && bun test)
```

## Testing

Run `cargo test --locked --workspace` for the in-memory, compatibility and filesystem-backed tests. The crash test exits a writer subprocess, removes its scratch directory and opens the same object prefix on a fresh connection.

For the S3 round-trip and failure tests, configure `AWS_BUCKET`, `AWS_REGION` and credentials for a test bucket. Set `AWS_ENDPOINT` for R2 or an emulator and `AWS_ALLOW_HTTP=true` for a local HTTP emulator. The tests write to fresh prefixes under `limebase-tests/` and retain those objects for inspection.

RustFS can run the S3 suite locally. [Setup and loopback measurements](docs/rustfs-testing.md)

```sh
cargo test --locked -p limebase --lib tests::s3_ -- --ignored
```

## License

[MIT](https://github.com/lilienblum/limebase/blob/v0/LICENSE)
