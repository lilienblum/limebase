# HaQLite shopping benchmark

The [runner](haqlite.ts) sends the [shared workload](commerce.ts) to the upstream HaQLite server's native Hrana v2 endpoint. The client and one elected SingleWriter leader run on the same machine. The server uses an S3 lease in the configured APAC R2 bucket and its default Continuous mode, which ships the WAL in the background on a one-second interval. A successful checkout means that SQLite committed locally. The server opens a SQLite connection for each Hrana session. The measured HTTP sessions used SQLite 3.49.1 in WAL mode with `synchronous=FULL` and a 1,000-frame auto-checkpoint. The runner queries these settings on each run. [Server configuration](https://github.com/russellromney/haqlite/blob/db6db54b555a56c7352a5c9d57f1b998da05d199/src/serve.rs#L67-L75) · [Hrana connection setup](https://github.com/russellromney/haqlite/blob/db6db54b555a56c7352a5c9d57f1b998da05d199/src/hrana.rs#L58-L93)

## Build and run

HaQLite's source workspace refers to three sibling checkouts. These revisions reproduce the release build with the committed lockfile. Run the commands from the Limebase repository root. Git and Cargo require access to the upstream repositories.

```sh
bench_source=$(mktemp -d)
for project in haqlite hadb walrust turbolite; do
  git clone --quiet "https://github.com/russellromney/$project.git" "$bench_source/$project"
done
git -C "$bench_source/haqlite" checkout --quiet db6db54b555a56c7352a5c9d57f1b998da05d199
git -C "$bench_source/hadb" checkout --quiet c5773c1970463b2be4bf0d8187e544667faf1069
git -C "$bench_source/walrust" checkout --quiet e556bd5b7679851baa0efd6ea80838405f08e7a5
git -C "$bench_source/turbolite" checkout --quiet 79b38c51bf2c941a5fb10f8aeec96bd9305b9f04
(cd "$bench_source/haqlite" && CARGO_NET_GIT_FETCH_WITH_CLI=true RUSTC_WRAPPER= CARGO_TARGET_DIR="$bench_source/target" cargo build --locked --release -p haqlite --bin haqlite)
export HAQLITE_BENCH_BINARY="$bench_source/target/release/haqlite"
bun install --cwd e2e --frozen-lockfile
bun test ./e2e/bench/haqlite.ts
```

Use the same `LIMEBASE_STORAGE_*` environment settings as the [R2 suite](../../docs/rustfs-testing.md). The runner generates a dedicated WAL prefix, database name, lease key and bearer token. It removes the temporary databases and remote objects on exit. Upstream's server binds its SQL and forwarding ports to all interfaces and requires the generated token. [Upstream lease handling](https://github.com/russellromney/haqlite/blob/db6db54b555a56c7352a5c9d57f1b998da05d199/src/serve.rs#L128-L147)

## Restore verification

After the client verifies the live data, the leader remains online while the runner calls `haqlite restore` up to five times. Each attempt writes to a new file. The runner checks SQLite integrity and compares every row in all four tables with the live database. Failed attempts are spaced 1.5 seconds apart. Timings exclude restore work. The runner reports client measurements and each restore outcome, then fails the test if all five copies fail validation.

In the November 28 APAC R2 run, the live database passed verification for 216 checkouts. The first restored file (TXID 2) lacked the benchmark tables. Four subsequent restores (TXID 3) produced byte-identical files that raised `database disk image is malformed` during `PRAGMA integrity_check`. The server also logged a nonnumeric lease ETag and cleared its fence. A second three-round run also passed the live checks and failed all five restore comparisons. The cause of the restore failures remains unverified.
