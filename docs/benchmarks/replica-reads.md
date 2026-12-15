# Replica read benchmarks

How much does it cost to populate a sparse cache, and when does a second open pay it back? The benchmark measures these phases separately. It also measures how long an archive reader waits when it installs a full native checkpoint before serving reads.

## Reproduce a run

Use **Actions → OLTP benchmarks → Run workflow** on the revision to measure. Pull requests touching the harness or the CLI listener also run the suite. Each job builds release binaries, runs all trials sequentially on one Ubuntu runner and saves the summary, raw samples, control CSVs, host details and binary hashes in the job artifact.

For the same suite locally on x86-64 Linux, use an unprivileged account and a new output directory. Set `TMPDIR` to a local disk if the default temporary directory uses tmpfs.

```sh
mise install
mise exec -- bash scripts/benchmarks.sh "$PWD/target/measurements"
```

The workflow compares two release servers built from the same revision in a separate target directory. Only the experimental build uses `--cfg bench_tcp_nodelay` to set `TCP_NODELAY` on accepted connections. Small HTTP cursor chunks can otherwise wait for a delayed acknowledgment. This switch affects replication traffic too. Check write latency and catch-up before considering a default change. Ordinary and all-feature builds retain the stock socket settings.

The script fetches checksum-pinned sqld 0.24.32 and PostgreSQL 18.7 archives in a temporary directory. It never needs cloud storage credentials. For a quick replica-only check with Rust, run one pair per condition.

```sh
cargo run --locked --release -p limebase --no-default-features --features http --example replica_reads -- 1
```

## What changes between trials

The paged and native fixtures each contain 32,768 orders with a deterministic price and a 1 KiB blob. Every comparison within a fixture uses one encrypted checkpoint and the same commit receipt. Eight readers pin a consistent view, fetch by primary key and verify the ID, price, blob and end of the result. Any mismatch or read failure stops the run.

- **Bypass** uses the paged replica. A test store reports misses and discards writes only under the disposable range prefix. The normal lookup, fallback, verification and in-memory caching still run. Durable seed records always reach disk.
- **Sparse** uses the same paged reader with its normal filesystem range cache. Background warmup is disabled in both arms to isolate demand reads.
- **Cold** opens the native archive using authenticated range GETs on demand.
- **Disk** adds a benchmark-only filesystem cache to Cold. It stores each fetched encrypted range and its authentication tag under the immutable checkpoint part name and byte offsets. The regular native reader verifies the bytes on every fetch. It writes through synchronously and keeps all ranges from this single fixture. It has no eviction or background downloads.
- **Installed** waits for a full native refresh on the first open. On reopen the harness requires zero successful origin GETs.

Each arm starts in its own empty directory. After the first pass the harness drops the readers, reopens that directory with new database handles and repeats the same key sequence. The process and OS page cache remain warm. Each pair shifts the sequence. Odd pairs run Bypass then Sparse, or Cold then Disk. Even pairs reverse these orders. Installed runs last as a separate control.

The origin is in memory. A second series adds a 10 ms timer before each non-HEAD GET, including metadata reads. Listing, bandwidth, connection limits, transport retries and real object-store jitter are outside this simulation. Compare modes within one backend and delay on the same runner. A comparison between the paged and native engines changes more than caching.

## Interpret the artifact

- `replicas.jsonl` records one row per arm and phase. Startup includes replica open, optional install, opening all eight readers and checking one lookup. The timed interval covers 256 additional dispersed reads. Counts include startup except for `timed_gets`. Bytes count successful origin GET payloads. Put attempts include discarded writes.
- The report takes the median of eight per-trial measurements. Percentiles use nearest rank on individual request latency. P99 is descriptive with this sample size. The paired p95 gain is the median of `100 × (1 − B/A)` across matched pairs. A slower empty pass can outweigh a fast reopen. The session table sums startup and elapsed time for both passes within each pair before comparing them.
- `paired.csv` and `paired-writes.csv` compare stock and experimental servers on loopback. Eight pairs alternate which binary runs first. Each uses eight clients with 16 rows per request. Buffered reads use 2,048 warmup and 16,384 timed requests. The streaming SDK `all()` path uses 128 and 512 to bound the cost of delayed TCP acknowledgments. Two-node writes use 512 and 4,096 transactions and check the ledger, replica receipt and archive progress. The catch-up table reports the median wait from the last acknowledgment until each destination reaches the final revision. Each trial contributes a single observation per destination. These waits depend on the phase of the background workers and the polling interval.
- `reads.csv`, `cluster.csv`, `postgres.csv` and `libsql.csv` use the [primary benchmark protocol](../../README.md#performance) on the stock server. The workflow passes `--short-cursor` to bound just the SDK `all()` control to 128 warmup and 512 timed requests. Other read controls retain 65,536 timed requests. The original command without that option still runs the full cursor trial. Compare Limebase with libSQL using the same HTTP client. The Turso SDK methods are separate Limebase rows. Embedded Turso avoids HTTP and PostgreSQL uses its native protocol. Encryption, flush methods and backup work differ. These three-trial controls describe the runner and do not measure the effect of the replica cache on the primary.

Treat a 10% median p95 improvement with at least seven wins in eight pairs as a reason to investigate. A median slowdown over 5% or two slowdowns of 10% or more in a protected workload argues against enabling a change by default. Hosted runners vary. Timing differences alone never fail CI. Verification failures and timeouts fail the run, with one exception. The standalone libSQL write control has stalled on Linux. If it exceeds three minutes, the job records `libsql-timeout.txt`, retains partial samples and excludes that entire control from comparisons. Completed sections remain in the artifact. Confirm candidate changes under representative storage latency, concurrent writes and replica refresh before changing production behavior.
