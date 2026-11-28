# Tests and benchmarks

Run commands from the repository root. Mise supplies the pinned Rust, Bun, and SQLite toolchain. The local storage tests and cluster benchmarks start a disposable RustFS container and require a running Docker engine. [Task definitions](../mise.toml)

## Run the tests

| Command               | What it checks                                                                                                                             |
| --------------------- | ------------------------------------------------------------------------------------------------------------------------------------------ |
| `mise run test`       | Formatting, Clippy, TypeScript, Rust workspace tests, HTTP requests, and the filesystem and RustFS end-to-end suites.                      |
| `mise run e2e rustfs` | S3-compatible publication, failure recovery, failover, replica reads, and SQLite transfers on local RustFS.                                |
| `mise run e2e scale`  | A 100-process local cluster. Pauses and interrupts replica streams, kills the leader, and verifies data across all members after takeover. |
| `mise run e2e s3`     | Storage and cluster scenarios against an existing Amazon S3 bucket.                                                                        |
| `mise run e2e r2`     | The cloud storage scenarios against an existing Cloudflare R2 bucket.                                                                      |

For a focused Rust check, run `cargo test --locked --workspace --test http_service` for the Axum and Hyper embedding paths or `bun test ./e2e/sqlite-file.test.ts` for checkpoint and patch export. [Embedding tests](../limebase/tests/http_service.rs) · [SQLite file tests](../e2e/sqlite-file.test.ts)

### Cloud test settings

The cloud suites require `LIMEBASE_STORAGE_BUCKET`, `LIMEBASE_STORAGE_ACCESS_KEY_ID`, and `LIMEBASE_STORAGE_SECRET_ACCESS_KEY`. Set `LIMEBASE_STORAGE_SESSION_TOKEN` for temporary credentials. Set `LIMEBASE_STORAGE_REGION` to your bucket’s signing region. The harness defaults to `us-east-1` for S3 and `auto` for R2. R2 also requires `LIMEBASE_STORAGE_ENDPOINT` pointing to the account’s HTTPS S3 endpoint. The CLI and the harness use the same names for custom endpoints and addressing. [Storage settings](../README.md#object-storage)

Use a test bucket. The suites print a unique `limebase-e2e/<uuid>/` or `limebase-bench/<uuid>/` prefix and clean it up on completion. Credentials need bucket listing, object reads, writes and deletes, and multipart listing and abort permissions. The S3 suite also lists and deletes object versions and delete markers. If a run is killed during teardown, its printed prefix identifies the remaining objects. [Cloud test harness](../e2e/storage.ts)

## Run a benchmark

| Command                    | Measurement                                                                                                                                                                        |
| -------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `mise run bench s3`        | Application requests, concurrent load, failover, and recovery on two local Limebase processes with a disposable RustFS bucket.                                                     |
| `mise run bench aws`       | The same workload against the configured Amazon S3 test bucket. Run on a host in the bucket's region to measure regional latency.                                                  |
| `mise run bench r2`        | The same workload against the configured Cloudflare R2 test bucket.                                                                                                                |
| `mise run bench rates`     | Independent point reads and durable updates on local storage and a RustFS leader. Measures warm throughput, first SQL after a retained-drive restart, and launch-to-response time. |
| `mise run bench cold`      | Process launch to the first verified indexed replica row, plus storage requests and transferred bytes across 30 empty-disk replacements on RustFS.                                 |
| `mise run bench sustained` | Eight clients placing indexed orders through a follower while two clients read recent orders on that replica.                                                                      |

Each of the three application rounds starts a fresh release cluster and seeds 2,048 users with eight paid orders each. One client sends four parameterized SQL requests to the leader for each selected user. The reads fetch the profile by primary key and join it to the five most recent orders using an index on `orders(user_id, id DESC)`. The writes update the display name and insert a pending order. Reads run before writes, and each operation runs first in its pair half the time. [SQL and fixture](../e2e/bench/scenario.ts)

Each round visits five users for warm-up and 100 more for measurement. The README reports nearest-rank p50 and p95 across all 300 timed HTTP round trips per operation. Timings include reading and decoding the response. Both writes must return a commit revision. [Local results](../README.md#performance)

The remaining phases measure forwarded writes, replica reads, and 32-row updates. Separate ten-second windows run eight clients reading loyalty points, updating one shared user's points, or updating one user per client. Writers retry `SQLITE_BUSY`. The harness kills the leader, writes through the surviving peer, then starts a replacement with an empty disk. It checks the recovered names, new order details, and loyalty points against acknowledged writes. [Benchmark implementation](../e2e/bench/workload.ts)

The sustained workload defaults to one minute and one order per transaction. It measures write latency through the final acknowledgement, including busy retries. It verifies that the follower applies the greatest acknowledged revision, kills both servers, starts an empty-disk replacement, and checks every new order’s ID, customer, amount, and status. It then runs `PRAGMA integrity_check` on the recovered database. The report includes commits per second, verified orders per second, p99 latency, and ten-second commit counts. [Sustained workload](../e2e/bench/sustained.ts)

```sh
LIMEBASE_BENCH_SECONDS=300 mise run bench sustained
LIMEBASE_BENCH_ORDERS_PER_TRANSACTION=8 mise run bench sustained
```

### Retained-drive throughput

`mise run bench rates` uses the default SQL HTTP endpoint of a standalone server and a single elected bucket leader. Each point read looks up one user by primary key. Each write increments one user's loyalty points in its own autocommit request. The clients check each returned row, changed-row count and write revision.

Cold samples alternate reads and writes across fresh processes. For each operation, the harness kills the previous process, retains the drive and measures both launch-to-response time and first SQL time after the listener or bucket leader is ready. The cold rate is the number of first requests divided by their total SQL response time. The operating system and object store keep their caches.

Hot rates divide completions by elapsed wall time across three ten-second windows per operation, including the drain of in-flight requests. Eight closed-loop clients each own one write key. After a final forced restart, the harness compares all eight persisted counters with the acknowledged updates and runs `PRAGMA integrity_check`. The Apple Silicon workspace build uses runtime ARM crypto detection. Applications embedding the Rust crate supply their own Cargo build flags. [Benchmark workload](../e2e/bench/rates.ts) · [Workspace build flags](../.cargo/config.toml)

### Local results for small commits

The one-minute order workload compared commit `0ba4274` and the updated release consecutively on the same machine. Throughput went from 37.3 to 99.4 individually acknowledged orders/s. Write p95 fell from 270 to 110 ms and p99 from 303 to 146 ms. Both runs recovered every order from an empty disk.

With eight orders per transaction, the updated build committed 64.0 transactions/s and recovered all 30,744 orders, or 511.6 orders/s. Transaction latency was 176 ms at p95 and 208 ms at p99. Each eight-order insertion shared one atomic database commit and one acknowledgement.

On November 28, 2026, the prior MVCC build (`0ba4274`) and the updated build each ran three application rounds on the same machine. Eight clients updating independent rows went from 45 to 119 durable commits/s. Client p95 including retries fell from 211 to 82 ms. The final build acknowledged the first write after a leader kill in 5.91–5.93 s in all three rounds. Updating a shared row reached 117 commits/s, with 5.2% of attempts returning a retryable busy response. In a separate 96-write trace, a single-row update went from a 64 KiB patch, an upload intent and a commit slot to a single commit slot of about 12 KiB.

A five-minute write-heavy run on November 28, 2026, overlapped the local correctness suite. Eight clients committed 28,041 individual orders at 93.4 commits/s. Write p95 was 137 ms and p99 was 180 ms. The two replica readers completed 5,868 reads with a p95 of 1.7 ms. Ten-second write counts ranged from 768 to 1,076. The run recorded zero retries or errors. After the final acknowledgement, the harness confirmed the follower had applied the last revision and read the last order in 15 ms. After both nodes lost their disks, the replacement started and verified all 28,041 orders in 6.61 s. The recovered database passed `PRAGMA integrity_check`.

In a separate traced leader kill, recovery from a stale SQL cursor fetched 3,633 existing commit records before the first new write, taking 8.21 s with a durable tip of 1,956. Starting takeover from the verified recovery index reduced that to 39 existing commit records and 6.11 s with a tip of 2,559. The configured election waits for six seconds of silence. [Takeover implementation](../limebase/src/cluster_lease.rs)

A local proxy added a fixed delay to every RustFS response to measure how much one database depends on storage latency. Eight writers updating independent rows completed 120 durable writes per condition. With zero added delay they reached 117 commits/s at 81 ms p95. Adding 4 ms per response reduced throughput to 45 commits/s at 213 ms p95. Adding 12 ms reduced it to 24 commits/s at 380 ms p95. The writer verifies the cluster lease and conditionally publishes a numbered slot before acknowledgement. Regional S3 and R2 have their own latency distributions.

### Results after the durability and recovery fixes

Two consecutive one-minute release runs used eight writers, two replica readers and a fresh local RustFS bucket per run. Commit `c6999ff` sustained 100.8 individual commits/s with a write p95 of 109 ms and p99 of 151 ms. With background recovery indexing, the same workload sustained 107.5 commits/s with a p95 of 100 ms and p99 of 125 ms. Both runs recovered every acknowledged order on an empty disk and passed SQLite's integrity check.

Over five minutes, the updated release sustained 100.2 commits/s with 112 ms write p95, 146 ms write p99 and 1.7 ms replica-read p95. The run recorded zero busy retries and zero errors. After killing both servers, an empty-disk node verified all 30,068 acknowledged orders in 6.61 s and passed the integrity check. A focused test build overlapped about 20 seconds near the beginning of this run. [Sustained workload](../e2e/bench/sustained.ts)

In a separate probe with 4 ms added to commit reads, the first strong SQL read after 96 updates went from 603 ms to 14–17 ms. It fetched one existing slot and checked for a successor. Both the triggering write and the next write finished while the probe held an index upload open for 300 ms. [Read and index regression tests](../e2e/rustfs.test.ts)

Before group commit, the standalone local-directory backend flushed each small commit file and its directory before acknowledgement. On this Mac, eight clients updating independent rows reached 87.6 commits/s at 100 ms p95 over 96 writes. The previous release reached 562 commits/s in the same test and could acknowledge before the data and directory entry reached stable storage. [Local publication](../limebase/src/local_publication.rs)
