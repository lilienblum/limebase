# Tests and benchmarks

Run commands from the repository root. Mise supplies the pinned Rust, Bun, and SQLite toolchain. The local storage tests and cluster benchmarks start a disposable RustFS container and require a running Docker engine. [Task definitions](../mise.toml)

## Run the tests

| Command                 | What it checks                                                                                                                                                   |
| ----------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `mise run test`         | Formatting, Clippy, TypeScript, Rust workspace tests, HTTP requests, and the filesystem and RustFS end-to-end suites.                                            |
| `mise run e2e rustfs`   | S3-compatible publication, recovery, and SQLite transfers on local RustFS.                                                                                       |
| `mise run e2e scale`    | A 100-process local cluster. Pauses and interrupts replica streams, kills the leader, and verifies data across all members after a retained-disk writer restart. |
| `mise run e2e s3`       | Storage and cluster scenarios against an existing Amazon S3 bucket.                                                                                              |
| `mise run e2e r2`       | The cloud storage scenarios against an existing Cloudflare R2 bucket.                                                                                            |
| `mise run e2e fixed-r2` | Commits a named database transaction with R2 blocked, then verifies the ledger on a fresh writer disk after backup to real R2.                                   |

For a focused Rust check, run `cargo test --locked --workspace --test http_service` for the Axum and Hyper embedding paths or `bun test ./e2e/sqlite-file.test.ts` for checkpoint and patch export. [Embedding tests](../limebase/tests/http_service.rs) · [SQLite file tests](../e2e/sqlite-file.test.ts)

### Cloud test settings

The cloud suites require `LIMEBASE_STORAGE_BUCKET`, `LIMEBASE_STORAGE_ACCESS_KEY_ID`, and `LIMEBASE_STORAGE_SECRET_ACCESS_KEY`. Set `LIMEBASE_STORAGE_SESSION_TOKEN` for temporary credentials. Set `LIMEBASE_STORAGE_REGION` to your bucket’s signing region. The harness defaults to `us-east-1` for S3 and `auto` for R2. R2 also requires `LIMEBASE_STORAGE_ENDPOINT` pointing to the account’s HTTPS S3 endpoint. The CLI and the harness use the same names for custom endpoints and addressing. [Storage settings](../README.md#object-storage)

Use a test bucket. The suites print a unique `limebase-e2e/<uuid>/` or `limebase-bench/<uuid>/` prefix and clean it up on completion. Credentials need bucket listing, object reads, writes and deletes, and multipart listing and abort permissions. The S3 suite also lists and deletes object versions and delete markers. If a run is killed during teardown, its printed prefix identifies the remaining objects. [Cloud test harness](../e2e/storage.ts)

## Run a benchmark

| Command                         | Measurement                                                                                                                                                                        |
| ------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `mise run bench s3`             | Application requests, concurrent load and recovery on two local Limebase processes with a disposable RustFS bucket.                                                                |
| `mise run bench aws`            | The same workload against the configured Amazon S3 test bucket. Run on a host in the bucket's region to measure regional latency.                                                  |
| `mise run bench r2`             | The same workload against the configured Cloudflare R2 test bucket.                                                                                                                |
| `mise run bench rates`          | Independent point reads and durable updates on local storage and a RustFS leader. Measures warm throughput, first SQL after a retained-drive restart, and launch-to-response time. |
| `mise run bench commerce-local` | Catalog browse, customer order history, two-item checkout, and a mixed workload on local disk and an elected RustFS leader.                                                        |
| `mise run bench commerce-fixed` | Compares standalone writes with the fixed writer while the replica and archive are connected or offline. Verifies the replica ledger after catch-up.                               |
| `mise run bench cold`           | Process launch to the first verified indexed replica row, plus storage requests and transferred bytes across 30 empty-disk replacements on RustFS.                                 |
| `mise run bench sustained`      | Eight clients placing indexed orders through a follower while two clients read recent orders on that replica.                                                                      |

Each of the three application rounds starts a fresh release cluster and seeds 2,048 users with eight paid orders each. One client sends four parameterized SQL requests to the leader for each selected user. The reads fetch the profile by primary key and join it to the five most recent orders using an index on `orders(user_id, id DESC)`. The writes update the display name and insert a pending order. Reads run before writes, and each operation runs first in its pair half the time. [SQL and fixture](../e2e/bench/scenario.ts)

Each round visits five users for warm-up and 100 more for measurement. The harness reports nearest-rank p50 and p95 across all 300 timed HTTP round trips per operation. Timings include reading and decoding the response. Both writes must return a commit revision. [Application workload](../e2e/bench/workload.ts)

The remaining phases measure forwarded writes, replica reads, and 32-row updates. Separate ten-second windows run eight clients reading loyalty points, updating one shared user's points, or updating one user per client. Writers retry `SQLITE_BUSY`. The harness kills the writer, checks that forwarding pauses, restarts the retained writer, then waits for its archive before starting an empty-disk replacement at the same address. It checks the recovered names, new order details, and loyalty points against acknowledged writes. [Benchmark implementation](../e2e/bench/workload.ts)

The sustained workload defaults to one minute and one order per transaction. It measures write latency through the final acknowledgement, including busy retries. It verifies that the follower applies the greatest acknowledged revision, waits for the archive, kills both servers, starts an empty-disk replacement, and checks every new order’s ID, customer, amount, and status. It then runs `PRAGMA integrity_check` on the recovered database. The report includes commits per second, verified orders per second, p99 latency, and ten-second commit counts. [Sustained workload](../e2e/bench/sustained.ts)

```sh
LIMEBASE_BENCH_SECONDS=300 mise run bench sustained
LIMEBASE_BENCH_ORDERS_PER_TRANSACTION=8 mise run bench sustained
```

### Fixed writer with asynchronous backup

Sixteen concurrent shoppers on one Mac submitted 12,288 two-item orders per deployment in three rounds. The client entered at the writer with no injected latency. The writer, replica and Docker RustFS gateway shared one host and physical SSD. Some debug checks overlapped the run. Timing covers commits to the writer's local disk and excludes subsequent verification and backup catch-up.

| Deployment                                   | Orders/s | Write p95 |
| -------------------------------------------- | -------: | --------: |
| Standalone local disk                        |    800.5 |  31.77 ms |
| Fixed writer with a live archive and replica |    512.3 |  46.97 ms |
| Fixed writer with both disconnected          |    877.8 |  27.08 ms |
| PostgreSQL 18.7, local primary               |  1,920.3 |  11.85 ms |

PostgreSQL ran the same 12,288 orders after the Limebase workloads through a loopback HTTP adapter with 16 pooled sessions. Each order used one SQL transaction and waited for the primary's local WAL flush. PostgreSQL used `fsync=on`, `full_page_writes=on`, `synchronous_commit=on` and `wal_sync_method=fsync_writethrough` with plaintext storage and no standby. Limebase encrypted its journal. Every workload verified the ledger and completed without busy retries.

After the last timed commit (revision 12,310), the connected archive had reached 3,456 and the replica 1,951. After local ledger verification, the archive needed another 41.7 seconds and the replica 73.8 seconds. With both destinations disconnected, both stayed at revision 1. After reconnection the archive caught up in 72.7 seconds and the replica in 104.3 seconds. Each replica matched the writer across every row of customers, stock, orders and line items. The gaps reflect shared-disk contention and per-publication work in this test. A workload that continuously produces changes faster than these workers can copy them accumulates a growing recovery window. [Measurements by round](benchmarks/fixed-writer-2026-11-29.csv) · [Workload and ledger checks](../e2e/bench/commerce-fixed.ts)

A separate named-database drill used the test Cloudflare R2 bucket. It blocked the bucket during a payment, restored connectivity, waited for the archived revision, killed the writer, and checked both ledger entries on an empty replacement disk. The repeat drill after enabling per-database roles forwarded 76 requests and denied two during the simulated outage. The drill cleaned its unique test prefix. [Live R2 drill](../e2e/fixed-r2.ts)

### Many named archives and cold indexed reads

One server initialized 100 named writer databases against one local RustFS bucket. The gateway counted 1,200 startup requests, down from 1,900 before reusing the verified empty state. Both builds made zero bucket requests during the next 11 idle seconds. When the gateway blocked one database's prefix, a second database continued to archive writes. After reconnection, the first database archived 48 pending transactions in four commit PUTs and four signed confirmation PUTs. [100-database archive drill](../e2e/archive-scale.test.ts)

Thirty release processes on an arm64 Mac each opened an empty replica disk with the writer stopped. Each requested one primary-key row at the archived revision of a 4,096-row catalog. RustFS 1.0.7 ran in local Docker over HTTP. Process launch to first row took **227 ms p50 and 375 ms p95**, including retries of startup HTTP 503 responses. The successful HTTP request took **53 ms p50 and 81 ms p95**. Each trial read 233,932 bytes across 30 bucket requests by the time the row arrived. SQL accounted for 16 serial requests, 223,846 bytes, two of the five checkpoint index blocks and four image ranges from the 35,672,064-byte checkpoint. Remote bucket latency adds to these sequential requests. [Cold indexed-read benchmark](../e2e/bench/cold.ts) · [Request attribution](../e2e/bench/cold-trace.ts)

## Earlier measurements

The archived report contains the Turso Cloud, local libSQL and PostgreSQL comparisons, along with the old quorum and bucket-confirmed write benchmarks. Its deployment modes and recovery guarantees describe the revision measured. [Historical report and reproduction commands](https://github.com/lilienblum/limebase/blob/286bbcc175364f149fa6f9368fb9b6d4586f3ad2/docs/rustfs-testing.md#failure-drills-by-deployment-size)
