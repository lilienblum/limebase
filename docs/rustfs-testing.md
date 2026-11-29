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

| Command                         | Measurement                                                                                                                                                                                              |
| ------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `mise run bench s3`             | Application requests, concurrent load and recovery on two local Limebase processes with a disposable RustFS bucket.                                                                                      |
| `mise run bench aws`            | The same workload against the configured Amazon S3 test bucket. Run on a host in the bucket's region to measure regional latency.                                                                        |
| `mise run bench r2`             | The same workload against the configured Cloudflare R2 test bucket.                                                                                                                                      |
| `mise run bench rates`          | Point reads and locally acknowledged updates on a standalone database and a writer backed up to RustFS. Measures warm throughput, first SQL after a retained-drive restart, and launch-to-response time. |
| `mise run bench commerce-local` | Catalog browse, customer order history, two-item checkout, and a mixed workload on a standalone database and a fixed writer backed up to RustFS.                                                         |
| `mise run bench commerce-r2`    | The same shopping workload on a fixed writer backed up to Cloudflare R2, including recovery from the archive.                                                                                            |
| `mise run bench commerce-fixed` | Compares standalone writes with the fixed writer while the replica and archive are connected or offline. Verifies the replica ledger after catch-up.                                                     |
| `mise run bench cold`           | Process launch to the first verified indexed replica row, plus storage requests and transferred bytes across 30 empty-disk replacements on RustFS.                                                       |
| `mise run bench sustained`      | Eight clients placing indexed orders through a follower while two clients read recent orders on that replica.                                                                                            |

For a Turso Cloud or libSQL HTTP comparison, set `COMMERCE_URL` to the database URL and `COMMERCE_TOKEN` if it requires authentication, then run `bun e2e/bench/commerce.ts`. The driver creates uniquely named tables, verifies the ledger and drops the tables. The TurboLite and HaQLite adapters run the same shopping driver. [Shopping driver](../e2e/bench/commerce.ts) · [TurboLite setup](../e2e/bench/turbolite.md) · [HaQLite setup](../e2e/bench/haqlite.md)

Each of the three application rounds in `s3`, `aws` and `r2` starts a fresh release cluster and seeds 2,048 users with eight paid orders each. One client sends four parameterized SQL requests to the leader for each selected user. The reads fetch the profile by primary key and join it to the five most recent orders using an index on `orders(user_id, id DESC)`. The writes update the display name and insert a pending order. Reads run before writes, and each operation runs first in its pair half the time. [SQL and fixture](../e2e/bench/scenario.ts)

Each round visits five users for warm-up and 100 more for measurement. The harness reports nearest-rank p50 and p95 across all 300 timed HTTP round trips per operation. Timings include reading and decoding the response. Both writes must return a commit revision. [Application workload](../e2e/bench/workload.ts)

The remaining phases measure forwarded writes, replica reads, and 32-row updates. Separate ten-second windows run eight clients reading loyalty points, updating one shared user's points, or updating one user per client. Writers retry `SQLITE_BUSY`. The harness kills the writer, checks that forwarding pauses, restarts the retained writer, then waits for its archive and explicitly restores an empty-disk replacement at the same address. It checks the recovered names, new order details, and loyalty points against acknowledged writes. [Benchmark implementation](../e2e/bench/workload.ts)

The sustained workload defaults to one minute and one order per transaction. It measures write latency through the final acknowledgement, including busy retries. It verifies that the follower applies the greatest acknowledged revision, waits for the archive, kills both servers, restores a fresh writer disk from the archive, and checks every new order’s ID, customer, amount, and status. It then runs `PRAGMA integrity_check` on the recovered database. The report includes commits per second, verified orders per second, p99 latency, and ten-second commit counts. [Sustained workload](../e2e/bench/sustained.ts)

```sh
LIMEBASE_BENCH_SECONDS=300 mise run bench sustained
LIMEBASE_BENCH_ORDERS_PER_TRANSACTION=8 mise run bench sustained
```

### Fixed writer with asynchronous backup

On build `cbe3e57`, 16 shoppers submitted 12,288 two-item orders per deployment in three rounds. Clients connected directly to the writer over loopback. The database processes and Docker RustFS shared one arm64 Mac and SSD. Timings cover the transaction through local acknowledgment. All runs verified the ledger and recorded zero busy retries.

| Deployment                                   | Orders/s | Write p95 |
| -------------------------------------------- | -------: | --------: |
| Standalone local disk                        |    814.4 |  37.89 ms |
| Writer with a connected replica and archive  |    538.1 |  45.86 ms |
| Writer with replica and archive disconnected |    939.6 |  25.08 ms |
| PostgreSQL 18.7 local primary, earlier run   |  1,920.3 |  11.85 ms |

The PostgreSQL comparison used the same host and workload with 16 pooled sessions, plaintext storage and no standby. Each acknowledgment waited for the local WAL flush with `fsync=on`, `full_page_writes=on`, `synchronous_commit=on`, and `wal_sync_method=fsync_writethrough`. Limebase encrypted its journal.

At the last timed commit, revision 12,310, the connected archive was at 3,696 and the replica had applied 1,922. After verifying the local ledger, the archive took 35.2 seconds and the replica journal 69.3 seconds to catch up. Both stayed at revision 1 during the disconnected run. After reconnection the archive caught up in 54.7 seconds and the replica journal in 83.5 seconds. The test required the replica’s own applied revision before comparing every row in all four tables. Writes already acknowledged on a permanently lost writer disk can fall in this recovery window. [Measurements by round](benchmarks/fixed-roles-2026-11-29.csv) · [Shopping workload and verification](../e2e/bench/commerce-fixed.ts)

The `mise run e2e fixed-r2` drill blocks R2 during a payment, restores connectivity and waits for the archive to include the payment. It kills the writer and verifies both ledger entries on an empty replacement disk. [R2 recovery drill](../e2e/fixed-r2.ts)

### Many named archives and cold indexed reads

One server initialized 100 named writer databases against one local RustFS bucket. The gateway counted 1,300 startup requests, including the ownership checks, and zero requests during the next 11 idle seconds. When the gateway blocked one database's prefix, a second database continued to archive writes. After reconnection, the first database archived 48 pending transactions in four commit PUTs and four signed confirmation PUTs. [100-database archive drill](../e2e/archive-scale.test.ts)

Thirty release processes on an arm64 Mac each opened an empty replica disk with the writer stopped. Each requested one primary-key row at the archived revision of a 4,096-row catalog. RustFS 1.0.7 ran in local Docker over HTTP. Process launch to first row took **227 ms p50 and 375 ms p95**, including retries of startup HTTP 503 responses. The successful HTTP request took **53 ms p50 and 81 ms p95**. Each trial read 233,932 bytes across 30 bucket requests by the time the row arrived. SQL accounted for 16 serial requests, 223,846 bytes, two of the five checkpoint index blocks and four image ranges from the 35,672,064-byte checkpoint. Remote bucket latency adds to these sequential requests. [Cold indexed-read benchmark](../e2e/bench/cold.ts) · [Request attribution](../e2e/bench/cold-trace.ts)

In a separate 100-process drill, the 99 replicas read their local rows and blob digests while the writer and backup were offline. After the writer restarted on its disk, all 99 resumed from the acknowledged receipt and all 100 nodes applied the next commit. Two instrumented runs passed. An earlier run saw unexpected reconnects under backpressure, and its logs did not establish the cause. [Stream and restart drill](../e2e/cluster-scale.ts)

### Memory at 100 database subscriptions

Two separate release processes on an arm64 Mac mounted and caught up the same 100 databases before the measurement. Activating all 100 idle replication subscriptions on one HTTP/2 connection increased live Rust allocations by **0.33 MiB on the writer** and **0.21 MiB on the replica**. Process RSS increased by 0.33 MiB and 0.30 MiB respectively.

| State                               | Writer live Rust heap | Replica live Rust heap |
| ----------------------------------- | --------------------: | ---------------------: |
| 100 databases mounted, 0 streams    |              5.80 MiB |               7.07 MiB |
| 1 stream                            |              5.81 MiB |               7.09 MiB |
| 100 streams                         |              6.13 MiB |               7.28 MiB |
| After one 4 KiB insert per database |             38.23 MiB |               9.46 MiB |

After the inserts, process RSS was 71.42 MiB on the writer and 30.73 MiB on the replica. An additional 2 MiB insert in one database added 8.84 MiB of live writer allocations and 0.05 MiB on the replica. The test read the replicated row back. The write-phase figures include SQL execution, archive work, and replication buffers. The diagnostic allocator counts requested Rust allocations, while RSS includes native allocations and memory the allocator retains. Run `python3 e2e/bench/stream-memory.py` to reproduce on macOS or Linux. [Benchmark driver](../e2e/bench/stream-memory.py) · [Instrumented endpoints](../limebase-server/examples/stream_memory.rs)
