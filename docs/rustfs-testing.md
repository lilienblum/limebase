# Tests and benchmarks

Run commands from the repository root. Mise supplies the pinned Rust, Bun, and SQLite toolchain. The local storage tests and cluster benchmarks start a disposable RustFS container and require a running Docker engine. [Task definitions](../mise.toml)

## Run the tests

| Command                 | What it checks                                                                                                                                                    |
| ----------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `mise run test`         | Formatting, Clippy, TypeScript, Rust workspace tests, HTTP requests, and the filesystem and RustFS end-to-end suites.                                             |
| `mise run e2e rustfs`   | S3-compatible publication, recovery, and SQLite transfers on local RustFS.                                                                                        |
| `mise run e2e scale`    | A 100-process local cluster. Pauses and interrupts replica streams, kills the primary, and verifies data across all members after a retained-disk writer restart. |
| `mise run e2e s3`       | Storage and cluster scenarios against an existing Amazon S3 bucket.                                                                                               |
| `mise run e2e r2`       | The cloud storage scenarios against an existing Cloudflare R2 bucket.                                                                                             |
| `mise run e2e fixed-r2` | Commits a named database transaction with R2 blocked, then verifies the ledger on a fresh writer disk after backup to real R2.                                    |

For a focused Rust check, run `cargo test --locked --workspace --test http_service` for the Axum and Hyper embedding paths or `bun test ./e2e/sqlite-file.test.ts` for checkpoint and patch export. [Embedding tests](../limebase/tests/http_service.rs) · [SQLite file tests](../e2e/sqlite-file.test.ts)

### Cloud test settings

The cloud suites require `LIMEBASE_STORAGE_BUCKET`, `LIMEBASE_STORAGE_ACCESS_KEY_ID`, and `LIMEBASE_STORAGE_SECRET_ACCESS_KEY`. Set `LIMEBASE_STORAGE_SESSION_TOKEN` for temporary credentials. Set `LIMEBASE_STORAGE_REGION` to your bucket’s signing region. The harness defaults to `us-east-1` for S3 and `auto` for R2. R2 also requires `LIMEBASE_STORAGE_ENDPOINT` pointing to the account’s HTTPS S3 endpoint. The CLI and the harness use the same names for custom endpoints and addressing. [Storage settings](../README.md#object-storage)

Use a test bucket. The suites print a unique `limebase-e2e/<uuid>/` or `limebase-bench/<uuid>/` prefix and clean it up on completion. Credentials need bucket listing, object reads, writes and deletes, and multipart listing and abort permissions. The S3 suite also lists and deletes object versions and delete markers. If a run is killed during teardown, its printed prefix identifies the remaining objects. [Cloud test harness](../e2e/storage.ts)

## Run a benchmark

| Command                           | Measurement                                                                                                                                                                                              |
| --------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `mise run bench s3`               | Application requests, concurrent load and recovery on two local Limebase processes with a disposable RustFS bucket.                                                                                      |
| `mise run bench aws`              | The same workload against the configured Amazon S3 test bucket. Run on a host in the bucket's region to measure regional latency.                                                                        |
| `mise run bench r2`               | The same workload against the configured Cloudflare R2 test bucket.                                                                                                                                      |
| `mise run bench archive-recovery` | Empty replica and fenced primary recovery from the same real R2 archive, with an experimental packed copy of commit records and confirmations.                                                           |
| `mise run bench rates`            | Point reads and locally acknowledged updates on a standalone database and a writer backed up to RustFS. Measures warm throughput, first SQL after a retained-drive restart, and launch-to-response time. |
| `mise run bench commerce-local`   | Catalog browse, customer order history, two-item checkout, and a mixed workload on a standalone database and a fixed writer backed up to RustFS.                                                         |
| `mise run bench commerce-r2`      | The same shopping workload on a fixed writer backed up to Cloudflare R2, including recovery from the archive.                                                                                            |
| `mise run bench commerce-fixed`   | Compares standalone writes with the fixed writer while the replica and archive are connected or offline. Verifies the replica ledger after catch-up.                                                     |
| `mise run bench commerce-mixed`   | Runs interleaved reads and orders on standalone Limebase, a writer with a replica and RustFS, and an optional local libSQL server.                                                                       |
| `mise run bench cold`             | Process launch to the first verified indexed replica row, plus storage requests and transferred bytes across 30 empty-disk replacements on RustFS.                                                       |
| `mise run bench sustained`        | Eight clients placing indexed orders through a follower while two clients read recent orders on that replica.                                                                                            |

Set `LIBSQL_BENCH_BINARY=/path/to/sqld` to include local libSQL. The mixed comparison seeds 4,096 customers, 2,048 products and 16,384 orders. Each round runs 4,096 requests split equally among the four operations at 1, 16 and 64 clients. The JSON reports completed reads and checkout transactions per second of the same elapsed interval, p50/p95/p99 request latency, and replication and backup lag outside the timed interval. It checks returned reads and the final ledger, including the replica’s ledger in the connected case. [Mixed benchmark](../e2e/bench/commerce-mixed.ts)

For a Turso Cloud or libSQL HTTP comparison, set `COMMERCE_URL` to the database URL and `COMMERCE_TOKEN` if it requires authentication, then run `bun e2e/bench/commerce.ts`. The driver creates uniquely named tables, verifies the ledger and drops the tables. [Shopping driver](../e2e/bench/commerce.ts)

Each of the three application rounds in `s3`, `aws` and `r2` starts a fresh release cluster and seeds 2,048 users with eight paid orders each. One client sends four parameterized SQL requests to the primary for each selected user. The reads fetch the profile by primary key and join it to the five most recent orders using an index on `orders(user_id, id DESC)`. The writes update the display name and insert a pending order. Reads run before writes, and each operation runs first in its pair half the time. [SQL and fixture](../e2e/bench/scenario.ts)

Each round visits five users for warm-up and 100 more for measurement. The harness reports nearest-rank p50 and p95 across all 300 timed HTTP round trips per operation. Timings include reading and decoding the response. Both writes must return a commit revision. [Application workload](../e2e/bench/workload.ts)

The remaining phases measure forwarded writes, replica reads, and 32-row updates. Separate ten-second windows run eight clients reading loyalty points, updating one shared user's points, or updating one user per client. Writers retry `SQLITE_BUSY`. The harness kills the writer, checks that forwarding pauses, restarts the retained writer, then waits for its archive and explicitly restores an empty-disk replacement at the same address. It checks the recovered names, new order details, and loyalty points against acknowledged writes. [Benchmark implementation](../e2e/bench/workload.ts)

The sustained workload defaults to one minute and one order per transaction. It measures write latency through the final acknowledgement, including busy retries. It verifies that the follower applies the greatest acknowledged revision, waits for the archive, kills both servers, restores a fresh writer disk from the archive, and checks every new order’s ID, customer, amount, and status. It then runs `PRAGMA integrity_check` on the recovered database. The report includes commits per second, verified orders per second, p99 latency, and ten-second commit counts. [Sustained workload](../e2e/bench/sustained.ts)

```sh
LIMEBASE_BENCH_SECONDS=300 mise run bench sustained
LIMEBASE_BENCH_ORDERS_PER_TRANSACTION=8 mise run bench sustained
```

### Mixed shopping performance

For a writer-and-replica comparison, set `LIBSQL_BENCH_BINARY` to the `sqld` executable and run `mise run bench commerce-replicated`. The same loopback HTTP client sends checkout transactions to each writer and product, catalog and history queries to its follower. Each concurrency level runs three rounds of 4,096 operations. A subset of orders is also read back by primary key to measure replication visibility. The harness verifies both complete ledgers and checks that read traffic stayed on the follower. Object backup is paused for the timed comparison.

On Docker Linux, three fresh deployments per build ran the mixed workload with 96 acknowledgment-to-replica SQL probes per shopper count per trial. The table reports the median trial p95. Each trial compared the full shopping ledger on both nodes and the stock libSQL follower also answered locally while its primary was paused. Successful retries are included in the request timings. [Per-trial throughput, request latency and replica visibility](benchmarks/replica-shopping-freshness-2026-11-30.csv)

| Shoppers | Limebase before | Limebase after | libSQL 0.24.32 |
| -------: | --------------: | -------------: | -------------: |
|        1 |         8.75 ms |        8.24 ms |    2,776.48 ms |
|       16 |        28.09 ms |       19.79 ms |        5.99 ms |
|       64 |        35.88 ms |       20.48 ms |       21.56 ms |

At 16 shoppers, median Limebase throughput moved from 824 to 769 orders/s and write p95 stayed at 19.8 ms. At 64, throughput moved from 1,029 to 1,047 orders/s and write p95 moved from 66.8 to 65.7 ms.

The order probe queries the follower by primary key and checks the expected row values. It includes SQL execution, the response over loopback and a 1 ms pause between unsuccessful observations. Closed-loop workloads let the faster writer generate more replication traffic. The one-shopper libSQL delay recurred across fresh deployments. The cause of that low-load delay is still unknown. [Earlier Linux and macOS trials](benchmarks/replicated-shopping-2026-11-30.csv)

Separate instrumented runs timed every revision from writer confirmation through local replica publication. At 64 shoppers, mean time from confirmation to sending the frame fell from 2.95 to 0.83 ms. Transfer and frame authentication fell from 3.80 to 1.71 ms, and batch snapshot verification fell from 6.49 to 1.51 ms per order. The verifier reused the preceding SQL schema check for 2,511 of 3,072 orders. In the updated receiver, waiting for the preceding batch averaged 5.82 ms and persisting the current batch averaged 6.50 ms. These internal stage means come from traced runs. The client p95 figures above come from uninstrumented releases. [Stream](../limebase/src/cluster/stream.rs) · [Snapshot verification](../limebase/src/replica/readiness.rs)

A separate Linux profile timed three sets of 512 sequential orders with a live replica. Flushing the journal body, then flushing the watermark that marks it committed, took 68–81% of aggregate writer request time. Median SQL execution took 0.36–0.40 ms and patch preparation took 0.23–0.24 ms. The libSQL control recorded 520 WAL file flushes for 512 orders. In three paired runs, using `fdatasync` for Limebase's first flush improved write p95 twice and worsened it once. The measured release uses both original barriers.

On November 30, 2026, the same loopback HTTP client ran three rounds at each of 1, 16, and 64 shoppers on an arm64 Mac. Each deployment verified the ledger after 27,648 reads and 9,216 committed orders. The connected run also verified the ledger through the replica. At 64 clients, standalone Limebase went from 270 to 828 orders/s and read p95 went from 149 to 21 ms. With a replica and RustFS, throughput went from 106 to 429 orders/s and read p95 from 440 to 35 ms. Connected order p95 went from 128 to 176 ms as this closed-loop workload completed more transactions. No final run reported a busy retry or rejected order. The baseline used Limebase at `699eeac`. The comparison used the unencrypted libSQL server 0.24.32. [Latency and throughput at each concurrency](benchmarks/mixed-shopping-2026-11-30.csv)

In a separate 64-client experiment, the same fixed writer committed 883 orders/s with both destinations paused, 810 with backup alone, 507 with the replica alone, and 399 with both active. A receiver that drained the real replication stream into memory delivered 646 orders/s on the writer with backup paused. This control includes the writer's journal reads, authentication and loopback streaming. The regular follower also verifies and flushes its own journal on the shared SSD. Across the three 64-client phases of the full sweep, backup took another 3.0–3.1 seconds after the last write and the replica took 5.9–6.1 seconds to catch up.

The local Turso 0.8.4 engine control used AES-256-GCM, pooled readers and a queued writer behind a small HTTP adapter. At 64 clients it reached 1,392 orders/s in WAL and 1,788 in MVCC with FULL synchronous and macOS full-device flush off. In a separate 64-client WAL run with full-device flush on, it reached 135 orders/s at 583 ms order p95. The adapter flushed one transaction at a time. Limebase lets several transactions share a device flush. [Engine and fixed-writer controls](benchmarks/mixed-shopping-2026-11-30.csv)

Upstream SQLite 3.54.1 ran the same standalone workload in WAL mode with one writer and four read connections on this Mac. At 64 clients with `synchronous=FULL`, SQLite through HTTP completed 223 orders/s with `fullfsync=ON` and 4,656 with it off. SQLite in-process reached 237 and 6,556 respectively. SQLite's HTTP read p95 with full-device flush enabled was 1.43 ms. These controls used plaintext databases and a separate durable transaction for every order. [All SQLite results](benchmarks/sqlite-shopping-2026-11-30.csv)

### Fixed writer with asynchronous backup

#### Replica freshness under shopping traffic

On November 30, 2026, a warm writer received 250 two-item orders/s while its read-only replica received 750 product, catalog and order-history queries/s. Two 12-second trials each committed 3,000 orders. The client also timed how long after acknowledgment a separate SQL request on the replica could read the **exact new order, customer and total**. Limebase's replica had no access to the archive after seeding, and forwarding was disabled for those queries. The writer backed up asynchronously to local RustFS. Both nodes' final ledgers matched.

| Local deployment                | Idle insert visible on replica, p95 | Order visible on replica under load, p95 |
| ------------------------------- | ----------------------------------: | ---------------------------------------: |
| Limebase on macOS               |                             14.7 ms |                                  45.0 ms |
| libSQL 0.24.32 on macOS         |                              3.4 ms |                                   3.4 ms |
| Limebase on Docker Linux        |                             18.4 ms |                                  26.9 ms |
| PostgreSQL 18.7 on Docker Linux |                              9.2 ms |                                   6.4 ms |

The Linux nodes used separate Docker volumes on the same machine. PostgreSQL used its native protocol, physical streaming, local synchronous WAL flush and no object backup. Limebase used HTTP and encrypted local journals. Idle tests sampled 100 inserts at 10/s. Loaded p95 pools 240–242 row probes across both rounds. Request latencies include queueing from the scheduled arrival time.

The native macOS libSQL pair used gRPC replication, WAL, FULL synchronous, full-device flush off and no object backup. The replica’s delegated request count stayed constant and the ledger matched while the primary was suspended. A separate 60-second macOS Limebase run with backup active verified 15,002 orders on both nodes. P95 was 48.6 ms from acknowledgment to a matching replica row, 60.2 ms for the write request and 3.3 ms for ordinary replica reads. Run `mise run bench replica-freshness` for the short trials or set `LIMEBASE_FRESHNESS_SECONDS=60` for the longer test.

On macOS with the previous receiver, the replica was 2,060–2,061 revisions behind at the last acknowledgment. With the batched receiver it was 6–11 behind. The p95 time to observe the durable local revision fell from 14,224 ms to 62 ms, sampled every 25 ms. The final macOS trials also had writer p95s of 246 and 116 ms. Object backup was still 1,115–1,443 revisions behind the writer at the last acknowledgment. Replica visibility and object-storage recovery have separate timelines. [Per-trial results](benchmarks/replica-freshness-2026-11-30.csv)

#### Device sync

Two warm Node.js clients using the published `@tursodatabase/sync@0.8.4` package synchronized 100 distinct rows through a local release server after 10 warm-ups. The observer called `pull()` immediately after the writer's `push()` returned and checked the exact row. The p95 local insert took 0.14 ms, the following push took 9.77 ms, and the observer's pull and read took 3.78 ms. P95 from local commit to the observer reading the row was 13.03 ms. A device that polls less often also waits for its next pull.

#### Local journal disk growth

The shopping workload places 9,216 timed orders and runs three catalog or customer-history reads for each order, with one primary, one replica and RustFS backup active. Each Linux process has its own Docker volume on the same host. The baseline is the seeded database at revision 579. The live ledger at revision 9,796 contains every order. Revision 9,797 drops the benchmark tables after verification. Disk growth uses allocated bytes on the whole data volume and includes the new order data.

The following values are the medians of two fresh deployments per build after clearing the host's compiler cache. Each run verified all 9,217 orders, including the setup order, on both nodes. Each write is one locally acknowledged two-item order transaction. Reads go to the replica.

| Shoppers | Replica reads/s, before → after | Primary writes/s, before → after | Read p95, before → after | Write p95, before → after |
| -------: | ------------------------------: | -------------------------------: | -----------------------: | ------------------------: |
|        1 |                       362 → 346 |                        121 → 115 |           1.62 → 1.72 ms |          10.30 → 10.96 ms |
|       16 |                   2,223 → 2,079 |                        741 → 693 |           3.42 → 3.55 ms |          25.06 → 21.76 ms |
|       64 |                   3,024 → 3,006 |                    1,008 → 1,002 |           3.48 → 3.61 ms |          69.04 → 71.23 ms |

| Volume measurement at the live ledger     | Primary, before → after | Replica, before → after |
| ----------------------------------------- | ----------------------: | ----------------------: |
| Total at archive and replica catch-up     |     307.18 → 107.79 MiB |      298.77 → 81.56 MiB |
| Total 12 seconds later                    |      307.18 → 23.81 MiB |      298.77 → 20.02 MiB |
| Growth from seed to that 12-second sample |       287.80 → 4.44 MiB |       279.60 → 0.85 MiB |

Individual 64-shopper trials with cleanup reached 987–1,016 writes/s and 68.5–74.0 ms write p95. A separate pair while the host filesystem had less than 1% free reached 538 writes/s before and 364 after, with write p95 rising from 164 to 369 ms. Both ledgers matched. One post-cleanup pair traced reads of archived commit objects at least 256 revisions behind the last acknowledgment. In that pair, 32 of 3,072 writes at 16 shoppers overlapped such primary reads with reclamation active. At 64 shoppers no write overlapped such a read on either node. The low-space trial had no request trace, so the cause of its latency spike remains unknown.

To reproduce the disk samples, run `LIMEBASE_BENCH_DISK_GROWTH=1 mise run bench commerce-replicated`. The harness samples both volumes after seeding, when backup and replication reach the live ledger, 12 seconds later and after teardown. Cleanup can overlap client traffic. The time taken to drain backup and reclaim segments falls outside the timed order requests. [Per-trial measurements](benchmarks/journal-retention-shopping-2026-11-30.csv)

#### Earlier single-file storage experiment

A native encrypted Turso 0.8.4 MVCC database occupied 12 KiB after checkpointing 2,048 sequential updates of one row. The Limebase journal used 32.6 MiB in the corresponding churn test before journal reclamation. A native checkpoint restored the row after a process kill. The logical change feed missed a trigger definition and changes to SQLite header fields. Grouping independent transactions using savepoints also allowed a later transaction to satisfy a deferred foreign-key constraint belonging to an earlier transaction. Both observations rule out those shortcuts for the server's durable history.

#### Earlier fixed-writer throughput measurements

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

### Empty-disk recovery from R2

`mise run bench archive-recovery` uses a fresh prefix in the configured R2 test bucket. A release primary seeds 128 products with distinct 1 KiB payloads, then accepts 96 orders whose triggers update stock. The benchmark waits for the last order to reach R2 and stops the primary. All trials restore the same confirmed history to empty directories.

For a replica, the clocks start at process launch. One stops when a query returns the exact latest order at the requested revision, and the other when the replica reports that revision applied locally. For a replacement primary, the clocks start before the fenced `recover` command. After each timed recovery the harness kills the node, blocks R2, restarts from the recovered disk and verifies every product payload, stock count and order. [Benchmark](../e2e/bench/archive-recovery.ts)

The experimental pack combines the original bytes of numbered commit objects and their signed confirmations. A cold reader fetches the pack on demand and checks its authentication tag against the live archive owner and storage path. The archive still supplies the current watermark, checkpoint images and any objects outside the pack. The experiment runs in the benchmark process. Limebase’s normal restore path reads the canonical archive. [Pack implementation](../e2e/bench/recovery-pack.ts)

On November 30, 2026, the same arm64 macOS release binary ran twice per mode, in baseline, packed, packed, baseline order. The table gives the observed ranges from a single network location. Requests include background traffic to R2. The gateway could reuse its connection to R2. Every packed reader started with an empty cache and paid for the full pack download.

| From empty disk to milestone             | Current archive | Packed prototype | R2 requests, current → packed |
| ---------------------------------------- | --------------: | ---------------: | ----------------------------: |
| Replica returns latest order             |   29.08–35.31 s |      7.77–7.92 s |                    84–87 → 15 |
| Replica applies revision 100 locally     |   37.80–49.61 s |      7.76–7.92 s |                  104–114 → 15 |
| Fenced primary finishes restore command  |   28.46–38.55 s |      8.11–9.29 s |                       48 → 12 |
| Replacement primary returns latest order |   28.66–38.76 s |      8.32–9.51 s |                       49 → 13 |

In the baseline, GETs for commit records and confirmations were the only R2 requests in flight for 72–75% of the replica's catch-up time. In the first trial, 62 successful commit GETs read 17 distinct keys. The pack let each reader download the history once and reuse it locally. Its 24.32-second build used 38 requests and added 1,617,532 bytes to R2. The pack kept each commit separately, so the experiment measures the benefit of fewer round trips and repeated downloads. It did not test merging successive versions of the same page into an LTX file.

All eight recovered disks passed the offline restart and full-ledger check. With the pack, the first replica read and observed completion of replay occurred within 10 ms of each other; polling sampled the applied position every 50 ms. These trials establish faster full recovery. They leave first-read latency on a larger archive open. The completed comparison used 465 R2 requests plus four cleanup requests and verified the test prefix was empty. [Per-trial timings and request breakdown](benchmarks/r2-empty-disk-recovery-2026-11-30.json)

### First indexed read with disk replay paused

`mise run bench cold-lookup-r2` measures the time from launching a replica on an empty disk until SQL returns the requested catalog row. The primary is suspended after R2 confirms the requested revision. Each trial checks the row ID, a value changed by the last update, and the last byte of its 8 KiB body. The replica must still have zero commits applied locally, and every image or patch download must be a range request. The client retries while the endpoint is unavailable. [Benchmark](../e2e/bench/cold-lookup-r2.ts)

On November 30, 2026, two release builds read identical archived objects from the same network location. The baseline let a three-second SQL deadline cancel archive verification. The current build shares one verification across requests and lets it finish when a client times out. Each archive state ran baseline, current, current, baseline. The table gives the two observed launch-to-row times as a range for each build.

| Checkpoint image | Commits after checkpoint |        Before |         After | R2 requests after | Total bytes received after |
| ---------------- | -----------------------: | ------------: | ------------: | ----------------: | -------------------------: |
| 1.07 MiB         |                        0 | 17.74–20.95 s |   7.81–7.83 s |                13 |                    145,836 |
| 12.76 MiB        |                        0 | 18.80–22.06 s |   8.76–8.94 s |                15 |                    151,377 |
| 1.07 MiB         |                        8 | 26.80–31.23 s | 14.59–14.68 s |                24 |                    543,220 |
| 12.76 MiB        |                        8 | 27.17–27.78 s | 14.92–14.97 s |                25 |                    546,336 |

Both checkpoint-only lookups fetched exactly 140 KiB of database image data in three requests. The larger image also needed two blocks from its range index. With eight subsequent updates, the reader fetched inline page changes inside commit records and downloaded several of those records repeatedly. Across the current-build trials, the median non-range GET took 557 ms on this connection. All sixteen trials returned the correct row before local replay. The completed run used 440 R2 requests plus four for cleanup and verified the prefix was empty. An earlier attempt timed out during a 34 MiB fixture upload and its prefix was also cleaned. [Per-request traces and build hashes](benchmarks/r2-cold-point-2026-11-30.json)

A separate local test opened a synthetic 20 GiB sparse checkpoint and read its final 4 KiB page. The signed root held 80 KiB of hashes. Reading the page loaded one 4,099-byte index block and at most 64 KiB of image pages. A fresh read rejected a corrupted final range. The [populated R2 benchmark](#first-indexed-read-on-a-populated-20-gib-database) measures the corresponding end-to-end SQL path. [Sparse checkpoint test](../limebase/src/checkpoint_blocks/tests.rs)

### Empty-disk reads with a signed archive snapshot

A release primary archived an indexed catalog to Cloudflare R2. Each trial started a new process with an empty disk, required the last confirmed revision and checked the exact row and payload byte. For the bucket-only trials, the primary was suspended once the signed read snapshot covered that revision. The same archive was read twice by each binary in baseline, candidate, candidate, baseline order.

| Image size | Later commits | Baseline, launch to first row | Signed snapshot, launch to first row | Bucket requests before → after |
| ---------- | ------------: | ----------------------------: | -----------------------------------: | -----------------------------: |
| 1.07 MiB   |             0 |                  7.87–10.78 s |                          2.79–3.32 s |                         13 → 7 |
| 1.07 MiB   |             8 |                 14.49–16.50 s |                          1.59–2.00 s |                         24 → 5 |
| 12.76 MiB  |             0 |                  8.56–10.44 s |                          3.61–4.58 s |                         15 → 9 |
| 12.76 MiB  |             8 |                 15.19–16.56 s |                          1.95–2.03 s |                         25 → 6 |

The checkpoint-only lookups needed three encrypted image ranges. The eight-edit fixtures could read some pages from the signed tip. A non-range R2 GET took 543 ms at the median on this route. Publishing the optional index finished 1.90–4.07 s after the corresponding canonical confirmation. All 16 bucket-only reads completed with the replica's local applied revision at zero. With the primary reachable over loopback, the same empty-replica reads took **55–62 ms after HTTP was listening**, or **218–251 ms from process launch**, over four trials. The metered final run used 325 R2 requests and four cleanup calls. [Traces and binary hashes](benchmarks/r2-signed-snapshot-2026-11-30.json) · [Benchmark](../e2e/bench/cold-lookup-r2.ts)

The shopping workload kept a primary, a replica and async RustFS backup active. Each fresh fixture verified 9,217 distinct orders on both nodes. With the primary paused, a new replica needed eight bucket requests and 1.05 MB to return the last order. Median launch-to-row latency fell from 2.17 s to 235 ms. The two baseline runs with a cold probe transferred about 298 MB each. Every candidate root covered revision 9,796. [Per-trial shopping results](benchmarks/archive-read-snapshot-shopping-2026-11-30.csv)

| Concurrent shoppers | Committed order transactions/s, before → after | Write p95, before → after |
| ------------------: | ---------------------------------------------: | ------------------------: |
|                   1 |                                    75.6 → 74.2 |            16.9 → 17.2 ms |
|                  16 |                                      655 → 604 |            29.5 → 33.3 ms |
|                  64 |                                  1,135 → 1,115 |            65.6 → 65.5 ms |

These are medians across four fresh runs per build family. One candidate run overlapped a restore test. The last pair ran in isolation and included the final index scheduling fixes. At 64 shoppers, baseline throughput alone ranged from 753 to 1,177/s. Archive upload volume rose 1.04%, from 278.72 MB to 281.61 MB. The median delay from the final acknowledgment to observed archive confirmation was 2.19 s in both builds. [Shopping benchmark](../e2e/bench/commerce-replicated.ts)

A separate run held concurrency at 16 for all 9,217 orders and compared one-second and five-second index publication intervals in reversed order. Five seconds reduced the number of optional PUTs from 26–27 to 6–7. Throughput improved in one pair and fell in the other. The final root arrived 8.75–10.19 s after the last acknowledgment at one second and 11.85–12.81 s at five seconds. The default remains one second. [Pacing experiment](benchmarks/archive-read-snapshot-pacing-2026-11-30.csv)

Full writer recovery used a separate native process against local RustFS. It reconstructed and opened real catalogs on fresh disks, verified the row count, total payload length and the last row's payload bytes. The table reports peak RSS for the recovery process. One run per build and size measures memory growth and provides only a rough elapsed time.

| Catalog payload | Peak RSS before → after | Full restore before → after |
| --------------: | ----------------------: | --------------------------: |
|          32 MiB |         59.4 → 37.5 MiB |                346 → 349 ms |
|         128 MiB |        157.3 → 38.0 MiB |                575 → 601 ms |

A separate interrupted manual restore retained the first verified 8 MiB, retrieved the missing suffix and recovered the exact receipt and SQL value. The slot and writer destination stay private until verification succeeds. [Restore benchmark](../e2e/bench/restore-memory.ts) · [Recovery tests](../limebase/src/cluster/recover.rs)

### First indexed read on a populated 20 GiB database

The fixture holds 327,680 posts and 4,096 authors. Each post has a 60,008-byte body and a unique suffix. SQLite verified the tables, index, row count and total payload. The Limebase importer checked integrity again, encrypted all pages and uploaded the full 20.01 GiB checkpoint to Cloudflare R2. The archive contains one revision. This tests a large database by payload size. A larger row count or more changes after the checkpoint can require different reads.

Each query starts a fresh release replica with an empty disk and a stalled primary. It reads from R2 through the production SQL endpoint while the replica still has zero commits applied locally. The benchmark alternates the two queries and samples six post IDs across the database. The point lookup checks the post title and the ID encoded at the end of the body. The join checks the post title and its author's name. The immediate repeat checks the same row in the same process.

| Query                 | From HTTP listening, median (range) | From process launch, median | Immediate repeat, median | R2 requests / bytes to first row |
| --------------------- | ----------------------------------: | --------------------------: | -----------------------: | -------------------------------: |
| Post by primary key   |                2.11 s (1.83–2.56 s) |                      2.28 s |                  1.91 ms |                     11 / 348 KiB |
| Post joined to author |                2.55 s (2.16–3.14 s) |                      2.72 s |                  2.15 ms |                     13 / 476 KiB |

All 12 cold reads exceeded 200 ms. In each process, four startup metadata GETs ran in parallel. SQL then issued three verification-index ranges and four 64 KiB database ranges for a post, or six database ranges for the join. Those seven or nine range requests ran serially in every trace. A database range took 234 ms at the median on this route. The immediate repeats issued zero bucket requests. Fixture creation and queries used 2,213 R2 requests, followed by four cleanup requests. [All 12 traces and release binary hash](benchmarks/r2-large-cold-2026-11-30.json)

For context on the 200 ms target, TurboLite reports a cold post-and-user join in 86 ms on same-zone S3 Express and 172 ms on Tigris. Its five-join profile query took 251 ms and 479 ms respectively. Its benchmark clears the cache on an open connection before timing SQL against a roughly 1.5 GB dataset. The providers, datasets and measurement boundaries differ from this empty-replica R2 test. [TurboLite results](https://github.com/russellromney/turbolite/blob/6a4f60741bbfd4243331bd837227fb264bdaa349/README.md#performance) · [TurboLite timing code](https://github.com/russellromney/turbolite/blob/6a4f60741bbfd4243331bd837227fb264bdaa349/benchmark/tiered-bench.rs#L1320-L1351)

### Bundling schema and upper B-tree pages

The current R2 benchmark creates a 6.13 MiB fixture through ordinary SQL on the primary and enforces a cumulative 16 MiB upload budget plus a 700-request cap, including cleanup. There are 6,144 posts and 1,024 authors. Both reader builds share one frozen encrypted checkpoint. The harness installs each build’s signed snapshot, checks six IDs per query in alternating order and starts a fresh process and empty replica disk for every first read. The primary is suspended. Each query must return the correct row while the local applied revision is still zero. [Small-fixture benchmark](../e2e/bench/cold-catalog-r2.ts)

| Query                 | Before, median (range) | Bundled pages, median (range) | R2 bytes before → after | Database range GETs before → after |
| --------------------- | ---------------------: | ----------------------------: | ----------------------: | ---------------------------------: |
| Post by ID            |     743 ms (662–1,400) |              381 ms (334–452) |       200,049 → 101,763 |                              3 → 1 |
| Post joined to author |       704 ms (637–886) |              567 ms (495–647) |       200,049 → 167,299 |                              3 → 2 |

The table times from HTTP listening. The signed snapshot grew from 3,329 to 36,115 bytes. Four startup metadata GETs ran in parallel. Once they finished, a post needed one data GET and the join needed two in succession. Immediate repeats used zero bucket requests. An earlier implementation bundled only the schema and roots and saved zero image GETs on the join. Including interior child pages saved a GET on every join and two on every point lookup. The final R2 run used 187 requests plus four cleanup calls and uploaded 6,710,284 bytes in total. The bucket inventory afterward contained zero objects and zero unfinished uploads. [Per-request timings and build hashes](benchmarks/r2-cold-bootstrap-2026-11-30.json)

Four separate local shopping runs used 16 concurrent shoppers, a primary, a replica and continuous RustFS backup. Each build ran twice in reversed order and verified 9,217 orders on both nodes each time. Average write throughput went from 569 to 570 transactions/s and average write p95 from 37.0 to 37.6 ms. Total backup uploads during the measured workload averaged 280.33 MB before and 280.87 MB after. [Per-run shopping results](benchmarks/r2-cold-bootstrap-2026-11-30.json)

#### Bundling the leaves of small lookup tables

On the same 6.13 MiB catalog, the five leaf pages for all 1,024 authors fit in the signed snapshot. Each writer published its own snapshot against the same frozen checkpoint. The harness alternated builds across six IDs for each query, checked every SQL result at the committed revision before local replay, and timed an immediate repeat. [R2 traces and binary hashes](benchmarks/r2-cold-lookup-leaves-2026-11-30.json)

| Query                 | Upper pages only, median (range) | With lookup leaves, median (range) | R2 bytes before → after | Database range GETs before → after |
| --------------------- | -------------------------------: | ---------------------------------: | ----------------------: | ---------------------------------: |
| Post by ID            |                 446 ms (395–686) |                   400 ms (347–428) |       101,763 → 122,248 |                              1 → 1 |
| Post joined to author |                 576 ms (529–942) |                   386 ms (358–427) |       167,299 → 122,248 |                              2 → 1 |

Timing starts when HTTP is listening. Including process launch, the new medians were 589 ms for a post and 577 ms for the join. The join saved one dependent GET in all six pairs. The point lookup downloaded the larger snapshot with the same request count, so its latency difference includes network variation. Immediate repeats used zero bucket requests. Total uploads were 7,119,296 bytes. The harness used 172 R2 requests and four cleanup calls. A separate inventory found zero objects and zero unfinished uploads.

With 16 shoppers, replication and continuous RustFS backup, the two baseline runs averaged 542 order transactions/s and 39.2 ms write p95. The two candidate runs averaged 558/s and 39.7 ms write p95. Each run verified 9,217 orders on both nodes. The signed snapshot on the cold catalog grew from 36,115 to 56,600 bytes. [Individual shopping runs and cold traces](benchmarks/r2-cold-lookup-leaves-2026-11-30.json)

Set `LIMEBASE_BENCH_LOCAL_CATALOG=1` to run the same fixture on disposable local RustFS with Docker. The local run checks request counts and correctness without R2 access.

Supply the existing R2 test credentials and the absolute path to a saved, trace-enabled pre-change binary. The task builds the current trace-enabled binary.

```sh
LIMEBASE_BENCH_BASELINE=/path/to/previous/limebase mise run bench cold-catalog-r2
```

#### Table creation order and external checksum blocks

Two local RustFS fixtures used the same 6,144 posts, 1,024 authors, eight empty tables and one index. Only the order of the schema declarations changed. Each query ran on six fresh replica disks per build against the same checkpoint, with the primary suspended. Both post and joined-author queries required one image GET after the change. They previously required three when the empty tables came first and two when the core tables came first. The writer skips empty roots while selecting bootstrap pages within its byte and read limits. [Per-query measurements](benchmarks/cold-read-layout-2026-12-01.csv)

A third local fixture held 12,288 posts and 32,768 authors in a 12.85 MiB checkpoint with an external checksum index. The gateway added 80 ms to each image and checksum range GET. From HTTP listening to a verified row, median latency fell from 212 to 128 ms for posts and from 303 to 214 ms for joins. The first image and checksum requests overlapped by 82–84 ms on all twelve candidate reads. Each query transferred the same bytes and used the same number of requests on both builds. Immediate repeats used zero bucket requests. These timings include a simulated storage delay. [Overlap, byte and request counts](benchmarks/cold-read-layout-2026-12-01.csv)

To reproduce, set `LIMEBASE_BENCH_LOCAL_CATALOG=1`, set `LIMEBASE_BENCH_COLD_LAYOUT` to `empty-first`, `core-first` or `external-index`, and run `mise run bench cold-catalog-r2`. Supply `LIMEBASE_BENCH_BASELINE` to compare a saved trace-enabled binary. Both builds alternate on the same frozen checkpoint.

### Why Limebase uses parallel archive replay

Limebase fetches up to eight ranges of archived revisions concurrently, then verifies and applies commits in revision order. We removed LTX after comparing three release binaries on the same frozen R2 archive. The baseline replayed the archived commits sequentially. The LTX prototype added a signed pack of changed pages to the parallel implementation and reconstructed a checkpoint. It still verified the original history so a replacement could answer historical receipt lookups, seed replicas and accept the next commit.

The fixture contained 9,217 new orders and 18,434 new order lines. The writer started on an empty disk. The replica started at revision 579 with its primary offline. Both reached revision 9,796, restarted with R2 disconnected and returned the same SHA-256 over every ordered SQL value across four shopping tables. The writer also accepted revision 9,797. Timings ended when the writer recovery command completed or the replica reached the tip. [Recovery traces](benchmarks/r2-archive-prefetch-2026-11-30.json)

| Recovery method              | Empty writer | Writer requests / MB | Offline replica | Replica requests / MB |
| ---------------------------- | -----------: | -------------------: | --------------: | --------------------: |
| Sequential replay            |     451.97 s |       1,362 / 297.84 |        449.23 s |        2,493 / 850.12 |
| Canonical prefetch (default) |      66.59 s |       1,362 / 297.84 |         58.40 s |        1,483 / 391.51 |
| Prefetch with LTX (removed)  |      63.73 s |       1,368 / 301.32 |         64.40 s |        1,367 / 301.50 |

The archive held 1,354 canonical objects totaling 297.30 MB. Each recovery method ran once. The writer and replica shared the connection during each run. Prefetch cut writer restore time by 85% with the same request count and transfer volume. It queues up to 16 MiB of encoded groups and reads an oversized group serially. In a separate paired 16-shopper test, the controls averaged 521 writes/s and 38.6 ms write p95. The prefetch builds averaged 490/s and 41.0 ms. The two controls ranged from 488 to 555 writes/s. [R2 measurements and binary hashes](benchmarks/r2-archive-prefetch-2026-11-30.json) · [Per-run shopping measurements](benchmarks/archive-ltx-shopping-2026-11-30.csv)

For live write measurements, each trial ran a primary, a replica and RustFS backup. At 16 shoppers the two control runs averaged 543 order transactions/s and 39.5 ms write p95. Enabling LTX publication produced 518/s and 44.8 ms. The final canonical confirmation arrived 9.60 s after the last acknowledgment in the control and 13.64 s with LTX, averaged across the trials. LTX saved about 90 MB of replica traffic, but replica recovery took six seconds longer. [Per-trial results](benchmarks/archive-ltx-shopping-2026-11-30.csv)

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
