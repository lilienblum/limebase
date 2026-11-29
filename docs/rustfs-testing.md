# Tests and benchmarks

Run commands from the repository root. Mise supplies the pinned Rust, Bun, and SQLite toolchain. The local storage tests and cluster benchmarks start a disposable RustFS container and require a running Docker engine. [Task definitions](../mise.toml)

## Run the tests

| Command                  | What it checks                                                                                                                                      |
| ------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------- |
| `mise run test`          | Formatting, Clippy, TypeScript, Rust workspace tests, HTTP requests, and the filesystem and RustFS end-to-end suites.                               |
| `mise run e2e rustfs`    | S3-compatible publication, failure recovery, failover, replica reads, and SQLite transfers on local RustFS.                                         |
| `mise run e2e scale`     | A 100-process local cluster. Pauses and interrupts replica streams, kills the leader, and verifies data across all members after takeover.          |
| `mise run e2e s3`        | Storage and cluster scenarios against an existing Amazon S3 bucket.                                                                                 |
| `mise run e2e r2`        | The cloud storage scenarios against an existing Cloudflare R2 bucket.                                                                               |
| `mise run e2e fixed-r2`  | Commits a named database transaction with R2 blocked, then verifies the ledger on a fresh writer disk after backup to real R2.                      |
| `mise run e2e quorum-r2` | Consecutive payments acknowledged by different followers, leader loss with R2 blocked, and independent archive recovery after connectivity returns. |
| `mise run e2e pair-r2`   | Two live, partitioned servers with R2 reachable, a crash during takeover, stale-writer fencing and recovery after deleting the new writer's disk.   |

For a focused Rust check, run `cargo test --locked --workspace --test http_service` for the Axum and Hyper embedding paths or `bun test ./e2e/sqlite-file.test.ts` for checkpoint and patch export. [Embedding tests](../limebase/tests/http_service.rs) · [SQLite file tests](../e2e/sqlite-file.test.ts)

### Cloud test settings

The cloud suites require `LIMEBASE_STORAGE_BUCKET`, `LIMEBASE_STORAGE_ACCESS_KEY_ID`, and `LIMEBASE_STORAGE_SECRET_ACCESS_KEY`. Set `LIMEBASE_STORAGE_SESSION_TOKEN` for temporary credentials. Set `LIMEBASE_STORAGE_REGION` to your bucket’s signing region. The harness defaults to `us-east-1` for S3 and `auto` for R2. R2 also requires `LIMEBASE_STORAGE_ENDPOINT` pointing to the account’s HTTPS S3 endpoint. The CLI and the harness use the same names for custom endpoints and addressing. [Storage settings](../README.md#object-storage)

Use a test bucket. The suites print a unique `limebase-e2e/<uuid>/` or `limebase-bench/<uuid>/` prefix and clean it up on completion. Credentials need bucket listing, object reads, writes and deletes, and multipart listing and abort permissions. The S3 suite also lists and deletes object versions and delete markers. If a run is killed during teardown, its printed prefix identifies the remaining objects. [Cloud test harness](../e2e/storage.ts)

## Run a benchmark

| Command                           | Measurement                                                                                                                                                                        |
| --------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `mise run bench s3`               | Application requests, concurrent load, failover, and recovery on two local Limebase processes with a disposable RustFS bucket.                                                     |
| `mise run bench aws`              | The same workload against the configured Amazon S3 test bucket. Run on a host in the bucket's region to measure regional latency.                                                  |
| `mise run bench r2`               | The same workload against the configured Cloudflare R2 test bucket.                                                                                                                |
| `mise run bench rates`            | Independent point reads and durable updates on local storage and a RustFS leader. Measures warm throughput, first SQL after a retained-drive restart, and launch-to-response time. |
| `mise run bench commerce-local`   | Catalog browse, customer order history, two-item checkout, and a mixed workload on local disk and an elected RustFS leader.                                                        |
| `mise run bench commerce-fixed`   | Compares standalone writes with the fixed writer while the replica and archive are connected or offline. Verifies the replica ledger after catch-up.                               |
| `mise run bench commerce-quorum`  | The shopping workload on three persistent voters and the two survivors after failover, with archive access blocked.                                                                |
| `mise run bench commerce-pair-r2` | The same shopping workload on two bucket-backed servers and again on one survivor. Each write waits for the configured R2 bucket.                                                  |
| `mise run bench cold`             | Process launch to the first verified indexed replica row, plus storage requests and transferred bytes across 30 empty-disk replacements on RustFS.                                 |
| `mise run bench sustained`        | Eight clients placing indexed orders through a follower while two clients read recent orders on that replica.                                                                      |

Each of the three application rounds starts a fresh release cluster and seeds 2,048 users with eight paid orders each. One client sends four parameterized SQL requests to the leader for each selected user. The reads fetch the profile by primary key and join it to the five most recent orders using an index on `orders(user_id, id DESC)`. The writes update the display name and insert a pending order. Reads run before writes, and each operation runs first in its pair half the time. [SQL and fixture](../e2e/bench/scenario.ts)

Each round visits five users for warm-up and 100 more for measurement. The harness reports nearest-rank p50 and p95 across all 300 timed HTTP round trips per operation. Timings include reading and decoding the response. Both writes must return a commit revision. [Application workload](../e2e/bench/workload.ts)

The remaining phases measure forwarded writes, replica reads, and 32-row updates. Separate ten-second windows run eight clients reading loyalty points, updating one shared user's points, or updating one user per client. Writers retry `SQLITE_BUSY`. The harness kills the leader, writes through the surviving peer, then starts a replacement with an empty disk. It checks the recovered names, new order details, and loyalty points against acknowledged writes. [Benchmark implementation](../e2e/bench/workload.ts)

The sustained workload defaults to one minute and one order per transaction. It measures write latency through the final acknowledgement, including busy retries. It verifies that the follower applies the greatest acknowledged revision, kills both servers, starts an empty-disk replacement, and checks every new order’s ID, customer, amount, and status. It then runs `PRAGMA integrity_check` on the recovered database. The report includes commits per second, verified orders per second, p99 latency, and ten-second commit counts. [Sustained workload](../e2e/bench/sustained.ts)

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

A separate named-database drill used the test Cloudflare R2 bucket. It blocked the bucket during a payment, restored connectivity, waited for the archived revision, killed the writer, and checked both ledger entries on an empty replacement disk. The gateway forwarded 51 requests during the run. The drill cleaned its unique test prefix. [Live R2 drill](../e2e/fixed-r2.ts)

### Failure drills by deployment size

| Deployment                                  | Fault injection and observed result                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| ------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| One server, synchronous bucket              | Held the commit PUT before it reached the bucket and observed the client still waiting. Killed the writer immediately after an acknowledged write, removed its volume, and recovered the exact four-entry ledger. With storage blocked, a running server served the warmed ledger on `/replica/`. A restarted server needed storage access to reverify it. A separate test added a second server to a populated deployment. [Commit gate](../e2e/rustfs.test.ts) · [Disk-loss drill](../e2e/single-durability.test.ts)                                                                                                                                                        |
| Two servers, synchronous bucket             | Cut both peer links for longer than the election timeout while both processes received distinct client writes and retained bucket access. Only the lease owner acknowledged writes. Paused that owner, killed its successor after R2 accepted the lease change, then restarted the successor. The returning former writer could no longer commit its open transaction. Killed the successor immediately after its next acknowledged payment, erased its volume, stopped the peer and recovered all five payments on an empty replacement. With R2 blocked, writes paused and warmed replica reads remained available. [Partition and takeover drill](../e2e/pair-failover.ts) |
| Three OpenRaft voters, asynchronous archive | Different followers persisted consecutive payments. After killing the writer with the archive blocked, the survivors recovered both payments and could still commit. A separate test let the archive fall one payment behind, then removed a second voter and restored bucket access. The remaining voter served both payments on `/replica/` and refused writes until a majority returned. [Alternating acknowledgments](../e2e/quorum-payments.ts) · [Lagging archive and stale voters](../e2e/quorum.test.ts)                                                                                                                                                              |

Run `bun test ./e2e/single-durability.test.ts ./e2e/pair-bucket.test.ts ./e2e/quorum.test.ts` against local RustFS. The two- and three-server payment drills also passed against the APAC R2 test bucket. Each used an isolated prefix and verified that cleanup left it empty. [Two-server R2 test](../e2e/pair-r2.ts) · [Three-voter R2 test](../e2e/quorum-r2.ts)

### Shopping writes with a direct peer network

Three voters advertised their own container addresses on a Docker bridge. All ran on the same M1 Pro with a separate volume per voter on one physical SSD. The client sent ordinary `/` writes to the leader or to a follower that forwarded them to the leader. Every success waited for a quorum. Each write was one committed two-item order, including the inventory and customer updates.

| Client entry | Shoppers | Previous writes/s | Current writes/s | Previous p95 | Current p95 |
| ------------ | -------: | ----------------: | ---------------: | -----------: | ----------: |
| Leader       |        1 |                68 |               72 |        22 ms |       23 ms |
| Leader       |        8 |               334 |              273 |        38 ms |       42 ms |
| Leader       |       16 |               485 |              423 |        47 ms |       46 ms |
| Leader       |       32 |               480 |              490 |        84 ms |       91 ms |
| Leader       |       64 |               369 |              370 |       240 ms |      231 ms |
| Follower     |        1 |                72 |               74 |        24 ms |       20 ms |
| Follower     |       16 |               524 |              437 |        46 ms |       46 ms |

Each cell is the median of three full sweeps for that route and revision, comparing `0563d7a` with `ec7d6ad`. At 16 shoppers the revised build served 13% fewer direct writes/s and 16% fewer forwarded writes/s. Direct throughput on the revised build peaked at 32 shoppers in all three sweeps. A zero-delay relay control on that build reached 427 writes/s at 47 ms p95 through the leader and 404/s at 56 ms through a follower at 16 shoppers. The p95 includes safe busy retries. Every offered shopping write completed.

Across six direct-network recovery checks on the revised build, the survivors recovered all 6,912 acknowledged orders, their line items, stock and customer points after the writer was killed and its volume removed. The archive was offline before seeding and throughout recovery. A survivor confirmed the first new write in 2.09–2.83 s from the kill request. [Per-run rates, p95, p99 and retries](benchmarks/direct-peer-writes-2026-11-29.csv)

This command reruns both entry routes with the voters communicating directly.

```sh
LIMEBASE_DOCKER_BINARY=/absolute/path/to/linux/limebase COMMERCE_CHECKOUT_SAMPLES=32 \
  bun test ./e2e/bench/commerce-writers.ts -t 'without a peer relay'
```

### Quorum durability versus asynchronous acknowledgment

The same experimental Linux binary ran both modes on three voters communicating directly over Docker's network. Each client submitted complete two-item orders. A durable response waited for the conditional publication to commit to quorum. An async response waited for the elected writer to flush the exact Raft log entry to its own disk, then returned a provisional ID. Replication continued in the background, and each dependent batch still waited for its predecessor to commit before it could publish. The async mode is available on the [benchmark branch](https://github.com/lilienblum/limebase/tree/0071cfd874d27df555fe10a5cd62508d2f90617f).

| Client entry                  | Shoppers | Durable responses/s | Async responses/s | Durable p95 | Async p95 |
| ----------------------------- | -------: | ------------------: | ----------------: | ----------: | --------: |
| Leader                        |        1 |                  74 |                80 |     19.5 ms |   18.4 ms |
| Leader                        |        8 |                 316 |               380 |     35.0 ms |   35.3 ms |
| Leader                        |       16 |                 427 |               460 |     45.8 ms |   44.9 ms |
| Leader                        |       32 |                 571 |               572 |     74.5 ms |   76.3 ms |
| Leader                        |       64 |                 374 |               450 |    217.8 ms |  236.0 ms |
| Follower forwarding to leader |        1 |                  72 |                90 |     22.1 ms |   18.5 ms |
| Follower forwarding to leader |       16 |                 455 |               495 |     43.3 ms |   41.2 ms |

Each cell is the median of three full sweeps per mode and route, with the client timing through receipt of the response. Across the healthy runs, all 6,912 durable requests returned quorum receipts and all 6,912 async requests returned provisional receipts. After each timed window the client waited for all accepted orders to become visible on a strong read. In 18 of 42 async windows at least one accepted order was still missing from the first read. Up to seven orders were pending. All eventually committed and the full ledger reconciled. [Per-run throughput, p95, p99, receipt counts and visibility checks](benchmarks/quorum-vs-leader-disk-2026-11-29.csv)

A separate fault test blocked the next numbered entry before either follower could receive it, with the archive offline. The ordinary write waited until both paths were unblocked and subsequently survived the loss of the writer. The client then received an async acceptance for a new entry while replication was blocked again. Killing the writer and removing its disk erased that accepted order. A surviving leader recovered the exact earlier ledger and accepted a new write. A conditional operation can also fail at quorum apply after local acceptance. [Leader-loss test](https://github.com/lilienblum/limebase/blob/0071cfd874d27df555fe10a5cd62508d2f90617f/e2e/bench/leader-disk-proof.ts)

#### Matched writes with 80 ms peer RTT

Every advertised voter address used an HTTP relay with 40 ms of delay before forwarding and another 40 ms before returning response headers. The shopping client reached its entry node directly. A request entering through a follower also incurred the delay on its hop to the writer. All three voters ran on the same Docker host and SSD. The archive was offline during the timed writes and recovery. The benchmark simulates fixed peer RTT and excludes WAN jitter and packet loss.

The table gives medians from three sweeps per mode and route on fresh clusters. The added RTT measured 85.3–93.1 ms across the 12 clusters, including relay overhead. A write was one two-item shopping order. Latency includes client retries.

| Client entry | Shoppers | Durable commits/s | Async accepts/s | Durable p95 | Async p95 |
| ------------ | -------: | ----------------: | --------------: | ----------: | --------: |
| Leader       |        1 |               3.8 |             5.0 |      365 ms |    319 ms |
| Leader       |        8 |              21.7 |            31.2 |      551 ms |    455 ms |
| Leader       |       16 |              35.3 |            39.8 |      558 ms |    501 ms |
| Leader       |       32 |              43.1 |            48.5 |      987 ms |  1,042 ms |
| Leader       |       64 |              42.7 |            43.7 |    2,672 ms |  2,625 ms |
| Follower     |        1 |               2.9 |             4.1 |      457 ms |    368 ms |
| Follower     |       16 |              35.9 |            35.7 |      645 ms |    559 ms |

At 16 direct shoppers, async accepted 12.5% more orders per second and saved 57 ms at p95. Both modes served under 9% of their direct-network rates. Early responses still share the writer's ordered publication path. The worker can stage a successor batch while its predecessor is in flight, but waits for that predecessor to commit before publishing the successor.

All 6,912 durable orders received quorum confirmations. All 6,912 async orders received provisional acceptances and later committed. Every cluster reconciled its ledger before the writer kill and after its disk was removed. No order exhausted its busy retries. Across 12 kills, electing a replacement took 2.17–3.24 s. The first new quorum-confirmed write took 9.31–12.16 s from the kill, including client retries. [Per-run rates, p95, p99, receipt counts and failover timings](benchmarks/quorum-vs-leader-disk-80ms-2026-11-29.csv)

To reproduce either mode, build the [benchmark revision](https://github.com/lilienblum/limebase/tree/a3192aba04df81db5d44dea94432b5aa91ed2338) for Linux and run the following from that checkout.

```sh
export LIMEBASE_DOCKER_BINARY=/absolute/path/to/linux/limebase
export COMMERCE_CHECKOUT_SAMPLES=32
for mode in durable async; do
  COMMERCE_BENCH_ACK="$mode" bun test ./e2e/bench/commerce-writers.ts -t 'with 80 ms added per peer round trip'
done
```

#### PostgreSQL comparison with 80 ms peer RTT

Sixteen shoppers sent complete two-item orders directly to the writer with zero added client latency. Each figure is the median of three runs on the same Docker host. The Limebase figures come from the voter experiments above and a follow-up that reused OpenRaft’s leadership lease for async admission. PostgreSQL 18.7 used one primary and two physical streaming standbys.

| When the client receives a response       | Limebase orders/s | Limebase p95 | PostgreSQL orders/s | PostgreSQL p95 |
| ----------------------------------------- | ----------------: | -----------: | ------------------: | -------------: |
| Writer and one peer have flushed          |              35.3 |       558 ms |               151.1 |         112 ms |
| Writer has flushed, replication continues |              49.5 |       489 ms |               3,920 |         7.8 ms |

PostgreSQL used `fsync=on`, `full_page_writes=on` and `synchronous_standby_names='ANY 1 (peer1,peer2)'`. Its two rows used `synchronous_commit=on` and `local` respectively. The local response confirms a committed transaction on the PostgreSQL primary. Limebase’s experimental local response is provisional and the conditional write can still fail. The pooled loopback HTTP adapter sent each order in one PostgreSQL protocol message. Each replication stream had 40 ms of delay in each direction. A separate query through the same TCP relay measured 92–100 ms of overhead, including scheduling. All instances shared one physical SSD. [PostgreSQL commit settings](https://www.postgresql.org/docs/18/runtime-config-wal.html#GUC-SYNCHRONOUS-COMMIT)

Each PostgreSQL run timed 64 orders with one shopper and 256 with 16. The driver checked rollback, individual orders and line items, stock and points. Both standbys replayed and matched all four primary tables after each run. The fast primary-local trials were short bursts. This experiment measured healthy writes and excluded failover. [PostgreSQL trials](benchmarks/postgres-peer-80ms-2026-11-29.csv) · [Limebase durable trials](benchmarks/quorum-vs-leader-disk-80ms-2026-11-29.csv) · [Limebase async admission trials](benchmarks/async-admission-80ms-2026-11-29.csv)

#### Where a quorum write spends its time

With SQL bypassed, 16 clients sent independent 16 KiB values directly to the writer's Raft log. Three fresh Docker clusters committed a median of **79.3 records/s at 223 ms p95** with 80 ms of added peer RTT. Packing 16 records into one proposal, with the same 16 records outstanding, reached **82.8 records/s at 215 ms p95**. The batches were ready before timing began. These rates exclude SQL execution, transaction conflicts and the time to form a batch. After each run the test destroyed the writer's volume with the archive offline and read back all 1,337 acknowledged keys, values and revisions from the surviving cluster. [Per-trial data](benchmarks/quorum-proposals-80ms-2026-11-29.csv)

A separate relay trace followed 24 serial 16 KiB proposals. The median client observed 183 ms end to end. Across those proposals, the median time from client submission to the data reaching the first responding peer's relay was 83 ms. The relay then took 93 ms to receive and return the follower's reply, including the injected delay. The remaining time from relay completion to client completion had a median of 6 ms. This locates a wait before sending the data. The trace does not identify which operation held up that send.

### Writes across simulated regions

The shopping client runs on the Docker host. It sends a two-item order either to the elected writer or to the same follower throughout a run. Every advertised voter URL passes through an HTTP relay. A relay waits half the configured delay before forwarding a request and half before returning its response headers. Connections stay open across requests. This isolates the cost of sequential peer round trips. All voters share one physical SSD. TLS handshakes, WAN jitter, bandwidth limits and delays on individual streaming body chunks are outside this experiment.

#### Quorum write performance at `ec7d6ad`

Each write is a two-item order that updates inventory and customer points and inserts the order and both lines. Six fresh three-voter clusters covered direct and forwarded writes at each delay. The client ran two rounds in opposite concurrency order and waited for the quorum receipt on every successful order. The p95 includes queueing and safe busy retries.

| Added peer RTT | Direct, 16 shoppers, previous | Direct, 16 shoppers, revised | Forwarded, 16 shoppers, previous | Forwarded, 16 shoppers, revised |
| -------------- | ----------------------------: | ---------------------------: | -------------------------------: | ------------------------------: |
| 0 ms           |                 493/s · 51 ms |                373/s · 66 ms |                    463/s · 51 ms |                   474/s · 55 ms |
| 40 ms          |               28.9/s · 891 ms |              66.0/s · 307 ms |                24.3/s · 1,076 ms |                 72.0/s · 280 ms |
| 120 ms         |              9.1/s · 2,298 ms |              21.7/s · 828 ms |                 8.7/s · 2,529 ms |                 25.0/s · 801 ms |

The zero-delay result varied between runs. In a back-to-back repeat of the full direct workload on the same host, 16 shoppers reached **391/s at 54.6 ms p95** on the previous server and **405/s at 48.3 ms p95** on the revised server. Both recovered all 1,984 acknowledged orders. These trials establish a gain on delayed links and leave same-host throughput inconclusive.

The writer checks routing metadata in one applied Raft snapshot and can reuse the verified head for an eligible batched transaction. The Raft entry that publishes a batch also checks the writer's term and lease. While it waits for quorum, the writer can stage SQL for one successor batch. It publishes that successor only after its predecessor succeeds. At 120 ms and 64 direct shoppers, throughput reached 24.1/s with a 5.19 s p95 and 2,053 safe busy retries across 1,024 completed orders. All offered orders completed in this sweep. [Revised rates, tail latency and traffic at every concurrency](benchmarks/quorum-pipeline-2026-11-29.csv) · [Previous sweep](benchmarks/peer-latency-2026-11-29.csv)

#### What the pipeline contributes

Two builds of `ec7d6ad` ran the same workload with `COMMERCE_WRITER_COUNT=16`, directly against the leader. The control staged each new group after its predecessor's quorum acknowledgment. Both builds included the same routing, storage and lease optimizations. Each cell covers 256 acknowledged orders across two rounds on a fresh cluster.

| Added peer RTT | Serial staging, writes/s | Pipelined staging, writes/s | Serial p95 | Pipelined p95 |
| -------------- | -----------------------: | --------------------------: | ---------: | ------------: |
| 0 ms           |                    432.8 |                       430.6 |      60 ms |         64 ms |
| 40 ms          |                     54.1 |                        63.4 |     424 ms |        282 ms |
| 120 ms         |                     18.3 |                        22.8 |   1,077 ms |        851 ms |

Overlapping one group raised throughput by 17% at 40 ms and 25% at 120 ms. Throughput changed by less than 1% on the local network. All six control runs also reconciled their shopping ledgers after destroying the writer's disk.

#### Turso group commit and local SQL costs

With the exact Turso 0.8.4 crate linked by Limebase, a fresh database reported `wal`. After switching it to `mvcc`, `PRAGMA mvcc_group_commit` returned **1** without setting it. The versioned manual describes the default as off. The setting batches concurrent MVCC logical-log writes. The shopping endpoint stages eligible `BEGIN IMMEDIATE` transactions against a private WAL image, and the voter disks acknowledge through Raft. Enabling the pragma explicitly would leave both paths behaving as measured. [Turso's versioned pragma reference](https://github.com/tursodatabase/turso/blob/v0.8.4/docs/sql-reference/pragmas.mdx) · [Ordered checkout path](../limebase/src/sql/ordered.rs)

The first engine-side optimization to benchmark is reusing the validated statement shape and parameter layout. Today Limebase parses the checkout DML to admit it, parses it again while staging, then Turso prepares it for execution. A historical three-voter profile measured **0.23 ms per order** for the four SQL statements. A separate local profile measured **0.047 ms per order** for the WAL checkpoint. Each checkout needs an exact recoverable revision. These profiles prioritize work on publication latency for regional deployments. [Stage timings and workload](benchmarks/local-engines-2026-11-29.md) · [Parameter binding](../limebase/src/sql/statement.rs)

#### Losing the writer with concurrent writes

The archive stayed offline from before seeding through recovery. After each timed workload the client submitted 24 additional two-row transactions. It issued a Docker SIGKILL on the first receipt, with 23 requests still outstanding, and removed the writer's volume. Across six recoveries the two surviving voters contained every one of the **6,912 acknowledged shopping orders**. The client reconciled every order and line, all customer points and inventory. It also found both rows of all 114 acknowledged burst transactions. Another 30 burst transactions lost their client response and all 30 had committed. The client checked those identifiers without replaying them. [Fault and receipt checks](../e2e/bench/commerce-writers.ts)

| Added peer RTT | Election observed, direct / forwarded trial | First successful write, direct / forwarded trial |
| -------------- | ------------------------------------------: | -----------------------------------------------: |
| 0 ms           |                               2.41 / 2.13 s |                                    5.71 / 5.78 s |
| 40 ms          |                               2.27 / 2.15 s |                                    5.98 / 9.06 s |
| 120 ms         |                               3.54 / 2.48 s |                                  15.42 / 15.63 s |

Each interruption starts when the harness requests the kill and ends at the first client-confirmed insert through a survivor. Each cell has one observation per route. Two clients retry separate idempotent inserts with 2.5 s and 30 s request timeouts. All six survivors confirmed new writes with the archive still offline.

#### Earlier sweep at `b04f157`

The client ran two rounds in opposite concurrency order with at least eight orders per shopper per round. Throughput counts confirmed transactions. Client p95 includes queueing and safe busy retries. The archive was offline from before seeding through recovery. The earlier harness verified stock, customer points, orders and both line items, then killed the writer after the forwarded workload and reconciled those orders again on a survivor.

| Added peer RTT (measured overhead) |  Direct, 16 writers | Forwarded, 16 writers |  Direct, 64 writers |
| ---------------------------------- | ------------------: | --------------------: | ------------------: |
| 0 ms (0.1 ms)                      |   493/s · 51 ms p95 |     463/s · 51 ms p95 |  366/s · 214 ms p95 |
| 40 ms (45.5 ms)                    | 28.9/s · 891 ms p95 |   24.3/s · 1.08 s p95 | 27.3/s · 5.41 s p95 |
| 120 ms (129.4 ms)                  |  9.1/s · 2.30 s p95 |    8.7/s · 2.53 s p95 | 9.2/s · 14.11 s p95 |

At 120 ms added delay, 16 direct writers confirmed all 256 orders. With 64 direct writers, 1,021 of 1,024 orders committed. Three exhausted the 24-retry budget and received a definitive busy rejection. The client made 3,647 safe busy retries in that cohort. Doubling the server's queue from 32 to 64 in a separate trial also exhausted the retry budget. Limebase retains its 32-waiter bound. Throughput includes time spent on rejected orders. Write p95 includes backoff for confirmed orders, and the CSV records rejected-order latency separately.

Each topology offered 1,984 direct orders and 320 forwarded orders. The survivor verified all 320 forwarded orders after the writer was killed. At 120 ms, one sequential round sent all 32 forwarded transactions over one TCP connection. Socket counts cover incoming connections to the three relays per round and exclude health probes from forwarded SQL. [All concurrency levels, p99, retries and connection counts](benchmarks/peer-latency-2026-11-29.csv)

After the shopping run, two clients retried independent idempotent inserts through the same survivor, starting immediately after the writer kill. Times include the Docker kill and run until client confirmation. The election column records when both remaining voters reported the same new leader.

| Added peer RTT | Election observed | First confirmed write | Client with 2.5 s request timeout | Client with 30 s request timeout |
| -------------- | ----------------: | --------------------: | --------------------------------: | -------------------------------: |
| 0 ms           |            2.01 s |                5.37 s |                            5.37 s |                          30.33 s |
| 40 ms          |            2.12 s |                8.43 s |                            8.43 s |                          30.89 s |
| 120 ms         |            2.27 s |               11.59 s |                           11.98 s |                          11.59 s |

In a separate 120 ms drill the relay withheld a successful update response for 30 seconds. The leader had applied the update before it was killed. The forwarding node reported HTTP 502 after 5.65 s and the successor contained exactly one increment. Election took 2.25 s. A request sent during recovery can still wait until its own deadline, as the loaded trials above show. [Delayed reply and failover tests](../e2e/bench/commerce-writers.ts)

A previous build (`07fbb3d`) elected leaders repeatedly at 120 ms of added delay. All three SQL endpoints failed to become ready together within 60 seconds. Its 160 ms heartbeat interval gave the transport a 120 ms soft deadline. The revised interval gives heartbeat replies 180 ms, with an unranked election timeout of 600–1,000 ms. A socket-level test also confirms that both writer-health probes and a subsequent SQL request can share one peer connection. [Forwarding connection test](../limebase/src/cluster/tests.rs) · [Raft timing configuration](../limebase/src/quorum/driver.rs)

Run this from the repository root with a Linux release executable that matches the Docker host architecture.

```sh
LIMEBASE_DOCKER_BINARY=/absolute/path/to/linux/limebase COMMERCE_CHECKOUT_SAMPLES=32 \
  bun test ./e2e/bench/commerce-writers.ts
```

### Losing a voter volume in Docker

Three ARM64 Linux Limebase containers ran on one M1 Pro. Each voter had its own Docker volume. Both trials stopped the RustFS container before shopping and kept it offline until the drill finished. The load balancer sent SQL requests to the live nodes in rotation. Each write was a separately acknowledged two-item order. Each phase verified all 840 new orders and timed 384 at each concurrency.

| Live voters in the configured group of three  | Orders/s, eight shoppers |    Write p95 |    Write p99 |
| --------------------------------------------- | -----------------------: | -----------: | -----------: |
| All three                                     |                  357–359 | 26.7–32.7 ms | 36.3–36.6 ms |
| Two, after a second original voter was killed |                  443–445 | 22.1–26.4 ms | 30.1–31.7 ms |

| Recovery interval                                                                 |  Two trials |
| --------------------------------------------------------------------------------- | ----------: |
| Writer kill to first confirmed write on the survivors                             | 1.95–2.43 s |
| Starting the empty replacement to three committed voters                          | 0.96–1.00 s |
| Starting the empty replacement to verifying every row through its own `/replica/` | 1.44–1.46 s |
| Second voter kill to first confirmed write                                        | 1.93–1.94 s |

The harness killed the elected writer, removed its Docker volume and launched the replacement at its original internal URL with a fresh volume. Across both failures it compared every row in the four shopping tables, including 1,352 orders and 2,704 line items. It also checked the four payments submitted around the failures. The interruption includes the Docker kill command and application retries. Discovery by an external load balancer would add its own delay. Docker ran all three volumes on one physical SSD. [Per-trial results, including a single shopper](benchmarks/docker-quorum-2026-11-29.csv) · [Failure and ledger checks](../e2e/bench/commerce-docker.ts)

To repeat, point `LIMEBASE_DOCKER_BINARY` at a Linux release binary matching the Docker engine architecture. The recorded runs used an ARM64 binary built with Rust 1.100.0 for Debian Bookworm.

```sh
COMMERCE_CHECKOUT_SAMPLES=128 LIMEBASE_DOCKER_BINARY=/absolute/path/to/linux/limebase \
  bun test ./e2e/bench/commerce-docker.ts
```

### Archive catch-up while writing

Three local voters first archived the ledger schema. The test blocked the RustFS gateway, committed 64 individual payments, then reopened the gateway and kept submitting about eight new payments per second. Across three runs the archive caught up in **2.77–3.86 seconds** from reopening, including the archiver's retry delay. In the 2.77-second run the first observed progress came at 1.48 seconds. The archive confirmed 87 payments in total, including 23 accepted during catch-up. After all three voters stopped, an export from the bucket reproduced each payment and passed `PRAGMA integrity_check`. These measurements cover one offered load on a local S3-compatible service. [Archive drain test](../e2e/archive-lag.test.ts)

### Three-voter shopping workload and failover

Run the same commerce workload against the release binary and a native libSQL server. Limebase runs on three loopback HTTP addresses with separate process working directories. A Docker RustFS instance supplies S3 storage during bootstrap. A proxy then rejects every archive request with HTTP 403 throughout the workload, failover and recovery. Native `sqld` 0.24.32 runs on the same Mac with WAL and `synchronous=FULL` and reports `fullfsync=0`.

```sh
cargo build --locked --release -p limebase-server --target-dir target
COMMERCE_READ_SAMPLES=4096 COMMERCE_CHECKOUT_SAMPLES=128 bun test ./e2e/bench/commerce-quorum.ts
LIMEBASE_TEST_RELEASE=1 bun test ./e2e/quorum.test.ts
# With the R2 test credentials configured in .env
LIMEBASE_TEST_RELEASE=1 bun test ./e2e/quorum-r2.ts
# On the fresh, strong-mode libSQL server described below
COMMERCE_READ_SAMPLES=4096 COMMERCE_CHECKOUT_SAMPLES=128 COMMERCE_LIBSQL_URL=http://127.0.0.1:18080 bun test ./e2e/bench/commerce-quorum.ts -t "native libSQL"
```

Each service commits 840 two-item orders per run. Each read phase uses 4,096 requests per round for each concurrency level. The published catalog results pool 12,288 reads across three rounds, and the checkout results pool 384 timed writes. The extended read option requires loopback endpoints. The standard hosted workload uses 24 catalog and 24 history requests per round.

The Limebase runner sends every SQL request through one round-robin HTTP address, including transaction continuations. It checks that each live member returns the seeded catalog rows through `/replica/` before timing that path. After verifying the order ledger, it kills the writer and retries an idempotent insert at the same address. It measures the time from the kill to acknowledgment, verifies the ledger again, then repeats the shopping workload on the two survivors. Setup, verification and failover are outside the steady-state windows. The fault injector removes the dead member from the pool immediately, so the interruption excludes load-balancer health-check delay.

Before the OpenRaft change, release `7112ab9` used raft-rs. Its three-voter leader handled **7,561 catalog reads/s at 1.45 ms p95** and **215 order writes/s at 60.2 ms p95** with eight shoppers. The two survivors handled 7,543 reads/s at 1.44 ms p95 and 268 writes/s at 46.1 ms p95. The first acknowledged write after killing the leader took 2.08 s, including election, routing and readiness polling. The fresh native libSQL control handled 3,896 reads/s at 2.73 ms p95 and 618 writes/s at 15.6 ms p95. With a single shopper the three-voter Limebase leader committed 39 writes/s at 42.9 ms p95 and libSQL committed 1,293/s at 1.16 ms p95.

The healthy follower served **2,801 catalog reads/s at 3.40 ms p95**. Its three eight-client rounds measured 2,777, 2,803 and 2,822 reads/s. Earlier grouped runs with only 24 catalog queries per round ranged from 1,745 to 11,017 reads/s. The longer sampling window narrows the spread to 1.6% across the three follower rounds on the final release.

The initial quorum build serialized orders and reached 27 writes/s at 488 ms p95 under eight clients. Enabling group commit reduced write p95 to 59–61 ms in two earlier runs. Those builds used a second lease for SQL writer takeover and recorded 5.72 s and 7.90 s interruptions. The first build to use the Raft election directly recorded a 2.08 s interruption. After immutable manifests, the earlier transport recorded a 2.09 s interruption and 225 writes/s at 58.0 ms p95. The final bounded control transport recorded 1.76 s with the short catalog sample and 2.08 s with the extended sample. Each interruption is one observation.

The payment regression stops a different follower for each of two consecutive payments, then kills the leader on receipt of the second acknowledgment. The two survivors elect a writer, show both payments, accept a third and recover from a simultaneous restart while the archive remains blocked. Once the archive catches up, the test kills all voters and checks the complete five-payment ledger and SQLite integrity in a fresh export. A separate pause-and-resume test checks that a former leader cannot commit its old transaction. A 34 MiB checkpoint test checks the restored blob byte for byte and attempts a direct CLI write to the cluster-owned archive. [Payment failover test](../e2e/quorum-payments.ts) · [Additional fault tests](../e2e/quorum.test.ts)

The same five-payment interruption and clean export passed with the configured APAC Cloudflare R2 bucket. Its scoped loopback gateway made 89 requests to R2 during enrollment, backup and restore, and rejected five requests locally during the outage. The test removed its generated prefix and checked it was empty. [R2 regression](../e2e/quorum-r2.ts)

The performance runs use RustFS. All voters share one Mac, one physical disk and one operating-system cache. These timings measure loopback peer latency. A deployment across independent hosts and disks still needs a separate performance and failure test. [Per-round measurements](benchmarks/commerce-quorum-2026-11-28.csv)

#### Shopping through one application URL

The proxy distributed each HTTP request round-robin across live voters and forwarded the native libSQL control to its single server. The runs used the same proxy code, shopping workload and host. Each eight-shopper result pools 12,288 indexed catalog reads or 384 timed order transactions. The cells report completed operations per second and client p95.

| Deployment                           | Hot catalog reads on `/` | Hot reads on `/replica/` | Committed order writes |
| ------------------------------------ | -----------------------: | -----------------------: | ---------------------: |
| Limebase, three voters               |        7,883/s · 1.65 ms |       10,263/s · 1.52 ms |       233/s · 53.80 ms |
| Limebase, two surviving voters       |        8,301/s · 1.44 ms |       13,640/s · 1.00 ms |       303/s · 37.95 ms |
| Native libSQL 0.24.32, single server |        3,606/s · 3.04 ms |                        — |       614/s · 16.17 ms |

With one shopper, the three-voter cluster committed orders at 40/s · 41.94 ms and libSQL at 1,084/s · 1.22 ms. All three cohorts verified 840 orders. With archive access blocked at the RustFS gateway, the first confirmed insert through the same address took 2.03 seconds after leader loss. The client then checked the complete ledger through the two survivors. [Per-round results](benchmarks/commerce-routed.csv) · [Proxy and workload](../e2e/bench/commerce-quorum.ts)

#### OpenRaft comparison

The same release-mode shopping harness ran against raft-rs (`7112ab9`), the OpenRaft candidate, and native libSQL 0.24.32 in strong mode. Each cluster used three local processes on one Apple M1 Pro. Every cohort verified 840 two-item orders. The archive returned HTTP 403 throughout the timed work. The per-round rates and pooled client p95s include both one and eight shoppers. [Per-round comparison](benchmarks/commerce-openraft.csv)

These earlier direct-path measurements connected straight to the elected leader or a selected read-only follower. After the initial correctness suite finished, OpenRaft, raft-rs and native libSQL ran sequentially. The final OpenRaft run used the same workload and host after the follower-read change. Eight-shopper results were as follows. Each cell gives completed operations per second and client p95.

| Engine and live voters    |   Hot leader reads | Hot follower reads |     Order writes |
| ------------------------- | -----------------: | -----------------: | ---------------: |
| OpenRaft, all three       | 13,608/s · 0.75 ms | 23,456/s · 0.48 ms | 232/s · 54.72 ms |
| raft-rs, all three        |  6,338/s · 2.10 ms |  2,773/s · 3.46 ms | 221/s · 62.14 ms |
| OpenRaft, surviving pair  | 13,016/s · 0.76 ms | 25,738/s · 0.41 ms | 295/s · 36.07 ms |
| raft-rs, surviving pair   |  7,526/s · 1.40 ms | 23,327/s · 0.45 ms | 275/s · 49.04 ms |
| Native libSQL, one server |  4,060/s · 2.60 ms |                  — | 635/s · 14.88 ms |

The first OpenRaft build recorded 78.2 ms write p95 with three voters. It flushed the applied view after the log and commit cursor were already durable. The revised storage path replays the durable prefix after interruption and lets the leader replicate while its local append flush is in flight. A follower sends a successful append response only after its own flush. [Log storage](../limebase/src/quorum/disk/log.rs) · [Crash and replay checks](../limebase/src/quorum/disk/tests.rs)

The follower-read rerun addressed a separate source of variance. Previously a ready follower could read up to 15 earlier commit records looking for the next revision even when its verifier had already announced the exact receipt. The read-only route can now reuse the local history when its revision and UUID both match. A damaged mirror or a different receipt takes the existing recovery path. [Replica admission](../limebase/src/cluster.rs) · [Verified-receipt regression](../limebase/src/cluster/tests.rs)

In a separate seven-kill test for each engine, the archive stayed blocked and the previous leader rejoined on its original disk before the next kill. The interval included election, SQL writer readiness and the first acknowledged insert. Raft-rs measured 1.65–2.42 seconds with a 2.07 s median. OpenRaft measured 1.56–2.70 seconds with a 1.98 s median. Each cluster recovered all seven inserts. Other local correctness tests ran concurrently during this drill.

The APAC R2 regression on OpenRaft recovered the complete five-payment ledger and passed SQLite integrity checking from an independent export. The gateway forwarded 87 requests to R2 and rejected five locally while R2 was blocked. A separate large-backlog test prefetched 128 MiB of stored log commands in a fresh process. The increase in resident memory during prefetch was 2.3 MiB, and replay verified every staged byte. [Payment drill](../e2e/quorum-r2.ts) · [Backlog regression](../limebase/src/quorum/disk/tests.rs)

### Retained-drive throughput

`mise run bench rates` uses the default SQL HTTP endpoint of a standalone server and a single elected bucket leader. Each point read looks up one user by primary key. Each write increments one user's loyalty points in its own autocommit request. The clients check each returned row, changed-row count and write revision.

Cold samples alternate reads and writes across fresh processes. For each operation, the harness kills the previous process, retains the drive and measures both launch-to-response time and first SQL time after the listener or bucket leader is ready. The cold rate is the number of first requests divided by their total SQL response time. The operating system and object store keep their caches.

Hot rates divide completions by elapsed wall time across three ten-second windows per operation, including the drain of in-flight requests. Eight closed-loop clients each own one write key. After a final forced restart, the harness compares all eight persisted counters with the acknowledged updates and runs `PRAGMA integrity_check`. The Apple Silicon workspace build uses runtime ARM crypto detection. Applications embedding the Rust crate supply their own Cargo build flags. [Benchmark workload](../e2e/bench/rates.ts) · [Workspace build flags](../.cargo/config.toml)

### Commerce comparison with Turso Cloud

The results file includes sample counts, client p50 and p95, and throughput per round. The `a3b3583` rows use the baseline. The `checkout fixes` rows use bounded writer admission and 64 KiB inline patches. The `optimized` rows also reuse the log tip verified by strong-read routing. [Per-round results (CSV)](benchmarks/commerce-2026-11-28.csv)

The November 28, 2026 run used the same Bun HTTP client, parameterized SQL, seed data and deterministic operation sequence for Turso Cloud Free in Tokyo and Limebase. Each database started with 128 customers, 96 products, 512 orders and 1,024 order lines. Browsing returns the first five qualifying products from an indexed price range. Order history returns a customer's four newest orders. Each checkout sends one conditional Hrana batch. It decrements two inventory records, credits the customer, inserts the order and inserts both line items, then waits for commit. The mixed workload is 50% browse, 25% history and 25% checkout. Concurrent shoppers have disjoint keys. [SQL, fixture and assertions](../e2e/bench/commerce.ts)

Three rounds alternate one and eight closed-loop clients. Each client sends its next operation after receiving the previous response. Per concurrency level there are 72 samples per standalone business operation and 144 mixed requests. Throughput divides completed business operations by total elapsed time across rounds. Client p95 includes any retries and backoff. Timings exclude setup, verification and restart. The client checks index results as it runs, exercises a rejected checkout, verifies rollback, then reconciles stock, points, order totals and both line items for every measured checkout. The local harness repeats that reconciliation after a forced restart. [Local runner](../e2e/bench/commerce-local.ts)

To reproduce hosted results, set `COMMERCE_URL` to the Turso database URL or the full HTTPS `/v1/pipeline` URL of a deployed Limebase database. Supply the token from a private file. Run `COMMERCE_TOKEN_FD=0 mise exec -- bun e2e/bench/commerce.ts < /path/to/token`. The runner creates uniquely named tables, removes them and verifies cleanup. The Tokyo run used 850 HTTP requests and transferred 1.36 MB of JSON across setup, measurement and cleanup. Turso reported 5,207 rows read and 6,004 written. Free includes 500 million rows read and 10 million written per month. [Turso pricing](https://turso.tech/pricing)

Run `mise run bench commerce-local` for loopback timings. Set `LIMEBASE_BENCH_HTTP_DELAY_MS=32` to add a fixed 32 ms to each client response. Set `LIMEBASE_TEST_BUCKET_DELAY_MS=8` as well to add 8 ms to every request to RustFS, including background traffic. An independent Tokyo probe measured 31.7 ms median across 12 warm `SELECT 1` calls. Its first request took 680 ms including connection setup. The hosted database cache state was unknown. RustFS storage stays on the benchmark host in every local run. Actual regional latency requires a deployed Limebase measurement.

The APAC R2 run used a local release leader, a real remote Standard bucket, and the same three commerce rounds. The client reached Limebase over loopback. At eight clients, catalog and history reads reached 42.6/s and 39.7/s, with p95 of 208 and 213 ms. Checkout reached 1.08/s at 13.18 s p95. The run recorded 22 busy retries. A replacement with an empty drive recovered all 216 checkouts and passed the ledger reconciliation and SQLite integrity check. Cleanup removed the benchmark prefix.

A separate probe from the same Mac used the R2 S3 endpoint and 32 KiB objects. Across 20 warm samples, median GET took 199 ms, a GET for a missing key took 154 ms, and a conditional PUT took 355 ms. A missing-key GET alone exceeded the 100 ms read target on this network path. A compute deployment near the bucket still needs its own measurement. [Commerce results](benchmarks/commerce-2026-11-28.csv)

### Where a bucket-confirmed write spends its time

On November 28, 2026, a warm client on the shopping benchmark host timed a lease-sized GET followed by a create-only 32 KiB PUT to the APAC R2 bucket. Across 16 pairs the GET took 159 ms median, the PUT took 384 ms median, and the pair took 539 ms median. The PUT alone took 660 ms at p95. A second probe alternated 1 KiB and 128 KiB PUTs on unique keys. The smallest of the 12 measured 1 KiB PUTs took 308 ms. The 128 KiB PUTs took 414 ms median and 1.18 s at p95. The probes reused their connections, excluded warmup, consumed the GET body, and cleaned up the generated keys.

In the measured local-acknowledgment build, each small order first committed to the local journal. A live writer with a current conditional lease renewal can publish an inline group directly to its next immutable bucket slot. An expired grant requires a fresh bucket check. Recovery explicitly verifies ownership before replay. A competing transfer and an upload need the same immutable slot, so a writer that loses the slot cannot confirm its divergent order. Each client waits until its own revision is present in the contiguous published history.

#### Occasional durable payments

This November 28 run used the older two-durability build. It sent 456 cart quantity updates through its default URL and 24 payments through its bucket-confirmed URL on loopback. The current `bun test ./e2e/bench/payments-r2.ts` workload sends both types of writes through the same writer URL. A trigger posts both sides of each payment to the ledger in the same transaction. Cart edits arrive about 50 ms apart plus their response time. Most payments overlap incoming cart edits. The last payment follows the last edit. The test kills the writer immediately afterward and verifies the payments, postings and cart total from an empty replacement.

For the November 28 trace, each request was timed from entry into SQL routing through response preparation. We recorded local commit time and the start and finish of each create-only bucket PUT. For each payment we subtracted only the time after its local commit spent waiting for an earlier PUT or for its own group’s PUT. This counts local SQL, disk flush, scheduling gaps and response preparation against Limebase’s 200 ms target. The 24 payments used inline commit data. The client timing includes the loopback HTTP request. Each percentile is computed per payment.

| Mixed payment workload                           | Median |      p95 |
| ------------------------------------------------ | -----: | -------: |
| Limebase processing                              |  18 ms |    38 ms |
| Waiting for earlier R2 PUTs                      | 196 ms |   590 ms |
| Waiting for the payment’s R2 PUT                 | 404 ms |   581 ms |
| Client-observed payment response                 | 664 ms | 1,327 ms |
| Cart response on the default URL                 |  10 ms |    25 ms |
| Time from a local cart commit to R2 confirmation | 677 ms | 1,356 ms |

The slowest payment used 44 ms of Limebase processing. Including the wait behind earlier uploads, 15 of 24 exceeded 200 ms before accounting for their own R2 PUT. The uploader now includes newly committed writes when it prepares each group. Compared with freezing the cutoff at the beginning of a drain, payments caught behind two earlier uploads fell from 11 of 24 to 3 of 24 in these runs. The median queue wait fell from 432 ms to 196 ms. The uploader wakes on local publication with no deliberate batching delay. In separate all-durable shopping runs, adding waits of up to 25 or 40 ms produced inconsistent p95 improvements, so we kept immediate publication. A final run with timing probes removed measured 14 ms p95 for a cart edit and 1.76 s p95 for a payment (667 ms median). Each replacement recovered all 24 payments and 48 ledger entries. [Per-payment measurements](benchmarks/durable-payments-2026-11-28.csv)

### Hot comparison with local libSQL

The November 28 libSQL comparison used the official native Apple Silicon `sqld` 0.24.32 release on the same M1 Pro as Limebase. The client ran the three commerce rounds over loopback HTTP, with 72 hot samples per browse or checkout at each concurrency. The libSQL server stored its files locally. The baseline and optimized Limebase builds uploaded to APAC R2 during the run. The final release build uses commit `6dd9bf2`. All clients used loopback without an artificial delay. These rates include HTTP handling and transaction scheduling. [libSQL release](https://github.com/tursodatabase/libsql/releases/tag/libsql-server-v0.24.32) · [Original benchmark](benchmarks/commerce-libsql-2026-11-28.csv)

To reproduce libSQL, start `sqld --db-path ./bench.sqld --http-listen-addr 127.0.0.1:18080 --admin-listen-addr 127.0.0.1:18081` with a fresh benchmark directory. Run `COMMERCE_FRESH_CONNECTIONS=1 COMMERCE_URL=http://127.0.0.1:18080/v2/pipeline bun e2e/bench/commerce.ts` from the repository root. For the strong control, start the server with another fresh directory, initialize the default namespace with a query, then POST `{"block_reads":false,"block_writes":false,"durability_mode":"strong"}` to `http://127.0.0.1:18081/v1/namespaces/default/config` before running the workload. The SQL endpoint reported WAL, `fullfsync=0`, and `synchronous=1` (default) or `2` (strong). Run `mise run bench commerce-r2` for Limebase. Both libSQL runs verified all 236 orders across their hot and fresh-connection phases. Limebase's hot run restored all 216 orders from R2 after backup caught up.

The original eight-shopper run delivered 84.4 locally acknowledged order transactions/s on R2, with 99 ms p95. On standalone disk the same build delivered 84.3/s. Each order held the exclusive writer until its own journal sync finished. On this Mac, replacing the first full flush with a write-ordering barrier raised standalone throughput to 119/s. Grouping ready transactions raised it to 232/s. Reusing one private database image within a group reached 419/s, and reusing the image across verified commits reached 594/s. These controls used the same SQL and client schedule. [Per-round measurements](benchmarks/commerce-grouped-writes-2026-11-28.csv)

For a longer comparison, set `COMMERCE_CHECKOUT_SAMPLES=128` on the same commands. Each concurrency level then contributes 384 timed order transactions across three rounds. At eight shoppers, Limebase with background R2 reached **562 writes/s at 20.9 ms p95** and native strong-mode libSQL reached **529/s at 18.2 ms p95**. At one shopper they reached **147/s at 8.0 ms** and **1,452/s at 0.89 ms**, respectively. The eight-client mixed workload reached **1,039 versus 1,966 requests/s**. The Limebase runner saw zero busy retries, waited another 24.0 s for the final bucket watermark and verified all 840 new orders on an empty drive. The longer run exercises several journal segments. It measures a short burst on a small catalog. The writer can retain this catalog between groups under the default 16 MiB image limit. Larger images still share a flush within a group and reopen for the next group.

The final release repeated the default workload at **534 local writes/s (19.4 ms p95)** with eight shoppers. With `LIMEBASE_BENCH_HTTP_DELAY_MS=30`, it served **171 writes/s (53.2 ms p95)** and **235 catalog reads/s (39.7 ms p95)**. The earlier run against Turso Cloud Free in Tokyo recorded **9.0 writes/s (1,126 ms p95)** and **222 reads/s (43 ms p95)** over real HTTPS. The Limebase client delay is simulated. Its bucket traffic used the real APAC R2 endpoint in both runs. Each replacement recovered all 216 orders after upload. [Earlier Tokyo results](benchmarks/commerce-hot-cold-5626ea1.csv)

After the change, we also ran `COMMERCE_FRESH_CONNECTIONS=1 COMMERCE_RETAINED_RESTARTS=1 COMMERCE_RESTART_SAMPLES=3 mise run bench commerce-r2`. With one shopper, a fresh connection to the running leader served **1,934 catalog reads/s** and **140 local write transactions/s** (0.57 and 7.1 ms p95). After a retained-drive restart, the first ready request reached **248 reads/s** and **46 writes/s** (5.0 and 22.7 ms p95). Including startup and election, launch-to-response p95 was **19.0 s for reads and 25.3 s for writes**. Each restart figure covers three samples. The final empty replacement served its first catalog request 18.9 s after launch. [Hot and cold samples](benchmarks/commerce-grouped-writes-2026-11-28.csv)

### Hot and cold shopping requests

The November 28 rerun compared release `5626ea1`, native SQLite 3.54.1, and the Tokyo Turso Cloud Free testbed. The same Bun 1.4.4 HTTP client ran on an Apple M1 Pro with 16 GiB RAM. SQLite used the native file VFS, one connection, WAL and `synchronous=FULL`. We ran it twice with the macOS `fullfsync` setting off and on. Limebase used its normal SQL endpoint and a local journal, with either standalone storage or a real APAC R2 bucket. The client connected to SQLite and Limebase over loopback and to Turso over HTTPS. [SQLite fullfsync](https://sqlite.org/pragma.html#pragma_fullfsync)

| Measurement            | Client and server state                                                                                                                                             | How to read the result                                                                                                                                                                                                 |
| ---------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Hot                    | Reused connections, three seeded rounds at one and eight shoppers                                                                                                   | Completed operations divided by elapsed time, including the last response. Each browse or checkout cell has 72 samples.                                                                                                |
| Fresh connection       | One shopper opens a new connection for each of 20 browses and 20 checkouts against a running service                                                                | First-request p95 includes TCP and, for Turso, TLS. Turso's server-side cache state is unknown.                                                                                                                        |
| Retained-drive restart | One shopper makes the first SQL request after each forced restart on the same drive. SQLite and standalone Limebase used 20 restarts per operation, and R2 used 10. | Request p95 starts at readiness. Launch-to-response p95 includes startup and, for R2, leader election and adoption. OS and storage caches remain available. With 10 samples, the reported p95 is the maximum observed. |

For both cold cases, operations/s is the reciprocal of the mean first-request time. On R2, each restart follows confirmation that the preceding revision has reached the bucket. The final empty-disk replacement must recover the full ledger and pass `PRAGMA integrity_check`. The benchmark uses a small indexed catalog and disjoint shopper keys. Higher write contention, larger working sets and sustained loads need separate measurements. [Per-round rates and latency (CSV)](benchmarks/commerce-hot-cold-5626ea1.csv)

Turso reported 5,427 rows read and 6,244 written across 890 HTTP requests including setup and cleanup. Its live ledger verified all 236 new orders. Its managed server stayed online throughout. Each 30 ms R2 run restored all 216 new orders from the bucket. At the end of the local-acknowledgment run, the uploader needed another 1.26 s to reach the final revision. With per-request bucket acknowledgment, the watermark check took 1 ms. These are the final drain times for this workload.

The initial R2 attempt exceeded the original 20-minute test limit during the restart series. Its measurements were discarded and its isolated bucket prefix was cleaned. The completed R2 run used 10 browse restarts followed by 10 checkout restarts, and its empty replacement verified all 246 new orders. The history grows across restarts, so the difference between browse and checkout launch times also includes sequence effects. Three independent empty-disk catalog probes took 21.49 s from launch on loopback, 13.52 s with 30 ms added and local acknowledgment, and 15.06 s with 30 ms added and bucket acknowledgment. The corresponding first requests after readiness took 1.8, 38.0 and 35.2 ms. Each configuration contributed one empty-disk probe.

These are historical measurements of revision `5626ea1`. To reproduce them, use its release binary and benchmark harness together. For hosted Turso, provide the database URL in `COMMERCE_URL` and its token in a private file. R2 uses the existing `LIMEBASE_STORAGE_*` settings.

```sh
export COMMERCE_FRESH_CONNECTIONS=1 COMMERCE_RETAINED_RESTARTS=1
TURBOLITE_BENCH_SQLITE=/path/to/libsqlite3.dylib bun e2e/bench/turbolite.ts sqlite wal
LIMEBASE_BENCH_FULLFSYNC=1 TURBOLITE_BENCH_SQLITE=/path/to/libsqlite3.dylib bun e2e/bench/turbolite.ts sqlite wal
COMMERCE_TOKEN_FD=0 bun e2e/bench/commerce.ts < /path/to/token
bun test ./e2e/bench/commerce-local.ts -t 'standalone local disk'
COMMERCE_RESTART_SAMPLES=10 bun test ./e2e/bench/commerce-r2.ts

unset COMMERCE_FRESH_CONNECTIONS COMMERCE_RETAINED_RESTARTS
LIMEBASE_BENCH_HTTP_DELAY_MS=30 bun test ./e2e/bench/commerce-r2.ts
LIMEBASE_BENCH_HTTP_DELAY_MS=30 LIMEBASE_BENCH_COMMIT_DURABILITY=bucket bun test ./e2e/bench/commerce-r2.ts
```

### Historical local acknowledgments on APAC R2

This earlier build acknowledged a write on one local disk and uploaded it in the background. The leader and client ran on the same Mac with a remote bucket. After the timed work, the harness reconciled the live ledger, waited for the bucket watermark to reach the last acknowledged revision, killed the leader, and verified the same ledger and SQLite integrity in a fresh machine directory. The optional `LIMEBASE_BENCH_HTTP_DELAY_MS=32` added a fixed client delay informed by the Tokyo probe.

The first local-acknowledgment run reached 81.8 checkouts/s on loopback but the uploader needed another 87.5 seconds after verification. Packing whole local publications into the bucket's existing 16-revision windows reduced the remaining drain to 6.3 seconds in the first packed run. On the final release-build rerun the drain took 9.3 seconds with loopback clients and 1.5 seconds with a fixed 32 ms client delay. Both empty-disk replacements recovered all 216 checkouts and passed the integrity check. Time waiting for the final watermark is reported separately from application checkout latency. Neither number specifies a maximum recovery point or sustained write capacity.

The TurboLite adapter ran the same parameterized statements through a local HTTP server with one SQLite connection and `synchronous=FULL`. Its WAL mode checkpointed explicitly before the recovery test. A second run checkpointed before each checkout response. Both restored and verified 216 checkouts. HaQLite's native Hrana server used its default Continuous mode with background WAL shipping to the same APAC bucket. The repeat run queried its HTTP session and observed SQLite 3.49.1, WAL, `synchronous=FULL`, and an automatic checkpoint threshold of 1,000 frames. Its live ledger verified 216 checkouts. Within our 12-second verification window, the first restored file lacked the workload tables and four later restore attempts failed SQLite’s integrity check. A second run reached 453 checkouts/s at 42.6 ms p95 and also failed to verify a restore. The cause is unresolved. [TurboLite reproduction](../e2e/bench/turbolite.md) · [HaQLite reproduction](../e2e/bench/haqlite.md)

With **one client**, results were as follows. Each cell gives operations/s and client p95.

| Workload       | Turso Free, Tokyo | Limebase, 32 ms client + 8 ms per bucket call | Limebase, 32 ms client only | Limebase local disk, loopback |
| -------------- | ----------------: | --------------------------------------------: | --------------------------: | ----------------------------: |
| Browse catalog |      27.6 · 61 ms |                                  21.2 · 52 ms |                26.4 · 40 ms |                3,785 · 0.4 ms |
| Order history  |      30.2 · 43 ms |                                  20.8 · 52 ms |                27.0 · 41 ms |                2,980 · 0.5 ms |
| Checkout       |      6.0 · 193 ms |                                  9.6 · 114 ms |                20.0 · 55 ms |                  82.2 · 13 ms |
| Mixed          |     14.5 · 183 ms |                                  15.3 · 97 ms |                24.3 · 52 ms |                   269 · 12 ms |

The table compares `a3b3583` with this release at eight clients on loopback. Rates count completed requests per second. Each checkout is one independently acknowledged transaction.

| Backend and workload | Before ops/s | After ops/s | Before p95 | After p95 |
| -------------------- | -----------: | ----------: | ---------: | --------: |
| Local disk checkout  |         10.4 |        83.8 | 2,157.3 ms |  105.0 ms |
| Local disk mixed     |         41.3 |       328.7 |   553.2 ms |   91.5 ms |
| RustFS checkout      |         21.2 |        89.9 |   608.0 ms |   98.3 ms |
| RustFS mixed         |         89.8 |       365.6 |   305.2 ms |   77.7 ms |
| RustFS browse        |      3,179.8 |     5,185.0 |     3.1 ms |    1.7 ms |
| RustFS history       |      3,036.8 |     3,792.8 |     3.1 ms |    3.1 ms |

At one client, RustFS checkout improved from 44.8 to 80.8/s and p95 fell from 26.2 to 13.7 ms. Eight clients previously raced to start `BEGIN IMMEDIATE`. The new queue raised checkout p50 from 25.7 to 84.8 ms as wait time was distributed across writers. Busy retries across the whole run fell from 240 to zero on RustFS and from 251 to zero on local disk. The fixtures recovered the exact stock, points, orders and lines for all 216 acknowledged checkouts and passed SQLite's integrity check. RustFS recovery used an empty local drive.

The baseline storage trace saw each checkout publish three objects in sequence. The upload intent, external patch, and numbered commit slot each incurred a durable write. The 144 checkout-only transactions changed 24–52 KiB of database pages, above the previous 16 KiB inline limit. With a 64 KiB limit, all 144 issued exactly one durable database PUT in the final trace. This increases the maximum slot size read during history scans. [Publication format](storage-format.md#publication)

Before the strong-read change, routing verified the lease and current database epoch, then SQL probed the same successor slot again. A fresh pipeline's first autocommit SELECT can now open the exact snapshot verified by routing. A different SQL cursor falls back to a fresh scan. With 32 ms client and 8 ms storage delays, eight-client browse went from 124.5 to 157.1/s and order history from 125.4 to 159.2/s. Across 288 browse and history requests, the trace still recorded 288 lease GETs and reduced successor GETs from 576 to 288. In the mixed phase the median fell from 68.5 to 45.6 ms, while p95 increased from 215 to 277 ms. Each run had 144 mixed samples at this concurrency. The client and storage delays are model inputs. [Snapshot verification](../limebase/src/snapshot.rs)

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
