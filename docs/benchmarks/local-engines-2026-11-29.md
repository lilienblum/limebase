# Local SQLite, Turso, PostgreSQL and Limebase

On one Apple M1 Pro, eight shoppers committed **214–234 orders/s on three Limebase voters** and **321–325/s on PostgreSQL with synchronous replication**. Local Turso MVCC reached **516–527/s** with eight concurrent writers. The deciding factors for this workload were the disk flush, how many transactions could share it, and whether the acknowledgment waited for another process.

| Deployment                                     | Hot catalog reads/s, 8 shoppers | Order writes/s, 1 shopper | Order writes/s, 8 shoppers | Write p95, 8 shoppers |
| ---------------------------------------------- | ------------------------------: | ------------------------: | -------------------------: | --------------------: |
| SQLite 3.54.1 WAL, local                       |                   34,513–35,416 |                   187–219 |                    154–206 |             50–101 ms |
| Turso 0.8.4 WAL, local                         |                   32,378–33,610 |                   174–178 |                    165–167 |                 63 ms |
| Turso MVCC, local, `BEGIN IMMEDIATE`           |                   29,914–30,524 |                   181–182 |                    166–179 |              60–61 ms |
| Turso MVCC, local, `BEGIN CONCURRENT`          |                   29,233–30,487 |                   170–174 |                    516–527 |              23–25 ms |
| PostgreSQL 18.7, local primary                 |                   25,215–26,275 |                   200–203 |                    949–959 |                 12 ms |
| Limebase, local disk                           |                   18,742–20,090 |                   161–162 |                    636–649 |              16–17 ms |
| PostgreSQL 18.7, primary + one of two standbys |                   24,164–26,767 |                    95–102 |                    321–325 |              35–36 ms |
| Limebase, two of three voters required         |                     6,968–7,475 |                     31–38 |                    214–234 |              60–61 ms |

Each range spans two separate runs on the same Mac and SSD. Each run verified all 840 committed orders against line items, stock and customer points. At each concurrency, the rate and nearest-rank p95 cover 384 individually acknowledged two-item transactions across three rounds. Each catalog rate covers 1,536 indexed five-row queries. Limebase's three-voter catalog result is for the strong `/` route. Its lag-tolerant `/replica/` served 13,729–13,919 catalog reads/s. [Per-run rates, latency and sample counts](local-engines-2026-11-29.csv) · [Shopping SQL and verification](../../e2e/bench/commerce.ts)

### What changed the ranking

SQLite and Turso used `synchronous=FULL`, `foreign_keys=ON` and `fullfsync=1` on every connection. The last setting requests a macOS device-cache flush. In a separate run with only `fullfsync` switched off, SQLite WAL reached **9,090 writes/s**, Turso WAL **1,928/s**, and Turso MVCC with concurrent writers **4,964/s** at eight shoppers. Comparing runs with different flush settings can reverse the conclusion. [SQLite fullfsync](https://sqlite.org/pragma.html#pragma_fullfsync)

The embedded controls used the same release Rust HTTP adapter, eight connections, and freshly prepared statements. The immediate-transaction cases queued writes on one connection. The concurrent Turso case allowed checkouts on all eight and used `BEGIN CONCURRENT`. Each shopper touched separate product and customer rows during the concurrent phase. A workload in which shoppers contend for the same inventory can behave differently. [Turso concurrency](https://docs.turso.tech/tursodb/concurrent-writes)

PostgreSQL ran natively with `fsync=on`, `full_page_writes=on`, `synchronous_commit=on` and `wal_sync_method=fsync_writethrough` on each instance. Its loopback HTTP adapter sent each SQL transaction in one PostgreSQL protocol message. For the replicated cohort, both standbys were streaming and `synchronous_standby_names='ANY 1 (peer1,peer2)'` required one standby WAL flush in addition to the primary. A separate Docker Linux control using `fdatasync` reached 1,661–1,691 replicated writes/s on the same laptop. That run used the VM storage stack. All PostgreSQL runs measured steady state. [PostgreSQL WAL settings](https://www.postgresql.org/docs/18/runtime-config-wal.html#GUC-SYNCHRONOUS-COMMIT)

Limebase ran release build `14b9eb8` through its usual encrypted SQL, publication and HTTP paths. Its local-disk mode acknowledged on one volume. The three-voter run used a role-blind loopback proxy, separate voter directories and a blocked archive after bootstrap. It verified the ledger again after killing the leader. The standalone engine controls used plaintext databases. These are local performance measurements. The hosts, disks and links in a distributed deployment will affect the outcome. [Limebase quorum harness](https://github.com/lilienblum/limebase/blob/286bbcc175364f149fa6f9368fb9b6d4586f3ad2/e2e/bench/commerce-quorum.ts)

### Where Limebase spends the write

In a separate instrumented three-voter run with eight shoppers, the four SQL statements averaged **0.23 ms per order**. A publication averaged **22.1 ms per group** of about **7.2 orders**. On the ordered writer, statement execution accounted for about **6%** of the measured work and publication for about **80%**. The balance included opening the group, creating a transaction, committing its private SQL image, checkpointing and preparing the patch. These timings cover internal stages. The table reports full client latency, including queueing. [Ordered writer](../../limebase/src/sql/ordered.rs) · [Commit preparation and publication](../../limebase/src/publication.rs)

For this checkout, cutting statement execution time by 40% would save roughly 2.4% of the measured writer time with grouping and publication held fixed. A storage-engine integration could also change checkpoint and patch costs. The experiment used the existing Turso-backed voter group. It does not establish throughput for a SQLite-backed Limebase cluster.

A second trace matched 49 checkout-group proposals by Raft log index at eight shoppers. The median time from proposal to the later of the leader’s durable log append and the first successful follower append reply was **11.3 ms**. From that point to persistence of the leader’s committed index took another **7.9 ms**. Returning the result took a further **0.5 ms**. These are separate interval medians. The committed index tells recovery which log entries it can apply. Reducing this second wait while preserving recovery after writer loss is a more promising optimization than changing the SQL engine. [Raft log storage](https://github.com/lilienblum/limebase/blob/286bbcc175364f149fa6f9368fb9b6d4586f3ad2/limebase/src/quorum/disk/log.rs)

### Single-server write profile

Two release-build traces on the same Mac matched each of **768 eight-shopper orders** to its client response, private transaction and durable journal frame. They covered 102 commit groups, averaging **7.53 orders per flush**. Ninety groups contained all eight shoppers. With one shopper, every order required its own flush. The traced eight-shopper runs reached 633–647 orders/s at 17.1–18.2 ms p95. [Ordered SQL writer](../../limebase/src/sql/ordered.rs)

| Where one eight-shopper order spent its time                  |         Mean |
| ------------------------------------------------------------- | -----------: |
| Waiting for admission and the start of its own transaction    |      3.42 ms |
| Executing and preparing its own transaction                   |      0.47 ms |
| Waiting for the rest of its group to finish staging           |      1.60 ms |
| Publishing the group's journal frame                          |      6.13 ms |
| Client, HTTP handling and reply delivery outside those stages |      0.47 ms |
| **Client total**                                              | **12.10 ms** |

Across groups, the final device flush averaged **3.62 ms** and the preceding write-ordering barrier **0.51 ms**. Opening and checking the writer's snapshot cost **1.64 ms per group**. Within each order, the four SQL statements averaged **0.179 ms** and the WAL checkpoint **0.047 ms**. Turso's encryption and decryption calls together averaged **0.100 ms per order**, already counted in the stage timings. The trace kept encryption and journal synchronization enabled throughout. [Commit preparation](../../limebase/src/publication.rs) · [Local journal](../../limebase/src/local_publication/journal.rs)

**Creating a new journal segment accounted for most of the slowest writes.** The first append to each new 256-revision segment also flushes the initialized file and its directory entries. Four such groups accounted for **32 of the slowest 39 orders**. Their publications took **16.4–18.9 ms**. The other 736 orders had a client p95 of **13.3 ms**, compared with **18.1 ms** across all 768.

#### How much of the PostgreSQL gap can we close?

| Single-server build or fixture               | Order writes/s, 8 shoppers | Client write p95 |
| -------------------------------------------- | -------------------------: | ---------------: |
| Limebase before ARM SHA-256 acceleration     |                    648–666 |     15.7–17.1 ms |
| Hardware SHA-256                             |                    960–999 |     12.3–14.1 ms |
| Next journal segments prepared before timing |                    692–697 |          13.0 ms |
| Hardware SHA-256 and prepared segments       |                  993–1,055 |      8.9–10.0 ms |
| Local PostgreSQL, earlier comparison         |                    949–959 |     11.8–12.0 ms |

Each Limebase range spans three uninstrumented runs. We varied the run order. Every run verified all 840 acknowledged orders after killing the process and reopening the same disk. The SHA-only build enabled RustCrypto's `sha2/asm` feature on the M1 Pro. This accelerates the SHA-256 checksums and keyed hashes used in commit records, group verification and journal frames. Median throughput rose from **652 to 980 orders/s**, a **50% increase**. With one shopper the increase was smaller, from **157 to 170/s**, against PostgreSQL's earlier **200–203/s**. [Individual trials](local-write-profile-2026-11-29.csv)

The segment fixture created and synced the next three empty files and their directory entries during untimed schema setup. Each timed publication still waited for its data barrier and final flush. That experiment measured the upper bound of preparing segments before the timed workload. The subsequent implementation starts preparing one segment halfway through the current segment during normal traffic.

### Default ARM64 build and alternative hashes

The library and server now automatically select hardware SHA-256 on supported ARM64 macOS and Linux CPUs. The implementation produces the existing SHA-256 digests and HMAC-SHA-256 tags. In a bidirectional compatibility check, each release recovered all 840 orders written by the other after a process kill. The accelerated backend also passed standard SHA-256 and HMAC-SHA-256 test vectors on ARM64 macOS and Linux.

| Standalone build, eight shoppers | Median orders/s | Median write p95 |
| -------------------------------- | --------------: | ---------------: |
| Before acceleration (`47871cf`)  |             657 |          16.9 ms |
| Default hardware SHA-256         |             970 |          12.6 ms |
| BLAKE3 experiment                |             958 |          13.6 ms |

These are medians of four interleaved release runs per configuration on the same M1 Pro. Each run timed 384 orders at each concurrency, used the original journal rollover and disk flushes, and recovered all 840 acknowledged orders after restart. Eight-shopper throughput rose **48%** with hardware SHA-256. With one shopper it rose from **158 to 169 orders/s**, with p95 near **8.3 ms** in both builds. [Per-run throughput and p95](hardware-hashing-2026-11-29.csv)

The BLAKE3 build used an unkeyed digest for journal frame payloads and a keyed BLAKE3 tag for commit groups. Other hashes, including the published record digests, still used hardware SHA-256. The two builds’ checkout throughput ranges overlapped. In a separate single-threaded test, hashing a 192 KiB buffer took **91 µs with hardware SHA-256** and **107 µs with BLAKE3**. Changing the stored digest and tag would require a format change without a measured checkout gain on this host. [BLAKE3 Rust implementation and keyed mode](https://github.com/BLAKE3-team/BLAKE3)

With three live voters, eight shoppers and the local backup archive blocked, hardware SHA-256 achieved **246–249 orders/s at 51–54 ms p95**. The earlier build achieved **236–245/s at 52–53 ms** under the same conditions. Each build ran twice. After killing the leader and verifying all 840 acknowledged orders, the two survivors ran the workload again. They reached **313–320/s at 37–38 ms p95** with acceleration and **300/s at 35–36 ms** with the earlier build. Replicated writes saw a smaller throughput gain and no consistent latency improvement. All three processes shared the Mac and its SSD. [Quorum shopping and failover fixture](https://github.com/lilienblum/limebase/blob/286bbcc175364f149fa6f9368fb9b6d4586f3ad2/e2e/bench/commerce-quorum.ts)

### Journal rollover during sustained writes

The local journal now starts preparing its next 256-revision segment halfway through the current one. On a prepared segment, the first write still waits for the data barrier and the final watermark flush. Local fault tests covered four consecutive rollovers, disk-full retry, independent writers racing to create the segment, and power cuts during creation, installation and first use. [Rollover tests](../../limebase/src/local_publication/tests/rollover.rs) · [Power-cut tests](../../limebase/src/local_publication/tests/power_cut.rs)

| M1 Pro local disk                   | Orders/s, 1 shopper | Orders/s, 8 shoppers | Write p95, 8 shoppers | Write p99, 8 shoppers |
| ----------------------------------- | ------------------: | -------------------: | --------------------: | --------------------: |
| Before (`73ca299`)                  |                 149 |                  995 |              12.82 ms |              19.06 ms |
| With background segment preparation |                 155 |                1,024 |              11.05 ms |              15.55 ms |

Each cell is the median of four release runs per build, interleaved on the same Mac. Each run timed 384 two-item orders at each concurrency and verified all 840 acknowledged orders after restarting the writer. Throughput ranges overlapped. The largest improvement was at the tail, with a median write p99 reduction of 3.51 ms. One new-build run had a higher p95 than every baseline run. The replicated write path uses a different journal in redb. [Individual trial results](journal-rollover-2026-11-29.csv)

### Can consecutive Raft commit markers share a flush?

An instrumented release build timed every call to persist the committed Raft index, from entry through the return of its durable redb commit. Three local voters ran the shopping workload with the archive blocked. The test killed the leader, verified 456 acknowledged orders and repeated the workload on the two survivors. The three processes recorded 336, 654 and 654 calls respectively. Every call finished before the next began on that voter, every successive cursor advanced by one Raft entry, and the median call times were 7.91, 7.66 and 9.44 ms. A single Raft entry can contain several SQL transactions.

OpenRaft 0.10.1 awaits this call before submitting the range for state-machine apply. A batching timer here would hold up the next call. Returning early would also remove the durable replay boundary that lets a restarted voter restore its last applied view. Limebase keeps the flush. [Log persistence](https://github.com/lilienblum/limebase/blob/286bbcc175364f149fa6f9368fb9b6d4586f3ad2/limebase/src/quorum/disk/log.rs) · [State-machine replay contract](https://github.com/lilienblum/limebase/blob/286bbcc175364f149fa6f9368fb9b6d4586f3ad2/limebase/src/quorum/disk/state.rs) · [Shopping workload and leader-loss drill](https://github.com/lilienblum/limebase/blob/286bbcc175364f149fa6f9368fb9b6d4586f3ad2/e2e/bench/commerce-quorum.ts)
