# Storage testing and benchmarks

The default test suite uses a disposable RustFS container to exercise real S3 calls. Separate targets run the storage scenarios against an existing Amazon S3 or Cloudflare R2 bucket. The performance benchmarks cover Limebase backed by RustFS or R2 and plain Turso on local disk.

## Testing with RustFS

Start your local Docker engine and run the full suite from the repository root. Mise supplies the project toolchain.

```sh
mise run test
```

Bun builds the CLI, runs the Rust workspace and SDK tests, and exercises the cluster against both filesystem storage and RustFS. The RustFS suite starts its own `rustfs/rustfs:1.0.7` container in `beforeAll`, creates credentials and a bucket, and removes the container and its volumes in `afterAll`. Each scenario uses a fresh object prefix. Docker startup or storage-test failures fail the run. To rerun just the container-backed tests, use `mise run e2e rustfs`. The table includes scenarios from the full suite.

| Failure exercised                                                    | What the tests verify                                                                                                                                                                                              |
| -------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| SQL connection URLs under an application mount                       | The libSQL and Turso serverless SDKs read from `/foobar/databases/orders/replica/` and reject writes there. The base URL remains writable. [SDK test](../e2e/cluster.test.ts)                                      |
| A member receives SQL before it has a usable snapshot                | Its `/ready/local` returns 503. Its `/replica/` URL opens a read-only snapshot from storage on the receiving member and checks the minimum revision. [Routing test](../limebase-server/tests/cluster_readiness.rs) |
| One or eight idle databases on two members                           | A separate RustFS endpoint records every request from each process. Eight heartbeat intervals produce eight conditional PUTs from the leader and eight GETs from the follower.                                     |
| Leader killed with one corrupt commit history                        | Both survivors agree on one successor. Two healthy databases accept forwarded writes. The damaged database refuses writes until its history is repaired.                                                           |
| Conflicting environment settings in an embedded host                 | Two embedded peers use the supplied bucket, credentials, key, tokens and transport to reopen committed data and forward SQL.                                                                                       |
| Competing replacements or an active writer lost during a transaction | A fresh leader recovers acknowledged rows, drops uncommitted changes, and rejects the previous transaction handle.                                                                                                 |
| Concurrent commits and lagging replicas across named databases       | One commit consumes a transaction handle. A pinned read keeps its snapshot and reports a conflict if the client requires a newer revision.                                                                         |
| Missing or damaged checkpoints on cold startup                       | Affected databases reject reads and writes, a healthy sibling stays writable, and restoring the original objects lets recovery finish.                                                                             |
| Complete bucket outage                                               | One load balancer continues serving verified replica reads. A member joining with an empty disk stays out of rotation. Offline writes fail, and the member catches up locally after RustFS restarts.               |
| Interrupted or misrouted replication                                 | The follower retries from the last verified revision while a sibling database continues replicating.                                                                                                               |
| Lost HTTP response after a forwarded write                           | The follower reports an unknown outcome. A cold replacement finds exactly one committed row after the connection is cut.                                                                                           |
| Lost object-store replies                                            | Recovery resolves the durable outcome against the receipt, including when the caller could not determine whether a commit succeeded.                                                                               |

The RustFS suite also covers discovery after losing every node, replacing a disk at the old leader’s URL, moving an existing node while a client holds a transaction, and holding a fresh member out of rotation during a bucket outage. The partition tests check that a lone observer keeps an unreachable route and that a second observer can corroborate its removal. Changing the voting set still requires a majority.

### Empty-disk indexed read and write

The RustFS suite creates an encrypted 17,833,984-byte checkpoint with a committed patch, checks the indexed query plan, kills A and B, and starts C with an empty directory. The client uses the `/replica/` connection URL so its first read can complete before writer election. After C acknowledges an indexed update, the test kills it and reads the updated value on empty D. It then warms D as leader and E as follower, denies all S3 payload GETs, and compares full SQL scans on both nodes against the original data. A second test stalls a background request while two databases serve SQL, then fails that request and verifies that the healthy database finishes warming. [Test workload](../e2e/cold-recovery.ts)

#### Where the first read spends its time

Five fresh release processes per configuration read the same indexed row over local HTTP after the two original members were killed. Each replacement started with an empty replica directory. The timer runs from launching the process through receipt of the SQL row, with 3 ms between client retries. The host and RustFS caches were left intact. The Linux runs used a running Debian Bookworm ARM64 container and RustFS 1.0.7 on loopback. The macOS runs used a loopback metering proxy on the same M1 Pro. Medians are independent for each column.

| Release configuration            | Launch to listening | Launch to first row | Successful SQL request |
| -------------------------------- | ------------------: | ------------------: | ---------------------: |
| Linux, default trust             |             12.2 ms |         **25.8 ms** |                 4.2 ms |
| macOS, default trust             |            149.0 ms |        **166.6 ms** |                 5.7 ms |
| macOS, explicit trusted PEM file |             19.4 ms |         **36.3 ms** |                 5.4 ms |

All five Linux first reads finished in 21.7–88.7 ms. On macOS the median was previously 397.4 ms with the same 3 ms retry interval. The CLI now lets Keychain verify HTTPS peers during the handshake, eliminating two startup scans of native roots. The S3 client's native trust initialization still costs roughly 125 ms on this host. Supplying the deployment's trusted CA bundle through `SSL_CERT_FILE` avoids that scan. The metered runs used 222,685 bytes and 15 bucket requests before the first row, including cluster traffic.

Bucket latency matters even with fast process startup. For an indexed seed, the member fetches its two canonical commit records and checks their payload lengths concurrently. With the explicit PEM file, adding 4 ms to each bucket request moved the first-row median from 89.6 ms before the change to 76.9 ms after it. At 25 ms per request it moved from 343.8 to 269.2 ms. These are local delay experiments. Larger checkpoints also require more metadata. These measurements used the earlier inline range map, which required about 13.3 MiB of Base64 hashes for a 20 GiB checkpoint. The current Protobuf index puts 80 KiB of block digests in the commit for that database size. Each requested block contributes up to 4 KiB of range digests. [Checkpoint index layout](storage-format.md#on-demand-checkpoint-reads)

TurboLite publishes 86 ms for a post-and-user join against S3 Express in the same availability zone, with about 4 ms per GET. Its empty-cache benchmark evicts cached data and starts the SQL timer on an open connection. Limebase's first-row timer includes starting a replacement server and verifying its committed snapshot. The SQL workloads also differ. [TurboLite results](https://github.com/russellromney/turbolite#performance) · [Benchmark timer](https://github.com/russellromney/turbolite/blob/main/benchmark/tiered-bench.rs#L1316-L1353)

In the metered macOS release recovery test the first replica read finished before any bulk transfer. The first write was acknowledged at **6.24 s**, including 6.01 s between observing the previous lease and taking ownership. By then 17.7 MB had downloaded in background range requests. After the second crash, D used 18 bulk GETs and E used 19. Both completed the full scan with **zero S3 payload GETs**. E also served the scan with its entire bucket connection offline. The durable update was visible on D.

#### Where the first write spends its time

In three release runs before the scheduling change, C first observed the old lease at 388–392 ms after launch. Its successful conditional lease PUT completed at 7.42–7.44 s. The database ownership record followed 29–43 ms later, and the client received its write acknowledgment at 7.51–7.57 s. After each acknowledgment the test killed C and read back its update on empty D. A fresh node measures six seconds of silence from its own first observation. The old election loop checked candidate preference on the following one-second tick. [Election loop](../limebase-server/src/cluster/election.rs) · [Lease observation](../limebase/src/cluster_lease.rs)

The current default checks candidate preference on the bucket read that confirms expiry. If the last scheduled poll would land just before the six-second deadline, it moves that poll to the deadline. In four release runs before the startup trust change, C acknowledged the first write in **6.49–6.72 s**. Default SQL requests, including plain SELECTs, wait for the fenced writer. Local or replica read mode can serve a verified snapshot during the election.

```sh
LIMEBASE_TEST_RELEASE=1 mise exec -- bun test e2e/rustfs.test.ts -t 'empty-disk takeover'
```

Set `LIMEBASE_TEST_BUCKET_DELAY_MS=4` on this test command to add 4 ms per bucket-proxy request. Set `SSL_CERT_FILE` to the trusted PEM bundle used by the deployment to repeat the explicit-trust-file measurement.

Two experimental builds kept the one-second heartbeat. The first allowed takeover after three seconds of silence. It acknowledged the write in 3.53–3.62 s, but replaced a reachable leader when a proxy held one healthy renewal for 4.5 s. The second allowed early takeover only after three seconds of unchanged lease **and** a failed authenticated probe of the incumbent. It kept the conditional lease update and per-database fencing. It acknowledged the write in 3.50–3.56 s across three crash runs, preserved the row on empty D each time, and kept the original leader through the delayed renewal. In a separate repeat of the second experiment, the lease GET finished at 430 ms, takeover finished at 3.45 s, and the successful SQL request took 56 ms. These experiments used two original nodes and a local RustFS bucket.

### Cold indexed read p95

`mise run bench cold` builds a release binary and launches RustFS 1.0.7 in a disposable Docker container. Two Limebase members publish a 4,096-row table with a 35,667,968-byte encrypted checkpoint and a five-block Protobuf index. The benchmark verifies the primary-key query plan, kills both members, and starts 30 replacements one at a time. Each replacement gets an empty working directory, a new process and a dedicated metering proxy. The host filesystem and RustFS caches stay warm across samples. [Benchmark](../e2e/bench/cold.ts)

The timer starts just before spawning the replacement and stops when the HTTP client has decoded the single row from `/replica/`. The benchmark checks the row ID and a byte from the stored BLOB. This run used macOS 27.2.1 on ARM64, local HTTP for client and storage traffic, and the default certificate configuration.

| Metric through first row              |       p50 |       p95 |
| ------------------------------------- | --------: | --------: |
| Process launch to first row           | 166.16 ms | 194.15 ms |
| Query S3 response-body bytes          |   218,750 |   218,750 |
| Query S3 requests                     |        10 |        10 |
| Observed sequential query S3 rounds   |        10 |        10 |
| All S3 response-body bytes            |   289,857 |   289,857 |
| Database S3 response-body bytes       |   289,561 |   289,561 |
| All S3 requests started               |        23 |        23 |
| Observed sequential S3 request rounds |        12 |        13 |
| Observed database-only request rounds |        12 |        13 |

Percentiles use nearest rank independently for each metric. The p95-latency run itself took 10 query rounds and 12 rounds across the node. Every sample returned the row on the first SQL attempt. The query issued two index-block GETs and four image-range GETs. A concurrent startup task fetched one of those blocks again, bringing the node total to three index GETs and 9,257 index bytes for two distinct blocks out of five. The proxy verifies the exact byte range and body length of every index-block response. Bulk recovery transferred zero bytes before the row arrived.

The benchmark build tags S3 requests made by the query so its counts exclude concurrent startup traffic. At the first-row cutoff, the proxy counts response bytes already received, including partial background responses and error bodies. It reports outstanding index-block GETs separately. Each must request exactly one leaf and carry matching S3 headers once available. Each completed leaf must have its full expected length, and all query leaf reads must be complete. A HEAD contributes zero body bytes. In these 30 samples, all 23 requests had completed when the row arrived.

A round counts one step in the longest sequence of S3 requests where each response finishes before the next request starts. Overlapping requests can share a step. Database-only rounds include startup reads for this database and exclude cluster control traffic and bulk warming. Independent requests can also run sequentially, so these observed rounds measure timing and cannot establish dependencies between individual calls. [Round counter](../e2e/bench/cold-trace.ts)

## Cloud end-to-end tests

| Target                        | Command               | Required environment                                                     | Optional environment                                                            |
| ----------------------------- | --------------------- | ------------------------------------------------------------------------ | ------------------------------------------------------------------------------- |
| Disposable local RustFS       | `mise run e2e rustfs` | Running Docker engine                                                    |                                                                                 |
| Existing Amazon S3 bucket     | `mise run e2e s3`     | `AWS_BUCKET`, `AWS_REGION`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` | `AWS_SESSION_TOKEN`, `AWS_ENDPOINT_URL` or `AWS_ENDPOINT` for a custom endpoint |
| Existing Cloudflare R2 bucket | `mise run e2e r2`     | `R2_BUCKET`, `R2_ENDPOINT`, `R2_ACCESS_KEY_ID`, `R2_SECRET_ACCESS_KEY`   | `R2_SESSION_TOKEN`                                                              |

The cloud test runners launch the CLI with `--s3` and supply the bucket, region, endpoint and credentials through its AWS environment variables. The R2 runner maps its `R2_*` settings to those variables for each child process.

Use an R2 account S3 endpoint such as `https://<account-id>.r2.cloudflarestorage.com`. The cloud suites launch local Limebase processes against the selected bucket. They exercise embedded configuration, publication faults, writer failover, replica reads, transaction isolation between named databases, recovery after losing every node, and recovery from a damaged checkpoint. The RustFS suite also stops its container to exercise a total storage outage. [S3 test entry point](../e2e/s3.ts) · [R2 test entry point](../e2e/r2.ts)

Each suite prints its unique `limebase-e2e/<uuid>/` prefix. Teardown stops the test servers, aborts unfinished uploads in that prefix, and removes its objects. On S3 it also removes object versions and delete markers. Credentials need bucket listing, object reads and writes, deletes, and permission to list and abort multipart uploads. On S3, grant `s3:ListBucketVersions` and `s3:DeleteObjectVersion` for version cleanup. A cleanup error fails the suite. If the runner is forcibly killed, its printed prefix identifies the test data. [Amazon S3 version listing](https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectVersions.html)

## 100-node streaming test

With Docker running, use `mise run e2e scale` on a host with room for 100 local server processes. The test creates a disposable RustFS container. Each server has its own replica directory and listens on its own mounted HTTP URL. All 100 discover their membership through the shared bucket. A test relay on the initial leader's peer URL can pause or cut individual streams while SQL and elections continue.

The test confirms that every member sees all 100 voters and that 99 subscriptions stay open across multiple commits. It pauses two replication streams, writes three 1 MiB random blobs, and verifies progress on the other members. A paused member’s `/replica/` URL still returns its older snapshot. When asked for the new revision, that same URL reads from storage and returns the new rows while its local revision stays pinned. The test then drops one paused connection midway through a frame header. The reconnecting replica must request the exact revision and UUID it last installed. The test then kills the leader, retries an idempotent SQL write through the same surviving ingress until it receives a commit acknowledgment, and restarts the former leader. Local SQL reads and blob digests verify the acknowledged data across all 100 members. [Scale test](../e2e/cluster-scale.ts)

On November 27, 2026, two isolated runs on an Apple M1 Pro held two members at revision 3 while 98 reached revision 6. The same URL on a held member returned one row by default and four with revision 6 requested. After reconnect and leader failure, the surviving client received its first write acknowledgment **6.46 s** and **6.33 s** after the kill. All 100 members, including the rejoined writer, returned the expected rows and blob digests at revision 9.

One run overlapping the workspace suite recorded 33 extra subscription requests during the write burst and failed the persistent-stream assertion. The two isolated runs passed it. An earlier run also saw seven unexpected reconnects. The cause is unconfirmed. Set `LIMEBASE_TEST_LOGS=1` to capture server diagnostics. Earlier range-backed runs measured 9.22 and 11.82 s to acknowledge the first write after leader loss. Full-checkpoint takeover measured 13.48–14.92 s on the same host.

## Cluster benchmark

The `s3` benchmark target starts local RustFS. The `s3` end-to-end target uses your configured Amazon S3 bucket. To run the same workload against an existing Cloudflare R2 test bucket, set `R2_ENDPOINT` to the account's HTTPS S3 endpoint, `R2_BUCKET` to the bucket name, and `R2_ACCESS_KEY_ID` and `R2_SECRET_ACCESS_KEY` to its S3 credentials. Temporary credentials also use `R2_SESSION_TOKEN`. Then run `mise run bench r2`. Use the same bucket permissions as the R2 end-to-end suite, including multipart cleanup. [Cloudflare R2 S3 credentials](https://developers.cloudflare.com/r2/api/tokens/)

Each run prints its unique `limebase-bench/<uuid>/` prefix. After stopping the servers, the benchmark deletes the objects under that prefix and checks that it is empty, including on assertion failures. If the runner is forcibly killed, the printed prefix identifies the objects to remove. The local run also removes the container and its volumes. The R2 run uses the existing bucket. The two benchmarks run separately from the regular test suite.

Both storage backends run the same [release benchmark workload](../e2e/bench/workload.ts). To compare either with embedded Turso on local disk, run `mise run bench turso` on the same host, one benchmark at a time. All three targets use the same SQL, dataset shape, operation counts, concurrency and load windows. [Shared workload](../e2e/bench/scenario.json) · [Turso benchmark](../e2e/bench/turso.rs)

Each of three independent rounds starts two release-mode Limebase processes on the client host. They use incremental writes, the default read cache, and a fresh prefix and replica directories. The seed is 2,048 keyed rows, each with a counter and 512 random bytes. After five warm-up commits, the client alternates single-row updates between the writer and the forwarding peer, then measures forwarded 32-row updates. Reads through the writer and reads through the ready follower’s `/replica/` URL use the same hot key. A separate SDK HEAD request against a 64-byte object measures baseline storage latency.

Two 10-second load phases keep eight requests in flight, one per client. Readers cycle through all 2,048 keys and verify each result. Writers increment the same row through the forwarding peer. The report counts successful commits and `SQLITE_BUSY` responses separately. Other errors fail the run. For replica visibility, the benchmark polls the follower’s applied revision at 10 ms intervals, then reads the updated row through that follower’s `/replica/` URL with the acknowledged revision as its minimum. This measures when that follower can serve the row locally, even though the production endpoint can forward reads. The recovery timer starts at replacement launch, after both original processes have been killed. It includes election and ends with a writer SQL read that verifies the row count, payload length, and sum of all acknowledged increments.

The cluster's JSON output includes pooled nearest-rank p50 and p95 client latencies, sample counts, elapsed load windows, and all three recovery times. Its SQL timings include the complete loopback HTTP request and response. The R2 workload also includes the network path from the Limebase host to its bucket.

The Turso baseline calls the pinned Rust engine directly on an unencrypted temporary database file. It checks that local commits use `synchronous=FULL`. Each concurrent client has a dedicated thread and connection. A busy timeout of zero makes each contended attempt return immediately. Each round closes and reopens the file, verifies the row count, payload size and sum of all acknowledged increments, then removes the database directory. Limebase timings additionally cover HTTP, its encrypted storage and, for writes, object-store publication.

### Local Turso baseline

Measured on November 27, 2026 with Turso 0.8.4 and Rust 1.95.0 on an Apple M1 Pro with 16 GiB RAM.

| Embedded Turso, one client | Samples |       p50 |       p95 |
| -------------------------- | ------: | --------: | --------: |
| Hot-key point read         |     384 | 0.0112 ms | 0.0138 ms |
| Single-row commit          |     144 | 0.0653 ms | 0.0975 ms |

Eight readers verified 11,447,270 rows at **381,575 reads/s**. Eight writers updating one row committed 431,949 increments at **14,398 commits/s** and received 7,325,707 busy responses (**94.43%** of attempts). All three reopened databases contained the expected data.

Both clients issue their next attempt immediately, so the busy percentage depends on how quickly a rejection returns. Embedded Turso reports engine contention. Limebase can also return `SQLITE_BUSY` at the server when another transaction holds its writer permit. Compare successful commits per second alongside the busy percentage. [Server write admission](../limebase-server/src/sql.rs)

### Local RustFS results

Measured on November 27, 2026 using the Limebase server from `65ef4cd`, Rust 1.95.0, Bun 1.4.4 and RustFS 1.0.7. That revision measured replica visibility with a local-only read. The current benchmark checks the follower’s applied revision before querying its replica URL. The cluster ran on the same Apple M1 Pro as the Turso baseline, in separate runs. Docker ran the native ARM64 image with 10 CPUs and 7.8 GiB RAM available to its Linux VM.

| Client operation                                     | Samples |      p50 |      p95 |
| ---------------------------------------------------- | ------: | -------: | -------: |
| Object-store HEAD                                    |      96 |  0.84 ms |  1.58 ms |
| Single-row commit directly on leader                 |      72 | 21.82 ms | 32.62 ms |
| Single-row commit through forwarding peer            |      72 | 21.04 ms | 29.83 ms |
| 32-row commit through forwarding peer                |      48 | 22.38 ms | 31.68 ms |
| Acknowledgement to first verified local replica read |      36 | 12.33 ms | 13.20 ms |
| Sequential hot-key read on leader                    |     192 |  2.39 ms |  3.25 ms |
| Sequential hot-key read on replica                   |     192 |  1.13 ms |  1.41 ms |
| Replica point read with eight readers                | 158,044 |  1.44 ms |  2.03 ms |
| Successful forwarded commit with eight writers       |   1,616 | 20.57 ms | 30.15 ms |

With discovery enabled, a separate three-round release run killed the writer and retried an idempotent update through the surviving member. The first durable write acknowledgments arrived after **7.18, 7.30 and 8.11 seconds**. Each subsequent empty-disk recovery verified every expected row. The benchmark reports these times separately as `failoverWriteMs` and `coldRecoveryMs`.

Across the load windows, the replica served **5,268 reads/s**. The writer acknowledged **53.8 commits/s** and returned `SQLITE_BUSY` on 154,123 attempts (**98.96%**). Recovery took 7.783, 7.785 and 7.771 seconds. A fresh process verified every acknowledged update in all three rounds.

An independent three-round RustFS run on the same host measured 5,404 replica reads/s and 52.7 forwarded commits/s. Cold recovery took 7.77–7.87 seconds.

## Loopback measurements

One run used a release build of Limebase from `210d8a1`, RustFS 1.0.7, and the default read cache. Each format started with one commit containing a counter and a 1 MiB blob. The client alternated between formats for 32 single-row autocommits and 32 warm reads per format. Four additional reads per format each started with a fresh CLI process. Timings cover the complete Hrana request on loopback. Every timed read checked the counter value after the writes.

| Measurement                                       |                  Format 1 |                  Format 2 |
| ------------------------------------------------- | ------------------------: | ------------------------: |
| Update median / p95                               |          41.12 / 58.89 ms |          27.78 / 46.71 ms |
| Warm read median / p95                            |            0.84 / 1.23 ms |            0.90 / 1.17 ms |
| Cold read median (range)                          | 14.84 ms (14.42–15.29 ms) | 15.18 ms (14.95–15.85 ms) |
| Total encrypted payload bytes, including the seed |                35,278,848 |                 3,330,832 |

Format 2 wrote three checkpoints and 30 WAL segments. It stored about 91% fewer payload bytes, and its median update was about 32% faster in this run. The cold-read sample was small. Live Cloudflare R2 latency has yet to be measured.
