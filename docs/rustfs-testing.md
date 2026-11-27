# Storage testing and benchmarks

The default test suite uses a disposable RustFS container to exercise real S3 calls. Separate targets run the storage scenarios against an existing Amazon S3 or Cloudflare R2 bucket. The performance benchmark runs on local RustFS or remote R2.

## Testing with RustFS

Start your local Docker engine and run the full suite from the repository root. Mise supplies the project toolchain.

```sh
mise run test
```

Bun builds the CLI, runs the Rust workspace and SDK tests, and exercises the cluster against both filesystem storage and RustFS. The RustFS suite starts its own `rustfs/rustfs:1.0.7` container in `beforeAll`, creates credentials and a bucket, and removes the container and its volumes in `afterAll`. Each scenario uses a fresh object prefix. Docker startup or storage-test failures fail the run. To rerun just the container-backed tests, use `mise run e2e rustfs`. The table includes scenarios from the full suite.

| Failure exercised                                                    | What the tests verify                                                                                                                                                                            |
| -------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Conflicting environment settings in an embedded host                 | Two embedded peers use the supplied bucket, credentials, key, tokens and transport to reopen committed data and forward SQL.                                                                     |
| Competing replacements or an active writer lost during a transaction | A fresh leader recovers acknowledged rows, drops uncommitted changes, and rejects the previous transaction handle.                                                                               |
| Concurrent commits and lagging replicas across named databases       | One commit consumes a transaction handle. A pinned read keeps its snapshot and reports a conflict if the client requires a newer revision.                                                       |
| Missing or damaged checkpoints on cold startup                       | Affected databases reject reads and writes, a healthy sibling stays writable, and restoring the original objects lets recovery finish.                                                           |
| Complete bucket outage                                               | One load balancer continues serving verified replica reads. A member joining with an empty disk can forward reads. Offline writes fail, and the member catches up locally after RustFS restarts. |
| Interrupted or misrouted replication                                 | The follower retries from the last verified revision while a sibling database continues replicating.                                                                                             |
| Damaged local checkpoint on a manual read replica                    | Healthy siblings serve reads during restart. The damaged database resumes serving after its checkpoint is repaired.                                                                              |
| Lost HTTP response after a forwarded write                           | The follower reports an unknown outcome. A cold replacement finds exactly one committed row after the connection is cut.                                                                         |
| Lost object-store replies                                            | Recovery resolves the durable outcome against the receipt, including when the caller could not determine whether a commit succeeded.                                                             |

## Cloud end-to-end tests

| Target                        | Command               | Required environment                                                     | Optional environment                                         |
| ----------------------------- | --------------------- | ------------------------------------------------------------------------ | ------------------------------------------------------------ |
| Disposable local RustFS       | `mise run e2e rustfs` | Running Docker engine                                                    |                                                              |
| Existing Amazon S3 bucket     | `mise run e2e s3`     | `AWS_BUCKET`, `AWS_REGION`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` | `AWS_SESSION_TOKEN`, `AWS_ENDPOINT` for a custom S3 endpoint |
| Existing Cloudflare R2 bucket | `mise run e2e r2`     | `R2_BUCKET`, `R2_ENDPOINT`, `R2_ACCESS_KEY_ID`, `R2_SECRET_ACCESS_KEY`   | `R2_SESSION_TOKEN`                                           |

Use an R2 account S3 endpoint such as `https://<account-id>.r2.cloudflarestorage.com`. The cloud suites launch local Limebase processes against the selected bucket. They exercise embedded configuration, publication faults, writer failover, replica reads, transaction isolation between named databases, recovery after losing every node, and recovery from a damaged checkpoint. The RustFS suite also stops its container to exercise a total storage outage. [S3 test entry point](../e2e/s3.ts) · [R2 test entry point](../e2e/r2.ts)

Each suite prints its unique `limebase-e2e/<uuid>/` prefix. Teardown stops the test servers, aborts unfinished uploads in that prefix, and removes its objects. On S3 it also removes object versions and delete markers. Credentials need bucket listing, object reads and writes, deletes, and permission to list and abort multipart uploads. On S3, grant `s3:ListBucketVersions` and `s3:DeleteObjectVersion` for version cleanup. A cleanup error fails the suite. If the runner is forcibly killed, its printed prefix identifies the test data. [Amazon S3 version listing](https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectVersions.html)

## Cluster benchmark

The `s3` benchmark target starts local RustFS. The `s3` end-to-end target uses your configured Amazon S3 bucket. To run the same workload against an existing Cloudflare R2 test bucket, set `R2_ENDPOINT` to the account's HTTPS S3 endpoint, `R2_BUCKET` to the bucket name, and `R2_ACCESS_KEY_ID` and `R2_SECRET_ACCESS_KEY` to its S3 credentials. Temporary credentials also use `R2_SESSION_TOKEN`. Then run `mise run bench r2`. Use the same bucket permissions as the R2 end-to-end suite, including multipart cleanup. [Cloudflare R2 S3 credentials](https://developers.cloudflare.com/r2/api/tokens/)

Each run prints its unique `limebase-bench/<uuid>/` prefix. After stopping the servers, the benchmark deletes the objects under that prefix and checks that it is empty, including on assertion failures. If the runner is forcibly killed, the printed prefix identifies the objects to remove. The local run also removes the container and its volumes. The R2 run uses the existing bucket. The two benchmarks run separately from the regular test suite.

Both commands run the same [release benchmark workload](../e2e/bench/workload.ts). [Local RustFS entry point](../e2e/bench/s3.ts) · [Remote R2 entry point](../e2e/bench/r2.ts)

Each of three independent rounds starts two release-mode Limebase processes on the client host. They use incremental writes, the default read cache, and a fresh prefix and replica directories. The seed is 2,048 keyed rows, each with a counter and 512 random bytes. After five warm-up commits, the client alternates single-row updates between the writer and the forwarding peer, then measures forwarded 32-row updates. Reads through the writer and reads pinned to the follower use the same hot key. A separate SDK HEAD request against a 64-byte object measures baseline storage latency.

Two 10-second load phases keep eight requests in flight, one per client. Readers cycle through all 2,048 keys and verify each result. Writers increment the same row through the forwarding peer. The report counts successful commits and `SQLITE_BUSY` responses separately. Other errors fail the run. For replica visibility, the client requests the acknowledged revision and polls every 10 ms until it reads the new value. The recovery timer starts at replacement launch, after both original processes have been killed. It includes election and ends with a writer SQL read that verifies the row count, payload length, and sum of all acknowledged increments.

The JSON output includes pooled nearest-rank p50 and p95 client latencies, sample counts, elapsed load windows, and all three recovery times. SQL timings include the complete loopback HTTP request and response. The R2 workload also includes the network path from the Limebase host to its bucket.

### Local RustFS results

Measured on November 27, 2026 using Limebase `775d9b5`, Rust 1.95.0, Bun 1.4.4, and RustFS 1.0.7. The Apple M1 Pro host had 16 GiB RAM. Docker ran the native ARM64 image with 10 CPUs and 7.8 GiB RAM available to its Linux VM. All processes ran on the same machine.

| Client operation                                     | Samples |      p50 |      p95 |
| ---------------------------------------------------- | ------: | -------: | -------: |
| Object-store HEAD                                    |      96 |  0.89 ms |  1.52 ms |
| Single-row commit directly on leader                 |      72 | 21.27 ms | 31.72 ms |
| Single-row commit through forwarding peer            |      72 | 21.13 ms | 26.73 ms |
| 32-row commit through forwarding peer                |      48 | 21.73 ms | 32.02 ms |
| Acknowledgement to first verified local replica read |      36 | 13.13 ms | 13.56 ms |
| Sequential hot-key read on leader                    |     192 |  2.19 ms |  2.76 ms |
| Sequential hot-key read on replica                   |     192 |  1.06 ms |  1.36 ms |
| Replica point read with eight readers                | 166,457 |  1.39 ms |  1.79 ms |
| Successful forwarded commit with eight writers       |   1,625 | 20.83 ms | 31.21 ms |

Across the load windows, the replica served 5,548 reads/s. The writer acknowledged 54.1 commits/s and returned `SQLITE_BUSY` on 160,787 attempts (99.0%). Each busy response ended that attempt. The next request started immediately. Recovery took 7.829, 7.843, and 7.822 seconds. The recovered history includes the writes completed during that round's load window.

A second `mise run bench s3` on the same host measured 5,543 replica reads/s and 54.2 forwarded commits/s across three fresh rounds. Cold recovery took 7.81–7.83 seconds and verified every acknowledged increment in each round.

## Loopback measurements

One run used a release build of Limebase from `210d8a1`, RustFS 1.0.7, and the default read cache. Each format started with one commit containing a counter and a 1 MiB blob. The client alternated between formats for 32 single-row autocommits and 32 warm reads per format. Four additional reads per format each started with a fresh CLI process. Timings cover the complete Hrana request on loopback. Every timed read checked the counter value after the writes.

| Measurement                                       |                  Format 1 |                  Format 2 |
| ------------------------------------------------- | ------------------------: | ------------------------: |
| Update median / p95                               |          41.12 / 58.89 ms |          27.78 / 46.71 ms |
| Warm read median / p95                            |            0.84 / 1.23 ms |            0.90 / 1.17 ms |
| Cold read median (range)                          | 14.84 ms (14.42–15.29 ms) | 15.18 ms (14.95–15.85 ms) |
| Total encrypted payload bytes, including the seed |                35,278,848 |                 3,330,832 |

Format 2 wrote three checkpoints and 30 WAL segments. It stored about 91% fewer payload bytes, and its median update was about 32% faster in this run. The cold-read sample was small. Live Cloudflare R2 latency has yet to be measured.
