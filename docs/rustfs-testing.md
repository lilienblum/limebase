# Testing with RustFS

RustFS 1.0.7 passed all six Limebase S3 tests on an Apple silicon Mac, using a single server, a fresh bucket, and a loopback endpoint. The suite covers competing publications, lost replies, paged reads, recovery, and cleanup. Use the same suite against each live backend when qualifying it for deployment. [RustFS release](https://github.com/rustfs/rustfs/releases/tag/1.0.7)

With Rust, rustfmt, Clippy, and Docker installed, run `mise install` once to get the project's Bun and just versions. Start Docker and run the full suite from the repository root.

```sh
just test
```

Bun builds the CLI, runs the Rust workspace and SDK tests, and exercises the cluster against both filesystem storage and RustFS. The RustFS suite starts its own `rustfs/rustfs:1.0.7` container in `beforeAll`, creates credentials and a bucket, and removes the container and its volumes in `afterAll`. Each scenario uses a fresh object prefix. Docker startup or storage-test failures fail the run. To run only the RustFS cases, use `bun test e2e/rustfs.test.ts`.

| Failure exercised                                                    | What the tests verify                                                                                                                                                                            |
| -------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Competing replacements or an active writer lost during a transaction | A fresh leader recovers acknowledged rows, drops uncommitted changes, and rejects the previous transaction handle.                                                                               |
| Concurrent commits and lagging replicas across named databases       | One commit consumes a transaction handle. A pinned read keeps its snapshot and reports a conflict if the client requires a newer revision.                                                       |
| Missing or damaged checkpoints on cold startup                       | Affected databases reject reads and writes, a healthy sibling stays writable, and restoring the original objects lets recovery finish.                                                           |
| Complete bucket outage                                               | One load balancer continues serving verified replica reads. A member joining with an empty disk can forward reads. Offline writes fail, and the member catches up locally after RustFS restarts. |
| Interrupted or misrouted replication                                 | The follower retries from the last verified revision while a sibling database continues replicating.                                                                                             |
| Damaged local checkpoint on a manual read replica                    | Healthy siblings serve reads during restart. The damaged database resumes serving after its checkpoint is repaired.                                                                              |
| Lost HTTP response after a forwarded write                           | The follower reports an unknown outcome. A cold replacement finds exactly one committed row after the connection is cut.                                                                         |
| Lost object-store replies                                            | Recovery resolves the durable outcome against the receipt, including when the caller could not determine whether a commit succeeded.                                                             |

For an existing test bucket, configure `AWS_BUCKET`, `AWS_REGION`, `AWS_ENDPOINT`, and the S3 credentials and run the same suite directly. Set `AWS_ALLOW_HTTP=true` for a loopback HTTP endpoint. Tests use fresh object prefixes.

```sh
cargo test --locked -p limebase --lib tests::s3_ -- --ignored --test-threads=1
```

## Loopback measurements

One run used a release build of Limebase from `210d8a1`, RustFS 1.0.7, and the default read cache. Each format started with one commit containing a counter and a 1 MiB blob. The client alternated between formats for 32 single-row autocommits and 32 warm reads per format. Four additional reads per format each started with a fresh CLI process. Timings cover the complete Hrana request on loopback. Every timed read checked the counter value after the writes.

| Measurement                                       |                  Format 1 |                  Format 2 |
| ------------------------------------------------- | ------------------------: | ------------------------: |
| Update median / p95                               |          41.12 / 58.89 ms |          27.78 / 46.71 ms |
| Warm read median / p95                            |            0.84 / 1.23 ms |            0.90 / 1.17 ms |
| Cold read median (range)                          | 14.84 ms (14.42–15.29 ms) | 15.18 ms (14.95–15.85 ms) |
| Total encrypted payload bytes, including the seed |                35,278,848 |                 3,330,832 |

Format 2 wrote three checkpoints and 30 WAL segments. It stored about 91% fewer payload bytes, and its median update was about 32% faster in this run. The cold-read sample was small. Live Cloudflare R2 latency has yet to be measured.
