# Testing with RustFS

RustFS 1.0.7 passed all six Limebase S3 tests on an Apple silicon Mac, using a single server, a fresh bucket, and a loopback endpoint. The suite covers competing publications, lost replies, paged reads, recovery, and cleanup. Use the same suite against each live backend when qualifying it for deployment. [RustFS release](https://github.com/rustfs/rustfs/releases/tag/1.0.7)

With a local Docker engine running and the project's Rust and Bun toolchains installed, run these commands from the repository root. Testcontainers starts a fresh `rustfs/rustfs:1.0.7` container on a dynamically assigned loopback port. The runner creates its own credentials and bucket, runs the storage and cluster recovery tests, and removes the container and its data. The outage test stops RustFS while Limebase serves replica reads through one load-balanced SQL URL, then restarts the same bucket and verifies that writes resume. CI runs the same command.

```sh
bun install --cwd e2e --frozen-lockfile
bun e2e/rustfs.ts
```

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
