# Tests and benchmarks

Run commands from the repository root. Mise supplies the pinned Rust, Bun, and SQLite toolchain. The local storage tests and cluster benchmarks start a disposable RustFS container and require a running Docker engine. [Task definitions](../mise.toml)

## Run the tests

| Command               | What it checks                                                                                                                             |
| --------------------- | ------------------------------------------------------------------------------------------------------------------------------------------ |
| `mise run test`       | Formatting, Clippy, TypeScript, Rust workspace tests, SDK requests, and the filesystem and RustFS end-to-end suites.                       |
| `mise run e2e rustfs` | S3-compatible publication, failure recovery, failover, replica reads, and SQLite transfers on local RustFS.                                |
| `mise run e2e scale`  | A 100-process local cluster. Pauses and interrupts replica streams, kills the leader, and verifies data across all members after takeover. |
| `mise run e2e s3`     | Storage and cluster scenarios against an existing Amazon S3 bucket.                                                                        |
| `mise run e2e r2`     | The cloud storage scenarios against an existing Cloudflare R2 bucket.                                                                      |

For a focused Rust check, run `cargo test --locked --workspace --test http_service` for the Axum and Hyper embedding paths or `cargo test --locked -p limebase --test storage_compat` for frozen bucket histories. [Embedding tests](../limebase/tests/http_service.rs) · [Storage compatibility tests](../limebase/tests/storage_compat.rs)

### Cloud test settings

The cloud suites require `LIMEBASE_STORAGE_BUCKET`, `LIMEBASE_STORAGE_ACCESS_KEY_ID`, and `LIMEBASE_STORAGE_SECRET_ACCESS_KEY`. Set `LIMEBASE_STORAGE_SESSION_TOKEN` for temporary credentials. Set `LIMEBASE_STORAGE_REGION` to your bucket’s signing region. The harness defaults to `us-east-1` for S3 and `auto` for R2. R2 also requires `LIMEBASE_STORAGE_ENDPOINT` pointing to the account’s HTTPS S3 endpoint. The CLI and the harness use the same names for custom endpoints and addressing. [Storage settings](../README.md#object-storage)

Use a test bucket. The suites print a unique `limebase-e2e/<uuid>/` or `limebase-bench/<uuid>/` prefix and clean it up on completion. Credentials need bucket listing, object reads, writes and deletes, and multipart listing and abort permissions. The S3 suite also lists and deletes object versions and delete markers. If a run is killed during teardown, its printed prefix identifies the remaining objects. [Cloud test harness](../e2e/storage.ts)

## Run a benchmark

| Command               | Measurement                                                                                                                                        |
| --------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------- |
| `mise run bench s3`   | Application requests, concurrent load, failover, and recovery on two local Limebase processes with a disposable RustFS bucket.                     |
| `mise run bench r2`   | The same workload against the configured Cloudflare R2 test bucket.                                                                                |
| `mise run bench cold` | Process launch to the first verified indexed replica row, plus storage requests and transferred bytes across 30 empty-disk replacements on RustFS. |

Each of the three application rounds starts a fresh release cluster and seeds 2,048 users with eight paid orders each. One client sends four parameterized SQL requests to the leader for each selected user. The reads fetch the profile by primary key and join it to the five most recent orders using an index on `orders(user_id, id DESC)`. The writes update the display name and insert a pending order. Reads run before writes, and each operation runs first in its pair half the time. [SQL and fixture](../e2e/bench/scenario.ts)

Each round visits five users for warm-up and 100 more for measurement. The README reports nearest-rank p50 and p95 across all 300 timed HTTP round trips per operation. Timings include reading and decoding the response. Both writes must return a commit revision. [Local results](../README.md#performance)

The remaining phases measure forwarded writes, replica reads, and 32-row updates. Separate ten-second windows run eight clients reading loyalty points, updating one shared user's points, or updating one user per client. Writers retry `SQLITE_BUSY`. The harness kills the leader, writes through the surviving peer, then starts a replacement with an empty disk. It checks the recovered names, new order details, and loyalty points against acknowledged writes. [Benchmark implementation](../e2e/bench/workload.ts)
