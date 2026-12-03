# Stock Turso SDK hot reads

Every request fetched and checked one customer's 16 latest orders over loopback HTTP. Each build ran three trials of 65,536 requests, with the build order alternating. A replica and a filesystem backup were active. The baseline prepared the SQL that pins each native read snapshot on every call. The comparison reused that prepared statement on each connection.

| SDK method | Rows/s before | Rows/s after | Full-response p95 before | Full-response p95 after |
| ---------- | ------------: | -----------: | -----------------------: | ----------------------: |
| `all()`    |       261,955 |      282,092 |                 0.904 ms |                0.877 ms |
| `batch()`  |       440,654 |      450,118 |                 0.397 ms |                0.393 ms |

In five separate passes of 8,192 calls to `all()`, the median time to the first SDK-decoded row fell from 0.393 to 0.366 ms. First-row p95 moved from 0.881 to 0.865 ms, with overlapping runs. The application receives the array when `all()` completes. The throughput trials ran with the timing observer disabled.

Before the change, the median 16-row cursor took 4.4 µs to set up and 7.3 µs to encode its NDJSON. Its four socket writes took a combined 16.3 µs on average. The buffered pipeline used one write. The cursor executes two statements, including the SDK's trailing transaction-state check. Preparing and running the query that pins a fresh snapshot took 16.9 µs per snapshot. Reusing its compiled program brought that to 6.6 µs.

Extending buffering across SQL steps improved small reads, but withheld the last eight of 99 completed rows while the next statement waited for a snapshot. Flushing at each step boundary delivered all 99. A CPU-heavy following statement can still delay socket delivery when both steps run in the same executor poll.

A slow consumer received 262,144 rows in order (85.4 MiB). Sampled primary RSS grew by 896 KiB in the baseline and 64 KiB with the change. A mid-result SQL error reached the SDK, and reads succeeded after eight large transfers were canceled. The server streams the response while the SDK's `all()` collects it in client memory.

Run `bun e2e/bench/reads.ts --turso-sdk` against the release server to repeat the throughput benchmark. [Raw SDK trials](limebase-turso-sdk-reads.csv)
