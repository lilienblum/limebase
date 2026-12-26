# KV over HTTP

For the separate Raft voter layout, quorum writes, backup schedule and SQL timeline, see [Raft and point-in-time recovery](ha.md). The fixed-primary recovery procedures below apply to the default deployment.

Each named store has its own encrypted Turso database. Use Unstorage’s HTTP driver with a base such as `https://db.example/kv/sessions/` and an `Authorization: Bearer <token>` header. Each key is an item path. For example, Unstorage maps `session:42` to `/kv/sessions/session/42` and percent-encodes individual path segments. [Unstorage HTTP driver](https://unstorage.unjs.io/drivers/http)

| Unstorage method         | HTTP request              | Behavior                                                                                       |
| ------------------------ | ------------------------- | ---------------------------------------------------------------------------------------------- |
| `getItem` / `getItemRaw` | `GET /kv/<name>/<key>`    | Returns the stored value. Missing and expired items return HTTP 404.                           |
| `hasItem`                | `HEAD /kv/<name>/<key>`   | Returns success for a live item and 404 otherwise.                                             |
| `setItem` / `setItemRaw` | `PUT /kv/<name>/<key>`    | Replaces the value. An optional `x-ttl` header specifies a positive integer number of seconds. |
| `removeItem`             | `DELETE /kv/<name>/<key>` | Deletes an item. Removing an absent or expired item also succeeds.                             |

The maximum PUT body is 2 MiB. Use `setItemRaw` and `getItemRaw` for binary values. On a missing key, Unstorage 1.17.6 returns `null` from `getItem` and throws from `getItemRaw`. Requests to list or clear a namespace return HTTP 405.

PUT commits the value and its absolute expiration together. Omitting `x-ttl` clears the previous expiry. Reads evaluate expiry against the serving node’s clock, including on replicas and immediately after restore. GET and HEAD return the remaining TTL rounded up to whole seconds on live, expiring items. Each PUT also removes up to 16 expired rows from the same store.

Use `/kv/<name>-replica/<key>` for GET or HEAD at the node’s installed revision. A lagging replica may still hold an older value. When its history expires, new GET and HEAD requests go to the primary’s read-only endpoint until the replica rebuilds and catches up. PUT and DELETE on this URL return HTTP 405. Requests on the primary URL received by a follower are forwarded to the configured primary.

## Backups

With a bucket or filesystem archive, KV stores publish **full checkpoints only**. The first write after a checkpoint starts a one-hour timer. Further writes do not delay it. An idle store skips uploads. Override the interval with `--full-backup-interval SECONDS` on the writer. This also sets the SQL full checkpoint interval. SQL continues streaming its log. Live replicas still receive KV changes directly between backups.

A KV restore from storage recovers the latest confirmed checkpoint. Losing the primary disk and all newer replicas can lose an interval of writes, plus upload and outage time. There is no KV point-in-time recovery between checkpoints. A restart with unarchived changes triggers a full backup. A failed upload retries as a full backup.

To bound storage, set an explicit interval and add `--prune-backups`. This keeps two verified generations for both SQL and KV. Omitting the flag retains all backups. Each KV checkpoint can cost up to a full store upload, so choose an interval that fits both recovery needs and write volume.

Check backup and replication progress with `limebase status --kv <name> --url <server-url>`. Request a checkpoint covering the current revision with `limebase backup --kv <name> --url <server-url>`. After fencing the writer, use `limebase recover --kv <name> --dir <new-writer-dir>` to recover a lost disk from the archive or a stopped replica. [Storage and recovery](storage-format.md#commits-and-recovery)

## Embed KV in Rust

Open a dedicated directory with `limebase::Kv`. Clone the handle to share the store between tasks. Each successful write is committed locally.

```rust
use std::time::Duration;
use limebase::Kv;

let kv = Kv::open(directory, encryption_key).await?;
kv.set("session:42", b"active".to_vec(), Some(Duration::from_millis(250))).await?;
let value = kv.get("session:42").await?;
let removed = kv.remove("session:42").await?;
```

For a consistent export, `kv.snapshot()` pins both the committed revision and the time used to evaluate expiry. Its `entries()` cursor returns live keys with their original expiration timestamps. For an atomic import, use `kv.begin_write()`, call `set_until` with the absolute Unix expiration in milliseconds, then call `commit()`. Dropping an uncommitted batch discards its changes.
