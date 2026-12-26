# KV over HTTP

See [Raft and point-in-time recovery](ha.md) for server configuration and failover.

Each named store has its own encrypted Turso database. Use Unstorage’s HTTP driver with a base such as `https://db.example/kv/sessions/` and an `Authorization: Bearer <token>` header. Each key is an item path. For example, Unstorage maps `session:42` to `/kv/sessions/session/42` and percent-encodes individual path segments. [Unstorage HTTP driver](https://unstorage.unjs.io/drivers/http)

| Unstorage method         | HTTP request              | Behavior                                                                                       |
| ------------------------ | ------------------------- | ---------------------------------------------------------------------------------------------- |
| `getItem` / `getItemRaw` | `GET /kv/<name>/<key>`    | Returns the stored value. Missing and expired items return HTTP 404.                           |
| `hasItem`                | `HEAD /kv/<name>/<key>`   | Returns success for a live item and 404 otherwise.                                             |
| `setItem` / `setItemRaw` | `PUT /kv/<name>/<key>`    | Replaces the value. An optional `x-ttl` header specifies a positive integer number of seconds. |
| `removeItem`             | `DELETE /kv/<name>/<key>` | Deletes an item. Removing an absent or expired item also succeeds.                             |

The maximum PUT body is 2 MiB. Use `setItemRaw` and `getItemRaw` for binary values. On a missing key, Unstorage 1.17.6 returns `null` from `getItem` and throws from `getItemRaw`. Requests to list or clear a namespace return HTTP 405.

PUT commits the value and its absolute expiration together. Omitting `x-ttl` clears the previous expiry. Reads evaluate expiry against the serving node’s clock, including on replicas and immediately after restore. GET and HEAD return the remaining TTL rounded up to whole seconds on live, expiring items. Each PUT also removes up to 16 expired rows from the same store.

Use `/kv/<name>-replica/<key>` for read-only GET or HEAD at the installed revision. Results can lag. A reader can forward to the leader while catching up. PUT and DELETE on this URL return HTTP 405. Any node forwards regular requests to the current leader.

## Backups

With an archive, KV publishes full images of changed stores, hourly by default. Set `--full-backup-interval SECONDS` on every voter to change the interval for both SQL and KV. Live replicas receive changes between backups.

A KV restore recovers the latest confirmed full backup. Loss of the voting group can lose later writes. There is no point-in-time recovery between KV backups.

To bound storage, set an explicit interval and add `--prune-backups`. This keeps two verified generations for both SQL and KV. Omitting the flag retains all backups. Each KV checkpoint can cost up to a full store upload, so choose an interval that fits both recovery needs and write volume.

For an archive under `./backups`, request a full image and restore it to a fresh standalone directory.

```sh
limebase backup --url http://127.0.0.1:8080 --kv sessions
limebase status --url http://127.0.0.1:8080 --kv sessions --json
limebase recover --archive-dir ./backups --kv sessions --dir ./kv-copy
```

For S3, omit `--archive-dir` and supply the original bucket settings and prefix. Keep the restored copy separate from the voting group. [Storage and recovery](storage-format.md#commits-and-recovery)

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
