# KV over HTTP

Each named store has its own encrypted Turso database. Use Unstorage’s HTTP driver with a base such as `https://db.example/kv/sessions/` and an `Authorization: Bearer <token>` header. Each key is an item path. For example, Unstorage maps `session:42` to `/kv/sessions/session/42` and percent-encodes individual path segments. [Unstorage HTTP driver](https://unstorage.unjs.io/drivers/http)

| Unstorage method         | HTTP request              | Behavior                                                                                       |
| ------------------------ | ------------------------- | ---------------------------------------------------------------------------------------------- |
| `getItem` / `getItemRaw` | `GET /kv/<name>/<key>`    | Returns the stored value. Missing and expired items return HTTP 404.                           |
| `hasItem`                | `HEAD /kv/<name>/<key>`   | Returns success for a live item and 404 otherwise.                                             |
| `setItem` / `setItemRaw` | `PUT /kv/<name>/<key>`    | Replaces the value. An optional `x-ttl` header specifies a positive integer number of seconds. |
| `removeItem`             | `DELETE /kv/<name>/<key>` | Deletes an item. Removing an absent or expired item also succeeds.                             |

The maximum PUT body is 2 MiB. Use `setItemRaw` and `getItemRaw` for binary values. On a missing key, Unstorage 1.17.6 returns `null` from `getItem` and throws from `getItemRaw`. Requests to list or clear a namespace return HTTP 405.

PUT commits the value and its absolute expiration together. Omitting `x-ttl` clears the previous expiry. Reads evaluate expiry against the serving node’s clock, including on replicas and immediately after restore. GET and HEAD return the remaining TTL rounded up to whole seconds on live, expiring items. Each PUT also removes up to 16 expired rows from the same store.

Use `/kv/<name>-replica/<key>` for GET or HEAD at the node’s installed revision. A lagging replica may still hold an older value. PUT and DELETE on this URL return HTTP 405. Requests on the primary URL received by a follower are forwarded to the configured primary.

Check backup and replication progress with `limebase status --kv <name> --url <server-url>`. Force and wait for backup with `limebase backup --kv <name> --url <server-url>`. After fencing the writer, use `limebase recover --kv <name> --dir <new-writer-dir>` to recover a lost disk from the archive or a stopped replica. [Storage and recovery](storage-format.md#commits-and-recovery)

## Embed KV in Rust

Open a dedicated native database directory and reuse its handle. A write transaction can update several keys atomically. The optional expiry and the clock supplied to reads and commits are Unix timestamps in milliseconds. A read snapshot can stream live entries and their original expiration timestamps while newer writes commit.

```rust
let db = limebase::Database::open_native_local(directory, encryption_key).await?;
let mut write = db.kv_write().await?;
write.put("session:42", b"active".to_vec(), Some(now_ms + 250)).await?;
write.commit(now_ms).await?;

let snapshot = db.kv_read().await?;
let value = snapshot.get("session:42", now_ms).await?;
snapshot.finish().await?;
```
