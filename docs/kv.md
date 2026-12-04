# KV HTTP API

The stock Unstorage Upstash driver supports `getItem`, `setItem`, `hasItem`, and `removeItem`. Use `setItem(key, value, { ttl: seconds })` for an atomic expiring write. Writing again without a TTL clears the expiry when the driver has no default TTL. The driver uses `MGET` for `getItems` and `SCAN` for `getKeys` and `clear`. Those methods return unsupported-command errors. Limebase stores keyed hashes of key names, so it cannot enumerate their original names. [Driver source](https://github.com/unjs/unstorage/blob/v1.17.6/src/drivers/upstash.ts)

Send a JSON command array in an authenticated POST to `/kv/disk/<name>/` or `/kv/memory/<name>/`. Use the same bearer token as SQL. The response contains either `result` or `error`.

| Unstorage method | KV HTTP command                                 | HTTP command behavior                                                                  |
| ---------------- | ----------------------------------------------- | -------------------------------------------------------------------------------------- |
| `getItem`        | `GET key`                                       | Returns the value, or null for absent and expired keys.                                |
| `setItem`        | `SET key value [EX seconds \| PX milliseconds]` | Atomically replaces the value and its expiry. Omitting expiry clears the previous TTL. |
| `removeItem`     | `UNLINK key [key ...]`                          | Returns the number of live keys removed.                                               |
| `hasItem`        | `EXISTS key [key ...]`                          | Counts live keys in the arguments. Repeated live keys count each time.                 |

Expiry uses the server’s absolute wall-clock time and applies immediately after restore. RocksDB reclaims expired records during compaction. An idle store can retain them until a later compaction, and earlier WALs and backups can still contain their ciphertext. Other commands and options return errors.

POST an array of command arrays to `/kv/<mode>/<name>/pipeline` to receive an ordered array of replies. Each command commits independently, including commands that follow an error. Single-command and pipeline request bodies accept up to 2 MiB of JSON. Pipelines accept up to 1,024 commands and have a 32 MiB serialized reply budget. A reply that exceeds the remaining budget returns an error. Later commands still execute.
