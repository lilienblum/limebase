# Redis clients and queue workflows

HTTP clients select a store with `/kv/disk/<name>/` or `/kv/memory/<name>/`. The stock Upstash TypeScript client can send a single command or use its default automatic pipelines. Each command in a pipeline commits independently.

For a persistent Redis connection, enable the primary's optional RESP listener. The username selects the store, and the password is the same bearer token used for HTTP.

```sh
limebase --dir ./data --listen 127.0.0.1:8080 --redis-listen 127.0.0.1:6379
```

```ts
import Redis from "ioredis";

const jobs = new Redis({
  host: "127.0.0.1",
  port: 6379,
  username: "disk/jobs",
  password: process.env.LIMEBASE_AUTH_TOKEN,
});
await jobs.lpush("ready", "job:42");
const job = await jobs.blmove("ready", "processing", "RIGHT", "LEFT", 5);
// After processing succeeds, acknowledge this reservation.
if (job !== null) await jobs.lrem("processing", 1, job);
await jobs.quit();
```

A list move reserves a job atomically. If the worker dies before acknowledgment, the processing list retains the job. Applications that implement their own queue must also implement recovery of abandoned reservations. Use separate connections for blocking consumers and subscribers. Concurrent blocked consumers race to reserve each available item. Use a private network or TLS-terminating proxy for the plain TCP listener.

## Commands

| Family                   | Commands                                                                                                                                                             |
| ------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Strings, expiry and time | `GET`, `MGET`, `SET` (including `NX`, `XX`, `EX`, `PX`), `SETEX`, `PSETEX`, `INCR`, `EXISTS`, `DEL`, `EXPIRE`, `PEXPIRE`, `TTL`, `PTTL`, `TIME`                      |
| Lists                    | `LPUSH`, `RPUSH`, `LPOP`, `RPOP`, `LLEN`, `LINDEX`, `LRANGE`, `LTRIM`, `LREM`, `LMOVE`, `RPOPLPUSH`, `BLMOVE`, `BLPOP`, `BRPOP`, `BRPOPLPUSH`                        |
| Hashes                   | `HSET`, `HSETNX`, `HGET`, `HGETALL`, `HKEYS`, `HVALS`, `HDEL`, `HLEN`, `HEXISTS`, `HINCRBY`, `HMGET`, `HMSET`                                                        |
| Sets                     | `SADD`, `SREM`, `SMEMBERS`, `SCARD`, `SISMEMBER`                                                                                                                     |
| Sorted sets              | `ZADD`, `ZREM`, `ZCARD`, `ZSCORE`, `ZINCRBY`, `ZCOUNT`, `ZRANGE`, `ZREVRANGE`, `ZRANGEBYSCORE`, `ZREVRANGEBYSCORE`, `ZREMRANGEBYSCORE`, `ZREMRANGEBYRANK`, `ZPOPMIN` |
| Pub/sub                  | `PUBLISH`, plus `SUBSCRIBE`, `UNSUBSCRIBE`, `PSUBSCRIBE`, `PUNSUBSCRIBE` over TCP. Upstash HTTP supports individual channel subscriptions.                           |
| Scripting                | `EVAL`, `EVALSHA`, `SCRIPT LOAD`, `SCRIPT EXISTS`, `SCRIPT FLUSH`                                                                                                    |
| Transactions (TCP)       | `WATCH`, `UNWATCH`, `MULTI`, `EXEC`, `DISCARD`                                                                                                                       |
| Connection (TCP)         | `AUTH`, `HELLO 2`, `PING`, `ECHO`, `INFO`, `SELECT 0`, `CLIENT ID`, `CLIENT GETNAME`, `CLIENT SETNAME`, `RESET`, `QUIT`                                              |

Commands and options outside the implemented subset return errors. An HTTP pipeline accepts up to 1,024 commands and has a 32 MiB serialized reply budget. TCP uses RESP2 and database zero.

A plain `SET` replaces the value and clears its TTL. `SET EX` and `SET PX` write the value and absolute expiry together. `GET` returns null when a key is missing or expired. `DEL` counts distinct live keys removed. `EXPIRE` returns 0 for a missing key or 1 for a live key, and a nonpositive timeout deletes a live key immediately. Mutating a collection preserves its TTL. Removing its last member deletes the key.

`PUBLISH` fans out to currently connected subscribers in the selected store. Subscriptions and notifications are transient. Delivery order is preserved within one channel. A subscriber that falls behind can disconnect. Reconnect and read durable state after a disconnect. The HTTP client receives UTF-8 event data and requires channel names without commas or line breaks. Native RESP supports binary channel names and payloads.

Collections are stored as encrypted records. A collection mutation reads and rewrites that key's collection, so memory and write cost grow with its size. The published KV benchmarks measure string operations.

A transaction or script holds the store writer lock and commits its successful mutations in one RocksDB write batch. An expired or changed watched key aborts a conditional `EXEC`. As in Redis, a runtime error in a script can leave earlier commands in that script committed. Notifications are emitted after the commit. The process-local script cache starts empty after restart.

Scripts run in a restricted Lua 5.1 environment with `redis.call`, `redis.pcall`, JSON and MessagePack helpers. Source is limited to 128 KiB, the VM to 16 MiB and each invocation to 4,096 Redis calls. Instruction and elapsed-time checks bound execution. Scripts that require other Lua libraries or unsupported Redis commands return an error. Redis Streams, Cluster, Sentinel and RESP3 are outside the supported interface.

## Tested queue workflows

| Stock client                                       | End-to-end coverage                                                                                                                                               |
| -------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [Bull 4.16.5](https://github.com/OptimalBits/bull) | Enqueue a delayed job, kill and restart the primary, retry a failed attempt, and observe the completed result on a separate connection.                           |
| [Celery 5.7.0](https://github.com/celery/celery)   | Publish through the stock Kombu Redis broker, retry after a countdown, acknowledge after execution, and retrieve and forget the result through the Redis backend. |
| [Huey 3.5.4](https://github.com/coleifer/huey)     | Enqueue tasks, run a stock worker, schedule work, retry on failure, and retrieve results.                                                                         |

For URL-based clients, percent-encode the username and token separately. For example, the username `disk/jobs` becomes `disk%2Fjobs` in `redis://disk%2Fjobs:<encoded-token>@127.0.0.1:6379/0`. Configure both the broker and result backend with this URL for Celery. For Huey with redis-py 8, append `?protocol=2`.

## What queue clients need

Sidekiq's basic fetch and Celery's Redis broker use blocking list pops. Celery also maintains unacknowledged deliveries in a hash and sorted set, and uses pub/sub for fanout. Laravel reserves and migrates jobs using Lua and sorted sets. Bull uses separate command, blocking, and subscriber connections. BullMQ’s default backend uses atomic scripts for transitions and Redis Streams for queue events. Each library exercises a different subset of Redis. [Sidekiq fetch](https://github.com/sidekiq/sidekiq/blob/main/lib/sidekiq/fetch.rb) · [Celery Redis transport](https://github.com/celery/kombu/blob/main/kombu/transport/redis.py) · [Laravel Redis queue](https://github.com/laravel/framework/blob/13.x/src/Illuminate/Queue/RedisQueue.php) · [Bull connections](https://github.com/OptimalBits/bull/blob/develop/REFERENCE.md) · [BullMQ architecture](https://docs.bullmq.io/guide/architecture)
