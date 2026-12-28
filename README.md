![Limebase beside a block of limestone with a lime-green mineral vein](docs/brand/readme-header.webp)

# Limebase

Limebase is a self-hosted SQL and key-value database built on [Turso MVCC](https://github.com/tursodatabase/turso). Run it as a server or embed it in Rust.

## Goals

- Keep local reads fast with Turso MVCC, even during writes.
- Reduce network latency by placing read replicas near your app.
- Fail over automatically if one of three voters goes down.
- Restore SQL databases to a point in time using backups in object storage.

[Cluster setup](docs/ha.md) · [KV API](docs/kv.md) · [Storage and recovery](docs/storage-format.md) · [Q&A](#qa)

## Quickstart

Build from this checkout. Generate the secrets once and keep them for restarts. Store the encryption key separately from your backups.

```sh
cargo build --locked --release -p limebase-server --bin limebase
export PATH="$PWD/target/release:$PATH"
export LIMEBASE_AUTH_TOKEN="$(openssl rand -base64 32)"
export LIMEBASE_ENCRYPTION_KEY="$(openssl rand -base64 32)"
export LIMEBASE_URL=http://127.0.0.1:8080

limebase --dir ./node &
```

This starts a standalone server without backups. To [back up to object storage](#object-storage), replace the last command with the bucket setup below.

Once the server is ready, run these commands in the same shell.

```sh
limebase query --url "$LIMEBASE_URL" "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)"
limebase query --url "$LIMEBASE_URL" "INSERT INTO notes (body) VALUES ('hello')"
limebase query --url "$LIMEBASE_URL" "SELECT * FROM notes"
```

For automatic failover, [run three voters](docs/ha.md#try-three-voters-on-one-machine) on separate hosts. Use [WireGuard](https://www.wireguard.com/) for a private, encrypted network between them.

**Start v1 with fresh data directories and an empty archive location.** There is no in-place upgrade. [Moving data from an older release](docs/storage-format.md#starting-v1)

## Connect an application

Use `@tursodatabase/serverless` or `@libsql/client` with the server URL and bearer token. The CLI uses `main` as the default SQL database.

```ts
import { connect } from "@tursodatabase/serverless";

const url = process.env.LIMEBASE_URL + "/sql/main";
const authToken = process.env.LIMEBASE_AUTH_TOKEN;
const db = connect({ url, authToken });
console.log(await db.all("SELECT * FROM notes"));
db.close();
```

| Route                                       | Cluster behavior                                                   |
| ------------------------------------------- | ------------------------------------------------------------------ |
| `/sql/<name>`, `/kv/<name>`                 | Any node routes writes and consistent reads to the elected leader. |
| `/sql/<name>-replica`, `/kv/<name>-replica` | Read-only access to a local copy that can lag behind the leader.   |

Use [Unstorage](https://unstorage.unjs.io/drivers/http) SDK for KV. This session expires after 60 seconds.

```ts
import { createStorage } from "unstorage";
import httpDriver from "unstorage/drivers/http";

const sessions = createStorage({
  driver: httpDriver({
    base: process.env.LIMEBASE_URL + "/kv/sessions/",
    headers: { Authorization: `Bearer ${process.env.LIMEBASE_AUTH_TOKEN}` },
  }),
});

await sessions.setItem("42", { user: "alice" }, { ttl: 60 });
console.log(await sessions.getItem("42")); // { user: "alice" }
```

## Backups and recovery

The leader compresses and uploads backups asynchronously. Unchanged databases skip scheduled uploads.

| Data | Recovery points                        | Default full backup for changed data |
| ---- | -------------------------------------- | ------------------------------------ |
| SQL  | Initial full image, then changed pages | Daily                                |
| KV   | Full images only                       | Hourly                               |

SQL export runs roughly once a second and saves the final version of each changed page. KV recovery stops at the last confirmed full backup.

### Object storage

Set `LIMEBASE_STORAGE_BUCKET` and `LIMEBASE_STORAGE_REGION` on every voter. For static credentials, set `LIMEBASE_STORAGE_ACCESS_KEY_ID` and `LIMEBASE_STORAGE_SECRET_ACCESS_KEY`. Temporary credentials also need `LIMEBASE_STORAGE_SESSION_TOKEN`. Set `LIMEBASE_STORAGE_ENDPOINT` for a custom provider.

Start a single voter with a fresh directory.

```sh
limebase --dir ./voter --bucket &
```

Limebase writes under `limebase/v1/` in the bucket. With `--storage-prefix prod`, backups for `main` go under `prod/limebase/v1/sql/main/`. Earlier unversioned objects stay untouched.

### Restore a SQL database

After running the SQL example on the voter, request a backup and check its confirmed position. Use the same bucket settings, storage prefix and encryption key for recovery.

```sh
limebase backup --url "$LIMEBASE_URL" --database main
limebase status --url "$LIMEBASE_URL" --database main --json
limebase recover --database main --dir ./restored
limebase query --dir ./restored "SELECT * FROM notes"
```

`recover` creates an independent standalone copy in a fresh directory. Use [`--at` for SQL](docs/ha.md#recover-a-sql-point) to select the last confirmed point at or before a time within retained history. Keep the copy separate from the original cluster and archive.

## Embed Limebase in Rust

Use `Database::open(directory, key).await?` for standalone SQL and [`Kv::open`](docs/kv.md#embed-kv-in-rust) for KV. To serve a cluster from a Tokio application, enable the `ha` feature.

```toml
[dependencies]
limebase = { path = "../limebase/limebase", features = ["ha"] }
```

Use `ha::Config::initialize_voter(&topology)` once per member of a new unguarded three-voter cluster. Use `ha::Config::router()` to restart a voter or start a single voter and `ha::ReplicaConfig::router()` for readers. The embedded API can [query the cluster directly](docs/ha.md#query-a-cluster-from-rust), [reload addresses and leader preference](docs/ha.md#live-routing-in-embedded-rust), and [promote or demote eligible machines](docs/ha.md#changing-votes-in-embedded-rust) without restarting the application.

## Q&A

### Is a leader different from a voter?

Voters elect one of their own to lead. A three-voter cluster has one leader and two other voters. [Check a node’s role and state](docs/ha.md#check-the-local-node-in-rust) in Rust or use `limebase status --json`.

### Can I add or replace a server?

Start a reader at any time with `--read-replica --join <voter-url>` and the cluster credentials. Other voters can also [discover the roster](docs/ha.md#discover-voters-from-a-seed) at startup. To move a voter, keep its disk and change its route. Rebuilding a lost disk requires its separate voter guard and a surviving quorum. See [adding or replacing a server](docs/ha.md#adding-or-replacing-a-server).

### What happens if the leader fails?

With three voters, the other two can elect a leader and continue. Clients must reach a surviving node. Check the outcome of an interrupted write before retrying it. A lone survivor of a three-voter group cannot accept writes.

### Can I choose the leader?

Set `--preferred-leader` to the same voter URL on hosts that specify the roster. Nodes using `--join` inherit it. Once that voter is reachable and caught up, the group can transfer leadership back to it.

### How do read replicas catch up?

[Read replicas](docs/ha.md#non-voting-read-replicas) follow committed changes from the leader. A reader that misses too much history installs a fresh copy. Readers never count toward quorum. Use the regular route when you need to see your last write.

### Does a write wait for the bucket?

No. A successful write requires durable storage on a majority of voters. If the whole group is lost, writes newer than the last confirmed backup can be lost too. A bucket outage can block opening a new store and delay journal cleanup.

### How do I limit backup storage?

Set `--full-backup-interval` in seconds and add `--prune-backups` on every voter. The interval applies to both SQL and KV. Limebase keeps two verified full generations and their dependent changes. Without pruning, history keeps growing.

### How do I create another database?

Use a new name in the URL. Limebase opens databases on demand. Repeat `--database <name>` on each node to restrict access to a list. Every node stores all databases in the group.

### Where can I configure SQL limits?

See the [query limits](docs/storage-format.md#sql-execution-limits) and [statement cache](docs/storage-format.md#sql-statement-cache) settings.

### What does the encryption key protect?

It protects database pages, log payloads and backups. Database names appear in URLs, local paths, journal metadata and object keys. Use opaque IDs for sensitive names. [Files exported with `limebase dump`](docs/storage-format.md#database-transfers) are unencrypted.

### Why is it called Limebase?

Limestone can seal its own cracks. Limebase can elect a new leader and rebuild a replica after an outage.

## License

MIT. See [LICENSE](LICENSE).
