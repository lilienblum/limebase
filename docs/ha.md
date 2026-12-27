# Raft and point-in-time recovery

All databases share a Raft group. Each node stores a copy of every database.
Run the same build on every host and start v1 with fresh directories. Use a
unique cluster ID for each new group, including after disaster recovery.

| Deployment                                   | Durable write acknowledgement   | When a host fails                     |
| -------------------------------------------- | ------------------------------- | ------------------------------------- |
| Standalone (no voters or archive configured) | Local database                  | Restart with the same disk            |
| One voter                                    | Local database and Raft journal | Restart the voter or restore a backup |
| Three voters                                 | Two voters                      | The surviving pair can elect a leader |

Add [read replicas](#non-voting-read-replicas) to either Raft deployment.
The CLI uses a fixed voting set. The embedded Rust API also supports
[live changes to voting membership](#changing-votes-in-embedded-rust).

## Adding or replacing a server

| Situation                              | Action                                                                                                                                                            |
| -------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| One of three voters goes offline       | Let the other two elect a leader if needed. Restart the failed voter with its own disk and identity.                                                              |
| You need more local reads              | [Start a read replica](#non-voting-read-replicas) on a fresh disk. The voting set stays the same.                                                                 |
| You are moving a voter to new hardware | Stop and fence the old process. Move its disk and any separate guard together. Keep the ID and [update the address](#live-routing-in-embedded-rust) if needed.    |
| A voter lost its disk                  | With the original guard and a surviving quorum, [rebuild the voter](#automatic-repair-after-one-voter-loses-its-disk).                                            |
| A different machine should have a vote | In a managed Rust group, [submit the new voting set](#changing-votes-in-embedded-rust) on the elected leader. The replacement must already be an eligible member. |

An outage never changes who can vote. An independent reader cannot become
a voter automatically. A new voting identity outside the original roster
requires a new group.

## Try three voters on one machine

Build the server using the [quickstart](../README.md#quickstart). Generate these
values once for a new cluster and keep them safe. Every voter needs the same
values. The encryption key is also required for recovery.

```sh
umask 077
export LIMEBASE_AUTH_TOKEN="$(openssl rand -base64 32)"
export LIMEBASE_ENCRYPTION_KEY="$(openssl rand -base64 32)"
export LIMEBASE_RAFT_TOKEN="$(openssl rand -base64 32)"
export CLUSTER_ID="$(bun -e 'console.log(crypto.randomUUID())')"

start_voter() {
  limebase --dir "./node-$1" --node-id "$1" --listen "127.0.0.1:810$1" \
    --cluster-id "$CLUSTER_ID" --preferred-leader 1 \
    --voter http://127.0.0.1:8101 --voter http://127.0.0.1:8102 \
    --voter http://127.0.0.1:8103 --archive-dir ./shared-archive \
    --full-backup-interval 86400 --prune-backups
}
start_voter 1 &
start_voter 2 &
start_voter 3 &
```

For real redundancy use independent hosts and durable disks. Keep the voter
list in the same order on every host. Voter IDs are one-based. Replace the
loopback addresses with reachable origins and bind each server accordingly.
Use a trusted private network with encrypted transport. Plain HTTP exposes
bearer credentials and application requests. Protect the peer endpoint from
public traffic. Voters send protobuf over pooled HTTP/2 connections. A proxy
must support HTTP/2 to the backend and large request bodies.

Replace `--archive-dir ./shared-archive` with `--bucket --storage-prefix <parent>`
on **every voter** and configure the same [object store](../README.md#s3-compatible-storage).
S3 backups use `<parent>/limebase/v1/`. Omit `--storage-prefix` for
`limebase/v1/` at the bucket root. An existing v0 bucket is fine if the v1
subtree is unused. Filesystem archives keep their original layout.
Three different host-local archive directories cannot serve as one archive.
All voters need access to the same namespace with consistent reads and listing.
Only the elected leader runs the exporter. Omitting both archive options
disables off-host backups. In that case omit the interval and pruning flags too.

For one voter, use a separate disk and archive with the same client-token and
encryption-key environment variables. No Raft token or peer URLs are needed.

```sh
limebase --dir ./solo --archive-dir ./solo-archive \
  --full-backup-interval 86400 --prune-backups
```

## Non-voting read replicas

Start a reader alongside the three voters above. Give each reader a unique
disk and listen address. Pass the same ordered voter origins, cluster UUID,
encryption key, client token and database allowlist in the same order.
Readers never need the Raft token, a voter ID, a guard or bucket credentials.

```sh
limebase --read-replica --dir ./reader-a --listen 127.0.0.1:8110 \
  --cluster-id "$CLUSTER_ID" \
  --voter http://127.0.0.1:8101 --voter http://127.0.0.1:8102 \
  --voter http://127.0.0.1:8103
```

For one voter with readers, configure its reachable origin explicitly
**on first boot**. Give the group a fresh UUID.

```sh
GROUP="$(bun -e 'console.log(crypto.randomUUID())')"
limebase --node-id 1 --cluster-id "$GROUP" --voter http://127.0.0.1:8201 \
  --listen 127.0.0.1:8201 --dir ./one --archive-dir ./one-archive &
limebase --read-replica --cluster-id "$GROUP" --voter http://127.0.0.1:8201 \
  --listen 127.0.0.1:8202 --dir ./reader-b
```

Readers discover the elected leader and long-poll it over pooled HTTP/2.
Each signed batch includes only committed entries. Readers cannot vote,
lead or hold back log cleanup. A reader below the trim floor streams
a replacement from the leader into a transaction. An interrupted copy
leaves the previous verified view intact. During catch-up the node can
forward read-only requests to the leader. A disconnected reader can
serve installed data locally, which may be stale. An uninitialized view
can return HTTP 503.

The status endpoint reports role `read-replica` with reserved ID zero.
`ready` indicates elected leadership, so it stays false on readers.
`replica_lag_entries` is the distance to the last observed leader
position. It is absent when disconnected. A zero value is not a
freshness guarantee. Use the regular route for consistent reads.

There is no configured reader count limit. Each reader stores all databases
and consumes bandwidth and disk I/O on the leader. Only two full reader
transfers run concurrently. Stagger large rollouts.

## Check the local node in Rust

Keep one `Topology` per node. Both `Config` and `ReplicaConfig` support this API.

```rust
let topology = config.topology()?;
let router = config.router_with_topology(&topology)?;
// Serve the router and keep a clone of topology for the application.
let node = topology.status()?;
println!("{:?} {:?} leader={}", node.role, node.state, node.is_leader);
```

`status()` reads local memory. It works without a network request, database
query or bucket access. Call it after the router constructor returns. It
returns an error if the handle has no attached node or covers several nodes.
For groups with live membership, `membership.status()` gives the same view.

- **Role** is `Voter`, `Learner` or `ReadReplica`. A voter remains a voter
  when elected. `is_leader` becomes true after it commits in its new term.
- **State** starts at `Loading` on a fresh node. This also covers catching
  up to an advertised commit. `Operating` means the node has history and
  knows a leader. `WaitingForLeader` means history exists but the leader is
  unknown. `Stopped` means the replication worker has exited.

The snapshot can become stale immediately. Use a regular request for a
consistent read. Raft checks quorum and catch-up independently for promotions.

## Live routing in embedded Rust

With the `ha` feature, attach a handle when constructing your Axum router.
The same API works with `ha::Config` and `ha::ReplicaConfig`. Keep a clone
of the handle in your application's configuration watcher.

```rust
use limebase::ha::Endpoints;

let topology = config.topology()?;
let router = config.router_with_topology(&topology)?;
// Serve this router once. Call reload from the configuration watcher.
topology.reload(Endpoints {
    voters: vec![
        "https://voter-1.example.com".parse()?,
        "https://voter-2.example.com".parse()?,
        "https://voter-3.example.com".parse()?,
    ],
    preferred: 2,
    replicas: vec!["https://reader.example.com".parse()?],
})?;
```

Enable `replication-tls` for HTTPS. Guarded voters use
`config.router_with_guard_and_topology(path, initialize, &topology).await?`.

- **Apply the update on each host.** A successful reload publishes one complete
  local configuration to existing router clones. Validation and client setup
  run before publication. Reload does not test connectivity. Bring up the new
  routes before retiring the old ones. In-flight writes can finish on an old
  connection. Limebase never retries a forwarded write during a reload.
- **Keep machine IDs fixed.** Each slot must reach the same machine and journal.
  Set `preferred` to the one-based ID of a voter to request leadership once it
  catches up. Use [voting membership](#changing-votes-in-embedded-rust) to
  promote or demote machines. Never give two nodes the same identity.
- **Pick read endpoints explicitly.** `topology.next_replica()` rotates through
  the published list or returns `None` when it is empty. Use it for
  potentially stale `-replica` requests. Your app checks health. Editing the
  list does not launch, stop or authorize readers. They independently follow
  committed data. Regular routes still use the elected leader.
- **On restart**, keep the original `Config.peers` and `Config.preferred`
  (or `ReplicaConfig.peers`) because they identify the original group on disk.
  Supply the latest addresses with `Topology::new(endpoints)?` before starting
  the router. The host owns persistence and distribution. Use
  `topology.current()` to inspect the active configuration.

## Changing votes in embedded Rust

Provision a fresh group with at least three trusted machines. Give each one
a permanent one-based ID, a durable disk, the same ordered `Config.peers`
and a shared Raft secret distinct from the encryption key. If using backups,
configure the same archive on every eligible machine.
In this mode `Endpoints.voters` contains the whole eligible roster, including
learners. Use `Endpoints.replicas` for independent read endpoints.

```rust
// Start each machine with the same original voter list.
let routes = config.topology()?;
let (router, membership) = config.router_with_membership(&routes, &[1], initialize)?;
// Serve the router. Keep the handle for the app's administrative commands.

// Later, on the elected leader, promote machines 2 and 3.
let state = membership.current()?;
let three = membership.reload(state.revision, &[1, 2, 3]).await?;

// A subsequent command can move the only vote to machine 2.
// Submit it on the current leader after checking that the revision still matches.
let one = membership.reload(three.revision, &[2]).await?;
```

Use `initialize = true` only when first provisioning each member. On restart
use `false`, the same original roster, original preference and original
bootstrap votes. The journal restores the latest committed voting set. For
guarded disks use `router_with_guard_and_membership(path, initialize, &routes, &[1]).await?`.
The CLI and ordinary `router()` retain fixed membership. An existing fixed
group cannot opt in by changing flags or reopening its disks.

Call `membership.reload` once on the leader. The revision check rejects stale
commands. Every newly promoted machine must replicate a fresh committed entry.
Raft then requires majorities of both the old and new sets until the final
configuration commits. An outgoing leader transfers leadership before leaving.
Writes may briefly pause. Losing either quorum can stall this transition.
A timeout can mean the change is already in progress. Check
`membership.current()` on the current leader before retrying.
`outgoing()` is populated during joint consensus. A new leader resumes an
unfinished transition after a restart. Quorum loss cannot be bypassed by
shrinking the group. A single voter has no failover.

**Promotable learners** can serve local `-replica` reads, forward regular
requests and become voters. Demoted machines remain learners. Inspect
`membership.learners()` and the status endpoint's `membership` field.
These machines hold privileged credentials and retain a full Raft journal.
An offline learner delays log cleanup, so keep this roster small and online.
For additional readers use `ReplicaConfig`. Those readers have no voting
identity and can come and go freely. Adding eligible IDs to the roster or
permanently removing them requires a new group.

## Automatic repair after one voter loses its disk

For a fresh three-voter cluster, provision a small **separate durable volume**
for each voter. Mount it before starting the server. Add
`--voter-guard /mnt/guard/limebase --init-voter-guard` to each voter's first
start. Remove **only** `--init-voter-guard` for subsequent starts. Each guard
belongs to exactly one voter. Rust callers use
`config.router_with_guard(path, initialize).await?`. Guarded voters use
separate peer authentication and cannot join an unguarded cluster.

After one data disk fails, stop and fence the old process. Mount a blank
replacement at `--dir`, keep the original guard and restart normally.
The node stays off the network as a voter until both survivors commit a
new Raft entry. It streams the leader's committed SQL and KV journal into
staging, verifies it, switches disk identity and joins. No archive is
required. An interrupted transfer retries from a fresh point. The surviving
pair can keep serving. Allow space for the replacement journal and temporary
WAL growth on the donor while it holds a read snapshot.

Never clone or roll back the guard, reinitialize a failed member, or run
two instances of one identity. An absent or invalid guard, a partially
lost disk or a previously replaced volume requires operator attention.
If the guard is also lost, automatic repair is unavailable. Keep the
surviving pair online and plan recovery into a fresh cluster.

## Routing and failover

Send regular SQL and KV requests to any live node. It forwards them to
the elected leader. Configure your client or load balancer with multiple
addresses so it can reach a survivor when a host goes down.

- **Consistent reads.** The leader checks its authority with Raft ReadIndex.
  Concurrent requests can share a check. Without quorum, regular requests fail.
- **Local reads.** Use `/sql/shop-replica` or `/kv/jobs-replica` when stale
  reads are acceptable. A disconnected reader can serve its last installed view.
- **Writes.** The leader executes SQL once and replicates the encrypted Turso
  log, including generated values and receipts. It waits for a local flush
  and durable quorum commitment. During a failure, the surviving pair sets
  the replication latency.
- **Elections.** A request can wait up to two seconds for leadership to settle.
  The preferred voter can regain leadership after it catches up. Sessions,
  transactions and cursors can break during either handoff. Limebase never
  retries a forwarded write. If the response is lost, check application state
  or an idempotency key before retrying.

## Monitor the cluster

```sh
curl -fsS -H "Authorization: Bearer $LIMEBASE_AUTH_TOKEN" \
  http://127.0.0.1:8102/cluster/v1/raft/status
limebase status --url http://127.0.0.1:8102 --database shop --json
limebase backup --url http://127.0.0.1:8102 --database shop
limebase backup --url http://127.0.0.1:8102 --kv jobs
```

The Raft status endpoint reports the local ID, role, state, term, known leader
and committed index. The elected voter reports `role: "voter"` and `ready: true`
after committing in its term. A healthy follower can report `state: "operating"`
with `ready: false`. The HTTP field `ready` corresponds to Rust's `is_leader`.

On the leader, `voter_lag_entries` reports lag in voter ID order.
`archive_lag_entries` counts journal entries the exporter has yet to process.
A single transaction can span several entries. KV can show zero archive lag
between full backups even when the latest writes are absent from the archive.
Check `archived_revision` and `archived_micros` for the actual recovery point.
Monitor `journal_bytes` and free space on every member.

## Claiming workflow jobs

Many workers competing for the same first ready row can spend most of their
time retrying MVCC conflicts. Use one dispatcher per queue partition. Claim
a bounded set of jobs with an atomic update on the leader and dispatch the
returned IDs after the commit succeeds. Workers can then run in parallel.

Give the claim a unique token and an expiry. If the outcome is unknown,
look up that token on the current leader before retrying. Checking the
token on completion prevents a late worker from completing a reassigned job.
Use an idempotency key for external side effects. A backup restore can
rewind the queue to a time before an external action already took place.

## Recover a SQL point

Use `archived_micros` from `limebase status --json` to identify an exact
recovery point. Run `limebase backup` first to request an early flush that
covers the current committed revision. Concurrent writes can be included.
Before a risky change, wait for that backup and save the confirmed timestamp.

The leader assigns a strictly increasing Unix microsecond timestamp to each
proposed group. Synchronize host clocks. The timestamp can precede the
acknowledgment. A write's `x-limebase-commit-micros` identifies its place in
the journal. Only the end of an archived interval is independently restorable.
For example, if the last two points are at 10:00:01 and 10:00:03, a target
of 10:00:02 recovers the 10:00:01 state. A row inserted and deleted between
these points cannot be recovered from this archive.

```sh
# Use the saved archived_micros from the retained SQL history.
limebase recover --archive-dir ./shared-archive --database shop \
  --at "$ARCHIVED_MICROS" --dir ./restored
limebase --dir ./restored --listen 127.0.0.1:8200
```

For a bucket, omit `--archive-dir` and pass the original `--storage-prefix`
and bucket environment. The target accepts RFC 3339 with an offset or integer
Unix microseconds. Recovery finds the last confirmed point at or before the
target and checks the signed archive chain, payload, cursor and receipt.
Targets before the retained floor or after the confirmed tip fail. Recovery
requires a fresh destination and forks one SQL database with a new identity.
Inspect the standalone copy before redirecting clients. Never point it at the
original archive or replace a voter's journal with it. For KV use
`limebase recover --kv jobs --archive-dir ./shared-archive --dir ./kv-copy`
without a timestamp. Only the last confirmed full image is recoverable.

Rust applications can enable the `ha` feature, use
`limebase::ha::Config::router` inside a Tokio runtime and call
`Database::latest_recovery_time` and `Database::restore_at` on a SQL archive
handle. The latter takes a fresh database directory and Unix microseconds.
Use `Config::peer_secret = None` only with a single configured machine.
A roster with multiple machines requires the same independent 32-byte
secret on all members, even when only one has a vote.

## How voters checkpoint

The first checkpoint sends all encrypted 4 KiB pages. The leader then tracks
writes to its private Turso database file, including recovery writes. Each
later checkpoint names its predecessor and sends the file length and changed
pages in chunks up to 4 MiB. A truncate followed by growth includes the
regrown range. This preserves the exact physical layout needed by the next
MVCC log. A follower never runs its own checkpoint to guess that layout.

A partial checkpoint or commit group is invisible until its final entry is
committed. On restart, a voter rebuilds from its folded base, complete page
changes and the committed MVCC suffix. Folding waits for the journal trim
boundary, which is limited by every Raft member's progress and by archive progress
when enabled. A failed fold rolls back with the trim. The bucket has its own
independent backup schedule and format.

## What goes into the bucket

SQL starts with an independent full image. The exporter wakes roughly once a
second or on manual request. For each changed database, it checkpoints a
private view of the committed Raft journal. Repeated overwrites contribute
only the final contents of each changed page. The voter journal still keeps
the native MVCC log for replication. Only recovery points go to the bucket.

The exporter compresses changed pages against the preceding contents,
encrypts them and signs a confirmation. Small changes fit in the confirmation.
Larger payloads use separate parts of up to 4 MiB. After uploading a batch
that includes SQL interval changes, the exporter checks quorum again before
marking that batch as archived.

**Compaction** combines closed runs of 64 SQL confirmations. The exporter
verifies the bundle against its signed successor before deleting the loose
copies. Every confirmed interval stays recoverable. This runs even when
history pruning is off. Grant delete permission within the archive prefix.
Custom endpoints that support bulk deletes can set
`LIMEBASE_STORAGE_DISABLE_BULK_DELETE=false`. In versioned buckets, expire
only noncurrent versions. Deleting live objects by age can break recovery.

**Full backups** start an independent recovery chain. Changed SQL databases
default to a daily full image. KV uses hourly full images with no intermediate
points. `--full-backup-interval` overrides both defaults in seconds. After an
election or restart, the leader scans committed records and starts a fresh
timer for each store with pending changes. An idle, fully backed-up store
skips the upload. Repeated leadership changes can postpone full backups.

## Operating limits

- **Recovery window.** With an explicit interval and `--prune-backups`,
  Limebase keeps two verified full generations and their dependent changes.
  Interval points never advance the retention floor. Without pruning,
  history keeps growing. The window depends on the timing of full images
  and has no guaranteed length in days. Restore time grows with the number
  and volume of changes since the selected full image.
- **Large databases.** A checkpoint can delay requests to that database.
  A broad rewrite can send most pages through Raft. A cold exporter may
  need to scan a full local image. Allow temporary disk space and I/O for
  checkpoints, backup staging and restore.
- **Large writes.** Raft splits a large transaction into entries of up to
  4 MiB of payload. Turso still buffers a complete transaction during export.
  Use bounded transactions for bulk work.
- **Disk and archive health.** The journal uses SQLite with full synchronous
  durability. Database and log payloads use Turso encryption. Metadata such
  as database names, revisions and timestamps is visible on disk. Protect the
  entire volume. A missing voter or stalled archive holds back log cleanup.
  One failed export can delay later databases. Monitor disk space and archive
  lag. Existing stores can keep committing with a majority during an archive
  outage. Opening a new store requires an archive ownership check.
- **Stable identities.** Restart each member with its original configuration.
  Only a cluster provisioned with [voter guards](#automatic-repair-after-one-voter-loses-its-disk)
  can replace a lost disk. Never start an unguarded voter on an empty
  replacement. Add or remove independent read replicas at any time.
  Fence a lost cluster before disaster recovery. A complete
  quorum loss may require restoring standalone copies from the archive and
  rebuilding a fresh cluster through application-level import.
