# Raft and point-in-time recovery

Limebase v1 requires new directories and an empty v1 archive location.
Use the same build on all nodes. Each journal has a persistent role and identity.
Use a unique cluster ID for every new group, including after a disaster.
Never point a retained reader at a new group with a reused cluster ID.

| Deployment   | Durable acknowledgement    | Backups       |
| ------------ | -------------------------- | ------------- |
| Standalone   | Local database             | Manual export |
| One voter    | Local database and journal | Optional      |
| Three voters | Two voters                 | Optional      |
| Read replica | Forwards to elected leader | None locally  |

The three voters form **one election group** for all names. They each hold all
databases. Either pair can elect a leader. A single survivor cannot accept
writes. One voter is a separate deployment choice and has no failover.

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
on **every voter** and configure the same [object store](../README.md#quickstart).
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
**on first boot**. Give the pair a fresh, unique UUID.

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
and the same distinct Raft secret. Configure the archive on all of them.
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
guarded disks use `router_with_guard_and_membership(path, initialize, &routes, &[1])`.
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

Use any reachable voter for `/sql/shop` or `/kv/jobs`. It forwards leader
requests to the leader. Configure the client or load balancer to use another
live address when a host disappears. A dead endpoint cannot reroute a client.
If the voter has no known leader or loses its quorum check before dispatch,
it can wait up to two seconds for leadership to settle. Each voter allows
128 such waiters. A new local leader must pass a fresh quorum check. A
remote leader receives the original request in a single forwarding hop.
The server never retries after forwarding or starting the handler. A full
queue, prolonged election or second handoff can still yield HTTP 503.
Gate each endpoint on its own status and allow transient failures during elections.
The preferred voter gets an initial election opportunity and a leadership
transfer after it returns, stays reachable and catches up. There can be a
short interruption during either election. In-flight transactions, cursors
and sessions may need to restart. An interrupted write can have committed.
Check application state or use an idempotency key before retrying.

The leader checks current quorum authority with Raft ReadIndex. Concurrent
requests can share a check if they arrived before the leader issued it.
Later requests need a new check. A change of term invalidates outstanding
checks. A paused leader can miss an entire election, so the service never
uses local heartbeat ticks as a lease for new leader reads.

The leader executes SQL once and replicates the resulting encrypted Turso
log bytes, including generated values and commit receipts. A SQL mount can
admit up to 64 finite write requests. The writer groups up to 32 commits
based on current and recent contention. A lone writer in a quiet database
has no batching delay. The group can wait up to 3 ms to fill. During staging,
transactions that already pinned their snapshots can take remaining slots
as they become ready. The writer never waits for them under the write lock.

In a stable term, the leader can start sending new entries while syncing
its own Raft journal. Followers acknowledge entries after persisting them.
Every successful write requires a local flush and a durable Raft majority.
The next group on the same database still waits for publication. Each peer
uses separate HTTP/2 connections for appends and control messages so a slow
upload can leave room for heartbeats. Each connection allows up to four
requests in flight. After sending an append with entries, the sender waits
for the outstanding append requests to finish before sending more appends.
A stalled disk or saturated link can still cause a timeout or an election.

A preferred node near a second voter usually avoids
waiting for the distant voter. The surviving pair determines latency during
an outage. The leader request barrier and write replication can cost separate
round trips.

Use `/sql/shop-replica` or `/kv/jobs-replica` for read-only local access when
staleness is acceptable. A follower opens its latest known committed view.
It reuses the checkpoint file and appends missing log bytes within a generation.
A new generation needs a fresh local copy. Opening a changed view still costs
engine startup and replay. Local reads can lag during a partition. Leader
requests fail without quorum.

```sh
curl -fsS -H "Authorization: Bearer $LIMEBASE_AUTH_TOKEN" \
  http://127.0.0.1:8102/cluster/v1/raft/status
limebase status --url http://127.0.0.1:8102 --database shop --json
limebase backup --url http://127.0.0.1:8102 --database shop
limebase backup --url http://127.0.0.1:8102 --kv jobs
```

The cluster status reports the local voter ID, last known leader, term,
committed index and whether this node is the elected leader with a committed
entry in its current term. Check write availability with a real leader request.
On the leader, `voter_lag_entries` lists the committed entries each voter
has yet to acknowledge, in voter ID order. `archive_lag_entries` counts
committed entries the exporter has yet to process. These are journal entries,
so a single transaction can span several and KV edits can be skipped until a
full backup. Lag is null on followers. Archive lag is also null without an
archive. `journal_bytes` is the combined local journal and WAL file length,
or null if unavailable. Alert on sustained lag and low free disk space.

`latency` reports lifetime counters by stage on this voter. For each stage,
track deltas of `count`, `total_us`, `over_10ms` and `over_100ms` between
samples. The thresholds include equality. `max_us` is the largest observed
duration since startup. `read_index` covers quorum barriers, `native_sync`
covers grouped Turso flushes, `replication` covers submitting a group and
waiting for commitment, and `journal_sync` times local journal commits.
Stages can overlap and count different operations. Measure request percentiles
at the client.

The `routing` counters track requests waiting for leadership (`election_waits`),
remote leader selections after a wait (`election_redirects`), and local
dispatch errors returned as 503 (`unavailable`). If a timestamp lookup
fails after a successful write, `timestamp_errors` increases and the client
keeps its commit revision. The optional `x-limebase-commit-micros` header
may be absent. Do not repeat a write to obtain the timestamp.

Database status includes the local and archived revision and timestamp.
A null archive position means no confirmed position could be read.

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
Set `Config::peer_secret` to `None` for a single voter. Three voters require
`Some(secret)` with the same 32 random bytes on all three nodes. Generate
this secret separately from the database key.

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

The exporter compresses groups of up to 32 changed 4 KiB pages using the
preceding page contents as a Zstandard dictionary. It carries the last two
dictionary pages across frame boundaries so a row moved by a page split can
still compress. It encrypts the frames and signs a compact confirmation.
Payloads up to 256 KiB fit inside the confirmation. Larger payloads use separate parts of up to 4 MiB plus range
authentication tags. A fresh full image starts an independent chain.

When a leader has the previous SQL image and position from the same term,
a small interval normally takes two GETs and a conditional PUT. It verifies
the remote owner and signed predecessor before publishing. After uploading
a batch of intervals the exporter confirms leadership with one Raft ReadIndex
before advancing the journal trim watermark or completing a manual backup.
This shares one quorum round trip across the batch on three voters. Normal
writes do not wait for it. A restart, election, failed batch or cache miss
requires fresh discovery. Reads for recovery always use the archive.

The leader compacts closed runs of 64 SQL confirmations in the background.
It waits for the next confirmed point, verifies the exact original chain,
publishes one immutable bundle, and reads it back before removing the loose
copies. Recovery can still select **every** confirmed interval in the bundle.
A run spanning independent full backups stays loose. The latest point always
has a loose copy. Large external parts stay in place. An interruption can
leave both copies in storage until cleanup resumes.

Compaction is automatic even when history pruning is off. It reduces stored
object count and the GETs needed for long restores. Each bundle costs an
extra PUT. To avoid downloading recently uploaded objects, each node stages
up to 1,024 sealed confirmations within a shared 4 MiB budget. A single
record must fit within one sixty-fifth of that budget so a full run and its
successor can fit together.
The compactor fetches missing entries from storage and verifies the stored
bundle against its signed successor before deleting the originals.

AWS S3 uses one DeleteObjects request per bundle. Custom endpoints default
to individual deletes for compatibility. On a service with DeleteObjects
support, set `LIMEBASE_STORAGE_DISABLE_BULK_DELETE=false` in the server
environment or call `.with_disable_bulk_delete(false)` on the Rust S3 builder.
Grant the exporter permission to delete objects in its own prefix. An archive
that denies deletions can accumulate duplicate copies. For versioned buckets,
configure lifecycle expiration of **noncurrent** versions if desired. Expiring
live objects by age can break the chain. A single corrupt bundle can prevent
access to any point that needs it. Each bundle belongs to one generation.

Recovery verifies the signed chain, applies the page changes and checks
the resulting database, native cursor and receipt before installation.
Missing or corrupt objects can prevent recovery until a later independent
full image. The one-second wakeup is a scheduling target. Outages, backlog,
large checkpoints and upload time can all widen the gap between points.

SQL schedules a fresh full image after 24 hours of pending changes by
default. KV only takes full images, hourly by default or on manual request.
`--full-backup-interval` overrides **both** defaults in seconds. Idle stores
skip uploads. Leadership changes restart the timer.

## Operating limits

- **Recovery window.** With an explicit interval and `--prune-backups`,
  Limebase keeps two verified full generations and their dependent changes.
  Interval points never advance the retention floor. Without pruning,
  history keeps growing. The window depends on the timing of full images
  and has no guaranteed length in days. Restore time grows with the number
  and volume of changes since the selected full image.
- **Large databases.** At about 16 MiB of native log, the current voter
  implementation tries to checkpoint. A busy checkpoint can defer this.
  A broad rewrite can still send nearly the entire database through Raft.
  The triggering group can be acknowledged first. Further operations on that
  database can wait during checkpointing and transfer. Folding pages into
  the journal adds disk I/O and can delay the Raft worker. The interval worker
  replays the current native log on a private base. It uses sparse scratch
  files to track changed pages. A new base or a cold cache can require a full
  local scan. The worker keeps up to 16 recent SQL views for two minutes of
  inactivity. After eviction or failover, it verifies the previous point
  against the journal or rebuilds from the archive. Budget for temporary
  disk copies, local I/O, decompression and network bandwidth.
- **Large writes.** A transaction larger than 4 MiB travels in multiple Raft
  entries. Only the final entry publishes the group. Turso still exports a
  whole verified transaction in memory before splitting it. Budget for this
  buffer, network transfer and checkpoint I/O. Prefer bounded transactions
  for bulk work. A timeout can leave the client uncertain about the outcome.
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
- **Testing.** Install the test dependencies with `bun install --cwd e2e --frozen-lockfile`.
  Run `bun test ./e2e/tests/ha.test.ts ./e2e/tests/ha-readers.test.ts` for integration tests.
  Run `mise run e2e scale` for 3 voters and 97 independent readers on one host.
  After `cargo build --release --locked -p limebase-server`, run
  `bun e2e/manual/ha.ts` on Linux for process failures, minority isolation,
  checkpoint folding, bundle recovery and retention. Run `bun e2e/bench/ha.ts`
  for serial latency or add `--concurrent --rtt-ms 12` for a three-voter
  write benchmark that also verifies failover. Add `--baseline /path/to/limebase`
  to compare builds and `--with-archive` to measure the same candidate with a
  filesystem archive. That run restores the post-failover write as well.
  Add `--guarded` to enable voter guards on the candidate. The baseline
  always runs without guards. Stage counters include setup and warmup.
  The GitHub benchmark job on pull requests also checks disk replacement
  and a stalled leader, then runs with and without a local archive at
  12 ms of added round-trip latency. This uses three processes on one host.
  On Linux, `--disk-io` also samples the kernel's `write_bytes` counters
  for all three voter processes during the measured writes. This includes
  local checkpoint activity. It excludes S3 traffic and device-level
  write amplification.

## Measuring backup costs

For a repeatable comparison, build the release server and set
`LITESTREAM_BIN` to a Litestream 0.5.21 executable. These commands use
Docker, Bun and a disposable RustFS bucket.

```sh
cargo build --release --locked -p limebase-server
bun e2e/bench/interval-day.ts --batches 1152
bun e2e/bench/interval-day.ts --hot --batches 1152
bun e2e/bench/interval-day.ts --hot --hot-updates 16 --batches 144
bun e2e/bench/interval-day.ts --hot --hot-updates 16 --batches 144 --atomic
```

The first workload mixes inserts, updates and deletes. The others overwrite
one row once or sixteen times per batch. Each run skips idle time and flushes
both engines at the same batch boundaries. Background timers can create
additional points. This measures an accelerated schedule on one node.
It does not measure a whole day of retention, remote latency or Raft throughput.

The last two runs execute the same updates. By default each update commits
independently. With `--atomic`, both engines execute all sixteen in a single
transaction. The output reports SQL writes and commits separately. The latency
percentiles measure one transaction, including all of its statements. Only
group application updates when they can succeed or roll back together. A
backup interval alone never changes their transaction boundaries.

Compare live bytes and objects against cumulative PUT bytes, response bytes
and request counts in the `archive` event. Bundling saves objects but uploads
data again. A tiny overwrite still carries signed metadata and MVCC receipts.
For a workload dominated by such writes, the archive can cost more than
Litestream. Check for the final `verified` event after latest restores on
both engines and three historical restores on Limebase.
