# Storage format

For the separate Raft voter layout, quorum writes, backup schedule and SQL timeline, see [Raft and point-in-time recovery](ha.md). The fixed-primary recovery procedures below apply to the default deployment.

In voter format v2, `raft.sqlite` holds hard state, ordered entries and the folded encrypted base in `checkpoint_pages`. Advancing the journal floor, installing pages and deleting superseded records share one fully synchronous SQLite transaction. The final record of each folded checkpoint anchors subsequent page changes. A complete checkpoint cites its predecessor and declares the file length in pages and number of changed records. Records contain a little-endian 32-bit zero-based page index followed by 4096 ciphertext bytes. Staged Turso files under `working/` are disposable. Keep each voter’s identity and durable journal together, including any SQLite WAL. Do not copy a live database file in isolation.

With [voter guards](ha.md#automatic-repair-after-one-voter-loses-its-disk),
the independent `vote` file authenticates the voter ID, disk generation,
term and vote. Changes to term or vote must reach both the journal and
guard before a reply. Ordinary commits require no guard write. A replacement
keeps its own election state, verifies a fresh authenticated stream of the
committed prefix, and persists a new generation before installing the journal.

One-voter `--pitr` and three-voter SQL archives use signed, encrypted page changes
between independent full backups. An interval preserves its final committed
state. Intermediate commits within that interval have no separate restore point.
Only independent images start new retention generations. SQL interval headers
use `LBP3`, unsigned variable-length fields and a losslessly compressed Turso
cursor. The signed predecessor tag commits to the preceding image. The
encrypted `LBPOINT4` frames contain ordered variable-length page numbers.
Before compression, a reversible filter packs uppercase hexadecimal receipt
IDs on each page and its dictionary page. Recovery reverses the filter
before encryption and verification. The database bytes and image hashes
are unchanged. `LBPOINT3` frames omit this filter.

Every complete, single-generation group of 64 confirmations can move from
`archive/v1/through/<sequence>` into `archive/v1/intervals/<first-sequence>`
after a successor is published. Each `LBB2` bundle commits to a SHA-256 digest
of the original length-prefixed confirmations. After the first entry, inline
intervals can omit redundant parent tags, payload hashes and signatures.
Recovery authenticates the compressed bundle, reconstructs these fields,
then checks the original byte digest, individual signatures, inline digests,
sequence numbers and continuity. A published bundle takes priority over stray
loose copies.
Retention protects pinned generations and the signed predecessor of the oldest
retained generation, including any bundle containing that predecessor.

Use the same build for recovery as for the voters. Earlier release candidates cannot safely read
these archives. See [what goes into the bucket](ha.md#what-goes-into-the-bucket).

## Starting v1

Version 1.0.0 uses the v1 storage format. Use fresh primary directories and an empty v1 archive location. Use the same version for the primary, replicas, backup jobs and recovery tools. Never mix versions within a live deployment. There is no in-place upgrade or automatic conversion of older archives.

The CLI appends `limebase/v1/` to the configured S3 parent prefix. An existing v0 bucket can be reused if this new subtree is empty. The server, recovery tools and cleanup commands leave unversioned objects alone. They never fall back to an older layout. An incompatible owner inside the v1 subtree still stops the operation. Use the original build to export data from older releases or unversioned pre-release builds.

For SQL data, stop writes and use the matching older executable and encryption key to export each database from its original disk. Keep the old disk and archive until you verify the new database. The dump is an unencrypted Turso file. Use a private directory on an encrypted volume.

```sh
umask 077
./limebase-old dump ./jobs.db --database jobs --dir ./old-primary
./limebase import ./jobs.db --database jobs --dir ./new-primary
./limebase query 'SELECT count(*) FROM tasks' --database jobs --dir ./new-primary
```

Substitute your table name. To initialize an archived writer, add `--bucket` and supply the same parent prefix you plan to use when serving. The import starts a new receipt history. It cannot carry over old commit identifiers, backup positions or sessions. The SQL example does not transfer KV stores. Preserve application keys, values and absolute expiry times separately if you need to move KV data.

A signed `storage-owner` marker identifies the format, namespace and owner. The internal disk revision is 2 because pre-release node role files used 1. An unsupported primary or archive is rejected. A configured read replica with an authenticated older role can set aside its obsolete cache and control directories under `incompatible-*` and fetch a new copy. Remove these saved directories only after verifying the rebuild. New reads are forwarded while rebuilding. Quarantined disks, unknown owners and newer formats fail closed.

Each database has its own archive prefix and a 32-byte encryption key. Keep the key separately from the bucket. Object storage must support strongly consistent reads and atomic create-if-absent writes. [Storage configuration](../README.md#quickstart)

## Commits and recovery

The native SQL engine keeps temporary tables and sort scratch in memory. Turso's disk-backed TEMP database would otherwise use a separate file without the primary's encryption key. Large sorts, joins, and temporary tables therefore need RAM. Main database files, commit logs and replicated checkpoints stay encrypted.

The primary commits user rows and their receipt in one encrypted Turso transaction. Concurrent transactions can share a device flush. Acknowledgment waits for that flush. An ambiguous commit I/O error can leave a transaction visible after a later successful flush. For operations that may be retried, store a unique operation ID in the transaction and check it before retrying.

Rust applications that need direct SQL against an object store can still use `Database::new` or `Database::new_local` with its independent publication format. The native file and server paths use the Turso commit log throughout.

The server keeps SQL data in `<dir>/sql/<name>/data/` and private Turso databases for KV in `<dir>/kv/<name>/data/`. The optional `--storage-prefix` applies only to archive objects. S3 uses `<storage-prefix>/limebase/v1/sql/<name>/` and `<storage-prefix>/limebase/v1/kv/<name>/`. The optional parent defaults to the bucket root. Filesystem archives keep `<storage-prefix>/sql/<name>/` and `<storage-prefix>/kv/<name>/` under `--archive-dir`. Offline CLI commands open the local database selected by `--dir` and `--database`. The database name defaults to `main`. Use `recover --kv <name>` for the corresponding KV store. A configured node records its role, archive prefix and source identity. Restarting that disk with a different archive prefix fails the identity check. Local queries and offline recovery can read the recorded prefix from disk. On its original disk a primary can restart and continue through a bucket outage. Initial activation binds a fresh primary to an empty archive and confirms its first checkpoint.

Replication and forwarded SQL share an HTTP connection pool across databases on the node. The CLI uses HTTP/2 by default. Each replica mount opens a bidirectional gRPC subscription on the shared peer pool. A pool carries up to 100 subscriptions. Larger deployments open additional pools to leave space for forwarded queries under the server's 200-stream limit. Configure intermediaries with comparable HTTP/2 capacity. The replica sends its signed cursor at connect and after installing each transfer. The primary waits for that acknowledgement before sending more data. Idle subscriptions send heartbeats. SQL and KV use the same transport. Use HTTPS with HTTP/2 at the TLS terminator for untrusted networks. A plain HTTP URL uses cleartext HTTP/2. Use `--peer-http1` on a replica behind an HTTP/1 proxy. Rust hosts can select `PeerTransport::direct_http2()` or use `PeerTransport::http2_from_builder` with custom trust roots. With HTTP/1.1, a replication stream occupies its own connection and forwarded SQL reuses other connections to the same primary. The default pool expires unused connections after 90 seconds. Each transfer carries either a checkpoint or a suffix of the primary's durable log. The receiver verifies the source, predecessor and receipt, flushes the data and publishes its new position atomically. A pinned read keeps its old snapshot. An interrupted transfer leaves the previous position readable. A replica can follow the primary during a bucket outage and can follow confirmed backups when the primary is unreachable.

Fence the previous primary before restoring another. The recovery command compares the receipts of the stopped replica and the latest confirmed backup when both are available. It chooses the longer history only after checking that it contains the shorter history’s exact receipt. Divergence stops recovery. A failed archive check stops the command. With `--from-replica-dir` and `--offline`, the stopped replica supplies its verified position without consulting the bucket. The operator owns the choice of primary address. [Writer recovery](../README.md#recover-the-writer)

## SQL execution limits

Use `limebase::sql::Engine::new(db.with_query_limits(limits))` for embedded Hrana sessions. The same handle policy applies to `sql::query_once` and to `sql::query_archive` through the archive handle used to open the replica. HTTP mounts inherit their database policy unless the service sets an override. Unmount a running database before changing its limits. [Runnable streaming example](../limebase/examples/limited_sql.rs)

| QueryLimits field   | Default    | What it bounds                                                                                                                            |
| ------------------- | ---------- | ----------------------------------------------------------------------------------------------------------------------------------------- |
| `max_value_bytes`   | 64 MiB     | One text or blob value, including parameters and stored values decoded into registers                                                     |
| `max_row_bytes`     | 64 MiB     | Raw result payload before the Rust driver copies a row. Numbers count as eight bytes and NULL as one                                      |
| `max_result_bytes`  | 64 MiB     | A buffered result, including the combined steps of a batch, pipeline or spooled cursor. A live cursor charges each encoded row separately |
| `statement_timeout` | 30 seconds | Time from the first VM step, excluding live row delivery. Zero disables the deadline                                                      |

A live read cursor or streaming sink pauses the deadline while the client consumes each row. The next fetch uses the time remaining on the same statement. Database I/O, work before the first row and work between rows all count. Buffered results and spooled cursors keep the full wall-clock deadline.

Turso checks its clock during execution. A single long function or blocking I/O call can delay an interrupt until the VM regains control. Durable publication has its own completion rules. The host should also bound request bodies, simultaneous requests, idle clients and total memory. These limits do not cap all process allocations. For example, a sort, a join or a function's working buffers can use additional memory.

The response budget counts JSON escaping, base64 expansion, column metadata and errors, with conservative allowances for protocol framing. A request whose framing alone exceeds the budget gets HTTP 413 before execution. A statement that exceeds a size limit returns `SQLITE_TOOBIG`. If the wait for a writer slot times out, the statement has not run and returns `SQLITE_BUSY` (`QueryError::WriterBusy`). A VM deadline returns `SQLITE_INTERRUPT` (`QueryError::Timeout`). Rust callers can downcast the error to `sql::QueryError`. The low-level `Transaction::run` collects its entire result. Use the session API when executing client SQL.

Return `true` from `ResultRows::streams_rows` only when the sink releases rows as it goes. Await any downstream capacity in the row callback and return an error to stop. Treat rows as provisional until the final result succeeds. A rejected `RETURNING` response rolls back that statement. A live cursor can deliver rows before a later step error.

The SQL service supports `BEGIN IMMEDIATE`, `PRAGMA user_version`, `PRAGMA foreign_keys` and `PRAGMA foreign_key_check` on the main database. Native recovery reserves `application_id`. Clients can read it. Auto-vacuum is off, and MVCC requires rowid tables. The service rejects `ATTACH`, `VACUUM INTO` and extension loading.

## Cleaning up uploads

`limebase cleanup --bucket` previews unreachable encrypted payload parts. Add `--apply` to remove parts belonging to a confirmed upload that lost to another publisher. Parts for pending slots and all confirmed archive history are retained. Keep the archive prefix outside object-expiration rules.

## Native Turso commit stream

Limebase pins a Turso fork exposing the durable encrypted MVCC log through the Rust SDK. Checkpoints establish a starting image and log cursor. Complete transactions after that cursor feed both replication and backup. A log rotation or a receiver too far behind can require a new checkpoint. Until a successful device flush covers a dirty suffix the reader reports `Unsynced`. [Recovery test](../limebase/tests/native_commit_stream.rs)

### Packed archive checkpoints

The primary can reuse whole free pages after a checkpoint. Deleting some rows from many pages can also leave space inside pages that new rows may never reuse. A full archive backup can reduce the storage cost of both kinds of space while keeping the original MVCC cursor. Running `VACUUM INTO` can move schema roots and change the metadata needed by later log records.

An archive checkpoint of at least 256 KiB is eligible for packing. The encoder checks the freelist, follows B-tree links from the captured schema roots, and samples up to 64 pages. It uses the packed format when the freelist or sampled unused space reaches one eighth of the image. Small or dense images, auto-vacuum layouts and images above 268,435,456 pages use ordinary encrypted checkpoints. The sample estimates savings. Actual savings depend on the data.

Packing operates on a private encrypted clone or copy. It clears freelist leaves and unused space in recognized B-tree leaves. It preserves the file length, page numbers, live cells, overflow data, freelist structure and receipts. This is a storage optimization. It does not securely erase deleted data, shrink the primary or expire history. `backup_info()` reports the size to provision for recovery.

Each object covers up to 4 MiB of the original image. It starts with authenticated offsets for independent 64 KiB ranges. Each range is compressed with LZ4 and encrypted with AES-256-GCM under a key derived for this backup. Object and range lengths reveal compressed sizes. A cold reader fetches and caches the offsets, then requests only the selected ranges. Full recovery verifies both the complete ciphertext digest and a keyed digest of the reconstructed pages. Turso encrypts the restored pages with fresh nonces.

A full backup starts with a checkpoint, a filesystem clone attempt, schema lookup and a pin on the encrypted image. While a busy checkpoint drains, new transactions wait and existing ones may commit. The first retry budget is 20 ms. Consecutive busy attempts double the budget up to one second. An in-progress fsync, lock acquisition or checkpoint can take longer. A long-lived transaction can still prevent a checkpoint. Embedded backup callers can downcast the error to `limebase::Error::CheckpointBusy` and retry after a delay. The server reschedules a missed full backup automatically. Watch the oldest unarchived write and the last confirmed revision.

On disks without file cloning, the worker copies the pinned image while commits append to the MVCC log. Linux flushes the scratch file every 16 MiB. If the worker observes more than 64 MiB of log, new write transactions wait for the remainder of the local copy. This is a soft limit because admitted transactions can finish. The wait ends before compression and upload. Errors and cancellation also release the gate. Reserve scratch space for a full uncompressed image and one concurrent restore. Storage contention and the time to copy a large database can affect write latency.

A signed `packed_v1` field identifies a compressed checkpoint and follows its log suffixes. Direct peer checkpoint transfers use the raw encrypted image.

### Database transfers

`limebase query --bucket` pins a confirmed, read-only archive snapshot. For SQL writes use a running primary URL or its stopped local disk. `limebase dump ./snapshot.db` reads a stopped primary or, with `--bucket`, its latest confirmed archive. The destination must be new. **The resulting Turso file is unencrypted.** Restrict access to it and remove it when the transfer is complete.

`limebase import ./snapshot.db --dir ./dev` replaces the selected standalone database's schema and rows. Stop the server first. For an encrypted source file or a stopped primary's `sql/<name>/data/` directory, set `LIMEBASE_SOURCE_KEY` to the 32-byte source key in standard padded Base64. Without this setting, local imports treat files as unencrypted and open directories with the destination's `LIMEBASE_ENCRYPTION_KEY`.

`limebase import --bucket` initializes an empty database and confirms its revision in object storage. Use an unencrypted file or a stopped database directory encrypted with the destination key. Keep the source and its sidecars unchanged. If archive confirmation fails, rerun the same command with the same files to confirm the staged revision. Use `recover` to restore a configured writer.

In Rust, `db.dump(&path).await?` writes the unencrypted file and returns the snapshot's optional receipt. On an open primary, `db.import(&path, source_key).await?` replaces its contents and returns the committed receipt. Pass `None` for an unencrypted file or `Some(key)` for an encrypted file or stopped database directory. Import preserves the destination key and backup history. A failed copy rolls back the entire replacement. `Cluster::import` initializes the archive.

### Embedded native backups

With the `cluster` feature, both `db.backup(&archive).await?` and `kv.backup(&archive).await?` confirm encrypted backups. SQL can publish a log suffix. KV only publishes full checkpoints and preserves absolute expiration times. Calling `kv.backup` again at the same revision reuses the confirmed checkpoint. Use `kv.backup_full` to force a new one. Call `archive.backup_info().await?` for the latest confirmed revision and restore size in bytes. It returns `None` if there is no confirmation. To restore KV, use `archive.restore(&directory).await?`, drop the returned database handle and call `Kv::open(&directory, key).await?`.

For S3-compatible storage, build an `object_store::aws::AmazonS3` client and pass `Database::new(Arc::new(client), prefix, key)` as the archive. Enable the `s3` and `cluster` features. The result of `primary.backup(&archive).await?` is the confirmed `Option<Receipt>`. An empty checkpoint can return `None`. Keep each database's prefix separate.

Rust's `Database::new` takes an exact object path. To share the CLI layout, use `let root = limebase::cluster::s3_archive_prefix(&parent);` with the original storage prefix as an `object_store::path::Path`. Use `root` for a voter archive or on-demand catalog and `name.storage_prefix(&root)` for one `DatabaseName`. Apply the helper once, before adding the SQL or KV name.

Stop the former writer and its backup jobs or revoke their access before promotion. A restore preserves the source identity. The archive rejects divergent receipts, but a restore alone cannot revoke a running writer's credentials. `archive.cleanup_archive(false).await?` previews unreachable upload parts. Pass `true` to delete those parts. Removing a database's entire history requires deleting its dedicated prefix after every writer is fenced.

With the `cluster` feature, an embedded database opened with `Database::open` can back up to an object-store handle using `primary.backup(&archive).await?`. Use the primary's encryption key and a dedicated archive prefix. For a filesystem archive use `Database::new_local` so Limebase can check for path overlap. A custom object-store adapter must keep its physical files outside the primary data directory. The first backup binds the prefix to a random source UUID retained on the primary disk. The signed storage owner binds that UUID to the archive prefix.

Each confirmation under `archive/v1/through` authenticates the source, predecessor, logical receipt, native cursor, payload length and SHA-256 digest. A log suffix up to 256 KiB shares one immutable object with its signed confirmation. Larger suffixes and checkpoints use separate payload parts of up to 4 MiB of encrypted data. Checkpoint parts also carry a 32-byte authentication tag per 64 KiB range. The producer publishes the confirmation after every part is durable. A native log rotation or a transaction larger than the capture budget requires a new checkpoint. An interrupted upload leaves the last confirmed backup available. Snapshot capture excludes writers during the checkpoint and setup described above. Hashing and object uploads follow after releasing the writer barrier.

### Optional backup retention

A writer with `--archive-dir` or `--bucket` defaults to SQL streaming and hourly full backups for changed KV stores. Set `--full-backup-interval SECONDS` to schedule SQL full checkpoints and override the KV interval. Each SQL database and KV store has its own timer. The first application write observed by the worker starts the interval. Further writes do not postpone the deadline. After a successful checkpoint the timer sleeps until another application write. Reads, receipt pruning and reopening an existing database leave the timer asleep. A confirmed log suffix can stay in the archive across restarts.

KV has no archive log. Startup reconciles outstanding changes with a full checkpoint. Manual requests wake the worker immediately. A failed KV backup retries a full checkpoint within five seconds or at the configured interval if shorter. A restore from the archive can lose every write after the last confirmed checkpoint. Live replicas can be ahead of the archive.

SQL starts with a full image. The SQL worker streams subsequent commits even while the timer sleeps. Local log rotation, an oversized transaction or the replay limit can require a full image before the interval expires. If the latest full image already covers the changes, the timer skips the copy.

A failed SQL checkpoint leaves the previous confirmation intact. The SQL worker tries an ordinary backup and retries the full checkpoint within five seconds of the failed attempt or at the next interval, whichever is sooner, subject to time spent on the running backup. Scheduled full publication and streaming share a worker. A large upload can delay the next remote confirmation even while local commits continue.

Add `--prune-backups` to retire older payloads, confirmations and receipts. Automatic log rotations also trigger cleanup. Without the flag, the scheduler leaves all generations in place. A separate task verifies restores using scratch space in the primary's backup staging directory. Cleanup requests coalesce when verification takes longer than the interval. Cleanup still competes for local I/O, CPU and object-store bandwidth. Removing the interval flag restores the default schedules.

```sh
limebase --dir ./primary --archive-dir ./backups --full-backup-interval 21600 --prune-backups
```

Rust services can opt in when configuring the writer.

```rust
use limebase::cluster::{BackupSchedule, ClusterConfig};
use std::time::Duration;

let schedule = BackupSchedule::new(Duration::from_secs(21_600))?.with_pruning();
let config = ClusterConfig::single_node("./primary".into())?.with_backup_schedule(schedule);
```

On an embedded primary, call `backup_full` on `Database` or `Kv` for each full checkpoint. Use `backup` between checkpoints to stream committed MVCC changes. Both use the same archive layout from the first write. Cleanup is optional. Turning it on makes all older generations in that v1 prefix eligible for retirement.

```rust,ignore
primary.backup_full(&archive).await?;
// In a separate maintenance job with access to the same prefix and key
let preview = archive.prune_backups(&scratch, false).await?;
if preview.parts > 0 || preview.confirmations > 0 {
    let removed = archive.prune_backups(&scratch, true).await?;
    println!("{removed:?}");
}
```

The maintenance job keeps the latest two checkpoint generations and their log suffixes. A generation can also start at a log rotation, so two generations do not guarantee a time window. Before retiring data, the job restores both retained generations in turn, checks their signed positions and checks predecessor receipts. Use an existing scratch directory outside the archive with space for one full restore. Preview only lists candidates. Apply checks current state again. Interrupted runs are safe to repeat.

Use storage with strongly consistent reads, lists, conditional creates and deletes. Readers need write and delete access under `archive/v1/readers/`. They register before checking the authenticated boundary in `retained-since/`. The collector advances that boundary before checking registrations. An interrupted reader can leave a registration indefinitely. Fence every possible owner of that registration before removing it. Never expire registrations on a timer.

After a successful pass the archive keeps the two generations, one predecessor confirmation for verification and the latest signed boundary. Existing readers protect their generations until release. Unconfirmed future slots are outside the retired range. A delayed publisher can leave objects for the next pass. Keep lifecycle expiration off current archive objects. If bucket versioning is enabled, manage noncurrent versions separately. Retention limits resident generations. It does not limit bytes uploaded or guarantee a time window.

### Receipt retention and replica recovery

Limebase v1 pins [the Limebase Turso fork at `0.9.0-limebase.4`](https://crates.io/crates/limebase-turso/0.9.0-limebase.4). The server and the Rust library use the same checkpoint guard and receipt pruning APIs. The scheduler selects the two generations once and uses that same pair for both cleanup operations.

The scheduler verifies the source identity, the confirmed head and the exact receipt at the start of the older retained full backup. It prunes only receipts strictly before that base, in transactions of at most 512 rows. The boundary stays fixed for one pass. Each batch gets a new durable receipt. SQL streams it immediately. KV includes it in the next full checkpoint. A busy reservation can retry later. An uncertain commit fences the writer until reopen. Reclaimed space can be reused after checkpointing.

When a fixed SQL primary restarts, it checks the confirmed stream against the last full checkpoint. If application writes are outstanding, it starts a fresh full backup interval even if no more queries arrive. Repeated restarts can postpone that deadline. Application receipts use random UUIDv4 identifiers. Pruning receipts use UUIDv8 with a random payload so the scheduler can recognize trailing maintenance after a restart. Pruning alone leaves the full backup timer idle.

An embedded writer can preview or apply one batch at a time. This is available on `Database` and `Kv`. A configured `Cluster` uses its own archive.

```rust,ignore
let preview = primary.prune_commit_receipts(&archive, false).await?;
if preview.count > 0 {
    while primary.prune_commit_receipts(&archive, true).await?.more {}
    primary.backup(&archive).await?;
}
```

An expired lookup returns `ReceiptUnavailable`. It cannot determine whether a previous operation succeeded. Use a durable unique operation ID for retries that may outlive the receipt window. The policy assumes the configured archive is the recovery source. Additional independent archives can also fall behind the retained history.

A primary that verifies a replica cursor older than its retained receipts returns gRPC `OUT_OF_RANGE` or HTTP 410 on the authenticated stream. New SQL and KV reads use the primary's read-only route during the rebuild. Minimum revisions and read-only restrictions still apply. Pinned transactions stay with their original node. The replica stages a verified full image and its suffix, atomically installs it, then catches up from the primary before serving new local reads. A damaged latest payload can trigger a retry from the older retained generation. During a rebuild, failure to reach the primary can make new reads unavailable. A wrong receipt ID or divergent history still stops replication. Writer recovery continues to require proof of ancestry.

### Restore and promotion

After fencing the previous writer, call `archive.restore(&destination).await?` with an absent destination in an existing directory. Restore checks the signed checkpoint and following log, opens the staged database and verifies its commit receipt. It installs the recovered directory with a single rename and returns a writable handle. The restored database retains the original source identity and can continue the same backup history.

If the latest payload is damaged and the signed history is intact, `archive.restore_previous_backup(&destination).await?` explicitly selects the previous retained generation through its last confirmed log suffix. Verify the recovered position before use. This can lose newer commits. Fence the former primary and use a fresh archive prefix if you resume writes from that earlier position. Normal restore always targets the latest confirmation.

During a bucket outage, a replica that completed a refresh can supply a replacement primary. Fence the old writer and call `replica.restore(&destination).await?`. Recovery verifies the encrypted checkpoint against its signed SHA-256 digest and copies the log through the replica’s last installed receipt. Disk bytes beyond that receipt are excluded. The operator can read `replica.snapshot().await?` to inspect its receipt before deciding to recover. The replacement can continue backing up to the original archive when its history includes the latest archived receipt. If the archive contains a conflicting later history, backup fails and preserves it.

### Reading a native archive

Open `archive.open_archive_replica(&directory).await?` on a reader with its own directory. Call `snapshot().await?` to pin a read-only SQL view and `refresh().await?` to install the latest confirmed backup. A refresh may run while queries are open. A query started on an older snapshot keeps its original schema and rows. After a successful refresh, the reader can restart and serve that position from disk during a storage outage.

On a cold reader, indexed queries fetch the encrypted checkpoint in authenticated 64 KiB ranges and replay the verified log since that checkpoint. Each range and its 32-byte tag share one range GET. In an in-memory object-store test, the same covering-index lookup fetched 65,568 payload bytes on both a 1.03 MiB and a 32.35 MiB database. A lookup that also needed table pages fetched 262,272 bytes on each. Metadata requests and any log suffix add to that cost. Network latency requires a separate measurement against a remote bucket.

The first full refresh downloads the checkpoint. Indexed reads can use the range-backed snapshot on either Tokio runtime before that refresh finishes. Later refreshes in the same generation append only new log bytes on disk. Opening a fresh SQL engine replays the accumulated log for that generation. The producer rotates the checkpoint before publishing more than 32 MiB of replayable log. A held snapshot retains its older engine until the application drops it. Archives keep all confirmed history until retention and cleanup are enabled.
