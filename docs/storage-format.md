# Storage format

For server configuration, quorum writes, read replicas and SQL recovery points see [Raft and point-in-time recovery](ha.md).

On each voter, `raft.sqlite` holds hard state, ordered entries and the folded encrypted base in `checkpoint_pages`. Advancing the journal floor, installing pages and deleting superseded records share one fully synchronous Turso WAL transaction. The final record of each folded checkpoint anchors subsequent page changes. A complete checkpoint cites its predecessor and declares the file length in pages and number of changed records. Records contain a little-endian 32-bit zero-based page index followed by 4096 ciphertext bytes. Staged Turso files under `working/` are disposable. Keep each voter’s identity and durable journal together, including any journal WAL. Do not copy a live database file in isolation.

For [live voting changes](ha.md#changing-votes-in-embedded-rust), the journal retains the last committed membership at the trim boundary. Restart and repair use committed entries, including both voter sets during a transition. Keep the original roster and bootstrap votes when reopening a group.

With [voter guards](ha.md#automatic-repair-after-one-voter-loses-its-disk),
the independent `vote` file authenticates the internal voter ID, disk generation,
term and vote. Changes to term or vote must reach both the journal and
guard before a reply. Ordinary commits require no guard write. A replacement
keeps its own election state, verifies a fresh authenticated stream of the
committed prefix, and persists a new generation before installing the journal.

One-voter and three-voter SQL archives use signed, encrypted page changes
between independent full backups. An interval preserves its final committed
state. Intermediate commits within that interval have no separate restore point.
Only independent images start new retention generations.

The signed `packed_v1` field on a voter full backup identifies the Zstd codec.
Each part covers up to 4 MiB of the SQL or KV checkpoint. An authenticated
offset table locates independently encrypted 64 KiB ranges. The exporter
decrypts pages in memory and tries Zstd level 1. A range whose decrypted
payload already has the expected length holds the original bytes. A shorter
payload holds a compressed frame. Both use AES-256-GCM with a key derived
for this backup. Object lengths reveal compressed sizes.

The exporter preserves every decrypted page byte, including unused space.
SQL intervals use those bytes as a compression dictionary. Recovery verifies
the encrypted parts and a keyed digest of the reconstructed pages, then
checks the final image after replay. A leader resuming from a local full
checkpoint checks the same page digest before using it as a dictionary.

SQL interval headers use `LBP3`, unsigned variable-length fields and a
losslessly compressed Turso cursor. The signed predecessor tag commits
to the preceding image. Encrypted `LBPOINT4` frames contain ordered
variable-length page numbers.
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

Use the same build for recovery as for the voters. See [what goes into the bucket](ha.md#what-goes-into-the-bucket).

## Starting v1

Use a dedicated directory for each voter, read replica or standalone server. Voters and readers authenticate the same set of original voter URLs in canonical order. The internal voter identity binds a journal to one member of that set. Route changes preserve this binding. There is no in-place upgrade from a previous deployment.

The CLI appends `limebase/v1/` to the configured storage prefix. An existing v0 bucket can be reused if this new subtree is empty. The server, recovery tools and cleanup commands leave unversioned objects alone. They never fall back to an older layout. An incompatible owner inside the v1 subtree still stops the operation. Use the original build to export data from older releases or unversioned pre-release builds.

To move SQL data to a standalone database, export with the matching old binary and import the unencrypted Turso file into a new directory. Protect the exported file.

```sh
umask 077
./limebase-old dump ./jobs.db --database jobs --dir ./old-writer
./limebase import ./jobs.db --database jobs --dir ./new-writer
./limebase query 'SELECT count(*) FROM tasks' --database jobs --dir ./new-writer
```

The import starts a new history. To populate a new voting group, write through its regular SQL or KV endpoints. Never put a standalone database in a voter directory.

A signed `storage-owner` marker identifies the format, namespace and owner. The leader checks ownership before creating a database and will refuse an existing archive at a fresh journal location.

Each database has a separate archive prefix. The CLI uses the same 32-byte encryption key across the group. Keep the key separately from the bucket. The CLI connects to object storage through the S3 API. Choose a provider that supports strongly consistent reads and atomic create-if-absent writes. [Storage configuration](../README.md#object-storage)

## Commits and recovery

The native SQL engine keeps temporary tables and sort scratch in memory. Turso's disk-backed TEMP database would otherwise use a separate file without the writer's encryption key. Large sorts, joins, and temporary tables therefore need RAM. Main database files, commit logs and replicated checkpoints stay encrypted.

The leader commits rows and their receipt in one encrypted Turso transaction. Transactions can share a device flush. The server acknowledges a replicated write only after durable quorum commitment. A client can lose the response after commitment. Use an application operation ID for retryable writes.

Rust applications that need direct SQL against an object store can still use `Database::new` or `Database::new_local` with its independent publication format. The native file and server paths use the Turso commit log throughout.

Standalone mounts use `<dir>/sql/<name>/data/` and `<dir>/kv/<name>/data/`. Voters and read replicas keep one journal for the group. A reader stores only committed entries and can replace its journal contents from an authenticated leader snapshot. The replacement commits atomically after verification.

Use a unique cluster UUID. Readers discover the current leader over HTTP/2 using the configured voter list. Reader authentication is separate from voter traffic. The reader needs the same encryption key and no Raft token.

Use `recover` to create an independent standalone copy of an archived database. A read replica cannot be promoted or used as a voter disk.

## SQL execution limits

The CLI accepts `--max-value-bytes`, `--max-row-bytes`, `--max-result-bytes` and `--statement-timeout` (seconds). Their environment variables are `LIMEBASE_MAX_VALUE_BYTES`, `LIMEBASE_MAX_ROW_BYTES`, `LIMEBASE_MAX_RESULT_BYTES` and `LIMEBASE_STATEMENT_TIMEOUT`. Flags take precedence.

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

## SQL statement cache

The server shares a 64 MiB prepared statement cache across databases. Set `--statement-cache-bytes` or `LIMEBASE_STATEMENT_CACHE_BYTES` to change the budget. Zero disables retention. The budget estimates retained programs and excludes active queries and allocator overhead. Send an authenticated `GET /v1/statement-cache` to inspect usage and hit counts.

## Cleaning up uploads

`limebase cleanup --bucket` previews unreachable encrypted payload parts. Add `--apply` to remove parts belonging to a confirmed upload that lost to another publisher. Parts for pending slots and all confirmed archive history are retained. Keep the archive prefix outside object-expiration rules.

## Embedded native backups

The standalone Rust APIs below use native checkpoints and log suffixes. Server recovery points use the voter format described above.

Limebase pins a Turso fork exposing the durable encrypted MVCC log through the Rust SDK. Checkpoints establish a starting image and log cursor. Complete transactions after that cursor feed both replication and backup. A log rotation or a receiver too far behind can require a new checkpoint. Until a successful device flush covers a dirty suffix the reader reports `Unsynced`. [Recovery test](../limebase/tests/native_commit_stream.rs)

### Packed archive checkpoints

The writer can reuse whole free pages after a checkpoint. Deleting some rows from many pages can also leave space inside pages that new rows may never reuse. A full archive backup can reduce the storage cost of both kinds of space while keeping the original MVCC cursor. Running `VACUUM INTO` can move schema roots and change the metadata needed by later log records.

An archive checkpoint of at least 256 KiB is eligible for packing. The encoder checks the freelist, follows B-tree links from the captured schema roots, and samples up to 64 pages. It uses the packed format when the freelist or sampled unused space reaches one eighth of the image. Small or dense images, auto-vacuum layouts and images above 268,435,456 pages use ordinary encrypted checkpoints. The sample estimates savings. Actual savings depend on the data.

Packing operates on a private encrypted clone or copy. It clears freelist leaves and unused space in recognized B-tree leaves. It preserves the file length, page numbers, live cells, overflow data, freelist structure and receipts. This is a storage optimization. It does not securely erase deleted data, shrink the writer or expire history. `backup_info()` reports the size to provision for recovery.

Each object covers up to 4 MiB of the original image. It starts with authenticated offsets for independent 64 KiB ranges. Each range is compressed with LZ4 and encrypted with AES-256-GCM under a key derived for this backup. Object and range lengths reveal compressed sizes. A cold reader fetches and caches the offsets, then requests only the selected ranges. Full recovery verifies both the complete ciphertext digest and a keyed digest of the reconstructed pages. Turso encrypts the restored pages with fresh nonces.

A full backup starts with a checkpoint, a filesystem clone attempt, schema lookup and a pin on the encrypted image. While a busy checkpoint drains, new transactions wait and existing ones may commit. The first retry budget is 20 ms. Consecutive busy attempts double the budget up to one second. An in-progress fsync, lock acquisition or checkpoint can take longer. A long-lived transaction can still prevent a checkpoint. Embedded backup callers can downcast the error to `limebase::Error::CheckpointBusy` and retry after a delay. The server reschedules a missed full backup automatically. Watch the oldest unarchived write and the last confirmed revision.

On disks without file cloning, the worker copies the pinned image while commits append to the MVCC log. Linux flushes the scratch file every 16 MiB. If the worker observes more than 64 MiB of log, new write transactions wait for the remainder of the local copy. This is a soft limit because admitted transactions can finish. The wait ends before compression and upload. Errors and cancellation also release the gate. Reserve scratch space for a full uncompressed image and one concurrent restore. Storage contention and the time to copy a large database can affect write latency.

A signed `packed_v1` field identifies a compressed checkpoint and follows its log suffixes.

### Database transfers

Use `limebase query --bucket` to read a confirmed SQL backup, or `limebase dump ./snapshot.db --bucket` to export it to an unencrypted file. Use `--dir` for a stopped standalone database and `query --url` for a running server.

`limebase import ./snapshot.db --dir ./dev` replaces the selected standalone database's schema and rows. Stop the server first. For an encrypted source file or a stopped writer's `sql/<name>/data/` directory, set `LIMEBASE_SOURCE_KEY` to the 32-byte source key in standard padded Base64. Without this setting, local imports treat files as unencrypted and open directories with the destination's `LIMEBASE_ENCRYPTION_KEY`.

In Rust, `db.dump(&path).await?` writes the unencrypted file and returns the snapshot's optional receipt. On an open writer, `db.import(&path, source_key).await?` replaces its contents and returns the committed receipt. Pass `None` for an unencrypted file or `Some(key)` for an encrypted file or stopped database directory. Import preserves the destination key and backup history. A failed copy rolls back the entire replacement. `Cluster::import` initializes the archive.

### Embedded archive configuration

With the `cluster` feature, both `db.backup(&archive).await?` and `kv.backup(&archive).await?` confirm encrypted backups. SQL can publish a log suffix. KV only publishes full checkpoints and preserves absolute expiration times. Calling `kv.backup` again at the same revision reuses the confirmed checkpoint. Use `kv.backup_full` to force a new one. Call `archive.backup_info().await?` for the latest confirmed revision and restore size in bytes. It returns `None` if there is no confirmation. To restore KV, use `archive.restore(&directory).await?`, drop the returned database handle and call `Kv::open(&directory, key).await?`.

For object storage, build an `object_store::aws::AmazonS3` client and pass `Database::new(Arc::new(client), prefix, key)` as the archive. Enable the `s3` and `cluster` features. The result of `writer.backup(&archive).await?` is the confirmed `Option<Receipt>`. An empty checkpoint can return `None`. Keep each database's prefix separate.

Rust's `Database::new` takes an exact object path. To share the CLI layout, use `let root = limebase::cluster::s3_archive_prefix(&parent);` with the original storage prefix as an `object_store::path::Path`. Use `root` for a voter archive or on-demand catalog and `name.storage_prefix(&root)` for one `DatabaseName`. Apply the helper once, before adding the SQL or KV name.

Stop the former writer and its backup jobs or revoke their access before promotion. A restore preserves the source identity. The archive rejects divergent receipts, but a restore alone cannot revoke a running writer's credentials. `archive.cleanup_archive(false).await?` previews unreachable upload parts. Pass `true` to delete those parts. Removing a database's entire history requires deleting its dedicated prefix after every writer is fenced.

With the `cluster` feature, an embedded database opened with `Database::open` can back up to an object-store handle using `writer.backup(&archive).await?`. Use the writer's encryption key and a dedicated archive prefix. For a filesystem archive use `Database::new_local` so Limebase can check for path overlap. A custom object-store adapter must keep its physical files outside the writer data directory. The first backup binds the prefix to a random source UUID retained on the writer disk. The signed storage owner binds that UUID to the archive prefix.

Each confirmation under `archive/v1/through` authenticates the source, predecessor, logical receipt, native cursor, payload length and SHA-256 digest. A log suffix up to 256 KiB shares one immutable object with its signed confirmation. Larger suffixes and checkpoints use separate payload parts of up to 4 MiB of encrypted data. Checkpoint parts also carry a 32-byte authentication tag per 64 KiB range. The producer publishes the confirmation after every part is durable. A native log rotation or a transaction larger than the capture budget requires a new checkpoint. An interrupted upload leaves the last confirmed backup available. Snapshot capture excludes writers during the checkpoint and setup described above. Hashing and object uploads follow after releasing the writer barrier.

### Optional backup retention

For voter archives, changed SQL databases default to a daily full backup with interval recovery points in between. KV uses hourly full backups. An explicit `--full-backup-interval` applies to both. Add `--prune-backups` to retain two verified full generations with their dependent changes. The leader owns cleanup.

```sh
limebase --dir ./voter --archive-dir ./backups --full-backup-interval 21600 --prune-backups
```

In Rust, set `ha::Config::interval` and `ha::Config::prune` on each voter.

On an embedded writer, call `backup_full` on `Database` or `Kv` for each full checkpoint. Use `backup` between checkpoints to stream committed MVCC changes. Both use the same archive layout from the first write. Cleanup is optional. Turning it on makes all older generations in that v1 prefix eligible for retirement.

```rust,ignore
writer.backup_full(&archive).await?;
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

Embedded native backups can also support pruning Turso commit receipts after verifying the retained generations.

Only receipts strictly before the older retained full backup can be pruned. Keep the base receipt for verification.

An embedded writer can preview or apply one batch at a time on `Database` or `Kv`.

```rust,ignore
let preview = writer.prune_commit_receipts(&archive, false).await?;
if preview.count > 0 {
    while writer.prune_commit_receipts(&archive, true).await?.more {}
    writer.backup(&archive).await?;
}
```

An expired lookup returns `ReceiptUnavailable`. It cannot determine whether a previous operation succeeded. Use a durable unique operation ID for retries that may outlive the receipt window. The policy assumes the configured archive is the recovery source. Additional independent archives can also fall behind the retained history.

### Restoring an embedded database

After fencing the previous writer, call `archive.restore(&destination).await?` with an absent destination in an existing directory. Restore checks the signed checkpoint and following log, opens the staged database and verifies its commit receipt. It installs the recovered directory with a single rename and returns a writable handle. The restored database retains the original source identity and can continue the same backup history.

If the latest payload is damaged and the signed history is intact, `archive.restore_previous_backup(&destination).await?` explicitly selects the previous retained generation through its last confirmed log suffix. Verify the recovered position before use. This can lose newer commits. Fence the former writer and use a fresh archive prefix if you resume writes from that earlier position. Normal restore always targets the latest confirmation.

The Rust `ArchiveReplica::restore` API can recover a verified local archive snapshot during a storage outage. This API applies to embedded backups only. A server read replica cannot restore a voting group.

### Reading a native archive

Open `archive.open_archive_replica(&directory).await?` on a reader with its own directory. Call `snapshot().await?` to pin a read-only SQL view and `refresh().await?` to install the latest confirmed backup. A refresh may run while queries are open. A query started on an older snapshot keeps its original schema and rows. After a successful refresh, the reader can restart and serve that position from disk during a storage outage.

On a cold reader, indexed queries fetch the encrypted checkpoint in authenticated 64 KiB ranges and replay the verified log since that checkpoint. Each range and its 32-byte tag share one range GET. In an in-memory object-store test, the same covering-index lookup fetched 65,568 payload bytes on both a 1.03 MiB and a 32.35 MiB database. A lookup that also needed table pages fetched 262,272 bytes on each. Metadata requests and any log suffix add to that cost. Network latency requires a separate measurement against a remote bucket.

The first full refresh downloads the checkpoint. Indexed reads can use the range-backed snapshot on either Tokio runtime before that refresh finishes. Later refreshes in the same generation append only new log bytes on disk. Opening a fresh SQL engine replays the accumulated log for that generation. The producer rotates the checkpoint before publishing more than 32 MiB of replayable log. A held snapshot retains its older engine until the application drops it. Archives keep all confirmed history until retention and cleanup are enabled.
