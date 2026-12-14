# Storage format

Each database has its own archive prefix and a 32-byte encryption key. Keep the key separately from the bucket. Object storage must support strongly consistent reads and atomic create-if-absent writes. [Storage configuration](../README.md#quickstart)

## Commits and recovery

The native SQL engine keeps temporary tables and sort scratch in memory. Turso's disk-backed TEMP database would otherwise use a separate file without the primary's encryption key. Large sorts, joins, and temporary tables therefore need RAM. Main database files, commit logs and replicated checkpoints stay encrypted.

The primary commits user rows and their receipt in one encrypted Turso transaction. Concurrent transactions can share a device flush. Acknowledgment waits for that flush. An ambiguous commit I/O error can leave a transaction visible after a later successful flush. For operations that may be retried, store a unique operation ID in the transaction and check it before retrying.

Rust applications that need direct SQL against an object store can still use `Database::new` or `Database::new_local` with its independent publication format. The native file and server paths use the Turso commit log throughout.

The server keeps SQL data in `<dir>/sql/<name>/data/` and private Turso databases for KV in `<dir>/kv/<name>/data/`. The optional `--storage-prefix` applies only to archive objects. SQL archives live under `<storage-prefix>/sql/<name>/` and KV backups under `<storage-prefix>/kv/<name>/`, relative to the bucket or filesystem archive root. Offline CLI commands open the local database selected by `--dir` and `--database`. The database name defaults to `main`. Use `recover --kv <name>` for the corresponding KV store. A configured node records its role, archive prefix and source identity. Restarting that disk with a different archive prefix fails the identity check. Local queries and offline recovery can read the recorded prefix from disk. On its original disk a primary can restart and continue through a bucket outage. Initial activation binds a fresh primary to an empty archive and confirms its first checkpoint.

Replication and forwarded SQL share an HTTP connection pool across databases on the node. Direct HTTP/2 multiplexes both on one peer connection. With HTTP/1.1, a replication stream occupies its own connection and forwarded SQL reuses other connections to the same primary. The default pool expires unused connections after 90 seconds. Each replication request carries a signed position and returns either a checkpoint or a suffix of the primary's durable log. The receiver verifies the source, predecessor and receipt, flushes the data and publishes its new position atomically. A pinned read keeps its old snapshot. An interrupted transfer leaves the previous position readable. A replica can follow the primary during a bucket outage and can follow confirmed backups when the primary is unreachable.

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

### Database transfers

`limebase query --bucket` pins a confirmed, read-only archive snapshot. For SQL writes use a running primary URL or its stopped local disk. `limebase dump ./snapshot.db` reads a stopped primary or, with `--bucket`, its latest confirmed archive. The destination must be new. **The resulting Turso file is unencrypted.** Restrict access to it and remove it when the transfer is complete.

`limebase import ./snapshot.db --dir ./dev` replaces the selected standalone database's schema and rows. Stop the server first. For an encrypted source file or a stopped primary's `sql/<name>/data/` directory, set `LIMEBASE_SOURCE_KEY` to the 32-byte source key in standard padded Base64. Without this setting, local imports treat files as unencrypted and open directories with the destination's `LIMEBASE_ENCRYPTION_KEY`.

`limebase import --bucket` initializes an empty database and confirms its revision in object storage. Use an unencrypted file or a stopped database directory encrypted with the destination key. Keep the source and its sidecars unchanged. If archive confirmation fails, rerun the same command with the same files to confirm the staged revision. Use `recover` to restore a configured writer.

In Rust, `db.dump(&path).await?` writes the unencrypted file and returns the snapshot's optional receipt. On an open primary, `db.import(&path, source_key).await?` replaces its contents and returns the committed receipt. Pass `None` for an unencrypted file or `Some(key)` for an encrypted file or stopped database directory. Import preserves the destination key and backup history. A failed copy rolls back the entire replacement. `Cluster::import` initializes the archive.

### Embedded native backups

With the `cluster` feature, both `db.backup(&archive).await?` and `kv.backup(&archive).await?` confirm encrypted backups. KV backups preserve absolute expiration times. Call `archive.backup_info().await?` for the latest confirmed revision and restore size in bytes. It returns `None` if there is no confirmation. To restore KV, use `archive.restore_local(&directory).await?`, drop the returned database handle and call `Kv::open(&directory, key).await?`.

For S3-compatible storage, build an `object_store::aws::AmazonS3` client and pass `Database::new(Arc::new(client), prefix, key)` as the archive. Enable the `s3` and `cluster` features. The result of `primary.backup(&archive).await?` is the confirmed `Option<Receipt>`. An empty checkpoint can return `None`. Keep each database's prefix separate.

Stop the former writer and its backup jobs or revoke their access before promotion. A restore preserves the source identity. The archive rejects divergent receipts, but a restore alone cannot revoke a running writer's credentials. `archive.cleanup_archive(false).await?` previews unreachable upload parts. Pass `true` to delete those parts. Removing a database's entire history requires deleting its dedicated prefix after every writer is fenced.

With the `cluster` feature, an embedded database opened with `Database::open_local` can back up to an object-store handle using `primary.backup(&archive).await?`. Use the primary's encryption key and a dedicated archive prefix. For a filesystem archive use `Database::new_local` so Limebase can check for path overlap. A custom object-store adapter must keep its physical files outside the primary data directory. The first backup binds the prefix to a random source UUID retained on the primary disk. The signed storage owner binds that UUID to the archive prefix.

Each confirmation under `archive/native-v1/through` authenticates the source, predecessor, logical receipt, native cursor, payload length and SHA-256 digest. A log suffix up to 256 KiB shares one immutable object with its signed confirmation. Larger suffixes and checkpoints use separate payload parts of up to 4 MiB of encrypted data. Checkpoint parts also carry a 32-byte authentication tag per 64 KiB range. The producer publishes the confirmation after every part is durable. A native log rotation or a transaction larger than the capture budget requires a new checkpoint. An interrupted upload leaves the last confirmed backup available. Snapshot capture briefly excludes writers on filesystems supporting a copy-on-write clone. On other filesystems it holds that exclusion for the full local file copy. Hashing and object uploads follow after releasing the writer barrier.

After fencing the previous writer, call `archive.restore_local(&destination).await?` with an absent destination in an existing directory. Restore checks the signed checkpoint and following log, opens the staged database and verifies its commit receipt. It installs the recovered directory with a single rename and returns a writable handle. The restored database retains the original source identity and can continue the same backup history.

During a bucket outage, a replica that completed a refresh can supply a replacement primary. Fence the old writer and call `replica.restore_local(&destination).await?`. Recovery verifies the encrypted checkpoint against its signed SHA-256 digest and copies the log through the replica’s last installed receipt. Disk bytes beyond that receipt are excluded. The operator can read `replica.snapshot().await?` to inspect its receipt before deciding to recover. The replacement can continue backing up to the original archive when its history includes the latest archived receipt. If the archive contains a conflicting later history, backup fails and preserves it.

### Reading a native archive

Open `archive.open_archive_replica(&directory).await?` on a reader with its own directory. Call `snapshot().await?` to pin a read-only SQL view and `refresh().await?` to install the latest confirmed backup. A refresh may run while queries are open. A query started on an older snapshot keeps its original schema and rows. After a successful refresh, the reader can restart and serve that position from disk during a storage outage.

On a cold reader, indexed queries fetch the encrypted checkpoint in authenticated 64 KiB ranges and replay the verified log since that checkpoint. Each range and its 32-byte tag share one range GET. In an in-memory object-store test, the same covering-index lookup fetched 65,568 payload bytes on both a 1.03 MiB and a 32.35 MiB database. A lookup that also needed table pages fetched 262,272 bytes on each. Metadata requests and any log suffix add to that cost. Network latency requires a separate measurement against a remote bucket.

The first full refresh downloads the checkpoint. Indexed reads can use the range-backed snapshot on either Tokio runtime before that refresh finishes. Later refreshes in the same generation append only new log bytes on disk. Opening a fresh SQL engine replays the accumulated log for that generation. The producer rotates the checkpoint before publishing more than 32 MiB of replayable log. A held snapshot retains its older engine until the application drops it. The archive keeps confirmed history and currently requires capacity for that history.
