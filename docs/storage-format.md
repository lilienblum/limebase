# Storage format

Each database has its own archive prefix and a 32-byte encryption key. Keep the key separately from the bucket. Object storage must support strongly consistent reads and atomic create-if-absent writes. [Storage configuration](../README.md#quickstart)

## Commits and recovery

The native SQL engine keeps temporary tables and sort scratch in memory. Turso's disk-backed TEMP database would otherwise use a separate file without the primary's encryption key. Large sorts, joins, and temporary tables therefore need RAM. Main database files, commit logs and replicated checkpoints stay encrypted.

The primary commits user rows and their receipt in one encrypted Turso transaction. Concurrent transactions can share a device flush. Acknowledgment waits for that flush. An ambiguous commit I/O error can leave a transaction visible after a later successful flush. For operations that may be retried, store a unique operation ID in the transaction and check it before retrying.

Rust applications that need direct SQL against an object store can still use `Database::new` or `Database::new_local` with its independent publication format. The native file and server paths use the Turso commit log throughout.

The server keeps each SQL database in `<dir>/<storage-prefix>/sql/<name>/data/`. Offline CLI commands open the named database selected by `--database`, defaulting to `main`. A configured node also retains an authenticated role and source identity. On its original disk a primary can restart and continue through a bucket outage. Initial activation binds a fresh primary to an empty archive and confirms its first checkpoint.

Replication and forwarded SQL share an HTTP connection pool across databases on the node. Direct HTTP/2 multiplexes both on one peer connection. With HTTP/1.1, a replication stream occupies its own connection and forwarded SQL reuses other connections to the same primary. The default pool expires unused connections after 90 seconds. Each replication request carries a signed position and returns either a checkpoint or a suffix of the primary's durable log. The receiver verifies the source, predecessor and receipt, flushes the data and publishes its new position atomically. A pinned read keeps its old snapshot. An interrupted transfer leaves the previous position readable. A replica can follow the primary during a bucket outage and can follow confirmed backups when the primary is unreachable.

Fence the previous primary before restoring another. The recovery command compares the receipts of the stopped replica and the latest confirmed backup when both are available. It chooses the longer history only after checking that it contains the shorter history’s exact receipt. Divergence stops recovery. A failed archive check stops the command. With `--from-replica-dir` and `--offline`, the stopped replica supplies its verified position without consulting the bucket. The operator owns the choice of primary address. [Writer recovery](../README.md#recover-the-writer)

## Cleaning up uploads

`limebase cleanup --bucket` previews unreachable encrypted payload parts. Add `--apply` to remove parts belonging to a confirmed upload that lost to another publisher. Parts for pending slots and all confirmed archive history are retained. Keep the archive prefix outside object-expiration rules.

## Native Turso commit stream

Limebase pins a Turso fork exposing the durable encrypted MVCC log through the Rust SDK. Checkpoints establish a starting image and log cursor. Complete transactions after that cursor feed both replication and backup. A log rotation or a receiver too far behind can require a new checkpoint. Until a successful device flush covers a dirty suffix the reader reports `Unsynced`. [Recovery test](../limebase/tests/native_commit_stream.rs)

`limebase query --bucket` pins a confirmed, read-only archive snapshot. For SQL writes use a running primary URL or its stopped local disk. `dump` writes a stock SQLite file from a pinned snapshot. `import --bucket --dir <path>` keeps the local native primary at that path and confirms the import in the archive before reporting success. File transfer supports ordinary rowid tables, indexes, views, triggers and AUTOINCREMENT. It rejects unsupported structures such as virtual tables, generated columns and WITHOUT ROWID tables before publishing a result. The input snapshot includes committed SQLite WAL changes.

### Embedded native backups

With the `cluster` feature, an embedded database opened with `Database::open_native_local` can back up to an object-store handle using `primary.backup_native(&archive).await?`. Use the primary's encryption key and a dedicated archive prefix. For a filesystem archive use `Database::new_local` so Limebase can check for path overlap. A custom object-store adapter must keep its physical files outside the primary data directory. The first backup binds the prefix to a random source UUID retained on the primary disk. The signed storage owner binds that UUID to the archive prefix.

Each confirmation under `archive/native-v1/through` authenticates the source, predecessor, logical receipt, native cursor, payload length and SHA-256 digest. A log suffix up to 256 KiB shares one immutable object with its signed confirmation. Larger suffixes and checkpoints use separate payload parts of up to 4 MiB of encrypted data. Checkpoint parts also carry a 32-byte authentication tag per 64 KiB range. The producer publishes the confirmation after every part is durable. A native log rotation or a transaction larger than the capture budget requires a new checkpoint. An interrupted upload leaves the last confirmed backup available. Snapshot capture briefly excludes writers on filesystems supporting a copy-on-write clone. On other filesystems it holds that exclusion for the full local file copy. Hashing and object uploads follow after releasing the writer barrier.

After fencing the previous writer, call `archive.restore_native_local(&destination).await?` with an absent destination in an existing directory. Restore checks the signed checkpoint and following log, opens the staged database and verifies its commit receipt. It installs the recovered directory with a single rename and returns a writable handle. The restored database retains the original source identity and can continue the same backup history.

During a bucket outage, a replica that completed a refresh can supply a replacement primary. Fence the old writer and call `replica.restore_native_local(&destination).await?`. Recovery verifies the encrypted checkpoint against its signed SHA-256 digest and copies the log through the replica’s last installed receipt. Disk bytes beyond that receipt are excluded. The operator can read `replica.snapshot().await?` to inspect its receipt before deciding to recover. The replacement can continue backing up to the original archive when its history includes the latest archived receipt. If the archive contains a conflicting later history, backup fails and preserves it.

### Reading a native archive

Open `archive.open_archive_replica(&directory).await?` on a reader with its own directory. Call `snapshot().await?` to pin a read-only SQL view and `refresh().await?` to install the latest confirmed backup. A refresh may run while queries are open. A query started on an older snapshot keeps its original schema and rows. After a successful refresh, the reader can restart and serve that position from disk during a storage outage.

On a cold reader, indexed queries fetch the encrypted checkpoint in authenticated 64 KiB ranges and replay the verified log since that checkpoint. Each range and its 32-byte tag share one range GET. In an in-memory object-store test, the same covering-index lookup fetched 65,568 payload bytes on both a 1.03 MiB and a 32.35 MiB database. A lookup that also needed table pages fetched 262,272 bytes on each. Metadata requests and any log suffix add to that cost. Network latency requires a separate measurement against a remote bucket.

The first full refresh downloads the checkpoint. Indexed reads can use the range-backed snapshot on either Tokio runtime before that refresh finishes. Later refreshes in the same generation append only new log bytes on disk. Opening a fresh SQL engine replays the accumulated log for that generation. The producer rotates the checkpoint before publishing more than 32 MiB of replayable log. A held snapshot retains its older engine until the application drops it. The archive keeps confirmed history and currently requires capacity for that history.
