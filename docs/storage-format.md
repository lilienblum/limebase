# Object storage and recovery

A database consists of a storage prefix, the immutable objects published under it, and an externally held 32-byte encryption key. The bucket must support strongly consistent reads and atomic create-if-absent writes. A cluster also needs conditional replacement for its shared lease. Preserve the key separately from the bucket.

## Publication

1. The writer assigns the transaction a UUID and prepares its encrypted payload. It uploads the payload and any checkpoint index blocks under that UUID.
2. The writer conditionally creates the next numbered object under `commits/`. Revisions start at 1 and use 20 decimal digits, such as `commits/00000000000000000001`. Only one writer can create that slot.
3. The writer acknowledges the commit once it can establish that the slot contains its receipt, the pair of revision and UUID. Replicas can apply the commit after publication.

If the store loses a payload PUT reply, the writer checks the uploaded object against its expected SHA-256 digest. If it loses the slot PUT reply, it reads the slot. A matching receipt confirms the commit. A different receipt means another writer won. If the writer cannot establish which receipt occupies the slot, the Rust API returns `Error::OutcomeUnknown`. Use `Database::receipt_at(revision)` with the reported receipt before deciding whether to retry. An HTTP client that loses its response should check the application state before repeating a write. [Publication code](../limebase/src/lib.rs)

Keep every published slot and its referenced objects. A scan treats the first absent slot as the end of history, so expiring a slot can hide subsequent commits. The encryption protects the database pages. Object names, sizes, and commit metadata are visible to the storage provider.

## Commit records

Current writers encode each record as Protobuf. The format number describes what the payload means, independently of its wire encoding. Readers also accept MessagePack and JSON records in existing histories. Receipts use unsigned 64-bit revisions and 16-byte UUIDs. The payload digest is SHA-256 over the exact stored bytes. [Commit schema](../limebase/proto/commit.proto) · [Compatibility tests and frozen fixtures](../limebase/tests/storage_compat.rs)

| Format | Payload                                                | Recovery rule                                                                                                                                                                                                 |
| ------ | ------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 1      | A full encrypted Turso checkpoint in `images/<uuid>`   | Verify the digest and open the image with the database key.                                                                                                                                                   |
| 2      | A checkpoint or a committed WAL suffix in `wal/<uuid>` | Start at the latest checkpoint. A WAL segment must match the previous receipt and the byte offset where it continues the WAL.                                                                                 |
| 3      | A checkpoint or WAL suffix with a writer epoch         | Apply the format-2 rules and track the receipt that granted writer ownership.                                                                                                                                 |
| 4      | Changed encrypted ranges in `patches/<uuid>`           | Verify the signed map and parent receipt. Retain the specified prefix of the previous image, apply the changed ranges, and use the recorded logical length. An ownership transfer can publish an empty patch. |

A WAL sequence starts with the native WAL header. Each segment finishes on a commit frame. Recovery verifies the header, frame boundaries, salts, rolling checksums, and commit marker before exposing a snapshot. An invalid published tail fails the open. Use `limebase dump` for a plaintext SQLite file suitable for the `sqlite3` shell. [WAL recovery](../limebase/src/storage.rs)

## Concurrent writers

Each `BEGIN CONCURRENT` transaction uses a separate connection on a shared Turso MVCC engine. Writers on independent rows can execute at the same time. Limebase orders their commits when publishing to storage. A passive checkpoint exposes committed WAL frames even while a reader holds an older snapshot. Limebase verifies the new frames, applies them to an encrypted image, then publishes a checkpoint or changed ranges.

Each successful transaction gets its own durable receipt. If publication fails or is interrupted after the private engine has committed, Limebase retires that engine so later writers recover from published history. A pinned reader continues to see its original snapshot. [MVCC writer](../limebase/src/mvcc.rs) · [Concurrency and recovery tests](../limebase/src/mvcc/tests.rs)

## On-demand checkpoint reads

A ranged checkpoint has a signed index over 64 KiB ciphertext ranges. Up to 128 SHA-256 digests fit inline. Larger indexes store blocks in `index-blocks/<checkpoint-uuid>`. The reader authenticates the index, fetches the needed block, and verifies each range before passing it to SQL. Keep the block pack with its checkpoint. A checkpoint without a range map requires whole-image verification. [Checkpoint block schema](../limebase/proto/checkpoint_block.proto)

The shared `checkpoint-hint-v1` locates a checkpoint. The signed `recovery-index-v1` can also describe which later objects supply changed ranges. A reader checks the recorded receipts against the immutable slots and scans forward. Missing or damaged hints can be rebuilt from the numbered history. The local checkpoint index and replica range cache are disposable. [Recovery index schema](../limebase/proto/recovery.proto)

## Cluster ownership and replicas

One leader conditionally renews `cluster/v2/lease` for the deployment. The lease points to an immutable membership snapshot in `cluster/v2/directories/`. On takeover the successor publishes a writer epoch in each database’s own history. This fences the former writer and allows healthy databases to resume independently if another database is damaged. The cluster can replace a silent owner after observing six seconds without a renewed heartbeat. Replacing an owner that continues renewing during a network partition requires a majority of recorded voters. [Cluster state schema](../limebase/proto/cluster.proto) · [Election implementation](../limebase/src/cluster/election.rs)

Replicas restore a verified snapshot, then stream published changes in order from the leader. A broken stream resumes from the last locally verified receipt after catching up from storage. A new member can serve an indexed replica read before its background download finishes. The database status route `GET /cluster/v1/status` reports `seed_download_complete`. Configure peer proxies to stream responses without buffering and allow idle intervals longer than the five-second heartbeat. [Deployment and client routing](../README.md#serve-a-cluster)

## Cleaning up unreachable uploads

The service tracks upload attempts under `upload-intents/`. The collector authenticates each intent and checks its numbered slot. A vacant slot leaves the attempt pending. A matching receipt protects the payload and allows the completed intent to be removed. A different winning receipt proves the losing payload and its checkpoint index blocks are unreachable.

Run `limebase cleanup` with the database’s storage options to preview the counts, then add `--apply` to perform the cleanup. Published history and untracked uploads are retained. [Collector implementation](../limebase/src/cleanup.rs)
