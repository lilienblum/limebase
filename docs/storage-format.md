# Object storage and recovery

A database consists of a storage prefix, the immutable objects published under it, and an externally held 32-byte encryption key. The bucket must support strongly consistent reads and atomic create-if-absent writes. A cluster also needs conditional replacement for its shared lease. Preserve the key separately from the bucket.

## Publication

1. The writer assigns the transaction a UUID and prepares its encrypted payload. A patch of up to 16 KiB fits inside the numbered commit object. For a larger patch or a checkpoint, the service records an upload intent and writes the separate payload before publishing its slot.
2. The writer conditionally creates the next numbered object under `commits/`. Revisions start at 1 and use 20 decimal digits, such as `commits/00000000000000000001`. Only one writer can create that slot.
3. The writer acknowledges the commit once it can establish that the slot contains its receipt, the pair of revision and UUID. Replicas can apply the commit after publication.

If the store loses a payload PUT reply, the writer checks the uploaded object against its expected SHA-256 digest. If it loses the slot PUT reply, it reads the slot. A matching receipt confirms the commit. A different receipt means another writer won. If the writer cannot establish which receipt occupies the slot, the Rust API returns `Error::OutcomeUnknown`. Use `Database::receipt_at(revision)` with the reported receipt before deciding whether to retry. An HTTP client that loses its response should check the application state before repeating a write. [Publication code](../limebase/src/publication.rs)

Keep every published slot and its referenced objects. A scan treats the first absent slot as the end of history, so expiring a slot can hide subsequent commits. The encryption protects the database pages. Object names, sizes, and commit metadata are visible to the storage provider.

When the CLI uses a local data directory, it flushes each staged payload and checkpoint index before publishing the numbered slot. It then flushes the slot and its directory entries before acknowledging the write. A failed flush on a visible slot yields an uncertain outcome until reconciliation confirms persistence.

Keep the data directory, its ancestors, and Limebase-managed subdirectories in place while any process has the store open. To move or restore the directory, stop those processes and reopen the store at its destination. Each new local authority verifies directory durability independently.

## Commit records

Each numbered slot contains a Protobuf commit record. The checkpoint and patch field tags identify v1. Receipts use unsigned 64-bit revisions and 16-byte UUIDs. The payload digest is SHA-256 over the exact stored bytes. [Commit schema](../limebase/proto/commit.proto)

| Payload                                 | Recovery rule                                                                                                                                                                                                                                                                          |
| --------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Encrypted checkpoint at `images/<uuid>` | Verify the digest or the signed range index and open with the database key.                                                                                                                                                                                                            |
| Changed encrypted pages                 | Read the inline bytes in the slot or the external object at `patches/<uuid>`. Verify the digest, signed page map and parent receipt. Apply the changed 4 KiB pages to the inherited prefix and use the recorded logical length. An ownership transfer can carry an empty inline patch. |

## Concurrent writers

Each `BEGIN CONCURRENT` transaction uses a separate connection on a shared Turso MVCC engine. Writers on independent rows can execute at the same time. Limebase orders their commits when publishing to storage. A passive checkpoint exposes committed WAL frames even while a reader holds an older snapshot. Limebase verifies the new frames, applies them to an encrypted image, then publishes a checkpoint or changed ranges.

Each successful transaction gets its own durable receipt. If publication fails or is interrupted after the private engine has committed, Limebase retires that engine so later writers recover from published history. A pinned reader continues to see its original snapshot. [MVCC writer](../limebase/src/mvcc.rs) · [Concurrency and recovery tests](../limebase/src/mvcc/tests.rs)

Between HTTP requests, a writable database can reuse its MVCC engine while its private database files, WAL, and log fit within 64 MiB. The service drops this cache after an idle sweep or when a transaction ends above budget. Active transactions retain their own references. This budget covers retained private files per database. [HTTP writer lifetime](../limebase/src/sql.rs)

## On-demand checkpoint reads

A ranged checkpoint has a signed index over 64 KiB ciphertext ranges. Up to 128 SHA-256 digests fit inline. Larger indexes store blocks in `index-blocks/<checkpoint-uuid>`. The reader authenticates the index, fetches the needed block, and verifies each range before passing it to SQL. Keep the block pack with its checkpoint. A checkpoint without a range map requires whole-image verification. [Checkpoint block schema](../limebase/proto/checkpoint_block.proto)

An initial bulk load that grows a small database can publish a new ranged checkpoint. This lets an empty replica fetch a few checkpoint ranges for its first query. Incremental inserts continue to use patches as the database grows. [Checkpoint selection](../limebase/src/paged.rs)

The shared `checkpoint-hint-v1` locates a checkpoint. The signed `recovery-index-v1` describes which later objects supply changed ranges. On native servers, every 32nd patch revision schedules an index refresh after publication. A single background worker coalesces pending refreshes and reuses unchanged groups. A strong SQL read following local MVCC writes checks the latest slot and any external successors from its verified cursor. A reader checks the recorded receipts against the immutable slots and scans forward. Keep immutable recovery packs for the lifetime of the history. Open transactions and replica seeds can still reference packs from an older root. If a pack is lost, affected groups in one pinned root share a single verified replay. The local checkpoint index and replica range cache are disposable. [Recovery index schema](../limebase/proto/recovery.proto)

## Cluster ownership and replicas

One leader conditionally renews `cluster/v1/lease` for the deployment. The lease points to an immutable membership snapshot in `cluster/v1/directories/`. On takeover the successor publishes a writer epoch in each database’s own history. This fences the former writer and allows healthy databases to resume independently if another database is damaged. The cluster can replace a silent owner after observing six seconds without a renewed heartbeat. Replacing an owner that continues renewing during a network partition requires a majority of recorded voters. [Cluster state schema](../limebase/proto/cluster.proto) · [Election implementation](../limebase/src/cluster/election.rs)

Replicas restore a verified snapshot, then stream published changes in order from the leader. A broken stream resumes from the last locally verified receipt after catching up from storage. During startup, a member can repair a damaged numbered slot on its own disk from the authority. Repair checks the signed seed and lineage before installing replacements and releasing local readers. A new member can serve an indexed replica read before its background download finishes. The database status route `GET /cluster/v1/status` reports `seed_download_complete`. Configure peer proxies to stream responses without buffering and allow idle intervals longer than the five-second heartbeat. [Deployment and client routing](../README.md#serve-a-cluster)

## Cleaning up unreachable uploads

The service tracks separate payload uploads under `upload-intents/`. An inline patch needs only its commit slot. The collector authenticates each intent and checks its numbered slot. A vacant slot leaves the attempt pending. A matching receipt protects the payload and allows the completed intent to be removed. A different winning receipt proves the losing payload and its checkpoint index blocks are unreachable.

Run `limebase cleanup` with the database’s storage options to preview the counts, then add `--apply` to perform the cleanup. Published history and untracked uploads are retained. [Collector implementation](../limebase/src/cleanup.rs)
