# Object storage and recovery

A database consists of a storage prefix, the immutable objects published under it, and an externally held 32-byte encryption key. The bucket must support strongly consistent reads and atomic create-if-absent writes. A cluster also needs conditional replacement for its shared lease. Preserve the key separately from the bucket.

## Publication

1. The writer assigns the transaction a UUID and prepares its encrypted payload. A patch of up to 64 KiB fits inside the numbered commit object. For a larger patch or a checkpoint, the service records an upload intent and writes the separate payload before publishing its slot.
2. A single writer can publish several ready MVCC transactions in one conditional create. The object key names the first revision in the publication, using 20 decimal digits under `commits/`. A competing writer or ownership transfer from the same tip must win that same key.
3. Every transaction receives its own consecutive revision and UUID after the complete publication becomes durable. Replicas apply the individual records in revision order.

Readers built at `a3b3583` enforce the earlier 16 KiB inline limit. Run the same release across a cluster before publishing larger inline patches.

If the store loses a payload PUT reply, the writer checks the uploaded object against its expected SHA-256 digest. If it loses the publication PUT reply, it reads back the exact bytes of the single record or entire group before acknowledging any member. A different receipt means another writer won. If the writer cannot establish which receipt occupies the slot, the Rust API returns `Error::OutcomeUnknown`. Use `Database::receipt_at(revision)` with the reported receipt before deciding whether to retry. An HTTP client that loses its response should check the application state before repeating a write. [Publication code](../limebase/src/publication.rs)

Keep every published slot and its referenced objects. After consuming a publication, a scan checks the object for the next logical revision. Expiring a publication can hide subsequent commits. The encryption protects the database pages. Object names, sizes, and commit metadata are visible to the storage provider.

With a local data directory, Limebase flushes external payloads and checkpoint indexes before appending the publication to a journal. Each segment covers 256 possible start revisions. The first segment is `commits/00000000000000000001.log`, and the next starts at revision 257. The first four 4 KiB sectors hold two copies of each alternating watermark. Even generations occupy sectors 0 and 2, and odd generations occupy sectors 1 and 3. Each contains `LBW1`, the segment start revision, the generation (frame count), the committed byte length, and SHA-256 over those first 28 bytes. Integers use unsigned big-endian 64-bit encoding. Frames start on 4 KiB boundaries after the watermarks and their committed extents include the padding to the next boundary. A frame contains `LBJ1`, the publication's start revision and byte length, SHA-256 of the publication, SHA-256 of the preceding header fields, and the publication bytes.

A process-shared file lock serializes appends. The writer flushes the frame, writes both copies of the next watermark, and flushes them together before acknowledging any receipt in the group. The first confirmed use of a segment also flushes the directory chain. Recovery uses the latest valid watermark, repairs a missing or stale copy under an exclusive lock, and rejects valid copies that disagree on the extent of the same generation. Before serving newly observed publications an independent handle completes the file barrier. Bytes past the committed extent are ignored even if they occupy the full expected frame length. The next writer discards them under the exclusive lock. A damaged frame header or payload digest inside the committed extent fails the read.

Keep the data directory, its ancestors, and Limebase-managed subdirectories in place while any process has the store open. To move or restore the directory, stop those processes and reopen the store at its destination. Each new local authority verifies directory durability independently.

## Commit records

A singleton publication contains one Protobuf commit record. A group starts with the five bytes `\0LBG1`, followed by a sequence of big-endian 32-bit lengths and individual Protobuf records, then a 32-byte HMAC-SHA-256 tag binding the bytes to the database prefix and starting revision. A group contains at most 16 records and stays inside one aligned 16-revision interval (1–16, 17–32, and so on). Sequential recovery reads one object for the entire group. A random receipt lookup can locate its object by walking from the interval boundary. The checkpoint and patch field tags identify v1. Receipts use unsigned 64-bit revisions and 16-byte UUIDs. The payload digest is SHA-256 over the exact stored bytes. [Commit schema](../limebase/proto/commit.proto)

| Payload                                 | Recovery rule                                                                                                                                                                                                                                                                          |
| --------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Encrypted checkpoint at `images/<uuid>` | Verify the digest or the signed range index and open with the database key.                                                                                                                                                                                                            |
| Changed encrypted pages                 | Read the inline bytes in the slot or the external object at `patches/<uuid>`. Verify the digest, signed page map and parent receipt. Apply the changed 4 KiB pages to the inherited prefix and use the recorded logical length. An ownership transfer can carry an empty inline patch. |

## Concurrent writers

Each `BEGIN CONCURRENT` transaction uses a separate connection on a shared Turso MVCC engine. Writers on independent rows can execute at the same time. Limebase orders their commits when publishing to storage. A passive checkpoint exposes committed WAL frames even while a reader holds an older snapshot. Limebase verifies the new frames, applies them to an encrypted image, then publishes a checkpoint or changed ranges.

Each successful transaction gets its own durable receipt. If publication fails or is interrupted after the private engine has committed, Limebase retires that engine so later writers recover from published history. A pinned reader continues to see its original snapshot. Ordinary SQL reads reuse an engine for the same verified receipt. A new strong read still checks authoritative storage for subsequent publications. [MVCC writer](../limebase/src/mvcc.rs) · [Concurrency and recovery tests](../limebase/src/mvcc/tests.rs)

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
