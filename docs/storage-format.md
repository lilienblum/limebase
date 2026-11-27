# Object storage compatibility

A database is identified by its bucket and prefix. A server, SDK or CLI upgrade must be able to open previously published databases using their original keys and object names. Opening a SQL snapshot reads the published history. A SQL commit or writer promotion appends immutable objects. Cluster members also maintain a mutable heartbeat for the current writer epoch. These properties apply equally to the embedded library and the HTTP server.

## Compatibility contract

Formats 1, 2 and 3 are permanent read-compatibility targets. Once limebase has acknowledged a transaction, a replacement must be able to open its published history from an intact bucket with the original database key. An upgrade may append new objects. The names, bytes and interpretation of previously published objects are fixed. This is a limebase bucket protocol built from public components. S3 and R2 supply the object operations, SQLite specifies the WAL framing, and Turso supplies the encrypted page encoding.

**Is a remote WAL required?** A full checkpoint and its publication record are sufficient to make a transaction durable. Format 1 uses exactly that approach. Format 2 also permits a full checkpoint at any revision. Its WAL payload is an efficient way to commit a small change and let another node recover it. Once a record selects a WAL segment, that segment is required to recover that revision. A later checkpoint starts an independent recovery base for subsequent reads. The current release retains the entire history.

**What an implementation must preserve**

| Item          | Contract                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| ------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Publication   | Within a database prefix, the first slot is `commits/00000000000000000001`. Slot names use unsigned decimal revisions, padded to 20 ASCII digits. Consecutive slots define one history. Upload the payload under a fresh UUID, then atomically create the next slot. A writer may acknowledge only after it can establish that its own receipt occupies the slot.                                                                                                                        |
| Identity      | A receipt combines a revision and a UUID. New writers emit lowercase hyphenated UUIDs. The record's revision must match its slot. Parse revisions and byte offsets as unsigned 64-bit integers without rounding.                                                                                                                                                                                                                                                                         |
| Integrity     | Hash the exact stored binary payload with SHA-256. The record version determines its text encoding. S3 ETags are storage-provider metadata.                                                                                                                                                                                                                                                                                                                                              |
| Page encoding | The reference codec for all three formats is Turso 0.8.4 native page encryption, `aes256gcm`, with the original 32 key bytes. Its encrypted database header starts with `Turso`, a version byte and a cipher ID. Restoring requires an engine that understands this encoding. A stock SQLite CLI cannot open these encrypted images directly. [Pinned Turso page codec](https://github.com/tursodatabase/turso/blob/72eafab83fee6ad5876657c5861b1fc9e5a39ec1/core/storage/encryption.rs) |
| Evolution     | JSON object member order and whitespace are immaterial. Additional fields must be safe for old readers to ignore. A required feature, new payload kind, incompatible page cipher, or changed commit semantics needs a new record format. Readers must stop on an unsupported format or payload kind encountered in the published history.                                                                                                                                                |

The store must provide strongly consistent reads and atomic create-if-absent writes. Two writers can upload different payloads for the same candidate revision, but at most one can publish that slot. Preserving each numbered slot matters. A cold scan treats the first missing slot as end-of-history, so deleting a slot can hide later commits. Keep the database key separately from the bucket. [S3 conditional writes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html) · [R2 conditional operations](https://developers.cloudflare.com/r2/api/s3/conditional-operations/)

## Format 1

| Object relative to the prefix | Meaning                                                                                                                             |
| ----------------------------- | ----------------------------------------------------------------------------------------------------------------------------------- |
| `commits/{revision:020}`      | UTF-8 JSON publication record. Revisions start at 1 and are contiguous. The first absent slot is the candidate for the next commit. |
| `images/{uuid}`               | Complete Turso database file after a successful WAL checkpoint. The UUID is the record's receipt ID in lowercase hyphenated form.   |

The JSON object contains `format` (the integer 1), `receipt.revision` (matching the slot), `receipt.id` (UUID), and `sha256` (lowercase hex of the stored image bytes). JSON field order and whitespace are insignificant. Turso owns the encrypted database page encoding. The existing format uses Turso's `aes256gcm` cipher with a caller-supplied 32-byte key. The record contains neither a key nor user rows. Object names, record fields and object sizes are visible in the bucket.

A writer uploads the image with create-only semantics, then uses another create-only PUT for its numbered record. Only the record publishes the transaction. Readers follow its exact image ID and check the digest before opening Turso. An upload that loses a publication race is unreachable. A record with an unsupported format, an unreadable referenced image, or a checksum mismatch must fail recovery. The contract assumes a strongly consistent bucket and that published slots are never deleted or replaced. A checksum detects accidental corruption. Bucket write authorization is a separate trust boundary.

## Format 2

Format 2 keeps the same numbered publication slots, receipt IDs and create-only protocol. The record adds a required `payload` object. Writers encode `sha256` as standard RFC 4648 Base64 with padding, over exactly the stored payload bytes. Readers also accept a 64-digit hex digest from early format-2 experiments. The binary payload passes directly between Turso and object storage.

| Record payload                                               | Object relative to the prefix | Contents                                                                                                                                                                                              |
| ------------------------------------------------------------ | ----------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `{"kind":"checkpoint"}`                                      | `images/{uuid}`               | Complete encrypted Turso database after a verified WAL checkpoint. Reading this revision starts a new WAL stream at byte zero.                                                                        |
| `{"kind":"wal","parent":{"revision":N,"id":"…"},"offset":B}` | `wal/{uuid}`                  | A suffix of the native Turso WAL for the current checkpoint. The parent must exactly match the immediately preceding receipt. The offset is the cumulative number of WAL bytes since that checkpoint. |

The first segment includes the 32-byte SQLite WAL header (WAL format number 3007000). Subsequent segments contain only new frames. Each frame has a 24-byte header followed by one database page. Every segment ends on a frame with a nonzero database-size field, the native commit marker. [SQLite WAL file format and checksums](https://sqlite.org/fileformat2.html#walformat)

Turso encrypts the page contents. Native frame headers expose page numbers and commit sizes, and the JSON records expose the chain and payload digests.

A cold reader with no checkpoint index validates consecutive records from revision 1. For a long history it probes for a finite upper revision and finishes the walk through that revision, even if new commits arrive. It loads the latest checkpoint in the selected history (format 1, 2, or 3), verifies each required object's SHA-256, and concatenates the following WAL segments at their declared offsets. It checks the WAL header, frame boundaries, salts, rolling checksums and final commit marker before opening the files in Turso. An invalid tail fails the open. A client never receives an earlier snapshot as a successful recovery of that tail.

The writer currently checkpoints after 15 consecutive WAL segments, or earlier when the new suffix is at least as large as the database image, the base image or WAL prefix changed, or the engine produced no appendable commit. Checkpoint frequency is a writer policy. Readers accept longer contiguous tails.

## Format 3 and writer ownership

A format-3 record uses the format-2 payload and digest encoding and adds an `epoch` receipt. A transfer publishes a full checkpoint whose receipt is its own epoch. Subsequent commits carry the same epoch until a new transfer occupies another numbered slot. A WAL segment always links to the preceding revision. Every format-3 checkpoint includes its epoch so an indexed restart can recover the current owner.

A transfer uses the same create-only slot write as a SQL commit. A prepared writer and a transfer racing for that slot can have only one winner. If the transfer wins, an old transaction conflicts and the former owner is fenced on its next commit. If a SQL write wins, the transfer reports a conflict. Retry against the same expected epoch after reopening the published history. On an uncertain outcome, inspect the reported receipt at its slot before retrying. Older binaries stop when they encounter format 3. Upgrade each reader before the first transfer.

The peer cluster acquires and renews writer ownership automatically. Each named database has its own prefix, commit history, epoch, and elected leader. A single unowned writer starts with format 1 by default and can opt into format 2 with `--incremental`. Taking ownership publishes a format-3 checkpoint. Subsequent writes to a format-2 or format-3 history use incremental publication when possible.

### Manual writer ownership

For an operator-managed primary, start the primary with `limebase serve --promote-from unowned` and the usual storage flags. Save the printed `REVISION:UUID` epoch with the identity of the active instance. After losing local state, run `limebase epoch` with the same database key and storage flags to read the current epoch from the bucket. Assign each epoch to exactly one running instance. Two processes given the same epoch can both race for commit slots because they present the same writer identity. The database key and bucket permissions remain the security boundary.

- For a planned move, start the primary with `--handoff-on-shutdown`. SIGTERM or Ctrl-C closes admission to new transactions while existing HTTP transaction batons can finish or expire. The server publishes a new epoch before shutdown. Start the designated successor on the same bucket and prefix with `--primary-epoch REVISION:UUID` using the printed **successor** epoch.
- After a crash, a replacement can run `--promote-from REVISION:UUID` with the **former** epoch. Promotion checks the expected epoch and publishes a fresh one. A delayed or partitioned former writer cannot publish past this slot with its old epoch.
- The embedding host can use `Database::promote(expected)`, `Database::with_primary_epoch(epoch)` and `Database::handoff()`. Handoff waits for transactions on that handle and its clones to finish. Read replicas cannot publish ownership changes. The host chooses when and where to promote a replacement.

A manual read replica uses `--replica-of <primary-base-url>` and a separate local `--data-dir`. It polls the configured primary’s `replication/v1/next` endpoint with the replication token. Reads can continue from its installed snapshot if that primary goes offline. The operator directs clients to the appropriate server and coordinates any promotion.

### Automatic cluster ownership

![Clients reach three peers through a load balancer or DNS. The peers use a shared bucket for durable commits, ownership and recovery.](cluster-routing.svg)

`--node-url` with `--cluster-local-dir` enables automatic promotion using format-3 ownership transactions. Add one `--peer` for each other member. Upgrade every reader to support format 3 and stop any manually managed writer before enabling the cluster on an existing database. Configure the same membership on every peer, using each member’s full base URL, including its mount path. Declare the same database names on each member. For each database, all members share an authoritative store, object prefix and encryption key. Peer traffic uses the replication token. For an unnamed database, its endpoints are relative to the member’s mount. In named mode, append `databases/<name>/` first. For example, `GET /foobar/databases/orders/cluster/v1/status` reports that database’s node, observed leader and smoothed bucket latency in microseconds.

On startup, members sample storage latency and exchange scores. Each normally probes the bucket once per second. A follower times reads of the current epoch’s small heartbeat object at `cluster/v1/<epoch UUID>` under the database prefix. The owner overwrites that object with its address and a fresh nonce after checking the current epoch. Followers measure elapsed time since the nonce last changed with their own monotonic clocks. Each generation has its own heartbeat object so a delayed renewal from the old leader cannot overwrite its successor’s heartbeat.

After six seconds of silence, a follower checks the authoritative epoch and can campaign. The lowest recent latency among responding eligible peers gets priority, with the advertised address breaking ties. If that candidate fails to take over, other peers may try. The successful promotion publishes a checkpoint in the next commit slot. It fences the previous writer and establishes the recovered bucket state before the new leader accepts writes. This works with a single surviving member that can reach the bucket. Timing is approximate and recovery time depends on the database and storage.

Each member also checks whether it can reach the current writer at the advertised HTTP base URL. A sustained loss of this path can trigger a conditional takeover when a majority of the configured membership can reach and approve the same candidate for the same epoch. A single disconnected follower continues to serve its verified local snapshot while its leader readiness check returns 503. A one-node recovery configuration can take over a silent epoch. It cannot displace a writer with a live bucket heartbeat. Keep the membership lists identical for peer voting and transaction routing.

When clients connect through a load balancer, it can use the mount’s `GET /ready` to check each member. In named mode this returns 204 if any declared database can serve SQL. Each database has its own `ready`, `ready/leader`, and `ready/local` endpoints.

During a complete bucket outage, an already-running member with a verified local snapshot can serve read-only SQL. A fresh member can forward a request with `x-limebase-read: replica` to a ready peer. With `x-limebase-read: local`, the receiving member must have a verified local copy at the requested revision. If every member restarts during the outage, local replica readiness must wait for bucket verification. Writes resume after a leader can verify ownership and durably publish again.

For a leader request, the elected writer allows up to six seconds to verify ownership in the bucket before executing SQL. A failed check returns HTTP 503. Once execution starts, writes follow the usual durable commit protocol. SQL proxies send each write once, and an interrupted commit can have an unknown outcome. Failover time includes producing a full ownership checkpoint, and competing commits can delay a promotion.

A cluster replica on a fresh disk selects a finite committed revision, so new writes can continue during recovery. It verifies the numbered commit records up to that revision. On an empty disk this metadata scan grows with the length of the history. It downloads the encrypted payloads for the latest checkpoint and its subsequent WAL, validates the snapshot, and publishes its local base atomically. While that runs, the new member can forward SQL to a reachable configured writer. A crash before publication leaves the replica warming. Restart verifies the saved position against the bucket before reopening local reads. Later changes are long-polled from the current leader’s local feed. A follower whose predecessor predates that feed can bridge the gap from the bucket.

The local readiness endpoint returns 204 once a verified snapshot is installed. A failed snapshot open or a failed or stalled local disk check withdraws readiness. After a storage error, the member verifies the local checkpoint and WAL before advertising that copy again. The authenticated status endpoint reports `local_ready` and `applied_revision`. A specific replica read can require a minimum revision. A pinned read transaction that predates that revision returns HTTP 409 and can still be closed using its original baton. During initial seeding or after a lost writer, a fresh leader read can return 503 until this node has a path to a fenced writer.

## Recovering the files without the limebase server

1. Select a published revision. Walk the numbered records from 1 through that revision, checking versions, slot numbers and WAL parents. For the latest state, stop at the first absent slot. An unrelated object in `images/` or `wal/` cannot publish a change.
2. Find the last checkpoint at or before the selected revision. In an empty local directory, copy its verified binary payload to `recovered.db`.
3. For each subsequent record up to the selected revision, verify the segment digest, parent receipt, byte offset, WAL header and frame checksums as described above. Concatenate the exact bytes in order as `recovered.db-wal`. Offset zero starts a new WAL stream. A suffix at a nonzero offset depends on the preceding segments. At a checkpoint revision the database file alone is sufficient.
4. Open the files with a compatible Turso engine and the original key. Turso reconstructs its local WAL index (`-shm`). The bucket holds everything needed for the database apart from that key.

The frozen format-2 example was written by limebase commit `312c1ff` with the public test key `0x42` repeated 32 times. The first WAL segment includes its header and the second continues at byte 4,152. The test reads the same history through limebase and reconstructs ordinary local Turso files separately for each revision. [Example bucket](../limebase/tests/fixtures/format-2/checkpoints-and-wal) · [Recovery test](../limebase/tests/storage_compat.rs)

| Revision | Published payload under the example prefix    | Stored bytes | WAL offset |
| -------: | --------------------------------------------- | -----------: | ---------: |
|        1 | `images/872f67bd-a6b7-45d4-9280-b80140394b00` |        8,192 |          — |
|        2 | `wal/f6a6eee9-a932-4ac0-9287-c462dfd19fed`    |        4,152 |          0 |
|        3 | `wal/e24e970c-8162-485f-95e7-4c1be8f84e9e`    |        4,120 |      4,152 |

The second publication record identifies the WAL object by its own receipt UUID and the checkpoint by its parent receipt. Only that record makes the second revision visible. [Exact record bytes](../limebase/tests/fixtures/format-2/checkpoints-and-wal/commits/00000000000000000002)

Run `cargo test --locked --test storage_compat` to exercise the frozen histories. A separate cross-version check opened this example with the first format-2 writer (`36caf08`), appended with `312c1ff`, appended again with `36caf08`, and cold-opened the result with `312c1ff`. All six original objects remained byte-for-byte identical. Both builds use Turso 0.8.4.

## Transaction snapshots and the read cache

A database handle and its clones share an in-memory index of the last successfully opened checkpoint and its subsequent WAL records. A new transaction starts at the cached revision and scans consecutive slots. If the first 64 are occupied, the reader uses exponential and binary probes to pin an occupied upper revision, then validates the records through that point. Failure to read the next slot fails the open. A missing slot is checked again on the next open. Each transaction restores its own Turso files so that a later commit cannot change an active reader's snapshot.

The cache retains verified encrypted bytes from the active checkpoint and WAL tail, up to 16 MiB by default. It considers the checkpoint first, then WAL segments in order, skipping objects that exceed the remaining budget. A new checkpoint replaces the previous checkpoint and tail. Only a successful open can advance the shared index, and a concurrent open finishing at an older revision cannot rewind it. The index retains at most one checkpoint and 15 WAL records between transactions. Readers can still recover longer chains.

For an authoritative handle these reads go to the configured object store. A cluster replica runs SQL against its own verified local files, so a replica read can succeed during a bucket outage. The byte budget applies to payloads kept between transactions. Active transactions and concurrent restores allocate their own working memory. A fresh handle or restarted process performs cold recovery from the bucket. Receipt lookups and verification after ambiguous uploads always read the bucket directly.

### On-demand checkpoint reads

Native writers with paged checkpoints enabled add an optional `ranges_v1` field to checkpoint records larger than 64 KiB. The encrypted image and its whole-object SHA-256 keep their existing encoding. Older readers ignore the extra field. Readers use ordinary full-image verification for checkpoints without a range map.

The map stores the byte length and two standard padded Base64 strings, `hashes` and `mac`. The first encodes consecutive SHA-256 digests of 64 KiB ciphertext ranges, including the final short range. The second authenticates the map with HMAC-SHA256 under the database key. Its input concatenates the ASCII domain `limebase/checkpoint-ranges/v1`, one zero byte, the raw whole-image digest, the unsigned 64-bit big-endian length and the raw range digests.

A fresh cluster replica seeds and verifies a complete checkpoint and its WAL before serving local SQL. The `--paged-checkpoints` option applies to transaction reads on a paged database handle. On a multithreaded Tokio runtime, a paged reader verifies the map and fetches each range when Turso first touches it. Each transaction keeps its own fetched ranges. A point lookup can succeed with damage elsewhere in the image. Reading a damaged range fails before Turso receives its bytes. Cold scans can fetch the entire image in multiple requests. WAL recovery still verifies complete segments and committing a write can materialize the entire checkpoint. Other runtimes use full-image recovery. Paged I/O uses `block_in_place`, so hosts with a Tokio `LocalSet` should run the entire paged transaction in a task spawned with `tokio::spawn`.

### Local checkpoint index

After successfully opening a checkpoint, a process configured with a local index saves the checkpoint revision and UUID. An HMAC under the database key binds the receipt to the database prefix and the reader's supported formats. The local filesystem atomically replaces the file. Concurrent processes can leave an older valid receipt, which only lengthens the next scan.

On restart, the reader verifies the tag, fetches the numbered record from the bucket, and checks its UUID and checkpoint type. A missing file, damaged tag or mismatched record triggers the ordinary scan from revision one. From a matching checkpoint the reader scans through the first absent slot, downloads the required payloads, and verifies the checkpoint and WAL as usual. The file contains no database pages and is disposable.

On a local S3 emulator, the test created 32 format-1 checkpoints, saved an index at revision 32, then appended one format-2 WAL commit through another handle. Reading the latest SQL value from a fresh handle took 36 GETs without an index and 5 with it. The five requests read the checkpoint record, WAL record, next empty slot and two payloads. Both paths downloaded the same payload bytes. [Request-count test](../limebase/src/tests/s3_faults.rs)

## Lost replies and outages

A store can accept a create-only PUT and lose the reply. If a payload PUT returns an error, the writer reads the exact object key and verifies the SHA-256 of its contents before publishing. If the object is missing, unreadable, or different, the writer stops before attempting the publication slot. A successful upload follows the usual two-PUT path.

If the slot PUT returns an error, the writer reads that revision. A matching receipt confirms the transaction, and a different receipt establishes a conflict. If the slot is absent or unreadable, the caller receives `Error::OutcomeUnknown` with the attempted receipt. Save the receipt and check it after connectivity returns before deciding whether to repeat a write.

If an HTTP proxy loses the upstream response, it can return 502 even if the writer published the commit. The proxy sends a forwarded write once. Check application state before retrying an operation that could apply twice.

The S3 integration tests inject a slowdown before a PUT, discard successful PUT responses, and return HTTP 503 during upload, publication and receipt lookup. A fresh database handle then checks the slot and reads the SQL state. The tests use isolated prefixes and run against the configured bucket with either format.

## Unreachable uploads

With cleanup tracking enabled, the writer creates an immutable intent before starting the payload PUT. An intent under `upload-intents/{revision}-{uuid_simple}-{images|wal}` contains an HMAC-SHA256 under the database key over the bytes of `limebase/upload-intent/v1`, a zero byte, and the full object path. This binds the candidate to one slot, database prefix and payload path.

The collector authenticates each intent and reads its numbered slot. A vacant slot leaves the attempt pending. A matching receipt protects the payload and permits deletion of the completed intent. A different winner permanently excludes the candidate, so its payload can be deleted. The losing intent remains eligible for later sweeps because a delayed or retried PUT may arrive after deletion. Concurrent and interrupted sweeps can resume from the same evidence.

Published slots, checkpoints and WAL segments are retained for historical recovery, pinned snapshots and rebuilding empty replicas. Uploads created without tracking lack this reachability evidence and are retained. Cleanup reports counts by default and requires explicit apply mode for deletion.

## Local S3 measurements

The measurements below record early standalone format and cache behavior. The maintained release benchmark measures a two-peer cluster, forwarded writes, replica reads and cold recovery. [Cluster benchmark and results](rustfs-testing.md#cluster-benchmark)

Before the read cache was added (commit `36caf08`), one debug CLI process created an encrypted database with 1 MiB of padding and a counter in one transaction. Seven HTTP autocommits each incremented the counter by one. A fresh CLI process then read the final value of 7. The table shows one run against Moto on loopback, including GETs for the first absent publication slot.

| Measurement                              |         Format 1 |                    Format 2 |
| ---------------------------------------- | ---------------: | --------------------------: |
| Payload uploaded per counter update      |      1,069,056 B | 4,152 B first, then 4,120 B |
| Publication record per update            |            157 B |                   241–245 B |
| PUTs per update                          |                2 |                           2 |
| GETs per update across revisions 2–8     |              3–9 |                        3–15 |
| Median update latency (7 writes)         |          62.5 ms |                     63.2 ms |
| First SELECT after restart at revision 8 | 10 GETs, 61.3 ms |            17 GETs, 61.2 ms |

Incremental publication saved about 99.6% of payload upload bytes for this workload. During cold recovery, each additional WAL segment costs one payload GET until the next checkpoint. Provider latency, throttling and lost-response behavior need separate live tests.

### Repeated Hrana reads with the cache

Two debug CLI builds read the same format-2 database at revision 8 through `/v2/pipeline` on the local Moto endpoint. Each process opened cold, then issued seven separate SELECTs while the database fit within the 16 MiB cache. The counts include the probe for the next publication slot.

| SELECT workload                                   | Before cache (`760c209`) | With cache |
| ------------------------------------------------- | -----------------------: | ---------: |
| First read after process restart                  |                  17 GETs |    17 GETs |
| Subsequent read at the same revision              |                  17 GETs |      1 GET |
| Median elapsed time across seven subsequent reads |                  61.8 ms |     8.9 ms |

A second server then published one WAL segment. The cached reader returned the new SQL value on its next SELECT using three GETs to fetch the new record, check the next slot, and fetch the segment. These timings describe one loopback run.

## Evolving the format

1. **Preserve existing bytes.** Keep the format-1 reader and the immutable publication slots. A newer reader may build disposable caches and indexes from them. Bucket lifecycle expiration on published records or reachable images breaks recovery.
2. **Version changes to meaning.** Additive metadata in a format-1 record must be safe for the original reader to ignore. A different payload codec, key interpretation, log entry type or recovery algorithm needs an explicitly different format. Old v0 binaries ignore unknown JSON fields, so a required feature cannot be expressed by an extra field alone.
3. **Upgrade readers before enabling new writes.** Deploy readers and writers that understand the target format before opting into format 2 or acquiring a format-3 epoch. A legacy writer encounters the new record during its scan and fails closed. Existing format-1 images stay readable. A mixed-version race for the next slot still has just one winner.
4. **Preserve historical inputs.** The test fixture under `limebase/tests/fixtures/format-1` was written by commit `761053f` with a public test key consisting of 32 bytes of value `0x42`. The compatibility test reads it, appends a revision and compares the original objects byte-for-byte. The `format-2/notes` fixture adds one real encrypted WAL segment to that history. The mixed-format test extends it with a Base64 record and verifies the original four objects byte-for-byte.

## Design references

Limebase publishes full checkpoints and WAL suffixes. Large checkpoints can carry an authenticated range map for on-demand reads. A design that stores changed page groups as separate objects would also need a versioned map linking those objects to a committed snapshot. [On-demand checkpoint reads](#on-demand-checkpoint-reads)

| Project             | Published design and consequence for limebase                                                                                                                                                                                                                                                                                                                                             |
| ------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Turso Cloud         | Its 2025 AWS design acknowledges recent WAL after storing it on S3 Express and stores checkpoint generations as reusable 128 kB segments. This supports our remote-before-ack rule and gives us a concrete alternative to full-image checkpoints. [Turso Cloud durability](https://turso.tech/blog/how-does-the-turso-cloud-keep-your-data-durable-and-safe)                              |
| Graft               | A remote push collects the latest version of each changed page in an immutable segment, then conditionally creates a commit record. This demonstrates how we could keep the same publication rule with a future page-oriented payload. Graft's local commit and remote push are distinct events. [Graft internals](https://graft.rs/docs/internals/)                                      |
| turbolite           | Its VFS locates versioned page groups through a manifest. Frame offsets allow range GETs for cold reads. That optimizes a different cost from limebase's incremental upload. [turbolite design](https://github.com/russellromney/turbolite)                                                                                                                                               |
| walrust             | Its watcher extracts committed pages from SQLite WAL and packages them as changesets with periodic snapshots. Its documented replication window illustrates why limebase includes remote publication in the acknowledgement path. [walrust safety and recovery](https://github.com/russellromney/walrust)                                                                                 |
| SlateDB             | Its WAL allows frequent durable flushes independently of the L0 SSTs used for reads. Its versioned manifests describe the files that make up a database. Keep checkpoint and batching thresholds tunable. [SlateDB WAL rationale](https://slatedb.io/docs/get-started/faq/) · [File layout](https://slatedb.io/docs/design/files/)                                                        |
| Neon                | Compute waits for a quorum of WAL safekeepers. Pageservers materialize page versions and object storage holds long-term history. Copying its WAL design would also entail a different durability service and acknowledgement rule. [Neon architecture](https://neon.com/docs/introduction/architecture-overview)                                                                          |
| turbopuffer         | Concurrent writes can share a per-namespace WAL object and indexing proceeds after commitment. Limebase’s embedded `GroupWriter` batches statements into a single atomic transaction and returns the same receipt to each caller. [turbopuffer architecture](https://turbopuffer.com/docs/architecture)                                                                                   |
| Apache Iceberg      | It writes immutable data and metadata files, then atomically switches the current metadata reference. The same design principle gives readers a consistent snapshot, even though Iceberg serves analytical tables. [Iceberg reliability](https://iceberg.apache.org/docs/latest/reliability/)                                                                                             |
| LTX                 | This published SQLite changeset format describes transaction ranges, page images and compaction. It is a candidate for a future payload. Adoption would require verifying the exact LTX version against Turso's encrypted pages, including database growth and truncation, and testing independent restore. [LTX file specification](https://github.com/superfly/ltx/blob/main/README.md) |
| Rust `object_store` | `PutMode::Create` supplies the portable operation for publishing a numbered slot. The prefix layout and recovery semantics belong to limebase. [PutMode](https://docs.rs/object_store/0.12.5/object_store/enum.PutMode.html)                                                                                                                                                              |

**Current writer behavior.** An unowned database can use full snapshots or opt into incremental WAL. Format 3 records writer ownership and supports both checkpoints and WAL. Checkpoint frequency, cache size and group commit limits can change while preserving published record meanings. The native embedded `GroupWriter` groups INSERT, UPDATE and DELETE statements. A group shares one receipt and succeeds or fails together. [Group writer](../limebase/src/group_commit.rs)

**Verification.** The frozen fixtures exercise formats 1 and 2. Cluster tests exercise format-3 fencing, failover and recovery. Earlier live R2 tests covered formats 1 and 2. The current cloud suites are opt-in, and the published cluster benchmarks used local RustFS. Run the suite against the intended provider to verify a deployment. [Storage tests and credentials](rustfs-testing.md#cloud-end-to-end-tests)

### S3 client choices

The default S3 adapter in `object_store` 0.12.5 sends `If-None-Match: *` for `PutMode::Create`. If two writers race, the store can create the numbered commit slot only once. If a reply is lost, limebase reads the slot and compares its receipt before reporting success. We use the same storage interface for S3, R2 and local recovery tests. [Apache object_store](https://github.com/apache/arrow-rs-object-store) · [S3 implementation](https://docs.rs/object_store/0.12.5/src/object_store/aws/mod.rs.html)

| Alternative      | What adopting it would mean                                                                                                                                                                                                                                                                                                                                      |
| ---------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `rusty-s3`       | Its pure-Rust signer can sign a conditional PUT. The caller supplies HTTP, TLS and retry handling, which puts those integration choices in limebase. [rusty-s3](https://github.com/paolobarbolini/rusty-s3)                                                                                                                                                      |
| `rust-s3`        | Its async client accepts per-PUT headers and has an R2 example. It defaults to native TLS and offers rustls features. An adapter would need to preserve conflict and lost-reply handling. [rust-s3](https://github.com/durch/rust-s3)                                                                                                                            |
| AWS SDK for Rust | Its S3 client exposes `if_none_match("*")` directly. It would be a candidate if an AWS-specific feature justified maintaining a separate adapter. [AWS SDK for Rust](https://github.com/awslabs/aws-sdk-rust/) · [PutObject](https://docs.rs/aws-sdk-s3/latest/aws_sdk_s3/operation/put_object/builders/struct.PutObjectFluentBuilder.html#method.if_none_match) |
