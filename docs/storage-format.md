# Object storage compatibility

A database is identified by its bucket and prefix. A server, SDK or CLI upgrade must be able to open previously published databases using their original keys and object names. Opening a database is read-only. Appending a transaction creates new objects. These properties apply equally to the embedded library and the HTTP server.

## Format 1

| Object relative to the prefix | Meaning |
| --- | --- |
| `commits/{revision:020}` | UTF-8 JSON publication record. Revisions start at 1 and are contiguous. The first absent slot is the candidate for the next commit. |
| `images/{uuid}` | Complete Turso database file after a successful WAL checkpoint. The UUID is the record's receipt ID in lowercase hyphenated form. |

The JSON object contains `format` (the integer 1), `receipt.revision` (matching the slot), `receipt.id` (UUID), and `sha256` (lowercase hex of the stored image bytes). JSON field order and whitespace are insignificant. Turso owns the encrypted database page encoding. The existing format uses Turso's `aes256gcm` cipher with a caller-supplied 32-byte key. The record contains neither a key nor user rows. Object names, record fields and object sizes are visible in the bucket.

A writer uploads the image with create-only semantics, then uses another create-only PUT for its numbered record. Only the record publishes the transaction. Readers follow its exact image ID and check the digest before opening Turso. An upload that loses a publication race is unreachable. A record with an unsupported format, an unreadable referenced image, or a checksum mismatch must fail recovery. The contract assumes a strongly consistent bucket and that published slots are never deleted or replaced. A checksum detects accidental corruption. Bucket write authorization is a separate trust boundary.

## Format 2

Format 2 keeps the same numbered publication slots, receipt IDs and create-only protocol. The record adds a required `payload` object. Writers encode `sha256` as standard RFC 4648 Base64 with padding, over exactly the stored payload bytes. Readers also accept a 64-digit hex digest from early format-2 experiments. The binary payload passes directly between Turso and object storage.

| Record payload | Object relative to the prefix | Contents |
| --- | --- | --- |
| `{"kind":"checkpoint"}` | `images/{uuid}` | Complete encrypted Turso database after a verified WAL checkpoint. Reading this revision starts a new WAL stream at byte zero. |
| `{"kind":"wal","parent":{"revision":N,"id":"…"},"offset":B}` | `wal/{uuid}` | A suffix of the native Turso WAL for the current checkpoint. The parent must exactly match the immediately preceding receipt. The offset is the cumulative number of WAL bytes since that checkpoint. |

The first segment includes the 32-byte WAL header. Subsequent segments contain only new frames. Every segment ends on a committed frame. Turso encrypts the page contents. Native frame headers expose page numbers and commit sizes, and the JSON records expose the chain and payload digests.

Cold recovery scans records from revision 1 to the first absent slot. It loads the latest checkpoint (format 1 or 2), verifies each required object's SHA-256, and concatenates the following WAL segments at their declared offsets. It checks the WAL header, frame boundaries, salts, rolling checksums and final commit marker before opening the files in Turso. An invalid tail fails the open. A client never receives an earlier snapshot as a successful recovery of that tail.

The writer currently checkpoints after 15 consecutive WAL segments, or earlier when the new suffix is at least as large as the database image, the base image or WAL prefix changed, or the engine produced no appendable commit. Checkpoint frequency is a writer policy. Readers accept longer contiguous tails.

## Transaction snapshots and the read cache

A database handle and its clones share an in-memory index of the last successfully opened checkpoint and its subsequent WAL records. A new transaction starts at that revision and reads successive slots until the first absent one. Failure to read the next slot fails the open. A missing slot is checked again on the next open. Each transaction restores its own Turso files so that a later commit cannot change an active reader's snapshot.

The cache retains verified encrypted bytes from the active checkpoint and WAL tail, up to 16 MiB by default. It considers the checkpoint first, then WAL segments in order, skipping objects that exceed the remaining budget. A new checkpoint replaces the previous checkpoint and tail. Only a successful open can advance the shared index, and a concurrent open finishing at an older revision cannot rewind it. The index retains at most one checkpoint and 15 WAL records between transactions. Readers can still recover longer chains.

The byte budget applies to payloads kept between transactions. Active transactions and concurrent restores allocate their own working memory. A fresh handle or restarted process performs cold recovery from the bucket. Receipt lookups and verification after ambiguous uploads always read the bucket directly.

## Lost replies and outages

A store can accept a create-only PUT and lose the reply. If a payload PUT returns an error, the writer reads the exact object key and verifies the SHA-256 of its contents before publishing. If the object is missing, unreadable, or different, the writer stops before attempting the publication slot. A successful upload follows the usual two-PUT path.

If the slot PUT returns an error, the writer reads that revision. A matching receipt confirms the transaction, and a different receipt establishes a conflict. If the slot is absent or unreadable, the caller receives `Error::OutcomeUnknown` with the attempted receipt. Save the receipt and check it after connectivity returns before deciding whether to repeat a write.

The S3 integration tests inject a slowdown before a PUT, discard successful PUT responses, and return HTTP 503 during upload, publication and receipt lookup. A fresh database handle then checks the slot and reads the SQL state. The tests use isolated prefixes and run against the configured bucket with either format.

## Local S3 measurements

Before the read cache was added (commit `36caf08`), one debug CLI process created an encrypted database with 1 MiB of padding and a counter in one transaction. Seven HTTP autocommits each incremented the counter by one. A fresh CLI process then read the final value of 7. The table shows one run against Moto on loopback, including GETs for the first absent publication slot.

| Measurement | Format 1 | Format 2 |
| --- | ---: | ---: |
| Payload uploaded per counter update | 1,069,056 B | 4,152 B first, then 4,120 B |
| Publication record per update | 157 B | 241–245 B |
| PUTs per update | 2 | 2 |
| GETs per update across revisions 2–8 | 3–9 | 3–15 |
| Median update latency (7 writes) | 62.5 ms | 63.2 ms |
| First SELECT after restart at revision 8 | 10 GETs, 61.3 ms | 17 GETs, 61.2 ms |

Incremental publication saved about 99.6% of payload upload bytes for this workload. During cold recovery, each additional WAL segment costs one payload GET until the next checkpoint. Provider latency, throttling and lost-response behavior need separate live tests.

### Repeated Hrana reads with the cache

Two debug CLI builds read the same format-2 database at revision 8 through `/v2/pipeline` on the local Moto endpoint. Each process opened cold, then issued seven separate SELECTs while the database fit within the 16 MiB cache. The counts include the probe for the next publication slot.

| SELECT workload | Before cache (`760c209`) | With cache |
| --- | ---: | ---: |
| First read after process restart | 17 GETs | 17 GETs |
| Subsequent read at the same revision | 17 GETs | 1 GET |
| Median elapsed time across seven subsequent reads | 61.8 ms | 8.9 ms |

A second server then published one WAL segment. The cached reader returned the new SQL value on its next SELECT using three GETs to fetch the new record, check the next slot, and fetch the segment. These timings describe one loopback run.

## Evolving the format

1. **Preserve existing bytes.** Keep the format-1 reader and the immutable publication slots. A newer reader may build disposable caches and indexes from them. Bucket lifecycle expiration on published records or reachable images breaks recovery.
2. **Version changes to meaning.** Additive metadata in a format-1 record must be safe for the original reader to ignore. A different payload codec, key interpretation, log entry type or recovery algorithm needs an explicitly different format. Old v0 binaries ignore unknown JSON fields, so a required feature cannot be expressed by an extra field alone.
3. **Upgrade readers before enabling new writes.** Ship readers that understand both formats first. Enable format 2 per database only after all of its readers and writers support it. A legacy writer encounters the new record during its scan and fails closed. Existing format-1 images stay readable. A mixed-version race for the next slot still has just one winner.
4. **Preserve historical inputs.** The test fixture under `tests/fixtures/format-1` was written by commit `761053f` with a public test key consisting of 32 bytes of value `0x42`. The compatibility test reads it, appends a revision and compares the original objects byte-for-byte. The format-2 fixture adds one real encrypted WAL segment to that history. The mixed-format test extends it with a Base64 record and verifies the original four objects byte-for-byte.

## Design references

| Reference | Lesson for clionedb |
| --- | --- |
| Graft pins reads to immutable snapshots and maps logical pages to immutable remote segments. | Prototype a page-to-segment index under Turso's I/O interface. Pin one snapshot per reader so a query cannot mix pages from different commits. [Graft architecture](https://graft.rs/docs/internals/) |
| Turso Cloud separates a durably acknowledged WAL from segmented generations that can be read lazily. | Separate small WAL publications from checkpoints. A future page index should let a new server fetch just the pages its first query needs. [Turso Cloud durability](https://turso.tech/blog/how-does-the-turso-cloud-keep-your-data-durable-and-safe) |
| SlateDB can encounter multiple persistent format versions in one database. Its readers and compactors must understand the files they consume. | Version recovery records and payload encodings explicitly. Exercise mixed-format reads, append and interrupted upgrades before enabling any new writer. [SlateDB compatibility](https://slatedb.io/docs/operations/compatibility/) |

Use the two formats as baselines for live measurements. Evaluate segment sizes and checkpoint intervals against write bandwidth, object request counts, and the time to the first successful read from an empty cache. Garbage collection requires a proven reachability rule covering pinned readers, published checkpoints and in-flight writers.
