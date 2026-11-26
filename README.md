# clionedb

clionedb is an embeddable Rust library for self-hosted Turso SQL databases. The goal is to replace any server and recover every acknowledged transaction using the organization's S3 or R2 bucket and database key. The v0 branch starts with the single-node commit and recovery prototype.

## TODO

- [x] **Milestone 1 — durable SQL prototype.** Commit encrypted Turso data to an object store, then recover on empty local storage. Exercise explicit transactions, single-statement writes, rollback, competing commits and writer loss on both sides of publication.
- [ ] Run the durability suite on real AWS S3 and Cloudflare R2, including lost responses, throttling and service outages.
- [ ] Implement an object-storage-backed Turso I/O adapter for incremental WAL batches and periodic, verified checkpoints. Measure commit latency, object requests and cold recovery time.
- [ ] Serve one primary and local read replicas per database. Stream published changes between nodes and resume each replica from its last applied position.
- [ ] Publish ownership transfers in the same ordered log as commits. Fence former owners, drain healthy nodes and promote replacements after crashes.
- [ ] Add group commit, bounded caches and safe cleanup of unreachable objects. Exercise full-cluster loss and restore before enabling deletion.

## Milestone 1

Each transaction opens a private Turso database from the latest published image. clionedb injects a fresh `MemoryIO` with `Builder::with_io_impl()` so SQL, WAL writes and checkpointing use the same in-memory backend. The caller supplies a stable object prefix and a 32-byte key. Turso encrypts its database pages and WAL using its native encryption feature. [Turso custom I/O](https://turso.tech/blog/turso-0.6.0)

1. Run SQL on the private connection. A single-statement write uses the same transaction path.
2. Execute Turso's SQL `COMMIT` and checkpoint its WAL with `PRAGMA wal_checkpoint(TRUNCATE)`. Check the returned busy flag and frame counts before reading the database image.
3. Upload the encrypted image to a unique key. Publish a small record containing its UUID, revision and SHA-256 digest by creating the next numbered slot with `PutMode::Create`.
4. Return success once the slot is published. A replacement reads consecutive slots from revision 1, verifies the newest image digest and reopens it using the database key.

The slot creation is the public commit point. A crash after image upload leaves an unreachable object. A crash after slot creation leaves a recoverable transaction, even if the client missed its reply. Save `tx.receipt()` before committing when this distinction matters. Compare it with `db.receipt_at(revision)` after reconnecting. A matching receipt confirms success, a different receipt means another transaction won, and an empty slot can still have a request in flight.

Each transaction currently downloads and uploads a full database image, and opening it scans the commit history. Use a dedicated prefix on a strongly consistent store with atomic create-only writes. Keep its objects immutable and retain the encryption key outside the bucket. Commit metadata, including revision numbers and image digests, is visible to bucket readers. SQL transaction boundaries are owned by `begin`, `commit` and `rollback`.

## Try it

The embedding application provides an `object_store::ObjectStore` and its database key. For S3 or R2, use `object_store::aws::AmazonS3Builder` with the bucket's endpoint and credentials.

```rust
use std::sync::Arc;
use clionedb::{Database, Result};
use object_store::{ObjectStore, path::Path};

async fn save_note(store: Arc<dyn ObjectStore>, key: [u8; 32]) -> Result<()> {
    let db = Database::new(store, Path::from("databases/notes"), key);
    let tx = db.begin().await?;
    tx.execute("CREATE TABLE IF NOT EXISTS notes(body TEXT)", ()).await?;
    tx.execute("INSERT INTO notes VALUES (?)", ["first note"]).await?;
    tx.commit().await?;
    Ok(())
}
```

Run `cargo test --locked` for the in-memory and filesystem-backed tests. The crash test exits a writer subprocess, removes its scratch directory and opens the same object prefix on a fresh connection.

For the S3 integration test, configure `AWS_BUCKET`, `AWS_REGION` and credentials for a test bucket. Set `AWS_ENDPOINT` for R2 or an emulator and `AWS_ALLOW_HTTP=true` for a local HTTP emulator. The test writes to a unique prefix under `clionedb-tests/` and retains those objects for inspection.

```sh
cargo test --locked tests::s3_round_trip -- --exact --ignored
```
