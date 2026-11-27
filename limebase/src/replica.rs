//! Ship immutable committed objects in revision order. The local slot PUT
//! doubles as the durable replication cursor and the point of reader visibility.
use std::sync::{
    Mutex,
    atomic::{AtomicBool, AtomicU64, Ordering},
};

use bytes::Bytes;
use hmac::{Hmac, Mac};
use object_store::{ObjectStore, PutMode, path::Path};
use sha2::{Digest, Sha256};

use crate::{Database, Error, History, Receipt, Record, Result};

// Wire format v1: big-endian u64 record length, 32-byte HMAC, exact slot bytes,
// then the encrypted payload. The SQL-facing API never exposes a plaintext key.
const HEADER: usize = 40;
const RECORD_DOMAIN: &[u8] = b"limebase/replication/v1\0";
const LENGTH_DOMAIN: &[u8] = b"limebase/cluster/stream-length/v1\0";

const MAX_FAILED_RANGES: usize = 16;

#[derive(Clone, Default)]
struct Failures {
    generation: u64,
    metadata: bool,
    ranges: Vec<u64>,
    // Bound memory if readers encounter many damaged ranges before a probe.
    audit_all_ranges: bool,
}

impl Failures {
    fn is_empty(&self) -> bool {
        !self.metadata && self.ranges.is_empty() && !self.audit_all_ranges
    }
}

#[derive(Default)]
pub(crate) struct ReplicaReadiness {
    pub(crate) installed: AtomicBool,
    next_probe: AtomicU64,
    failures: Mutex<Failures>,
}

impl ReplicaReadiness {
    pub(crate) fn record_failure(&self) {
        let mut failures = self.failures.lock().unwrap();
        failures.generation += 1;
        failures.metadata = true;
    }

    pub(crate) fn record_range_failure(&self, range: u64) {
        let mut failures = self.failures.lock().unwrap();
        failures.generation += 1;
        if failures.ranges.contains(&range) {
            return;
        }
        if failures.ranges.len() < MAX_FAILED_RANGES {
            failures.ranges.push(range);
        } else {
            failures.audit_all_ranges = true;
        }
    }
}

/// One published revision, ready to send over a trusted transport.
#[derive(Clone)]
pub struct PublishedChange {
    receipt: Receipt,
    stream_header: Bytes,
    header_and_record: Bytes,
    payload: Bytes,
}

impl PublishedChange {
    pub fn receipt(&self) -> Receipt {
        self.receipt
    }

    /// Length of the raw authenticated frame returned by `into_chunks`.
    pub fn encoded_len(&self) -> usize {
        self.header_and_record.len() + self.payload.len()
    }

    /// Send both chunks in order. The checkpoint need not be copied to frame it.
    pub fn into_chunks(self) -> [Bytes; 2] {
        [self.header_and_record, self.payload]
    }

    /// The length and its authentication tag prefix the unchanged raw frame.
    /// All three buffers can be shared across subscribers.
    pub fn into_stream_chunks(self) -> [Bytes; 3] {
        [self.stream_header, self.header_and_record, self.payload]
    }
}

fn next(after: Option<Receipt>) -> Result<u64> {
    after
        .map_or(0, |r| r.revision)
        .checked_add(1)
        .ok_or_else(|| Error::Invalid("replication revision overflow".into()))
}

fn authenticator(
    db: &Database,
    after: Option<Receipt>,
    domain: &[u8],
    signed: &[u8],
) -> Hmac<Sha256> {
    let mut mac = Hmac::new_from_slice(&db.key).expect("32-byte key");
    mac.update(domain);
    let prefix = db.prefix.as_ref().as_bytes();
    mac.update(&(prefix.len() as u64).to_be_bytes());
    mac.update(prefix);
    mac.update(&after.map_or(0, |r| r.revision).to_be_bytes());
    if let Some(previous) = after {
        mac.update(previous.id.as_bytes());
    }
    mac.update(signed);
    mac
}

impl Database {
    /// Whether this handle serves only locally applied upstream changes.
    pub fn is_read_only(&self) -> bool {
        self.read_only
    }

    async fn next_record_after(&self, after: Option<Receipt>) -> Result<Option<(Bytes, Record)>> {
        if self
            .replica_base
            .get()
            .is_some_and(|base| after.map_or(0, |r| r.revision) < base.floor())
        {
            return Err(Error::Conflict(after.map_or(0, |r| r.revision)));
        }
        if let Some(previous) = after
            && self.receipt_at(previous.revision).await? != after
        {
            return Err(Error::Conflict(previous.revision));
        }
        let revision = next(after)?;
        if self
            .replica_base
            .get()
            .is_some_and(|base| revision < base.checkpoint.revision)
        {
            return Err(Error::Conflict(after.map_or(0, |r| r.revision)));
        }
        let Some(slot) = self.record_bytes(revision).await? else {
            return Ok(None);
        };
        let record = Record::decode(&slot, revision)?;
        if let Some(base) = self.replica_base.get() {
            base.check_record(&record)?;
        }
        Ok(Some((slot, record)))
    }

    /// Check the size of a replication frame against committed metadata without
    /// downloading its encrypted payload. This lets a receiver admit large
    /// checkpoints without trusting an unverified network length.
    pub async fn change_len_after(&self, after: Option<Receipt>) -> Result<Option<u64>> {
        let Some((slot, record)) = self.next_record_after(after).await? else {
            return Ok(None);
        };
        let payload = self
            .payload_store(&record)
            .head(&record.path(&self.prefix))
            .await?;
        let len = payload
            .size
            .checked_add(slot.len() as u64)
            .and_then(|len| len.checked_add(HEADER as u64))
            .ok_or_else(|| Error::Invalid("replication frame length overflow".into()))?;
        Ok(Some(len))
    }

    /// Fetch the next complete publication after the replica's last receipt.
    /// A mismatched receipt indicates divergent histories and fails closed.
    pub async fn change_after(&self, after: Option<Receipt>) -> Result<Option<PublishedChange>> {
        let Some((slot, record)) = self.next_record_after(after).await? else {
            return Ok(None);
        };
        let payload = record.read_verified(self).await?;
        let mut header = Vec::with_capacity(HEADER + slot.len());
        header.extend_from_slice(&(slot.len() as u64).to_be_bytes());
        header.extend_from_slice(
            &authenticator(self, after, RECORD_DOMAIN, &slot)
                .finalize()
                .into_bytes(),
        );
        header.extend_from_slice(&slot);
        let length = ((header.len() + payload.len()) as u64).to_be_bytes();
        let mut stream_header = Vec::with_capacity(40);
        stream_header.extend_from_slice(&length);
        stream_header.extend_from_slice(
            &authenticator(self, after, LENGTH_DOMAIN, &length)
                .finalize()
                .into_bytes(),
        );
        Ok(Some(PublishedChange {
            receipt: record.receipt,
            stream_header: stream_header.into(),
            header_and_record: header.into(),
            payload,
        }))
    }
}

/// A local database that serves pinned SQL snapshots as it follows a primary.
/// Use a dedicated store/prefix for the replica and the primary's database key.
pub struct ReadReplica {
    pub(crate) db: Database,
    pub(crate) history: History,
}

impl ReadReplica {
    /// Create a read-only cluster handle without doing any I/O. Its clones
    /// reject reads until a matching local snapshot has been verified.
    pub fn local_handle(
        authority: &Database,
        local: std::sync::Arc<dyn object_store::ObjectStore>,
    ) -> Database {
        let mut db = Database::new(local, authority.prefix.clone(), authority.key)
            .with_read_cache_bytes(authority.read_cache_bytes);
        db.read_only = true;
        db.replica_ready = Some(Default::default());
        db
    }

    /// Serve missing encrypted ranges from the authority and persist verified
    /// ranges on this node. Complete local replicas use `local_handle`.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn on_demand_handle(
        authority: &Database,
        local: std::sync::Arc<dyn object_store::ObjectStore>,
    ) -> Database {
        let mut db = Self::local_handle(authority, local).with_paged_checkpoints();
        db.replica_source = Some(authority.store.clone());
        db
    }

    /// Resume a local copy of this authority's database. The caller supplies
    /// a dedicated local store. Check its last receipt against the bucket so
    /// accidentally reusing another database's directory fails at startup.
    pub async fn open_for(
        authority: &Database,
        local: std::sync::Arc<dyn object_store::ObjectStore>,
    ) -> Result<Self> {
        Self::resume_for(authority, Self::local_handle(authority, local)).await
    }

    /// Check an existing local snapshot before releasing readers of a
    /// `local_handle`. An empty directory stays unavailable until replication.
    pub async fn resume_for(authority: &Database, local: Database) -> Result<Self> {
        if local.replica_ready.is_none()
            || local.prefix != authority.prefix
            || local.key != authority.key
        {
            return Err(Error::Invalid(
                "expected a matching cluster replica handle".into(),
            ));
        }
        let replica = Self::open(local.clone()).await?;
        replica.verified_position(authority).await?;
        if let Some(&base) = replica.db.replica_base.get() {
            local.replica_base.get_or_init(|| base);
        }
        let replica = Self {
            db: local,
            history: replica.history,
        };
        replica.expose_position();
        Ok(replica)
    }

    /// Resume from the last complete local slot. Missing or damaged durable
    /// data fails recovery in exactly the same way as a standalone database.
    pub async fn open(mut db: Database) -> Result<Self> {
        db.read_only = true;
        // Verify through private state. No concurrent reader of a cluster
        // handle can observe staged or mismatched data during a resume.
        db.replica_ready = None;
        db.replica_base = Default::default();
        db.read_cache = Default::default();
        db.epoch_cache = Default::default();
        if let Some(base) = crate::ReplicaBase::load(&db).await? {
            db.replica_base = std::sync::Arc::new(std::sync::OnceLock::from(base));
        }
        let (_, mut history) = db.scan_history(&db.read_cache).await?;
        if history.last().is_some() {
            db.verify_replica_snapshot(&mut history).await?;
        }
        Ok(Self { db, history })
    }

    /// Clone this handle for applications serving concurrent reads.
    pub fn database(&self) -> &Database {
        &self.db
    }

    pub fn position(&self) -> Option<Receipt> {
        self.history.last().map(|record| record.receipt)
    }

    /// Verify the stream's frame length before buffering its payload. The
    /// database key, prefix and current durable predecessor bind the proof.
    pub fn verify_stream_length(&self, length: u64, tag: &[u8]) -> Result<()> {
        authenticator(
            &self.db,
            self.position(),
            LENGTH_DOMAIN,
            &length.to_be_bytes(),
        )
        .verify_slice(tag)
        .map_err(|_| Error::Invalid("unauthenticated replication frame length".into()))
    }

    pub(crate) async fn verified_position(&self, authority: &Database) -> Result<Option<Receipt>> {
        let position = self.position();
        if let Some(last) = position
            && authority.receipt_at(last.revision).await? != position
        {
            return Err(Error::Invalid(
                "local replica does not match the authoritative database".into(),
            ));
        }
        Ok(position)
    }

    pub(crate) fn expose_position(&self) {
        if self.position().is_some() {
            self.db
                .read_cache
                .lock()
                .unwrap()
                .remember(self.history.clone());
            if let Some(ready) = &self.db.replica_ready {
                ready.installed.store(true, Ordering::Release);
            }
        }
    }

    /// Apply one complete frame, authenticated against this exact predecessor.
    /// A cancelled or interrupted apply can be retried before advancing.
    pub async fn apply(&mut self, frame: Bytes) -> Result<Receipt> {
        let invalid = || Error::Invalid("invalid replication frame".into());
        let header = frame.get(..HEADER).ok_or_else(invalid)?;
        let len = usize::try_from(u64::from_be_bytes(header[..8].try_into().unwrap()))
            .map_err(|_| invalid())?;
        let end = HEADER
            .checked_add(len)
            .filter(|end| *end <= frame.len())
            .ok_or_else(invalid)?;
        self.apply_parts(frame.slice(..end), frame.slice(end..))
            .await
    }

    /// Apply a complete local publication without copying its encrypted payload.
    pub async fn apply_change(&mut self, change: PublishedChange) -> Result<Receipt> {
        self.apply_parts(change.header_and_record, change.payload)
            .await
    }

    async fn apply_parts(&mut self, header_and_record: Bytes, payload: Bytes) -> Result<Receipt> {
        let slot = header_and_record.slice(HEADER..);
        authenticator(&self.db, self.position(), RECORD_DOMAIN, &slot)
            .verify_slice(&header_and_record[8..HEADER])
            .map_err(|_| {
                Error::Invalid("replication key, prefix, predecessor or record mismatch".into())
            })?;
        let revision = next(self.position())?;
        let record = Record::decode(&slot, revision)?;
        if Sha256::digest(&payload)[..] != record.sha256 {
            return Err(Error::Invalid(format!(
                "replication checksum at revision {revision}"
            )));
        }
        let receipt = record.receipt;
        let mut candidate = self.history.clone();
        let path = record.path(&self.db.prefix);
        self.db.install_replica_index(&record, &payload).await?;
        candidate.push(record)?;
        self.put_immutable(&path, payload).await?;
        // A primary may have a damaged bucket with a valid digest but a broken
        // WAL chain. Exercise normal recovery before readers can see the slot.
        self.db.verify_replica_snapshot(&mut candidate).await?;
        candidate.compact(&self.db)?;
        self.put_immutable(&self.db.record_path(revision), slot)
            .await?;
        self.history = candidate;
        self.expose_position();
        Ok(receipt)
    }

    pub(crate) async fn put_immutable(&self, path: &Path, bytes: Bytes) -> Result<()> {
        if let Err(err) = self
            .db
            .store
            .put_opts(path, bytes.clone().into(), PutMode::Create.into())
            .await
        {
            let existing = self.db.store.get(path).await;
            if let Ok(object) = existing {
                if object.bytes().await? == bytes {
                    return Ok(());
                }
                return Err(Error::Invalid(format!("replica object differs at {path}")));
            }
            return Err(err.into());
        }
        Ok(())
    }
}

impl Database {
    /// Whether a cluster replica has an installed snapshot and its local store
    /// has passed verification since its most recent read failure.
    pub fn replica_available(&self) -> bool {
        self.replica_ready.as_ref().is_some_and(|ready| {
            ready.installed.load(Ordering::Acquire) && ready.failures.lock().unwrap().is_empty()
        })
    }

    /// Check the local files required by the published snapshot. Healthy
    /// probes check local metadata and rotate across compacted patch ranges.
    /// A reported failure must pass verification before readiness is restored.
    pub async fn check_replica_storage(&self, position: Receipt) -> Result<()> {
        let ready = self.replica_ready.as_ref().ok_or(Error::ReplicaWarming)?;
        let failures = ready.failures.lock().unwrap().clone();
        let history = match self
            .inspect_replica_storage(position, failures.metadata)
            .await
        {
            Ok(history) => history,
            Err(err) => {
                ready.record_failure();
                return Err(err);
            }
        };
        // The replay tail omits compacted patch records. Exercise one live
        // extent per check without fetching anything from the sparse seed.
        let cursor = ready.next_probe.load(Ordering::Relaxed);
        if let Some((index, extent)) = history.indexed_extent_for_probe(cursor) {
            ready.next_probe.store(index + 1, Ordering::Relaxed);
            if let Some(extent) = extent {
                self.verify_local_range(index, &extent.source()).await?;
            }
        }
        if (!failures.ranges.is_empty() || failures.audit_all_ranges)
            && let Some(checkpoint) = history.checkpoint_record()
            && let Some(map) = &checkpoint.ranges
        {
            // Resolve the actual source for each logical range at this tip.
            // A newer patch can replace the sole reference to a missing file.
            let sources = crate::patch::Sources::new(self, checkpoint, map, &history)?;
            if failures.audit_all_ranges {
                for index in 0..sources.overlay.len.div_ceil(crate::patch::RANGE) {
                    if let Some(source) = sources.extent(self, index).await? {
                        self.verify_local_range(index, &source).await?;
                    }
                }
            } else {
                for &index in &failures.ranges {
                    if let Some(source) = sources.extent(self, index).await? {
                        self.verify_local_range(index, &source).await?;
                    }
                }
            }
        }
        if !failures.is_empty() {
            let mut current = ready.failures.lock().unwrap();
            // Concurrent reads or probes can discover new damage during the audit.
            if current.generation == failures.generation {
                current.metadata = false;
                current.ranges.clear();
                current.audit_all_ranges = false;
            }
        }
        Ok(())
    }

    async fn verify_local_range(
        &self,
        index: u64,
        source: &crate::patch::SourceRange,
    ) -> Result<()> {
        if !self
            .replica_base
            .get()
            .is_some_and(|base| base.is_sparse() && base.contains(source.receipt.revision))
        {
            self.read_checkpoint_range(index, source).await?;
        }
        Ok(())
    }

    async fn inspect_replica_storage(&self, position: Receipt, verify: bool) -> Result<History> {
        let mut history = self.read_cache.lock().unwrap().clone();
        if history.revision() < position.revision {
            (_, history) = self.scan_history(&self.read_cache).await?;
        }
        if history.revision() < position.revision {
            return Err(Error::Invalid("missing local replica history".into()));
        }
        for record in history.records() {
            self.store
                .head(&self.record_path(record.receipt.revision))
                .await?;
            if !self.is_remote_replica_payload(record)
                && let Err(err) = self.store.head(&record.path(&self.prefix)).await
                && self.report_missing_payload(&history, record)
            {
                return Err(err.into());
            }
        }
        if verify {
            // A cached history may have compacted many patches into one range
            // map. Reopen the durable metadata to check the exact published tip.
            let (_, mut recovered) = self.scan_history(&Default::default()).await?;
            if recovered.revision() < position.revision
                || self.receipt_at(position.revision).await? != Some(position)
            {
                return Err(Error::Invalid(
                    "missing or mismatched local replica slot".into(),
                ));
            }
            self.verify_replica_snapshot(&mut recovered).await?;
        }
        Ok(history)
    }

    fn report_missing_payload(&self, history: &History, record: &Record) -> bool {
        // Keep the ordinary HEAD path cheap. Only consult the range map when a
        // local object is missing: a recent patch can still appear in the tail
        // after every one of its ranges has been replaced.
        #[cfg(not(target_arch = "wasm32"))]
        let paged = self.paged && crate::paged::supported();
        #[cfg(target_arch = "wasm32")]
        let paged = false;
        if paged && let Some(map) = history.checkpoint_record().and_then(|r| r.ranges.as_ref()) {
            let indices: Box<dyn Iterator<Item = u64> + '_> = match &record.payload {
                Some(crate::Payload::Patch(patch)) => Box::new(patch.indices.iter().copied()),
                _ if record.is_checkpoint() => Box::new(0..map.len.div_ceil(crate::patch::RANGE)),
                _ => return true,
            };
            let mut missing = false;
            for index in indices
                .filter(|&i| history.range_owner(i) == Some(record.receipt))
                .take(MAX_FAILED_RANGES + 1)
            {
                if let Some(ready) = &self.replica_ready {
                    ready.record_range_failure(index);
                }
                missing = true;
            }
            return missing;
        }
        true
    }

    pub(crate) async fn verify_replica_snapshot(&self, history: &mut History) -> Result<()> {
        self.restore_transaction(history, None)
            .await?
            .run("SELECT count(*) FROM sqlite_schema", ())
            .await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::memory::InMemory;
    use std::sync::Arc;

    fn db(prefix: &str, key: u8) -> Database {
        Database::new(Arc::new(InMemory::new()), Path::from(prefix), [key; 32])
    }

    async fn frame(source: &Database, after: Option<Receipt>) -> Result<Bytes> {
        Ok(source
            .change_after(after)
            .await?
            .expect("published change")
            .into_chunks()
            .concat()
            .into())
    }

    #[tokio::test]
    async fn authenticated_changes_resume_after_partial_delivery() -> Result<()> {
        let source = db("notes", 3).with_incremental_writes();
        let first = source.execute("CREATE TABLE notes(body TEXT)", ()).await?;
        let second = source
            .execute("INSERT INTO notes VALUES ('restored')", ())
            .await?;
        let initial = frame(&source, None).await?;
        let update = frame(&source, Some(first)).await?;
        let destination = db("notes", 3);
        let mut follower = ReadReplica::open(destination.clone()).await?;
        let empty = follower.database().begin().await?;
        assert!(empty.execute("CREATE TABLE local(x)", ()).await.is_err());
        drop(empty);
        assert!(follower.apply(update.clone()).await.is_err());
        assert!(follower.apply(initial.slice(..HEADER - 1)).await.is_err());
        let mut corrupt = initial.to_vec();
        *corrupt.last_mut().unwrap() ^= 1;
        assert!(follower.apply(corrupt.into()).await.is_err());
        assert_eq!(follower.position(), None);
        assert_eq!(destination.receipt_at(1).await?, None);
        for wrong in [db("another", 3), db("notes", 4)] {
            assert!(
                ReadReplica::open(wrong)
                    .await?
                    .apply(initial.clone())
                    .await
                    .is_err()
            );
        }
        assert_eq!(follower.apply(initial).await?, first);
        // The primary's slot can be corrupt even when the payload hash is valid.
        // A signed frame must pass the same WAL validation as cold recovery.
        let slot = source.record_path(2);
        let valid = source.store.get(&slot).await?.bytes().await?;
        let mut invalid = Record::decode(&valid, 2)?;
        let Some(crate::storage::Payload::Wal { offset, .. }) = &mut invalid.payload else {
            panic!("expected WAL segment");
        };
        *offset = 8;
        source.store.put(&slot, invalid.encode()?.into()).await?;
        let invalid = frame(&source, Some(first)).await?;
        assert!(follower.apply(invalid).await.is_err());
        assert_eq!(destination.receipt_at(2).await?, None);
        assert_eq!(follower.position(), Some(first));
        source.store.put(&slot, valid.into()).await?;

        // A cancelled apply may have published the second payload locally.
        let record = source.record(2).await?.unwrap();
        destination
            .store
            .put(
                &record.path(&destination.prefix),
                record.read_verified(&source).await?.into(),
            )
            .await?;
        let mut follower = ReadReplica::open(destination).await?;
        assert_eq!(follower.position(), Some(first));
        assert_eq!(follower.apply(update).await?, second);
        assert!(source.change_after(Some(second)).await?.is_none());
        assert!(matches!(
            source
                .change_after(Some(Receipt {
                    revision: 1,
                    id: second.id
                }))
                .await,
            Err(Error::Conflict(1))
        ));
        let tx = follower.database().begin().await?;
        assert!(
            tx.execute("UPDATE notes SET body = 'local'", ())
                .await
                .is_err()
        );
        assert!(matches!(tx.commit().await, Err(Error::ReadOnly)));
        Ok(())
    }
}
