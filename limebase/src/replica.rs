//! Ship immutable committed objects in revision order. The local slot PUT
//! doubles as the durable replication cursor and the point of reader visibility.
use std::sync::atomic::Ordering;

use bytes::Bytes;
use hmac::{Hmac, KeyInit, Mac};
use object_store::{ObjectStoreExt, path::Path};
use sha2::{Digest, Sha256};

use crate::{Database, Error, History, Receipt, Record, Result};

mod readiness;
pub(crate) use readiness::ReplicaReadiness;

// Wire format v1: big-endian u64 record length, 32-byte HMAC, exact slot bytes,
// then the encrypted payload if it is stored outside the slot.
const HEADER: usize = 40;
const RECORD_DOMAIN: &[u8] = b"limebase/replication/v1\0";
const LENGTH_DOMAIN: &[u8] = b"limebase/cluster/stream-length/v1\0";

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

    /// Length of the authenticated frame, excluding the stream length prefix.
    pub fn encoded_len(&self) -> usize {
        self.header_and_record.len() + self.payload.len()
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

    /// Fetch the next complete publication after the replica's last receipt.
    /// A mismatched receipt indicates divergent histories and fails closed.
    pub async fn change_after(&self, after: Option<Receipt>) -> Result<Option<PublishedChange>> {
        if let Some(history) = self.offline_snapshot().await?.pinned_history.as_deref() {
            if after == history.last().map(|r| r.receipt) {
                return Ok(None);
            }
            if let Some(previous) = after
                && previous.revision >= history.revision()
            {
                return Err(Error::Conflict(previous.revision));
            }
        }
        if self
            .replica_base
            .get()
            .is_some_and(|base| after.map_or(0, |r| r.revision) < base.floor())
        {
            return Err(Error::Conflict(after.map_or(0, |r| r.revision)));
        }
        if let Some(previous) = after
            && self.stored_receipt_at(previous.revision).await? != after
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
        let record = self.decode_record(&slot, revision)?;
        let payload = if record.inline_payload().is_some() {
            Bytes::new()
        } else {
            record.read_verified(self).await?
        };
        Ok(Some(self.replication_frame(
            after,
            record.receipt,
            &slot,
            payload,
        )))
    }

    fn replication_frame(
        &self,
        after: Option<Receipt>,
        receipt: Receipt,
        slot: &[u8],
        payload: Bytes,
    ) -> PublishedChange {
        let mut header = Vec::with_capacity(HEADER + slot.len());
        header.extend_from_slice(&(slot.len() as u64).to_be_bytes());
        header.extend_from_slice(
            &authenticator(self, after, RECORD_DOMAIN, slot)
                .finalize()
                .into_bytes(),
        );
        header.extend_from_slice(slot);
        let length = ((header.len() + payload.len()) as u64).to_be_bytes();
        let mut stream_header = Vec::with_capacity(40);
        stream_header.extend_from_slice(&length);
        stream_header.extend_from_slice(
            &authenticator(self, after, LENGTH_DOMAIN, &length)
                .finalize()
                .into_bytes(),
        );
        PublishedChange {
            receipt,
            stream_header: stream_header.into(),
            header_and_record: header.into(),
            payload,
        }
    }
}

/// A slot authenticated against the current replica position.
struct VerifiedChange {
    record: Record,
    slot: Bytes,
    payload: Bytes,
}

impl VerifiedChange {
    pub(crate) fn from_publication(
        db: &Database,
        after: Option<Receipt>,
        change: PublishedChange,
    ) -> Result<Self> {
        Self::verify_header(db, after, &change.header_and_record)?;
        Self::from_verified_slot(
            after,
            change.header_and_record.slice(HEADER..),
            change.payload,
        )
    }

    pub(crate) fn from_frame(db: &Database, after: Option<Receipt>, frame: Bytes) -> Result<Self> {
        let invalid = || Error::Invalid("invalid replication frame".into());
        let header = frame.get(..HEADER).ok_or_else(invalid)?;
        let len = usize::try_from(u64::from_be_bytes(header[..8].try_into().unwrap()))
            .map_err(|_| invalid())?;
        let end = HEADER
            .checked_add(len)
            .filter(|end| *end <= frame.len())
            .ok_or_else(invalid)?;
        Self::verify_header(db, after, &frame[..end])?;
        // Cached record fields share the slot. Don't pin an entire external
        // checkpoint or patch in history when it follows the slot in this frame.
        let slot = if end == frame.len() {
            frame.slice(HEADER..)
        } else {
            Bytes::copy_from_slice(&frame[HEADER..end])
        };
        Self::from_verified_slot(after, slot, frame.slice(end..))
    }

    fn verify_header(
        db: &Database,
        after: Option<Receipt>,
        header_and_record: &[u8],
    ) -> Result<()> {
        authenticator(db, after, RECORD_DOMAIN, &header_and_record[HEADER..])
            .verify_slice(&header_and_record[8..HEADER])
            .map_err(|_| {
                Error::Invalid("replication key, prefix, predecessor or record mismatch".into())
            })
    }

    fn from_verified_slot(after: Option<Receipt>, slot: Bytes, payload: Bytes) -> Result<Self> {
        let record = Record::decode(&slot, next(after)?)?;
        Ok(Self {
            record,
            slot,
            payload,
        })
    }
}

impl Database {
    pub(crate) fn verify_frame_length(
        &self,
        after: Option<Receipt>,
        length: u64,
        tag: &[u8],
    ) -> Result<()> {
        authenticator(self, after, LENGTH_DOMAIN, &length.to_be_bytes())
            .verify_slice(tag)
            .map_err(|_| Error::Invalid("unauthenticated replication frame length".into()))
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
        db.logger.clone_from(&authority.logger);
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
        #[cfg(not(target_arch = "wasm32"))]
        authority.require_journal()?;
        if local.replica_ready.is_none()
            || local.prefix != authority.prefix
            || local.key != authority.key
        {
            return Err(Error::Invalid(
                "expected a matching cluster replica handle".into(),
            ));
        }
        let replica = Self::open(local.clone()).await?;
        Self::install_resumed(authority, local, replica).await
    }

    async fn install_resumed(authority: &Database, local: Database, replica: Self) -> Result<Self> {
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
        db.claim_direct_storage().await?;
        db.read_only = true;
        // Verify through private state. No concurrent reader of a cluster
        // handle can observe staged or mismatched data during a resume.
        db.replica_ready = None;
        db.replica_base = Default::default();
        db.read_cache = Default::default();
        db.embedded_reads = Some(Default::default());
        db.head_cache = Default::default();
        let base = crate::ReplicaBase::load(&db).await?;
        if let Some(base) = base {
            db.replica_base = std::sync::Arc::new(std::sync::OnceLock::from(base));
        }
        let (_, mut history) = db.scan_history(&db.read_cache).await?;
        if history.last().is_some() {
            db.verify_replica_snapshot(&mut history).await?;
        }
        if base.is_some() {
            db.confirm_local_object(&crate::ReplicaBase::marker(&db))
                .await?;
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
        self.db.verify_frame_length(self.position(), length, tag)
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
        let change = VerifiedChange::from_frame(&self.db, self.position(), frame)?;
        self.apply_verified(change).await
    }

    /// Apply a complete local publication without copying its encrypted payload.
    pub async fn apply_change(&mut self, change: PublishedChange) -> Result<Receipt> {
        let change = VerifiedChange::from_publication(&self.db, self.position(), change)?;
        self.apply_verified(change).await
    }

    async fn apply_verified(&mut self, change: VerifiedChange) -> Result<Receipt> {
        let mut candidate = self.history.clone();
        let receipt = change.record.receipt;
        candidate.push(change.record)?;
        let record = candidate.last().expect("appended a revision");
        if record.inline_payload().is_some() {
            if !change.payload.is_empty() {
                return Err(Error::Invalid(
                    "unexpected trailing replication payload".into(),
                ));
            }
        } else {
            if Sha256::digest(&change.payload)[..] != record.sha256 {
                return Err(Error::Invalid(format!(
                    "replication checksum at revision {}",
                    receipt.revision
                )));
            }
            self.db
                .install_replica_index(record, &change.payload)
                .await?;
            self.put_immutable(&record.path(&self.db.prefix), change.payload)
                .await?;
        }
        self.db.verify_replica_snapshot(&mut candidate).await?;
        candidate.compact(&self.db)?;
        self.publish_slot(receipt.revision, change.slot).await?;
        self.history = candidate;
        self.expose_position();
        Ok(receipt)
    }

    async fn publish_slot(&self, revision: u64, slot: Bytes) -> Result<()> {
        let path = self.db.record_path(revision);
        if self
            .db
            .replica_base
            .get()
            .is_some_and(|base| base.contains(revision))
        {
            return self.put_immutable(&path, slot).await;
        }
        // Existing embedded replica stores can hold several logical slots in one
        // publication. Confirm the original physical entry on an overlapping retry.
        let boundary =
            crate::commit_group::capacity(revision) == crate::commit_group::WINDOW as usize;
        let overlapping = if boundary || self.db.known_group(revision).1 {
            None
        } else {
            self.db
                .canonical_group(self.db.store.as_ref(), revision)
                .await?
        };
        let group = match overlapping {
            Some(group) => group,
            None => match self.db.create_immutable(&path, slot.clone()).await {
                Ok(()) => {
                    self.db.remember_publication(revision, revision);
                    return Ok(());
                }
                Err(err) => self
                    .db
                    .canonical_group(self.db.store.as_ref(), revision)
                    .await?
                    .ok_or(err)?,
            },
        };
        if group.member(revision)? != &slot {
            return Err(Error::Invalid(format!(
                "replica slot differs at revision {revision}"
            )));
        }
        self.db
            .confirm_local_object(&self.db.record_path(group.start))
            .await?;
        Ok(())
    }

    pub(crate) async fn put_immutable(&self, path: &Path, bytes: Bytes) -> Result<()> {
        if let Err(err) = self.db.create_immutable(path, bytes.clone()).await {
            let existing = self.db.store.get(path).await;
            if let Ok(object) = existing {
                if object.bytes().await? == bytes {
                    self.db.confirm_local_object(path).await?;
                    return Ok(());
                }
                return Err(Error::Invalid(format!("replica object differs at {path}")));
            }
            return Err(err.into());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
