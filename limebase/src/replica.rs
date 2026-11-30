//! Ship immutable committed objects in revision order. The local slot PUT
//! doubles as the durable replication cursor and the point of reader visibility.
use std::sync::atomic::Ordering;

use bytes::Bytes;
use hmac::{Hmac, Mac};
use object_store::{ObjectStore, path::Path};
use sha2::{Digest, Sha256};

use crate::{Database, Error, History, Receipt, Record, Result};

mod readiness;
pub(crate) use readiness::{ReplicaReadiness, VerificationGroup};
#[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
mod repair;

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

#[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
#[derive(Clone)]
struct InlinePublication {
    parent: Receipt,
    receipt: Receipt,
    slot: Bytes,
}

#[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
#[derive(Default)]
pub(super) struct RecentInline {
    entries: std::collections::VecDeque<InlinePublication>,
    bytes: usize,
}

#[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
impl RecentInline {
    const MAX_ENTRIES: usize = 2 * crate::commit_group::WINDOW as usize;
    const MAX_BYTES: usize = 512 * 1024;

    // Published groups already own separate encoded slots. Retain those buffers
    // for connected followers without copying them or signing frames on the writer.
    pub(super) fn remember(&mut self, parent: Receipt, receipt: Receipt, slot: &Bytes) {
        if slot.len() > Self::MAX_BYTES {
            return;
        }
        let index = match self
            .entries
            .binary_search_by_key(&parent.revision, |entry| entry.parent.revision)
        {
            Ok(_) => return, // An exact retry can confirm the same durable slot again.
            Err(index) => index,
        };
        self.bytes += slot.len();
        self.entries.insert(
            index,
            InlinePublication {
                parent,
                receipt,
                slot: slot.clone(),
            },
        );
        while self.entries.len() > Self::MAX_ENTRIES || self.bytes > Self::MAX_BYTES {
            self.bytes -= self
                .entries
                .pop_front()
                .expect("nonempty window")
                .slot
                .len();
        }
    }

    fn successor(&self, parent: Receipt) -> Option<InlinePublication> {
        let index = self
            .entries
            .binary_search_by_key(&parent.revision, |entry| entry.parent.revision)
            .ok()?;
        self.entries
            .get(index)
            .filter(|entry| entry.parent == parent)
            .cloned()
    }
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

// A stream moving through a historical group otherwise reopens and hashes its
// entire frame for both the predecessor and successor of every logical change.
#[derive(Default)]
pub(crate) struct ReplayGroup(Option<crate::commit_group::Group>);

impl ReplayGroup {
    const MAX_BYTES: usize = 2 * 1024 * 1024;

    async fn slot(&mut self, db: &Database, revision: u64) -> Result<Option<Bytes>> {
        if let Some(group) = &self.0
            && (group.start..=group.end()).contains(&revision)
        {
            return Ok(Some(group.member(revision)?.clone()));
        }
        let Some(group) = db.record_group(revision).await? else {
            // A caught-up stream can remain connected to an idle database.
            self.0 = None;
            return Ok(None);
        };
        let bytes = group.member(revision)?.clone();
        db.confirm_local_object(&db.record_path(group.start))
            .await?;
        self.0 = (group.encoded_len() <= Self::MAX_BYTES).then_some(group);
        Ok(Some(bytes))
    }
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

    /// A checkpoint has no patch parent. Bind it to the already applied branch
    /// just before installation, even if a speculative fetch read a different
    /// valid archive while an earlier window was still being applied.
    #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
    pub(crate) async fn verify_checkpoint_predecessor(
        &self,
        group: &crate::commit_group::Group,
        parent: Receipt,
    ) -> Result<()> {
        let expected = if parent.revision >= group.start {
            Some(
                self.decode_record(group.member(parent.revision)?, parent.revision)?
                    .receipt,
            )
        } else {
            self.stored_receipt_at(parent.revision).await?
        };
        if expected != Some(parent) {
            return Err(Error::Invalid(
                "archive predecessor differs from local history".into(),
            ));
        }
        Ok(())
    }

    /// Fetch the next complete publication after the replica's last receipt.
    /// A mismatched receipt indicates divergent histories and fails closed.
    pub async fn change_after(&self, after: Option<Receipt>) -> Result<Option<PublishedChange>> {
        #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
        if self.fixed_disk_lock.is_some() {
            return self.change_from_disk(after, None).await;
        }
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
        self.stored_change_after(after).await
    }

    pub(crate) async fn stored_change_after(
        &self,
        after: Option<Receipt>,
    ) -> Result<Option<PublishedChange>> {
        self.change_from_store(after, None, None).await
    }

    async fn change_from_store(
        &self,
        after: Option<Receipt>,
        confirmed: Option<Receipt>,
        mut replay: Option<&mut ReplayGroup>,
    ) -> Result<Option<PublishedChange>> {
        if self
            .replica_base
            .get()
            .is_some_and(|base| after.map_or(0, |r| r.revision) < base.floor())
        {
            return Err(Error::Conflict(after.map_or(0, |r| r.revision)));
        }
        if let Some(previous) = after
            && Some(previous) != confirmed
        {
            let stored = match replay.as_deref_mut() {
                Some(replay) => replay
                    .slot(self, previous.revision)
                    .await?
                    .map(|bytes| self.decode_record(&bytes, previous.revision))
                    .transpose()?
                    .map(|record| record.receipt),
                None => self.stored_receipt_at(previous.revision).await?,
            };
            if stored != after {
                return Err(Error::Conflict(previous.revision));
            }
        }
        let revision = next(after)?;
        if self
            .replica_base
            .get()
            .is_some_and(|base| revision < base.checkpoint.revision)
        {
            return Err(Error::Conflict(after.map_or(0, |r| r.revision)));
        }
        let slot = match replay {
            Some(replay) => replay.slot(self, revision).await?,
            None => self.record_bytes(revision).await?,
        };
        let Some(slot) = slot else {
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

    #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
    pub(crate) async fn change_from_disk(
        &self,
        after: Option<Receipt>,
        replay: Option<&mut ReplayGroup>,
    ) -> Result<Option<PublishedChange>> {
        let (entry, last) = {
            let recent = self.publications.recent_inline.lock().unwrap();
            (
                after.and_then(|parent| recent.successor(parent)),
                recent.entries.back().map(|entry| entry.receipt),
            )
        };
        if let Some(entry) = entry {
            return Ok(Some(self.replication_frame(
                after,
                entry.receipt,
                &entry.slot,
                Bytes::new(),
            )));
        }
        // Still probe the next slot: an independent handle may have published it.
        self.change_from_store(after, last, replay).await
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

/// The transport proof binds the raw slot to one exact predecessor. Retain
/// that predecessor until the change is installed, including across read-ahead.
pub(crate) struct VerifiedChange {
    after: Option<Receipt>,
    record: Record,
    slot: Bytes,
    payload: Bytes,
}

impl VerifiedChange {
    /// A confirmed physical group may contain large external payloads. Install
    /// the inline prefix before fetching one, and install that payload alone.
    #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
    fn archive_batch(
        archive: &Database,
        mut after: Option<Receipt>,
        group: &crate::commit_group::Group,
    ) -> Result<Vec<Self>> {
        let mut batch = Vec::new();
        let mut remaining = Self::MAX_GROUP_BYTES;
        for revision in next(after)?..=group.end() {
            let slot = group.member(revision)?;
            let record = archive.decode_record(slot, revision)?;
            let external = record.inline_payload().is_none();
            let size = slot.len().saturating_add(HEADER);
            if !batch.is_empty() && (external || size > remaining) {
                break;
            }
            // The confirmed archive supplies external bytes during installation.
            let receipt = record.receipt;
            batch.push(Self {
                after,
                record,
                slot: slot.clone(),
                payload: Bytes::new(),
            });
            after = Some(receipt);
            remaining = remaining.saturating_sub(size);
            if external || remaining == 0 {
                break;
            }
        }
        Ok(batch)
    }

    #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
    pub(crate) const MAX_GROUP_BYTES: usize = 2 * 1024 * 1024;

    pub(crate) fn from_publication(
        db: &Database,
        after: Option<Receipt>,
        change: PublishedChange,
    ) -> Result<Self> {
        Self::from_parts(db, after, change.header_and_record, change.payload)
    }

    #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
    pub(crate) fn receipt(&self) -> Receipt {
        self.record.receipt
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
        Self::from_parts(db, after, frame.slice(..end), frame.slice(end..))
    }

    fn from_parts(
        db: &Database,
        after: Option<Receipt>,
        header_and_record: Bytes,
        payload: Bytes,
    ) -> Result<Self> {
        let slot = header_and_record.slice(HEADER..);
        authenticator(db, after, RECORD_DOMAIN, &slot)
            .verify_slice(&header_and_record[8..HEADER])
            .map_err(|_| {
                Error::Invalid("replication key, prefix, predecessor or record mismatch".into())
            })?;
        let record = Record::decode(&slot, next(after)?)?;
        Ok(Self {
            after,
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
        db.head_cache = Default::default();
        if let Some(base) = crate::ReplicaBase::load(&db).await? {
            db.replica_base = std::sync::Arc::new(std::sync::OnceLock::from(base));
        }
        #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
        let _opening = db.pin_snapshot_open().await?;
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

    #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
    pub(crate) async fn refresh_caught_up_history(&mut self) -> Result<()> {
        let _opening = self.db.pin_snapshot_open().await?;
        if self.db.rebase_retained_history(&mut self.history).await? {
            self.expose_position();
        }
        Ok(())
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

    // One private SQL verifier per burst on this replica. An unchanged range
    // can reuse its authenticated bytes across successive snapshots.
    #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
    pub(crate) fn replay_verifier(&self) -> Database {
        let mut reader = self.db.clone();
        if reader.paged && reader.read_cache_bytes > 0 {
            reader.snapshot_ranges = Some(Default::default());
        }
        reader
    }

    /// Apply one complete frame, authenticated against this exact predecessor.
    /// A cancelled or interrupted apply can be retried before advancing.
    pub async fn apply(&mut self, frame: Bytes) -> Result<Receipt> {
        self.apply_frame(frame, None).await
    }

    pub(super) async fn apply_frame(
        &mut self,
        frame: Bytes,
        verifier: Option<&Database>,
    ) -> Result<Receipt> {
        let change = VerifiedChange::from_frame(&self.db, self.position(), frame)?;
        self.apply_verified(vec![change], verifier).await
    }

    /// Apply a complete local publication without copying its encrypted payload.
    pub async fn apply_change(&mut self, change: PublishedChange) -> Result<Receipt> {
        self.apply_publication(change, None).await
    }

    pub(super) async fn apply_publication(
        &mut self,
        change: PublishedChange,
        verifier: Option<&Database>,
    ) -> Result<Receipt> {
        let change = VerifiedChange::from_publication(&self.db, self.position(), change)?;
        self.apply_verified(vec![change], verifier).await
    }

    pub(crate) async fn apply_verified(
        &mut self,
        changes: Vec<VerifiedChange>,
        verifier: Option<&Database>,
    ) -> Result<Receipt> {
        self.apply_batch(changes, verifier, None).await
    }

    #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
    pub(crate) async fn apply_archive_batch(
        &mut self,
        archive: &Database,
        group: &crate::commit_group::Group,
        verifier: &Database,
    ) -> Result<Receipt> {
        let after = self.position();
        let changes = VerifiedChange::archive_batch(archive, after, group)?;
        if let Some(parent) = after
            && changes
                .first()
                .is_some_and(|change| change.record.is_checkpoint())
        {
            archive.verify_checkpoint_predecessor(group, parent).await?;
        }
        self.apply_batch(changes, Some(verifier), Some(archive))
            .await
    }

    async fn apply_batch(
        &mut self,
        changes: Vec<VerifiedChange>,
        verifier: Option<&Database>,
        archive: Option<&Database>,
    ) -> Result<Receipt> {
        let start = next(self.position())?;
        let verifier = verifier.unwrap_or(&self.db);
        let staged = (changes.len() > 1).then(|| {
            let mut private = verifier.clone();
            private.verification_group = Some(std::sync::Arc::new(VerificationGroup::new(
                changes
                    .iter()
                    .filter_map(|change| {
                        change
                            .record
                            .inline_payload()
                            .map(|bytes| (change.record.receipt, bytes.clone()))
                    })
                    .collect(),
            )));
            private
        });
        let verifier = staged.as_ref().unwrap_or(verifier);
        #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
        let _opening = self.db.pin_snapshot_open().await?;
        let mut candidate = self.history.clone();
        #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
        self.db.rebase_retained_history(&mut candidate).await?;
        let mut slots = Vec::new();
        let mut verified_len = None;
        for change in changes {
            if slots.len() >= crate::commit_group::capacity(start)
                || change.after != candidate.last().map(|r| r.receipt)
            {
                return Err(Error::Invalid("noncontiguous replica group".into()));
            }
            candidate.push(change.record)?;
            let record = candidate.last().expect("appended a revision");
            if record.inline_payload().is_some() {
                if !change.payload.is_empty() {
                    return Err(Error::Invalid(
                        "unexpected trailing replication payload".into(),
                    ));
                }
            } else {
                let payload = match archive {
                    #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
                    Some(src) if self.db.restore_archive_image(src, record).await? => None,
                    Some(src) => Some(record.read_verified(src).await?),
                    None => Some(change.payload),
                };
                if let Some(bytes) = payload {
                    if Sha256::digest(&bytes)[..] != record.sha256 {
                        return Err(Error::Invalid(format!(
                            "replication checksum at revision {}",
                            record.receipt.revision
                        )));
                    }
                    self.db.install_replica_index(record, &bytes).await?;
                    self.put_immutable(&record.path(&self.db.prefix), bytes)
                        .await?;
                }
            }
            if let Some(group) = &verifier.verification_group {
                verified_len = group
                    .verify_snapshot(verifier, &mut candidate, verified_len)
                    .await?;
            } else {
                verifier.verify_replica_snapshot(&mut candidate).await?;
            }
            candidate.compact(&self.db)?;
            slots.push(change.slot);
        }
        if slots.is_empty() {
            return Err(Error::Invalid("empty replica group".into()));
        }
        #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
        self.publish_slots(start, &slots).await?;
        #[cfg(not(all(feature = "cluster", not(target_arch = "wasm32"))))]
        match slots.as_slice() {
            [only] => {
                self.put_immutable(&self.db.record_path(start), only.clone())
                    .await?
            }
            _ => {
                return Err(Error::Invalid(
                    "grouped replica publication requires cluster support".into(),
                ));
            }
        }

        let receipt = candidate.last().expect("verified group").receipt;
        self.history = candidate;
        self.expose_position();
        Ok(receipt)
    }

    #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
    async fn publish_slots(&self, mut start: u64, mut slots: &[Bytes]) -> Result<()> {
        // Seed records have their own immutable namespace and are never grouped.
        if self
            .db
            .replica_base
            .get()
            .is_some_and(|base| base.contains(start))
        {
            if slots.len() != 1 {
                return Err(Error::Invalid("cannot group a replica seed".into()));
            }
            return self
                .put_immutable(&self.db.record_path(start), slots[0].clone())
                .await;
        }
        while !slots.is_empty() {
            // A successor of a known complete group, or the first revision in
            // a window, cannot be an interior slot. On the ordinary append
            // path the create itself detects an earlier cancelled publication.
            let boundary =
                crate::commit_group::capacity(start) == crate::commit_group::WINDOW as usize;
            let existing = if boundary || self.db.known_group(start).1 {
                None
            } else {
                self.db
                    .canonical_group(self.db.store.as_ref(), start)
                    .await?
            };
            let group = match existing {
                Some(group) => group,
                None => {
                    let bytes = match slots {
                        [only] => only.clone(),
                        _ => crate::commit_group::encode(&self.db, start, slots)?,
                    };
                    match self
                        .db
                        .create_immutable_holding(
                            &self.db.record_path(start),
                            bytes,
                            self.db.publication_permit().await?,
                        )
                        .await
                    {
                        Ok(()) => {
                            self.db
                                .remember_publication(start, start + (slots.len() - 1) as u64);
                            return Ok(());
                        }
                        Err(err) => self
                            .db
                            .canonical_group(self.db.store.as_ref(), start)
                            .await?
                            .ok_or(err)?,
                    }
                }
            };
            // A cancelled append can finish after we reconnect. The live
            // stream and archive may retry the same revisions in other batches.
            // Compare exact logical slots and reestablish the original barrier.
            let n = slots.len().min((group.end() - start + 1) as usize);
            for (i, expected) in slots[..n].iter().enumerate() {
                if group.member(start + i as u64)? != expected {
                    return Err(Error::Invalid(format!(
                        "replica slot differs at revision {}",
                        start + i as u64
                    )));
                }
            }
            self.db
                .confirm_local_object(&self.db.record_path(group.start))
                .await?;
            slots = &slots[n..];
            if !slots.is_empty() {
                start += n as u64;
            }
        }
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
