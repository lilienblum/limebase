//! An immutable archive of encrypted Turso checkpoints and native log bytes. A numbered
//! confirmation stores the signed manifest and, for a small log tail, the raw encrypted
//! tail. Checkpoints and larger tails use separately verified parts. Recovery checks
//! the checkpoint and every subsequent log segment before opening SQL.
use crate::{
    Database, Receipt,
    archive_reader::{archive_path, largest_after, signature, signature_mac},
};
use anyhow::{Context, Result, ensure};
use bytes::{Bytes, BytesMut};
use capture::Payload;
use futures_util::{StreamExt, TryStreamExt, stream};
use hmac::Mac;
use object_store::{GetOptions, GetRange, GetResult, ObjectStoreExt, path::Path as Key};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{fs::File, path::Path};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use turso::core::mvcc::{
    persistent_storage::logical_log::LOG_HDR_SIZE, replication::MvccLogCursor,
};
use uuid::Uuid;

mod capture;
mod cleanup;
mod cold;
mod embedded;
pub(crate) use embedded::{install_staged, parent_directory};
pub(crate) mod peer;
pub(crate) use cold::snapshot as cold_snapshot;
pub(crate) use reader::cold_sql;

#[derive(Debug, thiserror::Error)]
#[error("different native receipt history")]
pub(crate) struct NativeHistoryConflict;
mod ranges;
mod reader;
pub use reader::{ArchiveReplica, ArchiveRows, ArchiveSnapshot};
pub(crate) mod replica;
pub(crate) use capture::{Capture, TailCapture, capture_checkpoint, capture_tail};

const PART_SIZE: usize = 4 * 1024 * 1024;
const PART_DOWNLOADS: usize = 4;
const NATIVE_RANGE: usize = 64 * 1024;
// Each reader generation bootstraps its MVCC versions from this checkpoint's log.
// Rotate the source checkpoint before publishing a tail the receiver cannot open.
const MAX_REPLAY: u64 = 32 * 1024 * 1024;
const MAX_MANIFEST: usize = 4096;
const INLINE_LOG: usize = 256 * 1024;
// A confirmation starts with the byte length of the signed JSON manifest.
const CONFIRMATION_HEADER: usize = 2;
const MAX_HEADER: usize = CONFIRMATION_HEADER + MAX_MANIFEST;
const MAX_CONFIRMATION: usize = MAX_HEADER + INLINE_LOG;
const TAG_SIZE: usize = 32;
const MANIFEST_DOMAIN: &[u8] = b"native-checkpoint-and-log-manifest";
pub(crate) const DATABASE_FILE: &str = "main.db";
const LOG_FILE: &str = "main.db-log";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Cursor {
    checkpoint_txid: u64,
    header: Vec<u8>,
    offset: u64,
    crc32c: u32,
}

impl From<MvccLogCursor> for Cursor {
    fn from(cursor: MvccLogCursor) -> Self {
        Self {
            checkpoint_txid: cursor.checkpoint_txid,
            header: cursor.header.to_vec(),
            offset: cursor.offset,
            crc32c: cursor.crc32c,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
enum CheckpointSource {
    Archive,
    Peer,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Manifest {
    owner: Uuid,
    // A peer sequence belongs to the requesting receiver. An archive sequence
    // belongs to the shared immutable confirmation chain.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    peer_base: Option<CheckpointSource>,
    sequence: u64,
    parent: Option<[u8; TAG_SIZE]>,
    checkpoint: u64,
    checkpoint_digest: [u8; 32],
    receipt: Option<Receipt>,
    after: Option<Cursor>,
    end: Cursor,
    size: u64,
    digest: [u8; 32],
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct NativeTip {
    manifest: Manifest,
    tag: [u8; TAG_SIZE],
}

impl NativeTip {
    pub(crate) fn receipt(&self) -> Option<Receipt> {
        self.manifest.receipt
    }

    fn cursor(&self) -> Result<MvccLogCursor> {
        let end = &self.manifest.end;
        Ok(MvccLogCursor {
            checkpoint_txid: end.checkpoint_txid,
            header: end.header.as_slice().try_into()?,
            offset: end.offset,
            crc32c: end.crc32c,
        })
    }

    pub(crate) fn verify_position(&self, connection: &turso::Connection) -> Result<()> {
        let recovered = connection
            .latest_mvcc_commit_receipt()?
            .map(|(revision, id)| Receipt {
                revision,
                id: Uuid::from_bytes(id),
            });
        ensure!(
            recovered == self.receipt(),
            "recovered a different native commit receipt"
        );
        let cursor = self.cursor()?;
        ensure!(
            matches!(connection.read_mvcc_replication_log(&cursor, 0)?,
                turso::core::mvcc::replication::MvccLogRead::Batch { end, bytes } if end == cursor && bytes.is_empty()),
            "recovered a different native log boundary"
        );
        Ok(())
    }
}

impl Manifest {
    fn inline_len(&self) -> usize {
        if self.after.is_some() && self.size <= INLINE_LOG as u64 {
            self.size as usize
        } else {
            0
        }
    }

    fn validate(&self, owner: Uuid, sequence: u64) -> Result<()> {
        ensure!(
            self.owner == owner
                && self.sequence == sequence
                && sequence > 0
                && self.parent.is_some() == (sequence > 1)
                && (1..=sequence).contains(&self.checkpoint)
                && self.receipt.is_none_or(|r| r.revision > 0)
                && self.size > 0
                && self.end.checkpoint_txid > 0
                && self.end.header.len() == LOG_HDR_SIZE,
            "invalid native archive manifest at {sequence}"
        );
        if let Some(after) = &self.after {
            ensure!(
                self.checkpoint < sequence
                    && after.header == self.end.header
                    && after.checkpoint_txid == self.end.checkpoint_txid
                    && after.offset >= LOG_HDR_SIZE as u64
                    && self.end.offset.checked_sub(after.offset) == Some(self.size),
                "invalid native log boundaries"
            );
        } else {
            ensure!(
                self.checkpoint == sequence
                    && self.checkpoint_digest == self.digest
                    && self.end.offset == LOG_HDR_SIZE as u64,
                "invalid native checkpoint boundary"
            );
        }
        Ok(())
    }

    fn follows(&self, previous: &NativeTip) -> Result<()> {
        let old = &previous.manifest;
        ensure!(
            self.owner == old.owner
                && self.parent == Some(previous.tag)
                && self.sequence.checked_sub(1) == Some(old.sequence),
            "native archive history has a gap or different predecessor"
        );
        let revision = |r: Option<Receipt>| r.map_or(0, |r| r.revision);
        // A rotation can capture the exact same logical commit. Log data cannot
        // advance the public history without a corresponding durable receipt.
        ensure!(
            revision(self.receipt) > revision(old.receipt)
                || (self.after.is_none() && self.receipt == old.receipt),
            "native archive receipt did not follow its predecessor"
        );
        if let Some(after) = &self.after {
            ensure!(
                after == &old.end
                    && self.checkpoint == old.checkpoint
                    && self.checkpoint_digest == old.checkpoint_digest,
                "native archive log cursor or checkpoint mismatch"
            );
        }
        Ok(())
    }
}

#[derive(Clone)]
pub(crate) struct NativeArchive {
    db: Database,
    owner: Uuid,
    root: Key,
}

impl NativeArchive {
    pub(crate) fn new(db: &Database, owner: Uuid) -> Self {
        Self {
            db: db.clone(),
            owner,
            root: archive_path(db).join("native-v1"),
        }
    }

    fn marker(&self, sequence: u64) -> Key {
        self.root
            .clone()
            .join("through")
            .join(format!("{sequence:020}"))
    }

    fn part(&self, sequence: u64, digest: &[u8; 32], index: u64) -> Key {
        self.root.clone().join("data").join(format!(
            "{sequence:020}-{}-{index:020}",
            hex::encode(digest)
        ))
    }

    async fn read(&self, sequence: u64) -> Result<NativeTip> {
        Ok(self.confirmation(sequence, false).await?.tip)
    }

    async fn confirmation(&self, sequence: u64, include_log: bool) -> Result<Confirmation> {
        let key = self.marker(sequence);
        // Polling only needs the bounded signed header. Recovery fetches the complete
        // confirmation once, including a small transaction suffix if present.
        let opts = GetOptions {
            range: (!include_log).then_some(GetRange::Bounded(0..MAX_HEADER as u64)),
            ..Default::default()
        };
        let object = self.db.store.get_opts(&key, opts).await?;
        let total = usize::try_from(object.meta.size)?;
        ensure!(total <= MAX_CONFIRMATION, "oversized native confirmation");
        let length = if include_log {
            total
        } else {
            total.min(MAX_HEADER)
        };
        ensure!(
            object.range == (0..length as u64),
            "invalid native confirmation range"
        );
        let bytes = bounded_bytes(object, &key, length).await?;
        let length = u16::from_le_bytes(
            bytes
                .get(..CONFIRMATION_HEADER)
                .context("truncated native confirmation")?
                .try_into()?,
        ) as usize;
        ensure!(
            length <= MAX_MANIFEST && CONFIRMATION_HEADER + length <= bytes.len(),
            "invalid native manifest length"
        );
        let end = CONFIRMATION_HEADER + length;
        let metadata = bytes.slice(CONFIRMATION_HEADER..end);
        let tip = self.decode_tip(sequence, &metadata)?;
        ensure!(
            total == end + tip.manifest.inline_len(),
            "native confirmation has a missing or unexpected log suffix"
        );
        let inline = if include_log {
            bytes.slice(end..)
        } else {
            Bytes::new()
        };
        Ok(Confirmation {
            tip,
            metadata,
            inline,
        })
    }

    fn decode_tip(&self, sequence: u64, bytes: &[u8]) -> Result<NativeTip> {
        let tip = self.decode_position(sequence, bytes)?;
        ensure!(
            tip.manifest.peer_base.is_none(),
            "expected archive confirmation"
        );
        Ok(tip)
    }

    fn decode_position(&self, sequence: u64, bytes: &[u8]) -> Result<NativeTip> {
        ensure!(
            (TAG_SIZE + 1..=MAX_MANIFEST).contains(&bytes.len()),
            "invalid native confirmation length"
        );
        let (tag, body) = bytes.split_at(TAG_SIZE);
        let manifest: Manifest = serde_json::from_slice(body)?;
        let domain = if manifest.peer_base.is_some() {
            peer::DOMAIN
        } else {
            MANIFEST_DOMAIN
        };
        signature_mac(&self.db, domain, body)
            .verify_slice(tag)
            .with_context(|| format!("invalid native manifest signature at {sequence}"))?;
        manifest.validate(self.owner, sequence)?;
        Ok(NativeTip {
            manifest,
            tag: tag.try_into()?,
        })
    }

    pub(crate) async fn tip(&self) -> Result<Option<NativeTip>> {
        self.db.verify_archive_storage(self.owner).await?;
        // The hint skips old listing pages; we still authenticate the returned
        // manifest, even if the archive has not advanced since the last call.
        let known = &self.db.publications.native_archive_sequence;
        let last = largest_after(
            &self.db,
            &self.root.clone().join("through"),
            known.load(std::sync::atomic::Ordering::Relaxed),
        )
        .await?;
        if last == 0 {
            Ok(None)
        } else {
            let tip = self.read(last).await?;
            known.fetch_max(last, std::sync::atomic::Ordering::Relaxed);
            Ok(Some(tip))
        }
    }

    /// Read an object using its bounded advertised size, enforcing that bound
    /// again while collecting the response body.
    async fn body(&self, key: &Key, limit: usize) -> Result<Bytes> {
        let object = self.db.store.get(key).await?;
        let size = usize::try_from(object.meta.size)?;
        ensure!(size <= limit, "oversized native archive object at {key}");
        bounded_bytes(object, key, size).await
    }

    async fn create(&self, key: &Key, bytes: Bytes) -> Result<()> {
        if let Err(error) = self.db.create_immutable(key, bytes.clone()).await {
            let restored = self.body(key, bytes.len()).await.with_context(|| {
                format!("could not reconcile native archive create at {key}: {error}")
            })?;
            ensure!(
                restored == bytes,
                "conflicting immutable native archive object at {key}"
            );
            self.db.confirm_local_object(key).await?;
        }
        Ok(())
    }

    /// Confirm a small log tail in one immutable write. Publish any external parts
    /// before the confirmation. Retrying a slot requires the original bytes.
    pub(crate) async fn publish(
        &self,
        previous: Option<&NativeTip>,
        capture: Capture,
    ) -> Result<NativeTip> {
        self.db.verify_archive_storage(self.owner).await?;
        if let Some(old) = previous {
            ensure!(
                self.read(old.manifest.sequence).await? == *old,
                "different native archive predecessor"
            );
        }
        let (tip, signed, source) = self.prepare_capture(previous, capture, None).await?;
        let manifest = &tip.manifest;
        let sequence = manifest.sequence;
        let size = manifest.size;
        let digest = manifest.digest;
        let mut file = source.into_reader()?;
        if manifest.inline_len() == 0 {
            for index in 0..size.div_ceil(PART_SIZE as u64) {
                let mut bytes = vec![0; part_size(size, index)];
                file.read_exact(&mut bytes).await?;
                let bytes = if manifest.after.is_none() {
                    self.seal_checkpoint_part(manifest, index, &bytes)
                } else {
                    bytes.into()
                };
                self.create(&self.part(sequence, &digest, index), bytes)
                    .await?;
            }
        }
        let mut wire =
            Vec::with_capacity(CONFIRMATION_HEADER + signed.len() + manifest.inline_len());
        wire.extend_from_slice(&(signed.len() as u16).to_le_bytes());
        wire.extend_from_slice(&signed);
        if manifest.inline_len() != 0 {
            let start = wire.len();
            wire.resize(start + manifest.inline_len(), 0);
            file.read_exact(&mut wire[start..]).await?;
        }
        self.create(&self.marker(sequence), wire.into()).await?;
        self.db
            .publications
            .native_archive_sequence
            .fetch_max(sequence, std::sync::atomic::Ordering::Relaxed);
        Ok(tip)
    }

    async fn prepare_capture(
        &self,
        previous: Option<&NativeTip>,
        capture: Capture,
        peer_base: Option<CheckpointSource>,
    ) -> Result<(NativeTip, Bytes, Payload)> {
        let sequence = if let Some(old) = previous {
            old.manifest
                .sequence
                .checked_add(1)
                .context("native archive sequence exhausted")?
        } else {
            1
        };
        let (size, digest) = capture.payload.digest().await?;
        let (checkpoint, checkpoint_digest) = if capture.after.is_some() {
            let base = &previous
                .context("native log requires a checkpoint")?
                .manifest;
            (base.checkpoint, base.checkpoint_digest)
        } else {
            (sequence, digest)
        };
        let manifest = Manifest {
            owner: self.owner,
            peer_base,
            sequence,
            parent: previous.map(|tip| tip.tag),
            checkpoint,
            checkpoint_digest,
            receipt: capture.receipt,
            after: capture.after.map(Into::into),
            end: capture.end.into(),
            size,
            digest,
        };
        manifest.validate(self.owner, sequence)?;
        if let Some(old) = previous {
            manifest.follows(old)?;
        }
        let json = serde_json::to_vec(&manifest)?;
        let domain = if peer_base.is_some() {
            peer::DOMAIN
        } else {
            MANIFEST_DOMAIN
        };
        let tag = signature(&self.db, domain, &json);
        ensure!(
            TAG_SIZE + json.len() <= MAX_MANIFEST,
            "oversized native manifest"
        );
        let mut signed = BytesMut::with_capacity(TAG_SIZE + json.len());
        signed.extend_from_slice(&tag);
        signed.extend_from_slice(&json);
        Ok((
            NativeTip {
                manifest,
                tag: tag.as_ref().try_into()?,
            },
            signed.freeze(),
            capture.payload,
        ))
    }

    /// Verify the complete next transaction suffix before advancing the local cursor.
    async fn receive_successor(
        &self,
        previous: &NativeTip,
        file: &mut tokio::fs::File,
    ) -> Result<NativeTip> {
        let sequence = previous
            .manifest
            .sequence
            .checked_add(1)
            .context("native archive sequence exhausted")?;
        let confirmation = self.confirmation(sequence, true).await?;
        let next = confirmation.tip;
        next.manifest
            .follows(previous)
            .context(NativeHistoryConflict)?;
        ensure!(
            next.manifest.after.is_some(),
            "unexpected rotation inside native archive generation"
        );
        if next.manifest.inline_len() != 0 {
            ensure!(
                <[u8; 32]>::from(Sha256::digest(&confirmation.inline)) == next.manifest.digest,
                "native archive inline log digest mismatch"
            );
            file.write_all(&confirmation.inline).await?;
        } else {
            self.receive_payload(&next.manifest, file).await?;
        }
        Ok(next)
    }

    async fn receive_payload(&self, manifest: &Manifest, file: &mut tokio::fs::File) -> Result<()> {
        let checkpoint = manifest.after.is_none();
        // Bound both active downloads and completed parts waiting for their turn.
        let parts = stream::iter(0..manifest.size.div_ceil(PART_SIZE as u64))
            .map(|index| async move {
                let expected = part_size(manifest.size, index);
                let length = expected
                    + if checkpoint {
                        expected.div_ceil(NATIVE_RANGE) * TAG_SIZE
                    } else {
                        0
                    };
                let wire = self
                    .body(
                        &self.part(manifest.sequence, &manifest.digest, index),
                        length,
                    )
                    .await?;
                ensure!(wire.len() == length, "short native archive part");
                Ok((index, expected, wire))
            })
            .buffered(PART_DOWNLOADS);
        tokio::pin!(parts);

        let mut digest = Sha256::new();
        while let Some((index, expected, wire)) = parts.try_next().await? {
            if checkpoint {
                let mut plain = BytesMut::with_capacity(expected);
                for (slot, chunk) in wire.chunks(NATIVE_RANGE + TAG_SIZE).enumerate() {
                    let range = index * (PART_SIZE / NATIVE_RANGE) as u64 + slot as u64;
                    plain.extend_from_slice(self.verify_checkpoint_range(manifest, range, chunk)?);
                }
                digest.update(&plain);
                file.write_all(&plain).await?;
            } else {
                digest.update(&wire);
                file.write_all(&wire).await?;
            }
        }
        ensure!(
            <[u8; 32]>::from(digest.finalize()) == manifest.digest,
            "native archive payload digest mismatch"
        );
        Ok(())
    }

    /// Stage and verify the full requested generation. Only return its directory
    /// once both the encrypted database and the complete native log are durable.
    pub(crate) async fn restore(&self, tip: &NativeTip, parent: &Path) -> Result<TempDir> {
        self.db.verify_archive_storage(self.owner).await?;
        ensure!(
            self.read(tip.manifest.sequence).await? == *tip,
            "native archive tip differs"
        );
        let mut current = if tip.manifest.checkpoint == tip.manifest.sequence {
            tip.clone()
        } else {
            self.read(tip.manifest.checkpoint).await?
        };
        ensure!(
            current.manifest.after.is_none(),
            "missing native archive checkpoint"
        );
        let directory = tempfile::tempdir_in(parent)?;
        let mut image = tokio::fs::File::create_new(directory.path().join(DATABASE_FILE)).await?;
        self.receive_payload(&current.manifest, &mut image).await?;
        image.flush().await?;
        image.sync_all().await?;
        drop(image);
        let mut log = tokio::fs::File::create_new(directory.path().join(LOG_FILE)).await?;
        log.write_all(&current.manifest.end.header).await?;
        while current.manifest.sequence < tip.manifest.sequence {
            current = self.receive_successor(&current, &mut log).await?;
        }
        ensure!(current == *tip, "native archive changed during restore");
        log.flush().await?;
        log.sync_all().await?;
        drop(log);
        #[cfg(unix)]
        File::open(directory.path())?.sync_all()?;
        Ok(directory)
    }
}

struct Confirmation {
    tip: NativeTip,
    metadata: Bytes,
    inline: Bytes,
}

async fn bounded_bytes(object: GetResult, key: &Key, size: usize) -> Result<Bytes> {
    let mut chunks = object.into_stream();
    let mut body = BytesMut::with_capacity(size);
    while let Some(chunk) = chunks.try_next().await? {
        ensure!(
            chunk.len() <= size - body.len(),
            "oversized native archive body at {key}"
        );
        body.extend_from_slice(&chunk);
    }
    ensure!(
        body.len() == size,
        "truncated native archive object at {key}"
    );
    Ok(body.freeze())
}

fn part_size(size: u64, index: u64) -> usize {
    (size - index * PART_SIZE as u64).min(PART_SIZE as u64) as usize
}

#[cfg(test)]
mod tests;
