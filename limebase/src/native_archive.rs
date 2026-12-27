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

mod bundle;
#[cfg(feature = "ha")]
pub(crate) use bundle::RecentPoints;
mod capture;
pub(crate) mod incremental;
use incremental::Delta;
#[cfg(feature = "ha")]
mod timeline;
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Point {
    index: u64,
    micros: u64,
    sql: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    delta: Option<Delta>,
}
mod cleanup;
mod cold;
mod embedded;
mod packing;
#[cfg(feature = "http")]
pub(crate) use embedded::install_staged;
pub(crate) use packing::MIN_IMAGE;
pub(crate) use reader::cold_sql;

#[derive(Debug, thiserror::Error)]
#[error("different native receipt history")]
pub(crate) struct NativeHistoryConflict;

// Absence inside the retained prefix is a conflict. Only the engine's
// authenticated, contiguous prefix deletion can justify a fresh bootstrap.
pub(crate) fn receipt_expired(engine: &turso::Database, old: Receipt) -> Result<bool> {
    let connection = turso::local::connect(engine)?;
    Ok(connection
        .oldest_mvcc_commit_receipt()?
        .is_some_and(|(first, _)| old.revision < first))
}
mod ranges;
mod receipts;
pub use receipts::ReceiptPruneReport;
mod retention;
pub use retention::RetentionReport;
mod reader;
pub use reader::{ArchiveReplica, ArchiveRows, ArchiveSnapshot};
pub(crate) mod replica;
#[cfg(test)]
use capture::capture_checkpoint;
pub(crate) use capture::{Capture, TailCapture, capture_tail, start_checkpoint};

pub(crate) const PART_SIZE: usize = 4 * 1024 * 1024;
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
const MANIFEST_DOMAIN: &[u8] = b"limebase/archive/v1/manifest";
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    point: Option<Point>,
    owner: Uuid,
    sequence: u64,
    parent: Option<[u8; TAG_SIZE]>,
    checkpoint: u64,
    // Raw checkpoints bind the original encrypted bytes. Packed ones bind
    // the normalized pages so a restored replica can verify its local copy.
    checkpoint_digest: [u8; 32],
    packed_v1: Option<packing::Format>,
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
    pub(crate) fn is_checkpoint(&self) -> bool {
        self.manifest.sequence == self.manifest.checkpoint
    }

    pub(crate) fn has_fallback(&self) -> bool {
        self.manifest.checkpoint > 1
    }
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
        verify_boundary(connection, self.receipt(), self.cursor()?)
    }
}

pub(crate) fn verify_boundary(
    connection: &turso::Connection,
    receipt: Option<Receipt>,
    cursor: MvccLogCursor,
) -> Result<()> {
    let recovered = connection
        .latest_mvcc_commit_receipt()?
        .map(|(revision, id)| Receipt {
            revision,
            id: Uuid::from_bytes(id),
        });
    ensure!(
        recovered == receipt,
        "recovered a different native commit receipt"
    );
    ensure!(
        matches!(connection.read_mvcc_replication_log(&cursor, 0)?,
                turso::core::mvcc::replication::MvccLogRead::Batch { end, bytes } if end == cursor && bytes.is_empty()),
        "recovered a different native log boundary"
    );
    Ok(())
}

impl Manifest {
    fn delta(&self) -> Option<Delta> {
        self.point.as_ref().and_then(|p| p.delta)
    }
    fn image_id(&self) -> u64 {
        if self.delta().is_some() {
            self.sequence
        } else {
            self.checkpoint
        }
    }
    fn image_size(&self) -> u64 {
        self.delta().map_or(self.size, |d| d.len)
    }
    fn packed_checkpoint(&self) -> Option<packing::Format> {
        self.packed_v1.filter(|_| self.after.is_none())
    }

    fn part_id(&self) -> [u8; 32] {
        self.packed_checkpoint()
            .map_or(self.digest, packing::Format::part_id)
    }

    fn inline_len(&self) -> usize {
        // A small suffix lives and expires with its signed confirmation.
        if (self.after.is_some() || self.delta().is_some()) && self.size <= INLINE_LOG as u64 {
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
        if let Some(p) = &self.point {
            ensure!(
                p.index > 0
                    && p.micros > 0
                    && self.after.is_none()
                    && (p.delta.is_none() || self.packed_v1.is_none())
                    && (p.sql || p.delta.is_none()),
                "invalid voter archive point"
            );
        }
        if let Some(format) = self.packed_v1 {
            format.validate(self.point.is_some())?;
            ensure!(
                self.after.is_some() || self.size.is_multiple_of(format.page_size() as u64),
                "invalid packed checkpoint"
            );
        }
        if let Some(d) = self.delta() {
            ensure!(
                self.after.is_none()
                    && self.checkpoint < sequence
                    && self.image_id() == sequence
                    && self.end.offset == LOG_HDR_SIZE as u64
                    && d.len > 0
                    && self.checkpoint_digest == d.image,
                "invalid incremental boundary"
            );
        } else if let Some(after) = &self.after {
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
                    && (self.packed_v1.is_some() || self.checkpoint_digest == self.digest)
                    && self.end.offset == LOG_HDR_SIZE as u64,
                "invalid native checkpoint boundary"
            );
        }
        Ok(())
    }

    fn follows(&self, previous: &NativeTip) -> Result<()> {
        let old = &previous.manifest;
        ensure!(
            old.point.is_some() == self.point.is_some(),
            "cannot mix voter and embedded histories"
        );
        if let Some(p) = &self.point {
            ensure!(
                old.point
                    .as_ref()
                    .is_some_and(|q| q.sql == p.sql && q.index < p.index && q.micros < p.micros),
                "archive timeline regressed"
            );
        }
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
        if self.delta().is_some() {
            ensure!(
                self.checkpoint == old.checkpoint,
                "incremental image has a different parent"
            );
        }
        if let Some(after) = &self.after {
            ensure!(
                after == &old.end
                    && self.image_id() == old.image_id()
                    && self.checkpoint == old.checkpoint
                    && self.checkpoint_digest == old.checkpoint_digest
                    && self.packed_v1 == old.packed_v1,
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
            root: archive_path(db).join("v1"),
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

    async fn loose_confirmation(
        &self,
        sequence: u64,
        header: Option<usize>,
    ) -> Result<Confirmation> {
        let key = self.marker(sequence);
        // Polling only needs the bounded signed header. Recovery fetches the complete
        // confirmation once, including a small transaction suffix if present.
        let opts = GetOptions {
            range: header.map(|n| GetRange::Bounded(0..n as u64)),
            ..Default::default()
        };
        let object = self.db.store.get_opts(&key, opts).await?;
        let total = usize::try_from(object.meta.size)?;
        ensure!(total <= MAX_CONFIRMATION, "oversized native confirmation");
        let length = total.min(header.unwrap_or(total));
        ensure!(
            object.range == (0..length as u64),
            "invalid native confirmation range"
        );
        let bytes = bounded_bytes(object, &key, length).await?;
        self.parse_confirmation(sequence, bytes, total, header.is_none())
    }

    fn parse_confirmation(
        &self,
        sequence: u64,
        bytes: Bytes,
        total: usize,
        include_log: bool,
    ) -> Result<Confirmation> {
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
        self.decode_position(sequence, bytes)
    }

    fn decode_position(&self, sequence: u64, bytes: &[u8]) -> Result<NativeTip> {
        ensure!(
            (TAG_SIZE + 1..=MAX_MANIFEST).contains(&bytes.len()),
            "invalid native confirmation length"
        );
        let (tag, body) = bytes.split_at(TAG_SIZE);
        let manifest = incremental::deserialize(body)?;
        let domain = MANIFEST_DOMAIN;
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
            self.note_sql(&tip);
            known.fetch_max(last, std::sync::atomic::Ordering::Relaxed);
            self.db.publications.native_archive_checkpoint.fetch_max(
                tip.manifest.checkpoint,
                std::sync::atomic::Ordering::Relaxed,
            );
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
        self.publish_point(previous, capture, None)
            .await
            .map(|(tip, _)| tip)
    }

    async fn publish_point(
        &self,
        previous: Option<&NativeTip>,
        capture: Capture,
        point: Option<Point>,
    ) -> Result<(NativeTip, Bytes)> {
        if let Some(old) = previous {
            // A warm publisher already knows the exact length of the signed
            // interval header. Do not download the inline patch again. Read
            // both independent proofs before writing any part of the successor.
            let len = if old.manifest.delta().is_some() {
                CONFIRMATION_HEADER + TAG_SIZE + incremental::serialize(&old.manifest)?.len()
            } else {
                MAX_HEADER
            };
            let (owner, predecessor) = tokio::join!(
                self.db.verify_archive_storage(self.owner),
                self.read_confirmation(old.manifest.sequence, Some(len))
            );
            owner?;
            ensure!(
                predecessor?.tip == *old,
                "different native archive predecessor"
            );
        } else {
            self.db.verify_archive_storage(self.owner).await?;
        }
        let (tip, signed, source) = self.prepare_capture(previous, capture, point).await?;
        let manifest = &tip.manifest;
        let sequence = manifest.sequence;
        let mut wire =
            Vec::with_capacity(CONFIRMATION_HEADER + signed.len() + manifest.inline_len());
        wire.extend_from_slice(&(signed.len() as u16).to_le_bytes());
        wire.extend_from_slice(&signed);
        // Packed checkpoints were streamed during preparation. The marker is
        // still the only publication point for every encoding.
        if manifest.packed_checkpoint().is_none() {
            let mut file = source.into_reader()?;
            if manifest.inline_len() != 0 {
                let start = wire.len();
                wire.resize(start + manifest.inline_len(), 0);
                file.read_exact(&mut wire[start..]).await?;
            } else {
                let size = manifest.size;
                for index in 0..size.div_ceil(PART_SIZE as u64) {
                    let mut bytes = vec![0; part_size(size, index)];
                    file.read_exact(&mut bytes).await?;
                    let bytes = if manifest.after.is_none() {
                        self.seal_checkpoint_part(manifest, index, &bytes)
                    } else {
                        bytes.into()
                    };
                    self.create(&self.part(sequence, &manifest.part_id(), index), bytes)
                        .await?;
                }
            }
        }
        let wire = Bytes::from(wire);
        self.create(&self.marker(sequence), wire.clone()).await?;
        // A stalled publisher may awaken after its slot was reclaimed.
        // Only voter SQL deltas use the batch quorum fence in export_window
        // instead of a separate retention listing per interval.
        if manifest.delta().is_none() {
            ensure!(
                !self.expired(sequence).await?,
                "publication already retired"
            );
        }
        self.note_sql(&tip);
        self.db
            .publications
            .native_archive_sequence
            .fetch_max(sequence, std::sync::atomic::Ordering::Relaxed);
        self.db
            .publications
            .native_archive_checkpoint
            .fetch_max(manifest.checkpoint, std::sync::atomic::Ordering::Relaxed);
        Ok((tip, wire))
    }

    async fn prepare_capture(
        &self,
        previous: Option<&NativeTip>,
        capture: Capture,

        point: Option<Point>,
    ) -> Result<(NativeTip, Bytes, Payload)> {
        let sequence = if let Some(old) = previous {
            old.manifest
                .sequence
                .checked_add(1)
                .context("native archive sequence exhausted")?
        } else {
            1
        };
        let packed = match &point {
            Some(p) if p.delta.is_none() => {
                packing::upload(self, sequence, &capture.payload, packing::Source::Voter).await?
            }
            None if capture.after.is_none() && !capture.roots.is_empty() => {
                packing::upload(
                    self,
                    sequence,
                    &capture.payload,
                    packing::Source::Embedded(capture.roots),
                )
                .await?
            }
            _ => None,
        };
        let (size, digest) = match &packed {
            Some(p) => (p.size, p.digest),
            None => capture.payload.digest().await?,
        };

        let (checkpoint, checkpoint_digest, packed_v1) =
            if let Some(d) = point.as_ref().and_then(|p| p.delta) {
                let old = &previous
                    .context("incremental image needs a full base")?
                    .manifest;

                (old.checkpoint, d.image, None)
            } else if capture.after.is_some() {
                let base = &previous
                    .context("native log requires a checkpoint")?
                    .manifest;

                (base.checkpoint, base.checkpoint_digest, base.packed_v1)
            } else if let Some(p) = packed {
                (sequence, p.image, Some(p.format))
            } else {
                (sequence, digest, None)
            };
        let manifest = Manifest {
            point,
            owner: self.owner,

            sequence,
            parent: previous.map(|tip| tip.tag),
            checkpoint,
            checkpoint_digest,
            packed_v1,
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
        let body = incremental::serialize(&manifest)?;
        let domain = MANIFEST_DOMAIN;
        let tag = signature(&self.db, domain, &body);
        ensure!(
            TAG_SIZE + body.len() <= MAX_MANIFEST,
            "oversized native manifest"
        );
        let mut signed = BytesMut::with_capacity(TAG_SIZE + body.len());
        signed.extend_from_slice(&tag);
        signed.extend_from_slice(&body);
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

    // A restored packed checkpoint has fresh page nonces. Compare its
    // authenticated page contents, just as when resuming a local projection.
    fn verify_local_image(&self, tip: &NativeTip, image: &mut File) -> Result<()> {
        let expected = tip.manifest.checkpoint_digest;
        if tip.manifest.delta().is_some() {
            return incremental::verify_file(image, &self.db.key, expected);
        }
        if let Some(format) = tip.manifest.packed_v1 {
            return packing::Decoder::new(self, format)?.verify_file(image, &expected);
        }
        let mut digest = digest_io::IoWrapper(Sha256::new());
        std::io::copy(image, &mut digest)?;
        ensure!(
            <[u8; 32]>::from(digest.0.finalize()) == expected,
            "replica checkpoint digest differs from its signed manifest"
        );
        Ok(())
    }

    async fn receive_payload(&self, manifest: &Manifest, file: &mut tokio::fs::File) -> Result<()> {
        let checkpoint = manifest.after.is_none();
        let packed = manifest.packed_checkpoint();
        let mut decoder = packed
            .map(|format| packing::Decoder::new(self, format))
            .transpose()?;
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
                        &self.part(manifest.sequence, &manifest.part_id(), index),
                        if packed.is_some() {
                            packing::MAX_PART
                        } else {
                            length
                        },
                    )
                    .await?;
                ensure!(
                    packed.is_some() || wire.len() == length,
                    "short native archive part"
                );
                Ok((index, expected, wire))
            })
            .buffered(PART_DOWNLOADS);
        tokio::pin!(parts);

        let mut digest = Sha256::new();
        while let Some((index, expected, wire)) = parts.try_next().await? {
            if let Some(mut worker) = decoder.take() {
                digest.update((wire.len() as u32).to_le_bytes());
                digest.update(&wire);
                let archive = self.clone();
                let (next, bytes) = tokio::task::spawn_blocking(move || -> Result<_> {
                    let bytes = worker.part(&archive, index, expected, &wire)?;
                    Ok((worker, bytes))
                })
                .await??;
                decoder = Some(next);
                file.write_all(&bytes).await?;
            } else if checkpoint {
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
        if let Some(worker) = decoder {
            worker.finish(&manifest.checkpoint_digest)?;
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
        let pin = self.pin(tip).await?;
        // A CLI failure can shut down Tokio immediately. Await cleanup on
        // both paths, leaving Drop only for cancellation or a failed DELETE.
        let result = self.restore_pinned(tip, parent).await;
        pin.release().await;
        result
    }

    async fn restore_pinned(&self, tip: &NativeTip, parent: &Path) -> Result<TempDir> {
        let mut current = if tip.manifest.checkpoint == tip.manifest.sequence {
            tip.clone()
        } else {
            self.read(tip.manifest.checkpoint).await?
        };
        ensure!(
            current.is_checkpoint()
                && current.manifest.after.is_none()
                && current.manifest.checkpoint == tip.manifest.checkpoint,
            "missing native archive checkpoint"
        );
        let directory = tempfile::tempdir_in(parent)?;
        let mut image = tokio::fs::File::create_new(directory.path().join(DATABASE_FILE)).await?;
        self.receive_payload(&current.manifest, &mut image).await?;
        image.flush().await?;
        image.sync_all().await?;
        drop(image);
        let mut log = tokio::fs::File::create_new(directory.path().join(LOG_FILE)).await?;
        if tip.manifest.delta().is_some() {
            current = self
                .replay_intervals(current, tip, directory.path())
                .await?;
            // Every interval ends at an empty log. Only the final header is installed.
            log.write_all(&current.manifest.end.header).await?;
        } else {
            log.write_all(&current.manifest.end.header).await?;
            while current.manifest.sequence < tip.manifest.sequence {
                current = self.receive_successor(&current, &mut log).await?;
            }
        }
        ensure!(current == *tip, "native archive changed during restore");
        if current.manifest.image_id() != current.manifest.checkpoint {
            self.verify_image(directory.path(), current.manifest.checkpoint_digest)
                .await?;
        }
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
