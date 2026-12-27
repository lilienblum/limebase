//! A checkpoint retains its exact page numbers, roots, freelist and file size.
//! Each part holds an authenticated table of cumulative offsets followed by
//! independently sealed blocks. The table lets cold readers fetch one block.
//! Temporary files contain ciphertext only.
use super::{
    Manifest, NATIVE_RANGE, NativeArchive, PART_SIZE, Payload, TAG_SIZE, part_size, signature_mac,
};
use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use hmac::{Hmac, Mac};
use lz4_flex::block;
use object_store::ObjectStoreExt;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    fs::File,
    io::{Read, Seek},
    ops::Range,
};
use turso::core::{CipherMode, EncryptionContext, EncryptionKey};
use uuid::Uuid;

mod layout;

const SLOTS: usize = PART_SIZE / NATIVE_RANGE;
const NONCE: usize = 12;
const OVERHEAD: usize = NONCE + 16;
const MAX_FRAME: usize = OVERHEAD + block::get_maximum_output_size(NATIVE_RANGE);
pub(super) const MAX_PART: usize = TAG_SIZE + SLOTS * (4 + MAX_FRAME);
pub(crate) const MIN_IMAGE: u64 = 256 * 1024;

pub(super) enum Source {
    Embedded(Vec<u32>),
    Voter,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Codec {
    #[default]
    Lz4,
    Zstd,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Format {
    id: Uuid,
    page_size: u32,
    #[serde(default)]
    codec: Codec,
}

impl Format {
    // A fresh identity reserves independent object names for each attempt.
    // The ciphertext digest is only known after the final part is uploaded.
    pub(super) fn part_id(self) -> [u8; 32] {
        Sha256::new_with_prefix(b"native-packed-parts-v1")
            .chain_update(self.id.as_bytes())
            .finalize()
            .into()
    }

    pub(super) fn validate(self, voter: bool) -> Result<()> {
        ensure!(
            self.id.get_version_num() == 4
                && (self.codec == Codec::Zstd) == voter
                && (512..=65536).contains(&self.page_size)
                && self.page_size.is_power_of_two(),
            "invalid packed checkpoint format"
        );
        Ok(())
    }

    pub(super) fn page_size(self) -> usize {
        self.page_size as usize
    }

    fn pages(self, archive: &NativeArchive) -> Result<EncryptionContext> {
        Ok(EncryptionContext::new(
            CipherMode::Aes256Gcm,
            &EncryptionKey::new_256(archive.db.key),
            self.page_size(),
        )?)
    }

    fn mac(self, archive: &NativeArchive, domain: &[u8]) -> Hmac<Sha256> {
        let mut mac = signature_mac(&archive.db, domain, archive.owner.as_bytes());
        mac.update(self.id.as_bytes());
        mac.update(&self.page_size.to_le_bytes());
        mac
    }

    fn frames(self, archive: &NativeArchive) -> Result<EncryptionContext> {
        let key = self
            .mac(archive, b"native-packed-encryption-v1")
            .finalize()
            .into_bytes();
        Ok(EncryptionContext::new(
            CipherMode::Aes256Gcm,
            &EncryptionKey::new_256(key.into()),
            self.page_size(),
        )?)
    }

    fn directory_mac(self, archive: &NativeArchive, index: u64, offsets: &[u8]) -> Hmac<Sha256> {
        let mut mac = self.mac(archive, b"native-packed-directory-v1");
        mac.update(&index.to_le_bytes());
        mac.update(offsets);
        mac
    }

    fn directory(
        self,
        archive: &NativeArchive,
        index: u64,
        expected: usize,
        header: &[u8],
    ) -> Result<Vec<Range<usize>>> {
        let count = expected.div_ceil(NATIVE_RANGE);
        ensure!(
            header.len() == count * 4 + TAG_SIZE,
            "short packed directory"
        );
        let (offsets, tag) = header.split_at(count * 4);
        self.directory_mac(archive, index, offsets)
            .verify_slice(tag)?;
        let mut start = 0;
        let mut ranges = Vec::with_capacity(count);
        for &item in offsets.as_chunks::<4>().0 {
            let end = u32::from_le_bytes(item) as usize;
            ensure!(
                end > start + OVERHEAD && end <= start + MAX_FRAME,
                "invalid packed range length"
            );
            ranges.push(header.len() + start..header.len() + end);
            start = end;
        }
        Ok(ranges)
    }
}

pub(super) struct Uploaded {
    pub size: u64,
    pub digest: [u8; 32],
    pub image: [u8; 32],
    pub format: Format,
}

struct Encoder {
    input: File,
    size: u64,
    layout: Option<layout::Layout>,
    pages: EncryptionContext,
    frames: EncryptionContext,
    format: Format,
    image: Hmac<Sha256>,
    digest: Sha256,
}

impl Encoder {
    fn open(archive: &NativeArchive, mut input: File, source: Source) -> Result<Option<Self>> {
        let size = input.metadata()?.len();
        if matches!(source, Source::Embedded(_)) && size < MIN_IMAGE {
            return Ok(None);
        }
        let mut header = [0; 100];
        input.read_exact(&mut header)?;
        let page_size = crate::page_header::page_size(&header)?;
        ensure!(
            size.is_multiple_of(page_size as u64),
            "partial checkpoint page"
        );
        let format = Format {
            id: Uuid::new_v4(),
            page_size: page_size as u32,
            codec: match source {
                Source::Embedded(_) => Codec::Lz4,
                Source::Voter => Codec::Zstd,
            },
        };
        let pages = format.pages(archive)?;
        let layout = match source {
            // Every decrypted byte, even unused space, can be part of the
            // dictionary used by the next SQL interval. Never scrub it here.
            Source::Voter => None,
            Source::Embedded(roots) => {
                let Some(layout) = layout::Layout::inspect(&mut input, &pages, page_size, &roots)?
                else {
                    return Ok(None);
                };
                Some(layout)
            }
        };
        input.rewind()?;
        Ok(Some(Self {
            input,
            size,
            layout,
            pages,
            frames: format.frames(archive)?,
            format,
            image: format.mac(archive, b"native-packed-image-v1"),
            digest: Sha256::new(),
        }))
    }

    fn part(&mut self, archive: &NativeArchive, index: u64) -> Result<Bytes> {
        let page_size = self.format.page_size();
        let mut page = usize::try_from(index)? * (PART_SIZE / page_size) + 1;
        let expected = part_size(self.size, index);
        let count = expected.div_ceil(NATIVE_RANGE);
        let header = count * 4 + TAG_SIZE;
        let mut wire = Vec::with_capacity(header + expected);
        wire.resize(header, 0);
        let mut buf = vec![0; NATIVE_RANGE];
        let mut zstd = match self.format.codec {
            Codec::Zstd => Some(zstd::bulk::Compressor::new(1)?),
            Codec::Lz4 => None,
        };
        for slot in 0..count {
            let data = &mut buf[..(expected - slot * NATIVE_RANGE).min(NATIVE_RANGE)];
            self.input.read_exact(data)?;
            for chunk in data.chunks_exact_mut(page_size) {
                let mut plain = self.pages.decrypt_page(chunk, page)?;
                if let Some(layout) = &self.layout {
                    layout.clean(page, &mut plain)?;
                }
                chunk.copy_from_slice(&plain);
                page += 1;
            }
            self.image.update(data);
            let range = index * SLOTS as u64 + slot as u64;
            let compressed = match &mut zstd {
                Some(encoder) => encoder.compress(data)?,
                None => block::compress(data),
            };
            // A full-length Zstd slot denotes an uncompressed, still sealed
            // block. The authenticated directory fixes its exact length.
            let payload = if zstd.is_some() && compressed.len() >= data.len() {
                &data[..]
            } else {
                &compressed
            };
            let (body, nonce) = self.frames.encrypt_chunk(payload, &range.to_le_bytes())?;
            wire.extend_from_slice(&nonce);
            wire.extend_from_slice(&body);
            let end = u32::try_from(wire.len() - header)?;
            wire[slot * 4..][..4].copy_from_slice(&end.to_le_bytes());
        }
        let (offsets, rest) = wire.split_at_mut(count * 4);
        rest[..TAG_SIZE].copy_from_slice(
            &self
                .format
                .directory_mac(archive, index, offsets)
                .finalize()
                .into_bytes(),
        );
        // Hash the object boundaries as well as the exact ciphertext.
        self.digest.update(u32::try_from(wire.len())?.to_le_bytes());
        self.digest.update(&wire);
        Ok(wire.into())
    }
}

// Limit work to a single part per blocking job. No extra database-sized
// scratch file or blocking worker is held while waiting on the object store.
pub(super) async fn upload(
    archive: &NativeArchive,
    sequence: u64,
    payload: &Payload,
    source: Source,
) -> Result<Option<Uploaded>> {
    let Payload::Staged(stage) = payload else {
        return Ok(None);
    };
    let binding = archive.clone();
    let stage = stage.clone();
    let Some(mut encoder) =
        tokio::task::spawn_blocking(move || Encoder::open(&binding, stage.open()?, source))
            .await??
    else {
        return Ok(None);
    };
    let id = encoder.format.part_id();
    for index in 0..encoder.size.div_ceil(PART_SIZE as u64) {
        let binding = archive.clone();
        let (next, wire) = tokio::task::spawn_blocking(move || -> Result<_> {
            let wire = encoder.part(&binding, index)?;
            Ok((encoder, wire))
        })
        .await??;
        encoder = next;
        archive
            .create(&archive.part(sequence, &id, index), wire)
            .await?;
    }
    Ok(Some(Uploaded {
        size: encoder.size,
        digest: encoder.digest.finalize().into(),
        image: encoder.image.finalize().into_bytes().into(),
        format: encoder.format,
    }))
}

// Re-encrypt pages with fresh engine nonces on restore. The image MAC checks
// the normalized decrypted pages, including on a later local replica restore.
pub(super) struct Decoder {
    format: Format,
    pages: EncryptionContext,
    frames: EncryptionContext,
    image: Hmac<Sha256>,
}

impl Decoder {
    pub(super) fn new(archive: &NativeArchive, format: Format) -> Result<Self> {
        Ok(Self {
            format,
            pages: format.pages(archive)?,
            frames: format.frames(archive)?,
            image: format.mac(archive, b"native-packed-image-v1"),
        })
    }

    fn decode(
        &mut self,
        range: u64,
        expected: usize,
        wire: &[u8],
        output: &mut Vec<u8>,
    ) -> Result<()> {
        ensure!(
            wire.len() > OVERHEAD && wire.len() <= MAX_FRAME,
            "short packed block"
        );
        let (nonce, body) = wire.split_at(NONCE);
        let compressed = self
            .frames
            .decrypt_chunk(body, nonce, &range.to_le_bytes())?;
        let data = match self.format.codec {
            Codec::Lz4 => block::decompress(&compressed, expected)?,
            Codec::Zstd if compressed.len() == expected => compressed,
            Codec::Zstd => {
                ensure!(compressed.len() < expected, "oversized packed block");
                zstd::bulk::decompress(&compressed, expected)?
            }
        };
        ensure!(data.len() == expected, "packed block size mismatch");
        self.image.update(&data);
        let size = self.format.page_size();
        let first = usize::try_from(range)? * (NATIVE_RANGE / size) + 1;
        for (offset, page) in data.chunks_exact(size).enumerate() {
            output.extend_from_slice(&self.pages.encrypt_page(page, first + offset)?);
        }
        Ok(())
    }

    pub(super) fn part(
        &mut self,
        archive: &NativeArchive,
        index: u64,
        expected: usize,
        wire: &[u8],
    ) -> Result<Vec<u8>> {
        let header = expected.div_ceil(NATIVE_RANGE) * 4 + TAG_SIZE;
        let ranges = self.format.directory(
            archive,
            index,
            expected,
            wire.get(..header).context("missing packed directory")?,
        )?;
        ensure!(
            ranges.last().is_some_and(|r| r.end == wire.len()),
            "packed part size mismatch"
        );
        let mut output = Vec::with_capacity(expected);
        for (slot, span) in ranges.into_iter().enumerate() {
            let range = index * SLOTS as u64 + slot as u64;
            self.decode(
                range,
                (expected - slot * NATIVE_RANGE).min(NATIVE_RANGE),
                &wire[span],
                &mut output,
            )?;
        }
        Ok(output)
    }

    pub(super) fn finish(self, expected: &[u8; 32]) -> Result<()> {
        self.image
            .verify_slice(expected)
            .context("packed checkpoint image mismatch")
    }

    pub(super) fn verify_file(mut self, file: &mut File, expected: &[u8; 32]) -> Result<()> {
        let size = self.format.page_size();
        let len = file.metadata()?.len();
        ensure!(len.is_multiple_of(size as u64), "partial replica page");
        let mut input = std::io::BufReader::with_capacity(NATIVE_RANGE, file);
        let mut buf = vec![0; size];
        for id in 1..=usize::try_from(len / size as u64)? {
            input.read_exact(&mut buf)?;
            self.image.update(&self.pages.decrypt_page(&buf, id)?);
        }
        self.finish(expected)
    }
}

pub(super) async fn range(
    archive: &NativeArchive,
    manifest: &Manifest,
    format: Format,
    range: u64,
) -> Result<Bytes> {
    let index = range / SLOTS as u64;
    let slot = (range % SLOTS as u64) as usize;
    let key = archive.part(manifest.sequence, &manifest.part_id(), index);
    let expected = part_size(manifest.size, index);
    let len = expected.div_ceil(NATIVE_RANGE) * 4 + TAG_SIZE;
    let cache_key = Sha256::new_with_prefix(b"limebase/native-packed-directory-v1\0")
        .chain_update(manifest.digest)
        .chain_update(index.to_le_bytes())
        .finalize()
        .into();
    let cached = archive.db.index_blocks.lock().unwrap().get(&cache_key);
    let header = match cached {
        Some(header) => header,
        None => archive.db.store.get_range(&key, 0..len as u64).await?,
    };
    let spans = format.directory(archive, index, expected, &header)?;
    super::cold::remember(archive, cache_key, header);
    let span = &spans[slot];
    let wire = archive
        .db
        .store
        .get_range(&key, span.start as u64..span.end as u64)
        .await?;
    ensure!(wire.len() == span.len(), "truncated packed range");
    let mut result = Vec::with_capacity(NATIVE_RANGE);
    Decoder::new(archive, format)?.decode(
        range,
        (expected - slot * NATIVE_RANGE).min(NATIVE_RANGE),
        &wire,
        &mut result,
    )?;
    Ok(result.into())
}
