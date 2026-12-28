//! Authenticated SQL interval objects. Compress only the final contents of
//! changed pages against the corresponding pages of the preceding point.
//! All processing of plaintext is in memory. Scratch files stay encrypted.
use super::*;
use aes_gcm::{AeadInOut, Aes256Gcm, KeyInit as _};
use hmac::Hmac;
use prost::encoding::{decode_varint, encode_varint};
use std::io::{BufReader, Read, Seek, SeekFrom, Write};
use turso::core::{CipherMode, EncryptionContext, EncryptionKey};

pub(crate) const PAGE: usize = 4096;
pub(crate) const GROUP: usize = 32;
const MAGIC: &[u8; 8] = b"LBPOINT4";
const UNFILTERED: &[u8; 8] = b"LBPOINT3";
const FRAME_MAX: usize = GROUP * (PAGE + 4) + 2048;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Delta {
    pub image: [u8; 32],
    pub len: u64,
}

// Preserve the end of the original dictionary across adjacent frames.
// When a B-tree split shifts records into the next group this avoids
// treating the first several pages in every group as new random data.
fn keep_overlap(dict: &mut Vec<u8>) {
    let drop_len = dict.len().saturating_sub(2 * PAGE);
    dict.drain(..drop_len);
}

// Turso writes each receipt ID as 32 upper-case hex digits. Swap that
// alphabet with 16 raw bytes followed by 16 zeroes before compression.
// These sets are disjoint. Swapping BOTH ways and always skipping the
// full slot makes the operation its own inverse even for user blobs and
// nested lookalikes. Neither the page size nor the database format changes.
fn filter_receipts(mut page: &mut [u8]) {
    const KEY: &[u8] = b"commit_receipt:";
    while let Some(i) = page.iter().position(|&b| b == b':') {
        let (prefix, rest) = page.split_at_mut(i + 1);
        page = rest;
        if !prefix.ends_with(KEY) {
            continue;
        }
        let Some((id, rest)) = page.split_at_mut_checked(32) else {
            break;
        };
        page = rest;
        let mut tmp = [0u8; 16];
        if id[16..] == [0; 16] {
            tmp.copy_from_slice(&id[..16]);
            hex::encode_to_slice(tmp, &mut *id).expect("fixed receipt size");
            id.make_ascii_uppercase();
        } else if id.iter().all(|b| matches!(b,b'0'..=b'9'|b'A'..=b'F')) {
            hex::decode_to_slice(&*id, &mut tmp).expect("checked receipt digits");
            id[..16].copy_from_slice(&tmp);
            id[16..].fill(0);
        }
    }
}

// Most small objects are a single signed confirmation. Avoid representing
// every hash and every byte of the cursor as an array of decimal numbers.
// Full images and non-voter manifests keep their existing encoding.
const POINT: &[u8; 4] = b"LBP3";
// In LBP3 the parent tag and payload digest follow the seven varints
// and the two UUIDs. Never rewrite JSON or an unknown interval version.
pub(super) fn parent_and_digest(body: &mut [u8]) -> Result<Option<&mut [u8]>> {
    let Some(mut rest) = body.strip_prefix(POINT) else {
        return Ok(None);
    };
    for _ in 0..7 {
        decode_varint(&mut rest)?;
    }
    let start = body.len() - rest.len() + 32;
    Ok(Some(
        body.get_mut(start..start + 64)
            .context("truncated interval hashes")?,
    ))
}

pub(super) fn serialize(m: &Manifest) -> Result<Vec<u8>> {
    let (Some(p), Some(d), Some(receipt)) = (&m.point, m.delta(), m.receipt) else {
        return Ok(serde_json::to_vec(m)?);
    };
    let mut b = Vec::with_capacity(300);
    b.extend(POINT);
    for n in [
        m.sequence,
        m.checkpoint,
        p.index,
        p.micros,
        m.size,
        d.len,
        receipt.revision,
    ] {
        encode_varint(n, &mut b);
    }
    b.extend(m.owner.as_bytes());
    b.extend(receipt.id.as_bytes());
    b.extend(m.parent.context("missing interval parent")?);
    b.extend(m.digest);
    // The signed parent tag already commits to the previous image digest.
    b.extend(d.image);
    let end = MvccLogCursor {
        header: m.end.header.as_slice().try_into()?,
        offset: m.end.offset,
        crc32c: m.end.crc32c,
        checkpoint_txid: m.end.checkpoint_txid,
    };
    // The cursor has a long reserved region. Keep the engine encoding opaque.
    b.extend(lz4_flex::block::compress(&end.to_bytes()));
    Ok(b)
}

pub(super) fn deserialize(body: &[u8]) -> Result<Manifest> {
    let Some(mut input) = body.strip_prefix(POINT) else {
        return Ok(serde_json::from_slice(body)?);
    };
    fn take<const N: usize>(input: &mut &[u8]) -> Result<[u8; N]> {
        let mut bytes = [0; N];
        Read::read_exact(input, &mut bytes)?;
        Ok(bytes)
    }
    let mut number = || decode_varint(&mut input);
    let sequence = number()?;
    let checkpoint = number()?;
    let index = number()?;
    let micros = number()?;
    let size = number()?;
    let len = number()?;
    let revision = number()?;
    let owner = Uuid::from_bytes(take(&mut input)?);
    let id = Uuid::from_bytes(take(&mut input)?);
    let parent = Some(take(&mut input)?);
    let digest = take(&mut input)?;
    let delta = Delta {
        image: take(&mut input)?,
        len,
    };
    let cursor = lz4_flex::block::decompress(input, 24 + LOG_HDR_SIZE)?;
    let end = MvccLogCursor::from_bytes(&cursor)?.into();
    Ok(Manifest {
        owner,
        sequence,
        checkpoint,
        parent,
        digest,
        size,
        end,
        point: Some(Point {
            sql: true,
            index,
            micros,
            delta: Some(delta),
        }),
        checkpoint_digest: delta.image,
        receipt: Some(Receipt { revision, id }),
        after: None,

        packed_v1: None,
    })
}

fn codec(key: &[u8; 32]) -> Result<EncryptionContext> {
    Ok(EncryptionContext::new(
        CipherMode::Aes256Gcm,
        &EncryptionKey::new_256(*key),
        PAGE,
    )?)
}

// Never reuse the native database page key for archive encryption.
fn interval_key(key: &[u8; 32]) -> Aes256Gcm {
    let derived: [u8; 32] = Hmac::<Sha256>::new_from_slice(key)
        .expect("32-byte database key")
        .chain_update(b"limebase/interval/v1/frames")
        .finalize()
        .into_bytes()
        .into();
    Aes256Gcm::new((&derived).into())
}

// Turso generates a fresh nonce when a page is installed. Commit to the
// normalized image so restore can verify it after re-encryption. The small
// group hashes are private, disposable and never used as recovery metadata.
fn root(key: &[u8; 32], len: u64, hashes: &[[u8; 32]]) -> [u8; 32] {
    let mut h = Hmac::<Sha256>::new_from_slice(key).expect("32-byte database key");
    h.update(b"limebase/interval/v1/image");
    h.update(&len.to_le_bytes());
    for digest in hashes {
        h.update(digest);
    }
    h.finalize().into_bytes().into()
}

fn pages(len: u64) -> Result<usize> {
    ensure!(
        len > 0 && len.is_multiple_of(PAGE as u64) && len / PAGE as u64 <= u32::MAX as u64,
        "invalid point image length"
    );
    Ok(usize::try_from(len / PAGE as u64)?)
}

fn read_page(f: &mut File, i: usize, ctx: &EncryptionContext) -> Result<Vec<u8>> {
    let mut page = [0; PAGE];
    f.seek(SeekFrom::Start(i as u64 * PAGE as u64))?;
    f.read_exact(&mut page)?;
    Ok(ctx.decrypt_page(&page, i + 1)?)
}

pub(super) fn verify_file(file: &mut File, key: &[u8; 32], expected: [u8; 32]) -> Result<()> {
    let len = file.metadata()?.len();
    let count = pages(len)?;
    let ctx = codec(key)?;
    let mut hashes = Vec::new();
    for start in (0..count).step_by(GROUP) {
        let mut h = Sha256::new();
        for i in start..count.min(start + GROUP) {
            h.update(read_page(file, i, &ctx)?);
        }
        hashes.push(h.finalize().into());
    }
    ensure!(
        root(key, len, &hashes) == expected,
        "interval image digest mismatch"
    );
    Ok(())
}

#[cfg(feature = "ha")]
pub(crate) mod encode {
    use super::*;
    use crate::ha::projection::Image;
    use std::io::BufWriter;

    #[derive(Default)]
    struct Frame {
        ids: Vec<u32>,
        dict: Vec<u8>,
        data: Vec<u8>,
    }
    impl Frame {
        fn flush(&mut self, out: &mut impl Write, key: &Aes256Gcm) -> Result<()> {
            if self.ids.is_empty() {
                return Ok(());
            }
            let mut wire = vec![self.ids.len() as u8];
            for &id in &self.ids {
                encode_varint(id.into(), &mut wire);
            }
            let mut compressor = zstd::bulk::Compressor::with_dictionary(3, &self.dict)?;
            wire.extend(compressor.compress(&self.data)?);
            let mut nonce = [0; 12];
            getrandom::fill(&mut nonce)
                .map_err(|_| anyhow::anyhow!("interval random source failed"))?;
            key.encrypt_in_place((&nonce).into(), MAGIC, &mut wire)
                .map_err(|_| anyhow::anyhow!("interval encryption failed"))?;
            ensure!(wire.len() <= FRAME_MAX, "oversized interval frame");
            out.write_all(&(wire.len() as u32).to_le_bytes())?;
            out.write_all(&nonce)?;
            out.write_all(&wire)?;
            self.ids.clear();
            keep_overlap(&mut self.dict);
            self.data.clear();
            Ok(())
        }
    }

    // After a restart the journal generally still holds the previous
    // committed prefix. Rebuild it locally only if its signed digest matches.
    pub(crate) fn matches(
        image: &mut Image,
        archive: &NativeArchive,
        tip: &NativeTip,
    ) -> Result<bool> {
        if tip.is_checkpoint() {
            let dir = image.full_directory()?;
            let mut file = File::open(dir.path().join(DATABASE_FILE))?;
            // If this projection cannot be verified, reload the archived base.
            return Ok(archive.verify_local_image(tip, &mut file).is_ok());
        }
        let key = &archive.db.key;
        let ctx = codec(key)?;
        let count = pages(image.len)?;
        let mut hashes = Vec::new();
        for start in (0..count).step_by(GROUP) {
            let mut h = Sha256::new();
            for i in start..count.min(start + GROUP) {
                h.update(ctx.decrypt_page(&image.page(i)?, i + 1)?);
            }
            hashes.push(h.finalize().into());
        }
        if root(key, image.len, &hashes) != tip.image_digest() {
            return Ok(false);
        }
        image.hashes = hashes;
        Ok(true)
    }

    pub(crate) fn patch(
        old: &mut Image,
        new: &mut Image,
        key: &[u8; 32],
        output: File,
    ) -> Result<Delta> {
        let mut out = BufWriter::new(output);
        out.write_all(MAGIC)?;
        let ctx = codec(key)?;
        let secret = interval_key(key);
        let prior = pages(old.len)?;
        let count = pages(new.len)?;
        let groups = count.div_ceil(GROUP);
        let dirty = new.dirty_groups(old);
        let mut hashes = std::mem::take(&mut old.hashes);
        let known = hashes.len();
        hashes.resize(groups, [0; 32]);
        let mut frame = Frame::default();
        for (g, digest) in hashes.iter_mut().enumerate() {
            if g < known
                && dirty.as_ref().is_some_and(|set| !set.contains(&g))
                && (g + 1) * GROUP <= prior.min(count)
            {
                continue;
            }
            let mut h = Sha256::new();
            for i in g * GROUP..count.min((g + 1) * GROUP) {
                let mut data = ctx.decrypt_page(&new.page(i)?, i + 1)?;
                h.update(&data);
                if i < prior {
                    let mut before = ctx.decrypt_page(&old.page(i)?, i + 1)?;
                    if before == data {
                        continue;
                    }
                    filter_receipts(&mut before);
                    frame.dict.extend_from_slice(&before);
                }
                frame.ids.push(i as u32);
                filter_receipts(&mut data);
                frame.data.extend_from_slice(&data);
                if frame.ids.len() == GROUP {
                    frame.flush(&mut out, &secret)?;
                }
            }
            *digest = h.finalize().into();
        }
        frame.flush(&mut out, &secret)?;
        out.flush()?;
        let image = root(key, new.len, &hashes);
        new.hashes = hashes;
        Ok(Delta {
            image,
            len: new.len,
        })
    }
}

fn apply(image: &mut File, patch: File, len: u64, key: &[u8; 32]) -> Result<()> {
    let size = patch.metadata()?.len();
    apply_stream(image, BufReader::new(patch), size, len, key)
}

fn apply_stream(
    image: &mut File,
    mut input: impl Read,
    size: u64,
    len: u64,
    key: &[u8; 32],
) -> Result<()> {
    let prior = pages(image.metadata()?.len())?;
    let count = pages(len)?;
    let ctx = codec(key)?;
    let secret = interval_key(key);
    let mut word = [0; 8];
    input.read_exact(&mut word)?;
    let filtered = &word == MAGIC;
    ensure!(filtered || &word == UNFILTERED, "unknown interval format");
    let mut left = size.checked_sub(8).context("short interval payload")?;
    let mut next = 0;
    let mut growth = prior;
    let mut dict = Vec::new();
    while left > 0 {
        let mut header = [0; 16];
        input.read_exact(&mut header)?;
        let n = u32::from_le_bytes(header[..4].try_into()?) as usize;
        ensure!(
            (17..=FRAME_MAX).contains(&n),
            "invalid interval frame length"
        );
        left = left
            .checked_sub(16 + n as u64)
            .context("truncated interval frame")?;
        let nonce: &[u8; 12] = header[4..].try_into()?;
        let mut frame = vec![0; n];
        input.read_exact(&mut frame)?;
        secret
            .decrypt_in_place(nonce.into(), &word, &mut frame)
            .map_err(|_| anyhow::anyhow!("interval authentication failed"))?;
        let k = frame[0] as usize;
        ensure!(
            (1..=GROUP).contains(&k) && frame.len() > 1 + k,
            "invalid interval page count"
        );
        keep_overlap(&mut dict);
        let mut ids = Vec::new();
        let mut payload = &frame[1..];
        for _ in 0..k {
            let i = usize::try_from(decode_varint(&mut payload)?)?;
            ensure!(i >= next && i < count, "invalid interval page order");
            if i < prior {
                let mut before = read_page(image, i, &ctx)?;
                if filtered {
                    filter_receipts(&mut before);
                }
                dict.extend(before);
            } else {
                ensure!(i == growth, "missing new interval page");
                growth += 1;
            }
            ids.push(i);
            next = i + 1;
        }
        let mut decoder = zstd::bulk::Decompressor::with_dictionary(&dict)?;
        let mut data = decoder.decompress(payload, k * PAGE)?;
        ensure!(data.len() == k * PAGE, "incomplete interval pages");
        for (i, plain) in ids.into_iter().zip(data.as_chunks_mut::<PAGE>().0) {
            if filtered {
                filter_receipts(plain);
            }
            image.seek(SeekFrom::Start(i as u64 * PAGE as u64))?;
            image.write_all(&ctx.encrypt_page(plain, i + 1)?)?;
        }
    }
    ensure!(growth >= count, "short interval image");
    image.set_len(len)?;
    Ok(())
}

pub(super) fn check_inline(manifest: &Manifest, inline: &Bytes) -> Result<()> {
    ensure!(
        inline.len() == manifest.inline_len()
            && <[u8; 32]>::from(Sha256::digest(inline)) == manifest.digest,
        "interval payload digest mismatch"
    );
    Ok(())
}

impl NativeArchive {
    pub(super) async fn apply_patch(
        &self,
        manifest: &Manifest,
        directory: &Path,
        inline: Bytes,
    ) -> Result<()> {
        let delta = manifest.delta().context("missing interval metadata")?;
        let path = directory.join(DATABASE_FILE);
        let key = self.db.key;
        if manifest.inline_len() > 0 {
            check_inline(manifest, &inline)?;
            return tokio::task::spawn_blocking(move || {
                let mut image = File::options().read(true).write(true).open(path)?;
                apply_stream(
                    &mut image,
                    &inline[..],
                    inline.len() as u64,
                    delta.len,
                    &key,
                )
            })
            .await?;
        }
        let mut patch = tokio::fs::File::from_std(tempfile::tempfile_in(directory)?);
        self.receive_payload(manifest, &mut patch).await?;
        patch.flush().await?;
        let mut patch = patch.into_std().await;
        tokio::task::spawn_blocking(move || {
            patch.rewind()?;
            let mut image = File::options().read(true).write(true).open(path)?;
            apply(&mut image, patch, delta.len, &key)
        })
        .await?
    }
    pub(super) async fn verify_image(&self, directory: &Path, expected: [u8; 32]) -> Result<()> {
        let path = directory.join(DATABASE_FILE);
        let key = self.db.key;
        tokio::task::spawn_blocking(move || {
            let mut image = File::options().read(true).write(true).open(path)?;
            verify_file(&mut image, &key, expected)?;
            image.sync_all()?;
            Ok(())
        })
        .await?
    }
}

#[cfg(all(test, feature = "ha"))]
mod tests {
    use super::*;
    use crate::ha::projection::Image;
    use crate::tests::test_key;
    use std::sync::Arc;

    #[test]
    fn receipt_filter_is_an_involution_even_on_user_data() {
        let prefix = b"commit_receipt:";
        let id = b"000102030405060708090A0B0C0D0E0F";
        let mut sample = [prefix.as_slice(), id].concat();
        filter_receipts(&mut sample);
        assert_eq!(
            &sample[prefix.len()..],
            &[(0..16).collect::<Vec<u8>>(), vec![0; 16]].concat()
        );
        let mut blob = Vec::new();
        for slot in [
            id.to_vec(),
            id.to_ascii_lowercase(),
            vec![0; 32],
            (0..32).collect(),
            [prefix.as_slice(), b":", &[0; 16]].concat(),
            [prefix.as_slice(), b":", &[1; 16]].concat(),
        ] {
            blob.extend_from_slice(prefix);
            blob.extend(slot);
        }
        blob.extend((0..=255).rev());
        for split in 0..=blob.len() {
            let mut page = blob.clone();
            let (a, b) = page.split_at_mut(split);
            for piece in [a, b] {
                filter_receipts(piece);
                filter_receipts(piece);
            }
            assert_eq!(page, blob);
        }
    }

    fn fixture(count: usize, edit: Option<usize>, key: &[u8; 32]) -> Result<Arc<TempDir>> {
        let dir = Arc::new(tempfile::tempdir()?);
        let mut file = File::create(dir.path().join(DATABASE_FILE))?;
        let ctx = codec(key)?;
        for i in 0..count {
            let mut bytes = [0; PAGE];
            if i == 0 {
                bytes[..16].copy_from_slice(b"SQLite format 3\0");
            }
            bytes[100] = i as u8;
            if Some(i) == edit {
                bytes[101] = 3;
            }
            file.write_all(&ctx.encrypt_page(&bytes, i + 1)?)?;
        }
        Ok(dir)
    }
    fn transition(from: &Arc<TempDir>, to: &Arc<TempDir>, key: &[u8; 32]) -> Result<(File, Delta)> {
        let mut f = tempfile::tempfile()?;
        let delta = encode::patch(
            &mut Image::open(from.clone())?,
            &mut Image::open(to.clone())?,
            key,
            f.try_clone()?,
        )?;
        f.rewind()?;
        Ok((f, delta))
    }
    fn mutable(dir: &TempDir) -> Result<File> {
        Ok(File::options()
            .read(true)
            .write(true)
            .open(dir.path().join(DATABASE_FILE))?)
    }
    #[test]
    fn restores_existing_interval_and_verifies_image() -> Result<()> {
        // The pre-RustCrypto LBPOINT4 compatibility vector was generated with
        // this public test key. Keep it fixed so the test opens the original frame.
        let key = [42; 32];
        let patch = hex::decode(concat!(
            "4c42504f494e54342a000000d4a5978724f9e83ca478c7991e2465b1fc71c874",
            "40260d09e33c906ae503e658318ba1bb7153f15134d832ab0dddcd13a808b1ea7f3a",
        ))?;
        let mut digest = [0; 32];
        hex::decode_to_slice(
            "31b092252ee07c0d5f16688b8fa7ad495d963238968fd738534f3f3e7ed18a61",
            &mut digest,
        )?;
        let source = fixture(2, None, &key)?;
        let mut image = mutable(&source)?;
        let len = image.metadata()?.len();
        apply_stream(&mut image, patch.as_slice(), patch.len() as u64, len, &key)?;
        verify_file(&mut image, &key, digest)
    }

    #[test]
    fn interval_roundtrip_covers_growth_reuse_and_shrink() -> Result<()> {
        let key = test_key();
        let mut source = fixture(2, None, &key)?;
        for (n, i) in [(68, 0), (68, 34), (2, 1)] {
            let next = fixture(n, Some(i), &key)?;
            let (patch, d) = transition(&source, &next, &key)?;
            let mut file = mutable(&source)?;
            apply(&mut file, patch, d.len, &key)?;
            verify_file(&mut file, &key, d.image)?;
            verify_file(&mut mutable(&next)?, &key, d.image)?;
            source = next;
        }
        Ok(())
    }
    #[test]
    fn interval_rejects_corruption_wrong_keys_and_partial_frames() -> Result<()> {
        let key = test_key();
        let orig = fixture(2, None, &key)?;
        let next = fixture(3, Some(1), &key)?;
        let (mut patch, d) = transition(&orig, &next, &key)?;
        let mut file = mutable(&orig)?;
        assert!(apply(&mut file, patch.try_clone()?, d.len, &test_key()).is_err());
        patch.seek(SeekFrom::End(-1))?;
        let mut last = [0];
        patch.read_exact(&mut last)?;
        patch.seek(SeekFrom::End(-1))?;
        patch.write_all(&[last[0] ^ 1])?;
        patch.rewind()?;
        assert!(apply(&mut file, patch.try_clone()?, d.len, &key).is_err());
        patch.set_len(12)?;
        patch.rewind()?;
        assert!(apply(&mut file, patch, d.len, &key).is_err());
        Ok(())
    }
}
