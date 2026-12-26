//! A range GET retrieves both its encrypted pages and the authentication tag.
//! The signed checkpoint digest binds each range to the same database image.
use super::{Manifest, NATIVE_RANGE, NativeArchive, NativeTip, PART_SIZE, TAG_SIZE};
use anyhow::{Result, ensure};
use bytes::{Bytes, BytesMut};
use hmac::{Hmac, KeyInit, Mac};
use object_store::ObjectStoreExt;
use sha2::Sha256;

impl NativeArchive {
    fn range_mac(&self, manifest: &Manifest, range: u64, data: &[u8]) -> Hmac<Sha256> {
        let mut mac = Hmac::<Sha256>::new_from_slice(&self.db.key).expect("32-byte database key");
        mac.update(b"limebase/native-checkpoint-range\0");
        mac.update(self.db.prefix.as_ref().as_bytes());
        mac.update(&[0]);
        mac.update(self.owner.as_bytes());
        mac.update(&manifest.digest);
        mac.update(&manifest.size.to_le_bytes());
        mac.update(&range.to_le_bytes());
        mac.update(data);
        mac
    }

    pub(super) fn seal_checkpoint_part(
        &self,
        manifest: &Manifest,
        index: u64,
        part: &[u8],
    ) -> Bytes {
        let mut wire =
            BytesMut::with_capacity(part.len() + part.len().div_ceil(NATIVE_RANGE) * TAG_SIZE);
        let first = index * (PART_SIZE / NATIVE_RANGE) as u64;
        for (offset, data) in part.chunks(NATIVE_RANGE).enumerate() {
            wire.extend_from_slice(data);
            wire.extend_from_slice(
                &self
                    .range_mac(manifest, first + offset as u64, data)
                    .finalize()
                    .into_bytes(),
            );
        }
        wire.freeze()
    }

    pub(super) fn verify_checkpoint_range<'a>(
        &self,
        manifest: &Manifest,
        range: u64,
        wire: &'a [u8],
    ) -> Result<&'a [u8]> {
        ensure!(wire.len() > TAG_SIZE, "short native checkpoint range");
        let (data, tag) = wire.split_at(wire.len() - TAG_SIZE);
        self.range_mac(manifest, range, data).verify_slice(tag)?;
        Ok(data)
    }

    pub(super) async fn checkpoint_range(&self, tip: &NativeTip, range: u64) -> Result<Bytes> {
        let manifest = &tip.manifest;
        ensure!(
            manifest.after.is_none() && manifest.owner == self.owner,
            "expected a native checkpoint"
        );
        let ranges = manifest.size.div_ceil(NATIVE_RANGE as u64);
        ensure!(range < ranges, "range outside native checkpoint");
        if let Some(format) = manifest.packed_v1 {
            return super::packing::range(self, manifest, format, range).await;
        }
        let per_part = (PART_SIZE / NATIVE_RANGE) as u64;
        let offset = (range % per_part) * (NATIVE_RANGE + TAG_SIZE) as u64;
        let len = ((manifest.size - range * NATIVE_RANGE as u64).min(NATIVE_RANGE as u64)) as usize;
        let key = self.part(manifest.sequence, &manifest.digest, range / per_part);
        let wire = self
            .db
            .store
            .get_range(&key, offset..offset + (len + TAG_SIZE) as u64)
            .await?;
        ensure!(
            wire.len() == len + TAG_SIZE,
            "short native checkpoint range"
        );
        self.verify_checkpoint_range(manifest, range, &wire)?;
        Ok(wire.slice(..len))
    }
}
