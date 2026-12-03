use crate::{Error, Result, image::WorkingImage};
use turso::core::storage::sqlite3_ondisk::{
    RawVersion, Version, WAL_FRAME_HEADER_SIZE, WAL_HEADER_SIZE, WAL_MAGIC_BE, WAL_MAGIC_LE,
    WalHeader, checksum_wal, read_u32,
};
use turso::core::{CipherMode, EncryptionContext, EncryptionKey, OpenFlags};

#[derive(Default)]
pub(super) struct WalCursor {
    pub(super) header: Vec<u8>,
    frames: u64,
    verifier: WalVerifier,
}

impl WalCursor {
    // PASSIVE checkpoints each committed MVCC transaction into native page
    // frames even if an old reader prevents backfill into the main file.
    // The published image tracks these frames independently of that reader.
    pub(super) fn apply(
        &mut self,
        live: &WorkingImage,
        output: &WorkingImage,
        frames: u64,
    ) -> Result<()> {
        if frames == 0 {
            *self = Self::default();
            return Ok(());
        }
        let wal = live
            .io
            .open_file(&live.wal_name, OpenFlags::ReadOnly, false)?;
        let header = live
            .read_chunk(&wal, 0, WAL_HEADER_SIZE)?
            .as_slice()
            .to_vec();
        let page_size = read_u32(&header, 8) as usize;
        if !(512..=65536).contains(&page_size) || !page_size.is_power_of_two() {
            return Err(Error::Invalid("invalid MVCC checkpoint page size".into()));
        }
        let restart = header != self.header || frames < self.frames;
        let first = if restart { 0 } else { self.frames };
        if frames == first {
            return Ok(());
        }
        let stride = (WAL_FRAME_HEADER_SIZE + page_size) as u64;
        let size = wal.size()?;
        let end = frames
            .checked_mul(stride)
            .and_then(|n| n.checked_add(WAL_HEADER_SIZE as u64))
            .filter(|end| *end <= size)
            .ok_or_else(|| Error::Invalid("incomplete MVCC checkpoint frames".into()))?;
        let start = if restart {
            0
        } else {
            WAL_HEADER_SIZE as u64 + first * stride
        };
        let bytes = live.read_range(&wal, start, end - start)?;
        if restart {
            self.verifier = WalVerifier::default();
        }
        if !self.verifier.append(&bytes) {
            return Err(Error::Invalid(
                "invalid committed MVCC checkpoint frames".into(),
            ));
        }
        for frame in
            bytes[if restart { WAL_HEADER_SIZE } else { 0 }..].chunks_exact(stride as usize)
        {
            let page = read_u32(frame, 0);
            let size = read_u32(frame, 4);
            output.write_range(
                u64::from(page - 1) * page_size as u64,
                &frame[WAL_FRAME_HEADER_SIZE..],
            )?;
            if size != 0 {
                output.resize(u64::from(size) * page_size as u64)?;
            }
        }
        self.frames = frames;
        self.header = header;
        Ok(())
    }
}

impl WorkingImage {
    pub(super) fn set_wal_header(&self, key: &[u8; 32]) -> Result<()> {
        let header = self.read_chunk(&self.file, 0, 100)?;
        // SQLite's read and write format bytes remain at offsets 18 and 19
        // in Turso's encrypted header. Authenticate the page before updating
        // it and let the engine's codec generate a new authenticated page.
        let page_size = crate::sqlite_file::page_size(header.as_slice())?;
        let crypto = EncryptionContext::new(
            CipherMode::Aes256Gcm,
            &EncryptionKey::new_256(*key),
            page_size,
        )?;
        let encrypted = self.read_chunk(&self.file, 0, page_size)?;
        let mut page = crypto.decrypt_page(encrypted.as_slice(), 1)?;
        let wal_mode = RawVersion::from(Version::Wal).0;
        if page[18..20] != [wal_mode; 2] {
            page[18..20].fill(wal_mode);
            self.write_range(0, &crypto.encrypt_page(&page, 1)?)?;
        }
        Ok(())
    }
}

// Verify the native checkpoint frames before they become durable image ranges.
#[derive(Default)]
struct WalVerifier {
    state: Option<(WalHeader, (u32, u32))>,
}

impl WalVerifier {
    // Carry the native WAL checksum across passive checkpoints.
    fn append(&mut self, mut bytes: &[u8]) -> bool {
        if self.state.is_none() {
            if bytes.len() < WAL_HEADER_SIZE {
                return false;
            }
            let header = WalHeader {
                magic: read_u32(bytes, 0),
                file_format: read_u32(bytes, 4),
                page_size: read_u32(bytes, 8),
                checkpoint_seq: read_u32(bytes, 12),
                salt_1: read_u32(bytes, 16),
                salt_2: read_u32(bytes, 20),
                checksum_1: read_u32(bytes, 24),
                checksum_2: read_u32(bytes, 28),
            };
            if !matches!(header.magic, WAL_MAGIC_BE | WAL_MAGIC_LE)
                || header.file_format != 3007000
                || !(512..=65536).contains(&header.page_size)
                || !header.page_size.is_power_of_two()
            {
                return false;
            }
            let native = (header.magic == WAL_MAGIC_BE) == cfg!(target_endian = "big");
            let sum = checksum_wal(&bytes[..24], &header, (0, 0), native);
            if sum != (header.checksum_1, header.checksum_2) {
                return false;
            }
            self.state = Some((header, sum));
            bytes = &bytes[WAL_HEADER_SIZE..];
        }
        let (header, sum) = self.state.as_mut().unwrap();
        let native = (header.magic == WAL_MAGIC_BE) == cfg!(target_endian = "big");
        let frames = bytes.chunks_exact(WAL_FRAME_HEADER_SIZE + header.page_size as usize);
        if !frames.remainder().is_empty() {
            return false;
        }
        let mut committed = false;
        for frame in frames {
            if read_u32(frame, 0) == 0
                || (read_u32(frame, 8), read_u32(frame, 12)) != (header.salt_1, header.salt_2)
            {
                return false;
            }
            *sum = checksum_wal(&frame[..8], header, *sum, native);
            *sum = checksum_wal(&frame[WAL_FRAME_HEADER_SIZE..], header, *sum, native);
            if *sum != (read_u32(frame, 16), read_u32(frame, 20)) {
                return false;
            }
            committed = read_u32(frame, 4) != 0;
        }
        committed
    }
}
