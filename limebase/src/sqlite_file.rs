//! Parse the SQLite page header shared with the native engine.
use turso::core::CipherMode;

use crate::{Error, Result};

const CIPHER: CipherMode = CipherMode::Aes256Gcm;

pub(super) fn page_size(header: &[u8]) -> Result<usize> {
    let raw = u16::from_be_bytes([header[16], header[17]]);
    let size = if raw == 1 { 65536 } else { usize::from(raw) };
    if !(512..=65536).contains(&size)
        || !size.is_power_of_two()
        || usize::from(header[20]) != CIPHER.metadata_size()
    {
        return Err(Error::Invalid(
            "unexpected SQLite page size or reserved bytes".into(),
        ));
    }
    Ok(size)
}
