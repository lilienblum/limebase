//! Exchange a consistent SQLite file with an immutable Limebase checkpoint.
use std::fs;
use std::io::ErrorKind;
use std::path::Path;

use turso::core::CipherMode;

use crate::{Error, Result};

const SQLITE_MAGIC: &[u8; 16] = b"SQLite format 3\0";
const CIPHER: CipherMode = CipherMode::Aes256Gcm;
mod dump;
#[cfg(feature = "http")]
pub(crate) use dump::SyncSnapshot;
mod import;
mod transfer;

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

fn stage_exists(path: &Path) -> Result<bool> {
    let entry = match fs::symlink_metadata(path) {
        Ok(entry) => entry,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(false),
        Err(err) => return Err(err.into()),
    };
    if !entry.is_file() {
        return Err(Error::Invalid(format!(
            "expected a regular transfer file at {}",
            path.display()
        )));
    }
    #[cfg(unix)]
    if std::os::unix::fs::MetadataExt::nlink(&entry) != 1 {
        return Err(Error::Invalid(format!(
            "transfer file has another link: {}",
            path.display()
        )));
    }
    Ok(true)
}
