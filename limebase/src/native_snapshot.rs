//! Copy portable native snapshots and validate their receipt before installation.
use std::{
    fs::{File, OpenOptions},
    io::{self, Read, Write},
    path::Path,
};

use hmac::{Hmac, KeyInit, Mac};
use sha2::Sha256;

use crate::{Database, Error, Receipt, Result, Uuid};

pub(crate) const MANIFEST: &str = ".limebase-snapshot";
pub(crate) const FILES: [&str; 5] = [
    "main.db",
    "main.db-wal",
    "main.db-log",
    "storage-owner",
    ".limebase-native-source",
];

impl Database {
    /// Copy native database files into an existing empty directory.
    /// Use [`Database::import_native_snapshot`] to validate and install a dump.
    pub fn copy_native_snapshot(source: &Path, destination: &Path) -> Result<()> {
        let image = source.join("main.db");
        if !image.is_file() {
            return Err(Error::Invalid(format!(
                "expected a native database at {}",
                image.display()
            )));
        }
        for name in FILES {
            let mut input = match File::open(source.join(name)) {
                Ok(file) => file,
                Err(error) if name != "main.db" && error.kind() == io::ErrorKind::NotFound => {
                    continue;
                }
                Err(error) => return Err(error.into()),
            };
            let target = destination.join(name);
            if crate::native_file::clone_open(&input, &target)? {
                OpenOptions::new().write(true).open(target)?.sync_all()?;
            } else {
                let mut output = new_file(&target)?;
                io::copy(&mut input, &mut output)?;
                output.sync_all()?;
            }
        }
        Ok(())
    }

    /// Validate a snapshot and install it in a new native database directory.
    /// The destination's parent must exist.
    pub async fn import_native_snapshot(
        snapshot: &Path,
        destination: &Path,
        key: [u8; 32],
    ) -> Result<Receipt> {
        let parent = destination
            .parent()
            .filter(|path| !path.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        if destination.try_exists()? {
            return Err(Error::Invalid(
                "import requires an empty destination database".into(),
            ));
        }
        let (staged, receipt) = stage(snapshot, parent, key).await?;
        install(staged, destination)?;
        Ok(receipt)
    }
}

pub(crate) async fn stage(
    snapshot: &Path,
    parent: &Path,
    key: [u8; 32],
) -> Result<(tempfile::TempDir, Receipt)> {
    let expected = read_receipt(snapshot, &key)?;
    let staged = tempfile::tempdir_in(parent)?;
    Database::copy_native_snapshot(snapshot, staged.path())?;
    if expected.is_none() && !staged.path().join("main.db-log").is_file() {
        return Err(Error::Invalid(
            "native snapshot is missing its manifest and native log".into(),
        ));
    }
    let db = Database::open_native_local(staged.path(), key).await?;
    let receipt = db
        .latest_receipt()
        .await?
        .ok_or_else(|| Error::Invalid("native snapshot has no committed revision".into()))?;
    if expected.is_some_and(|expected| expected != receipt) {
        return Err(Error::Invalid(format!(
            "native snapshot receipt does not match its manifest (opened revision {})",
            receipt.revision
        )));
    }
    drop(db);
    Ok((staged, receipt))
}

pub(crate) fn install(staged: tempfile::TempDir, destination: &Path) -> Result<()> {
    crate::native_archive::install_directory(staged.path(), destination)?;
    let parent = destination
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    crate::local_publication::open_directory(parent)?.sync_all()?;
    Ok(())
}

fn new_file(path: &Path) -> io::Result<File> {
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    options.open(path)
}

fn manifest_mac(key: &[u8; 32], payload: &[u8]) -> Hmac<Sha256> {
    let mut mac = Hmac::new_from_slice(key).expect("32-byte database key");
    mac.update(b"limebase/native-snapshot/v1\0");
    mac.update(payload);
    mac
}

pub(crate) fn write_receipt(path: &Path, key: &[u8; 32], receipt: Receipt) -> Result<()> {
    let mut payload = [0; 24];
    payload[..8].copy_from_slice(&receipt.revision.to_le_bytes());
    payload[8..].copy_from_slice(receipt.id.as_bytes());
    let mut file = new_file(&path.join(MANIFEST))?;
    file.write_all(&payload)?;
    file.write_all(&manifest_mac(key, &payload).finalize().into_bytes())?;
    file.sync_all()?;
    crate::local_publication::open_directory(path)?.sync_all()?;
    Ok(())
}

fn read_receipt(path: &Path, key: &[u8; 32]) -> Result<Option<Receipt>> {
    let path = path.join(MANIFEST);
    let file = match File::open(&path) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let mut bytes = Vec::new();
    file.take(57).read_to_end(&mut bytes)?;
    let invalid = || Error::Invalid("invalid native snapshot manifest or encryption key".into());
    let bytes: [u8; 56] = bytes.try_into().map_err(|_| invalid())?;
    let (payload, tag) = bytes.split_at(24);
    manifest_mac(key, payload)
        .verify_slice(tag)
        .map_err(|_| invalid())?;
    Ok(Some(Receipt {
        revision: u64::from_le_bytes(payload[..8].try_into().expect("revision length")),
        id: Uuid::from_bytes(payload[8..].try_into().expect("receipt UUID length")),
    }))
}
