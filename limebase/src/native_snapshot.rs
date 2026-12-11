//! Copy portable native snapshots and validate their receipt before installation.
use std::{
    fs::File,
    io::{self, Read, Write},
    path::Path,
};

use anyhow::{Context, ensure};
use digest_io::IoWrapper;
use hmac::{Hmac, KeyInit, Mac};
use sha2::{Digest, Sha256};

use crate::{
    Database, Error, Receipt, Result, Uuid,
    native_archive::{install_staged, parent_directory},
    native_file::{clone_or_copy, create_private},
};

const MANIFEST: &str = ".limebase-snapshot";
const FILES: [&str; 5] = [
    "main.db",
    "main.db-wal",
    "main.db-log",
    "storage-owner",
    ".limebase-native-source",
];

pub(crate) enum ImportSource<'a> {
    Sqlite(&'a Path),
    Native(&'a Path),
}

impl<'a> ImportSource<'a> {
    pub(crate) fn from_path(path: &'a Path) -> Result<Self> {
        let metadata = path.metadata()?;
        if metadata.is_dir() {
            Ok(Self::Native(path))
        } else if metadata.is_file() {
            Ok(Self::Sqlite(path))
        } else {
            Err(Error::Invalid(format!(
                "expected a snapshot directory or SQLite file at {}",
                path.display()
            )))
        }
    }

    pub(crate) fn fingerprint(&self) -> anyhow::Result<[u8; 32]> {
        let mut hash = Sha256::new();
        match self {
            Self::Sqlite(source) => {
                hash_import_file(&mut hash, source, true)?;
                for suffix in ["-wal", "-journal"] {
                    let mut sidecar = source.as_os_str().to_owned();
                    sidecar.push(suffix);
                    hash_import_file(&mut hash, Path::new(&sidecar), false)?;
                }
            }
            Self::Native(snapshot) => {
                for name in FILES.into_iter().chain([MANIFEST]) {
                    hash_import_file(&mut hash, &snapshot.join(name), name == "main.db")?;
                }
            }
        }
        Ok(hash.finalize().into())
    }

    pub(crate) async fn stage(
        &self,
        parent: &Path,
        key: [u8; 32],
    ) -> Result<(tempfile::TempDir, Receipt)> {
        let staged = tempfile::tempdir_in(parent)?;
        let receipt = match self {
            Self::Sqlite(source) => {
                let db = Database::open_native_local(staged.path(), key).await?;
                db.import_sqlite_file(source).await?
            }
            Self::Native(snapshot) => restore(snapshot, staged.path(), key).await?,
        };
        Ok((staged, receipt))
    }
}

fn hash_import_file(hash: &mut Sha256, path: &Path, required: bool) -> anyhow::Result<()> {
    let mut file = match File::open(path) {
        Ok(file) => file,
        Err(error) if !required && error.kind() == io::ErrorKind::NotFound => {
            hash.update([0]);
            return Ok(());
        }
        Err(error) => {
            return Err(error).with_context(|| format!("open import source {}", path.display()));
        }
    };
    ensure!(
        file.metadata()?.is_file(),
        "expected an import file at {}",
        path.display()
    );
    let mut digest = IoWrapper(Sha256::new());
    io::copy(&mut file, &mut digest)
        .with_context(|| format!("read import source {}", path.display()))?;
    hash.update([1]);
    hash.update(digest.0.finalize());
    Ok(())
}

impl Database {
    /// Copy native database files into an existing empty directory.
    /// Use [`Database::import`] to validate and install a dump.
    pub fn copy_native_snapshot(source: &Path, destination: &Path) -> Result<()> {
        let image = source.join("main.db");
        if !image.is_file() {
            return Err(Error::Invalid(format!(
                "expected a native database at {}",
                image.display()
            )));
        }
        for name in FILES {
            let input = match File::open(source.join(name)) {
                Ok(file) => file,
                Err(error) if name != "main.db" && error.kind() == io::ErrorKind::NotFound => {
                    continue;
                }
                Err(error) => return Err(error.into()),
            };
            clone_or_copy(input, &destination.join(name))?.sync_all()?;
        }
        Ok(())
    }

    /// Import a snapshot directory or SQLite file into a new native database directory.
    /// The destination's parent must exist.
    pub async fn import(source: &Path, destination: &Path, key: [u8; 32]) -> Result<Receipt> {
        if destination.try_exists()? {
            return Err(Error::Invalid(
                "import requires an empty destination database".into(),
            ));
        }
        let source = ImportSource::from_path(source)?;
        let (staged, receipt) = source.stage(parent_directory(destination), key).await?;
        install_staged(staged, destination)?;
        Ok(receipt)
    }
}

async fn restore(snapshot: &Path, staged: &Path, key: [u8; 32]) -> Result<Receipt> {
    let expected = read_receipt(snapshot, &key)?;
    Database::copy_native_snapshot(snapshot, staged)?;
    if expected.is_none() && !staged.join("main.db-log").is_file() {
        return Err(Error::Invalid(
            "native snapshot is missing its manifest and native log".into(),
        ));
    }
    let db = Database::open_native_local(staged, key).await?;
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
    Ok(receipt)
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
    let mut file = create_private(&path.join(MANIFEST))?;
    file.write_all(&payload)?;
    file.write_all(&manifest_mac(key, &payload).finalize().into_bytes())?;
    file.sync_all()?;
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

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn imports_a_sqlite_file_into_a_new_directory() -> anyhow::Result<()> {
        let root = tempfile::tempdir()?;
        let source = root.path().join("source.sqlite");
        {
            let database = turso::Builder::new_local(source.to_str().unwrap())
                .build()
                .await?;
            database
                .connect()?
                .execute("CREATE TABLE notes AS SELECT 42 AS value", ())
                .await?;
        }

        let key_parts = [Uuid::new_v4().into_bytes(), Uuid::new_v4().into_bytes()];
        let key = key_parts.as_flattened().try_into()?;
        let destination = root.path().join("database");
        let receipt = Database::import(&source, &destination, key).await?;
        let database = Database::open_native_local(&destination, key).await?;
        assert_eq!(database.latest_receipt().await?, Some(receipt));
        let mut rows = database.query("SELECT value FROM notes", ()).await?;
        assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 42);
        Ok(())
    }
}
