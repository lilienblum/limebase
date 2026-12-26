//! Copy portable native snapshots and validate their receipt before installation.
use std::{
    fs::File,
    io::{self, Read},
    path::Path,
};

use hmac::{Hmac, KeyInit, Mac};
use sha2::Sha256;

use crate::{Error, Receipt, Result, Uuid};

const MANIFEST: &str = ".limebase-snapshot";
fn manifest_mac(key: &[u8; 32], payload: &[u8]) -> Hmac<Sha256> {
    let mut mac = Hmac::new_from_slice(key).expect("32-byte database key");
    mac.update(b"limebase/native-snapshot/v1\0");
    mac.update(payload);
    mac
}

pub(crate) fn read_receipt(path: &Path, key: &[u8; 32]) -> Result<Option<Receipt>> {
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
    use crate::{Database, Uuid};

    #[tokio::test]
    async fn imports_a_turso_file_into_a_new_directory() -> anyhow::Result<()> {
        let root = tempfile::tempdir()?;
        let source = root.path().join("source.db");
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
        let database = Database::open(&destination, key).await?;
        let receipt = database.import(&source, None).await?;
        assert_eq!(database.latest_receipt().await?, Some(receipt));
        let mut rows = database.query("SELECT value FROM notes", ()).await?;
        assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 42);
        Ok(())
    }
}
