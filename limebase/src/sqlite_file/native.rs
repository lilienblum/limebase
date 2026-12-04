//! Logical transfers use a pinned source transaction and a separate stock SQLite
//! engine. Only a successful import can publish rows into the native database.
use std::{
    fs::{self, File},
    io::{Read, Write},
    path::Path,
};

use digest_io::IoWrapper;
use hmac::Mac;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::{dump::signer, stage_exists};
use crate::{Database, Error, Receipt, Result};

mod copy;
mod schema;
mod sequences;

pub(crate) fn is_native_import_id(id: Uuid) -> bool {
    id.get_version_num() == 8
}

fn invalid(e: impl std::fmt::Display) -> Error {
    Error::Invalid(format!("SQLite transfer: {e}"))
}

#[derive(Serialize, Deserialize)]
struct Pin {
    receipt: Receipt,
    digest: [u8; 32],
}

fn digest(path: &Path) -> Result<[u8; 32]> {
    let mut hash = IoWrapper(Sha256::new());
    std::io::copy(&mut File::open(path)?, &mut hash)?;
    Ok(hash.0.finalize().into())
}

impl Pin {
    fn read(db: &Database, dir: &Path, name: &str) -> Result<Option<Self>> {
        let path = dir.join(name);
        if !stage_exists(&path)? {
            return Ok(None);
        }
        let mut bytes = Vec::new();
        File::open(path)?.take(1025).read_to_end(&mut bytes)?;
        if !(32..=1024).contains(&bytes.len()) {
            return Err(invalid("invalid transfer manifest"));
        }
        let (data, tag) = bytes.split_at(bytes.len() - 32);
        let mut mac = signer(db, name.as_bytes());
        mac.update(data);
        mac.verify_slice(tag).map_err(invalid)?;
        Ok(Some(serde_json::from_slice(data).map_err(invalid)?))
    }

    fn write(&self, db: &Database, dir: &Path, name: &str) -> Result<()> {
        let bytes = serde_json::to_vec(self).map_err(invalid)?;
        let mut mac = signer(db, name.as_bytes());
        mac.update(&bytes);
        let mut temp = tempfile::NamedTempFile::new_in(dir)?;
        temp.write_all(&bytes)?;
        temp.write_all(&mac.finalize().into_bytes())?;
        temp.as_file().sync_all()?;
        temp.persist_noclobber(dir.join(name))
            .map_err(|e| e.error)?;
        super::transfer::sync_directory(dir)?;
        Ok(())
    }
}

pub(super) async fn export(db: &Database, path: &Path) -> Result<Receipt> {
    let mut reader = db.clone();
    reader.read_only = true;
    let tx = reader.begin().await?;
    let receipt = tx
        .parent
        .ok_or_else(|| invalid("database has no committed revision"))?;
    let path = path.to_owned();
    // rusqlite statements borrow their connection. Run the synchronous side
    // on a blocking worker while Turso continues to use its async runtime.
    tokio::task::spawn_blocking(move || {
        tokio::runtime::Handle::current().block_on(copy::export(&tx.connection, &path))
    })
    .await
    .map_err(invalid)?
    .map_err(invalid)?;
    Ok(receipt)
}

pub(super) async fn dump_resumable(db: &Database, dir: &Path) -> Result<Receipt> {
    let saved = dir.join("native-dump");
    let name = "native-dump-pin";
    let pin = if saved.try_exists()? {
        Pin::read(db, &saved, name)?.ok_or_else(|| invalid("missing pinned dump manifest"))?
    } else {
        if stage_exists(&dir.join("dump.sqlite"))? {
            return Err(invalid("missing pinned revision for existing dump"));
        }
        let stage = tempfile::tempdir_in(dir)?;
        let path = stage.path().join("snapshot.sqlite");
        let receipt = export(db, &path).await?;
        let pin = Pin {
            receipt,
            digest: digest(&path)?,
        };
        File::open(&path)?.sync_all()?;
        pin.write(db, stage.path(), name)?;
        fs::rename(stage.path(), &saved)?;
        super::transfer::sync_directory(dir)?;
        pin
    };
    if db.receipt_at(pin.receipt.revision).await? != Some(pin.receipt) {
        return Err(invalid("pinned receipt belongs to a different history"));
    }
    let mut source = File::open(saved.join("snapshot.sqlite"))?;
    let output = dir.join("dump.sqlite");
    stage_exists(&output)?;
    let mut temp = tempfile::NamedTempFile::new_in(dir)?;
    std::io::copy(&mut source, &mut temp)?;
    if digest(temp.path())? != pin.digest {
        return Err(invalid("pinned dump checksum mismatch"));
    }
    temp.as_file().sync_all()?;
    temp.persist(output).map_err(|e| e.error)?;
    super::transfer::sync_directory(dir)?;
    Ok(pin.receipt)
}

pub(super) async fn import(db: &Database, source: &Path, state: Option<&Path>) -> Result<Receipt> {
    if db.read_only {
        return Err(Error::ReadOnly);
    }
    let name = "native-import-pin";
    let prior = state.map(|s| Pin::read(db, s, name)).transpose()?.flatten();
    if let Some(winner) = db.receipt_at(1).await? {
        return match prior {
            Some(pin) if pin.receipt == winner => Ok(winner),
            _ => Err(Error::Conflict(1)),
        };
    }
    let hash = digest(source)?;
    let pin = match prior {
        Some(pin) if pin.digest == hash => pin,
        Some(_) => return Err(invalid("source differs from the pinned import")),
        None => {
            let id = uuid::Builder::from_custom_bytes(Uuid::new_v4().into_bytes()).into_uuid();
            let pin = Pin {
                receipt: Receipt { revision: 1, id },
                digest: hash,
            };
            if let Some(dir) = state {
                pin.write(db, dir, name)?;
            }
            pin
        }
    };
    let mut tx = db.begin().await?;
    if tx.parent.is_some() {
        return Err(Error::Conflict(1));
    }
    tx.receipt = pin.receipt;
    let conn = tx.connection.clone();
    let path = source.to_owned();
    let copied = tokio::task::spawn_blocking(move || {
        tokio::runtime::Handle::current().block_on(copy::import(&path, &conn))
    })
    .await
    .map_err(invalid)?;
    if let Err(error) = copied {
        tx.rollback().await?;
        return Err(invalid(error));
    }
    tx.commit().await
}

#[cfg(test)]
mod tests;
