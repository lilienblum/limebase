//! Sign, bind and locate archive metadata.
use crate::Database;
use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use futures_util::TryStreamExt;
use hmac::{Hmac, KeyInit, Mac};
use object_store::ObjectStoreExt;
use object_store::path::Path;
use sha2::Sha256;

pub(crate) fn signature(db: &Database, purpose: &[u8], value: &[u8]) -> Bytes {
    Bytes::copy_from_slice(&signature_mac(db, purpose, value).finalize().into_bytes())
}

pub(crate) fn signature_mac(db: &Database, purpose: &[u8], value: &[u8]) -> Hmac<Sha256> {
    let mut mac = Hmac::<Sha256>::new_from_slice(&db.key).expect("32-byte database key");
    mac.update(b"limebase/archive/v1\0");
    mac.update(purpose);
    mac.update(&[0]);
    mac.update(db.prefix.as_ref().as_bytes());
    mac.update(&[0]);
    mac.update(value);
    mac
}

pub(crate) async fn get_small(db: &Database, path: &Path) -> Result<Option<Bytes>> {
    match db.store.get(path).await {
        Ok(object) => {
            ensure!(
                object.meta.size <= 128,
                "oversized archive marker at {path}"
            );
            Ok(Some(object.bytes().await?))
        }
        Err(object_store::Error::NotFound { .. }) => Ok(None),
        Err(err) => Err(err.into()),
    }
}

pub(crate) fn archive_path(db: &Database) -> Path {
    db.prefix.clone().join("archive")
}

pub(crate) async fn largest_after(db: &Database, prefix: &Path, after: u64) -> Result<u64> {
    let mut offset = (after > 0).then(|| prefix.clone().join(format!("{after:020}")));
    let mut objects = match &offset {
        Some(key) => db.store.list_with_offset(Some(prefix), key),
        None => db.store.list(Some(prefix)),
    };
    let mut max = after;
    loop {
        let meta = match objects.try_next().await {
            Ok(Some(meta)) => meta,
            Ok(None) => return Ok(max),
            Err(err) if offset.take().is_some() => {
                // Some S3-compatible services reject StartAfter. The optional
                // hint must still allow the ordinary full-list recovery path.
                db.warn(
                    module_path!(),
                    format_args!("Cannot list archive suffix at {prefix}: {err}"),
                );
                objects = db.store.list(Some(prefix));
                continue;
            }
            Err(err) => return Err(err.into()),
        };
        let name = meta
            .location
            .filename()
            .context("missing archive object name")?;
        let revision: u64 = name.parse().context("invalid archive object name")?;
        ensure!(
            revision > 0 && name == format!("{revision:020}"),
            "invalid archive revision"
        );
        max = max.max(revision);
    }
}
