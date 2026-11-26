//! A writer records its intended slot before uploading an immutable payload.
//! Only an irrevocably lost slot proves that this attempt can never publish.
use futures_util::TryStreamExt;
use hmac::{Hmac, Mac};
use object_store::{PutMode, path::Path};
use sha2::Sha256;

use crate::{Database, Error, Record, Result, Uuid};

#[derive(Default, Debug)]
pub struct CleanupReport {
    pub published: u64,
    pub unresolved: u64,
    pub unreachable: u64,
}

impl Database {
    /// Write authenticated upload intents so losing attempts can be collected.
    pub fn with_cleanup_tracking(mut self) -> Self {
        self.track_uploads = true;
        self
    }

    fn intent_mac(&self, key: &Path) -> Hmac<Sha256> {
        let mut mac = Hmac::new_from_slice(&self.key).expect("32-byte key");
        mac.update(b"limebase/upload-intent/v1\0");
        mac.update(key.as_ref().as_bytes());
        mac
    }

    pub(crate) async fn track_upload(&self, record: &Record) -> Result<()> {
        let kind = if record.is_checkpoint() {
            "images"
        } else {
            "wal"
        };
        let key = self.prefix.child("upload-intents").child(format!(
            "{}-{}-{kind}",
            record.receipt.revision,
            record.receipt.id.simple()
        ));
        let tag = self.intent_mac(&key).finalize().into_bytes();
        self.store
            .put_opts(&key, tag.to_vec().into(), PutMode::Create.into())
            .await?;
        Ok(())
    }

    /// Report tracked attempts. With apply enabled, delete losing payloads
    /// and the intents of published uploads. A vacant slot may still publish and is retained.
    /// Callers may retry a partially completed sweep.
    pub async fn cleanup_uploads(&self, apply: bool) -> Result<CleanupReport> {
        if apply && self.is_read_only() {
            return Err(Error::ReadOnly);
        }
        let mut report = CleanupReport::default();
        let directory = self.prefix.child("upload-intents");
        let mut entries = self.store.list(Some(&directory));
        while let Some(entry) = entries.try_next().await? {
            let invalid = || Error::Invalid("invalid upload intent".into());
            let name = entry.location.filename().ok_or_else(invalid)?;
            let mut parts = name.split('-');
            let revision: u64 = parts
                .next()
                .ok_or_else(invalid)?
                .parse()
                .map_err(|_| invalid())?;
            let id = Uuid::parse_str(parts.next().ok_or_else(invalid)?).map_err(|_| invalid())?;
            let kind = parts.next().ok_or_else(invalid)?;
            if revision == 0
                || !matches!(kind, "images" | "wal")
                || parts.next().is_some()
                || entry.size != 32
            {
                return Err(invalid());
            }
            let intent = match self.store.get(&entry.location).await {
                Err(object_store::Error::NotFound { .. }) => continue,
                other => other?,
            };
            self.intent_mac(&entry.location)
                .verify_slice(&intent.bytes().await?)
                .map_err(|_| invalid())?;
            match self.receipt_at(revision).await? {
                None => {
                    report.unresolved += 1;
                    continue;
                }
                Some(winner) if winner.id == id => {
                    report.published += 1;
                    if apply {
                        self.delete_if_present(&entry.location).await?;
                    }
                }
                Some(_) => {
                    let path = self.prefix.child(kind).child(id.to_string());
                    match self.store.head(&path).await {
                        Ok(_) => {
                            report.unreachable += 1;
                            if apply {
                                self.delete_if_present(&path).await?;
                            }
                        }
                        Err(object_store::Error::NotFound { .. }) => {}
                        Err(error) => return Err(error.into()),
                    }
                    // Retain the intent: an earlier PUT may still arrive after this sweep.
                }
            }
        }
        Ok(report)
    }

    async fn delete_if_present(&self, path: &Path) -> Result<()> {
        match self.store.delete(path).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(error) => Err(error.into()),
        }
    }
}
