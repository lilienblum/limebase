//! A writer records its intended slot before uploading an immutable payload.
//! Only an irrevocably lost slot proves that this attempt can never publish.
use futures_util::TryStreamExt;
use hmac::{Hmac, KeyInit, Mac};
use object_store::ObjectStoreExt;
use object_store::path::Path;
use sha2::Sha256;

use crate::{Database, Error, Receipt, Record, Result, Uuid, checkpoint_blocks::pack_path};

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

    fn intent_path(&self, receipt: Receipt, kind: &str) -> Path {
        self.prefix.clone().join("upload-intents").join(format!(
            "{}-{}-{kind}",
            receipt.revision,
            receipt.id.simple()
        ))
    }

    pub(crate) async fn track_upload(&self, record: &Record) -> Result<()> {
        let key = self.intent_path(record.receipt, record.payload_directory());
        let tag = self.intent_mac(&key).finalize().into_bytes();
        self.create_immutable(&key, tag.to_vec().into()).await?;
        Ok(())
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) async fn ensure_import_intent(&self, record: &Record) -> Result<()> {
        match self.track_upload(record).await {
            Err(Error::Storage(
                object_store::Error::AlreadyExists { .. }
                | object_store::Error::Precondition { .. },
            )) => {
                let path = self.intent_path(record.receipt, record.payload_directory());
                if self.valid_import_intent(&path).await? {
                    self.confirm_local_object(&path).await?;
                    Ok(())
                } else {
                    Err(Error::Invalid("invalid import intent".into()))
                }
            }
            result => result,
        }
    }

    #[cfg(not(target_arch = "wasm32"))]
    async fn valid_import_intent(&self, path: &Path) -> Result<bool> {
        let object = match self.store.get(path).await {
            Err(object_store::Error::NotFound { .. }) => return Ok(false),
            other => other?,
        };
        Ok(object.meta.size == 32
            && self
                .intent_mac(path)
                .verify_slice(&object.bytes().await?)
                .is_ok())
    }

    /// Check whether an import can attempt to initialize the destination.
    /// A previous attempt may have left an authenticated intent, image and index.
    /// The first commit slot still decides between concurrent initializers.
    #[cfg(not(target_arch = "wasm32"))]
    pub async fn check_import_destination(&self) -> Result<()> {
        if self.native_primary.is_some() {
            if self.read_only {
                return Err(Error::ReadOnly);
            }
            if self.receipt_at(1).await?.is_some() {
                return Err(Error::Invalid(
                    "import requires an empty destination database".into(),
                ));
            }
            return Ok(());
        }
        self.require_journal()?;
        let occupied = || Error::Invalid("import requires an empty destination database".into());
        let owner = self.storage_owner_path();
        // A root import must neither traverse nor count its named databases.
        let catalogs =
            crate::storage_owner::CATALOG_DIRECTORIES.map(|name| self.prefix.clone().join(name));
        let contents = self.store.list_with_delimiter(Some(&self.prefix)).await?;
        for object in contents.objects {
            if object.location != owner || self.read_owner().await?.is_none_or(|id| !id.is_nil()) {
                return Err(occupied());
            }
        }
        let directories = contents
            .common_prefixes
            .into_iter()
            .filter(|p| !catalogs.contains(p));
        let mut entries = futures_util::stream::iter(
            directories.map(|dir| Ok::<_, object_store::Error>(self.store.list(Some(&dir)))),
        )
        .try_flatten();
        while let Some(entry) = entries.try_next().await? {
            let name = entry.location.filename().ok_or_else(occupied)?;
            let raw = name
                .strip_prefix("1-")
                .and_then(|s| s.strip_suffix("-images"))
                .unwrap_or(name);
            let id = Uuid::parse_str(raw).map_err(|_| occupied())?;
            let receipt = Receipt { revision: 1, id };
            let intent = self.intent_path(receipt, "images");
            if entry.location != intent
                && entry.location != self.prefix.clone().join("images").join(id.to_string())
                && entry.location != pack_path(self, receipt)
            {
                return Err(occupied());
            }
            if !self.valid_import_intent(&intent).await? {
                return Err(occupied());
            }
        }
        Ok(())
    }

    /// Report tracked attempts. With apply enabled, delete losing payloads, their
    /// companion index objects and the intents of published uploads.
    /// A vacant slot may still publish and is retained.
    /// Callers may retry a partially completed sweep.
    pub async fn cleanup_uploads(&self, apply: bool) -> Result<CleanupReport> {
        #[cfg(not(target_arch = "wasm32"))]
        self.require_journal()?;
        if apply && self.is_read_only() {
            return Err(Error::ReadOnly);
        }
        if apply {
            // Every tracked upload claims direct storage before creating its intent.
            // An unused prefix has nothing to collect and can still become an archive.
            if self.read_owner().await?.is_none() {
                return Ok(CleanupReport::default());
            }
            self.claim_direct_storage().await?;
        }
        let mut report = CleanupReport::default();
        let directory = self.prefix.clone().join("upload-intents");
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
                || !matches!(kind, "images" | "patches")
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
                    let payload = self.prefix.clone().join(kind).join(id.to_string());
                    let index =
                        (kind == "images").then(|| pack_path(self, Receipt { revision, id }));
                    for path in std::iter::once(payload).chain(index) {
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

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;
    use object_store::memory::InMemory;
    use std::sync::Arc;

    #[tokio::test]
    async fn root_import_ignores_named_histories_and_still_rejects_its_own_objects() -> Result<()> {
        let store = Arc::new(InMemory::new());
        let db = Database::new(store.clone(), "root".into(), [4; 32]);
        for catalog in ["sql", "kv"] {
            let named = db.prefix.clone().join(catalog).join("shop");
            store
                .put(&named.join("commits").join("slot"), vec![1].into())
                .await?;
        }
        db.check_import_destination().await?;
        store
            .put(
                &db.prefix.clone().join("commits").join("slot"),
                vec![1].into(),
            )
            .await?;
        assert!(db.check_import_destination().await.is_err());
        Ok(())
    }

    #[cfg(feature = "cluster")]
    #[tokio::test]
    async fn applying_cleanup_to_an_unused_prefix_leaves_it_available_for_a_writer_archive()
    -> Result<()> {
        let db = Database::new(Arc::new(InMemory::new()), "shop".into(), [7; 32]);
        let report = db.cleanup_uploads(true).await?;
        assert_eq!(
            (report.published, report.unresolved, report.unreachable),
            (0, 0, 0)
        );
        assert!(db.read_owner().await?.is_none());
        let owner = db.claim_fixed_archive().await?;
        db.verify_archive_storage(owner).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn checkpoint_index_uploads_follow_their_authenticated_image_intent() -> Result<()> {
        let store = Arc::new(InMemory::new());
        let db = Database::new(store.clone(), Path::from("catalog"), [5; 32])
            .with_cleanup_tracking()
            .with_paged_checkpoints();
        let tx = db.begin().await?;
        tx.execute("CREATE TABLE notes(body BLOB)", ()).await?;
        tx.execute("INSERT INTO notes VALUES (zeroblob(9437184))", ())
            .await?;
        let candidate = tx.prepare().await?;
        let receipt = candidate.record.receipt;
        let pack = pack_path(&db, receipt);
        // Stop after the real index PUT and before the create-only commit slot.
        assert!(db.external_checkpoint(&candidate.record).await?.is_some());
        let original = store.get(&pack).await?.bytes().await?;
        db.check_import_destination().await?;
        let foreign = pack_path(
            &db,
            Receipt {
                id: Uuid::new_v4(),
                ..receipt
            },
        );
        store.put(&foreign, original.clone().into()).await?;
        assert!(db.check_import_destination().await.is_err());
        store.delete(&foreign).await?;
        assert_eq!(db.cleanup_uploads(true).await?.unresolved, 1);
        assert_eq!(store.get(&pack).await?.bytes().await?, original);

        let tx = db.begin().await?;
        tx.execute("CREATE TABLE winner(body BLOB)", ()).await?;
        tx.execute("INSERT INTO winner VALUES (zeroblob(9437184))", ())
            .await?;
        let winner = tx.commit().await?;
        assert!(matches!(candidate.publish().await, Err(Error::Conflict(1))));
        assert_eq!(db.cleanup_uploads(false).await?.unreachable, 2);
        assert_eq!(db.cleanup_uploads(true).await?.unreachable, 2);
        assert!(matches!(
            store.head(&pack).await,
            Err(object_store::Error::NotFound { .. })
        ));
        assert!(store.head(&pack_path(&db, winner)).await.is_ok());
        // A delayed companion PUT can arrive after the losing image was deleted.
        store.put(&pack, original.into()).await?;
        assert_eq!(db.cleanup_uploads(true).await?.unreachable, 1);
        assert_eq!(db.cleanup_uploads(true).await?.unreachable, 0);
        Ok(())
    }
}
