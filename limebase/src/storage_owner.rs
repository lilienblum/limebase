//! Direct databases and backup archives claim an immutable owner before their
//! first mutation. A nil UUID identifies a direct database, a v4 UUID
//! the backup archive of a native writer.
use bytes::Bytes;
use hmac::{Hmac, KeyInit, Mac};
use object_store::ObjectStoreExt;
use sha2::Sha256;
use std::{borrow::Cow, sync::Arc};
use uuid::Uuid;

use crate::{Database, Error, Result};

/// Names safe to use as one URL segment and one local or archive path component.
pub fn is_valid_store_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 255
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'-' | b'_'))
}

// Named stores share the same namespaces on disk and in object storage.
#[cfg(not(target_arch = "wasm32"))]
pub(crate) const NAMED_DATABASES: &str = "sql";
#[cfg(not(target_arch = "wasm32"))]
pub(crate) const NAMED_KV: &str = "kv";
#[cfg(not(target_arch = "wasm32"))]
pub(crate) const CATALOG_DIRECTORIES: [&str; 2] = [NAMED_DATABASES, NAMED_KV];

// The pre-release fixed-node marker used revision 1. The first stable
// format authenticates the revision on the local disk and in the bucket.
pub(crate) const FORMAT: u8 = 2;
const HEADER: &[u8; 4] = &[b'L', b'B', 0, FORMAT];
const ID_BYTES: usize = 16;
const TAG_BYTES: usize = 32;
const OWNER_LEN: usize = HEADER.len() + ID_BYTES + TAG_BYTES;

// Check the container format before creating a node role or database lock.
// The immutable claim under that lock still authenticates the entire marker.
#[cfg(not(target_arch = "wasm32"))]
pub(crate) fn check_disk_format(directory: &std::path::Path) -> Result<()> {
    use std::io::Read;
    let owner = directory.join("storage-owner");
    if !owner.try_exists()? {
        for name in [
            "main.db",
            "main.db-log",
            "main.db-wal",
            "main.db-shm",
            ".limebase-native-source",
        ] {
            if directory.join(name).try_exists()? {
                // A racing initializer can have published the marker meanwhile.
                if !owner.try_exists()? {
                    return Err(Error::Invalid(
                        "unversioned native database, use a new directory".into(),
                    ));
                }
                break;
            }
        }
        if !owner.try_exists()? {
            return Ok(());
        }
    }
    let mut file = std::fs::File::open(owner)?;
    let mut header = [0u8; HEADER.len()];
    if file.metadata()?.len() != OWNER_LEN as u64 {
        return Err(Error::Invalid(
            "unsupported storage format, use a new directory".into(),
        ));
    }
    file.read_exact(&mut header)?;
    if &header != HEADER {
        return Err(Error::Invalid("unsupported storage format".into()));
    }
    Ok(())
}

impl Database {
    pub(crate) async fn offline_snapshot(&self) -> crate::Result<Cow<'_, Self>> {
        #[cfg(not(target_arch = "wasm32"))]
        self.require_journal()?;
        if self.pinned_history.is_some()
            || self.direct_storage.initialized()
            || self.replica_ready.is_some()
        {
            return Ok(Cow::Borrowed(self));
        }
        // A signed owner is immutable. Remember it for readers without claiming
        // an unused prefix or skipping the separate durability barrier for writers.
        let owner = match self.publications.observed_owner.get().copied() {
            Some(owner) => owner,
            None => match self.checked_owner().await? {
                Some(owner) => *self.publications.observed_owner.get_or_init(|| owner),
                None => {
                    let mut db = self.clone();
                    db.pinned_history = Some(Arc::default());
                    return Ok(Cow::Owned(db));
                }
            },
        };
        if owner.is_nil() {
            return Ok(Cow::Borrowed(self));
        }
        Err(crate::Error::Invalid(
            "storage belongs to a backup archive; open a verified native archive snapshot".into(),
        ))
    }
}
impl Database {
    pub(crate) fn storage_owner_path(&self) -> object_store::path::Path {
        self.prefix.clone().join("storage-owner")
    }

    // The nil UUID denotes direct writes. Every archive belongs to the random
    // identity chosen when the archive is first used.
    fn sign_owner(&self, owner: Uuid) -> Bytes {
        let mut mac = Hmac::<Sha256>::new_from_slice(&self.key).expect("32-byte database key");
        mac.update(b"limebase/storage-owner\0");
        mac.update(self.prefix.as_ref().as_bytes());
        mac.update(&[0]);
        mac.update(HEADER);
        mac.update(owner.as_bytes());
        let mut bytes = HEADER.to_vec();
        bytes.extend_from_slice(owner.as_bytes());
        bytes.extend(mac.finalize().into_bytes());
        bytes.into()
    }

    pub(crate) async fn read_owner(&self) -> Result<Option<Uuid>> {
        let object = match self.store.get(&self.storage_owner_path()).await {
            Ok(object) => object,
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        if object.meta.size != OWNER_LEN as u64 {
            return Err(Error::Invalid(
                "invalid storage ownership marker (unsupported storage format)".into(),
            ));
        }
        let bytes = object.bytes().await?;
        let owner = bytes
            .strip_prefix(HEADER.as_slice())
            .ok_or_else(|| Error::Invalid("unsupported storage format".into()))?
            .get(..ID_BYTES)
            .and_then(|id| Uuid::from_slice(id).ok())
            .ok_or_else(|| Error::Invalid("invalid storage owner id".into()))?;
        if self.sign_owner(owner) != bytes {
            return Err(Error::Invalid(
                "storage owner key or prefix mismatch".into(),
            ));
        }
        Ok(Some(owner))
    }

    /// Journal entries and archive markers are always published after the owner.
    /// A partial copy of either namespace is never a fresh database.
    pub(crate) async fn checked_owner(&self) -> Result<Option<Uuid>> {
        if let Some(owner) = self.read_owner().await? {
            return Ok(Some(owner));
        }
        let contents = self.store.list_with_delimiter(Some(&self.prefix)).await?;
        if contents.common_prefixes.iter().any(|prefix| {
            prefix == &self.prefix.clone().join("commits")
                || prefix == &self.prefix.clone().join("archive")
        }) {
            // A concurrent initializer can publish between our GET and LIST.
            return self.read_owner().await?.map(Some).ok_or_else(|| {
                Error::Invalid("populated database is missing its storage owner".into())
            });
        }
        Ok(None)
    }

    pub(crate) async fn claim_owner(&self, proposed: Uuid) -> Result<Uuid> {
        let path = self.storage_owner_path();
        if let Some(existing) = self.checked_owner().await? {
            self.confirm_local_object(&path).await?;
            return Ok(existing);
        }
        if let Err(error) = self
            .create_immutable(&path, self.sign_owner(proposed))
            .await
        {
            // Concurrent initialization or a lost PUT response. Only a verified
            // winner at the same immutable key can authorize further writes.
            let Some(existing) = self.read_owner().await? else {
                return Err(error.into());
            };
            self.confirm_local_object(&path).await?;
            return Ok(existing);
        }
        Ok(proposed)
    }

    pub(crate) async fn claim_direct_storage(&self) -> Result<()> {
        #[cfg(not(target_arch = "wasm32"))]
        self.require_journal()?;
        self.direct_storage
            .get_or_try_init(|| async {
                if !self.claim_owner(Uuid::nil()).await?.is_nil() {
                    return Err(Error::Invalid(
                        "this storage prefix is owned by a backup archive".into(),
                    ));
                }
                Ok(())
            })
            .await
            .copied()
    }

    #[cfg(all(test, feature = "cluster", not(target_arch = "wasm32")))]
    pub(crate) async fn claim_native_archive(&self) -> Result<Uuid> {
        let id = self.claim_owner(Uuid::new_v4()).await?;
        if id.get_version_num() != 4 {
            return Err(Error::Invalid("expected a native archive".into()));
        }
        Ok(id)
    }

    #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
    pub(crate) async fn verify_archive_storage(&self, id: Uuid) -> Result<()> {
        if id.is_nil() || self.read_owner().await? != Some(id) {
            return Err(Error::Invalid(
                "archive storage owner missing or changed".into(),
            ));
        }
        Ok(())
    }
}

#[cfg(all(test, feature = "http", not(target_arch = "wasm32")))]
mod tests {
    use super::*;
    use crate::{Limebase, LimebaseConfig, ReadReplica};
    use object_store::{
        memory::InMemory,
        throttle::{ThrottleConfig, ThrottledStore},
    };
    use std::sync::Arc;

    #[tokio::test]
    async fn storage_format_is_required_and_authenticated() -> anyhow::Result<()> {
        let store = Arc::new(InMemory::new());
        let db = Database::new(store.clone(), "shop".into(), crate::tests::test_key());
        let path = db.storage_owner_path();
        let owner = Uuid::new_v4();
        let signed = db.sign_owner(owner);
        assert_eq!(&signed[..4], HEADER);
        let mut future = signed.to_vec();
        future[3] += 1;
        let mut corrupt = signed.to_vec();
        corrupt[4] ^= 1;
        for bytes in [signed.slice(4..), future.into(), corrupt.into()] {
            store.put(&path, bytes.clone().into()).await?;
            assert!(db.claim_owner(owner).await.is_err());
            assert_eq!(store.get(&path).await?.bytes().await?, bytes);
        }
        store.put(&path, signed.into()).await?;
        assert_eq!(db.checked_owner().await?, Some(owner));
        Ok(())
    }

    #[tokio::test]
    async fn archive_rejects_direct_mutation_even_before_the_first_commit() -> anyhow::Result<()> {
        let store = Arc::new(InMemory::new());
        let key = crate::tests::test_key();
        let open = || Database::new(store.clone(), "shop".into(), key);
        let id = open().claim_native_archive().await?;
        assert!(
            open()
                .execute("CREATE TABLE payments(id PRIMARY KEY)", ())
                .await
                .is_err()
        );
        assert!(open().check_import_destination().await.is_err());
        assert!(open().cleanup_uploads(true).await.is_err());
        assert!(ReadReplica::open(open()).await.is_err());
        let mut config = LimebaseConfig::new().with_client_token("client");
        config.set_databases([crate::http::DatabaseConfig::new("reports", open())])?;
        assert!(Limebase::open(config).await.is_err());
        assert!(open().verify_archive_storage(Uuid::new_v4()).await.is_err());
        assert!(open().receipt_at(1).await.is_err());
        open().verify_archive_storage(id).await?;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn concurrent_initializers_choose_one_durable_owner() -> anyhow::Result<()> {
        for direct_winner_first in [true, false] {
            // Both handles first observe a missing marker. Their delayed PUTs
            // race for exactly the same key through create-if-absent.
            let throttle = ThrottleConfig {
                wait_put_per_call: std::time::Duration::from_millis(20),
                ..Default::default()
            };
            let store = Arc::new(ThrottledStore::new(InMemory::new(), throttle));
            let key = crate::tests::test_key();
            let db = || Database::new(store.clone(), "root".into(), key);
            let direct = db();
            let backup = db();
            let (a, b) = if direct_winner_first {
                tokio::join!(biased; direct.claim_direct_storage(), backup.claim_native_archive())
            } else {
                let (b, a) = tokio::join!(biased; backup.claim_native_archive(), direct.claim_direct_storage());
                (a, b)
            };
            assert_ne!(a.is_ok(), b.is_ok());
            assert_eq!(db().claim_direct_storage().await.is_ok(), a.is_ok());
            assert_eq!(db().claim_native_archive().await.ok(), b.ok());
        }
        Ok(())
    }
}
