//! Direct databases and backup archives claim an immutable owner before their
//! first mutation. A nil UUID identifies a direct database, a random v4 UUID
//! a voter archive, and a custom v8 UUID a fixed-writer archive.
use bytes::Bytes;
use hmac::{Hmac, Mac};
use sha2::Sha256;
use uuid::Uuid;

use crate::{Database, Error, Result};

const ID_BYTES: usize = 16;
const TAG_BYTES: usize = 32;

impl Database {
    pub(crate) fn storage_owner_path(&self) -> object_store::path::Path {
        self.prefix.child("storage-owner")
    }

    // The nil UUID denotes direct writes. Every archive belongs to the random
    // incarnation chosen on the cluster's first enrollment.
    fn sign_owner(&self, owner: Uuid) -> Bytes {
        let mut mac = Hmac::<Sha256>::new_from_slice(&self.key).expect("32-byte database key");
        mac.update(b"limebase/storage-owner\0");
        mac.update(self.prefix.as_ref().as_bytes());
        mac.update(&[0]);
        mac.update(owner.as_bytes());
        let mut bytes = owner.as_bytes().to_vec();
        bytes.extend(mac.finalize().into_bytes());
        bytes.into()
    }

    pub(crate) async fn read_owner(&self) -> Result<Option<Uuid>> {
        let object = match self.store.get(&self.storage_owner_path()).await {
            Ok(object) => object,
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        if object.meta.size != (ID_BYTES + TAG_BYTES) as u64 {
            return Err(Error::Invalid("invalid storage ownership marker".into()));
        }
        let bytes = object.bytes().await?;
        let owner = bytes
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

    async fn claim_owner(&self, proposed: Uuid) -> Result<Uuid> {
        let path = self.storage_owner_path();
        if let Some(existing) = self.read_owner().await? {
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

    #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
    pub(crate) async fn claim_quorum_root(&self, proposed: Uuid) -> Result<Uuid> {
        if proposed.is_nil() || proposed.get_version_num() == 8 {
            return Err(Error::Invalid("invalid quorum incarnation".into()));
        }
        let actual = self.claim_owner(proposed).await?;
        if actual.is_nil() || actual.get_version_num() == 8 {
            return Err(Error::Invalid(
                "this storage prefix belongs to a different writer mode".into(),
            ));
        }
        Ok(actual)
    }

    #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
    pub(crate) async fn claim_fixed_archive(&self) -> Result<Uuid> {
        let proposed = uuid::Builder::from_custom_bytes(*Uuid::new_v4().as_bytes()).into_uuid();
        let id = self.claim_owner(proposed).await?;
        if id.get_version_num() != 8 {
            return Err(Error::Invalid(
                "this storage prefix belongs to a different writer mode".into(),
            ));
        }
        Ok(id)
    }

    #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
    pub(crate) async fn claim_archive_storage(&self, id: Uuid) -> Result<()> {
        if self.claim_quorum_root(id).await? != id {
            return Err(Error::Invalid(
                "this archive belongs to another voter cluster".into(),
            ));
        }
        Ok(())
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
    use crate::{ClusterElection, Limebase, LimebaseConfig, ReadReplica};
    use object_store::{
        ObjectStore,
        memory::InMemory,
        throttle::{ThrottleConfig, ThrottledStore},
    };
    use std::sync::Arc;

    #[tokio::test]
    async fn archive_rejects_direct_mutation_even_before_the_first_commit() -> anyhow::Result<()> {
        let store = Arc::new(InMemory::new());
        let open = || Database::new(store.clone(), "shop".into(), [37; 32]);
        let id = Uuid::new_v4();
        open().claim_archive_storage(id).await?;
        assert!(
            open()
                .execute("CREATE TABLE payments(id PRIMARY KEY)", ())
                .await
                .is_err()
        );
        assert!(open().check_import_destination().await.is_err());
        assert!(open().cleanup_uploads(true).await.is_err());
        assert!(ReadReplica::open(open()).await.is_err());
        let db = open();
        let mut election = ClusterElection::new(
            &db,
            db.prefix.clone(),
            "writer".into(),
            std::time::Duration::from_secs(6),
        )?;
        assert!(election.tick(true).await.is_err());
        assert!(
            Limebase::open(LimebaseConfig::new(open(), "client"))
                .await
                .is_err()
        );
        let mut config = LimebaseConfig::new(
            Database::new(Arc::new(InMemory::new()), "root".into(), [9; 32]),
            "client",
        );
        config.add_database("reports".parse()?, open())?;
        assert!(Limebase::open(config).await.is_err());
        assert!(open().claim_archive_storage(Uuid::new_v4()).await.is_err());
        assert!(open().receipt_at(1).await?.is_none());
        assert!(
            store
                .head(&open().prefix.child("cluster").child("v1").child("lease"))
                .await
                .is_err()
        );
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
            let db = || Database::new(store.clone(), "root".into(), [7; 32]);
            let id = Uuid::new_v4();
            let direct = db();
            let quorum = db();
            let (a, b) = if direct_winner_first {
                tokio::join!(biased; direct.claim_direct_storage(), quorum.claim_archive_storage(id))
            } else {
                let (b, a) = tokio::join!(biased; quorum.claim_archive_storage(id), direct.claim_direct_storage());
                (a, b)
            };
            assert_ne!(a.is_ok(), b.is_ok());
            assert_eq!(db().claim_direct_storage().await.is_ok(), a.is_ok());
            assert_eq!(
                db().claim_quorum_root(Uuid::new_v4()).await.ok(),
                b.is_ok().then_some(id)
            );
        }
        Ok(())
    }
}
