//! A directory object is immutable. Its only publication point is the same
//! lease CAS that elects and renews the leader. Unreferenced uploads are inert.
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::Arc;

use object_store::PutMode;
use serde::{Deserialize, Deserializer, Serialize, de};
use url::Url;
use uuid::Uuid;

use super::{ClusterLeadership, LeaseStore};
use crate::{Error, Receipt, Result};

pub(super) const MAX_MEMBERS: usize = 1024;
const MAX_ADDRESS_BYTES: usize = 2048;
const MAX_DIRECTORY_BYTES: u64 = 3 * 1024 * 1024;

/// A routable member can be a learner. Removing a route can preserve its vote.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClusterMember {
    pub address: Option<String>,
    pub voter: bool,
}

/// Membership at a specific, committed revision. The UUID key identifies a
/// replica independently of changes to its advertised address.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterDirectory {
    pub version: Receipt,
    #[serde(deserialize_with = "decode_members")]
    pub members: BTreeMap<Uuid, ClusterMember>,
}

// Deserializing directly into a BTreeMap would silently accept duplicate IDs.
fn decode_members<'de, D>(
    decoder: D,
) -> std::result::Result<BTreeMap<Uuid, ClusterMember>, D::Error>
where
    D: Deserializer<'de>,
{
    struct Members;
    impl<'de> de::Visitor<'de> for Members {
        type Value = BTreeMap<Uuid, ClusterMember>;
        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("a bounded map of unique cluster members")
        }
        fn visit_map<A: de::MapAccess<'de>>(
            self,
            mut map: A,
        ) -> std::result::Result<Self::Value, A::Error> {
            let mut members = BTreeMap::new();
            while let Some((id, member)) = map.next_entry()? {
                if members.len() >= MAX_MEMBERS || members.insert(id, member).is_some() {
                    return Err(de::Error::custom("too many or duplicate directory members"));
                }
            }
            Ok(members)
        }
    }
    decoder.deserialize_map(Members)
}

impl ClusterDirectory {
    /// Check the same invariants used for snapshots read from durable storage.
    pub fn validate(&self) -> Result<()> {
        if self.version.revision == 0
            || self.version.id.is_nil()
            || self.members.len() > MAX_MEMBERS
            || !self.members.values().any(|m| m.voter)
            || self.members.contains_key(&Uuid::nil())
        {
            return Err(Error::Invalid(
                "invalid cluster directory membership".into(),
            ));
        }
        let mut routes = BTreeSet::new();
        for address in self.members.values().filter_map(|m| m.address.as_deref()) {
            if address.len() > MAX_ADDRESS_BYTES || !routes.insert(address) {
                return Err(Error::Invalid(
                    "oversized or duplicate cluster address".into(),
                ));
            }
            let url = Url::parse(address).map_err(|e| Error::Invalid(e.to_string()))?;
            if !matches!(url.scheme(), "http" | "https")
                || url.host().is_none()
                || !url.username().is_empty()
                || url.password().is_some()
                || url.query().is_some()
                || url.fragment().is_some()
                || !url.path().ends_with('/')
                || url.as_str() != address
            {
                return Err(Error::Invalid("invalid advertised cluster base URL".into()));
            }
        }
        Ok(())
    }
}

impl LeaseStore {
    pub(super) async fn read_directory(&self, version: Receipt) -> Result<Arc<ClusterDirectory>> {
        let object = self
            .store
            .get(&self.directories.child(version.id.to_string()))
            .await?;
        if object.meta.size > MAX_DIRECTORY_BYTES {
            return Err(Error::Invalid("oversized cluster directory".into()));
        }
        let directory = super::wire::decode_directory(&object.bytes().await?)?;
        if directory.version != version {
            return Err(Error::Invalid(
                "unexpected cluster directory version".into(),
            ));
        }
        directory.validate()?;
        Ok(Arc::new(directory))
    }

    async fn stage_directory(&self, directory: &ClusterDirectory) -> Result<()> {
        self.owner.claim_direct_storage().await?;
        let version = directory.version;
        let bytes = super::wire::encode_directory(directory);
        if bytes.len() as u64 > MAX_DIRECTORY_BYTES {
            return Err(Error::Invalid("oversized cluster directory".into()));
        }
        #[cfg(not(target_arch = "wasm32"))]
        if let Some(local) = &self.local {
            local
                .child("directories")
                .child(&version.id.to_string())
                .create(bytes.into())
                .await?;
            return Ok(());
        }
        let path = self.directories.child(version.id.to_string());
        if let Err(err) = self
            .store
            .put_opts(&path, bytes.into(), PutMode::Create.into())
            .await
        {
            // The create may have succeeded before its reply was lost.
            if !self
                .read_directory(version)
                .await
                .is_ok_and(|stored| stored.as_ref() == directory)
            {
                return Err(err.into());
            }
        }
        Ok(())
    }
}

impl ClusterLeadership {
    /// Publish a complete directory with the supplied predecessor. The caller
    /// authorizes changes to the voting set before invoking this operation.
    /// A changed predecessor reports a conflict. A changed term fences the grant.
    pub async fn update_directory(
        &self,
        expected: Option<Receipt>,
        members: BTreeMap<Uuid, ClusterMember>,
    ) -> Result<Arc<ClusterDirectory>> {
        let version = Receipt {
            revision: expected
                .map_or(0, |r| r.revision)
                .checked_add(1)
                .ok_or_else(|| Error::Invalid("cluster directory revision overflow".into()))?,
            id: Uuid::new_v4(),
        };
        let directory = ClusterDirectory { version, members };
        directory.validate()?;
        let mut before = self.current_lease().await?;
        if before.lease.directory != expected {
            return Err(Error::Conflict(
                before.lease.directory.map_or(0, |r| r.revision),
            ));
        }
        self.store.stage_directory(&directory).await?;
        // A heartbeat racing the upload is harmless. Retry its CAS version,
        // keeping the same immutable upload and original membership approval.
        for attempt in 0..3 {
            let mut next = before.lease.clone();
            next.directory = Some(version);
            next.nonce = Uuid::new_v4();
            let err = match self.store.write(Some(&before), &next).await {
                Ok(_) => break,
                Err(err) => err,
            };
            before = self.current_lease().await?;
            if before.lease.directory == Some(version) {
                #[cfg(not(target_arch = "wasm32"))]
                if let Some(local) = &self.store.local {
                    local.child("lease").confirm().await?;
                }
                break;
            }
            if before.lease.directory != expected {
                return Err(Error::Conflict(
                    before.lease.directory.map_or(0, |r| r.revision),
                ));
            }
            if attempt == 2
                || !matches!(
                    &err,
                    Error::Storage(
                        object_store::Error::Precondition { .. }
                            | object_store::Error::AlreadyExists { .. }
                    )
                )
            {
                return Err(err);
            }
        }
        Ok(Arc::new(directory))
    }
}
