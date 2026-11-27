//! Durable cluster/v2 objects. The public peer protocol has its own encoding.
use super::directory::MAX_MEMBERS;
use super::{ClusterDirectory, ClusterMember, Lease};
use crate::{Error, Receipt, Result, storage::ProtoReceipt};
use prost::{Message, encoding};
use serde::Deserialize;
use std::collections::BTreeMap;
use uuid::Uuid;

#[derive(Clone, PartialEq, Message)]
struct ClusterLease {
    #[prost(uint32, tag = "1")]
    schema: u32,
    #[prost(message, optional, tag = "2")]
    epoch: Option<ProtoReceipt>,
    #[prost(string, tag = "3")]
    node: String,
    #[prost(bytes = "vec", tag = "4")]
    nonce: Vec<u8>,
    #[prost(message, optional, tag = "5")]
    directory: Option<ProtoReceipt>,
}

#[derive(Clone, PartialEq, Message)]
struct MembershipDirectory {
    #[prost(uint32, tag = "1")]
    schema: u32,
    #[prost(message, optional, tag = "2")]
    version: Option<ProtoReceipt>,
    #[prost(message, repeated, tag = "3")]
    members: Vec<DirectoryMember>,
}

#[derive(Clone, PartialEq, Message)]
struct DirectoryMember {
    #[prost(bytes = "vec", tag = "1")]
    id: Vec<u8>,
    #[prost(string, optional, tag = "2")]
    address: Option<String>,
    #[prost(bool, optional, tag = "3")]
    voter: Option<bool>,
}

fn is_legacy(bytes: &[u8]) -> bool {
    bytes.iter().find(|b| !b.is_ascii_whitespace()) == Some(&b'{')
}

fn invalid(reason: &str) -> Error {
    Error::Invalid(format!("cluster state: {reason}"))
}

fn decode_error(err: prost::DecodeError) -> Error {
    invalid(&err.to_string())
}

fn receipt(value: Option<ProtoReceipt>) -> Result<Receipt> {
    value.ok_or_else(|| invalid("missing receipt"))?.try_into()
}

pub(super) fn encode_lease(lease: &Lease) -> Vec<u8> {
    ClusterLease {
        schema: 1,
        epoch: Some(lease.epoch.into()),
        node: lease.node.clone(),
        nonce: lease.nonce.as_bytes().to_vec(),
        directory: lease.directory.map(Into::into),
    }
    .encode_to_vec()
}

pub(super) fn decode_lease(bytes: &[u8]) -> Result<Lease> {
    if is_legacy(bytes) {
        return serde_json::from_slice(bytes).map_err(|e| invalid(&e.to_string()));
    }
    let lease = ClusterLease::decode(bytes).map_err(decode_error)?;
    if lease.schema != 1 {
        return Err(invalid("unknown lease schema"));
    }
    Ok(Lease {
        epoch: receipt(lease.epoch)?,
        node: lease.node,
        nonce: Uuid::from_slice(&lease.nonce).map_err(|_| invalid("invalid lease nonce"))?,
        directory: lease.directory.map(Receipt::try_from).transpose()?,
    })
}

pub(super) fn encode_directory(directory: &ClusterDirectory) -> Vec<u8> {
    let members = directory
        .members
        .iter()
        .map(|(id, member)| DirectoryMember {
            id: id.as_bytes().to_vec(),
            address: member.address.clone(),
            voter: Some(member.voter),
        })
        .collect();
    MembershipDirectory {
        schema: 1,
        version: Some(directory.version.into()),
        members,
    }
    .encode_to_vec()
}

pub(super) fn decode_directory(bytes: &[u8]) -> Result<ClusterDirectory> {
    if is_legacy(bytes) {
        #[derive(Deserialize)]
        struct LegacySnapshot {
            schema: u32,
            #[serde(flatten)]
            directory: ClusterDirectory,
        }
        let snapshot: LegacySnapshot =
            serde_json::from_slice(bytes).map_err(|e| invalid(&e.to_string()))?;
        if snapshot.schema != 1 {
            return Err(invalid("unexpected directory schema"));
        }
        return Ok(snapshot.directory);
    }
    // Repeated zero-length messages fit by the million within the object-size
    // budget. Bound the generated decoder's allocations before building its Vec.
    let mut remaining = bytes;
    let mut count = 0;
    while !remaining.is_empty() {
        let (tag, wire_type) = encoding::decode_key(&mut remaining).map_err(decode_error)?;
        if tag == 3 {
            count += 1;
            if count > MAX_MEMBERS {
                return Err(invalid("too many directory members"));
            }
        }
        encoding::skip_field(wire_type, tag, &mut remaining, Default::default())
            .map_err(decode_error)?;
    }
    let directory = MembershipDirectory::decode(bytes).map_err(decode_error)?;
    if directory.schema != 1 {
        return Err(invalid("unexpected directory schema"));
    }
    let mut members = BTreeMap::new();
    for item in directory.members {
        let id = Uuid::from_slice(&item.id).map_err(|_| invalid("malformed member UUID"))?;
        let member = ClusterMember {
            address: item.address,
            voter: item.voter.ok_or_else(|| invalid("missing voter flag"))?,
        };
        if members.insert(id, member).is_some() {
            return Err(invalid("duplicate directory member"));
        }
    }
    Ok(ClusterDirectory {
        version: receipt(directory.version)?,
        members,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn malformed_protobuf_roles_and_ambiguous_members_are_rejected() {
        let receipt = Receipt {
            revision: 1,
            id: Uuid::new_v4(),
        };
        let member = DirectoryMember {
            id: Uuid::new_v4().as_bytes().to_vec(),
            voter: Some(true),
            address: None,
        };
        let mut snapshot = MembershipDirectory {
            schema: 1,
            version: Some(receipt.into()),
            members: vec![member.clone(), member],
        };
        assert!(decode_directory(&snapshot.encode_to_vec()).is_err());
        snapshot.members.pop();
        snapshot.members[0].voter = None;
        assert!(decode_directory(&snapshot.encode_to_vec()).is_err());
        snapshot.members[0].voter = Some(false);
        snapshot.schema = 2;
        assert!(decode_directory(&snapshot.encode_to_vec()).is_err());
        let repeated = [0x1a, 0].repeat(MAX_MEMBERS + 1);
        assert!(
            matches!(decode_directory(&repeated),Err(Error::Invalid(reason)) if reason.contains("too many"))
        );
    }

    #[test]
    fn lease_without_directory_supports_legacy_and_fails_closed_on_damaged_protobuf() {
        let original = br#"{"epoch":{"revision":1,"id":"aaaaaaaa-aaaa-4aaa-aaaa-aaaaaaaaaaaa"},"node":"https://one.test/","nonce":"bbbbbbbb-bbbb-4bbb-bbbb-bbbbbbbbbbbb"}"#;
        let old = Lease::decode(original).unwrap();
        assert_eq!(old.directory, None);
        let current = encode_lease(&old);
        assert!(Lease::decode(&current).unwrap() == old);
        let mut wire = ClusterLease::decode(current.as_slice()).unwrap();
        wire.nonce = vec![0; 16];
        assert!(Lease::decode(&wire.encode_to_vec()).is_err());
        wire.nonce = old.nonce.as_bytes().to_vec();
        wire.schema = 2;
        assert!(Lease::decode(&wire.encode_to_vec()).is_err());
    }
}
