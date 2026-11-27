// Wire definitions mirror limebase/proto/commit.proto. Keep the storage schema
// independent of Rust's in-memory types.
use super::{Payload, RangeMap, Record};
use crate::{Error, Receipt, Result, patch::Patch};
use bytes::Bytes;
use prost::Message;
use uuid::Uuid;

#[derive(Clone, PartialEq, Message)]
struct Commit {
    #[prost(message, optional, tag = "2")]
    receipt: Option<ProtoReceipt>,
    #[prost(bytes = "bytes", tag = "3")]
    sha256: Bytes,
    #[prost(message, optional, tag = "7")]
    epoch: Option<ProtoReceipt>,
    #[prost(message, optional, tag = "8")]
    cluster_epoch: Option<ProtoReceipt>,
    #[prost(oneof = "WirePayload", tags = "10, 11")]
    payload: Option<WirePayload>,
}

#[derive(Clone, PartialEq, Message)]
pub(crate) struct ProtoReceipt {
    #[prost(uint64, tag = "1")]
    revision: u64,
    #[prost(bytes = "vec", tag = "2")]
    id: Vec<u8>,
}

#[derive(Clone, PartialEq, prost::Oneof)]
enum WirePayload {
    #[prost(message, tag = "10")]
    Checkpoint(Checkpoint),
    #[prost(message, tag = "11")]
    Patch(WirePatch),
}

#[derive(Clone, PartialEq, Message)]
struct Checkpoint {
    #[prost(message, optional, tag = "1")]
    index: Option<Index>,
}

#[derive(Clone, PartialEq, Message)]
struct Index {
    #[prost(uint64, tag = "1")]
    len: u64,
    #[prost(bytes = "bytes", tag = "2")]
    mac: Bytes,
    #[prost(bytes = "bytes", optional, tag = "3")]
    inline_hashes: Option<Bytes>,
    #[prost(bytes = "bytes", optional, tag = "4")]
    block_hashes: Option<Bytes>,
}

#[derive(Clone, PartialEq, Message)]
struct WirePatch {
    #[prost(message, optional, tag = "1")]
    parent: Option<ProtoReceipt>,
    #[prost(uint64, tag = "2")]
    preserved: u64,
    #[prost(uint64, tag = "3")]
    len: u64,
    #[prost(uint64, repeated, tag = "4")]
    indices: Vec<u64>,
    #[prost(bytes = "bytes", tag = "5")]
    hashes: Bytes,
    #[prost(bytes = "bytes", tag = "6")]
    mac: Bytes,
    #[prost(bytes = "bytes", optional, tag = "7")]
    inline_payload: Option<Bytes>,
}

impl From<Receipt> for ProtoReceipt {
    fn from(receipt: Receipt) -> Self {
        Self {
            revision: receipt.revision,
            id: receipt.id.as_bytes().to_vec(),
        }
    }
}

impl TryFrom<ProtoReceipt> for Receipt {
    type Error = Error;

    fn try_from(wire: ProtoReceipt) -> Result<Self> {
        let id = Uuid::from_slice(&wire.id)
            .map_err(|_| Error::Invalid("invalid Protobuf receipt UUID".into()))?;
        Ok(Self {
            revision: wire.revision,
            id,
        })
    }
}

fn required(wire: Option<ProtoReceipt>) -> Result<Receipt> {
    wire.ok_or_else(|| invalid("missing receipt"))?.try_into()
}

fn invalid(reason: &str) -> Error {
    Error::Invalid(format!("invalid Protobuf commit: {reason}"))
}

impl TryFrom<&RangeMap> for Index {
    type Error = Error;

    fn try_from(map: &RangeMap) -> Result<Self> {
        if map.hashes.is_empty() == map.blocks.is_empty() {
            return Err(invalid("checkpoint must name exactly one index layout"));
        }
        Ok(Self {
            len: map.len,
            mac: map.mac.clone(),
            inline_hashes: (!map.hashes.is_empty()).then(|| map.hashes.clone()),
            block_hashes: (!map.blocks.is_empty()).then(|| map.blocks.clone()),
        })
    }
}

impl TryFrom<Index> for RangeMap {
    type Error = Error;

    fn try_from(index: Index) -> Result<Self> {
        let (hashes, blocks) = match (index.inline_hashes, index.block_hashes) {
            (Some(hashes), None) if !hashes.is_empty() => (hashes, Bytes::new()),
            (None, Some(blocks)) if !blocks.is_empty() => (Bytes::new(), blocks),
            _ => return Err(invalid("checkpoint must name exactly one index layout")),
        };
        if index.mac.len() != 32
            || !hashes.len().is_multiple_of(32)
            || !blocks.len().is_multiple_of(32)
        {
            return Err(invalid("invalid checkpoint index digests"));
        }
        Ok(Self {
            len: index.len,
            hashes,
            blocks,
            mac: index.mac,
        })
    }
}

impl Record {
    pub fn encode(&self) -> Result<Vec<u8>> {
        let payload = match &self.payload {
            Payload::Checkpoint => WirePayload::Checkpoint(Checkpoint {
                index: self.ranges.as_ref().map(Index::try_from).transpose()?,
            }),
            Payload::Patch(patch) => WirePayload::Patch(WirePatch {
                parent: Some(patch.parent.into()),
                preserved: patch.preserved,
                len: patch.len,
                indices: patch.indices.clone(),
                hashes: patch.hashes.clone(),
                mac: patch.mac.clone(),
                inline_payload: patch.inline.clone(),
            }),
        };
        Ok(Commit {
            receipt: Some(self.receipt.into()),
            sha256: Bytes::copy_from_slice(&self.sha256),
            epoch: self.epoch.map(ProtoReceipt::from),
            cluster_epoch: self.cluster_epoch.map(ProtoReceipt::from),
            payload: Some(payload),
        }
        .encode_to_vec())
    }

    pub fn decode(bytes: &[u8], revision: u64) -> Result<Self> {
        let commit = Commit::decode(bytes).map_err(|err| invalid(&err.to_string()))?;
        let (payload, ranges) = match commit.payload.ok_or_else(|| invalid("missing payload"))? {
            WirePayload::Checkpoint(checkpoint) => (
                Payload::Checkpoint,
                checkpoint.index.map(RangeMap::try_from).transpose()?,
            ),
            WirePayload::Patch(patch) => (
                Payload::Patch(Patch {
                    parent: required(patch.parent)?,
                    inline: patch.inline_payload,
                    preserved: patch.preserved,
                    len: patch.len,
                    indices: patch.indices,
                    hashes: patch.hashes,
                    mac: patch.mac,
                }),
                None,
            ),
        };
        let record = Self {
            receipt: required(commit.receipt)?,
            epoch: commit.epoch.map(Receipt::try_from).transpose()?,
            cluster_epoch: commit.cluster_epoch.map(Receipt::try_from).transpose()?,
            sha256: commit
                .sha256
                .as_ref()
                .try_into()
                .map_err(|_| invalid("SHA-256 length"))?,
            payload,
            ranges,
        };
        if record.receipt.revision != revision || revision == 0 {
            return Err(Error::Invalid(format!("unexpected record at {revision}")));
        }
        record.validate_inline_payload()?;
        if let Some(epoch) = record.epoch {
            let valid =
                epoch.revision > 0 && (epoch.revision < revision || epoch == record.receipt);
            if !valid {
                return Err(Error::Invalid(format!(
                    "invalid writer epoch at revision {revision}"
                )));
            }
        }
        if let Some(cluster) = record.cluster_epoch
            && (record.epoch != Some(record.receipt)
                || cluster.revision == 0
                || cluster.id.is_nil())
        {
            return Err(Error::Invalid(format!(
                "invalid cluster grant at revision {revision}"
            )));
        }
        Ok(record)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sha2::{Digest, Sha256};

    #[test]
    fn inline_payload_requires_bounded_whole_pages_and_matching_digest() -> Result<()> {
        let parent = Receipt {
            revision: 1,
            id: Uuid::new_v4(),
        };
        let page = crate::patch::RANGE as usize;
        let slot = |bytes: Bytes, pages: usize| Record {
            receipt: Receipt {
                revision: 2,
                id: Uuid::new_v4(),
            },
            epoch: None,
            cluster_epoch: None,
            ranges: None,
            sha256: Sha256::digest(&bytes).into(),
            payload: Payload::Patch(Patch {
                parent,
                inline: Some(bytes),
                len: (pages * page) as u64,
                preserved: 0,
                indices: (0..pages as u64).collect(),
                hashes: Bytes::new(),
                mac: Bytes::new(),
            }),
        };
        for size in [0, page, Record::MAX_INLINE_BYTES] {
            let record = slot(vec![0; size].into(), size / page);
            let decoded = Record::decode(&record.encode()?, 2)?;
            assert_eq!(decoded.inline_payload(), record.inline_payload());
        }
        for (size, pages) in [
            (1, 1),
            (
                Record::MAX_INLINE_BYTES + page,
                Record::MAX_INLINE_BYTES / page + 1,
            ),
        ] {
            let record = slot(vec![0; size].into(), pages);
            assert!(Record::decode(&record.encode()?, 2).is_err());
        }
        let mut record = slot(vec![1; page].into(), 1);
        record.sha256[0] ^= 1;
        assert!(Record::decode(&record.encode()?, 2).is_err());
        Ok(())
    }

    #[test]
    fn checkpoint_root_requires_exactly_one_hash_layout() {
        let mut root = Index {
            len: 65_536,
            mac: Bytes::from_static(&[2; 32]),
            inline_hashes: None,
            block_hashes: None,
        };
        assert!(RangeMap::try_from(root.clone()).is_err());
        root.block_hashes = Some(Bytes::new());
        assert!(RangeMap::try_from(root.clone()).is_err());
        root.block_hashes = Some(Bytes::from_static(&[3; 32]));
        assert!(RangeMap::try_from(root.clone()).is_ok());
        root.inline_hashes = Some(Bytes::from_static(&[1; 32]));
        assert!(RangeMap::try_from(root).is_err());
    }
}
