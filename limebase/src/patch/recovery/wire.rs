use crate::storage::ProtoReceipt;
use bytes::Bytes;

#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct SignedIndex {
    #[prost(uint32, tag = "1")]
    pub version: u32,
    #[prost(bytes = "bytes", tag = "2")]
    pub body: Bytes,
    #[prost(bytes = "bytes", tag = "3")]
    pub mac: Bytes,
}

impl SignedIndex {
    pub(crate) const VERSION: u32 = 1;
}

#[derive(Clone, PartialEq, prost::Message)]
pub(super) struct Root {
    #[prost(message, optional, tag = "1")]
    pub checkpoint: Option<ProtoReceipt>,
    #[prost(message, optional, tag = "2")]
    pub tip: Option<ProtoReceipt>,
    #[prost(uint64, tag = "3")]
    pub preserved: u64,
    #[prost(uint64, tag = "4")]
    pub len: u64,
    #[prost(message, optional, tag = "5")]
    pub inline_extents: Option<Columns>,
    #[prost(message, repeated, tag = "6")]
    pub blocks: Vec<BlockRef>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub(super) struct Columns {
    #[prost(uint64, repeated, tag = "1")]
    pub index: Vec<u64>,
    #[prost(uint64, repeated, tag = "2")]
    pub revision: Vec<u64>,
    #[prost(bytes = "vec", tag = "3")]
    pub uuids: Vec<u8>,
    #[prost(uint64, repeated, tag = "4")]
    pub offset: Vec<u64>,
    #[prost(uint64, repeated, tag = "5")]
    pub visible: Vec<u64>,
    #[prost(bytes = "vec", tag = "6")]
    pub hashes: Vec<u8>,
    #[prost(bool, repeated, tag = "7")]
    pub inline_payload: Vec<bool>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub(super) struct BlockRef {
    #[prost(uint64, tag = "1")]
    pub group: u64,
    #[prost(uint32, tag = "2")]
    pub count: u32,
    #[prost(bytes = "bytes", tag = "3")]
    pub pack_digest: Bytes,
    #[prost(uint64, tag = "4")]
    pub offset: u64,
    #[prost(uint32, tag = "5")]
    pub size: u32,
    #[prost(bytes = "bytes", tag = "6")]
    pub block_digest: Bytes,
}
