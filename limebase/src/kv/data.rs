//! Typed plaintext carried inside each authenticated RocksDB value. Collections
//! are framed binary records, so names and members can contain arbitrary bytes.
use super::*;
use std::collections::{BTreeMap, BTreeSet, VecDeque};

pub(super) enum Data {
    String(Vec<u8>),
    List(VecDeque<Vec<u8>>),
    Hash(BTreeMap<Vec<u8>, Vec<u8>>),
    Set(BTreeSet<Vec<u8>>),
    SortedSet(BTreeMap<Vec<u8>, f64>),
}

pub(super) fn frame(data: &[u8], out: &mut Vec<u8>) -> Result<()> {
    out.extend(u32::try_from(data.len())?.to_be_bytes());
    out.extend_from_slice(data);
    Ok(())
}

pub(super) fn next_frame<'a>(input: &mut &'a [u8]) -> Result<&'a [u8]> {
    let size = input.split_off(..4).context("truncated KV frame length")?;
    input
        .split_off(..u32::from_be_bytes(size.try_into()?) as usize)
        .context("truncated KV frame data")
}

impl Data {
    pub(super) fn encode(&self, out: &mut Vec<u8>) -> Result<()> {
        match self {
            Self::String(value) => {
                out.push(0);
                out.extend_from_slice(value);
            }
            Self::List(values) => {
                out.push(1);
                for value in values {
                    frame(value, out)?;
                }
            }
            Self::Hash(entries) => {
                out.push(2);
                for (key, value) in entries {
                    frame(key, out)?;
                    frame(value, out)?;
                }
            }
            Self::Set(values) => {
                out.push(3);
                for value in values {
                    frame(value, out)?;
                }
            }
            Self::SortedSet(entries) => {
                out.push(4);
                for (key, score) in entries {
                    frame(key, out)?;
                    out.extend(score.to_be_bytes());
                }
            }
        }
        Ok(())
    }

    pub(super) fn decode(raw: &[u8]) -> Result<Self> {
        let (&tag, mut data) = raw.split_first().context("missing KV type tag")?;
        match tag {
            0 => Ok(Self::String(data.to_vec())),
            1 => {
                let mut list = VecDeque::new();
                while !data.is_empty() {
                    list.push_back(next_frame(&mut data)?.to_vec());
                }
                Ok(Self::List(list))
            }
            2 => {
                let mut map = BTreeMap::new();
                while !data.is_empty() {
                    let key = next_frame(&mut data)?.to_vec();
                    let value = next_frame(&mut data)?.to_vec();
                    map.insert(key, value);
                }
                Ok(Self::Hash(map))
            }
            3 => {
                let mut set = BTreeSet::new();
                while !data.is_empty() {
                    set.insert(next_frame(&mut data)?.to_vec());
                }
                Ok(Self::Set(set))
            }
            4 => {
                let mut map = BTreeMap::new();
                while !data.is_empty() {
                    let key = next_frame(&mut data)?.to_vec();
                    let bytes = data.split_off(..8).context("truncated sorted set score")?;
                    let score = f64::from_be_bytes(bytes.try_into()?);
                    ensure!(!score.is_nan(), "invalid sorted set score");
                    map.insert(key, score);
                }
                Ok(Self::SortedSet(map))
            }
            _ => bail!("invalid KV record type"),
        }
    }
}
