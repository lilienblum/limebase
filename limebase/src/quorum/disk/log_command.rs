use super::*;
use serde::{Deserialize, Deserializer, Serializer};
use std::fmt;

// OpenRaft prefetches by entry count. A pinned read table keeps the exact
// command accessible across compaction or truncation without holding its bytes.
#[derive(Clone)]
pub(in crate::quorum) enum LogCommand {
    Inline(Command),
    Stored {
        table: Arc<redb::ReadOnlyTable<u64, &'static [u8]>>,
        index: u64,
        bytes: usize,
    },
}

impl LogCommand {
    pub(super) fn bytes(&self) -> usize {
        match self {
            Self::Inline(command) => command.payload_bytes(),
            Self::Stored { bytes, .. } => *bytes,
        }
    }

    pub(super) fn resolve(self) -> Result<Command> {
        match self {
            Self::Inline(command) => Ok(command),
            Self::Stored {
                table,
                index,
                bytes,
            } => {
                let value = table.get(index)?.context("missing Raft log body")?;
                ensure!(
                    value.value().len() == bytes,
                    "incorrect Raft log body length"
                );
                Ok(postcard::from_bytes(value.value())?)
            }
        }
    }
}

// The peer protocol always carries the full command. A disk reference can
// only be constructed by a local log reader using its own redb read view.
impl Serialize for LogCommand {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Inline(cmd) => cmd.serialize(serializer),
            stored => stored
                .clone()
                .resolve()
                .map_err(serde::ser::Error::custom)?
                .serialize(serializer),
        }
    }
}

impl<'de> Deserialize<'de> for LogCommand {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Command::deserialize(deserializer).map(Self::Inline)
    }
}

impl fmt::Display for LogCommand {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Inline(cmd) => cmd.fmt(f),
            Self::Stored { index, .. } => write!(f, "stored command {index}"),
        }
    }
}
impl fmt::Debug for LogCommand {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}
