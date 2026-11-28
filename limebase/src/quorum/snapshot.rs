//! A Raft snapshot carries a small descriptor in memory. Its contents travel in
//! ordered bounded chunks and are staged anonymously on disk. A partial snapshot
//! can never replace the active state machine.
use super::disk::Disk;
use anyhow::{Context, Result, ensure};
use protobuf::Message as _;
use raft::eraftpb::{Message, MessageType, Snapshot};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    fs::File,
    io::{BufReader, Read, Seek, SeekFrom, Write},
    sync::{Arc, Mutex},
};
use uuid::Uuid;

pub(super) const CHUNK: usize = 256 * 1024;
const MAX_ROW: usize = super::driver::MAX_OBJECT + 65536;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct Descriptor {
    pub id: Uuid,
    pub length: u64,
    digest: [u8; 32],
}

#[derive(Clone)]
pub(super) struct Spool {
    pub descriptor: Descriptor,
    file: Arc<Mutex<File>>,
}

impl Spool {
    pub fn read_chunk(&self, offset: u64, bytes: &mut [u8]) -> Result<()> {
        let mut file = self.file.lock().unwrap();
        file.seek(SeekFrom::Start(offset))?;
        file.read_exact(bytes)?;
        Ok(())
    }

    pub fn apply(&self, mut insert: impl FnMut(&str, u64, &[u8]) -> Result<()>) -> Result<()> {
        let mut file = self.file.lock().unwrap();
        file.rewind()?;
        let mut reader = BufReader::new(&mut *file);
        let mut left = self.descriptor.length;
        while left > 0 {
            let mut size = [0; 4];
            reader.read_exact(&mut size)?;
            let size = u32::from_le_bytes(size) as usize;
            ensure!(
                size <= MAX_ROW && left >= size as u64 + 4,
                "invalid snapshot row size"
            );
            let mut buf = vec![0; size];
            reader.read_exact(&mut buf)?;
            let (key, version, value): (&str, u64, &[u8]) = postcard::from_bytes(&buf)?;
            insert(key, version, value)?;
            left -= size as u64 + 4;
        }
        Ok(())
    }
}

pub(super) struct Writer {
    file: File,
    digest: Sha256,
    length: u64,
}

impl Writer {
    pub fn new() -> Result<Self> {
        Ok(Self {
            file: tempfile::tempfile()?,
            digest: Sha256::new(),
            length: 0,
        })
    }
    pub fn push(&mut self, key: &str, version: u64, value: &[u8]) -> Result<()> {
        let row = postcard::to_allocvec(&(key, version, serde_bytes::Bytes::new(value)))?;
        ensure!(row.len() <= MAX_ROW, "snapshot row too large");
        for bytes in [&(row.len() as u32).to_le_bytes()[..], &row] {
            self.file.write_all(bytes)?;
            self.digest.update(bytes);
            self.length += bytes.len() as u64;
        }
        Ok(())
    }
    pub fn finish(self) -> Spool {
        Spool {
            descriptor: Descriptor {
                id: Uuid::new_v4(),
                length: self.length,
                digest: self.digest.finalize().into(),
            },
            file: Arc::new(Mutex::new(self.file)),
        }
    }
}

pub(super) enum Export {
    Empty,
    Building,
    Ready(Box<Snapshot>, Spool),
}

#[derive(Serialize, Deserialize)]
pub(super) struct Fragment<'a> {
    #[serde(with = "serde_bytes", borrow)]
    pub message: &'a [u8],
    pub offset: u64,
    #[serde(with = "serde_bytes", borrow)]
    pub data: &'a [u8],
}

struct Receiving {
    id: Uuid,
    file: File,
    written: u64,
    digest: Sha256,
}
#[derive(Default)]
pub(super) struct Inbox(Mutex<HashMap<u64, Receiving>>);
impl Inbox {
    pub fn push(
        &self,
        bytes: &[u8],
        validate: impl FnOnce(&Message) -> Result<()>,
    ) -> Result<Option<(Message, Spool)>> {
        let fragment: Fragment = postcard::from_bytes(bytes)?;
        ensure!(
            fragment.data.len() <= CHUNK && fragment.message.len() < 8192,
            "invalid snapshot chunk"
        );
        let message: Message = super::decode(fragment.message)?;
        validate(&message)?;
        ensure!(
            message.get_msg_type() == MessageType::MsgSnapshot,
            "snapshot message required"
        );
        let descriptor: Descriptor = postcard::from_bytes(&message.get_snapshot().data)?;
        let finish = fragment
            .offset
            .checked_add(fragment.data.len() as u64)
            .context("snapshot chunk overflow")?;
        ensure!(
            finish <= descriptor.length && (!fragment.data.is_empty() || descriptor.length == 0),
            "invalid snapshot offset"
        );
        let mut pending = self.0.lock().unwrap();
        if fragment.offset == 0 {
            pending.insert(
                message.from,
                Receiving {
                    id: descriptor.id,
                    file: tempfile::tempfile()?,
                    written: 0,
                    digest: Sha256::new(),
                },
            );
        }
        let state = pending
            .get_mut(&message.from)
            .context("snapshot has no initial chunk")?;
        ensure!(
            state.id == descriptor.id && state.written == fragment.offset,
            "snapshot chunk out of sequence"
        );
        state.file.write_all(fragment.data)?;
        state.digest.update(fragment.data);
        state.written = finish;
        if finish == descriptor.length {
            let state = pending.remove(&message.from).unwrap();
            ensure!(
                <[u8; 32]>::from(state.digest.finalize()) == descriptor.digest,
                "snapshot checksum mismatch"
            );
            let spool = Spool {
                descriptor,
                file: Arc::new(Mutex::new(state.file)),
            };
            return Ok(Some((message, spool)));
        }
        Ok(None)
    }
}

pub(super) struct Outbound {
    pub message: Message,
    pub snapshot: Option<(Spool, Disk)>,
}

pub(super) async fn transfer(
    outbound: Outbound,
    client: &reqwest::Client,
    url: &str,
    token: &str,
    group: [u8; 32],
) -> Result<()> {
    let message = outbound.message.write_to_bytes()?;
    let post = |bytes: Vec<u8>| async move {
        let bytes = super::envelope(group, &bytes)?;
        client
            .post(url)
            .bearer_auth(token)
            .timeout(std::time::Duration::from_secs(2))
            .body(bytes)
            .send()
            .await?
            .error_for_status()?;
        Ok::<_, anyhow::Error>(())
    };
    if let Some((spool, disk)) = outbound.snapshot {
        let mut offset = 0;
        loop {
            let len = (spool.descriptor.length - offset).min(CHUNK as u64) as usize;
            let mut data = vec![0u8; len];
            spool.read_chunk(offset, &mut data)?;
            let chunk = postcard::to_allocvec(&Fragment {
                message: &message,
                offset,
                data: &data,
            })?;
            let mut bytes = Vec::with_capacity(chunk.len() + 1);
            bytes.push(1);
            bytes.extend_from_slice(&chunk);
            post(bytes).await?;
            disk.snapshot_progress(outbound.message.to);
            offset += len as u64;
            if offset == spool.descriptor.length {
                break;
            }
        }
    } else {
        let mut bytes = Vec::with_capacity(message.len() + 1);
        bytes.push(0);
        bytes.extend_from_slice(&message);
        post(bytes).await?;
    }
    Ok(())
}

pub(super) fn queued(msg: Message, disk: &Disk) -> Result<Outbound> {
    let snapshot = if msg.get_msg_type() == MessageType::MsgSnapshot {
        Some((disk.spool(&msg.get_snapshot().data)?, disk.clone()))
    } else {
        None
    };
    Ok(Outbound {
        message: msg,
        snapshot,
    })
}

#[cfg(test)]
mod tests;
