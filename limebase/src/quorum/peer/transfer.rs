//! Each sender can stage one anonymous snapshot file at a voter. Individual chunk
//! acknowledgments bound memory and give a large transfer a per-request deadline.
use super::{Peer, Rpc, SnapshotFile, TypeConfig};
use anyhow::{Context, Result, ensure};
use openraft::{
    Snapshot, StorageError,
    errors::StreamingError,
    network::RPCOption,
    raft::SnapshotResponse,
    type_config::TypeConfigExt,
    type_config::alias::{SnapshotMetaOf, SnapshotOf, VoteOf},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{collections::HashMap, io, sync::Mutex, time::Duration};
use tokio::{
    fs::File,
    io::AsyncWriteExt,
    sync::{mpsc, oneshot},
};
use uuid::Uuid;

pub(super) const CHUNK_BYTES: usize = 256 * 1024;
const MAX_IDLE: Duration = Duration::from_secs(60);
type Received = (VoteOf<TypeConfig>, SnapshotOf<TypeConfig, SnapshotFile>);

#[derive(Serialize, Deserialize)]
pub(super) struct Start {
    id: Uuid,
    pub(super) vote: VoteOf<TypeConfig>,
    meta: SnapshotMetaOf<TypeConfig>,
    length: u64,
}

#[derive(Serialize, Deserialize)]
pub(super) struct Chunk {
    id: Uuid,
    offset: u64,
    #[serde(with = "serde_bytes")]
    data: Vec<u8>,
    digest: Option<[u8; 32]>,
}

type Fragment = (Chunk, oneshot::Sender<Result<Option<Received>>>);

#[derive(Default)]
pub(in crate::quorum) struct Inbox {
    sessions: Mutex<HashMap<u64, (Uuid, mpsc::Sender<Fragment>)>>,
}

impl Inbox {
    pub(super) async fn start(&self, from: u64, start: Start) -> Result<()> {
        let mut file = File::from_std(tokio::task::spawn_blocking(tempfile::tempfile).await??);
        let (tx, mut rx) = mpsc::channel::<Fragment>(1);
        // Replacing a transfer drops its only sender. A lost connection or abort
        // never leaves an anonymous file open indefinitely.
        self.sessions.lock().unwrap().insert(from, (start.id, tx));
        tokio::spawn(async move {
            let mut written = 0u64;
            let mut hash = Sha256::new();
            while let Ok(Some((chunk, reply))) = tokio::time::timeout(MAX_IDLE, rx.recv()).await {
                let result = async {
                    ensure!(chunk.offset == written, "snapshot chunk out of sequence");
                    let end = written
                        .checked_add(chunk.data.len() as u64)
                        .context("snapshot length overflow")?;
                    ensure!(
                        chunk.data.len() <= CHUNK_BYTES && end <= start.length,
                        "invalid snapshot chunk length"
                    );
                    ensure!(
                        chunk.digest.is_some() == (end == start.length),
                        "missing or premature snapshot digest"
                    );
                    ensure!(
                        !chunk.data.is_empty() || start.length == 0,
                        "empty snapshot chunk"
                    );
                    file.write_all(&chunk.data).await?;
                    hash.update(&chunk.data);
                    written = end;
                    if let Some(expected) = chunk.digest {
                        ensure!(
                            <[u8; 32]>::from(hash.finalize_reset()) == expected,
                            "snapshot transfer checksum mismatch"
                        );
                        file.flush().await?;
                        return Ok(true);
                    }
                    Ok::<_, anyhow::Error>(false)
                }
                .await;
                match result {
                    Ok(false) => {
                        if reply.send(Ok(None)).is_err() {
                            return;
                        }
                    }
                    Ok(true) => {
                        let snapshot = Snapshot {
                            meta: start.meta,
                            snapshot: SnapshotFile::new(file.into_std().await),
                        };
                        let _ = reply.send(Ok(Some((start.vote, snapshot))));
                        return;
                    }
                    Err(err) => {
                        let _ = reply.send(Err(err));
                        return;
                    }
                }
            }
        });
        Ok(())
    }

    pub(super) async fn push(&self, from: u64, chunk: Chunk) -> Result<Option<Received>> {
        let (tx, rx) = oneshot::channel();
        {
            let mut sessions = self.sessions.lock().unwrap();
            let (id, queue) = sessions.get(&from).context("missing snapshot start")?;
            ensure!(chunk.id == *id, "wrong snapshot transfer");
            let last = chunk.digest.is_some();
            queue
                .try_send((chunk, tx))
                .map_err(|_| anyhow::anyhow!("snapshot receiver busy or expired"))?;
            if last {
                sessions.remove(&from);
            }
        }
        rx.await.context("snapshot receiver stopped")?
    }

    pub(super) fn abort(&self, from: u64, id: Uuid) {
        let mut sessions = self.sessions.lock().unwrap();
        if sessions.get(&from).is_some_and(|s| s.0 == id) {
            sessions.remove(&from);
        }
    }
}

// OpenRaft may cancel explicitly or drop full_snapshot() at an await point. Send an
// ID-scoped, best-effort abort in either case. The receiver's idle deadline covers
// network failures and reordered abort/start requests.
struct AbortOnDrop<'a> {
    peer: &'a Peer,
    id: Option<Uuid>,
    ttl: Duration,
}

impl Drop for AbortOnDrop<'_> {
    fn drop(&mut self) {
        if let Some(id) = self.id.take() {
            self.peer
                .network
                .retention
                .finish(self.peer.target, id, false);
            let peer = self.peer.clone();
            let ttl = self.ttl.min(Duration::from_secs(2));
            tokio::spawn(async move {
                let _ = peer.call::<()>(Rpc::Abort(id), ttl).await;
            });
        }
    }
}

impl Peer {
    pub(super) async fn send_snapshot(
        &self,
        vote: VoteOf<TypeConfig>,
        snapshot: SnapshotOf<TypeConfig, SnapshotFile>,
        option: RPCOption,
    ) -> Result<SnapshotResponse<TypeConfig>, StreamingError<TypeConfig>> {
        let id = Uuid::new_v4();
        let ttl = option.soft_ttl();
        let chunk_size = option
            .snapshot_chunk_size()
            .unwrap_or(CHUNK_BYTES)
            .clamp(1, CHUNK_BYTES);
        let signature = snapshot.meta.signature();
        let read_error = |err: io::Error| {
            StorageError::<TypeConfig>::read_snapshot(
                Some(signature.clone()),
                TypeConfig::err_from_error(&err),
            )
        };
        let through = snapshot.meta.last_log_id.map_or(0, |log| log.index);
        if !self
            .network
            .retention
            .begin(self.target, id, vote.leader_id.term, through)
        {
            return Err(openraft::errors::Unreachable::from_string(
                "snapshot replay suffix superseded",
            )
            .into());
        }
        let mut guard = AbortOnDrop {
            peer: self,
            id: Some(id),
            ttl,
        };
        let length = snapshot.snapshot.len().await.map_err(read_error)?;
        let start = Start {
            id,
            vote,
            meta: snapshot.meta,
            length,
        };
        self.call::<()>(Rpc::Start(start), ttl).await?;
        let mut offset = 0;
        let mut hash = Sha256::new();
        loop {
            let count = (length - offset).min(chunk_size as u64) as usize;
            let data = snapshot
                .snapshot
                .read_chunk(offset, count)
                .await
                .map_err(read_error)?;
            let end = offset + count as u64;
            hash.update(&data);
            let digest = (end == length).then(|| hash.finalize_reset().into());
            let response: Option<SnapshotResponse<TypeConfig>> = self
                .call(
                    Rpc::Chunk(Chunk {
                        id,
                        offset,
                        data,
                        digest,
                    }),
                    ttl,
                )
                .await?;
            match (response, end == length) {
                (Some(installed), true) => {
                    self.network
                        .retention
                        .finish(self.target, id, installed.vote == vote);
                    guard.id = None;
                    return Ok(installed);
                }
                (None, false) => offset = end,
                _ => {
                    return Err(openraft::errors::Unreachable::from_string(
                        "invalid snapshot acknowledgment",
                    )
                    .into());
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn start(inbox: &Inbox) -> Result<Uuid> {
        let id = Uuid::new_v4();
        inbox
            .start(
                2,
                Start {
                    id,
                    vote: openraft::Vote::new_committed(5, 2),
                    meta: Default::default(),
                    length: 3,
                },
            )
            .await?;
        Ok(id)
    }

    fn chunk(id: Uuid, offset: u64, data: &[u8], last: bool) -> Chunk {
        Chunk {
            id,
            offset,
            data: data.to_vec(),
            digest: last.then(|| Sha256::digest(b"abc").into()),
        }
    }

    #[tokio::test]
    async fn partial_corrupt_and_replaced_transfers_never_complete() -> Result<()> {
        let inbox = Inbox::default();
        let old = start(&inbox).await?;
        assert!(inbox.push(2, chunk(old, 0, b"a", false)).await?.is_none());
        let current = start(&inbox).await?;
        inbox.abort(2, old);
        assert!(inbox.push(2, chunk(old, 1, b"bc", true)).await.is_err());
        assert!(inbox.push(2, chunk(current, 2, b"c", true)).await.is_err());
        let corrupt = start(&inbox).await?;
        assert!(
            inbox
                .push(2, chunk(corrupt, 0, b"abd", true))
                .await
                .is_err()
        );
        let id = start(&inbox).await?;
        assert!(inbox.push(2, chunk(id, 0, b"ab", false)).await?.is_none());
        let (_, snapshot) = inbox
            .push(2, chunk(id, 2, b"c", true))
            .await?
            .context("snapshot missing")?;
        assert_eq!(snapshot.snapshot.read_chunk(0, 3).await?, b"abc");
        Ok(())
    }
}
