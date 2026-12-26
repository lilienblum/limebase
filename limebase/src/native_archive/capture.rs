//! Capture under the writer's transaction barrier. Object I/O and hashing the checkpoint
//! happen after the caller releases that barrier.
use super::{NativeTip, Receipt};
use anyhow::{Result, ensure};
use bytes::Bytes;
use digest_io::IoWrapper;
use sha2::{Digest, Sha256};
use std::fs::File;
use std::io::{self, Read, Write};
use std::path::Path;
use std::sync::Arc;
use tempfile::TempDir;
use turso::core::mvcc::replication::{MvccLogCursor, MvccLogRead};

const READ_BUDGET: usize = 4 * 1024 * 1024;

pub(crate) enum TailCapture {
    CaughtUp,
    CheckpointRequired,
    Captured(Box<Capture>),
}

#[derive(Clone)]
pub(crate) struct Capture {
    pub(super) payload: Payload,
    pub(crate) roots: Vec<u32>,
    pub(super) after: Option<MvccLogCursor>,
    pub(super) end: MvccLogCursor,
    pub(super) receipt: Option<Receipt>,
}

impl Capture {
    /// A joining replica can use the shared seed while its successor still fits
    /// the native replay window. Checking the cursor reads only a frame header.
    pub(crate) fn reusable_seed(
        &self,
        conn: &turso::Connection,
        previous: Option<&NativeTip>,
        log_bytes: u64,
    ) -> Result<bool> {
        let floor = previous.and_then(NativeTip::receipt);
        if log_bytes > super::MAX_REPLAY
            || floor.is_some_and(|r| self.receipt.is_none_or(|s| s.revision < r.revision))
        {
            return Ok(false);
        }
        Ok(match conn.read_mvcc_replication_log(&self.end, 0)? {
            MvccLogRead::Batch { .. } => true,
            MvccLogRead::LimitExceeded { required_bytes } => required_bytes <= READ_BUDGET as u64,
            _ => false,
        })
    }
}

pub(super) const CAPTURE_FILE: &str = "payload";

#[derive(Clone)]
pub(super) enum Payload {
    Bytes(Bytes),
    Staged(Arc<Staged>),
}

pub(super) struct Staged {
    pub(super) directory: TempDir,
    digest: tokio::sync::OnceCell<(u64, [u8; 32])>,
}

impl Payload {
    pub(super) fn staged(directory: TempDir) -> Self {
        Self::Staged(Arc::new(Staged {
            directory,
            digest: Default::default(),
        }))
    }

    pub(super) async fn digest(&self) -> Result<(u64, [u8; 32])> {
        match self {
            Self::Bytes(bytes) => Ok((bytes.len() as u64, Sha256::digest(bytes).into())),
            Self::Staged(stage) => {
                let digest = stage
                    .digest
                    .get_or_try_init(|| async {
                        let mut file = File::open(stage.directory.path().join(CAPTURE_FILE))?;
                        tokio::task::spawn_blocking(move || -> io::Result<_> {
                            let mut hash = IoWrapper(Sha256::new());
                            let size = io::copy(&mut file, &mut hash)?;
                            Ok((size, hash.0.finalize().into()))
                        })
                        .await?
                    })
                    .await?;
                Ok(*digest)
            }
        }
    }

    pub(super) fn into_reader(self) -> io::Result<Box<dyn tokio::io::AsyncRead + Unpin + Send>> {
        match self {
            Self::Bytes(bytes) => Ok(Box::new(io::Cursor::new(bytes))),
            Self::Staged(stage) => Ok(Box::new(tokio::fs::File::from_std(File::open(
                stage.directory.path().join(CAPTURE_FILE),
            )?))),
        }
    }
}

/// An unpublishable checkpoint until a clone or a pinned copy finishes.
pub(crate) struct Checkpoint {
    directory: TempDir,
    source: Option<File>,
    pub(crate) end: MvccLogCursor,
    receipt: Option<Receipt>,
    pub(crate) size: u64,
}

impl Checkpoint {
    pub(crate) fn needs_copy(&self) -> bool {
        self.source.is_some()
    }

    // The exclusive engine callback and the SQL pin cannot overlap. The
    // primary's admission barrier spans the handoff. Only accept the exact
    // empty generation under the new pin, then verify its identity again
    // before releasing that pin. A descriptor by itself is never a snapshot.
    pub(crate) fn check_generation(
        &self,
        conn: &turso::Connection,
        allow_writes: bool,
    ) -> Result<()> {
        let valid = match conn.read_mvcc_replication_log(&self.end, 0)? {
            MvccLogRead::Batch { end, bytes } => end == self.end && bytes.is_empty(),
            MvccLogRead::LimitExceeded { .. } => allow_writes,
            _ => false,
        };
        ensure!(valid, "checkpoint generation changed during native copy");
        Ok(())
    }

    pub(crate) async fn copy(
        mut self,
        log: File,
        pressure: tokio::sync::oneshot::Sender<()>,
    ) -> Result<Self> {
        let mut source = self.source.take().expect("missing checkpoint source");
        let (cancel, receiver) = tokio::sync::oneshot::channel::<()>();
        // Keep only one bounded chunk in flight after cancellation. The
        // directory belongs to this worker until it has stopped writing.
        let copied = tokio::task::spawn_blocking(move || -> Result<Self> {
            let mut output =
                crate::native_file::create_private(&self.directory.path().join(CAPTURE_FILE))?;
            let mut buffer = vec![0; 1024 * 1024];
            let mut remaining = self.size;
            let mut pressure = Some(pressure);
            while remaining > 0 {
                ensure!(!cancel.is_closed(), "native checkpoint copy cancelled");
                // The pin excludes checkpoints. Ask the caller to slow new
                // writers once, without discarding work already copied.
                if pressure.is_some() && log.metadata()?.len() > 2 * super::MAX_REPLAY {
                    let _ = pressure.take().unwrap().send(());
                }
                let n = remaining.min(buffer.len() as u64) as usize;
                source.read_exact(&mut buffer[..n])?;
                output.write_all(&buffer[..n])?;
                remaining -= n as u64;
                // On Linux a large dirty copy can stall unrelated commit
                // flushes during writeback. Drain the scratch file in batches.
                // This runs on the blocking worker, outside the writer barrier.
                #[cfg(target_os = "linux")]
                if (self.size - remaining).is_multiple_of(16 * 1024 * 1024) {
                    output.sync_data()?;
                }
            }
            ensure!(
                source.metadata()?.len() == self.size,
                "checkpoint size changed during copy"
            );
            Ok(self)
        })
        .await?;
        drop(receiver);
        copied
    }

    pub(crate) fn finish(self, roots: Vec<u32>) -> Result<Capture> {
        ensure!(
            self.source.is_none()
                && self.directory.path().join(CAPTURE_FILE).metadata()?.len() == self.size,
            "incomplete native checkpoint copy"
        );
        Ok(Capture {
            roots,
            payload: Payload::staged(self.directory),
            after: None,
            end: self.end,
            receipt: self.receipt,
        })
    }
}

/// The caller owns the primary admission barrier through the checkpoint,
/// generation capture and acquisition of any required SQL read transaction.
pub(crate) fn start_checkpoint(
    conn: &turso::Connection,
    database_path: &Path,
    scratch: &Path,
    head: Option<Receipt>,
    force_copy: bool,
) -> Result<Checkpoint> {
    let directory = tempfile::tempdir_in(scratch)?;
    let target = directory.path().join(CAPTURE_FILE);
    let source = File::open(database_path)?;
    let size = source.metadata()?.len();
    let (end, cloned) = conn.with_mvcc_replication_snapshot(|cursor| {
        let cloned = !force_copy
            && crate::native_file::clone_open(&source, &target)
                .map_err(|e| turso::core::LimboError::InternalError(e.to_string()))?;
        Ok((cursor.clone(), cloned))
    })?;
    Ok(Checkpoint {
        directory,
        source: (!cloned).then_some(source),
        end,
        receipt: head,
        size,
    })
}

#[cfg(test)]
pub(crate) fn capture_checkpoint(
    conn: &turso::Connection,
    database_path: &Path,
    scratch: &Path,
    head: Option<Receipt>,
) -> Result<Capture> {
    let directory = tempfile::tempdir_in(scratch)?;
    let target = directory.path().join(CAPTURE_FILE);
    let end = conn.with_mvcc_replication_snapshot(|cursor| {
        File::open(database_path)
            .and_then(|source| crate::native_file::clone_or_copy(source, &target))
            .map_err(|e| turso::core::LimboError::InternalError(e.to_string()))?;
        Ok(cursor.clone())
    })?;
    Ok(Capture {
        roots: Vec::new(),
        payload: Payload::staged(directory),
        after: None,
        end,
        receipt: head,
    })
}

/// Associate a receipt only after reaching the durable tip under the caller's
/// transaction barrier. A read that ends at the byte budget may be mid-backlog.
pub(crate) fn capture_tail(
    conn: &turso::Connection,
    previous: &NativeTip,
    scratch: &Path,
    head: Option<Receipt>,
) -> Result<TailCapture> {
    let after = previous.cursor()?;
    let mut cursor = after.clone();
    let mut first = None;
    let mut stage: Option<(TempDir, File)> = None;
    loop {
        match conn.read_mvcc_replication_log(&cursor, READ_BUDGET)? {
            MvccLogRead::Unsynced { tail_bytes } => {
                anyhow::bail!("{tail_bytes} unflushed bytes at native backup boundary")
            }
            MvccLogRead::SnapshotRequired | MvccLogRead::LimitExceeded { .. } => {
                return Ok(TailCapture::CheckpointRequired);
            }
            MvccLogRead::Batch { end, bytes } if bytes.is_empty() => {
                ensure!(cursor == end, "empty native batch moved its cursor");
                let payload = if let Some((directory, _)) = stage {
                    Payload::staged(directory)
                } else if let Some(first) = first {
                    Payload::Bytes(first)
                } else {
                    ensure!(
                        head == previous.receipt(),
                        "native log is missing the expected commit"
                    );
                    return Ok(TailCapture::CaughtUp);
                };
                return Ok(TailCapture::Captured(Box::new(Capture {
                    roots: Vec::new(),
                    payload,
                    after: Some(after),
                    end,
                    receipt: head,
                })));
            }
            MvccLogRead::Batch { end, bytes } => {
                if end.offset > super::MAX_REPLAY {
                    return Ok(TailCapture::CheckpointRequired);
                }
                ensure!(
                    end.header == cursor.header
                        && end.checkpoint_txid == cursor.checkpoint_txid
                        && end.offset.checked_sub(cursor.offset) == Some(bytes.len() as u64),
                    "invalid native log read boundary"
                );
                if let Some((_, file)) = &mut stage {
                    file.write_all(&bytes)?;
                } else if let Some(first_batch) = first.take() {
                    // A single engine batch stays in memory. Spill only a backlog
                    // requiring multiple reads, retaining a bounded buffer.
                    let directory = tempfile::tempdir_in(scratch)?;
                    let mut file = File::create_new(directory.path().join(CAPTURE_FILE))?;
                    file.write_all(&first_batch)?;
                    file.write_all(&bytes)?;
                    stage = Some((directory, file));
                } else {
                    first = Some(Bytes::from(bytes));
                }
                cursor = end;
            }
            _ => anyhow::bail!("unsupported native replication response"),
        }
    }
}
