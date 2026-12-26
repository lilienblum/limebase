//! The durable publication step shared by direct and archive delivery. Input
//! has already been received and verified before acquiring the installation lock.
use super::*;
use crate::native_archive::NativeHistoryConflict;
use bytes::Bytes;
use tempfile::TempDir;

pub(super) enum Incoming {
    Checkpoint(TempDir),
    Suffix(Box<dyn tokio::io::AsyncRead + Unpin + Send>),
}

impl NativeReplica {
    pub(super) async fn install(
        self: &Arc<Self>,
        archive: &NativeArchive,
        previous: Option<NativeTip>,
        tip: NativeTip,
        signed: Bytes,
        incoming: Incoming,
    ) -> Result<()> {
        let receiver = self.clone();
        let archive = archive.clone();
        let guard = self.applying.clone().lock_owned().await;
        // An async filesystem operation may outlive cancellation. This local
        // worker retains the lock through the marker and directory barriers.
        tokio::spawn(async move {
            let _guard = guard;
            ensure!(
                receiver.verified_position(&archive)? == previous,
                "replica advanced during transfer"
            );
            let engine = match incoming {
                Incoming::Checkpoint(staged) => {
                    receiver
                        .install_generation(&archive, staged, previous.as_ref(), &tip)
                        .await?
                }
                Incoming::Suffix(mut source) => {
                    let path = installed_generation(&receiver.directory, &tip);
                    let offset = previous
                        .as_ref()
                        .context("missing suffix predecessor")?
                        .manifest
                        .end
                        .offset;
                    let mut log = tokio::fs::OpenOptions::new()
                        .write(true)
                        .open(path.join(LOG_FILE))
                        .await?;
                    ensure!(
                        log.metadata().await?.len() >= offset,
                        "replica log lost its verified prefix"
                    );
                    log.seek(std::io::SeekFrom::Start(offset)).await?;
                    let size = tokio::io::copy(&mut source, &mut log).await?;
                    ensure!(
                        offset.checked_add(size) == Some(tip.manifest.end.offset),
                        "short staged native suffix"
                    );
                    log.flush().await?;
                    log.set_len(tip.manifest.end.offset).await?;
                    log.sync_all().await?;
                    io::open(&path, &tip, &archive.db.key).await?
                }
            };
            receiver.publish(&tip, &signed, engine)
        })
        .await?
    }

    async fn install_generation(
        &self,
        archive: &NativeArchive,
        staged: TempDir,
        previous: Option<&NativeTip>,
        tip: &NativeTip,
    ) -> Result<turso::Database> {
        let engine = io::open(staged.path(), tip, &archive.db.key).await?;
        if let Some(previous) = previous {
            // Only a brand new, authenticated archive image may
            // replace an expired replica. Never apply this exception to
            // direct suffixes, writer recovery or an actual ID mismatch.
            let expired = if let (Some(old), Some(new)) = (previous.receipt(), tip.receipt()) {
                tip.manifest.peer_base.is_none()
                    && new.revision > old.revision
                    && installed_generation(&self.directory, previous)
                        != installed_generation(&self.directory, tip)
                    && crate::native_archive::receipt_expired(&engine, old)?
            } else {
                false
            };
            if !expired {
                verify_ancestor(&engine, previous.receipt())?;
            }
        }
        let path = installed_generation(&self.directory, tip);
        if let Some(previous) = previous
            && path == installed_generation(&self.directory, previous)
        {
            // A peer suffix can extend a checkpoint installed from the archive.
            // When that archive catches up within the same generation, the
            // replacement log must still open at the old signed boundary if a
            // crash leaves the old marker installed. Its checkpoint is immutable.
            ensure!(
                previous.manifest.checkpoint_digest == tip.manifest.checkpoint_digest,
                NativeHistoryConflict
            );
            io::open(staged.path(), previous, &archive.db.key).await?;
            fs::rename(staged.path().join(LOG_FILE), path.join(LOG_FILE))?;
            sync_directory(&path)?;
        } else {
            if path.try_exists()? {
                fs::remove_dir_all(&path)?;
            }
            fs::rename(staged.path(), &path)?;
            sync_directory(&self.directory)?;
        }
        Ok(engine)
    }
}

pub(super) fn verify_ancestor(engine: &turso::Database, receipt: Option<Receipt>) -> Result<()> {
    if let Some(old) = receipt {
        ensure!(
            engine.connect()?.mvcc_commit_receipt(old.revision)? == Some(*old.id.as_bytes()),
            NativeHistoryConflict
        );
    }
    Ok(())
}
