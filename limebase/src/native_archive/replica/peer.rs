//! Verify a transfer into private staging. Only the final local install owns the
//! apply lock and can touch a live generation. Cancelling a download leaves the
//! previous signed position readable, including after restart.
use super::*;
use crate::native_archive::{
    CheckpointSource,
    peer::{CHUNK_SIZE, MAX_CURSOR, decode_cursor},
};
use bytes::Bytes;
use futures_util::io::{AsyncRead, AsyncReadExt};

impl NativeReplica {
    pub(crate) fn peer_cursor(&self, archive: &NativeArchive) -> Result<Vec<u8>> {
        let Some(tip) = self.tip() else {
            return Ok(Vec::new());
        };
        let file = File::open(self.directory.join(CURRENT))?;
        let mut bytes = Vec::new();
        file.take(MAX_CURSOR as u64 + 1).read_to_end(&mut bytes)?;
        ensure!(
            decode_cursor(archive, &bytes)? == tip,
            "replica marker changed"
        );
        Ok(bytes)
    }

    pub(crate) async fn apply_peer<R>(
        self: &Arc<Self>,
        archive: &NativeArchive,
        mut reader: R,
    ) -> Result<Option<Receipt>>
    where
        R: AsyncRead + Unpin + Send + 'static,
    {
        let mut length = [0; 2];
        reader.read_exact(&mut length).await?;
        let length = usize::from(u16::from_be_bytes(length));
        ensure!(
            (9..=MAX_CURSOR).contains(&length),
            "invalid native peer header length"
        );
        let mut marker = vec![0; length];
        reader.read_exact(&mut marker).await?;
        let tip = decode_cursor(archive, &marker)?;
        ensure!(
            tip.manifest.peer_base.is_some(),
            "expected a direct peer transfer"
        );
        let previous = self.verified_position(archive)?;
        verify_predecessor(previous.as_ref(), &tip)?;
        ensure!(
            tip.manifest.end.offset <= MAX_REPLAY,
            "native peer replay limit exceeded"
        );
        let checkpoint = tip.manifest.after.is_none();
        let incoming =
            if !checkpoint && tip.manifest.size <= crate::native_archive::INLINE_LOG as u64 {
                let mut bytes = vec![0; tip.manifest.size as usize];
                reader.read_exact(&mut bytes).await?;
                ensure!(
                    <[u8; 32]>::from(Sha256::digest(&bytes)) == tip.manifest.digest,
                    "native peer payload digest mismatch"
                );
                Incoming::Suffix(Box::new(std::io::Cursor::new(bytes)))
            } else {
                let staged = tempfile::tempdir_in(self.directory.join(STAGING))?;
                let filename = if checkpoint { DATABASE_FILE } else { LOG_FILE };
                let mut file = tokio::fs::OpenOptions::new()
                    .read(true)
                    .write(true)
                    .create_new(true)
                    .open(staged.path().join(filename))
                    .await?;
                let mut digest = Sha256::new();
                let mut remaining = tip.manifest.size;
                let mut buf = vec![0u8; CHUNK_SIZE];
                while remaining != 0 {
                    let count = remaining.min(CHUNK_SIZE as u64) as usize;
                    reader.read_exact(&mut buf[..count]).await?;
                    digest.update(&buf[..count]);
                    file.write_all(&buf[..count]).await?;
                    remaining -= count as u64;
                }
                ensure!(
                    <[u8; 32]>::from(digest.finalize()) == tip.manifest.digest,
                    "native peer payload digest mismatch"
                );
                file.flush().await?;
                if checkpoint {
                    file.sync_all().await?;
                    let mut log = tokio::fs::File::create_new(staged.path().join(LOG_FILE)).await?;
                    log.write_all(&tip.manifest.end.header).await?;
                    log.flush().await?;
                    log.sync_all().await?;
                    sync_directory(staged.path())?;
                    Incoming::Checkpoint(staged)
                } else {
                    file.rewind().await?;
                    Incoming::Suffix(Box::new(file))
                }
            };
        ensure!(
            reader.read(&mut [0; 1]).await? == 0,
            "extra native peer payload"
        );
        let receipt = tip.receipt();
        self.install(
            archive,
            previous,
            tip,
            Bytes::from(marker).slice(8..),
            incoming,
        )
        .await?;
        Ok(receipt)
    }
}

fn verify_predecessor(previous: Option<&NativeTip>, tip: &NativeTip) -> Result<()> {
    if let Some(previous) = previous {
        tip.manifest.follows(previous)?;
        if tip.manifest.after.is_some() {
            ensure!(
                tip.manifest.peer_base
                    == Some(
                        previous
                            .manifest
                            .peer_base
                            .unwrap_or(CheckpointSource::Archive)
                    ),
                "native peer changed the suffix checkpoint"
            );
        }
    } else {
        ensure!(
            tip.manifest.sequence == 1 && tip.manifest.after.is_none(),
            "native peer lacks an initial checkpoint"
        );
    }
    if tip.manifest.after.is_none() {
        ensure!(
            tip.manifest.peer_base == Some(CheckpointSource::Peer),
            "invalid direct checkpoint source"
        );
    }
    Ok(())
}
