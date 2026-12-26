//! Direct replica pull. The request is its last signed local marker (or empty).
//! Each response starts with a big-endian u16 metadata length, then the marker
//! and exactly one encrypted checkpoint or native transaction suffix.
use super::{MAX_MANIFEST, NativeArchive, NativeTip};
use anyhow::{Result, ensure};

pub(super) const DOMAIN: &[u8] = b"limebase/peer/v1/manifest";
pub(crate) const MAX_CURSOR: usize = 8 + MAX_MANIFEST;
pub(super) const CHUNK_SIZE: usize = 64 * 1024;

pub(super) fn decode_cursor(archive: &NativeArchive, bytes: &[u8]) -> Result<NativeTip> {
    ensure!(
        (9..=MAX_CURSOR).contains(&bytes.len()),
        "invalid native peer cursor length"
    );
    let seq = u64::from_le_bytes(bytes[..8].try_into()?);
    archive.decode_position(seq, &bytes[8..])
}

#[cfg(any(feature = "http", test))]
mod producer {
    use super::{CHUNK_SIZE, NativeArchive, decode_cursor};
    use crate::{
        Database,
        native_archive::{CheckpointSource, Payload, embedded},
    };
    use anyhow::{Context, Result, ensure};
    use bytes::Bytes;
    use futures_util::{
        StreamExt,
        stream::{self, BoxStream},
    };
    use std::io;
    use tokio::io::AsyncReadExt;

    pub(crate) struct PeerTransfer {
        header: Bytes,
        payload: Payload,
        size: u64,
    }

    impl PeerTransfer {
        pub(crate) fn into_stream(self) -> BoxStream<'static, io::Result<Bytes>> {
            let header = stream::once(async move { Ok(self.header) });
            let reader = match self.payload {
                Payload::Bytes(bytes) => {
                    return header.chain(stream::once(async { Ok(bytes) })).boxed();
                }
                payload => match payload.into_reader() {
                    Ok(file) => file,
                    Err(err) => return stream::once(async { Err(err) }).boxed(),
                },
            };
            let payload =
                stream::try_unfold((reader, self.size), |(mut file, remaining)| async move {
                    if remaining == 0 {
                        return Ok(None);
                    }
                    let n = remaining.min(CHUNK_SIZE as u64) as usize;
                    let mut bytes = vec![0; n];
                    file.read_exact(&mut bytes).await?;
                    Ok(Some((Bytes::from(bytes), (file, remaining - n as u64))))
                });
            header.chain(payload).boxed()
        }
    }

    impl Database {
        pub(crate) async fn native_peer_transfer(
            &self,
            binding: &Database,
            cursor: &[u8],
        ) -> Result<Option<PeerTransfer>> {
            let primary = self
                .native_primary
                .as_ref()
                .context("expected a native primary")?;
            ensure!(self.key == binding.key, "native peer key mismatch");
            let archive = NativeArchive::new(binding, self.native_source_id()?);
            let previous = (!cursor.is_empty())
                .then(|| decode_cursor(&archive, cursor))
                .transpose()?;
            // The logical receipt survives a checkpoint rotation. A replica already
            // at that receipt can continue serving its installed generation offline.
            if let Some(previous) = &previous
                && previous.receipt() == primary.head().await?
            {
                return Ok(None);
            }
            let scratch = embedded::scratch_directory(primary.directory())?;
            let Some(capture) = primary
                .capture_for_peer(previous.as_ref(), &scratch)
                .await?
            else {
                return Ok(None);
            };
            let base = if capture.after.is_none() {
                CheckpointSource::Peer
            } else {
                previous
                    .as_ref()
                    .context("missing native peer predecessor")?
                    .manifest
                    .peer_base
                    .unwrap_or(CheckpointSource::Archive)
            };
            let (tip, signed, file) = archive
                .prepare_capture(previous.as_ref(), capture, Some(base), None)
                .await?;
            let mut header = Vec::with_capacity(2 + 8 + signed.len());
            header.extend_from_slice(&u16::try_from(8 + signed.len())?.to_be_bytes());
            header.extend_from_slice(&tip.manifest.sequence.to_le_bytes());
            header.extend_from_slice(&signed);
            Ok(Some(PeerTransfer {
                header: header.into(),
                payload: file,
                size: tip.manifest.size,
            }))
        }
    }
}
