//! Private, ephemeral spill files. Only ciphertext and tags reach the file.
//! Its owner keeps the key and exact plaintext length in memory.
use std::{io, ops::Range};

use axum::body::{Body, Bytes};
use futures_util::{TryStreamExt, future, stream};
use ring::{
    aead::{self, Aad, LessSafeKey, Nonce, UnboundKey},
    rand::{SystemRandom, generate},
};
use tokio::{
    fs::File,
    io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt},
};

use super::CHUNK_BYTES;

pub(super) struct EncryptedSpool {
    file: File,
    key: LessSafeKey,
    length: u64,
}

impl EncryptedSpool {
    pub(super) fn len(&self) -> u64 {
        self.length
    }

    pub(super) fn new() -> io::Result<Self> {
        let secret = generate::<[u8; 32]>(&SystemRandom::new())
            .map_err(|_| io::Error::other("could not generate cursor spill key"))?;
        let key = UnboundKey::new(&aead::CHACHA20_POLY1305, &secret.expose())
            .expect("ChaCha20-Poly1305 uses a 32-byte key");
        Ok(Self {
            file: File::from_std(tempfile::tempfile()?),
            key: LessSafeKey::new(key),
            length: 0,
        })
    }

    // Every frame except the last has the same size. Keep its unfilled tail
    // in memory so a reader never trusts a length or nonce from the file.
    pub(super) async fn write_chunks(&mut self, buffer: &mut Vec<u8>) -> io::Result<()> {
        let full = buffer.len() / CHUNK_BYTES * CHUNK_BYTES;
        for chunk in buffer[..full].chunks_mut(CHUNK_BYTES) {
            self.write_frame(chunk).await?;
        }
        buffer.drain(..full);
        Ok(())
    }

    async fn write_frame(&mut self, plaintext: &mut [u8]) -> io::Result<()> {
        let end = self
            .length
            .checked_add(plaintext.len() as u64)
            .ok_or_else(|| io::Error::other("cursor spill exceeds maximum length"))?;
        let tag = self
            .key
            .seal_in_place_separate_tag(nonce(self.length), Aad::empty(), plaintext)
            .map_err(|_| io::Error::other("could not encrypt cursor spill"))?;
        self.file.write_all(plaintext).await?;
        self.file.write_all(tag.as_ref()).await?;
        self.length = end;
        Ok(())
    }

    pub(super) async fn into_body(mut self, mut tail: Vec<u8>) -> io::Result<Body> {
        self.write_chunks(&mut tail).await?;
        if !tail.is_empty() {
            self.write_frame(&mut tail).await?;
        }
        self.file.flush().await?;
        self.file.rewind().await?;
        Ok(Body::from_stream(stream::try_unfold(
            (self, 0u64),
            |(mut spool, position)| async move {
                let count = (spool.length - position).min(CHUNK_BYTES as u64) as usize;
                if count == 0 {
                    return Ok(None);
                }
                let mut frame = vec![0; count + aead::CHACHA20_POLY1305.tag_len()];
                spool.file.read_exact(&mut frame).await?;
                spool
                    .key
                    .open_in_place(nonce(position), Aad::empty(), &mut frame)
                    .map_err(|_| {
                        io::Error::new(io::ErrorKind::InvalidData, "invalid cursor spill tag")
                    })?;
                frame.truncate(count);
                Ok::<_, io::Error>(Some((Bytes::from(frame), (spool, position + count as u64))))
            },
        )))
    }
}

// Fold failed statements out of the response after each frame is authenticated.
// Leaving the file append-only also preserves nonce uniqueness across failures.
pub(super) fn exclude_failed_steps(body: Body, failed: Vec<Range<u64>>) -> Body {
    if failed.is_empty() {
        return body;
    }
    let mut ranges = failed.into_iter().peekable();
    let mut offset = 0;
    let chunks = body.into_data_stream().map_ok(move |bytes| {
        let start = offset;
        offset += bytes.len() as u64;
        if ranges.peek().is_none_or(|r| r.start >= offset) {
            return bytes;
        }
        let mut kept = Vec::new();
        let mut cursor = start;
        while let Some(r) = ranges.peek()
            && r.start < offset
        {
            if r.start > cursor {
                kept.extend_from_slice(
                    &bytes[(cursor - start) as usize..(r.start - start) as usize],
                );
            }
            cursor = offset.min(r.end);
            if r.end > offset {
                break;
            }
            ranges.next();
        }
        kept.extend_from_slice(&bytes[(cursor - start) as usize..]);
        Bytes::from(kept)
    });
    Body::from_stream(chunks.try_filter(|bytes| future::ready(!bytes.is_empty())))
}

// A fresh key per file and a strictly increasing byte offset per frame.
fn nonce(position: u64) -> Nonce {
    let mut value = [0; aead::NONCE_LEN];
    value[4..].copy_from_slice(&position.to_be_bytes());
    Nonce::assume_unique_for_key(value)
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::StreamExt;

    #[tokio::test]
    async fn spill_encrypts_large_rows_and_detects_damaged_frames() -> io::Result<()> {
        let marker = b"private cursor content";
        let plaintext = marker.repeat(2 * CHUNK_BYTES / marker.len() + 1);
        let mut first_ciphertext = Vec::new();
        for damage in ["none", "alter", "truncate"] {
            let mut spool = EncryptedSpool::new()?;
            let mut tail = plaintext.clone();
            spool.write_chunks(&mut tail).await?;
            spool.file.flush().await?;
            spool.file.rewind().await?;
            let mut on_disk = Vec::new();
            spool.file.read_to_end(&mut on_disk).await?;
            assert_eq!(
                on_disk.len(),
                2 * (CHUNK_BYTES + aead::CHACHA20_POLY1305.tag_len())
            );
            assert!(!on_disk.windows(marker.len()).any(|window| window == marker));
            if damage == "none" {
                first_ciphertext = on_disk;
            } else {
                assert_ne!(on_disk, first_ciphertext);
            }
            // The writer still finalizes the tail normally. Corrupt only the
            // second frame, so one authenticated frame can be read first.
            let mut disk = spool.file.try_clone().await?;
            let body = spool.into_body(tail).await?;
            let second = (CHUNK_BYTES + aead::CHACHA20_POLY1305.tag_len()) as u64;
            match damage {
                "alter" => {
                    disk.seek(io::SeekFrom::Start(second)).await?;
                    let mut byte = [0];
                    disk.read_exact(&mut byte).await?;
                    disk.seek(io::SeekFrom::Start(second)).await?;
                    disk.write_all(&[byte[0] ^ 1]).await?;
                    disk.flush().await?;
                }
                "truncate" => disk.set_len(second + 3).await?,
                _ => {}
            }
            disk.rewind().await?;
            let mut chunks = body.into_data_stream();
            assert_eq!(
                &chunks.next().await.unwrap().unwrap()[..],
                &plaintext[..CHUNK_BYTES]
            );
            if damage == "none" {
                assert_eq!(
                    &chunks.next().await.unwrap().unwrap()[..],
                    &plaintext[CHUNK_BYTES..2 * CHUNK_BYTES]
                );
                assert_eq!(
                    &chunks.next().await.unwrap().unwrap()[..],
                    &plaintext[2 * CHUNK_BYTES..]
                );
                assert!(chunks.next().await.is_none());
            } else {
                assert!(chunks.next().await.unwrap().is_err());
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn spill_io_error_rolls_back_returning_and_stops_subsequent_steps() -> anyhow::Result<()>
    {
        use super::super::{CursorWriter, Destination, tests::server};
        use crate::sql::{Session, hrana::Batch};
        use libsql_hrana::proto as p;
        use serde_json::json;

        let app = server();
        let mut session = Session::default();
        session
            .execute(
                &app.engine,
                p::Stmt::new("CREATE TABLE entries(id INTEGER PRIMARY KEY)", false),
            )
            .await?;
        let batch = Batch::new(serde_json::from_value(json!({"steps":[
            {"stmt":{"sql":"BEGIN IMMEDIATE"}},
            {"stmt":{"sql":"INSERT INTO entries VALUES (1),(2) RETURNING id, zeroblob(40000)"}},
            {"stmt":{"sql":"INSERT INTO entries VALUES (3)"}},
            {"stmt":{"sql":"COMMIT"}}
        ]}))?)?;
        let mut spool = EncryptedSpool::new()?;
        // A read-only handle makes the ordinary file write fail.
        let fixture = tempfile::NamedTempFile::new()?;
        spool.file = File::from_std(std::fs::File::open(fixture.path())?);
        let mut writer = CursorWriter::new(Destination::Spool(Some(Box::new(spool))));
        assert!(
            writer
                .execute(
                    batch,
                    &app,
                    &mut session,
                    crate::sql::Budget::new(app.engine.query_limits())
                )
                .await
                .is_err()
        );
        assert!(!session.autocommit(), "the final COMMIT did not run");
        let result = session
            .execute(
                &app.engine,
                p::Stmt::new("SELECT count(*) FROM entries", true),
            )
            .await?;
        assert!(matches!(
            result.rows[0].values[0],
            p::Value::Integer { value: 0 }
        ));
        Ok(())
    }
}
