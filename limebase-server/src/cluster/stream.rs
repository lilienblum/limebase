//! One replica-initiated HTTP response carries a sequence of authenticated
//! publications. A nonempty frame starts with its raw byte length as a
//! big-endian u64, then its 32-byte HMAC-SHA256 length proof.
//! A zero length is an idle heartbeat and carries no revision.
use super::*;
use axum::{body::Bytes, http::header};
use futures_util::{StreamExt, TryStreamExt, stream};
use limebase::{Error, PublishedChange};
use std::sync::Weak;

// Only old /next peers lack an authenticated length. Verify large legacy
// responses against the committed slot and authoritative payload metadata.
const LEGACY_LENGTH_LIMIT: u64 = 64 * 1024 * 1024;

struct Feed {
    state: Weak<Shared>,
    position: watch::Receiver<Option<Receipt>>,
    after: Option<Receipt>,
}

impl Feed {
    async fn pending(&mut self) -> limebase::Result<Option<PublishedChange>> {
        self.position.borrow_and_update();
        let state = self.state.upgrade().ok_or(Error::ReplicaWarming)?;
        let tip = state.local_position().ok_or(Error::ReplicaWarming)?;
        if self.after == Some(tip) {
            return Ok(None);
        }
        if let Some(after) = self.after
            && after.revision >= tip.revision
        {
            return Err(Error::Conflict(after.revision));
        }
        let change = state
            .feed_cache
            .change_after(&state.local, self.after)
            .await?
            .ok_or_else(|| Error::Invalid("missing published local replica slot".into()))?;
        Ok(Some(change))
    }

    async fn next(&mut self) -> limebase::Result<Option<PublishedChange>> {
        loop {
            if let Some(change) = self.pending().await? {
                return Ok(Some(change));
            }
            match tokio::time::timeout(IDLE_INTERVAL, self.position.changed()).await {
                Ok(Ok(())) => (),
                Ok(Err(_)) => return Err(Error::ReplicaWarming),
                Err(_) => return Ok(None),
            }
        }
    }

    fn encode(&mut self, change: Option<PublishedChange>) -> Vec<Bytes> {
        let Some(change) = change else {
            return vec![Bytes::from_static(&[0; 8])];
        };
        self.after = Some(change.receipt());
        Vec::from(change.into_stream_chunks())
    }
}

pub(super) async fn subscribe(
    State(cluster): State<Cluster>,
    Json(after): Json<Option<Receipt>>,
) -> Result<Response, (StatusCode, String)> {
    let state = &cluster.0.state;
    let mut roles = state.elected.subscribe();
    let node = state.node.clone();
    let epoch = match roles.borrow_and_update().route(&node) {
        Some(Route::Local { epoch, .. }) => epoch,
        _ => {
            return Err((
                StatusCode::SERVICE_UNAVAILABLE,
                "member is not the leader".into(),
            ));
        }
    };
    let mut lost_role = Box::pin(async move {
        let _ = roles
            .wait_for(|view| {
                view.leader.as_ref() != Some(&node)
                    || view.writer.as_ref().map(|(_, current)| *current) != Some(epoch)
            })
            .await;
    });
    let mut feed = Feed {
        state: Arc::downgrade(state),
        position: state.position.subscribe(),
        after,
    };
    // Validate the predecessor while an HTTP error can still direct the peer
    // to the durable log. Caught-up peers get an immediate heartbeat.
    let first = tokio::select! {
        biased;
        _ = &mut lost_role => return Err((StatusCode::SERVICE_UNAVAILABLE, "leadership changed".into())),
        first = feed.pending() => first.map_err(|err| {
            // An older frame can be unreadable on this mirror while its tip
            // is still healthy. Let the peer recover that frame from storage.
            let status = if matches!(err, Error::Conflict(_)) {
                StatusCode::CONFLICT
            } else {
                StatusCode::SERVICE_UNAVAILABLE
            };
            (status, err.to_string())
        })?,
    };
    let first = feed.encode(first);
    let following = stream::try_unfold(feed, |mut feed| async move {
        let next = feed.next().await.inspect_err(|err| {
            eprintln!("Could not stream publication after {:?}: {err}", feed.after);
        })?;
        Ok::<_, Error>(Some((feed.encode(next), feed)))
    });
    // The HTTP body pulls one publication at a time. A stalled subscriber
    // keeps its own cursor and at most one frame, without holding the writer.
    let chunks = stream::once(async { Ok(first) })
        .chain(following)
        .map_ok(|chunks| stream::iter(chunks.into_iter().map(Ok::<_, Error>)))
        .try_flatten();
    let chunks = chunks.take_until(lost_role);
    Ok((
        [
            (header::CONTENT_TYPE, "application/octet-stream"),
            (header::CACHE_CONTROL, "no-store, no-transform"),
            (header::HeaderName::from_static("x-accel-buffering"), "no"),
        ],
        Body::from_stream(chunks),
    )
        .into_response())
}

async fn request(
    state: &Shared,
    url: &Url,
    path: &str,
    after: Option<Receipt>,
) -> Result<reqwest::Response> {
    Ok(state
        .control()
        .client
        .post(url.join(path)?)
        .bearer_auth(&state.control().secret)
        .json(&after)
        .send()
        .await?)
}

pub(super) async fn follow(
    state: &Shared,
    authority: &Database,
    url: &Url,
    replica: &mut ReadReplica,
) -> Result<()> {
    let mut reply = request(state, url, "cluster/v1/stream", replica.position()).await?;
    // A mixed-version cluster can still follow an older leader's local feed.
    // Probe for stream support again after the legacy response.
    let legacy = reply.status() == StatusCode::NOT_FOUND;
    if legacy {
        reply = request(state, url, "cluster/v1/next", replica.position()).await?;
    }
    match reply.status() {
        StatusCode::NO_CONTENT if legacy => return Ok(()),
        StatusCode::OK => (),
        status => anyhow::bail!("replication peer returned {status}"),
    }
    if legacy {
        let frame = read_legacy(reply, authority, replica.position()).await?;
        let position = replica.apply(frame).await?;
        state.position.send_replace(Some(position));
        return Ok(());
    }
    let mut reader = FrameReader {
        reply,
        buffered: Bytes::new(),
    };
    loop {
        if let Some(frame) = reader.next(replica).await? {
            let position = replica.apply(frame).await?;
            state.position.send_replace(Some(position));
        }
    }
}

async fn read_legacy(
    mut reply: reqwest::Response,
    authority: &Database,
    after: Option<Receipt>,
) -> Result<Bytes> {
    let mut bytes = Vec::new();
    let mut bound = LEGACY_LENGTH_LIMIT;
    while let Some(chunk) = reply.chunk().await? {
        let end = bytes
            .len()
            .checked_add(chunk.len())
            .context("replication frame length overflow")? as u64;
        if end > bound {
            bound = authority
                .change_len_after(after)
                .await?
                .context("no committed replication frame")?;
            ensure!(end <= bound, "oversized legacy replication frame");
        }
        bytes.try_reserve(chunk.len())?;
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes.into())
}

struct FrameReader {
    reply: reqwest::Response,
    buffered: Bytes,
}

impl FrameReader {
    async fn next(&mut self, replica: &ReadReplica) -> Result<Option<Bytes>> {
        let prefix = self.read(8).await?;
        let length = u64::from_be_bytes(prefix[..].try_into().unwrap());
        if length == 0 {
            return Ok(None);
        }
        ensure!(
            length <= isize::MAX as u64,
            "replication frame exceeds addressable memory"
        );
        let tag = self.read(32).await?;
        replica.verify_stream_length(length, &tag)?;
        Ok(Some(self.read(length as usize).await?))
    }

    // HTTP chunk boundaries are independent of replication frame boundaries.
    // Preserve the tail for the next frame and allocate only for bytes received.
    async fn read(&mut self, length: usize) -> Result<Bytes> {
        let mut bytes = Vec::new();
        loop {
            if self.buffered.is_empty() {
                self.buffered = self
                    .reply
                    .chunk()
                    .await?
                    .context("replication stream disconnected")?;
                continue;
            }
            if bytes.is_empty() && self.buffered.len() >= length {
                return Ok(self.buffered.split_to(length));
            }
            let count = self.buffered.len().min(length - bytes.len());
            bytes.try_reserve(count)?;
            bytes.extend_from_slice(&self.buffered.split_to(count));
            if bytes.len() == length {
                return Ok(bytes.into());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::{memory::InMemory, path::Path};

    fn database() -> Database {
        Database::new(Arc::new(InMemory::new()), Path::from("notes"), [9; 32])
    }

    // Split an HTTP body at a byte boundary of our choosing. The first chunk
    // can end inside a prefix or frame, or contain parts of multiple frames.
    fn reader(bytes: Bytes, split: usize) -> FrameReader {
        FrameReader {
            reply: axum::http::Response::new(bytes.slice(split..)).into(),
            buffered: bytes.slice(..split),
        }
    }

    #[tokio::test]
    async fn stream_handles_split_and_coalesced_frames_and_heartbeats() -> Result<()> {
        let db = database();
        let first = db.execute("CREATE TABLE t(value INTEGER)", ()).await?;
        let second = db.execute("INSERT INTO t VALUES (1)", ()).await?;
        let mut wire = vec![0; 8];
        let change = db.change_after(None).await?.unwrap();
        let first_raw = Bytes::from(change.clone().into_chunks().concat());
        wire.extend_from_slice(&change.into_stream_chunks().concat());
        let second_offset = wire.len();
        let change = db.change_after(Some(first)).await?.unwrap();
        wire.extend_from_slice(&change.into_stream_chunks().concat());
        let wire = Bytes::from(wire);

        // Fragment the heartbeat, each length, authentication tag, raw frame
        // and the boundary between frames. Exercise the real durable cursor.
        for split in [
            0,
            1,
            8,
            9,
            17,
            47,
            48,
            49,
            second_offset - 1,
            second_offset,
            second_offset + 4,
            second_offset + 20,
            second_offset + 65,
            wire.len(),
        ] {
            let mut replica = ReadReplica::open(database()).await?;
            let mut incoming = reader(wire.clone(), split);
            assert!(incoming.next(&replica).await?.is_none());
            let frame = incoming.next(&replica).await?.unwrap();
            assert_eq!(frame, first_raw);
            assert_eq!(replica.apply(frame).await?, first);
            let frame = incoming.next(&replica).await?.unwrap();
            assert_eq!(replica.apply(frame).await?, second);
            assert!(incoming.next(&replica).await.is_err());
        }
        Ok(())
    }

    #[tokio::test]
    async fn a_large_authenticated_length_needs_only_the_local_replica() -> Result<()> {
        let replica = ReadReplica::open(database()).await?;
        // Independent wire test vector for key [9; 32], prefix "notes",
        // no predecessor and a raw length of 64 MiB + 1.
        let length = 64 * 1024 * 1024 + 1_u64;
        let tag = [
            0xe0, 0x4a, 0x86, 0x0f, 0xc8, 0xe6, 0xec, 0x72, 0xb5, 0x19, 0x4f, 0x93, 0x5a, 0x74,
            0x43, 0x58, 0xa4, 0x34, 0xf2, 0xf7, 0x6a, 0x4d, 0xe7, 0xad, 0x36, 0xd4, 0x74, 0xfa,
            0x0c, 0x5e, 0x93, 0x60,
        ];
        let mut header = length.to_be_bytes().to_vec();
        header.extend_from_slice(&tag);
        let mut incoming = FrameReader {
            buffered: header.into(),
            reply: axum::http::Response::new(vec![0_u8; length as usize]).into(),
        };
        let raw = incoming.next(&replica).await?.unwrap();
        assert_eq!(raw.len(), length as usize);
        Ok(())
    }

    #[tokio::test]
    async fn invalid_length_proofs_and_truncation_preserve_the_cursor() -> Result<()> {
        let publisher = database();
        let first = publisher
            .execute("CREATE TABLE t(value INTEGER)", ())
            .await?;
        let change = publisher.change_after(None).await?.unwrap();
        let length = change.encoded_len() as u64;
        let [header, record, payload] = change.clone().into_stream_chunks();
        let mut replica = ReadReplica::open(database()).await?;
        for invalid in [length - 1, length + 1, 128 * 1024 * 1024, u64::MAX] {
            let mut wire = header.to_vec();
            wire[..8].copy_from_slice(&invalid.to_be_bytes());
            let error = reader(wire.into(), 0)
                .next(&replica)
                .await
                .unwrap_err()
                .to_string();
            assert!(
                error.contains("unauthenticated") || error.contains("addressable"),
                "{error}"
            );
        }
        let mut bad_tag = header.to_vec();
        bad_tag[8] ^= 1;
        assert!(reader(bad_tag.into(), 0).next(&replica).await.is_err());
        let partial = [header.clone(), record, payload.slice(..payload.len() - 1)].concat();
        assert!(reader(partial.into(), 5).next(&replica).await.is_err());
        assert_eq!(replica.position(), None);
        for wrong in [
            Database::new(Arc::new(InMemory::new()), Path::from("other"), [9; 32]),
            Database::new(Arc::new(InMemory::new()), Path::from("notes"), [0; 32]),
        ] {
            assert!(
                ReadReplica::open(wrong)
                    .await?
                    .verify_stream_length(length, &header[8..])
                    .is_err()
            );
        }
        assert_eq!(replica.apply_change(change).await?, first);
        assert!(replica.verify_stream_length(length, &header[8..]).is_err());
        Ok(())
    }
}
