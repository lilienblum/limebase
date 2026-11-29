//! One replica-initiated HTTP response carries a sequence of authenticated
//! publications. A nonempty frame starts with its raw byte length as a
//! big-endian u64, then its 32-byte HMAC-SHA256 length proof.
//! A zero length is an idle heartbeat and carries no revision.
use super::*;
use crate::{Error, PublishedChange};
use bytes::Bytes;
use futures_util::{StreamExt, TryStreamExt, stream};
use std::sync::Weak;

struct Feed {
    state: Weak<Shared>,
    position: watch::Receiver<Option<Receipt>>,
    after: Option<Receipt>,
}

impl Feed {
    async fn pending(&mut self) -> crate::Result<Option<PublishedChange>> {
        self.position.borrow_and_update();
        let state = self.state.upgrade().ok_or(Error::ReplicaWarming)?;
        if state.control().fixed_writer.as_ref() == Some(&state.control().node) {
            // The local DB is authoritative. A coalesced status notification may
            // lag a returning replica; check its actual durable predecessor.
            return state
                .feed_cache
                .change_after(&state.local, self.after)
                .await;
        }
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

    async fn next(&mut self) -> crate::Result<Option<PublishedChange>> {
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

/// Header that authenticates the archive identity of a fixed writer's stream.
pub const ARCHIVE_PROOF: &str = "x-limebase-archive-proof";

impl Cluster {
    /// Fixed-writer transports include this proof with successful streams and
    /// predecessor conflicts. Elected topologies use their existing wire protocol.
    pub async fn stream_archive_proof(&self) -> Result<Option<String>> {
        let state = &self.0.state;
        if state.control().fixed_writer.is_none() {
            return Ok(None);
        }
        ensure!(
            state.elected.borrow().writer.is_some(),
            "fixed writer unavailable"
        );
        Ok(Some(
            archive::writer_proof(&state.local, state.name.as_ref().map(DatabaseName::as_str))
                .await?,
        ))
    }

    pub async fn subscribe(
        &self,
        after: Option<Receipt>,
    ) -> Result<
        impl futures_util::Stream<Item = crate::Result<Bytes>> + Send + 'static + use<>,
        (StatusCode, String),
    > {
        let state = &self.0.state;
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
                if let Some(state) = feed.state.upgrade() {
                    state.local.warn(
                        module_path!(),
                        format_args!("Could not stream publication after {:?}: {err}", feed.after),
                    );
                }
            })?;
            Ok::<_, Error>(Some((feed.encode(next), feed)))
        });
        // The HTTP body pulls one publication at a time. A stalled subscriber
        // keeps its own cursor and at most one frame, without holding the writer.
        let chunks = stream::once(async { Ok(first) })
            .chain(following)
            .map_ok(|chunks| stream::iter(chunks.into_iter().map(Ok::<_, Error>)))
            .try_flatten();
        Ok(chunks.take_until(lost_role))
    }
}

pub(super) async fn follow(state: &Shared, url: &Url, replica: &mut ReadReplica) -> Result<()> {
    let reply = state
        .control()
        .client
        .post(url.join("cluster/v1/stream")?)
        .bearer_auth(&state.control().secret)
        .json(&replica.position())
        .send()
        .await?;
    if state.control().fixed_writer.is_some()
        && matches!(reply.status(), StatusCode::OK | StatusCode::CONFLICT)
    {
        let proof = reply
            .headers()
            .get(ARCHIVE_PROOF)
            .context("fixed writer omitted archive identity")?
            .to_str()?;
        archive::bind_stream(
            &state.local,
            state.name.as_ref().map(DatabaseName::as_str),
            proof,
        )
        .await?;
    }
    if reply.status() == StatusCode::CONFLICT {
        return Err(Error::Conflict(replica.position().map_or(0, |r| r.revision)).into());
    }
    ensure!(
        reply.status() == StatusCode::OK,
        "replication peer returned {}",
        reply.status()
    );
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
mod tests;
