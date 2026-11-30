//! One replica-initiated HTTP response carries a sequence of authenticated
//! publications. A nonempty frame starts with its raw byte length as a
//! big-endian u64, then its 32-byte HMAC-SHA256 length proof.
//! A zero length is an idle heartbeat and carries no revision.
use super::*;
use crate::{Error, PublishedChange, replica::VerifiedChange};
use bytes::Bytes;
use futures_util::{StreamExt, TryStreamExt, stream};
use std::sync::Weak;

struct Feed {
    state: Weak<Shared>,
    position: watch::Receiver<Option<Receipt>>,
    publications: watch::Receiver<()>,
    after: Option<Receipt>,
}

impl Feed {
    async fn pending(&mut self, probe_disk: bool) -> crate::Result<Option<PublishedChange>> {
        let head = *self.position.borrow_and_update();
        self.publications.borrow_and_update();
        let state = self.state.upgrade().ok_or(Error::ReplicaWarming)?;
        let (feed, attempted) = state
            .with_writer(|writer| (writer.feed.clone(), writer.db.attempted_revision()))
            .ok_or(Error::ReplicaWarming)?;
        let after = self.after.map_or(0, |r| r.revision);
        if !probe_disk && after == attempted.max(head.map_or(0, |r| r.revision)) {
            // The preceding frame is confirmed. Searching for a future slot here
            // can wait behind the writer's next journal flush on the same segment.
            return Ok(None);
        }
        feed.change_after(self.after).await
    }

    async fn next(&mut self) -> crate::Result<Option<PublishedChange>> {
        loop {
            if let Some(change) = self.pending(false).await? {
                return Ok(Some(change));
            }
            // Publication wakes the feed immediately. The position watcher also
            // covers role changes and reconciliation of an interrupted publication.
            tokio::select! {
                result = self.publications.changed() => result.map_err(|_| Error::ReplicaWarming)?,
                result = self.position.changed() => result.map_err(|_| Error::ReplicaWarming)?,
                // Independently published or previously uncertain slots can become
                // durable without a notification from this handle.
                _ = tokio::time::sleep(IDLE_INTERVAL) => return self.pending(true).await,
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
    /// Authenticated deployment identity for this writer's status and replication stream.
    pub async fn stream_archive_proof(&self) -> Result<String> {
        ensure!(self.0.state.writer_ready(), "fixed writer unavailable");
        self.bound_archive_proof().await
    }

    pub(crate) async fn bound_archive_proof(&self) -> Result<String> {
        let state = &self.0.state;
        archive::writer_proof(&state.local, state.name.as_ref().map(DatabaseName::as_str)).await
    }

    pub async fn subscribe(
        &self,
        after: Option<Receipt>,
    ) -> Result<
        impl futures_util::Stream<Item = crate::Result<Bytes>> + Send + 'static + use<>,
        (StatusCode, String),
    > {
        let state = &self.0.state;
        let publications = state
            .with_writer(|writer| writer.db.subscribe_publications())
            .ok_or_else(|| {
                (
                    StatusCode::SERVICE_UNAVAILABLE,
                    "member is not the writer".to_owned(),
                )
            })?;
        let mut feed = Feed {
            state: Arc::downgrade(state),
            position: state.position.subscribe(),
            publications,
            after,
        };
        // Validate the predecessor while an HTTP error can still direct the peer
        // to the durable log. Caught-up peers get an immediate heartbeat.
        let first = feed.pending(true).await.map_err(|err| {
            // An older frame can be unreadable on this mirror while its tip
            // is still healthy. Let the peer recover that frame from storage.
            let status = if matches!(err, Error::Conflict(_)) {
                StatusCode::CONFLICT
            } else {
                StatusCode::SERVICE_UNAVAILABLE
            };
            (status, err.to_string())
        })?;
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
        Ok(chunks)
    }
}

pub(super) struct Connection {
    after: Option<Receipt>,
    reader: FrameReader,
    credentials: watch::Receiver<Arc<str>>,
}

// A 200 stream response means the primary has verified the supplied receipt.
// Checking only its status would allow a different history at the same URL.
pub(super) async fn recheck_returned_primary(
    state: &Shared,
    disk: &Database,
    role: &authority::AuthorityState,
) -> Result<()> {
    let url = state.database_url(&role.writer);
    state.local.drain_replica_appends().await;
    let after = disk.committed_head().await?;
    let link = connect(state, &url, after).await?;
    let reply = &link.reader.reply;
    ensure!(
        reply.status() == StatusCode::OK,
        "selected primary has not accepted the replica's history"
    );
    let proof = reply
        .headers()
        .get(ARCHIVE_PROOF)
        .context("missing archive proof")?
        .to_str()?;
    let id = state.bind_stream(proof).await?;
    state.check_primary_stream(&url, id, false, reply.headers().get(PRIMARY_LOCATION))?;
    if state.authority.accept_returned_primary(role.generation)? {
        state.role_changed.send_replace(());
    }
    Ok(())
}

async fn connect(state: &Shared, url: &Url, after: Option<Receipt>) -> Result<Connection> {
    let mut credentials = state.control().secret.subscribe();
    let token = credentials.borrow_and_update().clone();
    let request = state
        .control()
        .client
        .post(url.join("cluster/v1/stream")?)
        .bearer_auth(token)
        .json(&after);
    let reply = {
        let send = async {
            tokio::select! {
                _ = credentials.changed() => anyhow::bail!("replication token changed"),
                result = tokio::time::timeout(Duration::from_secs(60), request.send()) => Ok(result??),
            }
        };
        tokio::pin!(send);
        tokio::select! {
            result = &mut send => result,
            () = tokio::time::sleep(IDLE_INTERVAL) => tokio::select! {
                result = &mut send => result,
                _ = state.discover_primary() => send.await,
            },
        }?
    };
    Ok(Connection {
        after,
        reader: FrameReader {
            reply,
            buffered: Bytes::new(),
        },
        credentials,
    })
}

/// During an archive read, retry the actual feed. A responsive status endpoint
/// alone cannot establish that the writer can supply replication data.
pub(super) async fn reconnect(state: &Shared, url: &Url) -> Connection {
    loop {
        tokio::time::sleep(IDLE_INTERVAL).await;
        let after = *state.position.borrow();
        let Ok(mut link) = connect(state, url, after).await else {
            continue;
        };
        let reply = &mut link.reader.reply;
        let proof = reply
            .headers()
            .get(ARCHIVE_PROOF)
            .and_then(|h| h.to_str().ok());
        if !proof.is_some_and(|proof| {
            archive::verify_stream_proof(
                &state.local,
                state.name.as_ref().map(DatabaseName::as_str),
                proof,
            )
            .is_ok()
        }) {
            continue;
        }
        match reply.status() {
            StatusCode::CONFLICT | StatusCode::MISDIRECTED_REQUEST => return link,
            StatusCode::OK => {
                if let Ok(Ok(Some(bytes))) =
                    tokio::time::timeout(Duration::from_secs(60), reply.chunk()).await
                    && !bytes.is_empty()
                {
                    link.reader.buffered = bytes;
                    return link;
                }
            }
            _ => (),
        }
    }
}

pub(super) async fn follow(
    state: &Shared,
    url: &Url,
    role_generation: u64,
    replica: &mut ReadReplica,
    connection: Option<Connection>,
) -> Result<()> {
    let after = replica.position();
    let Connection {
        reader,
        mut credentials,
        ..
    } = match connection.filter(|c| c.after == after) {
        Some(link) => link,
        None => connect(state, url, after).await?,
    };
    tokio::select! {
        biased;
        _ = credentials.changed() => anyhow::bail!("replication token changed"),
        result = follow_authenticated(state, url, role_generation, replica, reader) => result,
    }
}

async fn follow_authenticated(
    state: &Shared,
    url: &Url,
    role_generation: u64,
    replica: &mut ReadReplica,
    mut reader: FrameReader,
) -> Result<()> {
    let reply = &mut reader.reply;
    let redirect = reply.status() == StatusCode::MISDIRECTED_REQUEST;
    if matches!(
        reply.status(),
        StatusCode::OK | StatusCode::CONFLICT | StatusCode::MISDIRECTED_REQUEST
    ) {
        let proof = reply
            .headers()
            .get(ARCHIVE_PROOF)
            .context("fixed writer omitted archive identity")?
            .to_str()?;
        let id = state.bind_stream(proof).await?;
        let generation =
            state.check_primary_stream(url, id, redirect, reply.headers().get(PRIMARY_LOCATION))?;
        // A new selection restarts this role and drains its pending disk appends
        // before that role supplies a cursor. This reply still used the old one.
        if redirect || generation != role_generation {
            return Ok(());
        }
        // The selected primary serves 200 only after checking our exact cursor.
        if reply.status() == StatusCode::OK {
            state.authority.confirm_history(generation)?;
        }
    }
    if reply.status() == StatusCode::CONFLICT {
        return Err(Error::Conflict(replica.position().map_or(0, |r| r.revision)).into());
    }
    ensure!(
        reply.status() == StatusCode::OK,
        "replication peer returned {}",
        reply.status()
    );
    // Drive transport while the consumer is flushing its journal. Bound both
    // the number of frames and their bytes. A larger frame holds the entire
    // byte budget until it publishes, so it never overlaps another payload.
    let database = replica.database().clone();
    let mut after = replica.position();
    let memory = Arc::new(tokio::sync::Semaphore::new(VerifiedChange::MAX_GROUP_BYTES));
    let (send, mut receive) = tokio::sync::mpsc::channel(crate::commit_group::WINDOW as usize);
    // SQL verification runs synchronously during parts of replica apply. Poll the
    // socket independently so the next batch can arrive during those checks.
    // Dropping the JoinSet cancels the reader on role or credential changes.
    let mut pump = tokio::task::JoinSet::new();
    pump.spawn(async move {
        loop {
            let item = async {
                let Some(length) = reader.length(&database, after).await? else {
                    return anyhow::Ok(None);
                };
                let held = memory
                    .clone()
                    .acquire_many_owned(length.min(VerifiedChange::MAX_GROUP_BYTES) as u32)
                    .await?;
                let change =
                    VerifiedChange::from_frame(&database, after, reader.read(length).await?)?;
                after = Some(change.receipt());
                Ok(Some((change, held)))
            }
            .await;
            // Preserve the authenticated prefix when EOF or a broken frame
            // follows it. The consumer flushes queued changes before this error.
            let ended = item.is_err();
            if send.send(item).await.is_err() || ended {
                return anyhow::Ok(());
            }
        }
    });
    let mut pending = None;
    let mut verifier = None;
    loop {
        let item = match pending.take() {
            Some(item) => item,
            None => match receive.recv().await {
                Some(item) => item,
                None => break,
            },
        };
        let Some((first, mut held)) = item? else {
            verifier = None;
            replica.refresh_caught_up_history().await?;
            state.cold_reads.caught_up();
            continue;
        };
        let capacity = crate::commit_group::capacity(first.receipt().revision);
        let mut group = vec![first];
        while group.len() < capacity {
            match receive.try_recv() {
                Ok(Ok(Some((change, permit)))) => {
                    held.merge(permit);
                    group.push(change);
                }
                Ok(other) => {
                    pending = Some(other);
                    break;
                }
                Err(_) => break,
            }
        }
        let verifier = verifier.get_or_insert_with(|| replica.replay_verifier());
        let position = replica.apply_verified(group, Some(verifier)).await?;
        state.position.send_replace(Some(position));
        drop(held);
    }
    pump.join_next().await.expect("replication reader")??;
    Ok(())
}

struct FrameReader {
    reply: reqwest::Response,
    buffered: Bytes,
}

impl FrameReader {
    #[cfg(test)]
    async fn next(&mut self, replica: &ReadReplica) -> Result<Option<Bytes>> {
        match self.length(replica.database(), replica.position()).await? {
            Some(length) => Ok(Some(self.read(length).await?)),
            None => Ok(None),
        }
    }

    async fn length(&mut self, db: &Database, after: Option<Receipt>) -> Result<Option<usize>> {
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
        db.verify_frame_length(after, length, &tag)?;
        Ok(Some(length as usize))
    }

    // HTTP chunk boundaries are independent of replication frame boundaries.
    // Preserve the tail for the next frame and allocate only for bytes received.
    async fn read(&mut self, length: usize) -> Result<Bytes> {
        let mut bytes = Vec::new();
        loop {
            if self.buffered.is_empty() {
                self.buffered = tokio::time::timeout(Duration::from_secs(60), self.reply.chunk())
                    .await??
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
