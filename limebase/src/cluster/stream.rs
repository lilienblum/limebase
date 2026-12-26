//! A replica sends a signed cursor and receives an authenticated checkpoint
//! or log suffix. HTTP/2 keeps both directions open across transfers.
mod duplex;
use super::*;
#[cfg(feature = "http")]
use bytes::Bytes;
#[cfg(feature = "http")]
pub(crate) use duplex::serve_duplex;
use futures_util::{TryStreamExt, stream};

pub const ARCHIVE_PROOF: &str = "x-limebase-archive-proof";

impl Cluster {
    pub async fn stream_archive_proof(&self) -> Result<String> {
        ensure!(self.0.state.writer_ready(), "fixed writer unavailable");
        self.bound_archive_proof().await
    }
    pub(crate) async fn bound_archive_proof(&self) -> Result<String> {
        #[cfg(feature = "http")]
        if let Some(proof) = self.cached_archive_proof() {
            return Ok(proof.to_owned());
        }
        let state = &self.0.state;
        archive::writer_proof(&state.local, state.name.as_ref().map(DatabaseName::as_str)).await
    }

    #[cfg(feature = "http")]
    pub(crate) async fn subscribe(
        &self,
        cursor: &[u8],
    ) -> Result<
        Option<futures_util::stream::BoxStream<'static, std::io::Result<Bytes>>>,
        (StatusCode, String),
    > {
        let state = &self.0.state;
        let db = state.writer_db().ok_or((
            StatusCode::SERVICE_UNAVAILABLE,
            "primary unavailable".into(),
        ))?;
        let mut changes = db.subscribe_publications();
        let capture = || async {
            db.native_peer_transfer(&state.archive, cursor)
                .await
                .map_err(|err| {
                    let status = if err.is::<crate::native_archive::NativeHistoryConflict>() {
                        StatusCode::CONFLICT
                    } else if err.is::<crate::native_archive::NativeHistoryExpired>() {
                        StatusCode::GONE
                    } else {
                        StatusCode::SERVICE_UNAVAILABLE
                    };
                    (status, err.to_string())
                })
        };
        if let Some(transfer) = capture().await? {
            return Ok(Some(transfer.into_stream()));
        }
        if tokio::time::timeout(IDLE_INTERVAL, changes.changed())
            .await
            .is_err()
        {
            return Ok(None);
        }
        Ok(capture().await?.map(|t| t.into_stream()))
    }
}

pub(super) async fn follow(state: &Shared, url: &Url) -> Result<()> {
    let name = state.name.as_ref().map(DatabaseName::as_str);
    let owner = match state.owner.get() {
        Some(id) => Some(*id),
        None => archive::fixed_archive_id(&state.local, name).await?,
    };
    let cursor = match owner {
        Some(id) => state
            .receiver(id)
            .await?
            .peer_cursor(&NativeArchive::new(&state.archive, id))?,
        None => Vec::new(),
    };
    let rechecking = state.authority.current().rejected_primary;
    let mut credentials = state.control.secret.subscribe();
    let token = credentials.borrow_and_update().clone();
    let follow = async {
        if state.control.duplex {
            return duplex::follow(state, url, &token, cursor, rechecking).await;
        }
        let request = state
            .control
            .client
            .post(state.control_url(url, "stream")?)
            .bearer_auth(token)
            .header("content-type", "application/octet-stream")
            .body(cursor)
            .send();
        let reply = tokio::time::timeout(Duration::from_secs(60), request).await??;
        let status = reply.status();
        let proof = reply
            .headers()
            .get(ARCHIVE_PROOF)
            .context("missing native stream proof")?
            .to_str()?;
        let owner = state.bind_stream(proof).await?;
        ensure!(
            matches!(
                status,
                StatusCode::OK | StatusCode::NO_CONTENT | StatusCode::CONFLICT | StatusCode::GONE
            ),
            "replication peer returned {status}"
        );
        if status == StatusCode::GONE {
            // Only after checking the writer's archive proof. Keep the local
            // marker until a verified replacement has been fsynced.
            state
                .rebuilding
                .store(true, std::sync::atomic::Ordering::Release);
            anyhow::bail!(crate::native_archive::NativeHistoryExpired);
        }
        if status == StatusCode::CONFLICT {
            anyhow::bail!(crate::native_archive::NativeHistoryConflict);
        }
        let binding = NativeArchive::new(&state.archive, owner);
        let receiver = state.receiver(owner).await?;
        if status == StatusCode::OK {
            let body = stream::try_unfold(reply, |mut reply| async move {
                match tokio::time::timeout(Duration::from_secs(60), reply.chunk()).await {
                    Ok(Ok(chunk)) => Ok(chunk.map(|bytes| (bytes, reply))),
                    Ok(Err(err)) => Err(std::io::Error::other(err)),
                    Err(err) => Err(std::io::Error::new(std::io::ErrorKind::TimedOut, err)),
                }
            });
            receiver
                .apply_peer(&binding, Box::pin(body).into_async_read())
                .await?;
        }
        complete(state, receiver, rechecking)
    };
    tokio::select! {
        _ = credentials.changed() => anyhow::bail!("replication credentials changed"),
        result = follow => result,
    }
}

fn complete(state: &Shared, receiver: &NativeReplica, rechecking: bool) -> Result<()> {
    if rechecking {
        state.authority.accept_returned_primary()?;
    }
    ensure!(
        !state.authority.current().rejected_primary,
        "primary changed during replication"
    );
    state
        .rebuilding
        .store(false, std::sync::atomic::Ordering::Release);
    state.prepared.send_replace(true);
    state.installed(receiver);
    state.cold_reads.caught_up();
    anyhow::Ok(())
}
