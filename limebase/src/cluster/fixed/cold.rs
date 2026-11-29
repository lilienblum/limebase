//! Read-only views of confirmed archive history. A page fault can populate the
//! disposable cache, never the local commit journal that gates write receipts.
use super::*;
use std::sync::Mutex;
use tokio::sync::{Mutex as AsyncMutex, Notify};

const RECHECK: Duration = Duration::from_secs(10);
const READ_TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Default)]
struct Checked {
    last_attempt: Option<Instant>,
    caught_up: Option<Instant>,
    snapshot: Option<(Receipt, Database)>,
}

pub(in crate::cluster) struct ColdReads {
    fresh_disk: bool,
    checked: Mutex<Checked>,
    refresh: AsyncMutex<()>,
    requested: Notify,
}

impl ColdReads {
    pub(super) fn new(fresh_disk: bool) -> Self {
        Self {
            fresh_disk,
            checked: Mutex::default(),
            refresh: AsyncMutex::default(),
            requested: Notify::new(),
        }
    }

    pub(in crate::cluster) fn caught_up(&self) {
        self.checked.lock().unwrap().caught_up = Some(Instant::now());
    }

    pub(in crate::cluster) fn revision(&self) -> Option<u64> {
        self.checked
            .lock()
            .unwrap()
            .snapshot
            .as_ref()
            .map(|(receipt, _)| receipt.revision)
    }

    fn snapshot(&self, minimum: u64) -> Option<(Receipt, Database)> {
        self.checked
            .lock()
            .unwrap()
            .snapshot
            .clone()
            .filter(|(r, _)| r.revision >= minimum)
    }

    fn refresh_if_old(&self) {
        let checked = self.checked.lock().unwrap();
        if checked.caught_up.is_none_or(|t| t.elapsed() >= RECHECK)
            && checked.last_attempt.is_none_or(|t| t.elapsed() >= RECHECK)
        {
            self.requested.notify_one();
        }
    }
}

async fn refresh(state: &Shared, complete: bool) -> Result<()> {
    let reads = &state.cold_reads;
    let _single = reads.refresh.lock().await;
    {
        let mut checked = reads.checked.lock().unwrap();
        if !complete && checked.last_attempt.is_some_and(|t| t.elapsed() < RECHECK) {
            return Ok(());
        }
        checked.last_attempt = Some(Instant::now());
    }
    let db = &state.bucket_reader;
    let identity = if state.control().single_node {
        "standalone"
    } else {
        state.control().writer.as_str()
    };
    let tip = archive::verified_read_tip(
        &state.local,
        db,
        state.name.as_ref().map(DatabaseName::as_str),
        identity,
        complete,
        !state.is_writer(),
    )
    .await?
    .context("archive has no confirmed read snapshot")?;
    if !state.is_writer()
        && let Some(local) = state.local_position()
    {
        verify_overlap(&state.local, db, local, tip.receipt).await?;
    }
    let old = reads.snapshot(0);
    if let Some((old_tip, _)) = &old {
        ensure!(
            old_tip.revision <= tip.receipt.revision,
            "archive moved backwards"
        );
        if *old_tip == tip.receipt {
            return Ok(());
        }
        ensure!(
            db.receipt_at(old_tip.revision).await? == Some(*old_tip),
            "archive no longer contains cached snapshot"
        );
    }
    let mut history = old
        .and_then(|(_, db)| db.pinned_history.as_deref().cloned())
        .unwrap_or_default();
    if tip.is_checkpoint() {
        // The signed tip identifies this entire image, including its range
        // map. Older pages and metadata are not prerequisites for reading it.
        history = crate::History::default();
        history.push(tip.clone())?;
    } else if history.revision() == 0
        && let Some(index) = db.shared_recovery_index().await
        && index.revision() <= tip.receipt.revision
    {
        history = index;
    }
    db.scan_through(&mut history, tip.receipt.revision).await?;
    ensure!(
        history.last() == Some(&tip),
        "archive has a gap or differs from its confirmed tip"
    );
    let mut pinned = db.clone();
    pinned.pinned_history = Some(Arc::new(history));
    reads.checked.lock().unwrap().snapshot = Some((tip.receipt, pinned));
    Ok(())
}

pub(super) async fn refresh_on_demand(state: Arc<Shared>) {
    loop {
        state.cold_reads.requested.notified().await;
        // A request may exhaust its foreground budget while walking a large
        // history. Finish the walk once in the background, even if clients
        // disconnect or keep retrying the same read.
        let remaining = state
            .cold_reads
            .checked
            .lock()
            .unwrap()
            .last_attempt
            .and_then(|t| RECHECK.checked_sub(t.elapsed()));
        if let Some(remaining) = remaining {
            tokio::time::sleep(remaining).await;
        }
        let can_read = if state.is_writer() {
            state.cold_reads.fresh_disk && state.writer.get().is_none()
        } else {
            *state.prepared.borrow()
        };
        if can_read {
            let _ = refresh(&state, false).await;
        }
    }
}

async fn archive_read(
    state: &Shared,
    minimum: u64,
    complete: bool,
) -> Result<(Database, crate::Transaction)> {
    match tokio::time::timeout(READ_TIMEOUT, refresh(state, complete)).await {
        Ok(result) => result?,
        Err(timeout) => {
            state.cold_reads.requested.notify_one();
            return Err(timeout.into());
        }
    }
    let (_, db) = state
        .cold_reads
        .snapshot(minimum)
        .context("no confirmed archive snapshot at the requested revision")?;
    let tx = db.begin_cached_read(&state.bucket_reads).await?;
    Ok((db, tx))
}

pub(in crate::cluster) async fn open_read(
    state: &Shared,
    minimum: u64,
) -> Result<(Database, crate::Transaction)> {
    if state.is_writer() {
        if state.writer.get().is_none() {
            ensure!(
                state.cold_reads.fresh_disk,
                "writer disk is under verification"
            );
            return archive_read(state, minimum, false).await;
        }
        let tx = state
            .local_reader
            .begin_cached_read(&state.local_reads)
            .await?;
        ensure!(
            tx.receipt().revision > minimum,
            "requested revision is not locally available"
        );
        return Ok((state.local_reader.clone(), tx));
    }
    ensure!(
        *state.prepared.borrow(),
        "replica is not initialized or has a conflicting history"
    );
    let local = state.local_position().filter(|r| r.revision >= minimum);
    state.cold_reads.refresh_if_old();
    if let Some((_, db)) = state
        .cold_reads
        .snapshot(minimum)
        .filter(|(r, _)| local.is_none_or(|local| local.revision < r.revision))
        && let Ok(tx) = db.begin_cached_read(&state.bucket_reads).await
    {
        ensure!(
            *state.prepared.borrow(),
            "replica has a conflicting history"
        );
        return Ok((db, tx));
    }
    if let Some(position) = local {
        let db = &state.local_reader;
        let tx = db
            .begin_verified_replica_read(&state.local_reads, position)
            .await?;
        ensure!(
            *state.prepared.borrow() && tx.receipt().revision > minimum.max(1),
            "requested replica snapshot is unavailable"
        );
        return Ok((db.clone(), tx));
    }
    let result = archive_read(state, minimum, false).await?;
    ensure!(
        *state.prepared.borrow(),
        "replica has a conflicting history"
    );
    Ok(result)
}

#[cfg(feature = "http")]
pub(in crate::cluster) async fn open_recovering_writer_read(
    state: &Shared,
) -> Result<(Database, crate::Transaction)> {
    ensure!(
        state.is_writer() && state.cold_reads.fresh_disk && state.writer.get().is_none(),
        "writer unavailable"
    );
    let result = archive_read(state, 0, true).await?;
    // Once the local writer can admit commits, the caller must route through
    // it; an archive snapshot might predate one of its new receipts.
    ensure!(state.writer.get().is_none(), "local writer became ready");
    Ok(result)
}

#[cfg(feature = "http")]
pub(in crate::cluster) async fn verified_read_peer(
    state: &Shared,
    minimum: u64,
) -> Option<(Url, String)> {
    if state.is_writer() || !*state.prepared.borrow() {
        return None;
    }
    let url = state.database_url(&state.control().writer);
    let response = state
        .control()
        .client
        .get(url.join("cluster/v1/status?brief=true").ok()?)
        .bearer_auth(state.control().token())
        .timeout(TICK)
        .send()
        .await
        .ok()?
        .error_for_status()
        .ok()?;
    let proof = response
        .headers()
        .get(stream::ARCHIVE_PROOF)?
        .to_str()
        .ok()?
        .to_owned();
    let status: PeerStatus = response.json().await.ok()?;
    if !status.write_ready || status.node != url.as_str() {
        return None;
    }
    if let Err(err) = archive::bind_stream(
        &state.local,
        state.name.as_ref().map(DatabaseName::as_str),
        &proof,
    )
    .await
    {
        if err.is::<archive::WriterArchiveChanged>() {
            quarantine_replica(state, err.to_string()).await;
        }
        return None;
    }
    if status.applied_revision.unwrap_or(0) < minimum {
        return None;
    }
    (*state.prepared.borrow()).then_some((url, proof))
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::FutureExt;

    #[tokio::test]
    async fn a_caught_up_replica_keeps_warm_reads_local_and_coalesces_stale_checks() {
        let reads = ColdReads::new(false);
        reads.caught_up();
        reads.refresh_if_old();
        assert!(reads.requested.notified().now_or_never().is_none());

        reads.checked.lock().unwrap().caught_up = Some(Instant::now() - RECHECK);
        reads.refresh_if_old();
        reads.refresh_if_old();
        assert!(reads.requested.notified().now_or_never().is_some());
        assert!(reads.requested.notified().now_or_never().is_none());

        reads.checked.lock().unwrap().last_attempt = Some(Instant::now());
        reads.refresh_if_old();
        assert!(reads.requested.notified().now_or_never().is_none());
    }
}
