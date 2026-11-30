//! Read-only views of confirmed archive history. A page fault can populate the
//! disposable cache, never the local commit journal that gates write receipts.
use super::*;
use std::sync::Mutex;
use tokio::sync::Notify;

const RECHECK: Duration = Duration::from_secs(10);
const READ_TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Default)]
struct Checked {
    last_finished: Option<Instant>,
    from_index: bool,
    requested_minimum: u64,
    caught_up: Option<Instant>,
    snapshot: Option<(Receipt, Database)>,
}

impl Checked {
    fn due(&self, minimum: u64) -> bool {
        self.last_finished.is_none_or(|t| t.elapsed() >= RECHECK)
            || self.from_index
                && self
                    .snapshot
                    .as_ref()
                    .is_some_and(|(r, _)| r.revision < minimum)
    }
}

pub(in crate::cluster) struct ColdReads {
    fresh_disk: bool,
    checked: Mutex<Checked>,
    requested: Notify,
    completed: watch::Sender<Option<String>>,
}

impl ColdReads {
    pub(super) fn new(fresh_disk: bool) -> Self {
        Self {
            fresh_disk,
            checked: Mutex::default(),
            requested: Notify::new(),
            completed: watch::Sender::new(None),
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
        if checked.caught_up.is_none_or(|t| t.elapsed() >= RECHECK) && checked.due(0) {
            self.requested.notify_one();
        }
    }

    fn request(&self, minimum: u64) -> bool {
        let mut checked = self.checked.lock().unwrap();
        if !checked.due(minimum) {
            return false;
        }
        checked.requested_minimum = checked.requested_minimum.max(minimum);
        self.requested.notify_one();
        true
    }

    fn next_request(&self) -> Option<u64> {
        let mut checked = self.checked.lock().unwrap();
        let minimum = std::mem::take(&mut checked.requested_minimum);
        checked.due(minimum).then_some(minimum)
    }
}

async fn refresh(state: &Shared, minimum: u64) -> Result<bool> {
    let reads = &state.cold_reads;
    let db = &state.bucket_reader;
    let writer = state.writer_url();
    let identity = if state.control().single_node {
        "standalone"
    } else {
        writer.as_str()
    };
    let old = reads.snapshot(0);
    // A delayed index may stay at the previous revision indefinitely.
    // Periodic refreshes must discover later canonical confirmations too.
    let index_minimum = old
        .as_ref()
        .map_or(minimum, |(r, _)| minimum.max(r.revision.saturating_add(1)));
    let (archive_id, tip, indexed) = archive::verified_read_snapshot(
        &state.local,
        db,
        state.name.as_ref().map(DatabaseName::as_str),
        identity,
        !state.is_writer(),
        index_minimum,
    )
    .await?;
    let from_index = indexed.as_ref().is_some_and(|history| {
        history.revision() == tip.receipt.revision && history.revision() >= index_minimum
    });
    state.bind_session_domain(archive_id)?;
    if !state.is_writer()
        && let Some(local) = state.local_position()
    {
        verify_overlap(state, db, local, tip.receipt).await?;
    }
    if let Some((old_tip, _)) = &old {
        ensure!(
            old_tip.revision <= tip.receipt.revision,
            "archive moved backwards"
        );
        if *old_tip == tip.receipt {
            return Ok(from_index);
        }
        ensure!(
            db.stored_receipt_at(old_tip.revision).await? == Some(*old_tip),
            "archive no longer contains cached snapshot"
        );
    }
    let mut history = old
        .and_then(|(_, db)| db.pinned_history.as_deref().cloned())
        .unwrap_or_default();
    if let Some(index) = indexed {
        history.remember(index);
    }
    let pinned = db.at_confirmed_tip(&tip, history).await?;
    reads.checked.lock().unwrap().snapshot = Some((tip.receipt, pinned));
    Ok(from_index)
}

pub(super) async fn refresh_on_demand(state: Arc<Shared>) {
    loop {
        let reads = &state.cold_reads;
        reads.requested.notified().await;
        let can_read = if state.is_writer() {
            state.cold_reads.fresh_disk && !state.writer_ready()
        } else {
            *state.prepared.borrow()
        };
        if can_read && let Some(minimum) = reads.next_request() {
            // This task owns the entire verification. A client can time out
            // or disconnect without restarting the archive walk for everyone.
            let result = refresh(&state, minimum).await;
            let mut checked = reads.checked.lock().unwrap();
            checked.from_index = matches!(result, Ok(true));
            checked.last_finished = Some(Instant::now());
            reads
                .completed
                .send_replace(result.err().map(|e| format!("{e:#}")));
        }
    }
}

async fn archive_read(state: &Shared, minimum: u64) -> Result<(Database, crate::Transaction)> {
    let reads = &state.cold_reads;
    let mut completed = reads.completed.subscribe();
    let wait = async {
        loop {
            if let Some(snapshot) = reads.snapshot(minimum) {
                reads.refresh_if_old();
                return Ok::<_, anyhow::Error>(snapshot);
            }
            if !reads.request(minimum) {
                // The worker may have installed a suitable snapshot between
                // the first lookup and our attempt to request a refresh.
                if let Some(snapshot) = reads.snapshot(minimum) {
                    return Ok(snapshot);
                }
                if let Some(reason) = completed.borrow().as_ref() {
                    anyhow::bail!("checking archive snapshot: {reason}");
                }
                anyhow::bail!("no confirmed archive snapshot at the requested revision");
            }
            completed.changed().await?;
        }
    };
    let (_, db) = tokio::time::timeout(READ_TIMEOUT, wait).await??;
    let tx = db.begin_cached_read(&state.bucket_reads).await?;
    Ok((db, tx))
}

pub(in crate::cluster) async fn open_read(
    state: &Shared,
    minimum: u64,
) -> Result<(Database, crate::Transaction)> {
    if state.is_writer() {
        let Some(mut db) = state.writer_db() else {
            ensure!(
                state.cold_reads.fresh_disk,
                "writer disk is under verification"
            );
            return archive_read(state, minimum).await;
        };
        db.read_only = true;
        let tx = db.begin_cached_read(&state.local_reads).await?;
        ensure!(
            tx.receipt().revision > minimum,
            "requested revision is not locally available"
        );
        return Ok((db, tx));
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
    let result = archive_read(state, minimum).await?;
    ensure!(
        *state.prepared.borrow(),
        "replica has a conflicting history"
    );
    Ok(result)
}

#[cfg(feature = "http")]
pub(in crate::cluster) async fn verified_read_peer(state: &Shared, minimum: u64) -> Option<Url> {
    if state.is_writer() || !*state.prepared.borrow() {
        return None;
    }
    let role = state.authority.current();
    let url = state.database_url(&role.writer);
    let response = state
        .control()
        .client
        .get(url.join("cluster/v1/status").ok()?)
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
    if role.generation != state.authority.generation()
        || state.is_writer()
        || !status.write_ready
        || status.node != url.as_str()
        || state
            .authority
            .location()
            .is_some_and(|l| l.disk != status.disk_id || l.generation != status.writer_generation)
    {
        return None;
    }
    if let Err(err) = state.bind_stream(&proof).await {
        if err.is::<archive::WriterArchiveChanged>() {
            reject_primary(state, role.generation);
        }
        return None;
    }
    if status.applied_revision.unwrap_or(0) < minimum {
        return None;
    }
    (role.generation == state.authority.generation() && *state.prepared.borrow()).then_some(url)
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::FutureExt;

    #[test]
    fn a_read_fence_ahead_of_the_index_triggers_one_canonical_refresh() {
        let reads = ColdReads::new(true);
        let db = Database::new(
            Arc::new(object_store::memory::InMemory::new()),
            "cold".into(),
            [3; 32],
        );
        let receipt = Receipt {
            revision: 7,
            id: uuid::Uuid::new_v4(),
        };
        {
            let mut checked = reads.checked.lock().unwrap();
            checked.snapshot = Some((receipt, db));
            checked.last_finished = Some(Instant::now());
            checked.from_index = true;
        }
        assert!(!reads.request(7));
        assert!(reads.request(10));
        assert!(reads.request(8));
        assert!(reads.requested.notified().now_or_never().is_some());
        assert!(reads.requested.notified().now_or_never().is_none());
        assert_eq!(reads.next_request(), Some(10));

        // A canonical check that also comes up short can use the ordinary
        // retry interval without polling R2 for every waiting client.
        reads.checked.lock().unwrap().from_index = false;
        assert!(!reads.request(10));
        reads.checked.lock().unwrap().last_finished = Some(Instant::now() - RECHECK);
        assert!(reads.request(10));
    }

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

        reads.checked.lock().unwrap().last_finished = Some(Instant::now());
        reads.refresh_if_old();
        assert!(reads.requested.notified().now_or_never().is_none());
    }
}
