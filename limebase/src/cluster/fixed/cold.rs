//! Read-only views of confirmed archive history. A page fault can populate the
//! disposable cache independently of the local position used for write receipts.
use super::*;
use std::sync::Mutex;
use tokio::sync::Notify;

const RECHECK: Duration = Duration::from_secs(10);
const READ_TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Default)]
struct Checked {
    last_finished: Option<Instant>,
    caught_up: Option<Instant>,
    snapshot: Option<(Receipt, Database)>,
}

impl Checked {
    fn due(&self) -> bool {
        self.last_finished.is_none_or(|t| t.elapsed() >= RECHECK)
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
        if checked.caught_up.is_none_or(|t| t.elapsed() >= RECHECK) && checked.due() {
            self.requested.notify_one();
        }
    }

    fn request(&self) -> bool {
        if !self.checked.lock().unwrap().due() {
            return false;
        }
        self.requested.notify_one();
        true
    }
}

async fn refresh(state: &Shared) -> Result<()> {
    let owner = state
        .archive
        .read_owner()
        .await?
        .context("no native archive owner")?;
    ensure!(owner.get_version_num() == 4, "invalid native archive owner");
    let archive = NativeArchive::new(&state.archive, owner);
    let tip = archive
        .tip()
        .await?
        .context("no confirmed native archive checkpoint")?;
    let receipt = tip.receipt().context("archive has no committed revision")?;
    state.bind_archive(owner).await?;
    if let Some((old, _)) = state.cold_reads.snapshot(0) {
        ensure!(old.revision <= receipt.revision, "archive moved backwards");
        if old == receipt {
            return Ok(());
        }
    }
    let engine = crate::native_archive::cold_snapshot(&archive, &tip).await?;
    let mut view = state.local.clone();
    view.native_reader = Some(Arc::new(NativeRead::cold(engine, Some(receipt))));
    if let Some(local) = state.local_position() {
        let revision = local.revision.min(receipt.revision);
        let local = state
            .local
            .receipt_at(revision)
            .await?
            .context("missing local native receipt")?;
        if view.receipt_at(revision).await? != Some(local) {
            if !state.is_writer() {
                quarantine(state);
            }
            anyhow::bail!("divergent native archive at revision {revision}");
        }
    }
    if let Some((old, _)) = state.cold_reads.snapshot(0) {
        ensure!(
            view.receipt_at(old.revision).await? == Some(old),
            "archive no longer contains cached snapshot"
        );
    }
    state.cold_reads.checked.lock().unwrap().snapshot = Some((receipt, view));
    Ok(())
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
        if can_read && reads.checked.lock().unwrap().due() {
            // This task owns the entire verification. A client can time out
            // or disconnect without restarting the archive walk for everyone.
            let result = refresh(&state).await;
            let mut checked = reads.checked.lock().unwrap();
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
            if !reads.request() {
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
    let tx = db.begin().await?;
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
        let tx = db.begin().await?;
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
        && let Ok(tx) = db.begin().await
    {
        ensure!(
            *state.prepared.borrow(),
            "replica has a conflicting history"
        );
        return Ok((db, tx));
    }
    if local.is_some() {
        let db = &state.local;
        let tx = db.begin().await?;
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
        .control
        .client
        .get(url.join("cluster/v1/status").ok()?)
        .bearer_auth(state.control.token())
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
    if state.authority.current().rejected_primary
        || state.is_writer()
        || !status.write_ready
        || (!state.control.configured_only && status.node != url.as_str())
    {
        return None;
    }
    if let Err(err) = state.bind_stream(&proof).await {
        if err.is::<archive::WriterArchiveChanged>() {
            reject_primary(state);
        }
        return None;
    }
    if status.applied_revision.unwrap_or(0) < minimum {
        return None;
    }
    (!state.authority.current().rejected_primary && *state.prepared.borrow()).then_some(url)
}
