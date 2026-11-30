//! A configured writer commits to its own journal. Replicas never campaign.
use super::*;
#[cfg(feature = "http")]
use hmac::{Hmac, Mac};
#[cfg(feature = "http")]
use sha2::Sha256;
use std::fs::File;

mod cold;
mod retention;
#[cfg(feature = "http")]
pub(super) use cold::verified_read_peer;
pub(super) use cold::{ColdReads, open_read};

pub(super) const ROLE_FILE: &str = ".limebase-fixed-role";

/// The lock stays with every database handle, including an embedded transaction
/// that outlives its service. Recovery takes the identical lock on both disks.
pub(super) fn open_disk(
    directory: &Path,
    archive: &Database,
    name: Option<&DatabaseName>,
    writer: bool,
) -> Result<(File, Database)> {
    let (lock, db, _, _) = open_disk_with_control(directory, archive, name, writer, None)?;
    Ok((lock, db))
}

#[cfg(test)]
fn open_disk_with_freshness(
    directory: &Path,
    archive: &Database,
    name: Option<&DatabaseName>,
    writer: bool,
) -> Result<(File, Database, bool)> {
    let (lock, db, fresh, _) = open_disk_with_control(directory, archive, name, writer, None)?;
    Ok((lock, db, fresh))
}

fn open_disk_with_control(
    directory: &Path,
    archive: &Database,
    name: Option<&DatabaseName>,
    writer: bool,
    control: Option<&Control>,
) -> Result<(File, Database, bool, Option<authority::Authority>)> {
    crate::open_local_store(directory)?;
    let lock = File::options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(directory.join(".limebase-fixed-lock"))?;
    lock.try_lock()
        .context("fixed database directory is already in use")?;
    let (fresh, authority) = authority::open(directory, archive, name, writer, control)?;
    let data = directory.join("data");
    let mut db = Database::new_local(
        Arc::new(crate::open_local_store(data)?),
        archive.prefix.clone(),
        archive.key,
    )
    .with_read_cache_bytes(archive.read_cache_bytes)
    .with_paged_checkpoints();
    db.fixed_disk_lock = Some(Arc::new(lock.try_clone()?));
    db.retention_checkpoint = Some(Arc::default());
    db.set_journal_archive(archive)?;
    db.checkpoint_index.clone_from(&archive.checkpoint_index);
    db.logger.clone_from(&archive.logger);
    db.track_uploads = archive.track_uploads;
    Ok((lock, db, fresh, authority))
}

pub(super) fn attach(
    control: Control,
    archive: Database,
    root: &Path,
    name: Option<&DatabaseName>,
) -> Result<Cluster> {
    let is_writer = control.writer == control.node;
    let directory = name.map_or_else(|| root.to_owned(), |n| n.replica_directory(root));
    let (_lock, primary, fresh_disk, authority) =
        open_disk_with_control(&directory, &archive, name, is_writer, Some(&control))?;
    let authority = authority.expect("cluster disk has an authority record");
    let node = name.map_or_else(|| Ok(control.node.clone()), |n| n.member_url(&control.node))?;
    let archive = archive.with_paged_checkpoints();
    // Keep the page cache separate from the writer/replica journal. Reading
    // an archived payload can never install an authoritative commit slot.
    let pages = ReadReplica::on_demand_handle(
        &archive,
        Arc::new(crate::open_local_store(directory.join("read-cache"))?),
    );
    let (_, bucket_reader) = archive.replica_readers(&pages)?;
    let mut local = primary.clone();
    local.publication_gate = Some(Default::default());
    local.read_only = true;
    local.replica_ready = Some(authority.replica_readiness.clone());
    let state = Arc::new(Shared {
        #[cfg(feature = "http")]
        replica_session: Default::default(),
        authority,
        role_changed: watch::Sender::new(()),
        transfer: Default::default(),
        primary,
        archive,
        prepared: watch::Sender::new(false),
        archive_progress: Default::default(),
        control,
        writer: Default::default(),
        cold_reads: ColdReads::new(fresh_disk),
        name: name.cloned(),
        node,
        local_reader: local.clone(),
        bucket_reader,
        local,
        local_reads: Default::default(),
        bucket_reads: Default::default(),
        position: watch::Sender::new(None),
        seed_download_complete: Default::default(),
        local_probe_started: Default::default(),
    });
    let tasks = start_role(&state);
    Ok(Cluster(Arc::new(Runtime {
        state,
        tasks: std::sync::Mutex::new(tasks),
    })))
}

// Every activation gets a new journal index, SQL writer, caches and publication
// gate. Handles retained by an old service stay bound to their own incarnation.
pub(super) fn fresh_primary(state: &Shared) -> Database {
    let disk = &state.primary;
    let mut db = Database::new_local(
        disk.local_store.clone().expect("fixed disk is local"),
        disk.prefix.clone(),
        disk.key,
    )
    .with_read_cache_bytes(disk.read_cache_bytes)
    .with_paged_checkpoints();
    db.fixed_disk_lock.clone_from(&disk.fixed_disk_lock);
    db.retention_checkpoint
        .clone_from(&disk.retention_checkpoint);
    db.set_journal_archive(&state.archive)
        .expect("fresh activation uses the same fixed disk and archive");
    db.checkpoint_index.clone_from(&disk.checkpoint_index);
    db.logger.clone_from(&disk.logger);
    db.track_uploads = disk.track_uploads;
    db
}

// A single supervisor drops the old role's futures before starting the new ones.
fn start_role(state: &Arc<Shared>) -> Vec<JoinHandle<()>> {
    let mut changed = state.role_changed.subscribe();
    let shared = state.clone();
    let roles = tokio::spawn(async move {
        loop {
            changed.borrow_and_update();
            *shared.writer.write().unwrap() = None;
            shared.prepared.send_replace(false);
            shared.position.send_replace(None);
            *shared.archive_progress.lock().unwrap() = Default::default();
            // The initial disk handle lives across role changes. The next role
            // rebuilds its cursors; existing readers own their snapshots.
            *shared.primary.head_cache.lock().unwrap() = Default::default();
            *shared.primary.read_cache.lock().unwrap() = Default::default();
            let role = async {
                let role = shared.authority.current();
                let writer = role.writer == shared.control.node && shared.is_writer();
                let disk = if writer && role.generation != 0 {
                    fresh_primary(&shared)
                } else {
                    shared.primary.clone()
                };
                // Handoff or shutdown drops the role and cancels its cleanup worker.
                let mut workers = tokio::task::JoinSet::new();
                workers.spawn(retention::run(shared.clone(), disk.clone()));
                workers.spawn(monitor_local_storage(shared.clone(), !writer));
                if writer {
                    let db = disk.with_publication_gate();
                    serve_writer(shared.clone(), db, shared.archive.clone(), role).await;
                } else {
                    follow_writer(shared.clone(), disk, shared.archive.clone(), role).await;
                }
            };
            tokio::select! {
                biased;
                _ = changed.changed() => (),
                () = role => if !changed.has_changed().unwrap_or(false) { break; },
            }
        }
    });
    vec![roles, tokio::spawn(cold::refresh_on_demand(state.clone()))]
}

async fn serve_writer(
    state: Arc<Shared>,
    db: Database,
    archive: Database,
    role: authority::AuthorityState,
) {
    let mut delay = TICK;
    let mut changes = db.subscribe_publications();
    let verified_empty = loop {
        let prepare = async {
            let identity = if state.control().single_node {
                "standalone"
            } else {
                state.control().node.as_str()
            };
            let name = state.name.as_ref().map(DatabaseName::as_str);
            let empty = if let Some(grant) = role.grant.as_ref() {
                archive::prepare_transferred_writer(&db, grant, name).await?;
                false
            } else {
                archive::prepare_fixed_writer(&db, &archive, name, identity).await?
            };
            #[cfg(feature = "http")]
            state.bind_session_domain(
                archive::fixed_archive_id(&db, name)
                    .await?
                    .context("prepared writer has no verified archive identity")?,
            )?;
            let head = db.committed_head().await?;
            state.position.send_replace(head);
            anyhow::Ok(empty)
        };
        match prepare.await {
            Ok(empty) => break empty,
            Err(err) => db.warn(
                super::LOG_TARGET,
                format_args!("Preparing database {}: {err:#}", db.prefix),
            ),
        }
        tokio::time::sleep(delay).await;
        delay = (delay * 2).min(IDLE_INTERVAL);
    };
    state
        .local
        .replica_ready
        .as_ref()
        .expect("local reader")
        .installed
        .store(true, std::sync::atomic::Ordering::Release);
    let (backup, requests) = archive::backup_channel();
    *state.writer.write().unwrap() = Some(Writer {
        generation: role.generation,
        db: db.clone(),
        feed: Arc::new(super::feed_cache::FeedCache::new(db.clone())),
        backup,
    });
    state.prepared.send_replace(true);
    let track = async {
        loop {
            changes.borrow_and_update();
            let uncertain = match db.committed_head().await {
                Ok(head) => {
                    if let Some(receipt) = head {
                        state
                            .archive_progress
                            .lock()
                            .unwrap()
                            .applied(receipt.revision);
                    }
                    state.position.send_if_modified(|previous| {
                        if *previous == head {
                            return false;
                        }
                        *previous = head;
                        true
                    });
                    // Cancellation can notify before an in-flight local append
                    // reaches disk. Retry only while that outcome is unknown.
                    db.attempted_revision() > head.map_or(0, |r| r.revision)
                }
                Err(err) => {
                    db.warn(
                        module_path!(),
                        format_args!("Reading fixed writer position: {err:#}"),
                    );
                    true
                }
            };
            tokio::select! {
                result = changes.changed() => if result.is_err() { return; },
                _ = tokio::time::sleep(IDLE_INTERVAL), if uncertain => (),
            }
        }
    };
    tokio::join!(
        track,
        state.announce_primary(),
        archive::run_fixed(state.clone(), db.clone(), archive, verified_empty, requests)
    );
}

async fn follow_writer(
    state: Arc<Shared>,
    disk: Database,
    archive: Database,
    role: authority::AuthorityState,
) {
    let quarantine = disk.prefix.child("fixed-replica-conflict");
    let mut delay = TICK;
    let mut replica = loop {
        if let Err(err) = state.authority.check_health() {
            disk.warn(
                module_path!(),
                format_args!("Checking replica authority: {err}"),
            );
            return;
        }
        match disk.store.head(&quarantine).await {
            Ok(_) => {
                disk.warn(
                    module_path!(),
                    format_args!(
                        "Replica directory has a conflicting history; offline recovery is required"
                    ),
                );
                return;
            }
            Err(object_store::Error::NotFound { .. }) => (),
            Err(err) => {
                disk.warn(module_path!(), format_args!("Checking replica disk: {err}"));
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(IDLE_INTERVAL);
                continue;
            }
        }
        if role.rejected_primary {
            // Either a signed move or the original primary accepting this exact
            // disk's cursor can clear an endpoint mismatch. A local fork stays
            // quarantined by the separate check above.
            let (discovery, _) = tokio::join!(
                state.discover_primary(),
                tokio::time::timeout(
                    IDLE_INTERVAL,
                    stream::recheck_returned_primary(&state, &disk, &role)
                )
            );
            if let Err(e) = discovery {
                disk.warn(
                    module_path!(),
                    format_args!("Looking up the replacement primary: {e:#}"),
                );
            }
            tokio::time::sleep(delay).await;
            delay = (delay * 2).min(IDLE_INTERVAL);
            continue;
        }
        let open = async {
            let identity =
                archive::fixed_archive_id(&disk, state.name.as_ref().map(DatabaseName::as_str))
                    .await?;
            ensure!(
                state
                    .authority
                    .granted_archive()
                    .is_none_or(|grant| identity == Some(grant)),
                "replica archive identity differs from its handoff grant"
            );
            ensure!(
                identity.is_some() || disk.record(1).await?.is_none(),
                "stored replica history has no archive identity"
            );
            #[cfg(feature = "http")]
            if let Some(id) = identity {
                state.bind_session_domain(id)?;
            }
            archive::verify_local_journal(&disk).await?;
            anyhow::Ok(ReadReplica::resume_cluster(&disk, state.local.clone()).await?)
        };
        match open.await {
            Ok(replica) => break replica,
            Err(err) => disk.warn(
                module_path!(),
                format_args!("Opening fixed replica: {err:#}"),
            ),
        }
        tokio::time::sleep(delay).await;
        delay = (delay * 2).min(IDLE_INTERVAL);
    };
    state.position.send_replace(replica.position());
    state.prepared.send_replace(true);
    let primary = state.database_url(&role.writer);
    let mut active = state.prepared.subscribe();
    tokio::select! {
        biased;
        _ = active.wait_for(|prepared| !*prepared) => (),
        () = replicate(&state, &disk, &archive, &primary, role.generation, &mut replica) => (),
    }
}

async fn replicate(
    state: &Shared,
    disk: &Database,
    archive: &Database,
    primary: &Url,
    generation: u64,
    replica: &mut ReadReplica,
) {
    let mut delay = TICK;
    let mut connection = None;
    loop {
        let before = replica.position();
        if let Err(err) =
            stream::follow(state, primary, generation, replica, connection.take()).await
        {
            disk.warn(
                module_path!(),
                format_args!("Following fixed writer {primary}: {err:#}"),
            );
            if err.is::<archive::WriterArchiveChanged>() {
                reject_primary(state, generation);
                return;
            }
            if matches!(err.downcast_ref(), Some(crate::Error::Conflict(_))) {
                quarantine_replica(state, err.to_string()).await;
                return;
            }
        }
        // A backup may lag this replica. Apply only complete authenticated
        // successors and retain every slot for offline recovery.
        let catch_up = async {
            // A failed connection is the discovery trigger. Healthy streams
            // never poll the bucket or other peers for routing.
            if let Err(e) = state.discover_primary().await {
                disk.warn(
                    module_path!(),
                    format_args!("Looking up the primary: {e:#}"),
                );
            }
            // A local checkpoint can advance while the primary is offline,
            // even if the archive has no new commits or is unreachable.
            replica.refresh_caught_up_history().await?;
            let Some((archive_id, through)) = archive::bind_backup(
                disk,
                archive,
                state.name.as_ref().map(DatabaseName::as_str),
                state.writer_url().as_str(),
            )
            .await?
            else {
                return Ok(());
            };
            state.bind_session_domain(archive_id)?;
            if let Some(local) = replica.position() {
                verify_overlap(state, archive, local, through).await?;
                if through.revision >= local.revision {
                    state.authority.confirm_history(generation)?;
                }
            }
            let verifier = replica.replay_verifier();
            {
                use futures_util::TryStreamExt;
                let start = replica
                    .position()
                    .map_or(1, |r| r.revision.saturating_add(1));
                if through.revision.saturating_sub(start) >= crate::commit_group::WINDOW {
                    let windows = archive::prefetch::windows(archive, start, through.revision);
                    futures_util::pin_mut!(windows);
                    while let Some((_, group)) = windows.try_next().await? {
                        apply_confirmed_group(state, archive, replica, &verifier, &group).await?;
                    }
                }
            }
            while replica.position().map_or(0, |r| r.revision) < through.revision {
                apply_archive_group(state, archive, replica, &verifier, through.revision).await?;
            }
            anyhow::Ok(())
        };
        tokio::select! {
            result = catch_up => {
                if let Err(err) = result {
                    disk.warn(module_path!(), format_args!("Archive catch-up paused: {err:#}"));
                }
            }
            link = stream::reconnect(state, primary) => {
                connection = Some(link);
                delay = TICK;
                continue;
            }
        }
        if replica.position() != before {
            delay = TICK;
        }
        tokio::time::sleep(delay).await;
        delay = (delay * 2).min(IDLE_INTERVAL);
    }
}

async fn apply_archive_group(
    state: &Shared,
    archive: &Database,
    replica: &mut ReadReplica,
    verifier: &Database,
    through: u64,
) -> Result<()> {
    let after = replica.position();
    let start = after
        .map_or(0, |r| r.revision)
        .checked_add(1)
        .context("archive revision overflow")?;
    let group = archive::confirmed_group(archive, start, through).await?;
    apply_confirmed_group(state, archive, replica, verifier, &group).await
}

async fn apply_confirmed_group(
    state: &Shared,
    archive: &Database,
    replica: &mut ReadReplica,
    verifier: &Database,
    group: &crate::commit_group::Group,
) -> Result<()> {
    loop {
        let position = replica
            .apply_archive_batch(archive, group, verifier)
            .await?;
        state.position.send_replace(Some(position));
        if position.revision == group.end() {
            break;
        }
    }
    Ok(())
}

fn withdraw_replica(state: &Shared) {
    state.prepared.send_replace(false);
    state.position.send_replace(None);
    state
        .local
        .replica_ready
        .as_ref()
        .expect("fixed replica")
        .installed
        .store(false, std::sync::atomic::Ordering::Release);
}

pub(super) fn reject_primary(state: &Shared, generation: u64) {
    if let Err(err) = state.authority.reject_primary(generation, || {
        state.role_changed.send_replace(());
        withdraw_replica(state);
    }) {
        state.local.warn(
            module_path!(),
            format_args!("Recording mismatched primary: {err:#}"),
        );
    }
}

// A proven history conflict survives every change of primary.
async fn quarantine_replica(state: &Shared, reason: String) {
    withdraw_replica(state);
    let disk = state.local.clone();
    let record = tokio::spawn(async move {
        let path = disk.prefix.child("fixed-replica-conflict");
        let reason = bytes::Bytes::from(reason);
        loop {
            match disk.create_immutable(&path, reason.clone()).await {
                Ok(()) => return,
                Err(object_store::Error::AlreadyExists { .. })
                    if disk.confirm_local_object(&path).await.is_ok() =>
                {
                    return;
                }
                Err(err) => disk.warn(
                    module_path!(),
                    format_args!("Marking divergent replica: {err}"),
                ),
            }
            tokio::time::sleep(IDLE_INTERVAL).await;
        }
    });
    let _ = record.await;
}

// An independently signed checkpoint can start a new image. Check the last
// common slot explicitly before reading or extending either local history.
async fn verify_overlap(
    state: &Shared,
    archive: &Database,
    local: Receipt,
    through: Receipt,
) -> Result<()> {
    let revision = local.revision.min(through.revision);
    let remote = if revision == through.revision {
        Some(through)
    } else {
        let group = archive::confirmed_group(archive, revision, through.revision).await?;
        Some(
            archive
                .decode_record(group.member(revision)?, revision)?
                .receipt,
        )
    }
    .context("archive is missing the common revision")?;
    let local = if revision == local.revision {
        Some(local)
    } else {
        state.local.receipt_at(revision).await?
    }
    .context("replica is missing the common revision")?;
    if local != remote {
        // The two authenticated histories disagree. Continuing to serve the
        // old branch after discovering the mismatch would expose discarded rows.
        let err = anyhow::anyhow!("archive and local replica diverged at revision {revision}");
        if !state.is_writer() {
            quarantine_replica(state, err.to_string()).await;
        }
        return Err(err);
    }
    Ok(())
}

// Fixed replicas do not maintain a membership directory. Sign their advertised
// database URL so a load balancer can send the next request on an open session
// to another replica without letting client-supplied batons choose a proxy target.
#[cfg(feature = "http")]
pub(super) struct SessionDomain {
    pub(super) archive: Uuid,
    pub(super) proof: String,
    pub(super) baton_prefix: String,
}

impl Shared {
    // Peers learn this immutable UUID while verifying a local journal, an
    // authenticated writer stream, or a confirmed archive snapshot. Routing
    // stays in memory and existing batons remain valid after a writer move.
    fn bind_session_domain(&self, _id: Uuid) -> Result<()> {
        #[cfg(feature = "http")]
        {
            let domain = self.replica_session.get_or_init(|| {
                let node = self.node.as_str().as_bytes();
                let sig = session_mac(self, _id, node).finalize().into_bytes();
                SessionDomain {
                    archive: _id,
                    proof: hex::encode(archive::fixed_identity(
                        &self.local,
                        _id,
                        self.name.as_ref().map(DatabaseName::as_str),
                    )),
                    baton_prefix: format!("{}-{}.replica.", hex::encode(node), hex::encode(sig)),
                }
            });
            ensure!(domain.archive == _id, "replica session archive changed");
        }
        Ok(())
    }

    pub(super) async fn bind_stream(&self, proof: &str) -> Result<Uuid> {
        let id = archive::bind_stream(
            &self.local,
            self.name.as_ref().map(DatabaseName::as_str),
            self.authority.granted_archive(),
            proof,
        )
        .await?;
        self.bind_session_domain(id)?;
        Ok(id)
    }
}

#[cfg(feature = "http")]
fn session_mac(state: &Shared, archive: Uuid, node: &[u8]) -> Hmac<Sha256> {
    let mut mac = Hmac::<Sha256>::new_from_slice(&state.local.key).expect("valid HMAC key");
    mac.update(b"limebase/fixed-replica-session\0");
    mac.update(archive.as_bytes());
    mac.update(
        state
            .name
            .as_ref()
            .map_or("", DatabaseName::as_str)
            .as_bytes(),
    );
    mac.update(&[0]);
    mac.update(state.local.prefix.as_ref().as_bytes());
    mac.update(&[0]);
    mac.update(node);
    mac
}

#[cfg(feature = "http")]
pub(super) fn replica_url(state: &Shared, owner: &str) -> Option<Url> {
    let (node, signature) = owner.split_once('-')?;
    if node.len() > (2048 + 280) * 2 || signature.len() != 64 {
        return None;
    }
    let node = hex::decode(node).ok()?;
    session_mac(state, state.replica_session.get()?.archive, &node)
        .verify_slice(&hex::decode(signature).ok()?)
        .ok()?;
    Url::parse(std::str::from_utf8(&node).ok()?).ok()
}

#[cfg(test)]
mod tests;
