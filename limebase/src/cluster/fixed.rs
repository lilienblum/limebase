//! A configured writer commits to its own journal. Replicas never campaign.
use super::*;
use hmac::{Hmac, Mac};
use sha2::Sha256;
use std::{fs::File, io::Write};

mod cold;
pub(super) use cold::{ColdReads, open_read};
#[cfg(feature = "http")]
pub(super) use cold::{open_recovering_writer_read, verified_read_peer};

pub(super) const ROLE_FILE: &str = ".limebase-fixed-role";

/// The lock stays with every database handle, including an embedded transaction
/// that outlives its service. Recovery takes the identical lock on both disks.
pub(super) fn open_disk(
    directory: &Path,
    archive: &Database,
    name: Option<&DatabaseName>,
    writer: bool,
) -> Result<(File, Database)> {
    let (lock, db, _) = open_disk_with_freshness(directory, archive, name, writer)?;
    Ok((lock, db))
}

fn open_disk_with_freshness(
    directory: &Path,
    archive: &Database,
    name: Option<&DatabaseName>,
    writer: bool,
) -> Result<(File, Database, bool)> {
    crate::open_local_store(directory)?;
    let lock = File::options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(directory.join(".limebase-fixed-lock"))?;
    lock.try_lock()
        .context("fixed database directory is already in use")?;
    let mut mac = Hmac::<Sha256>::new_from_slice(&archive.key)?;
    mac.update(b"limebase/fixed-disk\0");
    mac.update(&[u8::from(writer)]);
    mac.update(archive.prefix.as_ref().as_bytes());
    mac.update(&[0]);
    mac.update(name.map_or("", DatabaseName::as_str).as_bytes());
    let expected = mac.finalize().into_bytes();
    let marker = directory.join(ROLE_FILE);
    let data = directory.join("data");
    let fresh = match std::fs::read(&marker) {
        Ok(actual) => {
            ensure!(
                actual[..] == expected[..],
                "database directory role, name, key or storage prefix differs"
            );
            false
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            ensure!(
                !data.try_exists()? || data.read_dir()?.next().is_none(),
                "unmarked database directory contains data"
            );
            let mut tmp = tempfile::NamedTempFile::new_in(directory)?;
            tmp.write_all(&expected)?;
            tmp.as_file().sync_all()?;
            tmp.persist_noclobber(marker)?;
            true
        }
        Err(e) => return Err(e.into()),
    };
    #[cfg(unix)]
    File::open(directory)?.sync_all()?;
    let mut db = Database::new_local(
        Arc::new(crate::open_local_store(data)?),
        archive.prefix.clone(),
        archive.key,
    )
    .with_read_cache_bytes(archive.read_cache_bytes)
    .with_paged_checkpoints();
    db.fixed_disk_lock = Some(Arc::new(lock.try_clone()?));
    db.checkpoint_index.clone_from(&archive.checkpoint_index);
    db.logger.clone_from(&archive.logger);
    db.track_uploads = archive.track_uploads;
    Ok((lock, db, fresh))
}

pub(super) fn attach(
    control: Control,
    archive: Database,
    root: &Path,
    name: Option<&DatabaseName>,
) -> Result<Cluster> {
    let is_writer = control.writer == control.node;
    let directory = name.map_or_else(|| root.to_owned(), |n| n.replica_directory(root));
    let (_lock, primary, fresh_disk) =
        open_disk_with_freshness(&directory, &archive, name, is_writer)?;
    let url = |base: &Url| name.map_or_else(|| Ok(base.clone()), |n| n.member_url(base));
    let node = url(&control.node)?;
    let leader = url(&control.writer)?;
    let archive = archive.with_paged_checkpoints();
    // Keep the page cache separate from the writer/replica journal. Reading
    // an archived payload can never install an authoritative commit slot.
    let pages = ReadReplica::on_demand_handle(
        &archive,
        Arc::new(crate::open_local_store(directory.join("read-cache"))?),
    );
    let (_, bucket_reader) = archive.replica_readers(&pages)?;
    let mut local = primary.clone();
    local.read_only = true;
    if !is_writer {
        local.replica_ready = Some(Default::default());
    }
    let state = Arc::new(Shared {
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
        feed_cache: Default::default(),
        local_probe_started: Default::default(),
    });
    let mut tasks = Vec::new();
    if is_writer {
        tasks.push(tokio::spawn(serve_writer(state.clone(), primary, archive)));
    } else {
        tasks.push(tokio::spawn(follow_writer(
            state.clone(),
            primary,
            archive,
            leader,
        )));
        tasks.push(tokio::spawn(monitor_local_storage(state.clone())));
    }
    tasks.push(tokio::spawn(cold::refresh_on_demand(state.clone())));
    Ok(Cluster(Arc::new(Runtime {
        state,
        tasks: std::sync::Mutex::new(tasks),
    })))
}

async fn serve_writer(state: Arc<Shared>, db: Database, archive: Database) {
    let mut delay = TICK;
    let mut changes = db.subscribe_publications();
    let verified_empty = loop {
        let prepare = async {
            let identity = if state.control().single_node {
                "standalone"
            } else {
                state.control().node.as_str()
            };
            let empty = archive::prepare_fixed_writer(
                &db,
                &archive,
                state.name.as_ref().map(DatabaseName::as_str),
                identity,
            )
            .await?;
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
        .writer
        .set(db.clone())
        .ok()
        .expect("writer initialized once");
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
        archive::run_fixed(state.clone(), db.clone(), archive, verified_empty)
    );
}

async fn follow_writer(state: Arc<Shared>, disk: Database, archive: Database, leader: Url) {
    let quarantine = disk.prefix.child("fixed-replica-conflict");
    let mut delay = TICK;
    let mut replica = loop {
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
        let open = async {
            let identity =
                archive::fixed_archive_id(&disk, state.name.as_ref().map(DatabaseName::as_str))
                    .await?;
            ensure!(
                identity.is_some() || disk.record(1).await?.is_none(),
                "stored replica history has no archive identity"
            );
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
    let mut active = state.prepared.subscribe();
    tokio::select! {
        biased;
        _ = active.wait_for(|prepared| !*prepared) => (),
        () = replicate(&state, &disk, &archive, &leader, &mut replica) => (),
    }
}

async fn replicate(
    state: &Shared,
    disk: &Database,
    archive: &Database,
    leader: &Url,
    replica: &mut ReadReplica,
) {
    let mut delay = TICK;
    loop {
        let before = replica.position();
        if let Err(err) = stream::follow(state, leader, replica).await {
            disk.warn(
                module_path!(),
                format_args!("Following fixed writer {leader}: {err:#}"),
            );
            if matches!(err.downcast_ref(), Some(crate::Error::Conflict(_)))
                || err.is::<archive::WriterArchiveChanged>()
            {
                quarantine_replica(state, err.to_string()).await;
                return;
            }
        }
        // A backup may lag this replica. Apply only complete authenticated
        // successors and retain every slot for offline recovery.
        let catch_up = async {
            let Some(through) = archive::bind_backup(
                disk,
                archive,
                state.name.as_ref().map(DatabaseName::as_str),
                state.control().writer.as_str(),
            )
            .await?
            else {
                return Ok(());
            };
            if let Some(local) = replica.position() {
                verify_overlap(disk, archive, local, through).await?;
            }
            let mut next = replica
                .position()
                .map_or(1, |r| r.revision.saturating_add(1));
            while next <= through.revision {
                let end = archive::confirmed_group_end(archive, next, through.revision).await?;
                for _ in next..=end {
                    let change = archive
                        .change_after(replica.position())
                        .await?
                        .context("confirmed archive group is missing a revision")?;
                    let position = replica.apply_change(change).await?;
                    state.position.send_replace(Some(position));
                }
                next = end.checked_add(1).context("archive revision overflow")?;
            }
            anyhow::Ok(())
        };
        if let Ok(Err(err)) = tokio::time::timeout(IDLE_INTERVAL, catch_up).await {
            disk.warn(
                module_path!(),
                format_args!("Archive catch-up paused: {err:#}"),
            );
        }
        if replica.position() != before {
            delay = TICK;
        }
        tokio::time::sleep(delay).await;
        delay = (delay * 2).min(IDLE_INTERVAL);
    }
}

// An authenticated writer can report a conflicting identity on either its
// status route or its stream. Withdraw synchronously and finish recording the
// conflict even if the HTTP client disconnects or its read races another source.
async fn quarantine_replica(state: &Shared, reason: String) {
    if !state.prepared.send_replace(false) {
        return;
    }
    state.position.send_replace(None);
    state
        .local
        .replica_ready
        .as_ref()
        .expect("fixed replica")
        .installed
        .store(false, std::sync::atomic::Ordering::Release);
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
    disk: &Database,
    archive: &Database,
    local: Receipt,
    through: Receipt,
) -> Result<()> {
    let revision = local.revision.min(through.revision);
    let remote = if revision == through.revision {
        Some(through)
    } else {
        archive::confirmed_group_end(archive, revision, through.revision).await?;
        archive.receipt_at(revision).await?
    }
    .context("archive is missing the common revision")?;
    let local = if revision == local.revision {
        Some(local)
    } else {
        disk.receipt_at(revision).await?
    };
    ensure!(local == Some(remote), "archive and local replica diverged");
    Ok(())
}

// Fixed replicas do not maintain a membership directory. Sign their advertised
// database URL so a load balancer can send the next request on an open session
// to another replica without letting client-supplied batons choose a proxy target.
#[cfg(feature = "http")]
fn session_mac(state: &Shared, node: &[u8]) -> Hmac<Sha256> {
    let mut mac = Hmac::<Sha256>::new_from_slice(&state.local.key).expect("valid HMAC key");
    mac.update(b"limebase/fixed-replica-session\0");
    mac.update(
        state
            .database_url(&state.control().writer)
            .as_str()
            .as_bytes(),
    );
    mac.update(&[0]);
    mac.update(state.local.prefix.as_ref().as_bytes());
    mac.update(&[0]);
    mac.update(node);
    mac
}

#[cfg(feature = "http")]
pub(super) fn replica_owner(state: &Shared) -> String {
    let node = state.node.as_str().as_bytes();
    format!(
        "{}-{}",
        hex::encode(node),
        hex::encode(session_mac(state, node).finalize().into_bytes())
    )
}

#[cfg(feature = "http")]
pub(super) fn replica_url(state: &Shared, owner: &str) -> Option<Url> {
    let (node, signature) = owner.split_once('-')?;
    if node.len() > (2048 + 280) * 2 || signature.len() != 64 {
        return None;
    }
    let node = hex::decode(node).ok()?;
    session_mac(state, &node)
        .verify_slice(&hex::decode(signature).ok()?)
        .ok()?;
    Url::parse(std::str::from_utf8(&node).ok()?).ok()
}

#[cfg(test)]
mod tests;
