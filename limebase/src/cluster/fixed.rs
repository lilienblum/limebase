//! A configured writer commits to its own journal. Replicas never campaign.
use super::*;
use hmac::{Hmac, Mac};
use sha2::Sha256;
use std::{fs::File, io::Write};

pub(super) const ROLE_FILE: &str = ".limebase-fixed-role";

/// The lock stays with every database handle, including an embedded transaction
/// that outlives its service. Recovery takes the identical lock on both disks.
pub(super) fn open_disk(
    directory: &Path,
    archive: &Database,
    name: Option<&DatabaseName>,
    writer: bool,
) -> Result<(File, Database)> {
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
    match std::fs::read(&marker) {
        Ok(actual) => ensure!(
            actual[..] == expected[..],
            "database directory role, name, key or storage prefix differs"
        ),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            ensure!(
                !data.try_exists()? || data.read_dir()?.next().is_none(),
                "unmarked database directory contains data"
            );
            let mut tmp = tempfile::NamedTempFile::new_in(directory)?;
            tmp.write_all(&expected)?;
            tmp.as_file().sync_all()?;
            tmp.persist_noclobber(marker)?;
        }
        Err(e) => return Err(e.into()),
    }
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
    Ok((lock, db))
}

pub(super) fn attach(
    coordinator: &Coordinator,
    archive: Database,
    root: &Path,
    name: Option<&DatabaseName>,
    writer_url: &Url,
) -> Result<Cluster> {
    let control = &coordinator.0.state;
    let is_writer = writer_url == &control.node;
    let directory = name.map_or_else(|| root.to_owned(), |n| n.replica_directory(root));
    let (_lock, primary) = open_disk(&directory, &archive, name, is_writer)?;
    let url = |base: &Url| name.map_or_else(|| Ok(base.clone()), |n| n.member_url(base));
    let node = url(&control.node)?;
    let leader = url(writer_url)?;
    // This ID scopes in-process SQL sessions and streams. It confers no authority.
    let epoch = Receipt {
        revision: 1,
        id: Uuid::new_v4(),
    };
    let mut local = primary.clone();
    local.read_only = true;
    if !is_writer {
        local.replica_ready = Some(Default::default());
    }
    let state = Arc::new(Shared {
        prepared: watch::Sender::new(false),
        archive_progress: Default::default(),
        coordinator: coordinator.clone(),
        name: name.cloned(),
        node,
        local_reader: local.clone(),
        bucket_reader: local.clone(),
        local,
        local_reads: Default::default(),
        bucket_reads: Default::default(),
        position: watch::Sender::new(None),
        seed_download_complete: Default::default(),
        feed_cache: Default::default(),
        local_probe_started: Default::default(),
        elected: watch::Sender::new(DatabaseRole {
            epoch: Some(epoch),
            leader: Some(leader.clone()),
            ..Default::default()
        }),
    });
    let tasks = if is_writer {
        vec![tokio::spawn(serve_writer(
            state.clone(),
            primary,
            archive,
            leader,
            epoch,
        ))]
    } else {
        vec![
            tokio::spawn(follow_writer(state.clone(), primary, archive, leader)),
            tokio::spawn(monitor_local_storage(state.clone())),
        ]
    };
    Ok(Cluster(Arc::new(Runtime { state, tasks })))
}

async fn serve_writer(
    state: Arc<Shared>,
    db: Database,
    archive: Database,
    leader: Url,
    epoch: Receipt,
) {
    let mut delay = TICK;
    let mut changes = db.subscribe_publications();
    loop {
        let prepare = async {
            let identity = if state.control().single_node {
                "standalone"
            } else {
                state.control().node.as_str()
            };
            archive::prepare_fixed_writer(
                &db,
                &archive,
                state.name.as_ref().map(DatabaseName::as_str),
                identity,
            )
            .await?;
            let head = db.ownership_head().await?;
            state.position.send_replace(head.map(|(tip, _)| tip));
            anyhow::Ok(())
        };
        match prepare.await {
            Ok(()) => break,
            Err(err) => db.warn(
                super::LOG_TARGET,
                format_args!("Preparing database {}: {err:#}", db.prefix),
            ),
        }
        tokio::time::sleep(delay).await;
        delay = (delay * 2).min(IDLE_INTERVAL);
    }
    state.elected.send_replace(DatabaseRole {
        epoch: Some(epoch),
        leader: Some(leader),
        writer: Some((db.clone(), epoch)),
        adoption_failed: false,
    });
    state.prepared.send_replace(true);
    let track = async {
        loop {
            changes.borrow_and_update();
            match db.ownership_head().await {
                Ok(head) => {
                    let position = head.map(|(tip, _)| tip);
                    state.position.send_if_modified(|previous| {
                        if *previous == position {
                            return false;
                        }
                        *previous = position;
                        true
                    });
                }
                Err(err) => db.warn(
                    module_path!(),
                    format_args!("Reading fixed writer position: {err:#}"),
                ),
            }
            if matches!(
                tokio::time::timeout(IDLE_INTERVAL, changes.changed()).await,
                Ok(Err(_))
            ) {
                return;
            }
        }
    };
    tokio::join!(
        track,
        archive::run_fixed(state.clone(), db.clone(), archive)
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
    delay = TICK;
    loop {
        let before = replica.position();
        if let Err(err) = stream::follow(&state, &leader, &mut replica).await {
            disk.warn(
                module_path!(),
                format_args!("Following fixed writer {leader}: {err:#}"),
            );
            if matches!(err.downcast_ref(), Some(crate::Error::Conflict(_)))
                || err.is::<archive::WriterArchiveChanged>()
            {
                state.prepared.send_replace(false);
                state.position.send_replace(None);
                let ready = state.local.replica_ready.as_ref().expect("fixed replica");
                ready
                    .installed
                    .store(false, std::sync::atomic::Ordering::Release);
                let reason = bytes::Bytes::from(err.to_string());
                loop {
                    match disk.create_immutable(&quarantine, reason.clone()).await {
                        Ok(()) => return,
                        Err(object_store::Error::AlreadyExists { .. })
                            if disk.confirm_local_object(&quarantine).await.is_ok() =>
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
            }
        }
        // A backup may lag this replica. Apply only complete authenticated
        // successors and retain every slot for offline recovery.
        let catch_up = async {
            archive::bind_backup(
                &disk,
                &archive,
                state.name.as_ref().map(DatabaseName::as_str),
            )
            .await?;
            while let Some(change) = archive.change_after(replica.position()).await? {
                let position = replica.apply_change(change).await?;
                state.position.send_replace(Some(position));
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

// Fixed replicas do not maintain a membership directory. Sign their advertised
// database URL so a load balancer can send the next request on an open session
// to another replica without letting client-supplied batons choose a proxy target.
#[cfg(feature = "http")]
fn session_mac(state: &Shared, node: &[u8]) -> Hmac<Sha256> {
    let mut mac =
        Hmac::<Sha256>::new_from_slice(state.control().secret.as_bytes()).expect("valid HMAC key");
    mac.update(b"limebase/fixed-replica-session\0");
    mac.update(
        state
            .control()
            .fixed_writer
            .as_ref()
            .unwrap()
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
