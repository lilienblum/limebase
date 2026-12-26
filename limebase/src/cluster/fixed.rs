//! A fixed writer commits to its encrypted native database. Replicas pull its flushed log.
use super::*;
#[cfg(feature = "http")]
use hmac::{Hmac, KeyInit, Mac};
#[cfg(feature = "http")]
use sha2::Sha256;
use std::fs::File;

mod cold;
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
    Database::check_node_directory(directory)?;
    let nested_archive = directory.join("archive");
    if nested_archive.try_exists()? {
        ensure!(
            archive.local_history_path()?
                == Some(super::databases::physical_path(&nested_archive)?),
            "node directory overlaps another backup"
        );
    }
    crate::open_local_store(directory)?;
    let lock = lock_disk(directory)?;
    Database::check_node_directory(directory)?;
    let (fresh, authority) = authority::open(directory, archive, name, writer, control)?;
    // The control store is already rooted at this database. Its fixed records
    // live directly under control/; their signatures bind the archive prefix.
    let mut db = Database::new_local(
        Arc::new(crate::open_local_store(directory.join("control"))?),
        archive.prefix.clone(),
        archive.key,
    );
    db.fixed_disk_lock = Some(Arc::new(lock.try_clone()?));
    db.logger.clone_from(&archive.logger);
    db.query_limits = archive.query_limits;
    db.read_only = true;
    Ok((lock, db, fresh, authority))
}

pub(super) fn lock_disk(directory: &Path) -> Result<File> {
    let lock = File::options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(directory.join(".limebase-fixed-lock"))?;
    lock.try_lock()
        .context("fixed database directory is already in use")?;
    Ok(lock)
}

pub(super) async fn activate_restored(
    metadata: &Database,
    name: Option<&DatabaseName>,
    owner: Uuid,
) -> Result<()> {
    ensure!(
        owner.get_version_num() == 4,
        "invalid native source identity"
    );
    archive::immutable(
        metadata,
        &"fixed-initialized".into(),
        archive::fixed_identity(metadata, owner, name.map(DatabaseName::as_str)),
    )
    .await
}

pub(super) fn attach(
    control: Control,
    archive: Database,
    root: &Path,
    name: Option<&DatabaseName>,
) -> Result<Cluster> {
    let writer = control.writer == control.node;
    let directory = name.map_or_else(|| root.to_owned(), |n| n.replica_directory(root));
    let (_lock, mut local, fresh, authority) =
        open_disk_with_control(&directory, &archive, name, writer, Some(&control))?;
    let authority = authority.expect("cluster disk authority");
    local.replica_ready = Some(authority.replica_readiness.clone());
    local.native_reader = Some(Arc::default());
    let node = name.map_or_else(|| Ok(control.node.clone()), |n| n.member_url(&control.node))?;
    let rebuilding = authority.rebuilding.into();
    let state = Arc::new(Shared {
        #[cfg(feature = "http")]
        replica_session: Default::default(),
        authority,
        archive,
        directory,
        receiver: Default::default(),
        owner: Default::default(),
        local_probe_started: Default::default(),
        control,
        name: name.cloned(),
        node,
        local,
        prepared: watch::Sender::new(false),
        archive_progress: Default::default(),
        writer: Default::default(),
        cold_reads: ColdReads::new(fresh),
        position: watch::Sender::new(None),
        seed_download_complete: Default::default(),
        rebuilding,
    });
    let role = state.clone();
    let mut tasks = vec![
        tokio::spawn(async move {
            if writer {
                serve_writer(role).await;
            } else {
                follow_writer(role).await;
            }
        }),
        tokio::spawn(cold::refresh_on_demand(state.clone())),
    ];
    if !writer {
        tasks.push(tokio::spawn(check_replica_disk(state.clone())));
    }
    Ok(Cluster(Arc::new(Runtime {
        state,
        tasks: std::sync::Mutex::new(tasks),
    })))
}

pub(super) async fn prepare_primary(
    metadata: &Database,
    archive: &Database,
    directory: &Path,
    database_name: Option<&DatabaseName>,
) -> Result<Database> {
    let data = directory.join("data");
    let name = database_name.map(DatabaseName::as_str);
    let bound = archive::fixed_archive_id(metadata, name).await?;
    ensure!(
        bound.is_none() || data.join("main.db").is_file(),
        "activated writer is missing its native database"
    );
    let mut db = Database::open(data, metadata.key).await?;
    activate_primary(metadata, archive, &db, database_name).await?;
    db.fixed_disk_lock.clone_from(&metadata.fixed_disk_lock);
    db.logger.clone_from(&archive.logger);
    db.query_limits = archive.query_limits;
    Ok(db)
}

pub(super) async fn activate_primary(
    metadata: &Database,
    archive: &Database,
    db: &Database,
    database_name: Option<&DatabaseName>,
) -> Result<()> {
    let name = database_name.map(DatabaseName::as_str);
    let bound = archive::fixed_archive_id(metadata, name).await?;
    let owner = db.native_source_id()?;
    if let Some(active) = bound {
        ensure!(
            active == owner,
            "writer disk does not match its activated native source"
        );
    } else {
        bind_primary_archive(metadata, archive, owner, name).await?;
        // An empty archive always begins with a full checkpoint.
        if database_name.is_some_and(DatabaseName::is_kv) {
            db.backup_full_if_changed(archive).await?;
        } else {
            db.backup(archive).await?;
        }
        activate_restored(metadata, database_name, owner).await?;
    }
    Ok(())
}

// Record the local source before claiming the remote prefix so a killed
// initializer can distinguish its own pending claim from another deployment.
pub(super) async fn bind_primary_archive(
    metadata: &Database,
    archive: &Database,
    owner: Uuid,
    name: Option<&str>,
) -> Result<()> {
    let intent = "native-bootstrap".into();
    let proof = archive::fixed_identity(metadata, owner, name);
    if let Some(existing) = crate::archive_reader::get_small(metadata, &intent).await? {
        ensure!(existing == proof, "native writer bootstrap changed");
    } else {
        ensure!(
            archive.checked_owner().await?.is_none(),
            "existing archive requires explicit recovery after fencing its writer"
        );
        archive::immutable(metadata, &intent, proof).await?;
    }
    ensure!(
        archive.claim_owner(owner).await? == owner,
        "archive belongs to another writer"
    );
    Ok(())
}

async fn serve_writer(state: Arc<Shared>) {
    let db = loop {
        let open = async {
            let db = prepare_primary(
                &state.local,
                &state.archive,
                &state.directory,
                state.name.as_ref(),
            )
            .await?;
            state.bind_session_domain(db.native_source_id()?)?;
            anyhow::Ok(db)
        };
        match open.await {
            Ok(db) => break db,
            Err(err) => state.local.warn(
                module_path!(),
                format_args!("Opening native primary {}: {err:#}", state.archive.prefix),
            ),
        }
        tokio::time::sleep(TICK).await;
    };
    let (backup, requests) = archive::backup_channel();
    state.local.native_reader.as_ref().unwrap().primary(&db);
    *state.writer.write().unwrap() = Some(Writer {
        db: db.clone(),
        backup,
    });
    let track = async {
        let mut changes = db.subscribe_publications();
        loop {
            changes.borrow_and_update();
            let head = match db.committed_head().await {
                Ok(head) => head,
                Err(err) => {
                    state.local.warn(
                        module_path!(),
                        format_args!("Native primary needs recovery: {err}"),
                    );
                    state.writer.write().unwrap().take();
                    state.prepared.send_replace(false);
                    state.position.send_replace(None);
                    return;
                }
            };
            if let Some(receipt) = head {
                state
                    .archive_progress
                    .lock()
                    .unwrap()
                    .applied(receipt.revision);
            }
            state.position.send_replace(head);
            state.prepared.send_replace(true);
            tokio::select! {
                result = changes.changed() => if result.is_err() { return; },
                _ = tokio::time::sleep(IDLE_INTERVAL) => (),
            }
        }
    };
    tokio::select! { () = track => (), () = archive::run_fixed(state.clone(), db.clone(), requests) => () }
}

impl Shared {
    pub(super) async fn receiver(&self, owner: Uuid) -> Result<&Arc<NativeReplica>> {
        let binding = NativeArchive::new(&self.archive, owner);
        let receiver = self
            .receiver
            .get_or_try_init(|| async {
                NativeReplica::open(&self.directory.join("data"), &binding).await
            })
            .await?;
        self.local
            .native_reader
            .as_ref()
            .unwrap()
            .replica(receiver, owner);
        Ok(receiver)
    }

    pub(super) fn installed(&self, receiver: &NativeReplica) {
        let tip = receiver.tip();
        let ready = tip.is_some() && !self.authority.current().rejected_primary;
        self.authority
            .replica_readiness
            .installed
            .store(ready, std::sync::atomic::Ordering::Release);
        self.seed_download_complete
            .store(ready, std::sync::atomic::Ordering::Release);
        self.position
            .send_replace(tip.and_then(|t| t.receipt()).filter(|_| ready));
    }
}

async fn check_replica_disk(state: Arc<Shared>) {
    loop {
        tokio::time::sleep(IDLE_INTERVAL).await;
        let Some(receiver) = state.receiver.get() else {
            continue;
        };
        if receiver.tip().is_none() {
            continue;
        }
        *state.local_probe_started.lock().unwrap() = Some(Instant::now());
        let reader = state
            .local
            .native_reader
            .as_ref()
            .expect("native replica view");
        if let Err(err) = reader.check_storage(&state.local).await {
            state.local.warn(
                module_path!(),
                format_args!("Checking native replica disk: {err}"),
            );
        }
        *state.local_probe_started.lock().unwrap() = None;
    }
}

async fn resume_replica(state: &Shared) -> Result<()> {
    ensure!(
        !state.directory.join("native-conflict").try_exists()?,
        "native replica history is quarantined"
    );
    let name = state.name.as_ref().map(DatabaseName::as_str);
    if let Some(owner) = archive::fixed_archive_id(&state.local, name).await? {
        state.bind_session_domain(owner)?;
        state.installed(state.receiver(owner).await?);
    } else {
        ensure!(
            NativeReplica::local_owner(&state.directory.join("data"), &state.archive)?.is_none(),
            "replica lost its durable source binding"
        );
    }
    state
        .prepared
        .send_replace(!state.authority.current().rejected_primary);
    Ok(())
}

async fn follow_writer(state: Arc<Shared>) {
    loop {
        match resume_replica(&state).await {
            Ok(()) => break,
            Err(err) => state.local.warn(
                module_path!(),
                format_args!("Opening native replica: {err:#}"),
            ),
        }
        tokio::time::sleep(TICK).await;
    }
    let primary = state.database_url(&state.writer_url());
    let mut delay = TICK;
    while state.authority.check_health().is_ok() {
        if follow_peer(&state, &primary).await {
            delay = TICK;
            continue;
        }
        if state.authority.check_health().is_err() {
            return;
        }
        if !state.authority.current().rejected_primary {
            // Keep trying the peer while a slow archive download runs. Only
            // the verified local installation serializes those two sources.
            let reconnect = async {
                loop {
                    tokio::time::sleep(IDLE_INTERVAL).await;
                    if follow_peer(&state, &primary).await
                        || state.authority.current().rejected_primary
                        || state.authority.check_health().is_err()
                    {
                        break;
                    }
                }
            };
            tokio::select! {
                result = catch_up_archive(&state) => {
                    if let Err(err) = result {
                        if err.is::<crate::native_archive::NativeHistoryConflict>() { quarantine(&state); return; }
                        state.local.warn(module_path!(),format_args!("Native archive catch-up: {err:#}"));
                    }
                },
                () = reconnect => continue,
            }
        }
        tokio::time::sleep(delay).await;
        delay = (delay * 2).min(IDLE_INTERVAL);
    }
}

async fn follow_peer(state: &Shared, primary: &Url) -> bool {
    if let Err(err) = stream::follow(state, primary).await {
        state
            .local
            .warn(module_path!(), format_args!("Following {primary}: {err:#}"));
        if err.is::<archive::WriterArchiveChanged>() {
            reject_primary(state);
        }
        if err.is::<crate::native_archive::NativeHistoryConflict>() {
            quarantine(state);
        }
        return false;
    }
    true
}

async fn catch_up_archive(state: &Shared) -> Result<()> {
    let owner = state
        .archive
        .read_owner()
        .await?
        .context("no archive owner")?;
    ensure!(owner.get_version_num() == 4, "invalid native archive owner");
    let binding = NativeArchive::new(&state.archive, owner);
    let tip = binding
        .tip()
        .await?
        .context("archive has no confirmed checkpoint")?;
    state.bind_archive(owner).await?;
    let receiver = state.receiver(owner).await?;
    if let Err(err) = receiver.advance(&binding, &tip).await {
        // A damaged latest payload need not strand a disposable follower.
        // The fallback must still advance its installed position. Only the
        // authenticated writer stream can mark it ready to serve again.
        if err.is::<crate::native_archive::NativeHistoryConflict>()
            || !state.rebuilding.load(std::sync::atomic::Ordering::Acquire)
            || !tip.has_fallback()
        {
            return Err(err);
        }
        let previous = binding.preceding(&tip).await?;
        receiver.advance(&binding, &previous).await?;
    }
    state.installed(receiver);
    Ok(())
}

fn withdraw_replica(state: &Shared) {
    state.prepared.send_replace(false);
    state
        .authority
        .replica_readiness
        .installed
        .store(false, std::sync::atomic::Ordering::Release);
    state.position.send_replace(None);
}

pub(super) fn reject_primary(state: &Shared) {
    if let Err(err) = state.authority.reject_primary(|| withdraw_replica(state)) {
        state.local.warn(
            module_path!(),
            format_args!("Persisting replica rejection: {err:#}"),
        );
    }
}

fn quarantine(state: &Shared) {
    reject_primary(state);
    state.authority.quarantine();
    withdraw_replica(state);
    let persist = || -> std::io::Result<()> {
        std::fs::File::create(state.directory.join("native-conflict"))?.sync_all()?;
        crate::local_publication::open_directory(&state.directory)?.sync_all()
    };
    if let Err(err) = persist() {
        state.local.warn(
            module_path!(),
            format_args!("Persisting native replica conflict: {err}"),
        );
    }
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
    // Peers learn this immutable UUID while verifying a retained native database, an
    // authenticated writer stream, or a confirmed archive snapshot. Routing
    // stays in memory and existing batons remain valid after a writer move.
    fn bind_session_domain(&self, id: Uuid) -> Result<()> {
        ensure!(
            *self.owner.get_or_init(|| id) == id,
            "native session identity changed"
        );
        #[cfg(feature = "http")]
        {
            let domain = self.replica_session.get_or_init(|| {
                let node = self.node.as_str().as_bytes();
                let sig = session_mac(self, id, node).finalize().into_bytes();
                SessionDomain {
                    archive: id,
                    proof: hex::encode(archive::fixed_identity(
                        &self.local,
                        id,
                        self.name.as_ref().map(DatabaseName::as_str),
                    )),
                    baton_prefix: format!("{}-{}.replica.", hex::encode(node), hex::encode(sig)),
                }
            });
            ensure!(domain.archive == id, "replica session archive changed");
        }
        Ok(())
    }

    async fn bind_archive(&self, owner: Uuid) -> Result<()> {
        if self.is_writer() {
            if let Some(activated) =
                archive::fixed_archive_id(&self.local, self.name.as_ref().map(DatabaseName::as_str))
                    .await?
            {
                ensure!(activated == owner, "backup belongs to another database");
            }
        } else {
            activate_restored(&self.local, self.name.as_ref(), owner).await?;
        }
        self.bind_session_domain(owner)
    }

    pub(super) async fn bind_stream(&self, proof: &str) -> Result<Uuid> {
        #[cfg(feature = "http")]
        if let Some(domain) = self.replica_session.get()
            && domain.proof == proof
        {
            return Ok(domain.archive);
        }
        let id = archive::bind_stream(
            &self.local,
            self.name.as_ref().map(DatabaseName::as_str),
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
