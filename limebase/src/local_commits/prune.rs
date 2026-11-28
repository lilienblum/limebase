//! Release sealed writer journals only after the bucket confirms the last
//! receipt. Every process and outstanding filesystem operation pins its epoch
//! with a shared file lock. Cleanup takes the exclusive lock without waiting.
use std::{
    fs::{self, File},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use futures_util::TryStreamExt;
use object_store::local::LocalFileSystem;
use uuid::Uuid;

use crate::{Database, Error, Receipt, Record, Result};

const LEASE: &str = "writer-use.lock";

pub(super) async fn open(dir: PathBuf) -> Result<(Arc<LocalFileSystem>, File)> {
    tokio::task::spawn_blocking(move || {
        let store = crate::open_local_store(&dir)?;
        let lock = File::options()
            .create(true)
            .truncate(false)
            .write(true)
            .read(true)
            .open(dir.join(LEASE))?;
        lock.lock_shared()?;
        Ok((Arc::new(store), lock))
    })
    .await
    .map_err(object_store::Error::from)?
}

pub(super) struct Maintenance {
    namespace: PathBuf,
    last: Mutex<Option<Instant>>,
}

impl Maintenance {
    pub(super) fn new(namespace: PathBuf) -> Self {
        Self {
            namespace,
            last: Default::default(),
        }
    }

    pub(super) fn schedule(&self, remote: &Database, epoch: Receipt) {
        let mut last = self.last.lock().unwrap();
        if last.is_some_and(|t| t.elapsed() < Duration::from_secs(600)) {
            return;
        }
        *last = Some(Instant::now());
        let remote = remote.clone();
        let dir = self.namespace.clone();
        tokio::spawn(async move {
            if let Err(err) = prune(&remote, &dir, epoch).await {
                eprintln!(
                    "Could not prune writer journals for {}: {err}",
                    remote.storage_prefix()
                );
            }
        });
    }
}

pub(super) async fn prune(remote: &Database, namespace: &Path, epoch: Receipt) -> Result<()> {
    let entries = match fs::read_dir(namespace) {
        Ok(entries) => entries,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(err.into()),
    };
    for entry in entries {
        let entry = entry?;
        if !entry.file_type()?.is_dir() {
            continue;
        }
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        if let Some(id) = name
            .strip_prefix("pruned-")
            .and_then(|s| Uuid::parse_str(s).ok())
        {
            remove(namespace.join(format!("pruned-{id}"))).await?;
            continue;
        }
        let Some(id) = Uuid::parse_str(name).ok().filter(|id| *id != epoch.id) else {
            continue;
        };
        // A lost or superseded suffix remains available for offline inspection.
        if let Err(err) = prune_epoch(remote, &entry.path(), id, epoch.revision).await {
            eprintln!("Retaining writer journal {id}: {err}");
        }
    }
    Ok(())
}

async fn prune_epoch(remote: &Database, dir: &Path, id: Uuid, before: u64) -> Result<()> {
    let lock = File::options()
        .read(true)
        .write(true)
        .open(dir.join(LEASE))?;
    match lock.try_lock() {
        Ok(()) => (),
        Err(std::fs::TryLockError::WouldBlock) => return Ok(()),
        Err(std::fs::TryLockError::Error(err)) => return Err(err.into()),
    }

    let store = Arc::new(LocalFileSystem::new_with_prefix(dir)?);
    let local = Database::new_local(store, remote.prefix.clone(), remote.key);
    let anchor = local
        .store
        .get(&local.prefix.child("writer-base-v1"))
        .await?
        .bytes()
        .await?;
    let base: Receipt =
        serde_json::from_slice(&anchor).map_err(|e| Error::Invalid(e.to_string()))?;
    if base.revision >= before {
        return Ok(());
    }
    let tip = last_receipt(&local, id, base).await?;
    if tip.revision < before && remote.receipt_at(tip.revision).await? == Some(tip) {
        let retired = dir.with_file_name(format!("pruned-{id}"));
        fs::rename(dir, &retired)?;
        drop(lock);
        remove(retired).await?;
    }
    Ok(())
}

pub(super) async fn last_receipt(local: &Database, id: Uuid, base: Receipt) -> Result<Receipt> {
    // Enumerate physical group starts. A group may contain several receipts.
    let mut slots = local.store.list(Some(&local.prefix.child("commits")));
    let mut last_slot = None;
    while let Some(slot) = slots.try_next().await? {
        let revision = crate::local_publication::slot_revision(&local.prefix, &slot.location)
            .ok_or_else(|| Error::Invalid("unexpected file in local journal".into()))?;
        last_slot = Some(revision.max(last_slot.unwrap_or(0)));
    }
    if let Some(start) = last_slot {
        let group = local
            .physical_group(local.store.as_ref(), start)
            .await?
            .ok_or_else(|| Error::Invalid("missing last local publication".into()))?;
        let record = Record::decode(group.member(group.end())?, group.end())?;
        if record.epoch.is_none_or(|e| e.id != id) {
            return Err(Error::Invalid("unexpected epoch in writer journal".into()));
        }
        Ok(record.receipt)
    } else {
        Ok(base)
    }
}

async fn remove(dir: PathBuf) -> Result<()> {
    tokio::task::spawn_blocking(move || match fs::remove_dir_all(dir) {
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
        result => result,
    })
    .await
    .map_err(object_store::Error::from)??;
    Ok(())
}
