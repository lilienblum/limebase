//! LocalFileSystem supports atomic create, but not PutMode::Update. Compare
//! the full lease under a process-shared lock and atomically replace its file.
//! The stable lock inode is never replaced or removed. File readers therefore
//! see a complete old or new lease while crashed writers release their locks.
use std::fs::{File, OpenOptions, TryLockError};
use std::io::{Read, Write};

use object_store::UpdateVersion;

use super::{Lease, MAX_LEASE_BYTES};
use crate::{Error, Result};

pub(super) async fn update(
    lease: &crate::local_publication::LocalObject,
    before: &Lease,
    bytes: Vec<u8>,
) -> Result<UpdateVersion> {
    let lease = lease.clone();
    let before = before.clone();
    tokio::task::spawn_blocking(move || {
        let path = &lease.path;
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path.with_extension("lock"))?;
        // A live takeover carries a short-lived vote. Never queue one behind
        // a suspended process: the next tick obtains fresh approval and retries.
        match lock.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => {
                return Err(object_store::Error::Precondition {
                    path: path.display().to_string(),
                    source: "lease update in progress".into(),
                }
                .into());
            }
            Err(TryLockError::Error(err)) => return Err(err.into()),
        }
        let mut current = Vec::new();
        File::open(path)?
            .take(MAX_LEASE_BYTES + 1)
            .read_to_end(&mut current)?;
        if current.len() as u64 > MAX_LEASE_BYTES {
            return Err(Error::Invalid("oversized cluster lease".into()));
        }
        if Lease::decode(&current)? != before {
            return Err(object_store::Error::Precondition {
                path: path.display().to_string(),
                source: "lease changed".into(),
            }
            .into());
        }
        // Every updater holds the same lock, so a retry can reuse the staging
        // file left behind by a crash. Never truncate the visible lease.
        let staging = path.with_extension("next");
        let mut file = File::create(&staging)?;
        file.write_all(&bytes)?;
        file.sync_all()?;
        drop(file);
        std::fs::rename(staging, path)?;
        lease.sync_directories()?;
        // Subsequent updates on this instance compare the full previous lease.
        Ok(UpdateVersion {
            e_tag: None,
            version: None,
        })
    })
    .await
    .map_err(object_store::Error::from)?
}
