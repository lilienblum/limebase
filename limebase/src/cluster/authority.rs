//! Crash-durable disk role and replica admission state.
use super::{Control, Database, DatabaseName, Url, Uuid, fixed::ROLE_FILE};
use anyhow::{Context, Result, ensure};
use hmac::{Hmac, KeyInit, Mac};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use std::{
    fs::File,
    io::{Read, Write},
    path::{Path, PathBuf},
    sync::{
        Arc, RwLock,
        atomic::{AtomicBool, Ordering},
    },
};

pub(super) struct AuthorityState {
    pub writer: Url,
    pub rejected_primary: bool,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Marker {
    archive_prefix: String,
    // An authenticated response at the configured URL identified another archive.
    rejected_primary: bool,
    native_format: u8,
    disk_id: Uuid,
    created_as_writer: bool,
}

pub(super) struct Authority {
    directory: PathBuf,
    mac: Hmac<Sha256>,
    id: Uuid,
    writer: bool,
    configured_primary: Url,
    marker: RwLock<Marker>,
    poisoned: AtomicBool,
    quarantined: AtomicBool,
    pub(super) rebuilding: bool,
    pub(super) replica_readiness: Arc<crate::replica::ReplicaReadiness>,
}

fn marker_mac(key: &[u8; 32], name: Option<&DatabaseName>) -> Hmac<Sha256> {
    let mut mac = Hmac::<Sha256>::new_from_slice(key).expect("database key");
    mac.update(b"limebase/writer-authority\0");
    // SQL disks keep their established identity. The separator cannot occur in a name.
    if name.is_some_and(|n| n.primitive == super::databases::Primitive::Kv) {
        mac.update(b"kv\0");
    }
    mac.update(name.map_or("", DatabaseName::as_str).as_bytes());
    mac
}

fn persist(directory: &Path, key: &Hmac<Sha256>, marker: &Marker) -> Result<()> {
    let bytes = serde_json::to_vec(marker)?;
    let mut mac = key.clone();
    mac.update(&bytes);
    let mut staged = tempfile::NamedTempFile::new_in(directory)?;
    staged.write_all(&mac.finalize().into_bytes())?;
    staged.write_all(&bytes)?;
    staged.as_file().sync_all()?;
    staged.persist(directory.join(ROLE_FILE))?;
    crate::local_publication::open_directory(directory)?.sync_all()?;
    Ok(())
}

pub(super) fn open(
    directory: &Path,
    db: &Database,
    name: Option<&DatabaseName>,
    writer: bool,
    control: Option<&Control>,
) -> Result<(bool, Option<Authority>)> {
    // The caller holds the exclusive disk lock throughout loading and mutation.
    let key = marker_mac(&db.key, name);
    let loaded = load(directory, &key, writer)?;
    let fresh = loaded.is_none();
    let mut marker = match loaded {
        Some(marker) => marker,
        None => {
            let marker = Marker {
                archive_prefix: db.prefix.to_string(),
                rejected_primary: false,
                native_format: crate::storage_owner::FORMAT,
                disk_id: Uuid::new_v4(),
                created_as_writer: writer,
            };
            persist(directory, &key, &marker)?;
            marker
        }
    };
    ensure!(
        writer == marker.created_as_writer && marker.archive_prefix == db.prefix.as_ref(),
        "database directory role, name, key or storage prefix differs"
    );
    let quarantined = directory.join("native-conflict").try_exists()?;
    let rebuilding = marker.native_format != crate::storage_owner::FORMAT;
    if rebuilding {
        // Never downgrade a newer disk, convert a writer, or use a stale
        // replica as a recovery source. The marker authenticates the role,
        // key, name and namespace before we move any disposable state.
        ensure!(
            !writer
                && control.is_some()
                && !marker.rejected_primary
                && !quarantined
                && (1..crate::storage_owner::FORMAT).contains(&marker.native_format),
            "incompatible storage format, use a fresh disk"
        );
        let data = directory.join("data");
        ensure!(
            !data.join("storage-owner").try_exists()? && !data.join("main.db").try_exists()?,
            "replica directory contains primary data"
        );
        for name in ["data", "control"] {
            let path = directory.join(name);
            if path.try_exists()? {
                ensure!(
                    std::fs::symlink_metadata(&path)?.is_dir(),
                    "invalid replica cache"
                );
                std::fs::rename(
                    &path,
                    directory.join(format!("incompatible-{name}-{}", marker.disk_id)),
                )?;
            }
        }
        // A restart after either rename can resume with the old marker.
        crate::local_publication::open_directory(directory)?.sync_all()?;
        marker.native_format = crate::storage_owner::FORMAT;
        marker.disk_id = Uuid::new_v4();
        persist(directory, &key, &marker)?;
    }
    if !writer && control.is_none() {
        ensure!(
            !marker.rejected_primary && !quarantined,
            "replica history is quarantined; reconcile its source before recovery"
        );
    }
    // A previous process may have exited after rename but before directory sync.
    crate::local_publication::open_directory(directory)?.sync_all()?;
    Ok((
        fresh,
        control.map(|c| {
            let ready = crate::replica::ReplicaReadiness::default();
            ready
                .history_unverified
                .store(marker.rejected_primary, Ordering::Release);
            Authority {
                rebuilding,
                directory: directory.into(),
                mac: key,
                id: marker.disk_id,
                writer,
                configured_primary: c.writer.clone(),
                marker: RwLock::new(marker),
                poisoned: AtomicBool::new(false),
                quarantined: AtomicBool::new(quarantined),
                replica_readiness: Arc::new(ready),
            }
        }),
    ))
}

#[cfg(feature = "http")]
impl super::Cluster {
    /// Read the authenticated archive binding from a stopped node's database directory.
    /// Standalone databases have no archive binding.
    pub fn retained_archive_path(
        key: [u8; 32],
        name: Option<&DatabaseName>,
        directory: &Path,
    ) -> Result<Option<object_store::path::Path>> {
        if !DatabaseName::retained(directory)? {
            return Ok(None);
        }
        load(directory, &marker_mac(&key, name), true)?
            .map(|marker| Ok(object_store::path::Path::parse(marker.archive_prefix)?))
            .transpose()
    }
}

fn load(directory: &Path, key: &Hmac<Sha256>, writer: bool) -> Result<Option<Marker>> {
    match File::open(directory.join(ROLE_FILE)) {
        Ok(file) => {
            const LIMIT: u64 = 32 * 1024;
            let mut bytes = Vec::new();
            file.take(LIMIT + 1).read_to_end(&mut bytes)?;
            ensure!(
                bytes.len() as u64 <= LIMIT,
                "oversized database role marker"
            );
            let (tag, body) = bytes
                .split_at_checked(32)
                .context("invalid database role marker")?;
            let mut mac = (*key).clone();
            mac.update(body);
            mac.verify_slice(tag)
                .context("database directory role, name, key or storage prefix differs")?;
            Ok(Some(
                serde_json::from_slice(body).context("invalid database role marker")?,
            ))
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            let data = directory.join("data");
            ensure!(
                !directory.join("control").try_exists()?
                    && (!data.try_exists()?
                        || data.read_dir()?.next().is_none()
                        || writer
                            && data.join("main.db").is_file()
                            && data.join(".limebase-native.lock").is_file()),
                "unmarked database directory contains data"
            );
            Ok(None)
        }
        Err(error) => Err(error.into()),
    }
}

impl Authority {
    pub(super) fn check_health(&self) -> Result<()> {
        ensure!(
            !self.quarantined.load(Ordering::Acquire),
            "replica has a known conflicting history"
        );
        ensure!(
            !self.poisoned.load(Ordering::Acquire),
            "writer authority persistence is uncertain; restart with this disk"
        );
        Ok(())
    }

    pub(super) fn is_writer(&self) -> bool {
        self.writer && !self.poisoned.load(Ordering::Acquire)
    }

    pub(super) fn disk_id(&self) -> Uuid {
        self.id
    }

    pub(super) fn writer_url(&self) -> Url {
        self.configured_primary.clone()
    }

    pub(super) fn current(&self) -> AuthorityState {
        AuthorityState {
            writer: self.writer_url(),
            rejected_primary: self.marker.read().unwrap().rejected_primary,
        }
    }

    // Keep the read gate change under the same lock as the durable observation.
    pub(super) fn reject_primary(&self, withdraw: impl FnOnce()) -> Result<()> {
        let mut marker = self.marker.write().unwrap();
        self.check_health()?;
        if self.is_writer() || marker.rejected_primary {
            return Ok(());
        }
        let result = self.save(&mut marker, true);
        withdraw();
        result
    }

    pub(super) fn quarantine(&self) {
        // Serialize with acceptance of an earlier in-flight response.
        let _marker = self.marker.write().unwrap();
        self.quarantined.store(true, Ordering::Release);
        self.replica_readiness
            .history_unverified
            .store(true, Ordering::Release);
    }

    // The caller has verified the configured primary's archive proof and the
    // response accepting this replica's exact durable cursor.
    pub(super) fn accept_returned_primary(&self) -> Result<bool> {
        let mut marker = self.marker.write().unwrap();
        self.check_health()?;
        if self.is_writer() || !marker.rejected_primary {
            return Ok(false);
        }
        self.save(&mut marker, false)?;
        Ok(true)
    }

    fn save(&self, marker: &mut Marker, rejected_primary: bool) -> Result<()> {
        let next = Marker {
            rejected_primary,
            archive_prefix: marker.archive_prefix.clone(),
            ..*marker
        };
        if let Err(error) = persist(&self.directory, &self.mac, &next) {
            // Rename may already have succeeded when directory sync fails. The
            // next boot re-reads and syncs the actual marker before acting on it.
            self.poisoned.store(true, Ordering::Release);
            self.replica_readiness
                .history_unverified
                .store(true, Ordering::Release);
            return Err(error.context("persisting writer authority; restart with this disk"));
        }
        self.replica_readiness
            .history_unverified
            .store(next.rejected_primary, Ordering::Release);
        *marker = next;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_disk_keeps_its_role_across_restarts() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let db = Database::new(
            Arc::new(object_store::memory::InMemory::new()),
            "orders".into(),
            [3; 32],
        );
        assert!(open(directory.path(), &db, None, false, None)?.0);
        assert!(!open(directory.path(), &db, None, false, None)?.0);
        assert!(open(directory.path(), &db, None, true, None).is_err());
        Ok(())
    }

    #[test]
    fn an_old_handoff_marker_cannot_reenable_a_writer() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let db = Database::new(
            Arc::new(object_store::memory::InMemory::new()),
            "orders".into(),
            [3; 32],
        );
        for field in ["grant", "location"] {
            let mut body = serde_json::json!({
                "disk_id": Uuid::new_v4(),
                "created_as_writer": true
            });
            body[field] = serde_json::json!({});
            let body = serde_json::to_vec(&body)?;
            let mut mac = marker_mac(&db.key, None);
            mac.update(&body);
            let tag = mac.finalize().into_bytes();
            let signed = [&tag[..], body.as_slice()].concat();
            std::fs::write(directory.path().join(ROLE_FILE), signed)?;
            let error = open(directory.path(), &db, None, true, None)
                .err()
                .context("expected an old authority marker to be rejected")?;
            assert!(error.to_string().contains("invalid database role marker"));
        }
        Ok(())
    }

    #[tokio::test]
    async fn only_authenticated_older_read_replicas_can_rebuild() -> Result<()> {
        use crate::cluster::{ClusterConfig, DatabaseRole};
        let dir = tempfile::tempdir()?;
        let path = dir.path();
        let db = Database::new(
            Arc::new(object_store::memory::InMemory::new()),
            "tasks".into(),
            crate::tests::test_key(),
        );
        let key = marker_mac(&db.key, None);
        let mut marker = Marker {
            archive_prefix: db.prefix.to_string(),
            rejected_primary: false,
            native_format: crate::storage_owner::FORMAT - 1,
            disk_id: Uuid::new_v4(),
            created_as_writer: true,
        };
        let config = ClusterConfig::fixed(path, "test-role")?;
        let control = Control::new(
            &config,
            DatabaseRole::Replica(Url::parse("http://localhost:8787/")?),
            vec![],
        )?;
        persist(path, &key, &marker)?;
        let original = std::fs::read(path.join(ROLE_FILE))?;
        assert!(open(path, &db, None, true, Some(&control)).is_err());
        assert!(open(path, &db, None, false, Some(&control)).is_err());
        assert_eq!(std::fs::read(path.join(ROLE_FILE))?, original);
        marker.created_as_writer = false;
        marker.native_format = crate::storage_owner::FORMAT + 1;
        persist(path, &key, &marker)?;
        assert!(open(path, &db, None, false, Some(&control)).is_err());
        marker.native_format = crate::storage_owner::FORMAT - 1;
        persist(path, &key, &marker)?;
        std::fs::create_dir(path.join("data"))?;
        std::fs::create_dir(path.join("control"))?;
        std::fs::write(path.join("data/current"), b"old replica")?;
        assert!(open(path, &db, None, false, None).is_err());
        marker.rejected_primary = true;
        persist(path, &key, &marker)?;
        assert!(open(path, &db, None, false, Some(&control)).is_err());
        marker.rejected_primary = false;
        persist(path, &key, &marker)?;
        let (_, authority) = open(path, &db, None, false, Some(&control))?;
        assert!(authority.unwrap().rebuilding);
        assert!(!path.join("data").exists());
        assert!(!path.join("control").exists());
        assert_eq!(
            std::fs::read(path.join(format!("incompatible-data-{}/current", marker.disk_id)))?,
            b"old replica"
        );
        assert_eq!(
            load(path, &key, false)?.unwrap().native_format,
            crate::storage_owner::FORMAT
        );
        Ok(())
    }
}
