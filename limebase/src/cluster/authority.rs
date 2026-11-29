//! Local, crash-durable ownership of one database. The old writer records a grant
//! before it can send it. Only the named target disk can accept that grant.
use super::{Control, Database, DatabaseName, Receipt, Url, Uuid, fixed::ROLE_FILE, transport};
use anyhow::{Context, Result, ensure};
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use std::{
    fs::File,
    io::{Read, Write},
    path::{Path, PathBuf},
    sync::{
        RwLock,
        atomic::{AtomicBool, Ordering},
    },
};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WriterGrant {
    pub source: Url,
    pub source_id: Uuid,
    pub target: Url,
    pub target_id: Uuid,
    pub generation: u64,
    pub archive_id: Uuid,
    pub receipt: Option<Receipt>,
}

#[derive(Clone, Debug)]
pub(super) struct AuthorityState {
    pub writer: Url,
    pub generation: u64,
    pub grant: Option<WriterGrant>,
}

#[derive(Clone, Serialize, Deserialize)]
struct Marker {
    disk_id: Uuid,
    created_as_writer: bool,
    // Once a handoff involves this disk, its node URL is part of its identity.
    node: Option<Url>,
    grant: Option<WriterGrant>,
}

pub(super) struct Authority {
    directory: PathBuf,
    mac: Hmac<Sha256>,
    id: Uuid,
    node: Url,
    bootstrap_writer: Url,
    marker: RwLock<Marker>,
    writer: AtomicBool,
    poisoned: AtomicBool,
}

fn marker_mac(db: &Database, name: Option<&DatabaseName>) -> Hmac<Sha256> {
    let mut mac = Hmac::<Sha256>::new_from_slice(&db.key).expect("database key");
    mac.update(b"limebase/writer-authority\0");
    mac.update(db.prefix.as_ref().as_bytes());
    mac.update(&[0]);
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
    let key = marker_mac(db, name);
    let path = directory.join(ROLE_FILE);
    let fresh_marker = || Marker {
        disk_id: Uuid::new_v4(),
        created_as_writer: writer,
        node: None,
        grant: None,
    };
    let (fresh, marker) = match File::open(&path) {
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
            let mut mac = key.clone();
            mac.update(body);
            mac.verify_slice(tag)
                .context("database directory role, name, key or storage prefix differs")?;
            (false, serde_json::from_slice::<Marker>(body)?)
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            let data = directory.join("data");
            ensure!(
                !data.try_exists()? || data.read_dir()?.next().is_none(),
                "unmarked database directory contains data"
            );
            if let Some(c) = control {
                super::check_writer_peer(&c.node, &c.writer, &c.peers.read().unwrap())?;
            }
            let marker = fresh_marker();
            persist(directory, &key, &marker)?;
            (true, marker)
        }
        Err(error) => return Err(error.into()),
    };
    if let Some(c) = control {
        let writer = marker
            .grant
            .as_ref()
            .map_or(&c.writer, |grant| &grant.target);
        super::check_writer_peer(&c.node, writer, &c.peers.read().unwrap())?;
    }
    match (&marker.grant, control) {
        (Some(_), Some(c)) => ensure!(
            marker.node.as_ref() == Some(&c.node) && !c.single_node,
            "this transferred database disk is bound to its advertised node"
        ),
        (Some(grant), None) => ensure!(
            writer == (grant.target_id == marker.disk_id),
            "database directory has a different role"
        ),
        (None, _) => ensure!(
            writer == marker.created_as_writer,
            "database directory role, name, key or storage prefix differs"
        ),
    }
    // A previous process may have exited after rename but before directory sync.
    crate::local_publication::open_directory(directory)?.sync_all()?;
    Ok((
        fresh,
        control.map(|c| Authority {
            directory: directory.into(),
            mac: key,
            id: marker.disk_id,
            node: c.node.clone(),
            bootstrap_writer: c.writer.clone(),
            writer: AtomicBool::new(
                marker
                    .grant
                    .as_ref()
                    .map_or(writer, |g| g.target_id == marker.disk_id),
            ),
            poisoned: AtomicBool::new(false),
            marker: RwLock::new(marker),
        }),
    ))
}

enum Action<'a> {
    Relinquish,
    Acquire,
    Observe(&'a Url),
}

impl Authority {
    pub(super) fn check_health(&self) -> Result<()> {
        ensure!(
            !self.poisoned.load(Ordering::Acquire),
            "writer authority persistence is uncertain; restart with this disk"
        );
        Ok(())
    }

    pub(super) fn is_writer(&self) -> bool {
        self.writer.load(Ordering::Acquire)
    }

    pub(super) fn disk_id(&self) -> Uuid {
        self.id
    }

    pub(super) fn granted_archive(&self) -> Option<Uuid> {
        self.marker
            .read()
            .unwrap()
            .grant
            .as_ref()
            .map(|g| g.archive_id)
    }

    pub(super) fn generation(&self) -> u64 {
        self.marker
            .read()
            .unwrap()
            .grant
            .as_ref()
            .map_or(0, |g| g.generation)
    }

    pub(super) fn current(&self) -> AuthorityState {
        let marker = self.marker.read().unwrap();
        let grant = marker.grant.as_ref();
        AuthorityState {
            writer: grant.map_or_else(|| self.bootstrap_writer.clone(), |g| g.target.clone()),
            generation: grant.map_or(0, |g| g.generation),
            grant: grant.cloned(),
        }
    }

    pub(super) fn relinquish(&self, grant: &WriterGrant) -> Result<()> {
        self.record(grant, Action::Relinquish)
    }

    pub(super) fn validate_acquire(&self, grant: &WriterGrant) -> Result<()> {
        self.validate(&self.marker.read().unwrap(), grant, Action::Acquire)
    }

    pub(super) fn acquire(&self, grant: &WriterGrant) -> Result<()> {
        self.record(grant, Action::Acquire)
    }

    pub(super) fn observe(&self, grant: &WriterGrant, reporter: &Url) -> Result<()> {
        self.record(grant, Action::Observe(reporter))
    }

    fn validate(&self, marker: &Marker, grant: &WriterGrant, action: Action<'_>) -> Result<()> {
        ensure!(
            grant.source != grant.target && grant.source_id != grant.target_id,
            "handoff requires two distinct nodes and disks"
        );
        for url in [&grant.source, &grant.target] {
            let mut normalized = url.clone();
            transport::normalize(&mut normalized)?;
            ensure!(normalized == *url, "handoff address is not canonical");
        }
        match action {
            Action::Relinquish => ensure!(
                grant.source_id == self.id && grant.source == self.node,
                "handoff source is not this disk"
            ),
            Action::Acquire => ensure!(
                grant.target_id == self.id && grant.target == self.node,
                "handoff target is not this disk"
            ),
            Action::Observe(_) => ensure!(
                grant.target_id != self.id
                    && grant.source_id != self.id
                    && grant.source != self.node
                    && grant.target != self.node,
                "a handoff participant cannot observe its own grant"
            ),
        }
        self.check_health()?;
        if marker.grant.as_ref() == Some(grant) {
            return Ok(());
        }
        let previous = marker.grant.as_ref();
        let writer = previous.map_or(&self.bootstrap_writer, |g| &g.target);
        let generation = previous.map_or(0, |g| g.generation);
        ensure!(grant.generation > generation, "stale handoff generation");
        if let Action::Observe(reporter) = action {
            ensure!(
                reporter == writer && writer != &self.node,
                "handoff announcement did not come from this replica's current writer"
            );
        }
        let adjacent = generation.checked_add(1) == Some(grant.generation);
        // A fresh follower need not have seen previous generations. A retained
        // observer can also learn a later redirect from its authenticated writer.
        // Neither case permits skipping a generation when issuing a grant.
        if !matches!(action, Action::Observe(_)) || adjacent {
            ensure!(
                writer == &grant.source,
                "grant did not come from the current writer"
            );
        }
        if matches!(action, Action::Relinquish) {
            ensure!(
                adjacent,
                "handoff generation does not follow the previous grant"
            );
        }
        if let Some(prior) = previous {
            ensure!(
                prior.archive_id == grant.archive_id,
                "handoff archive changed"
            );
            if adjacent || matches!(action, Action::Acquire) {
                ensure!(
                    prior.target_id == grant.source_id,
                    "handoff source disk changed"
                );
            }
        }
        Ok(())
    }

    fn record(&self, grant: &WriterGrant, action: Action<'_>) -> Result<()> {
        let mut marker = self.marker.write().unwrap();
        self.validate(&marker, grant, action)?;
        if marker.grant.as_ref() == Some(grant) {
            return Ok(());
        }
        let mut next = marker.clone();
        next.node = Some(self.node.clone());
        next.grant = Some(grant.clone());
        if let Err(error) = persist(&self.directory, &self.mac, &next) {
            // Rename may already have succeeded when directory sync fails. The
            // next boot re-reads and syncs the actual marker before acting on it.
            self.poisoned.store(true, Ordering::Release);
            self.writer.store(false, Ordering::Release);
            return Err(error.context("persisting writer authority; restart with this disk"));
        }
        self.writer
            .store(grant.target_id == self.id, Ordering::Release);
        *marker = next;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::{ClusterConfig, DatabaseRole};
    use std::{fs, sync::Arc};
    fn mounted(dir: &Path, node: &str, writer: &str) -> Result<Authority> {
        let node = Url::parse(node)?;
        let writer = Url::parse(writer)?;
        let cfg = ClusterConfig::new(node.clone(), dir, "peers");
        let role = if writer == node {
            DatabaseRole::Writer
        } else {
            DatabaseRole::Replica(writer)
        };
        let control = Control::new(&cfg, role, vec![])?;
        let db = Database::new(
            Arc::new(object_store::memory::InMemory::new()),
            "orders".into(),
            [3; 32],
        );
        Ok(
            open(dir, &db, None, control.writer == node, Some(&control))?
                .1
                .unwrap(),
        )
    }

    #[test]
    fn named_disk_grant_survives_lost_delivery_and_stale_startup_roles() -> Result<()> {
        let a_dir = tempfile::tempdir()?;
        let b_dir = tempfile::tempdir()?;
        let c_dir = tempfile::tempdir()?;
        let a = "http://a/";
        let b = "http://b/";
        let c = "http://c/";
        let source = mounted(a_dir.path(), a, a)?;
        let target = mounted(b_dir.path(), b, a)?;
        let spectator = mounted(c_dir.path(), c, a)?;
        let grant = WriterGrant {
            generation: 1,
            source: Url::parse(a)?,
            target: Url::parse(b)?,
            source_id: source.disk_id(),
            target_id: target.disk_id(),
            archive_id: uuid::Builder::from_custom_bytes(*Uuid::new_v4().as_bytes()).into_uuid(),
            receipt: Some(Receipt {
                revision: 3,
                id: Uuid::new_v4(),
            }),
        };
        assert!(source.acquire(&grant).is_err());
        source.relinquish(&grant)?;
        drop(source);
        // The reply was lost. Reopening with the original writer command can
        // resend to the named disk but can never choose a second target.
        let returned = mounted(a_dir.path(), a, a)?;
        assert!(!returned.is_writer());
        returned.relinquish(&grant)?;
        assert!(
            returned
                .relinquish(&WriterGrant {
                    target: Url::parse(c)?,
                    target_id: spectator.disk_id(),
                    ..grant.clone()
                })
                .is_err()
        );
        assert!(spectator.acquire(&grant).is_err());
        spectator.observe(&grant, &grant.source)?;
        target.acquire(&grant)?;
        target.acquire(&grant)?;
        drop(target);
        let promoted = mounted(b_dir.path(), b, a)?;
        assert!(promoted.is_writer());
        assert!(mounted(b_dir.path(), c, a).is_err());
        let next = WriterGrant {
            generation: 2,
            source: grant.target.clone(),
            target: grant.source.clone(),
            source_id: grant.target_id,
            target_id: grant.source_id,
            ..grant.clone()
        };
        returned.validate_acquire(&WriterGrant {
            generation: 4,
            ..next.clone()
        })?;
        assert!(
            returned
                .validate_acquire(&WriterGrant {
                    generation: 4,
                    source_id: Uuid::new_v4(),
                    ..next.clone()
                })
                .is_err()
        );
        assert!(!returned.is_writer());
        assert!(
            returned
                .acquire(&WriterGrant {
                    source_id: Uuid::new_v4(),
                    ..next.clone()
                })
                .is_err()
        );
        promoted.relinquish(&next)?;
        returned.acquire(&next)?;
        let third = WriterGrant {
            generation: 3,
            source: grant.source.clone(),
            source_id: grant.source_id,
            target: Url::parse("http://d/")?,
            target_id: Uuid::new_v4(),
            ..next.clone()
        };
        assert!(spectator.observe(&third, &next.target).is_err());
        spectator.observe(&third, &grant.target)?;
        assert_eq!(spectator.current().writer, third.target);
        assert!(spectator.observe(&next, &grant.target).is_err());
        assert!(promoted.acquire(&grant).is_err());
        Ok(())
    }

    #[test]
    fn authority_io_failure_blocks_any_further_transfer_until_reopen() -> Result<()> {
        let root = tempfile::tempdir()?;
        let directory = root.path().join("disk");
        fs::create_dir(&directory)?;
        let source = mounted(&directory, "http://a/", "http://a/")?;
        let grant = WriterGrant {
            generation: 1,
            source: Url::parse("http://a/")?,
            target: Url::parse("http://b/")?,
            source_id: source.disk_id(),
            target_id: Uuid::new_v4(),
            archive_id: uuid::Builder::from_custom_bytes(*Uuid::new_v4().as_bytes()).into_uuid(),
            receipt: None,
        };
        let moved = root.path().join("unmounted");
        fs::rename(&directory, &moved)?;
        assert!(source.relinquish(&grant).is_err());
        fs::rename(moved, &directory)?;
        assert!(!source.is_writer());
        assert!(source.relinquish(&grant).is_err());
        drop(source);
        let reopened = mounted(&directory, "http://a/", "http://a/")?;
        assert!(reopened.is_writer());
        reopened.relinquish(&grant)?;
        Ok(())
    }
}
