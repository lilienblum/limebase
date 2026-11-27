//! A declared database name identifies the same URL and storage namespace on every member.
use std::{collections::BTreeMap, path::PathBuf, str::FromStr, sync::Arc};

use crate::Database;
use anyhow::{Context, Result, ensure};
use object_store::{local::LocalFileSystem, path::Path};
use reqwest::Url;

use crate::cluster::{Cluster, Coordinator, MemberConfig, PeerTransport};

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct DatabaseName(String);

pub(crate) fn local_directory(
    store: &LocalFileSystem,
    prefix: &Path,
) -> object_store::Result<PathBuf> {
    // path_to_filesystem requires an object name. Its parent is the directory,
    // including when the database uses the store root.
    let mut directory = store.path_to_filesystem(&prefix.child("commits"))?;
    directory.pop();
    Ok(directory)
}

impl FromStr for DatabaseName {
    type Err = anyhow::Error;

    fn from_str(name: &str) -> Result<Self> {
        ensure!(
            !name.is_empty()
                && name.len() <= 255
                && name.bytes().all(|b| b.is_ascii_lowercase()
                    || b.is_ascii_digit()
                    || matches!(b, b'-' | b'_')),
            "database names must be 1–255 lowercase ASCII letters, digits, hyphens or underscores"
        );
        Ok(Self(name.to_owned()))
    }
}

impl DatabaseName {
    pub fn storage_prefix(&self, parent: &Path) -> Path {
        parent.child(self.0.as_str())
    }

    pub fn replica_directory(&self, root: &std::path::Path) -> std::path::PathBuf {
        root.join(&self.0)
    }

    /// The route to nest below the host application's mount.
    pub fn mount_path(&self) -> String {
        format!("/databases/{}", self.0)
    }

    /// The directly reachable address of this database on a particular member.
    pub fn member_url(&self, base: &Url) -> Result<Url> {
        let mut url = base.clone();
        url.path_segments_mut()
            .map_err(|_| anyhow::anyhow!("expected an HTTP(S) server base URL"))?
            .pop_if_empty()
            .extend(["databases", self.0.as_str(), ""]);
        Ok(url)
    }
}

/// Declared histories and the store and prefix shared by their election.
pub struct ClusterDatabases {
    databases: BTreeMap<DatabaseName, Database>,
    coordination: Option<Database>,
}

impl ClusterDatabases {
    /// Use this handle's store and prefix for the cluster lease. A SQL history
    /// at this prefix is unnecessary. Supply the same location on every member,
    /// including replacement nodes. Each named handle keeps its own data prefix.
    pub fn new(coordination: Database, databases: BTreeMap<DatabaseName, Database>) -> Self {
        Self {
            databases,
            coordination: Some(coordination),
        }
    }
}

impl From<BTreeMap<DatabaseName, Database>> for ClusterDatabases {
    fn from(databases: BTreeMap<DatabaseName, Database>) -> Self {
        Self {
            databases,
            coordination: None,
        }
    }
}

impl ClusterDatabases {
    pub(crate) fn check_prefixes(databases: &BTreeMap<DatabaseName, Database>) -> Result<()> {
        // A nested prefix could put another database's objects inside a commit log.
        let mut prefixes = Vec::new();
        let mut directories = Vec::new();
        for db in databases.values() {
            let store = Arc::as_ptr(&db.store).cast::<()>();
            prefixes.push((store, db.storage_prefix().parts().collect::<Vec<_>>()));
            if let Some(local) = &db.local_store {
                // Separate local store handles can name the same filesystem directory.
                directories.push(local_directory(local, db.storage_prefix())?);
            }
        }
        prefixes.sort_unstable();
        directories.sort_unstable();
        ensure!(
            prefixes
                .windows(2)
                .all(|pair| pair[0].0 != pair[1].0 || !pair[1].1.starts_with(&pair[0].1))
                && directories
                    .windows(2)
                    .all(|pair| !pair[1].starts_with(&pair[0])),
            "named database storage prefixes must not overlap"
        );
        Ok(())
    }

    /// Start one shared election and a per-database replica and writer on this node.
    /// Without an explicit coordination handle, all databases must be siblings on one store.
    pub fn open(
        self,
        local_dir: &std::path::Path,
        node_url: &Url,
        replication_token: &str,
        transport: PeerTransport,
    ) -> Result<BTreeMap<DatabaseName, Cluster>> {
        let ClusterDatabases {
            databases,
            coordination,
        } = self;
        let (first_name, first_db) = databases
            .first_key_value()
            .context("declare at least one database")?;
        Self::check_prefixes(&databases)?;
        let (source, prefix) = match coordination.as_ref() {
            Some(db) => (db, db.storage_prefix().clone()),
            None => {
                // Each individual prefix must give the same answer, even when names
                // are removed from the deployment. A common ancestor of the current
                // set could move and split the election after a configuration change.
                fn parent(db: &Database) -> &str {
                    db.storage_prefix()
                        .as_ref()
                        .rsplit_once('/')
                        .map_or("", |(parent, _)| parent)
                }
                let prefix = parent(first_db);
                ensure!(
                    databases
                        .values()
                        .all(|db| parent(db) == prefix && db.shares_store_with(first_db)),
                    "supply ClusterDatabases::new with a shared coordination location when using different stores or non-sibling prefixes"
                );
                (first_db, Path::parse(prefix)?)
            }
        };
        let coordinator = Coordinator::new(
            source,
            prefix,
            local_dir,
            MemberConfig {
                node: node_url.clone(),
                token: replication_token.to_owned(),
                transport,
            },
            Some(first_name.clone()),
        )?;
        databases
            .into_iter()
            .map(|(name, db)| {
                let cluster = Cluster::attach(&coordinator, db, local_dir, Some(&name))?;
                Ok((name, cluster))
            })
            .collect()
    }
}
