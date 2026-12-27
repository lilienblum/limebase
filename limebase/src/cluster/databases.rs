//! A database name identifies the same URL and storage namespace on every member.
use std::str::FromStr;

use anyhow::{Result, ensure};
use object_store::path::Path;
use reqwest::Url;

/// Root of the server's v1 archives in object storage under a caller-supplied prefix.
/// Pass this root to the voter or on-demand catalog. For an individual store,
/// pass it to [DatabaseName::storage_prefix] before opening the archive.
/// Filesystem archives use their configured prefix directly.
pub fn s3_archive_prefix(parent: &Path) -> Path {
    parent.clone().join("limebase").join("v1")
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) enum Primitive {
    Sql,
    Kv,
}

impl Primitive {
    pub(crate) fn segment(self) -> &'static str {
        match self {
            Self::Sql => crate::storage_owner::NAMED_DATABASES,
            Self::Kv => crate::storage_owner::NAMED_KV,
        }
    }

    pub(crate) fn name(self, name: &str) -> Result<DatabaseName> {
        ensure!(
            crate::is_valid_store_name(name),
            "database names must be 1–255 lowercase ASCII letters, digits, hyphens or underscores"
        );
        ensure!(
            !name.ends_with(REPLICA_SUFFIX),
            "database names cannot end in {REPLICA_SUFFIX}"
        );
        Ok(DatabaseName {
            primitive: self,
            name: name.to_owned(),
        })
    }
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct DatabaseName {
    pub(crate) primitive: Primitive,
    name: String,
}

pub(crate) const REPLICA_SUFFIX: &str = "-replica";

impl Default for DatabaseName {
    fn default() -> Self {
        Self {
            primitive: Primitive::Sql,
            name: "main".into(),
        }
    }
}

impl FromStr for DatabaseName {
    type Err = anyhow::Error;

    fn from_str(name: &str) -> Result<Self> {
        Primitive::Sql.name(name)
    }
}

impl DatabaseName {
    /// Identify a private KV database in the disk, archive, and peer namespaces.
    pub fn kv(name: &str) -> Result<Self> {
        Primitive::Kv.name(name)
    }

    #[cfg(feature = "http")]
    pub(crate) fn retained(directory: &std::path::Path) -> std::io::Result<bool> {
        directory.join(".limebase-fixed-role").try_exists()
    }

    pub fn as_str(&self) -> &str {
        &self.name
    }

    pub fn storage_prefix(&self, parent: &Path) -> Path {
        parent
            .clone()
            .join(self.primitive.segment())
            .join(self.name.as_str())
    }

    pub fn replica_directory(&self, root: &std::path::Path) -> std::path::PathBuf {
        root.join(self.primitive.segment()).join(&self.name)
    }

    /// The route to nest below the host application's mount.
    pub fn mount_path(&self) -> String {
        format!("/{}/{}", self.primitive.segment(), self.name)
    }

    #[cfg(feature = "http")]
    pub(crate) fn replica_segment(&self) -> String {
        format!("{}{REPLICA_SUFFIX}", self.name)
    }

    /// Build a control request from this database's public member URL.
    /// KV item paths are arbitrary, so its peer traffic has a separate namespace.
    pub fn control_url(&self, member: &Url, action: &str) -> Result<Url> {
        let mut url = member.clone();
        let mut path = url
            .path_segments_mut()
            .map_err(|_| anyhow::anyhow!("expected an HTTP(S) member URL"))?;
        path.pop_if_empty();
        match self.primitive {
            Primitive::Sql => {
                path.extend(["cluster", "v1", action]);
            }
            Primitive::Kv => {
                path.pop()
                    .pop()
                    .extend(["cluster", "v1", "kv", self.as_str(), action]);
            }
        }
        drop(path);
        Ok(url)
    }

    /// The directly reachable address of this database on a particular member.
    pub fn member_url(&self, base: &Url) -> Result<Url> {
        let mut url = base.clone();
        url.path_segments_mut()
            .map_err(|_| anyhow::anyhow!("expected an HTTP(S) server base URL"))?
            .pop_if_empty()
            .extend([self.primitive.segment(), self.name.as_str(), ""]);
        Ok(url)
    }
}

// Resolve symlinks in the existing part of a database path before the service
// opens its native database. Archive prefixes and new database directories can be absent.
pub(super) fn physical_path(path: &std::path::Path) -> std::io::Result<std::path::PathBuf> {
    let path = std::path::absolute(path)?;
    for parent in path.ancestors() {
        match parent.canonicalize() {
            Ok(real) => {
                let suffix = path.strip_prefix(parent).expect("ancestor");
                if suffix
                    .components()
                    .any(|c| c == std::path::Component::ParentDir)
                {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        "cannot resolve '..' below a missing storage directory",
                    ));
                }
                return Ok(real.join(suffix));
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(e),
        }
    }
    Err(std::io::ErrorKind::NotFound.into())
}

impl crate::Database {
    pub(crate) fn local_history_path(&self) -> Result<Option<std::path::PathBuf>> {
        let Some(store) = &self.local_store else {
            return Ok(None);
        };
        let commits = store.path_to_filesystem(&self.prefix.clone().join("commits"))?;
        Ok(Some(physical_path(
            commits.parent().expect("commit directory"),
        )?))
    }
}

#[cfg(feature = "ha")]
pub(crate) fn check_storage_paths(
    directory: &std::path::Path,
    archive: &crate::Database,
) -> Result<()> {
    if let Some(storage) = archive.local_history_path()? {
        let node = physical_path(directory)?;
        ensure!(
            !node.starts_with(&storage) && !storage.starts_with(&node),
            "node directory overlaps shared storage"
        );
    }
    Ok(())
}
