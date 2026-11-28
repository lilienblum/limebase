//! A declared database name identifies the same URL and storage namespace on every member.
use std::str::FromStr;

use anyhow::{Result, ensure};
use object_store::path::Path;
use reqwest::Url;

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct DatabaseName(String);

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
    pub(super) fn as_str(&self) -> &str {
        &self.0
    }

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
