//! Reuse successful barriers for stable directory links on the local authority.

use super::{LocalObject, open_directory};
use std::{collections::VecDeque, fs::File, io, os::unix::fs::MetadataExt, path::PathBuf};

// A named database keeps at most 32 descriptors pinned. Deep prefixes use
// the same full barrier walk as a cold handle without retaining descriptors.
pub(super) const MAX_DEPTH: usize = 8;
const MAX_CHAINS: usize = 4;

struct Directory {
    file: File,
    identity: (u64, u64),
    changed: (i64, i64),
}

#[derive(Default)]
pub(crate) struct SyncedDirectories(VecDeque<(PathBuf, Vec<Directory>)>);

impl LocalObject {
    pub(super) fn sync_cached_directories(&self) -> io::Result<()> {
        let leaf = self.path.parent().expect("local object has a directory");
        let paths = leaf.ancestors().take(self.depth);
        let current = paths
            .clone()
            .map(|path| {
                let file = open_directory(path)?;
                let stat = file.metadata()?;
                Ok(Directory {
                    file,
                    identity: (stat.dev(), stat.ino()),
                    changed: (stat.ctime(), stat.ctime_nsec()),
                })
            })
            .collect::<io::Result<Vec<_>>>()?;

        // Installing this object changes the leaf even on a cache hit.
        self.sync(leaf, &current[0].file)?;
        let cache = &self.publications.synced_directories;
        if cache.lock().unwrap().0.iter().any(|(path, saved)| {
            path == leaf
                && saved.len() == current.len()
                && saved
                    .iter()
                    .zip(&current)
                    .enumerate()
                    .all(|(i, (old, new))| {
                        old.identity == new.identity && (i == 0 || old.changed == new.changed)
                    })
        }) {
            return Ok(());
        }

        for (path, directory) in paths.zip(&current).skip(1) {
            self.sync(path, &directory.file)?;
        }
        // Pin the inodes we flushed together. Recheck observable changes to
        // the managed hierarchy defensively; moving a live store is unsupported.
        let mut cache = cache.lock().unwrap();
        cache.0.retain(|(path, _)| path != leaf);
        if cache.0.len() == MAX_CHAINS {
            cache.0.pop_front();
        }
        cache.0.push_back((leaf.to_owned(), current));
        Ok(())
    }
}
