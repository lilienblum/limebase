//! Compaction and restart pin an immutable redb view. Its first transfer
//! encodes an anonymous file, shared by every reader of that generation.
use super::TypeConfig;
use anyhow::{Context, Result, ensure};
use openraft::type_config::alias::SnapshotMetaOf;
use redb::{ReadOnlyTable, ReadableTable};
use sha2::{Digest, Sha256};
use std::{
    fs::File,
    io::{self, BufReader, BufWriter, Read, Seek, SeekFrom, Write},
    sync::{Arc, Mutex},
};

const MAX_ROW: usize = super::driver::MAX_OBJECT + 65536;
const DIGEST_BYTES: u64 = 32;

type Objects = ReadOnlyTable<&'static str, (u64, &'static [u8])>;

struct View {
    group: [u8; 32],
    meta: SnapshotMetaOf<TypeConfig>,
    objects: Objects,
}

enum Source {
    View(Box<View>),
    File(File),
}

impl Source {
    // Called only on a blocking worker under the generation's mutex. A canceled
    // transfer can finish encoding once for its peers. An I/O failure retains
    // the pinned view so a subsequent transfer can retry.
    fn file(&mut self) -> Result<&mut File> {
        if let Self::View(view) = self {
            let mut writer = Writer::new(view.group, &view.meta)?;
            for item in view.objects.iter()? {
                let (key, row) = item?;
                let (version, value) = row.value();
                writer.push(key.value(), version, value)?;
            }
            *self = Self::File(writer.into_file()?);
        }
        match self {
            Self::File(file) => Ok(file),
            Self::View(_) => unreachable!(),
        }
    }
}

#[derive(Clone)]
pub(super) struct SnapshotFile(Arc<Mutex<Source>>);

impl std::fmt::Debug for SnapshotFile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SnapshotFile").finish_non_exhaustive()
    }
}

impl SnapshotFile {
    pub(super) fn new(file: File) -> Self {
        Self(Arc::new(Mutex::new(Source::File(file))))
    }

    pub(super) fn pinned(
        group: [u8; 32],
        meta: SnapshotMetaOf<TypeConfig>,
        objects: Objects,
    ) -> Self {
        Self(Arc::new(Mutex::new(Source::View(Box::new(View {
            group,
            meta,
            objects,
        })))))
    }

    #[cfg(test)]
    pub(super) fn is_spooled(&self) -> bool {
        matches!(*self.0.lock().unwrap(), Source::File(_))
    }

    pub(super) async fn len(&self) -> io::Result<u64> {
        let spool = self.clone();
        tokio::task::spawn_blocking(move || {
            let mut source = spool.0.lock().unwrap();
            Ok(source.file().map_err(io::Error::other)?.metadata()?.len())
        })
        .await
        .map_err(io::Error::other)?
    }

    pub(super) async fn read_chunk(&self, offset: u64, len: usize) -> io::Result<Vec<u8>> {
        let spool = self.clone();
        tokio::task::spawn_blocking(move || {
            let mut source = spool.0.lock().unwrap();
            let file = source.file().map_err(io::Error::other)?;
            file.seek(SeekFrom::Start(offset))?;
            let mut bytes = vec![0; len];
            file.read_exact(&mut bytes)?;
            Ok(bytes)
        })
        .await
        .map_err(io::Error::other)?
    }

    pub(super) fn apply(
        &self,
        group: [u8; 32],
        meta: &SnapshotMetaOf<TypeConfig>,
        mut insert: impl FnMut(&str, u64, &[u8]) -> Result<()>,
    ) -> Result<()> {
        let mut source = self.0.lock().unwrap();
        let file = source.file()?;
        file.rewind()?;
        let mut left = file
            .metadata()?
            .len()
            .checked_sub(DIGEST_BYTES)
            .context("truncated snapshot")?;
        let mut reader = BufReader::new(file);
        let mut digest = checksum(group, meta)?;
        let mut row = Vec::new();
        while left > 0 {
            let mut size_bytes = [0; 4];
            reader.read_exact(&mut size_bytes)?;
            let size = u32::from_le_bytes(size_bytes) as usize;
            ensure!(
                size <= MAX_ROW && size as u64 + 4 <= left,
                "invalid snapshot row length"
            );
            row.resize(size, 0);
            reader.read_exact(&mut row)?;
            digest.update(size_bytes);
            digest.update(&row);
            let ((key, version, value), trailing): ((&str, u64, &[u8]), _) =
                postcard::take_from_bytes(&row)?;
            ensure!(trailing.is_empty(), "trailing snapshot row data");
            insert(key, version, value)?;
            left -= size as u64 + 4;
        }
        let mut expected = [0; 32];
        reader.read_exact(&mut expected)?;
        ensure!(
            <[u8; 32]>::from(digest.finalize()) == expected,
            "snapshot checksum mismatch"
        );
        Ok(())
    }
}

// Binding the metadata and deployment into the digest prevents a complete,
// valid file from being installed under another applied position or membership.
fn checksum(group: [u8; 32], meta: &SnapshotMetaOf<TypeConfig>) -> Result<Sha256> {
    let mut digest = Sha256::new();
    digest.update(b"limebase/openraft/snapshot/1");
    digest.update(group);
    digest.update(postcard::to_allocvec(meta)?);
    Ok(digest)
}

pub(super) struct Writer {
    file: BufWriter<File>,
    digest: Sha256,
}

impl Writer {
    pub(super) fn new(group: [u8; 32], meta: &SnapshotMetaOf<TypeConfig>) -> Result<Self> {
        Ok(Self {
            file: BufWriter::new(tempfile::tempfile()?),
            digest: checksum(group, meta)?,
        })
    }
    pub(super) fn push(&mut self, key: &str, version: u64, value: &[u8]) -> Result<()> {
        let row = postcard::to_allocvec(&(key, version, serde_bytes::Bytes::new(value)))?;
        ensure!(row.len() <= MAX_ROW, "snapshot row too large");
        for bytes in [&(row.len() as u32).to_le_bytes()[..], &row] {
            self.file.write_all(bytes)?;
            self.digest.update(bytes);
        }
        Ok(())
    }
    #[cfg(test)]
    pub(super) fn finish(self) -> Result<SnapshotFile> {
        self.into_file().map(SnapshotFile::new)
    }

    fn into_file(mut self) -> Result<File> {
        self.file.write_all(&self.digest.finalize())?;
        Ok(self.file.into_inner()?)
    }
}

#[cfg(test)]
mod tests;
