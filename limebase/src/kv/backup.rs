use super::*;
use rocksdb::{IteratorMode, checkpoint::Checkpoint};
use std::{fs, path::Component};

pub type CheckpointFiles = Vec<(String, Vec<u8>)>;

fn frame(data: &[u8], out: &mut Vec<u8>) -> Result<()> {
    out.extend(u32::try_from(data.len())?.to_be_bytes());
    out.extend_from_slice(data);
    Ok(())
}

fn next_frame<'a>(input: &mut &'a [u8]) -> Result<&'a [u8]> {
    let size = input.split_off(..4).context("truncated KV frame length")?;
    input
        .split_off(..u32::from_be_bytes(size.try_into()?) as usize)
        .context("truncated KV frame data")
}

// RocksDB reports a gap as NotFound or Corruption depending on whether it
// happened during the initial seek or while reading subsequent log files.
// Both require an independent checkpoint before publication can advance.
fn missing_wal(err: &rocksdb::Error) -> bool {
    matches!(
        err.kind(),
        rocksdb::ErrorKind::NotFound | rocksdb::ErrorKind::Corruption
    )
}

impl KvStore {
    pub fn checkpoint(&self) -> Result<(u64, CheckpointFiles)> {
        let guard = self
            .writer
            .lock()
            .map_err(|_| anyhow!("KV writer unavailable"))?;
        let sequence = self.sequence();
        if self.mode == KvMode::Memory {
            // MemEnv's files are private to RocksDB. Pin a RocksDB snapshot at
            // the WAL boundary and copy its already-encrypted live records.
            let snapshot = self.db.snapshot();
            drop(guard);
            let mut records = Vec::new();
            for entry in snapshot.iterator(IteratorMode::Start) {
                let (key, value) = entry?;
                frame(&key, &mut records)?;
                frame(&value, &mut records)?;
            }
            return Ok((sequence, vec![("records".into(), records)]));
        }
        let dir = tempfile::tempdir_in(
            self.db
                .path()
                .parent()
                .context("KV directory has no parent")?,
        )?;
        let path = dir.path().join("checkpoint");
        Checkpoint::new(&self.db)?.create_checkpoint(&path)?;
        drop(guard);
        let files = fs::read_dir(path)?
            .map(|file| {
                let file = file?;
                ensure!(
                    file.file_type()?.is_file(),
                    "unexpected KV checkpoint entry"
                );
                Ok((
                    file.file_name()
                        .into_string()
                        .map_err(|_| anyhow!("invalid checkpoint filename"))?,
                    fs::read(file.path())?,
                ))
            })
            .collect::<Result<_>>()?;
        Ok((sequence, files))
    }

    pub fn from_checkpoint(
        mode: KvMode,
        path: &Path,
        key: [u8; 32],
        identity: &str,
        sequence: u64,
        files: CheckpointFiles,
    ) -> Result<Self> {
        if mode == KvMode::Memory {
            ensure!(
                files.len() == 1 && files[0].0 == "records",
                "invalid memory checkpoint"
            );
            let mut db = Self::open(mode, path, key, identity)?;
            let mut data = files[0].1.as_slice();
            let mut marker = false;
            let mut batch = WriteBatch::default();
            while !data.is_empty() {
                let index = next_frame(&mut data)?;
                let value = next_frame(&mut data)?;
                db.codec.decode(index, &mut value.to_vec())?;
                if index == MARKER {
                    ensure!(!marker, "duplicate key marker");
                    marker = true;
                } else {
                    ensure!(index.len() == 32, "invalid checkpoint record key");
                    batch.put(index, value);
                }
            }
            ensure!(marker, "KV checkpoint key marker missing");
            if !batch.is_empty() {
                db.db.write_opt(batch, &db.options)?;
            }
            db.sequence_offset = sequence
                .checked_sub(db.sequence())
                .context("invalid checkpoint sequence")?;
            return Ok(db);
        }
        fs::create_dir(path)?;
        let mut current = false;
        for (name, data) in files {
            let mut components = Path::new(&name).components();
            ensure!(
                matches!(components.next(),Some(Component::Normal(base)) if base == name.as_str())
                    && components.next().is_none(),
                "invalid checkpoint filename"
            );
            current |= name == "CURRENT";
            let mut f = fs::File::create_new(path.join(name))?;
            std::io::Write::write_all(&mut f, &data)?;
            f.sync_all()?;
        }
        ensure!(current, "KV checkpoint missing CURRENT");
        fs::File::open(path)?.sync_all()?;
        let db = Self::open(mode, path, key, identity)?;
        ensure!(db.sequence() == sequence, "checkpoint sequence mismatch");
        Ok(db)
    }

    /// A contiguous prefix of complete write batches after the confirmed sequence.
    /// A gap means the caller must start a new checkpoint generation.
    pub fn wal_since(&self, after: u64) -> Result<Option<(u64, Vec<u8>)>> {
        let high = self.sequence();
        ensure!(after <= high, "archive ahead of KV primary");
        if after == high {
            return Ok(Some((after, Vec::new())));
        }
        let Some(local) = after.checked_sub(self.sequence_offset) else {
            return Ok(None);
        };
        let mut iter = match self.db.get_updates_since(local) {
            Ok(it) => it,
            Err(err) if missing_wal(&err) => return Ok(None),
            Err(err) => return Err(err.into()),
        };
        let mut data = Vec::new();
        let mut end = after;
        for item in iter.by_ref() {
            let (seq, batch) = match item {
                Ok(batch) => batch,
                Err(err) if missing_wal(&err) => return Ok(None),
                Err(err) => return Err(err.into()),
            };
            ensure!(!batch.is_empty(), "empty RocksDB WAL batch");
            if seq.checked_add(self.sequence_offset) != end.checked_add(1) {
                return Ok(None);
            }
            frame(batch.data(), &mut data)?;
            end += batch.len() as u64;
            if data.len() >= 4 * 1024 * 1024 || end >= high {
                return Ok(Some((end, data)));
            }
        }
        if let Err(err) = iter.status() {
            // A concurrent writer can rotate the tail after the iterator was
            // created. The verified prefix is complete through its last batch.
            if err.kind() == rocksdb::ErrorKind::TryAgain && end > after {
                return Ok(Some((end, data)));
            }
            if missing_wal(&err) {
                return Ok(None);
            }
            return Err(err.into());
        }
        Ok((end > after).then_some((end, data)))
    }

    /// Replay into a private recovery store before making it visible to clients.
    pub fn apply_wal(&self, after: u64, end: u64, mut data: &[u8]) -> Result<()> {
        ensure!(
            self.sequence() == after && end >= after,
            "KV log predecessor mismatch"
        );
        while !data.is_empty() {
            let bytes = next_frame(&mut data)?;
            ensure!(bytes.len() >= 12, "truncated native write batch");
            let batch = WriteBatch::from_data(bytes);
            ensure!(
                !batch.is_empty() && (batch.len() as u64) <= end - self.sequence(),
                "invalid KV batch count"
            );
            self.db.write_opt(batch, &self.options)?;
        }
        ensure!(self.sequence() == end, "KV log end sequence mismatch");
        Ok(())
    }
}
