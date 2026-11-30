//! Restore large encrypted images on the fixed disk, one authenticated index block at a time.
use super::LocalObject;
use crate::{
    Database, Error, Record, Result,
    checkpoint_blocks::{self, RANGES_PER_BLOCK},
    patch::CHECKPOINT_RANGE,
};
use bytes::Bytes;
use futures_util::{AsyncReadExt as _, TryStreamExt};
use object_store::{GetOptions, GetRange, ObjectStore};
use sha2::{Digest, Sha256};
use std::{fs::OpenOptions, io, path::PathBuf};
use tempfile::{NamedTempFile, TempPath};
use tokio::io::{AsyncReadExt as _, AsyncSeekExt, AsyncWriteExt};

const BLOCK: usize = CHECKPOINT_RANGE as usize * RANGES_PER_BLOCK;

struct RestoreFile {
    object: LocalObject,
    staged_path: Option<PathBuf>,
    file: tokio::fs::File,
}

impl RestoreFile {
    async fn open_image(
        db: &Database,
        object: LocalObject,
        scratch: Option<PathBuf>,
    ) -> Result<Self> {
        let mut options = tokio::fs::OpenOptions::new();
        match options
            .read(true)
            .write(cfg!(windows))
            .open(&object.path)
            .await
        {
            Ok(file) => Ok(Self {
                object,
                staged_path: None,
                file,
            }),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                Self::stage(db, object, scratch).await
            }
            Err(error) => Err(error.into()),
        }
    }

    async fn stage(db: &Database, object: LocalObject, scratch: Option<PathBuf>) -> Result<Self> {
        let guards = (db.fixed_disk_lock.clone(), db.recovery_image_dir.clone());
        let (path, file) = object
            .clone()
            .blocking(move |object| {
                let _guards = guards;
                std::fs::create_dir_all(object.path.parent().expect("object directory"))?;
                // LocalFileSystem hides names ending in # and a number. A killed
                // process leaves one resumable file per immutable object.
                let path = scratch.unwrap_or_else(|| object.path.with_extension("restore#0"));
                let mut options = OpenOptions::new();
                #[cfg(unix)]
                {
                    use std::os::unix::fs::OpenOptionsExt;
                    options
                        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
                        .mode(0o600);
                }
                #[cfg(windows)]
                {
                    use std::os::windows::fs::OpenOptionsExt;
                    const FILE_FLAG_OPEN_REPARSE_POINT: u32 = 0x0020_0000;
                    options.custom_flags(FILE_FLAG_OPEN_REPARSE_POINT);
                }
                let file = options
                    .create(true)
                    .truncate(false)
                    .read(true)
                    .write(true)
                    .open(&path)?;
                let metadata = file.metadata()?;
                if !metadata.is_file() {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "invalid checkpoint staging file",
                    ));
                }
                #[cfg(unix)]
                let links = std::os::unix::fs::MetadataExt::nlink(&metadata);
                #[cfg(windows)]
                let links = winapi_util::file::information(&file)?.number_of_links();
                #[cfg(any(unix, windows))]
                if links != 1 {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "linked checkpoint staging file",
                    ));
                }
                file.try_lock()?;
                Ok((path, file))
            })
            .await?;
        Ok(Self {
            object,
            staged_path: Some(path),
            file: tokio::fs::File::from_std(file),
        })
    }

    async fn install(mut self, db: &Database, digest: [u8; 32]) -> Result<()> {
        if self.staged_path.is_some() {
            self.file.flush().await?;
        }
        let file = self.file.into_std().await;
        let guards = (db.fixed_disk_lock.clone(), db.recovery_image_dir.clone());
        self.object
            .blocking(move |object| {
                let _guards = guards;
                if let Some(path) = self.staged_path {
                    object.install_matching(
                        NamedTempFile::from_parts(file, TempPath::try_from_path(path)?),
                        digest,
                    )
                } else {
                    object.sync_installed(&file)
                }
            })
            .await?;
        Ok(())
    }
}

fn index_leaf(data: &[u8]) -> (Bytes, Bytes) {
    let hashes = data
        .chunks(CHECKPOINT_RANGE as usize)
        .flat_map(Sha256::digest)
        .collect::<Vec<u8>>();
    checkpoint_blocks::build_pack(&hashes.into())
}

impl Database {
    pub(crate) async fn restore_archive_image(
        &self,
        source: &Database,
        record: &Record,
    ) -> Result<bool> {
        let Some(map) = record
            .ranges
            .as_ref()
            .filter(|map| record.is_checkpoint() && !map.blocks.is_empty())
        else {
            return Ok(false);
        };
        let Some(object) = self.local_object(&record.path(&self.prefix))? else {
            return Ok(false);
        };
        map.verify_root(self, record)?;
        let scratch = self
            .recovery_image_dir
            .as_ref()
            .map(|dir| dir.join(format!("{}.restore#0", record.receipt.id)));
        let mut image = RestoreFile::open_image(self, object, scratch).await?;
        let mut index = RestoreFile::stage(
            self,
            self.local_object(&checkpoint_blocks::pack_path(self, record.receipt))?
                .expect("local index"),
            None,
        )
        .await?;
        index.file.set_len(0).await?;
        let saved = image.file.metadata().await?.len();
        if image.staged_path.is_none() && saved != map.len {
            return Err(Error::Invalid("installed checkpoint length differs".into()));
        }
        let mut offset = 0;
        let mut buffer = vec![0; BLOCK];
        let mut payload_hash = Sha256::new();
        let mut pack_hash = Sha256::new();
        let mut remote = None;
        for expected in map.blocks.chunks_exact(32) {
            let len = (map.len - offset).min(BLOCK as u64) as usize;
            let data = &mut buffer[..len];
            let mut local = None;
            if remote.is_none() && offset + len as u64 <= saved {
                image.file.read_exact(data).await?;
                let (leaf, digest) = index_leaf(data);
                if digest == expected {
                    local = Some(leaf);
                }
            }
            let leaf = if let Some(leaf) = local {
                leaf
            } else {
                if image.staged_path.is_none() {
                    return Err(Error::Invalid("installed checkpoint block differs".into()));
                }
                if remote.is_none() {
                    image.file.set_len(offset).await?;
                    image.file.seek(io::SeekFrom::Start(offset)).await?;
                    let result = source
                        .store
                        .get_opts(
                            &record.path(&source.prefix),
                            GetOptions {
                                range: (offset != 0).then_some(GetRange::Bounded(offset..map.len)),
                                ..Default::default()
                            },
                        )
                        .await?;
                    if result.meta.size != map.len || result.range != (offset..map.len) {
                        return Err(Error::Invalid("wrong archive checkpoint range".into()));
                    }
                    remote = Some(
                        result
                            .into_stream()
                            .map_err(io::Error::other)
                            .into_async_read(),
                    );
                }
                remote
                    .as_mut()
                    .expect("opened archive image")
                    .read_exact(data)
                    .await?;
                let (leaf, digest) = index_leaf(data);
                if digest != expected {
                    return Err(Error::Invalid("archive checkpoint block differs".into()));
                }
                image.file.write_all(data).await?;
                leaf
            };
            // Tokio may return from write_all with its last filesystem write
            // still pending. Drain both files before the caller can retry,
            // including when one write fails.
            let (image_write, index_write) = tokio::join!(image.file.flush(), async {
                index.file.write_all(&leaf).await?;
                index.file.flush().await
            });
            image_write?;
            index_write?;
            pack_hash.update(leaf);
            payload_hash.update(&*data);
            offset += len as u64;
        }
        if payload_hash.finalize()[..] != record.sha256 {
            return Err(Error::Invalid("archive checkpoint checksum differs".into()));
        }
        if image.staged_path.is_some() {
            image.file.set_len(map.len).await?;
        }
        index.install(self, pack_hash.finalize().into()).await?;
        image.install(self, record.sha256).await?;
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        Receipt,
        storage::{Payload, RangeMap},
    };
    use object_store::memory::InMemory;
    use std::sync::Arc;

    #[tokio::test]
    async fn interrupted_restore_rechecks_disk_and_fetches_only_the_missing_suffix() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let db = Database::new_local(
            Arc::new(crate::open_local_store(dir.path())?),
            "shop".into(),
            [19; 32],
        );
        let source = Database::new(Arc::new(InMemory::new()), db.prefix.clone(), db.key);
        let bytes = Bytes::from(vec![11; BLOCK + 799]);
        let mut record = Record {
            receipt: Receipt {
                revision: 2,
                id: uuid::Uuid::new_v4(),
            },
            payload: Payload::Checkpoint,
            sha256: Sha256::digest(&bytes).into(),
            ranges: None,
        };
        let blocks = bytes
            .chunks(BLOCK)
            .flat_map(|chunk| index_leaf(chunk).1)
            .collect::<Vec<_>>();
        record.ranges = Some(RangeMap::from_blocks(
            &db,
            &record,
            bytes.len() as u64,
            blocks.into(),
        )?);
        let key = record.path(&db.prefix);
        let image = db.local_object(&key)?.unwrap().path;
        let partial = image.with_extension("restore#0");

        // A damaged suffix must leave the already verified prefix resumable
        // but must never be mistaken for a complete immutable image.
        let mut bad_tail = bytes.to_vec();
        bad_tail[BLOCK] ^= 1;
        source.store.put(&key, bad_tail.into()).await?;
        assert!(db.restore_archive_image(&source, &record).await.is_err());
        assert!(!image.exists());
        assert_eq!(std::fs::metadata(&partial)?.len(), BLOCK as u64);

        // Only a ranged resume succeeds against this source. Byte zero is now
        // wrong remotely, while the verified prefix on disk is still intact.
        let mut bad_prefix = bytes.to_vec();
        bad_prefix[0] ^= 1;
        source.store.put(&key, bad_prefix.into()).await?;
        assert!(db.restore_archive_image(&source, &record).await?);
        assert_eq!(std::fs::read(&image)?, bytes);
        assert!(db.verified_index_pack(&record).await?.is_some());
        assert!(!partial.exists());

        // A crash between immutable image installation and journal publication
        // must allow the exact installed image to be reused, even offline.
        source.store.delete(&key).await?;
        assert!(db.restore_archive_image(&source, &record).await?);
        assert!(!partial.exists());

        // A torn local block must be replaced from its beginning on retry.
        std::fs::remove_file(&image)?;
        std::fs::write(&partial, vec![23; BLOCK + 10])?;
        source.store.put(&key, bytes.clone().into()).await?;
        assert!(db.restore_archive_image(&source, &record).await?);
        assert_eq!(std::fs::read(&image)?, bytes);
        // Retries cannot silently bless an existing corrupt immutable file.
        std::fs::write(&image, b"corrupt")?;
        assert!(db.restore_archive_image(&source, &record).await.is_err());
        Ok(())
    }
}
