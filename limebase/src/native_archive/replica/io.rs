//! Each engine has its own identity and WAL. The encrypted checkpoint inode is
//! immutable. The log inode can grow, but each engine sees only its verified prefix.
use anyhow::{Context, Result, ensure};
use std::{fs::File, path::Path, sync::Arc};
use turso::core::{
    self, Buffer, Completion, File as EngineFile, IO, MemoryIO, OpenFlags,
    io::{
        Clock, FileId, FileSyncType,
        clock::{MonotonicInstant, WallClockInstant},
    },
};
use uuid::Uuid;

struct Prefix {
    file: File,
    len: u64,
}

fn read_error(error: std::io::Error) -> core::LimboError {
    core::CompletionError::IOError(error.kind(), "native replica read").into()
}

impl EngineFile for Prefix {
    fn lock_file(&self, _: bool) -> core::Result<()> {
        Ok(())
    }
    fn unlock_file(&self) -> core::Result<()> {
        Ok(())
    }
    fn size(&self) -> core::Result<u64> {
        Ok(self.len)
    }

    fn pread(&self, offset: u64, callback: Completion) -> core::Result<Completion> {
        let buffer = callback.as_read().buf();
        let len = self.len.saturating_sub(offset).min(buffer.len() as u64) as usize;
        let dest = &mut buffer.as_mut_slice()[..len];
        #[cfg(unix)]
        std::os::unix::fs::FileExt::read_exact_at(&self.file, dest, offset).map_err(read_error)?;
        #[cfg(windows)]
        {
            use std::os::windows::fs::FileExt;
            let mut filled = 0;
            while filled < len {
                let n = self
                    .file
                    .seek_read(&mut dest[filled..], offset + filled as u64)
                    .map_err(read_error)?;
                if n == 0 {
                    return Err(read_error(std::io::ErrorKind::UnexpectedEof.into()));
                }
                filled += n;
            }
        }
        #[cfg(not(any(unix, windows)))]
        if !dest.is_empty() {
            return Err(read_error(std::io::ErrorKind::Unsupported.into()));
        }
        callback.complete(len as i32);
        Ok(callback)
    }
    fn pwrite(&self, _: u64, _: Arc<Buffer>, _: Completion) -> core::Result<Completion> {
        Err(core::LimboError::ReadOnly)
    }
    fn truncate(&self, _: u64, _: Completion) -> core::Result<Completion> {
        Err(core::LimboError::ReadOnly)
    }
    fn sync(&self, callback: Completion, _: FileSyncType) -> core::Result<Completion> {
        // The receiver syncs its files before exposing a new snapshot.
        callback.complete(0);
        Ok(callback)
    }
}

struct ReplicaIo {
    name: String,
    log_name: String,
    main: Arc<dyn EngineFile>,
    log: Arc<Prefix>,
    private: MemoryIO,
}

impl Clock for ReplicaIo {
    fn current_time_monotonic(&self) -> MonotonicInstant {
        self.private.current_time_monotonic()
    }
    fn current_time_wall_clock(&self) -> WallClockInstant {
        self.private.current_time_wall_clock()
    }
}
impl IO for ReplicaIo {
    fn open_file(
        &self,
        path: &str,
        flags: OpenFlags,
        direct: bool,
    ) -> core::Result<Arc<dyn EngineFile>> {
        if path == self.name {
            Ok(self.main.clone())
        } else if path == self.log_name {
            Ok(self.log.clone())
        } else {
            self.private.open_file(path, flags, direct)
        }
    }
    fn remove_file(&self, path: &str) -> core::Result<()> {
        if path == self.name || path == self.log_name {
            return Err(core::LimboError::ReadOnly);
        }
        self.private.remove_file(path)
    }
    fn file_id(&self, path: &str) -> core::Result<FileId> {
        self.private.file_id(path)
    }
}

pub(in crate::native_archive) async fn open(
    path: &Path,
    tip: &super::NativeTip,
    key: &[u8; 32],
) -> Result<turso::Database> {
    let main = File::open(path.join(super::DATABASE_FILE))?;
    let log = File::open(path.join(super::LOG_FILE))?;
    let main = Arc::new(Prefix {
        len: main.metadata()?.len(),
        file: main,
    });
    open_with_main(main, log, tip, key).await
}

pub(in crate::native_archive) async fn open_with_main(
    main: Arc<dyn EngineFile>,
    log: File,
    tip: &super::NativeTip,
    key: &[u8; 32],
) -> Result<turso::Database> {
    let db = open_prefix(main, log, tip.manifest.end.offset, key).await?;
    tip.verify_position(&db.connect()?)?;
    Ok(db)
}

#[cfg(feature = "ha")]
pub(crate) async fn open_voter(path: &Path, len: u64, key: &[u8; 32]) -> Result<turso::Database> {
    let file = File::open(path.join(super::DATABASE_FILE))?;
    let main = Arc::new(Prefix {
        len: file.metadata()?.len(),
        file,
    });
    open_prefix(main, File::open(path.join(super::LOG_FILE))?, len, key).await
}

async fn open_prefix(
    main: Arc<dyn EngineFile>,
    log: File,
    len: u64,
    key: &[u8; 32],
) -> Result<turso::Database> {
    ensure!(
        log.metadata()?.len() >= len,
        "replica log is shorter than its verified cursor"
    );
    let name = format!("replica-{}.db", Uuid::new_v4());
    let io = Arc::new(ReplicaIo {
        log_name: format!("{name}-log"),
        name: name.clone(),
        main,
        log: Arc::new(Prefix { file: log, len }),
        private: MemoryIO::new(),
    });
    let db = turso::local::open_for_replication(
        turso::Builder::new_local(&name)
            .experimental_encryption(true)
            .with_encryption(turso::EncryptionOpts {
                cipher: "aes256gcm".into(),
                hexkey: hex::encode(key),
            })
            .with_io_impl(io),
    )
    .await
    .context("opening replica generation")?;
    Ok(db)
}
