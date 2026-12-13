use super::{
    NativeArchive, Receipt,
    embedded::check_directories,
    replica::{Advance, NativeReplica},
};
use crate::Database;
use anyhow::{Context, Result, ensure};
use futures_util::{
    StreamExt, TryStreamExt,
    stream::{self, BoxStream},
};
use std::{path::Path, sync::Arc};

/// A local, read-only copy of the confirmed native archive.
pub struct ArchiveReplica {
    archive: NativeArchive,
    receiver: Arc<NativeReplica>,
    refresh: tokio::sync::Mutex<()>,
    cold: std::sync::Mutex<Option<Arc<ColdEngine>>>,
}

// Refresh can detach an in-flight cold bootstrap immediately after installing
// a generation. Existing readers retain the old cell until their queries finish.
type ColdEngine = tokio::sync::OnceCell<(turso::Database, Option<Receipt>)>;

/// A read handle pinned to one verified generation, including across refreshes.
pub struct ArchiveSnapshot {
    pub(crate) limits: crate::sql::QueryLimits,
    cold: bool,
    connection: turso::Connection,
    receipt: Option<Receipt>,
}

impl Database {
    /// Open a replica of this native backup archive in a dedicated directory.
    /// Call [`ArchiveReplica::refresh`] to install the latest backup for offline reads.
    /// A previously installed replica can open and serve reads while storage is offline.
    pub async fn open_archive_replica(
        &self,
        directory: impl AsRef<Path>,
    ) -> Result<ArchiveReplica> {
        ensure!(
            self.native_primary.is_none(),
            "expected an archive database"
        );
        let directory = directory.as_ref();
        crate::open_local_store(directory)?;
        let directory = directory.canonicalize()?;
        check_directories(self, &directory)?;
        let owner = match NativeReplica::local_owner(&directory, self)? {
            Some(id) => id,
            None => self
                .read_owner()
                .await?
                .context("missing native archive storage owner")?,
        };
        ensure!(
            owner.get_version_num() == 4,
            "expected a native backup archive"
        );
        let archive = NativeArchive::new(self, owner);
        let receiver = NativeReplica::open(&directory, &archive).await?;
        Ok(ArchiveReplica {
            archive,
            receiver,
            refresh: Default::default(),
            cold: Default::default(),
        })
    }
}

impl ArchiveReplica {
    /// Fetch and install the latest confirmed backup. Open snapshots keep their original view.
    pub async fn refresh(&self) -> Result<Option<Receipt>> {
        let _refresh = self.refresh.lock().await;
        let Some(tip) = self.archive.tip().await? else {
            ensure!(
                self.receiver.tip().is_none(),
                "installed native checkpoint is missing from the archive"
            );
            return Ok(None);
        };
        match self.receiver.advance(&self.archive, &tip).await? {
            Advance::Current => {
                self.cold.lock().unwrap().take();
                Ok(self.receiver.tip().and_then(|tip| tip.receipt()))
            }
            Advance::CheckpointRequired => {
                anyhow::bail!("archive requires a newer native checkpoint")
            }
        }
    }

    /// Read the installed generation, or open the first snapshot directly from confirmed
    /// storage. Cold queries fetch verified ranges on demand.
    pub async fn snapshot(&self) -> Result<Option<ArchiveSnapshot>> {
        if let Some((connection, receipt)) = self.receiver.read().await? {
            return Ok(Some(ArchiveSnapshot {
                limits: self.archive.db.query_limits,
                cold: false,
                connection,
                receipt,
            }));
        }
        let cold = self
            .cold
            .lock()
            .unwrap()
            .get_or_insert_with(Arc::default)
            .clone();
        if let Some((connection, receipt)) = self.receiver.read().await? {
            return Ok(Some(ArchiveSnapshot {
                limits: self.archive.db.query_limits,
                cold: false,
                connection,
                receipt,
            }));
        }
        let (engine, receipt) = match cold.get() {
            Some(view) => view,
            None => {
                let Some(tip) = self.archive.tip().await? else {
                    return Ok(None);
                };
                cold.get_or_try_init(|| async {
                    let engine = super::cold::snapshot(&self.archive, &tip).await?;
                    anyhow::Ok((engine, tip.receipt()))
                })
                .await?
            }
        };
        let engine = engine.clone();
        let connection = cold_sql(async move {
            let connection = crate::native_primary::connect_native_sql(&engine).await?;
            connection.execute("PRAGMA query_only=1", ()).await?;
            Ok(connection)
        })
        .await?;
        Ok(Some(ArchiveSnapshot {
            limits: self.archive.db.query_limits,
            cold: true,
            connection,
            receipt: *receipt,
        }))
    }
}

impl ArchiveSnapshot {
    pub fn receipt(&self) -> Option<Receipt> {
        self.receipt
    }

    /// Run one read-only SQL statement against this snapshot.
    pub async fn query(&self, sql: &str, params: impl turso::IntoParams) -> Result<ArchiveRows> {
        crate::sql::validate_snapshot_query(sql)?;
        self.limits.apply(&self.connection)?;
        if !self.cold {
            let rows = self.connection.query(sql, params).await?;
            return Ok(ArchiveRows(Cursor::Installed(rows)));
        }
        let connection = self.connection.clone();
        let params = params.into_params()?;
        let sql = sql.to_owned();
        let rows = cold_sql(async move { Ok(connection.query(sql, params).await?) }).await?;
        Ok(ArchiveRows::cold(rows))
    }
}

// A synchronous Turso page fault can wait for transport work on the application's
// runtime. Keep SQL startup, statement setup and row iteration off its workers.
pub(crate) async fn cold_sql<T: Send + 'static>(
    operation: impl Future<Output = Result<T>> + Send + 'static,
) -> Result<T> {
    // Separate from Tokio's application blocking pool: a filesystem-backed
    // object store can need that pool to finish a range request. The pool is
    // shared by all databases, idle threads expire, and warm reads bypass it.
    static POOL: std::sync::OnceLock<std::io::Result<tokio::runtime::Runtime>> =
        std::sync::OnceLock::new();
    const THREADS: usize = 32;
    static SLOTS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(THREADS);
    let pool = POOL
        .get_or_init(|| {
            tokio::runtime::Builder::new_current_thread()
                .max_blocking_threads(THREADS)
                .thread_name("limebase-cold-sql")
                .build()
        })
        .as_ref()
        .map_err(|e| anyhow::anyhow!("creating cold SQL pool: {e}"))?;
    let caller = tokio::runtime::Handle::current();
    // Await capacity before submitting. A cancelled request leaves no queued
    // blocking job. A running page fault retains its slot until it completes.
    let slot = SLOTS.acquire().await?;
    pool.spawn_blocking(move || {
        let _slot = slot;
        caller.block_on(operation)
    })
    .await?
}

/// Streaming SQL rows pinned to an installed or range-backed archive snapshot.
pub struct ArchiveRows(Cursor);

enum Cursor {
    Installed(turso::Rows),
    Cold {
        columns: Vec<turso::Column>,
        stream: BoxStream<'static, Result<turso::Row>>,
    },
}

impl ArchiveRows {
    pub(crate) fn cold(rows: turso::Rows) -> Self {
        let columns = rows.columns();
        let stream = stream::try_unfold(rows, |mut rows| async move {
            cold_sql(async move {
                let row = rows.next().await?;
                Ok(row.map(|row| (row, rows)))
            })
            .await
        })
        .boxed();
        Self(Cursor::Cold { columns, stream })
    }

    pub fn columns(&self) -> Vec<turso::Column> {
        match &self.0 {
            Cursor::Installed(rows) => rows.columns(),
            Cursor::Cold { columns, .. } => columns.clone(),
        }
    }

    pub async fn next(&mut self) -> Result<Option<turso::Row>> {
        match &mut self.0 {
            Cursor::Installed(rows) => Ok(rows.next().await?),
            Cursor::Cold { stream, .. } => stream.try_next().await,
        }
    }
}

impl ArchiveReplica {
    /// Restore the last fully installed replica position into an absent directory
    /// and return a writable database with the original source identity. This
    /// requires a successful refresh and reads only local files. Fence the
    /// previous writer before calling this method. Newer unreplicated commits
    /// will be absent, and a divergent archive will reject subsequent backups.
    pub async fn restore_native_local(&self, destination: &Path) -> Result<Database> {
        self.receiver
            .restore_native_local(&self.archive, destination)
            .await
    }
}
