//! SQL operations on a pinned transaction and its cursors.

use turso::{IntoParams, Row};

use crate::{Database, Error, Receipt, Result, Transaction};

impl Database {
    #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
    fn has_cold_reader(&self) -> bool {
        self.native_reader
            .as_ref()
            .is_some_and(|reader| reader.is_cold())
    }

    #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
    pub(crate) async fn read_sql<T: Send + 'static>(
        &self,
        operation: impl Future<Output = Result<T>> + Send + 'static,
    ) -> Result<T> {
        if self.has_cold_reader() {
            return crate::native_archive::cold_sql(async move { Ok(operation.await?) })
                .await
                .map_err(|err| {
                    err.downcast::<Error>()
                        .unwrap_or_else(|err| Error::Invalid(err.to_string()))
                });
        }
        operation.await
    }

    /// Stream a single statement from a read-only snapshot. The cursor owns the
    /// snapshot until it is exhausted or dropped. Reading never publishes a revision.
    pub async fn query(&self, sql: &str, params: impl IntoParams) -> Result<QueryRows> {
        let mut reader = self.clone();
        reader.read_only = true;
        // The image can outlive this call in the cache. Its private database
        // handle must not hold a reference back to the cache that owns it.
        let cache = reader.embedded_reads.take();
        let snapshot = reader.open_with_cache(cache.as_deref(), false).await?;
        #[cfg(not(target_arch = "wasm32"))]
        let reusable = if snapshot.db.is_native() {
            snapshot.check_native_statement(sql, true)? && snapshot.db.native_primary.is_some()
        } else {
            false
        };
        #[cfg(target_arch = "wasm32")]
        let reusable = false;
        let rows = snapshot.open_rows(sql, params, false, reusable).await?;
        Ok(QueryRows {
            rows,
            snapshot: Some(snapshot),
            #[cfg(not(target_arch = "wasm32"))]
            reusable,
        })
    }
}

/// A streaming result from [`Database::query`], pinned to one committed snapshot.
pub struct QueryRows {
    rows: SqlRows,
    snapshot: Option<Transaction>,
    #[cfg(not(target_arch = "wasm32"))]
    reusable: bool,
}

impl QueryRows {
    pub fn columns(&self) -> Vec<turso::Column> {
        self.rows.columns()
    }

    pub async fn next(&mut self) -> Result<Option<Row>> {
        let result = self.rows.next().await;
        if !matches!(result, Ok(Some(_))) && self.snapshot.is_some() {
            // Release the statement before a connection can be checked out again.
            self.rows = SqlRows::Finished(self.rows.columns());
            let snapshot = self.snapshot.take().expect("live rows own their snapshot");
            #[cfg(not(target_arch = "wasm32"))]
            if self.reusable && result.is_ok() {
                snapshot.finish_primary_read(false).await?;
            }
            #[cfg(target_arch = "wasm32")]
            drop(snapshot);
        }
        result
    }
}

enum SqlRows {
    Finished(Vec<turso::Column>),
    Local(turso::Rows),
    #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
    Cold(crate::ArchiveRows),
}

impl SqlRows {
    fn columns(&self) -> Vec<turso::Column> {
        match self {
            Self::Finished(columns) => columns.clone(),
            Self::Local(rows) => rows.columns(),
            #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
            Self::Cold(rows) => rows.columns(),
        }
    }
    async fn next(&mut self) -> Result<Option<Row>> {
        match self {
            Self::Finished(_) => Ok(None),
            Self::Local(rows) => Ok(rows.next().await?),
            #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
            Self::Cold(rows) => rows.next().await.map_err(|err| {
                err.downcast::<turso::Error>()
                    .map(Error::Sql)
                    .unwrap_or_else(|err| Error::Invalid(err.to_string()))
            }),
        }
    }
}

impl Transaction {
    pub(super) fn journal_image(&self) -> Result<&crate::image::WorkingImage> {
        self.image
            .as_ref()
            .ok_or_else(|| Error::Invalid("operation requires a journal snapshot".into()))
    }

    pub(crate) async fn enable_foreign_keys(&self) -> Result<()> {
        self.connection
            .execute("PRAGMA foreign_keys = ON", ())
            .await?;
        Ok(())
    }

    fn note_sql_error(&self, error: &turso::Error) {
        #[cfg(not(target_arch = "wasm32"))]
        if let Some(writer) = &self.concurrent {
            writer.note_sql_error(error);
        }
        #[cfg(target_arch = "wasm32")]
        let _ = error;
    }

    /// Execute one statement and collect its column metadata, rows and change count.
    pub async fn run(&self, sql: &str, params: impl IntoParams) -> Result<turso::BatchResult> {
        #[cfg(not(target_arch = "wasm32"))]
        self.check_concurrent_statement(sql)?;
        #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
        if self.db.has_cold_reader() {
            let connection = self.connection.clone();
            let sql = sql.to_owned();
            let params = params.into_params()?;
            return self
                .db
                .read_sql(async move {
                    connection
                        .batch([(sql, params)])
                        .await?
                        .pop()
                        .ok_or_else(|| Error::Invalid("missing statement result".into()))
                })
                .await;
        }
        let mut results = self
            .connection
            .batch([(sql, params)])
            .await
            .inspect_err(|error| self.note_sql_error(error))?;
        results
            .pop()
            .ok_or_else(|| Error::Invalid("missing statement result".into()))
    }

    pub fn is_active(&self) -> Result<bool> {
        Ok(!self.connection.is_autocommit()?)
    }

    pub async fn columns(&self, sql: &str) -> Result<Vec<turso::Column>> {
        #[cfg(not(target_arch = "wasm32"))]
        if self.db.is_native() {
            self.check_native_statement(sql, false)?;
        } else {
            self.check_concurrent_statement(sql)?;
        }
        #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
        if self.db.has_cold_reader() {
            let connection = self.connection.clone();
            let sql = sql.to_owned();
            return self
                .db
                .read_sql(async move { Ok(connection.prepare(&sql).await?.columns()) })
                .await;
        }
        Ok(self.connection.prepare(sql).await?.columns())
    }

    /// Candidate for the next publication when this transaction opened.
    /// With concurrent transactions, the UUID stays fixed and the final revision
    /// is assigned by [`Transaction::commit`] after preceding publications.
    pub fn receipt(&self) -> Receipt {
        self.receipt
    }

    pub async fn execute(&self, sql: &str, params: impl IntoParams) -> Result<u64> {
        #[cfg(not(target_arch = "wasm32"))]
        self.check_concurrent_statement(sql)?;
        #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
        if self.db.has_cold_reader() {
            let connection = self.connection.clone();
            let sql = sql.to_owned();
            let params = params.into_params()?;
            return self
                .db
                .read_sql(async move { Ok(connection.execute(&sql, params).await?) })
                .await;
        }
        Ok(self
            .connection
            .execute(sql, params)
            .await
            .inspect_err(|error| self.note_sql_error(error))?)
    }

    pub async fn query(&self, sql: &str, params: impl IntoParams) -> Result<Rows<'_>> {
        self.query_for_sink(sql, None, params, false).await
    }

    pub(crate) async fn query_for_sink(
        &self,
        sql: &str,
        parsed: Option<&turso::core::ast::Cmd>,
        params: impl IntoParams,
        streams_rows: bool,
    ) -> Result<Rows<'_>> {
        #[cfg(not(target_arch = "wasm32"))]
        let reusable = if self.db.is_native() {
            // The SQL service already parsed this exact text. Direct callers
            // such as KV still need to parse and validate it here.
            let select = match parsed {
                Some(cmd) => self.check_native_command(cmd, true)?,
                None => self.check_native_statement(sql, true)?,
            };
            select && self.db.native_primary.is_some() && self.db.is_read_only()
        } else {
            self.check_concurrent_statement(sql)?;
            false
        };
        #[cfg(target_arch = "wasm32")]
        let reusable = {
            let _ = parsed;
            false
        };
        Ok(Rows {
            inner: self.open_rows(sql, params, streams_rows, reusable).await?,
            transaction: self,
        })
    }

    async fn open_rows(
        &self,
        sql: &str,
        params: impl IntoParams,
        streams_rows: bool,
        reusable: bool,
    ) -> Result<SqlRows> {
        #[cfg(all(feature = "cluster", not(target_arch = "wasm32")))]
        if self.db.has_cold_reader() {
            let connection = self.connection.clone();
            let sql = sql.to_owned();
            let params = params.into_params()?;
            let mut rows = self
                .db
                .read_sql(async move { Ok(connection.query(&sql, params).await?) })
                .await?;
            if streams_rows {
                rows.pause_timeout_between_rows()?;
            }
            return Ok(SqlRows::Cold(crate::ArchiveRows::cold(rows)));
        }
        let mut rows = if reusable && sql.len() <= 4096 {
            self.connection
                .prepare_cached(sql)
                .await
                .inspect_err(|err| self.note_sql_error(err))?
                .query(params)
                .await
        } else {
            self.connection.query(sql, params).await
        }
        .inspect_err(|err| self.note_sql_error(err))?;
        if streams_rows {
            rows.pause_timeout_between_rows()?;
        }
        Ok(SqlRows::Local(rows))
    }

    pub async fn rollback(self) -> Result<()> {
        self.connection.execute("ROLLBACK", ()).await?;
        Ok(())
    }

    pub async fn commit(self) -> Result<Receipt> {
        #[cfg(not(target_arch = "wasm32"))]
        let tx = {
            if let Some(primary) = self.db.native_primary.clone() {
                return primary.commit(&self).await;
            }
            let mut tx = self;
            if let Some(writer) = tx.concurrent.take() {
                return writer.submit(tx).await;
            }
            tx
        };
        #[cfg(target_arch = "wasm32")]
        let tx = self;
        tx.prepare().await?.publish().await
    }

    pub(super) async fn checkpoint_wal(&self) -> Result<()> {
        let mut rows = self
            .connection
            .query("PRAGMA wal_checkpoint(TRUNCATE)", ())
            .await?;
        let row = rows
            .next()
            .await?
            .ok_or_else(|| Error::Invalid("missing checkpoint status".into()))?;
        if row.get::<i64>(0)? != 0 || row.get::<i64>(1)? != row.get::<i64>(2)? {
            return Err(Error::Invalid("incomplete WAL checkpoint".into()));
        }
        drop(rows);
        Ok(())
    }
}

/// A live SQL cursor borrows its transaction so it cannot run across publication.
pub struct Rows<'tx> {
    inner: SqlRows,
    transaction: &'tx Transaction,
}

impl Rows<'_> {
    pub fn columns(&self) -> Vec<turso::Column> {
        self.inner.columns()
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) fn last_insert_rowid(&self) -> Option<i64> {
        match &self.inner {
            SqlRows::Local(rows) => rows.last_insert_rowid(),
            _ => None,
        }
    }

    pub async fn next(&mut self) -> Result<Option<Row>> {
        self.inner.next().await.inspect_err(|err| {
            if let Error::Sql(err) = err {
                self.transaction.note_sql_error(err);
            }
        })
    }
}
