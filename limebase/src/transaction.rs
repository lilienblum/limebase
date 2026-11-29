//! SQL operations on a pinned transaction and its cursors.

use turso::{IntoParams, Row};

use crate::{Error, Receipt, Result, Transaction};

impl Transaction {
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
        self.check_concurrent_statement(sql)?;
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
        Ok(self
            .connection
            .execute(sql, params)
            .await
            .inspect_err(|error| self.note_sql_error(error))?)
    }

    pub async fn query(&self, sql: &str, params: impl IntoParams) -> Result<Rows<'_>> {
        #[cfg(not(target_arch = "wasm32"))]
        self.check_concurrent_statement(sql)?;
        Ok(Rows {
            inner: self
                .connection
                .query(sql, params)
                .await
                .inspect_err(|error| self.note_sql_error(error))?,
            transaction: self,
        })
    }

    pub async fn rollback(self) -> Result<()> {
        self.connection.execute("ROLLBACK", ()).await?;
        Ok(())
    }

    pub async fn commit(self) -> Result<Receipt> {
        #[cfg(not(target_arch = "wasm32"))]
        let tx = {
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
    inner: turso::Rows,
    transaction: &'tx Transaction,
}

impl Rows<'_> {
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) fn columns(&self) -> Vec<turso::Column> {
        self.inner.columns()
    }

    pub async fn next(&mut self) -> Result<Option<Row>> {
        Ok(self
            .inner
            .next()
            .await
            .inspect_err(|error| self.transaction.note_sql_error(error))?)
    }
}
