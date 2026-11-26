#![doc = include_str!("../README.md")]

mod image;

use std::sync::Arc;

use object_store::{ObjectStore, PutMode, path::Path};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use thiserror::Error;
use turso::{Connection, IntoParams, Row};
use uuid::Uuid;

#[derive(Debug, Error)]
pub enum Error {
    #[error(transparent)]
    Sql(#[from] turso::Error),
    #[error(transparent)]
    EngineIo(#[from] turso::core::LimboError),
    #[error(transparent)]
    Storage(#[from] object_store::Error),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error("invalid recovery data: {0}")]
    Invalid(String),
    #[error("another transaction committed revision {0}")]
    Conflict(u64),
    #[error("publication outcome unknown for {receipt:?}: {source}")]
    OutcomeUnknown {
        receipt: Receipt,
        source: object_store::Error,
    },
}

pub type Result<T> = std::result::Result<T, Error>;

/// Identifies a particular transaction's attempt to publish one revision.
#[derive(Debug, Copy, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct Receipt {
    pub revision: u64,
    pub id: Uuid,
}

#[derive(Serialize, Deserialize)]
struct Record {
    format: u8,
    receipt: Receipt,
    sha256: String,
}

#[derive(Clone)]
pub struct Database {
    store: Arc<dyn ObjectStore>,
    prefix: Path,
    key: [u8; 32],
}

impl Database {
    /// Use one stable object prefix and one externally held key per database.
    /// The store must support strongly consistent reads and atomic create-only PUTs.
    pub fn new(store: Arc<dyn ObjectStore>, prefix: Path, key: [u8; 32]) -> Self {
        Self { store, prefix, key }
    }

    fn record_path(&self, revision: u64) -> Path {
        self.prefix
            .child("commits")
            .child(format!("{revision:020}"))
    }

    fn image_path(&self, id: Uuid) -> Path {
        self.prefix.child("images").child(id.to_string())
    }

    async fn record(&self, revision: u64) -> Result<Option<Record>> {
        let object = match self.store.get(&self.record_path(revision)).await {
            Ok(object) => object,
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            Err(err) => return Err(err.into()),
        };
        let bytes = object.bytes().await?;
        let record: Record = serde_json::from_slice(&bytes)
            .map_err(|err| Error::Invalid(format!("commit {revision}: {err}")))?;
        if record.format != 1 || record.receipt.revision != revision {
            return Err(Error::Invalid(format!("unexpected record at {revision}")));
        }
        Ok(Some(record))
    }

    /// Inspect an uncertain outcome. A vacant slot may still have a PUT in flight.
    pub async fn receipt_at(&self, revision: u64) -> Result<Option<Receipt>> {
        Ok(self.record(revision).await?.map(|r| r.receipt))
    }

    /// Rebuild the latest published state into a new private Turso I/O backend.
    pub async fn begin(&self) -> Result<Transaction> {
        let mut next = 1;
        let mut latest = None;
        while let Some(record) = self.record(next).await? {
            latest = Some(record);
            next = next
                .checked_add(1)
                .ok_or_else(|| Error::Invalid("revision overflow".into()))?;
        }

        let receipt = Receipt {
            revision: next,
            id: Uuid::new_v4(),
        };
        let name = receipt.id.to_string();
        let image = image::WorkingImage::new(&name)?;
        if let Some(record) = latest {
            let bytes = self
                .store
                .get(&self.image_path(record.receipt.id))
                .await?
                .bytes()
                .await?;
            if hex::encode(Sha256::digest(&bytes)) != record.sha256 {
                return Err(Error::Invalid(format!(
                    "image checksum at revision {}",
                    record.receipt.revision
                )));
            }
            image.load(&bytes)?;
        }
        let db = turso::Builder::new_local(&name)
            .with_io_impl(image.io.clone())
            .experimental_encryption(true)
            .with_encryption(turso::EncryptionOpts {
                cipher: "aes256gcm".into(),
                hexkey: hex::encode(self.key),
            })
            .build()
            .await?;
        let connection = db.connect()?;
        connection.execute("BEGIN", ()).await?;
        Ok(Transaction {
            db: self.clone(),
            connection,
            image,
            receipt,
        })
    }

    /// A single SQL statement with the same remote commit guarantee as a transaction.
    pub async fn execute(&self, sql: &str, params: impl IntoParams) -> Result<Receipt> {
        let tx = self.begin().await?;
        tx.execute(sql, params).await?;
        tx.commit().await
    }
}

/// SQL statements run against a private snapshot. Dropping it discards the work.
pub struct Transaction {
    db: Database,
    connection: Connection,
    image: image::WorkingImage,
    receipt: Receipt,
}

impl Transaction {
    /// Execute one statement and collect its column metadata, rows and change count.
    pub async fn run(&self, sql: &str, params: impl IntoParams) -> Result<turso::BatchResult> {
        let mut results = self.connection.batch([(sql, params)]).await?;
        results
            .pop()
            .ok_or_else(|| Error::Invalid("missing statement result".into()))
    }

    pub fn is_active(&self) -> Result<bool> {
        Ok(!self.connection.is_autocommit()?)
    }

    pub async fn columns(&self, sql: &str) -> Result<Vec<turso::Column>> {
        Ok(self.connection.prepare(sql).await?.columns())
    }

    pub fn receipt(&self) -> Receipt {
        self.receipt
    }

    pub async fn execute(&self, sql: &str, params: impl IntoParams) -> Result<u64> {
        Ok(self.connection.execute(sql, params).await?)
    }

    pub async fn query(&self, sql: &str, params: impl IntoParams) -> Result<Rows<'_>> {
        Ok(Rows {
            inner: self.connection.query(sql, params).await?,
            _transaction: self,
        })
    }

    pub async fn rollback(self) -> Result<()> {
        self.connection.execute("ROLLBACK", ()).await?;
        Ok(())
    }

    pub async fn commit(self) -> Result<Receipt> {
        self.prepare().await?.publish().await
    }

    async fn prepare(self) -> Result<PreparedCommit> {
        // Turso's COMMIT is private. The public commit point is the slot PUT below.
        self.connection.execute("COMMIT", ()).await?;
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
        let bytes = self.image.bytes()?;
        let record = Record {
            format: 1,
            receipt: self.receipt,
            sha256: hex::encode(Sha256::digest(&bytes)),
        };
        self.db
            .store
            .put_opts(
                &self.db.image_path(self.receipt.id),
                bytes.into(),
                PutMode::Create.into(),
            )
            .await?;
        Ok(PreparedCommit {
            db: self.db,
            record,
        })
    }
}

/// A live SQL cursor borrows its transaction so it cannot run across publication.
pub struct Rows<'tx> {
    inner: turso::Rows,
    _transaction: &'tx Transaction,
}

impl Rows<'_> {
    pub async fn next(&mut self) -> Result<Option<Row>> {
        Ok(self.inner.next().await?)
    }
}

struct PreparedCommit {
    db: Database,
    record: Record,
}

impl PreparedCommit {
    async fn publish(&self) -> Result<Receipt> {
        let receipt = self.record.receipt;
        let bytes =
            serde_json::to_vec(&self.record).map_err(|err| Error::Invalid(err.to_string()))?;
        match self
            .db
            .store
            .put_opts(
                &self.db.record_path(receipt.revision),
                bytes.into(),
                PutMode::Create.into(),
            )
            .await
        {
            Ok(_) => Ok(receipt),
            // A retry can observe a conflict after the original PUT succeeded.
            // Read the slot before deciding what happened to this transaction.
            Err(source) => match self.db.receipt_at(receipt.revision).await {
                Ok(Some(existing)) if existing == receipt => Ok(receipt),
                Ok(Some(_)) => Err(Error::Conflict(receipt.revision)),
                _ => Err(Error::OutcomeUnknown { receipt, source }),
            },
        }
    }
}

#[cfg(test)]
mod tests;
