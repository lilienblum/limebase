//! A read-only, verified view of a committed Turso image.
use crate::{Database, Error, Receipt, Transaction};
use uuid::Uuid;
pub(crate) struct NativeRead(turso::Database, Option<Receipt>);
impl NativeRead {
    pub(crate) fn cold(engine: turso::Database, head: Option<Receipt>) -> Self {
        Self(engine, head)
    }
    pub(crate) async fn head(&self, _db: &Database) -> crate::Result<Option<Receipt>> {
        Ok(self.1)
    }
    pub(crate) async fn receipt_at(
        &self,
        db: &Database,
        revision: u64,
    ) -> crate::Result<Option<Receipt>> {
        let tx = self.begin(db, false).await?;
        if tx.parent.is_none_or(|r| revision > r.revision) {
            return Ok(None);
        }
        let connection = tx.connection;
        let receipt = db
            .read_sql(async move { Ok(connection.mvcc_commit_receipt(revision)?) })
            .await?;
        if revision != 0 && receipt.is_none() {
            return Err(Error::ReceiptUnavailable(revision));
        }
        Ok(receipt.map(|id| Receipt {
            revision,
            id: Uuid::from_bytes(id),
        }))
    }
    pub(crate) async fn begin(
        &self,
        db: &Database,
        foreign_keys: bool,
    ) -> crate::Result<Transaction> {
        let engine = self.0.clone();
        let head = self.1;
        let conn = db
            .read_sql(async move { crate::native_primary::connect_native_sql(&engine).await })
            .await?;
        let conn = db
            .read_sql(async move {
                conn.execute("PRAGMA query_only=1", ()).await?;
                if foreign_keys {
                    conn.execute("PRAGMA foreign_keys=ON", ()).await?;
                }
                conn.execute("BEGIN", ()).await?;
                Ok(conn)
            })
            .await?;

        Ok(Transaction {
            db: db.clone(),
            connection: conn,
            image: None,
            concurrent: None,
            parent: head,
            receipt: Receipt {
                revision: head
                    .map_or(Some(1), |r| r.revision.checked_add(1))
                    .ok_or_else(|| Error::Invalid("revision overflow".into()))?,
                id: Uuid::new_v4(),
            },
        })
    }
}
