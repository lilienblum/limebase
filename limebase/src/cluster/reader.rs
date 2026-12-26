//! SQL views backed by a native primary, an installed replica, or a signed cold checkpoint.
use super::*;
use crate::{
    Error, Transaction,
    native_primary::{Begin, NativePrimary},
};
use std::sync::OnceLock;

#[derive(Default)]
pub(crate) struct NativeRead(OnceLock<Source>);

enum Source {
    Primary(Arc<NativePrimary>),
    Replica(Arc<NativeReplica>, Uuid),
    Cold(turso::Database, Option<Receipt>),
}

impl NativeRead {
    pub(super) fn primary(&self, db: &Database) {
        let _ = self.0.set(Source::Primary(
            db.native_primary.clone().expect("native writer"),
        ));
    }
    pub(super) fn replica(&self, receiver: &Arc<NativeReplica>, owner: Uuid) {
        let _ = self.0.set(Source::Replica(receiver.clone(), owner));
    }
    pub(crate) fn cold(engine: turso::Database, head: Option<Receipt>) -> Self {
        Self(OnceLock::from(Source::Cold(engine, head)))
    }
    pub(crate) fn is_cold(&self) -> bool {
        matches!(self.0.get(), Some(Source::Cold(..)))
    }
    fn source(&self, db: &Database) -> crate::Result<&Source> {
        if db.pending_replica_history() {
            return Err(Error::ReplicaWarming);
        }
        match self.0.get() {
            Some(Source::Replica(..)) if !db.replica_available() => Err(Error::ReplicaWarming),
            source => source.ok_or(Error::ReplicaWarming),
        }
    }
    pub(crate) async fn check_storage(&self, db: &Database) -> crate::Result<()> {
        let Some(Source::Replica(receiver, owner)) = self.0.get() else {
            return Err(Error::ReplicaWarming);
        };
        let receiver = receiver.clone();
        let archive = NativeArchive::new(db, *owner);
        let checked = tokio::task::spawn_blocking(move || receiver.check_local(&archive))
            .await
            .map_err(|e| Error::Invalid(e.to_string()))
            .and_then(|r| r.map_err(|e| Error::Invalid(e.to_string())));
        if let Some(ready) = &db.replica_ready {
            ready.native_storage_check(checked.is_ok());
        }
        checked
    }
    pub(crate) async fn head(&self, db: &Database) -> crate::Result<Option<Receipt>> {
        Ok(match self.source(db)? {
            Source::Primary(primary) => primary.head().await?,
            Source::Cold(_, head) => *head,
            Source::Replica(receiver, _) => receiver.tip().ok_or(Error::ReplicaWarming)?.receipt(),
        })
    }
    pub(crate) async fn receipt_at(
        &self,
        db: &Database,
        revision: u64,
    ) -> crate::Result<Option<Receipt>> {
        if let Source::Primary(primary) = self.source(db)? {
            return primary.receipt_at(revision).await;
        }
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
        let (conn, head) = match self.source(db)? {
            Source::Primary(primary) => return primary.begin(db, Begin::Read, foreign_keys).await,
            Source::Replica(receiver, _) => receiver
                .read()
                .await
                .map_err(|e| Error::Invalid(e.to_string()))?
                .ok_or(Error::ReplicaWarming)?,
            Source::Cold(engine, head) => {
                let engine = engine.clone();
                (
                    db.read_sql(
                        async move { crate::native_primary::connect_native_sql(&engine).await },
                    )
                    .await?,
                    *head,
                )
            }
        };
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
        self.source(db)?;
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
