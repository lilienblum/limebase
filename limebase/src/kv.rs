//! Each named KV store owns a private, encrypted native Turso database.
use std::{
    path::Path,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::sync::{Mutex, OwnedMutexGuard};

use crate::{Database, Transaction, params};

const CREATE_TABLE: &str = "CREATE TABLE kv (key TEXT PRIMARY KEY NOT NULL, value BLOB NOT NULL, expires INTEGER NOT NULL)";
const CREATE_INDEX: &str = "CREATE INDEX kv_expiry ON kv(expires) WHERE expires>0";

pub(crate) struct Item {
    pub(crate) value: Option<Vec<u8>>,
    #[cfg_attr(not(feature = "http"), allow(dead_code))]
    pub(crate) length: i64,
    #[cfg_attr(not(feature = "http"), allow(dead_code))]
    pub(crate) ttl: Option<i64>,
}

pub(crate) fn now_ms() -> crate::Result<i64> {
    let elapsed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(std::io::Error::other)?;
    i64::try_from(elapsed.as_millis()).map_err(|e| std::io::Error::other(e).into())
}

pub(crate) async fn read(
    tx: &Transaction,
    key: &str,
    with_value: bool,
    now: i64,
) -> crate::Result<Option<Item>> {
    // An installed revision zero is an empty database. The first PUT creates
    // the private schema and the first value in one durable transaction.
    if tx.receipt().revision == 1 {
        return Ok(None);
    }
    let sql = if with_value {
        "SELECT expires, value FROM kv WHERE key=? AND (expires=0 OR expires>?)"
    } else {
        "SELECT expires, length(value) FROM kv WHERE key=? AND (expires=0 OR expires>?)"
    };
    let mut rows = tx.query(sql, params![key, now]).await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    let expires = row.get::<i64>(0)?;
    // Round up to whole seconds so an extant item never reports an expired TTL.
    let ttl = (expires != 0).then(|| ((i128::from(expires) - i128::from(now) + 999) / 1000) as i64);
    let (value, length) = if with_value {
        let bytes: Vec<u8> = row.get(1)?;
        let length = bytes.len() as i64;
        (Some(bytes), length)
    } else {
        (None, row.get(1)?)
    };
    Ok(Some(Item { value, length, ttl }))
}

// Older KV stores have no separate type marker. Recognize their entire
// application schema before allowing destructive operations such as clear().
async fn validate_schema(tx: &Transaction) -> crate::Result<()> {
    let invalid =
        || crate::Error::Invalid("directory does not contain a dedicated KV store".into());
    let mut rows = tx
        .query(
            "SELECT name, sql FROM main.sqlite_schema
         WHERE name != '__turso_internal_mvcc_meta'
           AND NOT (type='index' AND sql IS NULL AND name GLOB 'sqlite_autoindex_*')
         ORDER BY name",
            (),
        )
        .await?;
    for (name, ddl) in [("kv", CREATE_TABLE), ("kv_expiry", CREATE_INDEX)] {
        let row = rows.next().await?.ok_or_else(invalid)?;
        let sql = row.get::<String>(1)?;
        if row.get::<String>(0)? != name
            || crate::sql::parse_one(&sql).map_err(|_| invalid())?
                != crate::sql::parse_one(ddl).expect("valid KV schema")
        {
            return Err(invalid());
        }
    }
    if rows.next().await?.is_some() {
        return Err(invalid());
    }
    Ok(())
}

/// An encrypted, embedded byte store. Clones share the same engine and writer.
#[derive(Clone)]
pub struct Kv {
    database: Database,
    writer: Arc<Mutex<()>>,
}

impl Kv {
    /// Open a dedicated KV directory, creating the store if necessary.
    pub async fn open(directory: impl AsRef<Path>, key: [u8; 32]) -> crate::Result<Self> {
        let database = Database::open_local(directory, key).await?;
        let kv = Self::new(database, Arc::default());
        let tx = kv.begin_read().await?;
        if tx.receipt().revision != 1 {
            validate_schema(&tx).await?;
        }
        tx.finish_primary_read(false).await?;
        Ok(kv)
    }

    pub(crate) fn new(database: Database, writer: Arc<Mutex<()>>) -> Self {
        Self { database, writer }
    }

    /// Back up the store, including absolute expirations, to a native archive.
    /// The archive must use the same encryption key as the store.
    #[cfg(feature = "cluster")]
    pub async fn backup(&self, archive: &Database) -> anyhow::Result<Option<crate::Receipt>> {
        self.database.backup(archive).await
    }

    /// Fetch a live value. Missing and expired keys return `None`.
    pub async fn get_item(&self, key: &str) -> crate::Result<Option<Vec<u8>>> {
        self.snapshot().await?.read_and_finish(key).await
    }

    /// Fetch a value, evaluating its expiry at the supplied Unix time in milliseconds.
    pub async fn get_item_at(&self, key: &str, now_ms: i64) -> crate::Result<Option<Vec<u8>>> {
        self.snapshot_at(now_ms).await?.read_and_finish(key).await
    }

    /// Durably replace a value and its optional TTL. Omitting the TTL clears any previous expiry.
    pub async fn set_item(
        &self,
        key: &str,
        value: Vec<u8>,
        ttl: Option<Duration>,
    ) -> crate::Result<()> {
        let mut write = self.begin_write().await?;
        write.set_item(key, value, ttl).await?;
        write.commit().await
    }

    /// Durably delete a key, returning whether it held a live value.
    pub async fn remove_item(&self, key: &str) -> crate::Result<bool> {
        let mut write = self.begin_write().await?;
        let deleted = write.remove_item(key).await?;
        write.commit().await?;
        Ok(deleted)
    }

    /// Pin one committed revision and one expiration cutoff for all reads.
    pub async fn snapshot(&self) -> crate::Result<KvSnapshot> {
        let tx = self.begin_read().await?;
        Ok(KvSnapshot {
            tx,
            now_ms: now_ms()?,
        })
    }

    /// Read the current revision, evaluating TTLs at the supplied Unix time in milliseconds.
    pub async fn snapshot_at(&self, now_ms: i64) -> crate::Result<KvSnapshot> {
        Ok(KvSnapshot {
            tx: self.begin_read().await?,
            now_ms,
        })
    }

    async fn begin_read(&self) -> crate::Result<Transaction> {
        let mut reader = self.database.clone();
        reader.read_only = true;
        reader.begin().await
    }

    /// Begin an atomic batch. Dropping it before commit discards the batch.
    pub async fn begin_write(&self) -> crate::Result<KvWrite> {
        self.start_write(now_ms).await
    }

    /// Begin a batch using a caller-supplied Unix time, in milliseconds, for TTLs.
    pub async fn begin_write_at(&self, now_ms: i64) -> crate::Result<KvWrite> {
        self.start_write(|| Ok(now_ms)).await
    }

    async fn start_write(
        &self,
        clock: impl FnOnce() -> crate::Result<i64>,
    ) -> crate::Result<KvWrite> {
        let writer = self.writer.clone().lock_owned().await;
        let tx = self.database.begin().await?;
        Ok(KvWrite {
            initialized: tx.receipt().revision != 1,
            changed: false,
            tx,
            now_ms: clock()?,
            _writer: writer,
        })
    }
}

/// A committed snapshot with a fixed expiration cutoff.
pub struct KvSnapshot {
    tx: Transaction,
    now_ms: i64,
}

/// A batch of KV edits published together on commit.
pub struct KvWrite {
    tx: Transaction,
    initialized: bool,
    changed: bool,
    pub(crate) now_ms: i64,
    _writer: OwnedMutexGuard<()>,
}

impl KvSnapshot {
    async fn read_and_finish(self, key: &str) -> crate::Result<Option<Vec<u8>>> {
        let value = self.get_item(key).await?;
        self.finish().await?;
        Ok(value)
    }

    /// The committed revision visible to this snapshot. Zero denotes an empty history.
    pub fn revision(&self) -> u64 {
        self.tx.receipt().revision - 1
    }

    /// Fetch the live bytes at this snapshot’s expiration cutoff.
    pub async fn get_item(&self, key: &str) -> crate::Result<Option<Vec<u8>>> {
        Ok(read(&self.tx, key, true, self.now_ms)
            .await?
            .and_then(|v| v.value))
    }

    /// Stream live entries from this snapshot with their absolute expiration.
    pub async fn entries(&self) -> crate::Result<KvEntries<'_>> {
        let rows = if self.revision() == 0 {
            None
        } else {
            Some(self.tx.query("SELECT key, value, expires FROM kv WHERE expires=0 OR expires>? ORDER BY key", [self.now_ms]).await?)
        };
        Ok(KvEntries(rows))
    }

    /// Count live keys, keys with an expiry and combined key/value bytes.
    pub async fn stats(&self) -> crate::Result<KvStats> {
        if self.revision() == 0 {
            return Ok(KvStats::default());
        }
        let mut rows = self.tx.query("SELECT count(*), count(NULLIF(expires,0)), coalesce(sum(length(CAST(key AS BLOB))+length(value)),0) FROM kv WHERE expires=0 OR expires>?", [self.now_ms]).await?;
        let row = rows.next().await?.expect("aggregate returns one row");
        Ok(KvStats {
            keys: row.get::<i64>(0)? as u64,
            expiring: row.get::<i64>(1)? as u64,
            bytes: row.get::<i64>(2)? as u64,
        })
    }

    /// Release this read snapshot and recycle its native reader where possible.
    pub async fn finish(self) -> crate::Result<()> {
        self.tx.finish_primary_read(false).await
    }
}

#[derive(Debug, Default)]
pub struct KvStats {
    pub keys: u64,
    pub expiring: u64,
    pub bytes: u64,
}

pub struct KvEntry {
    pub key: String,
    pub value: Vec<u8>,
    pub expires_at_ms: Option<i64>,
}

pub struct KvEntries<'a>(Option<crate::Rows<'a>>);

impl KvEntries<'_> {
    pub async fn next(&mut self) -> crate::Result<Option<KvEntry>> {
        let Some(rows) = &mut self.0 else {
            return Ok(None);
        };
        let Some(row) = rows.next().await? else {
            return Ok(None);
        };
        let expires = row.get::<i64>(2)?;
        Ok(Some(KvEntry {
            key: row.get(0)?,
            value: row.get(1)?,
            expires_at_ms: (expires != 0).then_some(expires),
        }))
    }
}

impl KvWrite {
    /// Replace both the value and TTL. Positive fractional milliseconds round up.
    pub async fn set_item(
        &mut self,
        key: &str,
        value: Vec<u8>,
        ttl: Option<Duration>,
    ) -> crate::Result<()> {
        let expires = ttl
            .map(|ttl| {
                let ms = i64::try_from(ttl.as_nanos().div_ceil(1_000_000)).ok();
                ms.filter(|&ms| ms > 0)
                    .and_then(|ms| self.now_ms.checked_add(ms))
                    .ok_or_else(|| {
                        crate::Error::Invalid(
                            "TTL must be positive and fit in a millisecond timestamp".into(),
                        )
                    })
            })
            .transpose()?;
        self.set_item_until(key, value, expires).await
    }

    /// Insert or overwrite a value. Expiration is an absolute Unix timestamp in milliseconds.
    pub async fn set_item_until(
        &mut self,
        key: &str,
        value: Vec<u8>,
        expires_at_ms: Option<i64>,
    ) -> crate::Result<()> {
        if expires_at_ms.is_some_and(|ts| ts <= 0) {
            return Err(crate::Error::Invalid(
                "expiry must be a positive Unix timestamp".into(),
            ));
        }
        if !self.initialized {
            self.tx.execute(CREATE_TABLE, ()).await?;
            self.tx.execute(CREATE_INDEX, ()).await?;
            self.initialized = true;
        }
        self.tx.execute("INSERT INTO kv(key,value,expires) VALUES (?,?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value,expires=excluded.expires", params![key, value, expires_at_ms.unwrap_or(0)]).await?;
        self.changed = true;
        Ok(())
    }

    /// Delete a key, returning whether it was live at the given Unix time.
    pub async fn remove_item(&mut self, key: &str) -> crate::Result<bool> {
        if !self.initialized {
            return Ok(false);
        }
        let result = self
            .tx
            .run("DELETE FROM kv WHERE key=? RETURNING expires", [key])
            .await?;
        let Some(row) = result.rows().first() else {
            return Ok(false);
        };
        self.changed = true;
        let expires = row.get::<i64>(0)?;
        Ok(expires == 0 || expires > self.now_ms)
    }

    /// Remove all entries as part of this transaction.
    pub async fn clear(&mut self) -> crate::Result<()> {
        if self.initialized {
            self.changed |= self.tx.execute("DELETE FROM kv", ()).await? != 0;
        }
        Ok(())
    }

    /// Publish all edits together and reclaim up to 16 expired entries.
    pub async fn commit(self) -> crate::Result<()> {
        if self.changed {
            self.tx.execute("DELETE FROM kv WHERE rowid IN (SELECT rowid FROM kv WHERE expires>0 AND expires<=? ORDER BY expires LIMIT 16)", [self.now_ms]).await?;
            self.tx.commit().await?;
        }
        Ok(())
    }
}

#[cfg(all(test, feature = "cluster"))]
mod tests {
    use super::*;
    use object_store::memory::InMemory;

    #[tokio::test]
    async fn native_kv_backup_preserves_values_and_absolute_expirations() -> anyhow::Result<()> {
        let root = tempfile::tempdir()?;
        let parts = [
            uuid::Uuid::new_v4().into_bytes(),
            uuid::Uuid::new_v4().into_bytes(),
        ];
        let key = parts.as_flattened().try_into()?;
        let kv = Kv::open(root.path().join("source"), key).await?;
        let archive = Database::new(Arc::new(InMemory::new()), "archive".into(), key);
        let mut write = kv.begin_write_at(1_000).await?;
        write
            .set_item("temporary", vec![0, 255], Some(Duration::from_millis(20)))
            .await?;
        write.set_item("permanent", vec![42], None).await?;
        write.commit().await?;
        let receipt = kv.backup(&archive).await?;
        assert_eq!(receipt.unwrap().revision, 1);
        kv.remove_item("permanent").await?;

        let path = root.path().join("restored");
        let restored = archive.restore_local(&path).await?;
        assert_eq!(restored.latest_receipt().await?, receipt);
        drop(restored);
        let copy = Kv::open(&path, key).await?;
        assert_eq!(
            copy.get_item_at("temporary", 1_019).await?,
            Some(vec![0, 255])
        );
        assert_eq!(copy.get_item_at("temporary", 1_020).await?, None);
        assert_eq!(copy.get_item("permanent").await?, Some(vec![42]));
        Ok(())
    }
}
