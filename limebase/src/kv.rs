//! Each named KV store owns a private, encrypted native Turso database.
#[cfg(feature = "http")]
use std::time::{SystemTime, UNIX_EPOCH};

use crate::{Database, Transaction, params};

pub(crate) struct Item {
    pub(crate) value: Option<Vec<u8>>,
    #[cfg_attr(not(feature = "http"), allow(dead_code))]
    pub(crate) length: i64,
    #[cfg_attr(not(feature = "http"), allow(dead_code))]
    pub(crate) ttl: Option<i64>,
}

#[cfg(feature = "http")]
pub(crate) fn now_ms() -> anyhow::Result<i64> {
    Ok(i64::try_from(
        SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis(),
    )?)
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
    let result = tx.run(sql, params![key, now]).await?;
    let Some(row) = result.rows().first() else {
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

/// A pinned snapshot of a dedicated Limebase KV database.
pub struct KvRead(Transaction);

/// A transaction on the same schema served by the KV HTTP endpoints.
/// Drop it to discard every unpublished change.
pub struct KvWrite {
    tx: Transaction,
    initialized: bool,
    changed: bool,
}

impl Database {
    /// Read a dedicated KV database at one committed revision.
    pub async fn kv_read(&self) -> crate::Result<KvRead> {
        let mut reader = self.clone();
        reader.read_only = true;
        Ok(KvRead(reader.begin().await?))
    }

    /// Open a transaction on a dedicated KV database.
    pub async fn kv_write(&self) -> crate::Result<KvWrite> {
        let tx = self.begin().await?;
        Ok(KvWrite {
            initialized: tx.receipt().revision != 1,
            changed: false,
            tx,
        })
    }
}

impl KvRead {
    /// The committed revision visible to this snapshot. Zero denotes an empty history.
    pub fn revision(&self) -> u64 {
        self.0.receipt().revision - 1
    }

    /// Fetch the live bytes at the given Unix time in milliseconds.
    pub async fn get(&self, key: &str, now_ms: i64) -> crate::Result<Option<Vec<u8>>> {
        Ok(read(&self.0, key, true, now_ms)
            .await?
            .and_then(|v| v.value))
    }

    /// Stream live entries from this snapshot with their absolute expiration.
    pub async fn entries(&self, now_ms: i64) -> crate::Result<KvEntries<'_>> {
        let rows = if self.revision() == 0 {
            None
        } else {
            Some(self.0.query("SELECT key, value, expires FROM kv WHERE expires=0 OR expires>? ORDER BY key", [now_ms]).await?)
        };
        Ok(KvEntries(rows))
    }

    /// Count live keys, keys with an expiry and combined key/value bytes.
    pub async fn stats(&self, now_ms: i64) -> crate::Result<KvStats> {
        if self.revision() == 0 {
            return Ok(KvStats::default());
        }
        let result = self.0.run("SELECT count(*), count(NULLIF(expires,0)), coalesce(sum(length(CAST(key AS BLOB))+length(value)),0) FROM kv WHERE expires=0 OR expires>?", [now_ms]).await?;
        let row = &result.rows()[0];
        Ok(KvStats {
            keys: row.get::<i64>(0)? as u64,
            expiring: row.get::<i64>(1)? as u64,
            bytes: row.get::<i64>(2)? as u64,
        })
    }

    /// Release this read snapshot and recycle its native reader where possible.
    pub async fn finish(self) -> crate::Result<()> {
        self.0.finish_primary_read(false).await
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
    /// Insert or overwrite a value. Expiration is an absolute Unix timestamp in milliseconds.
    pub async fn put(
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
            self.tx.execute("CREATE TABLE kv (key TEXT PRIMARY KEY NOT NULL, value BLOB NOT NULL, expires INTEGER NOT NULL)", ()).await?;
            self.tx
                .execute("CREATE INDEX kv_expiry ON kv(expires) WHERE expires>0", ())
                .await?;
            self.initialized = true;
        }
        self.tx.execute("INSERT INTO kv(key,value,expires) VALUES (?,?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value,expires=excluded.expires", params![key, value, expires_at_ms.unwrap_or(0)]).await?;
        self.changed = true;
        Ok(())
    }

    /// Delete a key, returning whether it was live at the given Unix time.
    pub async fn remove(&mut self, key: &str, now_ms: i64) -> crate::Result<bool> {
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
        Ok(expires == 0 || expires > now_ms)
    }

    /// Remove all entries as part of this transaction.
    pub async fn clear(&mut self) -> crate::Result<()> {
        if self.initialized {
            self.changed |= self.tx.execute("DELETE FROM kv", ()).await? != 0;
        }
        Ok(())
    }

    /// Publish all edits together and reclaim up to 16 expired entries.
    pub async fn commit(self, now_ms: i64) -> crate::Result<()> {
        if self.changed {
            self.tx.execute("DELETE FROM kv WHERE rowid IN (SELECT rowid FROM kv WHERE expires>0 AND expires<=? ORDER BY expires LIMIT 16)", [now_ms]).await?;
            self.tx.commit().await?;
        }
        Ok(())
    }
}

#[cfg(feature = "http")]
pub(crate) async fn put(
    db: &Database,
    key: &str,
    value: Vec<u8>,
    expires: i64,
    now: i64,
) -> crate::Result<()> {
    let mut tx = db.kv_write().await?;
    tx.put(key, value, (expires != 0).then_some(expires))
        .await?;
    tx.commit(now).await
}

#[cfg(feature = "http")]
pub(crate) async fn remove(db: &Database, key: &str) -> crate::Result<()> {
    let now = now_ms().map_err(|e| crate::Error::Invalid(e.to_string()))?;
    let mut tx = db.kv_write().await?;
    tx.remove(key, now).await?;
    tx.commit(now).await
}

#[cfg(all(test, feature = "http"))]
mod tests {
    use super::*;

    #[tokio::test]
    async fn ttl_reclamation_keeps_overwritten_items_and_empty_deletes_do_not_advance_history()
    -> anyhow::Result<()> {
        let root = tempfile::tempdir()?;
        let db = Database::open_native_node(root.path(), [8; 32]).await?;
        remove(&db, "missing").await?;
        assert!(db.committed_head().await?.is_none());

        put(&db, "expired", vec![1], 20, 10).await?;
        put(&db, "overwritten", vec![2], 20, 10).await?;
        put(&db, "overwritten", vec![3], 0, 19).await?;
        let mut reader = db.clone();
        reader.read_only = true;
        let tx = reader.begin().await?;
        assert!(read(&tx, "expired", true, 20).await?.is_none());
        assert_eq!(
            read(&tx, "overwritten", true, 21).await?.unwrap().value,
            Some(vec![3])
        );
        tx.finish_primary_read(false).await?;

        put(&db, "next", vec![], 0, 21).await?;
        let tx = reader.begin().await?;
        assert_eq!(
            tx.run("SELECT count(*) FROM kv WHERE key='expired'", ())
                .await?
                .rows()[0]
                .get::<i64>(0)?,
            0
        );
        assert_eq!(
            read(&tx, "overwritten", false, 21).await?.unwrap().ttl,
            None
        );
        tx.finish_primary_read(false).await?;
        Ok(())
    }
}

#[cfg(test)]
mod embedded_tests {
    use super::*;
    #[tokio::test]
    async fn snapshot_and_atomic_replacement_share_the_http_schema() -> crate::Result<()> {
        let dir = tempfile::tempdir()?;
        let mut key = [0; 32];
        getrandom::fill(&mut key).expect("operating system entropy");
        let db = Database::open_native_local(dir.path(), key).await?;
        assert_eq!(db.kv_read().await?.revision(), 0);
        let mut write = db.kv_write().await?;
        write.put("a:b", vec![0, 255], Some(1250)).await?;
        write.put("日本", vec![], None).await?;
        write.commit(1000).await?;
        let snapshot = db.kv_read().await?;
        assert_eq!(snapshot.get("a:b", 1249).await?, Some(vec![0, 255]));
        assert_eq!(snapshot.get("a:b", 1250).await?, None);
        let stats = snapshot.stats(1000).await?;
        assert_eq!((stats.keys, stats.expiring, stats.bytes), (2, 1, 11));
        let mut abandoned = db.kv_write().await?;
        abandoned.clear().await?;
        drop(abandoned);
        let mut replacement = db.kv_write().await?;
        replacement.clear().await?;
        replacement.put("new", vec![1], None).await?;
        replacement.commit(1200).await?;
        let mut entries = snapshot.entries(1200).await?;
        let entry = entries.next().await?.unwrap();
        assert_eq!(
            (entry.key.as_str(), entry.expires_at_ms),
            ("a:b", Some(1250))
        );
        assert!(entries.next().await?.is_some());
        assert!(entries.next().await?.is_none());
        drop(entries);
        snapshot.finish().await?;
        let latest = db.kv_read().await?;
        assert_eq!(latest.get("日本", 1200).await?, None);
        assert_eq!(latest.get("new", 1200).await?, Some(vec![1]));
        latest.finish().await
    }
}
