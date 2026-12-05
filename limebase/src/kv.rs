//! Each named KV store owns a private, encrypted native Turso database.
use std::time::{SystemTime, UNIX_EPOCH};

use crate::{Database, Transaction, params};

pub(crate) struct Item {
    pub(crate) value: Option<Vec<u8>>,
    pub(crate) length: i64,
    pub(crate) ttl: Option<i64>,
}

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
    let ttl = (expires != 0).then(|| (expires - now - 1) / 1000 + 1);
    let (value, length) = if with_value {
        let bytes: Vec<u8> = row.get(1)?;
        let length = bytes.len() as i64;
        (Some(bytes), length)
    } else {
        (None, row.get(1)?)
    };
    Ok(Some(Item { value, length, ttl }))
}

pub(crate) async fn put(
    db: &Database,
    key: &str,
    value: Vec<u8>,
    expires: i64,
    now: i64,
) -> crate::Result<()> {
    let tx = db.begin().await?;
    if tx.receipt().revision == 1 {
        tx.execute("CREATE TABLE kv (key TEXT PRIMARY KEY NOT NULL, value BLOB NOT NULL, expires INTEGER NOT NULL)", ()).await?;
        tx.execute("CREATE INDEX kv_expiry ON kv(expires) WHERE expires>0", ())
            .await?;
    }
    tx.execute(
        "INSERT INTO kv(key,value,expires) VALUES (?,?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value,expires=excluded.expires",
        params![key, value, expires],
    ).await?;
    // Only purge expired versions observed by this writer transaction. Limiting
    // each pass prevents a backlog from monopolizing the next writer.
    tx.execute(
        "DELETE FROM kv WHERE rowid IN (SELECT rowid FROM kv WHERE expires>0 AND expires<=? ORDER BY expires LIMIT 16)",
        [now],
    ).await?;
    tx.commit().await?;
    Ok(())
}

pub(crate) async fn remove(db: &Database, key: &str) -> crate::Result<()> {
    let tx = db.begin().await?;
    if tx.receipt().revision != 1 && tx.execute("DELETE FROM kv WHERE key=?", [key]).await? != 0 {
        tx.commit().await?;
    }
    Ok(())
}

#[cfg(test)]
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
