#![cfg(not(target_arch = "wasm32"))]

use limebase::{Database, Result, object_store::path::Path, open_local_store, params};
use std::sync::Arc;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_queries_pin_their_snapshot_and_writes_survive_reopen() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let open = || -> Result<Database> {
        Ok(Database::new_local(
            Arc::new(open_local_store(dir.path())?),
            Path::from("notes"),
            [7; 32],
        ))
    };
    let db = open()?;
    let mut empty = db.query("SELECT 1", ()).await?;
    assert_eq!(empty.next().await?.unwrap().get::<i64>(0)?, 1);
    drop(empty);
    assert!(db.receipt_at(1).await?.is_none());

    db.execute("CREATE TABLE notes(id INTEGER PRIMARY KEY, body TEXT)", ())
        .await?;
    db.execute("INSERT INTO notes VALUES (?, ?)", params![1, "first"])
        .await?;
    let mut snapshot = db
        .query("SELECT body FROM notes WHERE id >= ? ORDER BY id", [1])
        .await?;
    assert_eq!(snapshot.columns()[0].name(), "body");
    let tx = db.begin().await?;
    tx.execute("INSERT INTO notes VALUES (2, 'second')", ())
        .await?;
    let committed = tx.commit().await?;
    assert_eq!(snapshot.next().await?.unwrap().get::<String>(0)?, "first");
    assert!(snapshot.next().await?.is_none());
    drop(snapshot);

    let tx = db.begin().await?;
    tx.execute("DELETE FROM notes", ()).await?;
    tx.rollback().await?;
    if let Ok(mut rows) = db.query("DELETE FROM notes RETURNING body", ()).await {
        assert!(rows.next().await.is_err());
    }
    drop(db);
    let db = open()?;
    let mut rows = db.query("SELECT count(*) FROM notes", ()).await?;
    assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 2);
    assert_eq!(db.receipt_at(committed.revision).await?, Some(committed));
    assert!(db.receipt_at(committed.revision + 1).await?.is_none());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_wrong_key_cannot_read_or_write_a_warm_local_checkpoint() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let store = Arc::new(open_local_store(dir.path())?);
    let open = |key| {
        Database::new_local(store.clone(), Path::from("orders"), key).with_paged_checkpoints()
    };
    let correct = open([7; 32]);
    correct
        .execute(
            "CREATE TABLE orders AS SELECT randomblob(131072) AS payload",
            (),
        )
        .await?;
    let sql = "SELECT payload FROM orders";
    let mut order = correct.query(sql, ()).await?;
    let expected = order.next().await?.unwrap().get::<Vec<u8>>(0)?;
    let wrong = open([8; 32]);
    if let Ok(mut rows) = wrong.query(sql, ()).await {
        assert!(rows.next().await.is_err());
    }
    assert!(wrong.begin_concurrent().await.is_err());
    drop((order, correct, wrong));

    let restarted = open([7; 32]);
    let mut rows = restarted.query(sql, ()).await?;
    assert_eq!(rows.next().await?.unwrap().get::<Vec<u8>>(0)?, expected);
    assert!(rows.next().await?.is_none());
    Ok(())
}
