//! Public embedded KV behavior on a fresh, temporary database per test.
use super::KEY;
use crate::Kv;
use std::time::Duration;

#[tokio::test]
async fn direct_items_persist_and_writers_share_the_handle() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;
    let kv = Kv::open(dir.path(), KEY).await?;
    assert!(kv.get_item("missing").await?.is_none());
    assert!(!kv.remove_item("missing").await?);
    assert_eq!(kv.snapshot().await?.revision(), 0);
    let other = kv.clone();
    let (a, b) = tokio::join!(
        kv.set_item("a:b", vec![0, 255], Some(Duration::from_secs(60))),
        other.set_item("日本", vec![], None),
    );
    a?;
    b?;
    assert_eq!(kv.get_item("a:b").await?, Some(vec![0, 255]));
    assert!(
        kv.set_item("a:b", vec![9], Some(Duration::ZERO))
            .await
            .is_err()
    );
    assert_eq!(kv.get_item("a:b").await?, Some(vec![0, 255]));
    assert!(kv.remove_item("日本").await?);
    assert!(!kv.remove_item("日本").await?);
    drop(other);
    drop(kv);
    let reopened = Kv::open(dir.path(), KEY).await?;
    assert_eq!(reopened.get_item("a:b").await?, Some(vec![0, 255]));
    Ok(())
}

#[tokio::test]
async fn snapshots_pin_revision_and_expiry_across_atomic_replacement() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;
    let kv = Kv::open(dir.path(), KEY).await?;
    let mut write = kv.begin_write_at(1000).await?;
    write
        .set_item("a:b", vec![0, 255], Some(Duration::from_millis(250)))
        .await?;
    write.set_item_until("日本", vec![], None).await?;
    write.commit().await?;
    let snapshot = kv.snapshot_at(1249).await?;
    assert_eq!(snapshot.get_item("a:b").await?, Some(vec![0, 255]));
    assert_eq!(kv.snapshot_at(1250).await?.get_item("a:b").await?, None);
    let stats = snapshot.stats().await?;
    assert_eq!((stats.keys, stats.expiring, stats.bytes), (2, 1, 11));
    let mut abandoned = kv.begin_write_at(1250).await?;
    abandoned.clear().await?;
    drop(abandoned);
    assert_eq!(
        kv.snapshot_at(1250).await?.get_item("日本").await?,
        Some(vec![])
    );
    let mut replacement = kv.begin_write_at(1250).await?;
    replacement.clear().await?;
    replacement.set_item_until("new", vec![1], None).await?;
    replacement.commit().await?;
    let mut entries = snapshot.entries().await?;
    let entry = entries.next().await?.unwrap();
    assert_eq!(
        (entry.key.as_str(), entry.expires_at_ms),
        ("a:b", Some(1250))
    );
    assert_eq!(snapshot.stats().await?.keys, 2);
    assert_eq!(snapshot.get_item("a:b").await?, Some(vec![0, 255]));
    assert!(entries.next().await?.is_some());
    assert!(entries.next().await?.is_none());
    drop(entries);
    snapshot.finish().await?;
    assert_eq!(kv.get_item("日本").await?, None);
    assert_eq!(kv.get_item("new").await?, Some(vec![1]));
    Ok(())
}

#[tokio::test]
async fn a_write_reclaims_expired_rows_and_preserves_overwritten_items() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;
    let kv = Kv::open(dir.path(), KEY).await?;
    let mut write = kv.begin_write_at(10).await?;
    write.set_item_until("expired", vec![1], Some(20)).await?;
    write
        .set_item_until("overwritten", vec![2], Some(20))
        .await?;
    write.commit().await?;
    let mut update = kv.begin_write_at(19).await?;
    update.set_item("overwritten", vec![3], None).await?;
    update.commit().await?;
    assert_eq!(kv.get_item_at("expired", 20).await?, None);
    let mut cleanup = kv.begin_write_at(21).await?;
    cleanup.set_item("next", vec![], None).await?;
    cleanup.commit().await?;
    assert_eq!(kv.get_item_at("overwritten", 21).await?, Some(vec![3]));
    drop(kv);

    // Reading the physical table distinguishes reclamation from TTL filtering.
    let database = crate::Database::open_native_local(dir.path(), KEY).await?;
    let mut rows = database
        .query("SELECT count(*) FROM kv WHERE key='expired'", ())
        .await?;
    assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 0);
    let tx = database.begin().await?;
    let head = crate::kv::read(&tx, "overwritten", false, 21)
        .await?
        .unwrap();
    assert_eq!((head.length, head.ttl), (1, None));
    Ok(())
}

#[tokio::test]
async fn open_rejects_unrelated_sql_tables_without_changing_them() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;
    let db = crate::Database::open_native_local(dir.path(), KEY).await?;
    let tx = db.begin().await?;
    tx.execute("CREATE TABLE kv (message TEXT)", ()).await?;
    tx.execute("INSERT INTO kv VALUES ('keep')", ()).await?;
    tx.commit().await?;
    drop(db);
    assert!(matches!(
        Kv::open(dir.path(), KEY).await,
        Err(crate::Error::Invalid(_))
    ));
    let db = crate::Database::open_native_local(dir.path(), KEY).await?;
    let mut rows = db.query("SELECT message FROM kv", ()).await?;
    assert_eq!(rows.next().await?.unwrap().get::<String>(0)?, "keep");
    Ok(())
}

#[tokio::test]
async fn open_rejects_a_kv_schema_shared_with_an_application() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;
    let kv = Kv::open(dir.path(), KEY).await?;
    kv.set_item("existing", vec![42], None).await?;
    drop(kv);
    let db = crate::Database::open_native_local(dir.path(), KEY).await?;
    db.execute("CREATE TABLE users (id INTEGER PRIMARY KEY)", ())
        .await?;
    drop(db);
    assert!(matches!(
        Kv::open(dir.path(), KEY).await,
        Err(crate::Error::Invalid(_))
    ));
    Ok(())
}
