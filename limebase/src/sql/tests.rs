use std::{sync::Arc, task::Poll};

use anyhow::Result;

use libsql_hrana::proto as p;
use object_store::{memory::InMemory, path::Path};

use super::{Database, Engine, Session};

fn engine() -> Engine {
    Engine::new(Database::new(
        Arc::new(InMemory::new()),
        Path::from("test"),
        [42; 32],
    ))
}

#[cfg(feature = "http")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn server_reuses_sequential_writes_and_releases_its_idle_engine() -> Result<()> {
    let store = Arc::new(InMemory::new());
    let open = || Database::new(store.clone(), "warm".into(), [42; 32]).with_paged_checkpoints();
    let db = open();
    let server = Engine::for_server(db.clone());
    let mut client = Session::default();
    db.execute("CREATE TABLE counters(value INTEGER)", ())
        .await?;
    let update = p::Stmt::new("UPDATE counters SET value=value+1", false);
    client
        .execute(
            &server,
            p::Stmt::new("INSERT INTO counters VALUES (0)", false),
        )
        .await?;
    let first = db.mvcc.lock().await.clone();
    assert!(first.upgrade().is_some());
    server.sweep_warm_writer();
    client.execute(&server, update.clone()).await?;
    server.sweep_warm_writer();
    assert!(first.ptr_eq(&*db.mvcc.lock().await));
    assert!(first.upgrade().is_some());

    open().execute("UPDATE counters SET value=40", ()).await?;
    client.execute(&server, update).await?;
    assert!(first.upgrade().is_none());
    let latest = db.mvcc.lock().await.clone();
    assert!(latest.upgrade().is_some());
    server.sweep_warm_writer();
    assert!(latest.upgrade().is_some());
    server.sweep_warm_writer();
    assert!(latest.upgrade().is_none());
    let reader = open().begin().await?;
    let mut rows = reader.query("SELECT value FROM counters", ()).await?;
    assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 41);
    Ok(())
}

#[cfg(feature = "http")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn warm_cache_budgets_materialized_pages_and_skips_large_full_images() -> Result<()> {
    let store = Arc::new(InMemory::new());
    let open = || Database::new(store.clone(), "warm-size".into(), [42; 32]);
    let paged = open().with_paged_checkpoints();
    paged
        .execute(
            "CREATE TABLE padding AS SELECT zeroblob(1048576) AS data",
            (),
        )
        .await?;
    let file_budget = 512 * 1024;
    for (db, sparse) in [(paged, true), (open(), false)] {
        let server = Engine::for_server(db.clone());
        server
            .warm_writer
            .as_ref()
            .unwrap()
            .lock()
            .unwrap()
            .file_budget = file_budget;
        let (permit, tx) = server.begin(super::Access::Concurrent).await?;
        let files = tx.concurrent.as_ref().unwrap().private_file_bytes()?;
        if sparse {
            assert!(files < file_budget, "resident file bytes: {files}");
        } else {
            assert!(files > file_budget, "resident file bytes: {files}");
        }
        tx.rollback().await?;
        drop(permit);
        assert_eq!(db.mvcc.lock().await.upgrade().is_some(), sparse);
    }
    Ok(())
}

#[cfg(feature = "http")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn commit_immediately_releases_a_writer_that_grew_beyond_its_cache_budget() -> Result<()> {
    let db = engine().db.with_paged_checkpoints();
    db.execute("CREATE TABLE padding(data BLOB)", ()).await?;
    let server = Engine::for_server(db.clone());
    let cache = server.warm_writer.as_ref().unwrap();
    cache.lock().unwrap().file_budget = 512 * 1024;
    let mut client = Session::default();
    client
        .execute(&server, p::Stmt::new("BEGIN CONCURRENT", false))
        .await?;
    assert!(cache.lock().unwrap().writer.is_some());
    client
        .execute(
            &server,
            p::Stmt::new("INSERT INTO padding VALUES (zeroblob(1048576))", false),
        )
        .await?;
    client
        .execute(&server, p::Stmt::new("COMMIT", false))
        .await?;
    assert!(db.mvcc.lock().await.upgrade().is_none());
    let result = client
        .execute(
            &server,
            p::Stmt::new("SELECT length(data) FROM padding", true),
        )
        .await?;
    assert!(matches!(
        result.rows[0].values[0],
        p::Value::Integer { value: 1048576 }
    ));
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn autocommit_can_update_another_row_while_a_concurrent_transaction_is_open() -> Result<()> {
    let engine = engine();
    let mut client = Session::default();
    let mut active = Session::default();
    for sql in [
        "CREATE TABLE accounts(id INTEGER PRIMARY KEY, balance INTEGER)",
        "INSERT INTO accounts VALUES (1, 10), (2, 20)",
    ] {
        client.execute(&engine, p::Stmt::new(sql, false)).await?;
    }
    for sql in [
        "BEGIN CONCURRENT",
        "UPDATE accounts SET balance = 99 WHERE id = 1",
    ] {
        active.execute(&engine, p::Stmt::new(sql, false)).await?;
    }
    client
        .execute(
            &engine,
            p::Stmt::new("UPDATE accounts SET balance = 21 WHERE id = 2", false),
        )
        .await?;
    active
        .execute(&engine, p::Stmt::new("ROLLBACK", false))
        .await?;
    let result = client
        .execute(
            &engine,
            p::Stmt::new("SELECT balance FROM accounts ORDER BY id", true),
        )
        .await?;
    assert!(matches!(
        result.rows[0].values[0],
        p::Value::Integer { value: 10 }
    ));
    assert!(matches!(
        result.rows[1].values[0],
        p::Value::Integer { value: 21 }
    ));
    Ok(())
}

#[tokio::test]
async fn describe_distinguishes_reading_and_writing_user_version() {
    let engine = engine();
    let session = Session::default();
    for (sql, is_readonly) in [
        ("PRAGMA user_version", true),
        ("PRAGMA user_version = 42", false),
    ] {
        let result = session.describe(&engine, sql.into()).await.unwrap();
        assert_eq!(result.is_readonly, is_readonly);
    }
}

#[tokio::test]
async fn returning_reports_changes_independent_of_requested_rows() {
    let engine = engine();
    let mut session = Session::default();
    session
        .execute(
            &engine,
            p::Stmt::new("CREATE TABLE notes (id INTEGER PRIMARY KEY)", false),
        )
        .await
        .unwrap();
    session
        .execute(&engine, p::Stmt::new("BEGIN IMMEDIATE", false))
        .await
        .unwrap();
    for (sql, want_rows, affected_rows, returned_rows) in [
        ("INSERT INTO notes VALUES (1), (2) RETURNING id", true, 2, 2),
        (
            "UPDATE notes SET id = 3 WHERE id = 2 RETURNING id",
            false,
            1,
            0,
        ),
        ("DELETE FROM notes WHERE id = 4 RETURNING id", true, 0, 0),
        ("SELECT id FROM notes", true, 0, 2),
    ] {
        let result = session
            .execute(&engine, p::Stmt::new(sql, want_rows))
            .await
            .unwrap();
        assert_eq!(result.affected_row_count, affected_rows, "{sql}");
        assert_eq!(result.rows.len(), returned_rows, "{sql}");
    }
    session
        .execute(&engine, p::Stmt::new("COMMIT", false))
        .await
        .unwrap();
}

#[tokio::test]
async fn non_finite_row_values_return_a_statement_error() {
    let engine = engine();
    let mut session = Session::default();
    let Err(error) = session
        .execute(&engine, p::Stmt::new("SELECT 1.0e+999", true))
        .await
    else {
        panic!("infinity cannot be represented in a Hrana JSON float");
    };
    assert_eq!(error.to_string(), "non-finite floating-point result");
    let result = session
        .execute(&engine, p::Stmt::new("SELECT 1.0", true))
        .await
        .unwrap();
    assert!(matches!(
        result.rows[0].values[0],
        p::Value::Float { value: 1.0 }
    ));
}

#[tokio::test]
async fn rejected_returning_value_rolls_back_only_its_statement() -> Result<()> {
    let engine = engine();
    let mut session = Session::default();
    for sql in [
        "CREATE TABLE notes (id INTEGER PRIMARY KEY)",
        "BEGIN",
        "INSERT INTO notes VALUES (1)",
    ] {
        session.execute(&engine, p::Stmt::new(sql, false)).await?;
    }
    let Err(error) = session
        .execute(
            &engine,
            p::Stmt::new("INSERT INTO notes VALUES (2) RETURNING 1.0e+999", true),
        )
        .await
    else {
        panic!("expected an unrepresentable result to fail");
    };
    assert_eq!(error.to_string(), "non-finite floating-point result");
    session
        .execute(&engine, p::Stmt::new("COMMIT", false))
        .await?;

    let result = session
        .execute(&engine, p::Stmt::new("SELECT id FROM notes", true))
        .await?;
    assert_eq!(result.rows.len(), 1);
    assert!(matches!(
        result.rows[0].values[0],
        p::Value::Integer { value: 1 }
    ));
    Ok(())
}

#[tokio::test]
async fn handoff_allows_an_admitted_deferred_transaction_to_write() -> Result<()> {
    let mut engine = engine();
    let epoch = engine.db.promote(None).await?;
    engine.db = engine.db.with_primary_epoch(epoch);
    engine
        .db
        .execute("CREATE TABLE notes (id INTEGER)", ())
        .await?;
    let mut active = Session::default();
    active
        .execute(&engine, p::Stmt::new("BEGIN", false))
        .await?;
    let handoff = engine.db.handoff();
    tokio::pin!(handoff);
    assert!(futures_util::poll!(&mut handoff).is_pending());

    for sql in [
        "INSERT INTO notes VALUES (99)",
        "BEGIN IMMEDIATE",
        "BEGIN EXCLUSIVE",
    ] {
        let mut newcomer = Session::default();
        let attempt = newcomer.execute(&engine, p::Stmt::new(sql, false));
        tokio::pin!(attempt);
        let Poll::Ready(Err(err)) = futures_util::poll!(&mut attempt) else {
            panic!("{sql} did not fail promptly during handoff");
        };
        assert_eq!(err.to_string(), "database is busy");
    }

    active
        .execute(
            &engine,
            p::Stmt::new("INSERT INTO notes VALUES (42)", false),
        )
        .await?;
    active
        .execute(&engine, p::Stmt::new("COMMIT", false))
        .await?;
    let successor = handoff.await?;
    assert_eq!(successor.revision, epoch.revision + 3);
    let tx = engine.db.begin().await?;
    let mut rows = tx.query("SELECT id FROM notes", ()).await?;
    assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 42);
    assert!(rows.next().await?.is_none());
    Ok(())
}
