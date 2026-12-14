use std::{sync::Arc, task::Poll};

use anyhow::Result;

use libsql_hrana::proto as p;
use object_store::{ObjectStoreExt, memory::InMemory, path::Path};

use super::{Database, Engine, Session};

fn native_test_key() -> [u8; 32] {
    let key = [
        uuid::Uuid::new_v4().into_bytes(),
        uuid::Uuid::new_v4().into_bytes(),
    ];
    key.as_flattened().try_into().unwrap()
}

fn engine() -> Engine {
    Engine::new(Database::new(
        Arc::new(InMemory::new()),
        Path::from("test"),
        [42; 32],
    ))
}

fn batch<const N: usize>(sql: [&str; N]) -> super::hrana::Batch {
    super::hrana::Batch::new(sql.map(|s| p::Stmt::new(s, false)).into_iter().collect()).unwrap()
}

#[tokio::test]
async fn foreign_key_checks_serialize_parent_deletes_with_child_inserts() -> Result<()> {
    let engine = engine();
    let mut child = Session::default();
    let mut parent = Session::default();
    let sql = |text: &str| p::Stmt::new(text, false);
    for statement in [
        "CREATE TABLE parents(id INTEGER PRIMARY KEY)",
        "CREATE TABLE children(parent INTEGER REFERENCES parents(id))",
        "INSERT INTO parents VALUES (1)",
        "PRAGMA foreign_keys = ON",
        "BEGIN CONCURRENT",
        "INSERT INTO children VALUES (1)",
    ] {
        child.execute(&engine, sql(statement)).await?;
    }
    parent
        .execute(&engine, sql("PRAGMA foreign_keys(1)"))
        .await?;
    let delete = || sql("DELETE FROM parents WHERE id = 1");
    let busy = parent.execute(&engine, delete()).await.unwrap_err();
    assert_eq!(super::hrana::sql_error(busy).code, "SQLITE_BUSY");

    // Neither metadata inspection nor an assignment inside a transaction changes its checks.
    child
        .describe(&engine, "PRAGMA foreign_keys=OFF".into())
        .await?;
    child
        .execute(&engine, sql("EXPLAIN PRAGMA foreign_keys=OFF"))
        .await?;
    child
        .execute(&engine, sql("PRAGMA foreign_keys=OFF"))
        .await?;
    let orphan = child
        .execute(&engine, sql("INSERT INTO children VALUES (9)"))
        .await
        .unwrap_err();
    assert!(
        orphan
            .to_string()
            .to_lowercase()
            .contains("foreign key constraint failed")
    );
    child.execute(&engine, sql("COMMIT")).await?;

    let referenced = parent.execute(&engine, delete()).await.unwrap_err();
    assert!(
        referenced
            .to_string()
            .to_lowercase()
            .contains("foreign key constraint failed")
    );
    Ok(())
}

#[tokio::test]
async fn inspecting_pragma_settings_leaves_the_transaction_writable() -> Result<()> {
    let engine = engine();
    let mut session = Session::default();
    let sql = |s| p::Stmt::new(s, true);
    session.execute(&engine, sql("BEGIN IMMEDIATE")).await?;
    session
        .execute(&engine, sql("CREATE TABLE notes(body TEXT)"))
        .await?;
    // Schema introspection must still see a table created in this transaction.
    let info = session
        .execute(&engine, sql("EXPLAIN PRAGMA table_info(notes)"))
        .await?;
    assert!(
        info.rows
            .iter()
            .flat_map(|row| &row.values)
            .any(|cell| matches!(cell, p::Value::Text { value } if value.as_ref() == "body"))
    );
    session
        .describe(&engine, "PRAGMA query_only=1".into())
        .await?;
    session
        .execute(&engine, sql("INSERT INTO notes VALUES ('after describe')"))
        .await?;
    let plan = session
        .execute(&engine, sql("EXPLAIN PRAGMA query_only(1)"))
        .await?;
    assert!(!plan.rows.is_empty());
    session
        .execute(&engine, sql("INSERT INTO notes VALUES ('after explain')"))
        .await?;
    session.execute(&engine, sql("COMMIT")).await?;
    assert_eq!(
        session
            .execute(&engine, sql("SELECT body FROM notes"))
            .await?
            .rows
            .len(),
        2
    );
    Ok(())
}

#[tokio::test]
async fn deferred_foreign_key_commit_can_be_repaired_or_rolled_back() -> Result<()> {
    let engine = engine();
    let mut writer = Session::default();
    let mut observer = Session::default();
    let sql = |text: &str| p::Stmt::new(text, true);
    for statement in [
        "CREATE TABLE parents(id INTEGER PRIMARY KEY)",
        "CREATE TABLE children(pid REFERENCES parents(id) DEFERRABLE INITIALLY DEFERRED)",
        "PRAGMA foreign_keys=ON",
    ] {
        writer.execute(&engine, sql(statement)).await?;
    }
    writer.take_committed_receipt();
    for finish in ["ROLLBACK", "COMMIT"] {
        writer.execute(&engine, sql("BEGIN")).await?;
        writer
            .execute(&engine, sql("INSERT INTO children VALUES (17)"))
            .await?;
        let error = writer.execute(&engine, sql("COMMIT")).await.unwrap_err();
        assert!(error.to_string().contains("FOREIGN KEY constraint failed"));
        assert!(!writer.autocommit());
        assert!(writer.take_committed_receipt().is_none());
        let children = || sql("SELECT pid FROM children");
        assert_eq!(writer.execute(&engine, children()).await?.rows.len(), 1);
        assert!(observer.execute(&engine, children()).await?.rows.is_empty());
        let insert_parent = || sql("INSERT INTO parents VALUES (17)");
        let busy = observer
            .execute(&engine, insert_parent())
            .await
            .unwrap_err();
        assert_eq!(super::hrana::sql_error(busy).code, "SQLITE_BUSY");
        if finish == "COMMIT" {
            writer.execute(&engine, insert_parent()).await?;
        }
        writer.execute(&engine, sql(finish)).await?;
        assert!(writer.autocommit());
        assert_eq!(
            writer.take_committed_receipt().is_some(),
            finish == "COMMIT"
        );
        let rows = observer.execute(&engine, children()).await?.rows;
        assert_eq!(rows.len(), usize::from(finish == "COMMIT"));
    }
    Ok(())
}

#[tokio::test]
async fn private_commit_with_a_publication_conflict_releases_the_session() -> Result<()> {
    let engine = engine();
    let mut stale = Session::default();
    let mut winner = Session::default();
    let sql = |text: &str| p::Stmt::new(text, true);
    winner
        .execute(&engine, sql("CREATE TABLE ledger(id)"))
        .await?;
    stale.execute(&engine, sql("BEGIN DEFERRED")).await?;
    winner
        .execute(&engine, sql("INSERT INTO ledger VALUES (1)"))
        .await?;
    stale
        .execute(&engine, sql("INSERT INTO ledger VALUES (2)"))
        .await?;
    let error = stale.execute(&engine, sql("COMMIT")).await.unwrap_err();
    assert_eq!(super::hrana::sql_error(error).code, "SQLITE_BUSY");
    assert!(stale.autocommit());
    assert!(stale.take_committed_receipt().is_none());
    let rows = stale
        .execute(&engine, sql("SELECT id FROM ledger"))
        .await?
        .rows;
    assert!(
        matches!(rows.as_slice(), [row] if matches!(row.values[0], p::Value::Integer { value: 1 }))
    );
    Ok(())
}

#[tokio::test]
async fn queued_request_writers_can_cancel_while_an_interactive_writer_commits() -> Result<()> {
    let engine = engine();
    engine
        .db
        .execute("CREATE TABLE ledger(id INTEGER PRIMARY KEY)", ())
        .await?;
    let sql = |text: &str| p::Stmt::new(text, true);
    let capacity = engine.request_writers.available_permits();
    let mut slots = engine
        .request_writers
        .try_acquire_many(capacity.try_into()?)?;

    let mut autocommit = Session::default();
    let mut cancelled = Box::pin(autocommit.execute(&engine, sql("INSERT INTO ledger VALUES (2)")));
    assert!(futures_util::poll!(&mut cancelled).is_pending());
    // The semaphore hands the released slot straight to this unpolled waiter.
    // Cancellation at that point must return it without executing the INSERT.
    drop(slots.split(1).unwrap());
    assert_eq!(engine.request_writers.available_permits(), 0);
    drop(cancelled);
    slots.merge(engine.request_writers.try_acquire()?);
    let mut finite = Session {
        closes_with_request: true,
        ..Session::default()
    };
    let mut waiting = Box::pin(finite.execute(&engine, sql("BEGIN CONCURRENT")));
    assert!(futures_util::poll!(&mut waiting).is_pending());

    // This session stays open between client requests. It can begin, stage and
    // commit a write even when every finite-request slot is occupied.
    let mut interactive = Session::default();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        for text in [
            "BEGIN CONCURRENT",
            "INSERT INTO ledger VALUES (1)",
            "COMMIT",
        ] {
            interactive.execute(&engine, sql(text)).await?;
        }
        Ok::<_, anyhow::Error>(())
    })
    .await??;
    assert!(interactive.take_committed_receipt().is_some());
    assert!(futures_util::poll!(&mut waiting).is_pending());
    drop(slots);
    waiting.await?;
    assert_eq!(engine.request_writers.available_permits(), capacity - 1);
    finite
        .execute(&engine, sql("INSERT INTO ledger VALUES (3)"))
        .await?;
    finite.execute(&engine, sql("COMMIT")).await?;
    assert!(finite.take_committed_receipt().is_some());
    assert!(autocommit.take_committed_receipt().is_none());
    assert_eq!(engine.request_writers.available_permits(), capacity);
    assert_eq!(
        engine.writers.available_permits(),
        super::WRITE_PERMITS as usize
    );

    let rows = autocommit
        .execute(&engine, sql("SELECT id FROM ledger ORDER BY id"))
        .await?
        .rows;
    assert_eq!(rows.len(), 2);
    for (row, id) in rows.iter().zip([1, 3]) {
        assert!(matches!(row.values.as_slice(), [p::Value::Integer { value }] if *value == id));
    }
    Ok(())
}

#[tokio::test]
async fn exclusive_batches_queue_only_for_the_duration_of_a_batch() -> Result<()> {
    let engine = engine();
    engine
        .db
        .execute("CREATE TABLE inventory(stock)", ())
        .await?;
    let checkout = || {
        batch([
            "BEGIN IMMEDIATE",
            "INSERT INTO inventory VALUES(1)",
            "COMMIT",
        ])
    };
    let turn = engine.exclusive_batches.lock().await;
    let mut next = Session::default();
    let waiting = checkout().execute(&engine, &mut next);
    tokio::pin!(waiting);
    assert!(futures_util::poll!(&mut waiting).is_pending());

    let places = engine
        .batch_waiters
        .try_acquire_many((super::MAX_WAITING_BATCHES - 1) as u32)?;
    let mut excess = Session::default();
    let overflow = checkout().execute(&engine, &mut excess);
    tokio::pin!(overflow);
    let Poll::Ready(busy) = futures_util::poll!(&mut overflow) else {
        panic!("an overflowing queue retained the batch");
    };
    assert_eq!(busy.step_errors[0].as_ref().unwrap().code, "SQLITE_BUSY");
    assert!(busy.step_results.iter().all(Option::is_none));
    drop(places);

    // Interactive opens remain independent of the batch queue. Holding their
    // writer across requests must never make a complete batch wait for them.
    let mut interactive = Session::default();
    interactive
        .execute(&engine, p::Stmt::new("BEGIN EXCLUSIVE", false))
        .await?;
    drop(turn);
    let Poll::Ready(busy) = futures_util::poll!(&mut waiting) else {
        panic!("batch waited for an interactive writer");
    };
    assert_eq!(busy.step_errors[0].as_ref().unwrap().code, "SQLITE_BUSY");
    assert!(busy.step_results.iter().all(Option::is_none));
    interactive
        .execute(&engine, p::Stmt::new("ROLLBACK", false))
        .await?;

    let mut first = Session::default();
    let mut second = Session::default();
    let (a, b) = tokio::join!(
        checkout().execute(&engine, &mut first),
        checkout().execute(&engine, &mut second)
    );
    for batch in [a, b] {
        assert!(batch.step_results.iter().all(Option::is_some));
    }
    assert_ne!(
        first.committed_revision.unwrap(),
        second.committed_revision.unwrap()
    );
    let fresh = engine.db.begin().await?;
    assert_eq!(
        fresh
            .run("SELECT count(*) FROM inventory", ())
            .await?
            .rows()[0]
            .get::<i64>(0)?,
        2
    );
    Ok(())
}

#[tokio::test]
async fn exclusive_batch_releases_turn_before_following_statements() -> Result<()> {
    let engine = engine();
    for busy in [false, true] {
        let mut interactive = Session::default();
        if busy {
            interactive
                .execute(&engine, p::Stmt::new("BEGIN IMMEDIATE", false))
                .await?;
        }
        let mut session = Session::default();
        let mut steps = batch(["BEGIN IMMEDIATE", "COMMIT", "SELECT 1", "ROLLBACK"])
            .into_steps(&engine, &session)
            .await;
        assert!(engine.exclusive_batches.try_lock().is_err());
        let (_, begin) = steps.next(&session).unwrap();
        let result = session.execute(&engine, begin?).await;
        assert_eq!(result.is_err(), busy);
        steps.record(result.is_ok(), &session);
        if !busy {
            assert!(engine.exclusive_batches.try_lock().is_err());
            let (_, commit) = steps.next(&session).unwrap();
            session.execute(&engine, commit?).await?;
            steps.record(true, &session);
        }
        // The iterator still exists and the report hasn't run.
        assert!(engine.exclusive_batches.try_lock().is_ok());
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn exclusive_batch_times_out_before_running_any_transaction_steps() -> Result<()> {
    let engine = engine();
    let _slow_batch = engine.exclusive_batches.lock().await;
    let mut session = Session::default();
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(7),
        batch(["BEGIN IMMEDIATE", "CREATE TABLE abandoned(x)", "COMMIT"])
            .execute(&engine, &mut session),
    )
    .await?;
    assert_eq!(result.step_errors[0].as_ref().unwrap().code, "SQLITE_BUSY");
    assert!(result.step_results.iter().all(Option::is_none));
    assert!(session.autocommit());
    assert_eq!(
        engine.batch_waiters.available_permits(),
        super::MAX_WAITING_BATCHES
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reads_share_only_the_verified_image_and_observe_independent_commits() -> Result<()> {
    let store = Arc::new(InMemory::new());
    let open =
        || Database::new(store.clone(), "shared-reads".into(), [42; 32]).with_paged_checkpoints();
    let server = Engine::new(open());
    let peer = open();
    peer.execute("CREATE TABLE counter AS SELECT 1 AS value", ())
        .await?;
    let ((_, old), (_, other)) = tokio::try_join!(
        server.begin(super::Access::Snapshot, false, false),
        server.begin(super::Access::Snapshot, false, false)
    )?;
    assert!(Arc::ptr_eq(
        &old.journal_image()?.file,
        &other.journal_image()?.file
    ));
    assert_ne!(old.receipt().id, other.receipt().id);
    let third = server.begin(super::Access::Snapshot, false, false).await?.1;
    assert!(
        third
            .execute("UPDATE counter SET value=7", ())
            .await
            .is_err()
    );
    drop(third);
    assert!(old.is_active()?);
    assert!(other.is_active()?);

    peer.execute("UPDATE counter SET value=2", ()).await?;
    let latest = server.begin(super::Access::Snapshot, false, false).await?.1;
    assert!(!Arc::ptr_eq(
        &old.journal_image()?.file,
        &latest.journal_image()?.file
    ));
    for (tx, expected) in [(&old, 1), (&other, 1), (&latest, 2)] {
        assert_eq!(
            tx.run("SELECT value FROM counter", ()).await?.rows()[0].get::<i64>(0)?,
            expected
        );
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cached_reads_reuse_verified_ranges_after_an_unrelated_commit() -> Result<()> {
    let store = Arc::new(InMemory::new());
    let open = || {
        Database::new(store.clone(), "adjacent-snapshots".into(), [42; 32]).with_paged_checkpoints()
    };
    let writer = open();
    let seed = writer.begin().await?;
    seed.execute("CREATE TABLE catalog(body BLOB)", ()).await?;
    seed.execute("INSERT INTO catalog VALUES (randomblob(262144))", ())
        .await?;
    seed.execute("CREATE TABLE stock AS SELECT 7 AS qty", ())
        .await?;
    let receipt = seed.commit().await?;
    let checkpoint = writer.record(receipt.revision).await?.unwrap();
    assert!(checkpoint.ranges.is_some());

    let server = Engine::new(open());
    let old = server.begin(super::Access::Snapshot, false, false).await?.1;
    let catalog = "SELECT body FROM catalog";
    let stock = "SELECT qty FROM stock";
    let body = old.run(catalog, ()).await?.rows()[0].get::<Vec<u8>>(0)?;
    assert_eq!(body.len(), 262144);
    assert_eq!(old.run(stock, ()).await?.rows()[0].get::<i64>(0)?, 7);
    let changed = writer.execute("UPDATE stock SET qty=8", ()).await?;
    assert!(writer.record(changed.revision).await?.unwrap().is_patch());

    // Only the previously read checkpoint payload goes offline. The new commit,
    // its authenticated page map and the changed stock page remain available.
    store.delete(&checkpoint.path(&writer.prefix)).await?;
    let latest = server.begin(super::Access::Snapshot, false, false).await?.1;
    for (snapshot, qty) in [(&latest, 8), (&old, 7)] {
        assert_eq!(snapshot.run(stock, ()).await?.rows()[0].get::<i64>(0)?, qty);
        assert_eq!(
            snapshot.run(catalog, ()).await?.rows()[0].get::<Vec<u8>>(0)?,
            body
        );
    }
    Ok(())
}

#[tokio::test]
async fn replacing_an_engines_database_revalidates_the_same_receipt_with_its_new_key() -> Result<()>
{
    let mut server = engine();
    server
        .db
        .execute("CREATE TABLE t AS SELECT 17 AS value", ())
        .await?;
    let mut session = Session::default();
    let query = p::Stmt::new("SELECT value FROM t", true);
    session.execute(&server, query.clone()).await?;
    server.db = Database::new(server.db.store.clone(), server.db.prefix.clone(), [0; 32]);
    assert!(session.execute(&server, query).await.is_err());
    Ok(())
}

#[tokio::test]
async fn a_cached_read_still_rejects_an_invalid_successor() -> Result<()> {
    let server = engine();
    server.db.execute("CREATE TABLE t (x)", ()).await?;
    let first = server.begin(super::Access::Snapshot, false, false).await?.1;
    server
        .db
        .store
        .put(
            &server.db.canonical_record_path(2),
            b"damaged".as_slice().into(),
        )
        .await?;
    assert!(
        server
            .begin(super::Access::Snapshot, false, false)
            .await
            .is_err()
    );
    assert!(first.run("SELECT * FROM t", ()).await?.rows().is_empty());
    Ok(())
}

#[cfg(feature = "http")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_large_paged_read_keeps_its_hot_pages_and_releases_them_when_idle() -> Result<()> {
    let db = engine()
        .db
        .with_read_cache_bytes(512 * 1024)
        .with_paged_checkpoints();
    db.execute("CREATE TABLE t AS SELECT zeroblob(1048576) AS value", ())
        .await?;
    let server = Engine::for_server(db);
    let first = server.begin(super::Access::Snapshot, false, false).await?.1;
    let second = server.begin(super::Access::Snapshot, false, false).await?.1;
    assert!(Arc::ptr_eq(
        &first.journal_image()?.file,
        &second.journal_image()?.file
    ));
    server.sweep_engines();
    server.sweep_engines();
    let after_idle = server.begin(super::Access::Snapshot, false, false).await?.1;
    assert!(!Arc::ptr_eq(
        &first.journal_image()?.file,
        &after_idle.journal_image()?.file
    ));
    assert_eq!(
        second.run("SELECT length(value) FROM t", ()).await?.rows()[0].get::<i64>(0)?,
        1048576
    );
    Ok(())
}

#[tokio::test]
async fn a_disabled_read_cache_retains_no_engine_between_requests() -> Result<()> {
    let server = Engine::new(engine().db.with_read_cache_bytes(0));
    server.db.execute("CREATE TABLE t (x)", ()).await?;
    let first = server.begin(super::Access::Snapshot, false, false).await?.1;
    let second = server.begin(super::Access::Snapshot, false, false).await?.1;
    assert!(!Arc::ptr_eq(
        &first.journal_image()?.file,
        &second.journal_image()?.file
    ));
    Ok(())
}

#[cfg(feature = "http")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn server_reuses_sequential_writes_and_releases_its_idle_engine() -> Result<()> {
    let store = Arc::new(InMemory::new());
    let open = || Database::new(store.clone(), "warm".into(), [42; 32]).with_paged_checkpoints();
    let db = open();
    let server = Engine::for_server(db.clone());
    let cache = server.warm_writer.as_ref().unwrap();
    let cached_writer = || Arc::downgrade(cache.lock().unwrap().writer.as_ref().unwrap());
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
    let first = cached_writer();
    server.sweep_engines();
    client.execute(&server, update.clone()).await?;
    server.sweep_engines();
    assert!(first.ptr_eq(&cached_writer()));

    open().execute("UPDATE counters SET value=40", ()).await?;
    client.execute(&server, update).await?;
    let latest = cached_writer();
    assert!(!first.ptr_eq(&latest));
    crate::tests::wait_for_writer_release(&first).await;
    server.sweep_engines();
    assert!(latest.ptr_eq(&cached_writer()));
    server.sweep_engines();
    assert!(cache.lock().unwrap().writer.is_none());
    crate::tests::wait_for_writer_release(&latest).await;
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
        let (permit, tx) = server
            .begin(super::Access::Concurrent, false, false)
            .await?;
        let files = tx.concurrent.as_ref().unwrap().private_file_bytes()?;
        if sparse {
            assert!(files < file_budget, "resident file bytes: {files}");
        } else {
            assert!(files > file_budget, "resident file bytes: {files}");
        }
        tx.rollback().await?;
        drop(permit);
        let cache = server.warm_writer.as_ref().unwrap();
        assert_eq!(cache.lock().unwrap().writer.is_some(), sparse);
    }
    Ok(())
}

#[cfg(feature = "http")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn commit_evicts_an_oversized_writer_while_another_transaction_uses_it() -> Result<()> {
    let db = engine().db.with_paged_checkpoints();
    db.execute("CREATE TABLE padding(data BLOB)", ()).await?;
    let server = Engine::for_server(db.clone());
    let cache = server.warm_writer.as_ref().unwrap();
    let budget = 512 * 1024;
    cache.lock().unwrap().file_budget = budget;
    let mut client = Session::default();
    client
        .execute(&server, p::Stmt::new("BEGIN CONCURRENT", false))
        .await?;
    let reader = db.begin_concurrent().await?;
    let writer = reader.concurrent.as_ref().unwrap();
    assert!(Arc::ptr_eq(
        cache.lock().unwrap().writer.as_ref().unwrap(),
        writer
    ));
    let count = "SELECT count(*) FROM padding";
    assert_eq!(reader.run(count, ()).await?.rows()[0].get::<i64>(0)?, 0);
    client
        .execute(
            &server,
            p::Stmt::new("INSERT INTO padding VALUES (zeroblob(1048576))", false),
        )
        .await?;
    client
        .execute(&server, p::Stmt::new("COMMIT", false))
        .await?;
    assert!(writer.private_file_bytes()? > budget);
    assert!(cache.lock().unwrap().writer.is_none());
    assert_eq!(reader.run(count, ()).await?.rows()[0].get::<i64>(0)?, 0);
    reader.rollback().await?;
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
async fn conditional_batch_can_continue_after_a_statement_error() -> Result<()> {
    let engine = engine();
    let mut client = Session::default();
    for sql in [
        "CREATE TABLE counter(n INTEGER)",
        "INSERT INTO counter VALUES (0)",
    ] {
        client.execute(&engine, p::Stmt::new(sql, false)).await?;
    }
    let increment = "UPDATE counter SET n=n+1";
    let mut ordinary = batch([
        "BEGIN IMMEDIATE",
        increment,
        "SELECT missing FROM counter",
        increment,
        "COMMIT",
    ]);
    for step in &mut ordinary.0.steps[1..] {
        step.condition = Some(p::BatchCond::Not {
            cond: Box::new(p::BatchCond::IsAutocommit {}),
        });
    }
    let reply = ordinary.execute(&engine, &mut client).await;
    assert!(reply.step_errors[2].is_some());
    assert!(reply.step_results[4].is_some());
    let result = client
        .execute(&engine, p::Stmt::new("SELECT n FROM counter", true))
        .await?;
    assert!(matches!(
        &result.rows[0].values[..],
        [p::Value::Integer { value: 2 }]
    ));
    Ok(())
}

#[tokio::test]
async fn native_describe_and_change_counts_preserve_sqlite_semantics() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let db = Database::open_native_local(directory.path(), [19; 32]).await?;
    let engine = Engine::new(db.clone());
    let mut session = Session::default();
    for (sql, count) in [
        ("CREATE TABLE t(id INTEGER PRIMARY KEY, label TEXT)", 0),
        ("INSERT INTO t VALUES(1,'first'),(2,'second')", 2),
        ("CREATE INDEX by_label ON t(label)", 0),
        ("UPDATE t SET label='changed' RETURNING id", 2),
        ("DELETE FROM t WHERE id=2", 1),
    ] {
        let result = session.execute(&engine, p::Stmt::new(sql, true)).await?;
        assert_eq!(result.affected_row_count, count, "{sql}");
        assert_eq!(
            result.last_insert_rowid,
            sql.starts_with("INSERT").then_some(2)
        );
    }
    let desc = session
        .describe(
            &engine,
            "INSERT INTO t(label) VALUES(:body) RETURNING id".into(),
        )
        .await?;
    assert!(!desc.is_readonly);
    assert_eq!(desc.cols[0].name, "id");
    assert_eq!(desc.params[0].name.as_deref(), Some(":body"));
    assert_eq!(db.receipt_at(6).await?, None);
    Ok(())
}

#[tokio::test]
async fn hosted_limits_stop_a_scan_and_preserve_the_transaction() -> Result<()> {
    use super::{QueryError, QueryLimits};
    let root = tempfile::tempdir()?;
    let db = Database::open_native_local(root.path(), native_test_key())
        .await?
        .with_query_limits(QueryLimits {
            max_value_bytes: 512,
            max_row_bytes: 600,
            max_result_bytes: 1024,
            ..Default::default()
        });
    let engine = Engine::new(db.clone());
    let mut s = Session::default();
    let query = |sql: &str| p::Stmt::new(sql, true);
    for sql in [
        "CREATE TABLE log(id INTEGER PRIMARY KEY)",
        "BEGIN IMMEDIATE",
        "INSERT INTO log VALUES(1)",
    ] {
        s.execute(&engine, query(sql)).await?;
    }
    for sql in [
        "SELECT length(zeroblob(513))",
        "SELECT length(randomblob(513))",
        "SELECT zeroblob(400), zeroblob(400)",
        "SELECT hex(zeroblob(300))",
        "INSERT INTO log VALUES (2) RETURNING zeroblob(513)",
        "INSERT INTO log VALUES (2),(3),(4) RETURNING zeroblob(400)",
        "INSERT INTO log VALUES (2),(3) RETURNING zeroblob(400)",
    ] {
        let err = s.execute(&engine, query(sql)).await.unwrap_err();
        assert!(err.is::<QueryError>(), "{sql}: {err:#}");
        assert_eq!(super::hrana::sql_error(err).code, "SQLITE_TOOBIG");
        assert!(!s.autocommit(), "{sql}");
    }
    let mut stmt = query("SELECT ?");
    stmt.args.push(p::Value::Text {
        value: "x".repeat(513).into(),
    });
    assert!(
        s.execute(&engine, stmt)
            .await
            .unwrap_err()
            .is::<QueryError>()
    );
    s.execute(&engine, query("COMMIT")).await?;
    assert_eq!(
        s.execute(&engine, query("SELECT * FROM log"))
            .await?
            .rows
            .len(),
        1
    );
    let sql = "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n) SELECT i, zeroblob(200) FROM n";
    let mut rows = Vec::new();
    let err = s
        .execute_to(&engine, query(sql), &mut rows)
        .await
        .unwrap_err();
    assert_eq!(
        err.downcast_ref::<QueryError>(),
        Some(&QueryError::ResultTooBig)
    );
    assert!((1..=3).contains(&rows.len()));
    assert!(
        super::query_once(db, sql.to_owned())
            .await
            .unwrap_err()
            .is::<QueryError>()
    );
    Ok(())
}

#[tokio::test]
async fn hosted_limit_rolls_back_a_partial_insert_without_returning() -> Result<()> {
    let db = engine().db;
    db.execute("CREATE TABLE src(y TEXT)", ()).await?;
    db.execute("INSERT INTO src VALUES ('small'), (?)", ("x".repeat(1024),))
        .await?;
    let engine = Engine::new(db.with_query_limits(super::QueryLimits {
        max_value_bytes: 512,
        max_result_bytes: usize::MAX,
        ..Default::default()
    }));
    let mut session = Session::default();
    let stmt = |sql: &str| p::Stmt::new(sql, true);
    for sql in [
        "CREATE TABLE kept(x TEXT)",
        "BEGIN IMMEDIATE",
        "INSERT INTO kept VALUES ('earlier')",
    ] {
        session.execute(&engine, stmt(sql)).await?;
    }
    let err = session
        .execute(&engine, stmt("INSERT INTO kept SELECT y FROM src"))
        .await
        .unwrap_err();
    assert_eq!(super::hrana::sql_error(err).code, "SQLITE_TOOBIG");
    session.execute(&engine, stmt("COMMIT")).await?;
    let result = session.execute(&engine, stmt("SELECT x FROM kept")).await?;
    assert_eq!(result.rows.len(), 1);
    assert!(
        matches!(&result.rows[0].values[0], p::Value::Text {value} if value.as_ref() == "earlier")
    );
    Ok(())
}

#[tokio::test]
async fn hosted_deadlines_interrupt_the_vm_and_leave_the_session_usable() -> Result<()> {
    use super::{QueryError, QueryLimits};
    use std::time::{Duration, Instant};
    let root = tempfile::tempdir()?;
    let db = Database::open_native_local(root.path(), native_test_key()).await?;
    db.execute("CREATE TABLE log(id INTEGER PRIMARY KEY)", ())
        .await?;
    let engine = Engine::new(db.with_query_limits(QueryLimits {
        statement_timeout: Duration::from_millis(35),
        ..Default::default()
    }));
    let mut s = Session::default();
    for action in [
        "SELECT sum(i) FROM n",
        "INSERT INTO log SELECT sum(i) FROM n",
        "INSERT INTO log SELECT sum(i) FROM n RETURNING id",
    ] {
        let sql = format!(
            "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<100000000) {action}"
        );
        let start = Instant::now();
        let err = s
            .execute(&engine, p::Stmt::new(sql, true))
            .await
            .unwrap_err();
        assert_eq!(
            err.downcast_ref::<QueryError>(),
            Some(&QueryError::Timeout),
            "{action}: {err:#}"
        );
        assert!(
            start.elapsed() >= Duration::from_millis(25)
                && start.elapsed() < Duration::from_secs(3)
        );
        assert_eq!(super::hrana::sql_error(err).code, "SQLITE_INTERRUPT");
        let result = s
            .execute(&engine, p::Stmt::new("SELECT * FROM log", true))
            .await?;
        assert!(result.rows.is_empty());
    }
    Ok(())
}

#[tokio::test]
async fn hosted_migration_sql() -> Result<()> {
    let root = tempfile::tempdir()?;
    let engine = Engine::new(Database::open_native_local(root.path(), native_test_key()).await?);
    let mut s = Session::default();
    for sql in [
        "PRAGMA foreign_keys=ON",
        "PRAGMA auto_vacuum=NONE",
        "BEGIN IMMEDIATE",
        "PRAGMA user_version=2",
        "PRAGMA application_id",
        "CREATE TABLE items(id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT UNIQUE)",
        "CREATE TABLE links(id INTEGER REFERENCES items)",
        "INSERT INTO items(name) VALUES('a') ON CONFLICT(name) DO UPDATE SET name=excluded.name RETURNING id",
        "ALTER TABLE items ADD COLUMN data TEXT",
        "PRAGMA foreign_key_check",
        "SELECT * FROM sqlite_sequence",
        "SELECT name FROM sqlite_schema",
        "SELECT json_extract('{\"x\":1}', '$.x')",
        "COMMIT",
        "PRAGMA user_version",
    ] {
        s.execute(&engine, p::Stmt::new(sql, true))
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e:#}"));
    }
    for sql in [
        "PRAGMA application_id=3",
        "CREATE TABLE tags(name TEXT PRIMARY KEY) WITHOUT ROWID",
        "ATTACH ':memory:' AS bad",
        "VACUUM INTO 'bad'",
        "SELECT load_extension('bad')",
        "PRAGMA journal_mode=WAL",
    ] {
        assert!(
            s.execute(&engine, p::Stmt::new(sql, true)).await.is_err(),
            "{sql}"
        );
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn hosted_writer_timeout_releases_admission_and_runs_no_sql() -> Result<()> {
    let engine = engine();
    let mut s = Session::default();
    let stmt = |sql: &str| p::Stmt::new(sql, true);
    s.execute(&engine, stmt("CREATE TABLE ledger(id INTEGER PRIMARY KEY)"))
        .await?;
    let permits = engine
        .request_writers
        .clone()
        .acquire_many_owned(engine.request_writers.available_permits().try_into()?)
        .await?;
    let error = s
        .execute(&engine, stmt("INSERT INTO ledger VALUES(1)"))
        .await
        .unwrap_err();
    assert_eq!(
        error.downcast_ref::<super::QueryError>(),
        Some(&super::QueryError::WriterBusy)
    );
    assert_eq!(super::hrana::sql_error(error).code, "SQLITE_BUSY");
    drop(permits);
    s.execute(&engine, stmt("BEGIN IMMEDIATE")).await?;
    assert!(
        s.execute(&engine, stmt("SELECT * FROM ledger"))
            .await?
            .rows
            .is_empty()
    );
    s.execute(&engine, stmt("ROLLBACK")).await?;
    Ok(())
}

#[tokio::test]
async fn hosted_batch_counts_encoded_rows_and_columns_across_steps() -> Result<()> {
    let engine = Engine::new(engine().db.with_query_limits(super::QueryLimits {
        max_result_bytes: 2048,
        ..Default::default()
    }));
    let mut s = Session::default();
    let stmt = p::Stmt::new("SELECT ? AS payload", true);
    let mut first = stmt.clone();
    first.args.push(p::Value::Text {
        value: "\n".repeat(400).into(),
    });
    let mut second = stmt;
    second.args.push(p::Value::Blob {
        value: vec![0; 600].into(),
    });
    let batch = super::hrana::Batch::new([first, second].into_iter().collect())?;
    let result = batch.execute(&engine, &mut s).await;
    assert!(result.step_results[0].is_some());
    assert_eq!(
        result.step_errors[1].as_ref().unwrap().code,
        "SQLITE_TOOBIG"
    );
    let label = "x".repeat(2048);
    let sql = format!("SELECT 1 AS {label}");
    let err = s
        .execute(&engine, p::Stmt::new(sql, true))
        .await
        .unwrap_err();
    assert_eq!(super::hrana::sql_error(err).code, "SQLITE_TOOBIG");
    Ok(())
}

#[test]
fn exhausted_response_budget_preserves_the_error_code() {
    let mut budget = super::Budget::new(super::QueryLimits::default());
    budget.charge(budget.limits.max_result_bytes).unwrap();
    let error = budget.error(super::QueryError::Timeout.into());
    assert_eq!(error.code, "SQLITE_INTERRUPT");
    assert!(serde_json::to_vec(&error).unwrap().len() < 128);
}

#[tokio::test]
async fn rejected_write_metadata_does_not_commit_the_write() -> Result<()> {
    let root = tempfile::tempdir()?;
    let key = native_test_key();
    let db = Database::open_native_local(root.path(), key).await?;
    let engine = Engine::new(db);
    let mut session = Session::default();
    for sql in [
        "CREATE TABLE log(id INTEGER PRIMARY KEY)",
        "BEGIN IMMEDIATE",
        "INSERT INTO log VALUES(1)",
    ] {
        session.execute(&engine, p::Stmt::new(sql, false)).await?;
    }

    // A previous result left too little room for even an empty column list.
    let mut budget = super::Budget::new(engine.query_limits());
    budget.charge(budget.limits.max_result_bytes - 1)?;
    for sql in [
        "INSERT INTO log VALUES(2)",
        "INSERT INTO log VALUES(3) RETURNING id",
    ] {
        let err = session
            .collect(&engine, p::Stmt::new(sql, false), &mut budget)
            .await
            .unwrap_err();
        assert_eq!(err.downcast_ref(), Some(&super::QueryError::ResultTooBig));
    }
    session
        .execute(&engine, p::Stmt::new("COMMIT", false))
        .await?;
    drop(session);
    drop(engine);
    let db = Database::open_native_local(root.path(), key).await?;
    let result = super::query_once(db, "SELECT id FROM log".to_owned()).await?;
    assert_eq!(result.rows.len(), 1);
    assert!(matches!(
        result.rows[0].values[0],
        p::Value::Integer { value: 1 }
    ));
    Ok(())
}
