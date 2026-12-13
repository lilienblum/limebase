use std::{path::Path, sync::Arc, time::Duration};

use anyhow::Result;
use libsql_hrana::proto as p;

use crate::sql::{Database, Engine, Session, hrana::Batch};

fn open(path: &Path) -> Result<Database> {
    Ok(Database::new_local(
        Arc::new(crate::open_local_store(path)?),
        "ordered".into(),
        [42; 32],
    )
    .with_paged_checkpoints())
}

async fn server(path: &Path) -> Result<Engine> {
    let db = open(path)?;
    let tx = db.begin().await?;
    tx.execute(
        "CREATE TABLE counters(id INTEGER PRIMARY KEY, n INTEGER)",
        (),
    )
    .await?;
    tx.execute("INSERT INTO counters VALUES(1, 1)", ()).await?;
    tx.commit().await?;
    Ok(Engine::for_server(db))
}

fn plain(sql: &str) -> Batch {
    let steps = ["BEGIN IMMEDIATE", sql, "COMMIT"]
        .map(|sql| p::BatchStep {
            condition: None,
            stmt: p::Stmt::new(sql, false),
        })
        .into();
    Batch::new(p::Batch {
        steps,
        ..Default::default()
    })
    .unwrap()
}

fn guarded(statements: &[&str], rollback_on_error: bool) -> Batch {
    let mut batch = p::Batch::transactional(statements.iter().map(|s| p::Stmt::new(*s, false)));
    batch.steps[0].stmt = p::Stmt::new("BEGIN EXCLUSIVE", false);
    if !rollback_on_error {
        batch.steps.pop();
    }
    Batch::new(batch).unwrap()
}

#[test]
fn ambiguous_group_member_reports_its_receipt_and_evaluates_rollback_conditions() {
    use p::BatchCond::{And, Error, Ok};
    let first = crate::Receipt {
        revision: 2,
        id: uuid::Uuid::new_v4(),
    };
    let member = crate::Receipt {
        revision: 3,
        id: uuid::Uuid::new_v4(),
    };
    let failure = Arc::new(crate::Error::OutcomeUnknown {
        receipt: first,
        source: object_store::Error::Generic {
            store: "test",
            source: "interrupted journal flush".into(),
        },
    });
    for (begin, runs_rollback) in [(Ok { step: 0 }, true), (Error { step: 0 }, false)] {
        let mut batch = guarded(&["UPDATE counters SET n=n+1"], true);
        batch.0.steps[3].condition = Some(And(p::BatchCondList {
            conds: vec![begin, Error { step: 2 }],
        }));
        let commit = batch.groupable_commit().unwrap();
        let result = batch
            .failed_commit(
                super::empty_result(batch.0.steps.len()),
                commit,
                crate::publication::member_error(failure.clone(), member),
            )
            .into_step_result();
        let error = result.step_errors[commit].as_ref().unwrap();
        assert_eq!(error.code, "COMMIT_OUTCOME_UNKNOWN");
        assert!(
            error
                .message
                .starts_with(&format!("publication outcome unknown for {member:?}"))
        );
        assert!(result.step_results.iter().all(Option::is_none));
        assert!(result.step_errors[..commit].iter().all(Option::is_none));
        assert_eq!(
            result.step_errors[3].as_ref().map(|e| e.message.as_str()),
            runs_rollback.then_some("no transaction is active")
        );
    }
}

#[test]
fn arguments_on_transaction_control_steps_require_direct_execution() {
    for control in [0, 2, 3] {
        for named in [false, true] {
            let mut batch = guarded(&["UPDATE counters SET n=n+1"], true);
            let stmt = &mut batch.0.steps[control].stmt;
            let value = p::Value::Integer { value: 1 };
            if named {
                stmt.named_args.push(p::NamedArg {
                    name: "unused".into(),
                    value,
                });
            } else {
                stmt.args.push(value);
            }
            assert_eq!(
                batch.groupable_commit(),
                None,
                "step {control}, named={named}"
            );
        }
    }
}

async fn value(db: &Database) -> Result<i64> {
    let tx = db.begin().await?;
    Ok(tx
        .run("SELECT n FROM counters WHERE id=1", ())
        .await?
        .rows()[0]
        .get(0)?)
}

async fn overlapping_writes(
    engine: &mut Engine,
    stream: bool,
) -> [(Session, Result<p::BatchResult>); 2] {
    async fn execute(
        batch: Batch,
        engine: &Engine,
        session: &mut Session,
        stream: bool,
    ) -> Result<p::BatchResult> {
        if !stream {
            return Ok(batch.execute(engine, session).await);
        }
        let request = p::StreamRequest::Batch(p::BatchStreamReq { batch: batch.0 });
        let p::StreamResponse::Batch(response) =
            crate::sql::hrana::dispatch(engine, session, request).await?
        else {
            panic!("expected a batch response")
        };
        Ok(response.result)
    }
    // Debug staging can exceed the production latency budget even for one row.
    engine.ordered_batches.as_mut().unwrap().staging_budget = super::MAX_BATCH_WAIT;
    let mut first = Session::default();
    let mut second = Session::default();
    let (a, b) = {
        // Submit both requests before allowing the worker to start the first one.
        let turn = engine.exclusive_batches.lock().await;
        let a = plain("UPDATE counters SET n=n+1 WHERE id=1");
        let b = guarded(&["UPDATE counters SET n=n*10 WHERE id=1 AND n=2"], true);
        assert_eq!(a.groupable_commit(), Some(2));
        assert_eq!(b.groupable_commit(), Some(2));
        let a = execute(a, engine, &mut first, stream);
        let b = execute(b, engine, &mut second, stream);
        tokio::pin!(a, b);
        assert!(futures_util::poll!(&mut a).is_pending());
        assert!(futures_util::poll!(&mut b).is_pending());
        drop(turn);
        tokio::join!(a, b)
    };
    [(first, a), (second, b)]
}

#[tokio::test]
async fn overlapping_plain_and_guarded_writes_share_one_durable_group() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut engine = server(dir.path()).await?;
    let [(mut first, a), (mut second, b)] = overlapping_writes(&mut engine, false).await;
    for result in [a?, b?] {
        assert!(result.step_errors.iter().all(Option::is_none), "{result:?}");
        assert!(result.step_results[..3].iter().all(Option::is_some));
        assert!(result.step_results[3..].iter().all(Option::is_none));
        assert_eq!(
            result.step_results[1].as_ref().unwrap().affected_row_count,
            1
        );
    }
    let first = first.take_committed_receipt().unwrap();
    let second = second.take_committed_receipt().unwrap();
    assert_eq!((first.revision, second.revision), (2, 3));
    assert_ne!(first.id, second.id);
    let recovered = open(dir.path())?;
    let group = recovered
        .physical_group(recovered.store.as_ref(), first.revision)
        .await?
        .unwrap();
    assert_eq!(group.end(), second.revision);
    for receipt in [first, second] {
        assert_eq!(recovered.receipt_at(receipt.revision).await?, Some(receipt));
    }
    assert_eq!(value(&recovered).await?, 20);
    Ok(())
}

#[tokio::test]
async fn failed_group_flush_returns_each_uncertain_receipt_for_reconciliation() -> Result<()> {
    verify_uncertain_receipts(false).await
}

#[tokio::test]
async fn failed_group_flush_reports_uncertainty_for_the_whole_hrana_request() -> Result<()> {
    verify_uncertain_receipts(true).await
}

async fn verify_uncertain_receipts(stream: bool) -> Result<()> {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let dir = tempfile::tempdir()?;
    let mut engine = server(dir.path()).await?;
    let db = &engine.db;
    let segment = db.local_object(&db.record_path(2))?.unwrap().path;
    let flushes = Arc::new(AtomicUsize::new(0));
    *db.publications.local_sync_probe.lock().unwrap() = Some(Arc::new({
        let flushes = flushes.clone();
        move |path, _| {
            // Let the frame precede the watermark, then fail its final flush and every retry.
            if path == segment && flushes.fetch_add(1, Ordering::Relaxed) >= 1 {
                return Err(std::io::Error::other("group watermark flush failed"));
            }
            Ok(())
        }
    }));
    let replies = overlapping_writes(&mut engine, stream).await;
    assert!(flushes.load(Ordering::Relaxed) >= 3);

    // The independent opener can complete the interrupted barrier and read each exact receipt.
    let recovered = open(dir.path())?;
    let group = recovered
        .physical_group(recovered.store.as_ref(), 2)
        .await?
        .unwrap();
    assert_eq!(group.end(), 3);
    for ((mut session, result), revision) in replies.into_iter().zip(2..=3) {
        assert!(session.take_committed_receipt().is_none());
        let error = if stream {
            crate::sql::hrana::sql_error(result.unwrap_err())
        } else {
            let mut result = result?;
            assert!(result.step_results[2].is_none());
            if revision == 3 {
                assert!(result.step_results[..2].iter().all(Option::is_none));
            }
            result.step_errors[2].take().unwrap()
        };
        let receipt = recovered.receipt_at(revision).await?.unwrap();
        assert_eq!(error.code, "COMMIT_OUTCOME_UNKNOWN");
        assert!(
            error
                .message
                .starts_with(&format!("publication outcome unknown for {receipt:?}"))
        );
    }
    assert_eq!(value(&recovered).await?, 20);
    Ok(())
}

#[tokio::test]
async fn failed_guarded_dml_preserves_rollback_and_open_session() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let engine = server(dir.path()).await?;
    for rollback_on_error in [true, false] {
        let mut session = Session::default();
        let result = guarded(
            &[
                "UPDATE counters SET n=n+100 WHERE id=1",
                "INSERT INTO counters VALUES(1, 999)",
            ],
            rollback_on_error,
        )
        .execute(&engine, &mut session)
        .await;
        assert!(result.step_results[..2].iter().all(Option::is_some));
        assert_eq!(
            result.step_errors[2].as_ref().unwrap().code,
            "SQLITE_CONSTRAINT"
        );
        assert!(result.step_results[3].is_none() && result.step_errors[3].is_none());
        assert_eq!(session.autocommit(), rollback_on_error);
        assert!(session.take_committed_receipt().is_none());
        let observer = open(dir.path())?;
        assert_eq!(observer.receipt_at(2).await?, None);
        assert_eq!(value(&observer).await?, 1);
        if rollback_on_error {
            assert!(result.step_results[4].is_some());
        } else {
            let visible = session
                .execute(
                    &engine,
                    p::Stmt::new("SELECT n FROM counters WHERE id=1", true),
                )
                .await?;
            assert!(matches!(
                visible.rows[0].values[0],
                p::Value::Integer { value: 101 }
            ));
            session
                .execute(&engine, p::Stmt::new("COMMIT", false))
                .await?;
            assert_eq!(session.take_committed_receipt().unwrap().revision, 2);
            assert_eq!(value(&observer).await?, 101);
        }
    }
    Ok(())
}

#[tokio::test]
async fn canceling_a_queued_batch_leaves_no_late_write() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let engine = server(dir.path()).await?;
    let turn = engine.exclusive_batches.lock().await;
    let mut canceled = Session::default();
    {
        let request = plain("UPDATE counters SET n=999 WHERE id=1").execute(&engine, &mut canceled);
        tokio::pin!(request);
        assert!(futures_util::poll!(&mut request).is_pending());
    }
    assert!(canceled.autocommit());
    assert!(canceled.take_committed_receipt().is_none());
    drop(turn);
    let mut next = Session::default();
    let result = tokio::time::timeout(
        Duration::from_secs(3),
        plain("UPDATE counters SET n=n+1 WHERE id=1").execute(&engine, &mut next),
    )
    .await?;
    assert!(result.step_errors.iter().all(Option::is_none), "{result:?}");
    assert_eq!(next.take_committed_receipt().unwrap().revision, 2);
    assert_eq!(value(&open(dir.path())?).await?, 2);
    Ok(())
}

#[tokio::test]
async fn worker_stopping_after_submission_returns_the_member_receipt() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let engine = server(dir.path()).await?;
    let (sender, mut waiting) = tokio::sync::mpsc::channel(1);
    let queue = engine.ordered_batches.as_ref().unwrap();
    *queue.worker.lock().unwrap() = Some(super::Worker {
        runtime: tokio::runtime::Handle::current().id(),
        sender,
    });
    let receipt = crate::Receipt {
        revision: 2,
        id: uuid::Uuid::new_v4(),
    };
    let mut session = Session::default();
    let batch = plain("UPDATE counters SET n=n+1 WHERE id=1");
    let request = p::StreamRequest::Batch(p::BatchStreamReq { batch: batch.0 });
    let stop_worker = async {
        let ticket = waiting.recv().await.unwrap();
        let job = super::admit(ticket, tokio::time::Instant::now() + super::MAX_BATCH_WAIT)
            .await
            .unwrap();
        *job.publishing.lock().unwrap() = Some(receipt);
        // Dropping the job loses the reply after the worker submitted publication.
    };
    let (result, ()) = tokio::join!(
        crate::sql::hrana::dispatch(&engine, &mut session, request),
        stop_worker
    );
    let error = crate::sql::hrana::sql_error(result.unwrap_err());
    assert_eq!(error.code, "COMMIT_OUTCOME_UNKNOWN");
    assert!(error.message.contains(&format!("{receipt:?}")));
    assert!(session.take_committed_receipt().is_none());
    Ok(())
}

#[tokio::test]
async fn an_unpolled_waiter_cannot_hold_a_staged_receipt_indefinitely() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let engine = server(dir.path()).await?;
    let mut active = Session::default();
    let mut parked = Session::default();
    {
        let turn = engine.exclusive_batches.lock().await;
        let a = plain("UPDATE counters SET n=n+1 WHERE id=1").execute(&engine, &mut active);
        let b = plain("UPDATE counters SET n=999 WHERE id=1").execute(&engine, &mut parked);
        tokio::pin!(a, b);
        assert!(futures_util::poll!(&mut a).is_pending());
        assert!(futures_util::poll!(&mut b).is_pending());
        drop(turn);
        // Keep the second ticket alive without polling its request to accept admission.
        let result =
            tokio::time::timeout(super::MAX_BATCH_WAIT + Duration::from_secs(2), a).await?;
        assert!(result.step_errors.iter().all(Option::is_none), "{result:?}");
    }
    assert_eq!(active.take_committed_receipt().unwrap().revision, 2);
    assert!(parked.take_committed_receipt().is_none());
    assert_eq!(value(&open(dir.path())?).await?, 2);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn successor_stages_behind_blocked_flush_and_waits_for_its_result() -> Result<()> {
    use std::sync::Mutex;
    use tokio::sync::oneshot;

    for fail_parent in [false, true] {
        let dir = tempfile::tempdir()?;
        let mut engine = server(dir.path()).await?;
        engine.ordered_batches.as_mut().unwrap().staging_budget = Duration::from_secs(1);
        let db = &engine.db;
        let segment = db.local_object(&db.record_path(2))?.unwrap().path;
        let (release, blocked) = std::sync::mpsc::channel();
        let blocked = Mutex::new(Some(blocked));
        let entered = Arc::new(tokio::sync::Notify::new());
        *db.publications.local_sync_probe.lock().unwrap() = Some(Arc::new({
            let entered = entered.clone();
            move |path, _| {
                if path == segment {
                    if let Some(blocked) = blocked.lock().unwrap().take() {
                        entered.notify_one();
                        blocked.recv_timeout(Duration::from_secs(5)).unwrap();
                    }
                    if fail_parent {
                        return Err(std::io::Error::other("blocked parent flush failed"));
                    }
                }
                Ok(())
            }
        }));
        let queue = engine.ordered_batches.as_ref().unwrap().sender(&engine);
        let issue_ticket = || {
            let (ticket, admitted) = oneshot::channel();
            queue.try_send(ticket).unwrap();
            admitted
        };
        let job = |sql| {
            let batch = plain(sql);
            let (reply, receive) = oneshot::channel();
            let job = super::Job {
                limits: Default::default(),
                commit: batch.groupable_commit().unwrap(),
                batch,
                reply,
                publishing: Arc::default(),
            };
            (job, receive)
        };
        let (parent, mut first) = job("UPDATE counters SET n=n+1");
        issue_ticket().await?.unwrap().send(parent).ok().unwrap();
        tokio::time::timeout(Duration::from_secs(3), entered.notified()).await?;

        // The third admission happens only after the second request has staged
        // successfully against the private n=2. The first flush is still held.
        let (child, mut second) = job("UPDATE counters SET n=n*10 WHERE n=2");
        let child_admitted = issue_ticket();
        let third = issue_ticket();
        child_admitted.await?.unwrap().send(child).ok().unwrap();
        let unused = tokio::time::timeout(Duration::from_secs(3), third).await??;
        drop(unused);
        assert!(matches!(
            first.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        assert!(matches!(
            second.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        assert_eq!(db.read_cache.lock().unwrap().revision(), 1);
        release.send(())?;
        let (first, second) = tokio::try_join!(first, second)?;
        let recovered = open(dir.path())?;
        if fail_parent {
            let super::Outcome::Unconfirmed(failure) = first else {
                panic!("expected an uncertain parent publication");
            };
            assert!(
                matches!(failure.error, crate::Error::OutcomeUnknown { receipt, .. } if receipt.revision == 2)
            );
            assert!(matches!(second, super::Outcome::Direct(_)));
            assert_eq!(recovered.receipt_at(3).await?, None);
        } else {
            for (outcome, revision) in [(first, 2), (second, 3)] {
                let super::Outcome::Finished(result, Some(receipt)) = outcome else {
                    panic!("missing acknowledgment for revision {revision}");
                };
                assert_eq!(receipt.revision, revision);
                assert_eq!(
                    result.step_results[1].as_ref().unwrap().affected_row_count,
                    1
                );
                assert_eq!(recovered.receipt_at(revision).await?, Some(receipt));
            }
            assert_eq!(value(&recovered).await?, 20);
        }
    }
    Ok(())
}
