use super::*;
use std::{sync::mpsc, time::Duration};

fn writer(directory: &Path) -> Result<Database> {
    let mut db = Database::new_local(
        Arc::new(open_local_store(directory)?),
        "handoff".into(),
        [9; 32],
    );
    db.fixed_disk_lock = Some(Arc::new(File::create(directory.join("writer-lock"))?));
    Ok(db.with_publication_gate())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn handoff_drains_disk_append_after_commit_future_is_cancelled() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = writer(dir.path())?;
    db.execute("CREATE TABLE orders (id INTEGER)", ()).await?;
    let clone = db.clone();
    let tx = clone.begin().await?;
    tx.execute("INSERT INTO orders VALUES (1)", ()).await?;
    let receipt = tx.receipt();
    let journal = db
        .local_object(&db.record_path(receipt.revision))?
        .unwrap()
        .path;
    let (entered, writing) = tokio::sync::oneshot::channel();
    let (resume, wait) = mpsc::channel();
    let latch = Mutex::new(Some((entered, wait)));
    *db.publications.local_sync_probe.lock().unwrap() = Some(Arc::new(move |path, _| {
        if path == journal
            && let Some((entered, wait)) = latch.lock().unwrap().take()
        {
            let _ = entered.send(());
            wait.recv_timeout(Duration::from_secs(10))
                .map_err(io::Error::other)?;
        }
        Ok(())
    }));

    let mut commit = Box::pin(tx.commit());
    tokio::select! {
        result = &mut commit => panic!("commit finished before its disk barrier: {result:?}"),
        entered = writing => entered.unwrap(),
    }
    drop(commit);
    let mut pause = Box::pin(db.pause_publications());
    assert!(futures_util::poll!(&mut pause).is_pending());
    resume.send(()).unwrap();
    let pause = pause.await?;
    assert_eq!(db.committed_head().await?, Some(receipt));
    pause.retire();
    assert!(matches!(
        clone.execute("INSERT INTO orders VALUES (2)", ()).await,
        Err(Error::ReadOnly)
    ));
    assert_eq!(db.committed_head().await?, Some(receipt));
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn handoff_can_resume_before_grant_and_rejects_old_sessions_after_retirement() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = writer(dir.path())?;
    let initial = db.execute("CREATE TABLE orders (id INTEGER)", ()).await?;
    let clone = db.clone();
    let tx = clone.begin().await?;
    tx.execute("INSERT INTO orders VALUES (1)", ()).await?;
    let pause = db.pause_publications().await?;
    assert_eq!(db.committed_head().await?, Some(initial));
    drop(pause);
    let final_receipt = tx.commit().await?;
    let old_tx = clone.begin_concurrent().await?;
    old_tx.execute("INSERT INTO orders VALUES (2)", ()).await?;
    db.pause_publications().await?.retire();
    assert!(matches!(old_tx.commit().await, Err(Error::ReadOnly)));
    assert_eq!(db.committed_head().await?, Some(final_receipt));
    Ok(())
}
