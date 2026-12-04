use super::*;
use futures_util::TryStreamExt;
use object_store::ObjectStore;
use object_store::ObjectStoreExt;
use std::{sync::mpsc, time::Duration};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn completed_preparations_move_directory_flushes_off_consecutive_rollovers() -> Result<()> {
    let root = tempfile::tempdir()?;
    let store = Arc::new(open_local_store(root.path())?);
    let open = || Database::new_local(store.clone(), "orders".into(), [5; 32]);
    let db = open();
    let events = Arc::new(Mutex::new(Vec::new()));
    *db.publications.local_sync_probe.lock().unwrap() = Some(Arc::new({
        let events = events.clone();
        move |path, _| {
            events.lock().unwrap().push(path.to_owned());
            Ok(())
        }
    }));
    let mut published = Vec::new();
    // Start revisions of full 16-transaction groups, across four rollovers.
    for start in (1..=1025).step_by(16) {
        let key = db.record_path(start);
        let path = db.local_object(&key)?.unwrap().path;
        events.lock().unwrap().clear();
        db.create_immutable(&key, start.to_be_bytes().to_vec().into())
            .await?;
        published.push(key);
        if start > 1 && (start - 1).is_multiple_of(256) {
            // The first frame still needs its data barrier and watermark sync.
            assert_eq!(*events.lock().unwrap(), [path.clone(), path]);
        }
        if (start - 1) % 256 == 128 {
            wait_for_preparation(&db).await;
            let cold = open();
            let next = cold.record_path(start + 128);
            assert!(cold.local_object(&next)?.unwrap().path.exists());
            assert!(matches!(
                cold.store.head(&next).await,
                Err(object_store::Error::NotFound { .. })
            ));
            assert!(matches!(
                cold.store.get(&next).await,
                Err(object_store::Error::NotFound { .. })
            ));
            let prefix = cold.prefix.clone().join("commits");
            let mut listed: Vec<_> = cold
                .store
                .list(Some(&prefix))
                .map_ok(|meta| meta.location)
                .try_collect()
                .await?;
            listed.sort();
            assert_eq!(listed, published);
            let mut delimited: Vec<_> = cold
                .store
                .list_with_delimiter(Some(&prefix))
                .await?
                .objects
                .into_iter()
                .map(|meta| meta.location)
                .collect();
            delimited.sort();
            assert_eq!(delimited, published);
        }
    }
    let cold = open();
    for start in (1_u64..=1025).step_by(16) {
        assert_eq!(
            cold.store
                .get(&cold.record_path(start))
                .await?
                .bytes()
                .await?[..],
            start.to_be_bytes()
        );
    }
    db.create_immutable(&db.record_path(1153), "1153".into())
        .await?;
    wait_for_preparation(&db).await;
    drop(db);
    let restarted = open();
    let first = restarted.record_path(1281);
    let segment = restarted.local_object(&first)?.unwrap().path;
    assert!(segment.exists());
    // A new handle has no cached proof that the installed link is durable.
    *restarted.publications.local_sync_probe.lock().unwrap() = Some(Arc::new(move |path, _| {
        if Some(path) == segment.parent() {
            return Err(io::Error::other("directory flush failed"));
        }
        Ok(())
    }));
    assert!(
        restarted
            .create_immutable(&first, "1281".into())
            .await
            .is_err()
    );
    assert!(restarted.store.head(&first).await.is_err());
    *restarted.publications.local_sync_probe.lock().unwrap() = None;
    assert_eq!(restarted.store.get(&first).await?.bytes().await?, "1281");
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stalled_preparation_allows_foreground_rollover_and_retries_after_disk_full() -> Result<()>
{
    for competing_writer in [false, true] {
        let root = tempfile::tempdir()?;
        let store = Arc::new(open_local_store(root.path())?);
        let db = Database::new_local(store.clone(), "orders".into(), [5; 32]);
        let next_key = db.record_path(257);
        let next = db.local_object(&next_key)?.unwrap().path;
        let (started, waiting) = tokio::sync::oneshot::channel();
        let (release, released) = mpsc::channel();
        let attempts = Arc::new(Mutex::new(0));
        *db.publications.local_sync_probe.lock().unwrap() = Some(Arc::new({
            let attempts = attempts.clone();
            let gate = Mutex::new(Some((started, released)));
            let next = next.clone();
            move |path, _| {
                if path == next && !path.exists() {
                    *attempts.lock().unwrap() += 1;
                    if let Some((started, released)) = gate.lock().unwrap().take() {
                        let _ = started.send(());
                        released
                            .recv_timeout(Duration::from_secs(10))
                            .map_err(io::Error::other)?;
                        if !competing_writer {
                            return Err(io::ErrorKind::StorageFull.into());
                        }
                    }
                }
                Ok(())
            }
        }));
        db.create_immutable(&db.record_path(129), "129".into())
            .await?;
        tokio::time::timeout(Duration::from_secs(10), waiting)
            .await
            .unwrap()
            .unwrap();
        for revision in [130, 160, 224, 256] {
            db.create_immutable(&db.record_path(revision), revision.to_string().into())
                .await?;
        }
        let cold = Database::new_local(store, "orders".into(), [5; 32]);
        if competing_writer {
            cold.create_immutable(&next_key, "257".into()).await?;
            db.create_immutable(&db.record_path(385), "385".into())
                .await?;
            // Even with the first worker stalled past another preparation deadline,
            // the handle has only one background job.
            assert!(
                !db.local_object(&db.record_path(513))?
                    .unwrap()
                    .path
                    .exists()
            );
        }
        release.send(()).unwrap();
        wait_for_preparation(&db).await;
        assert_eq!(*attempts.lock().unwrap(), 1);
        if competing_writer {
            assert!(matches!(
                db.create_immutable(&next_key, "duplicate".into()).await,
                Err(object_store::Error::AlreadyExists { .. })
            ));
            db.create_immutable(&db.record_path(386), "386".into())
                .await?;
            wait_for_preparation(&db).await;
            assert!(
                db.local_object(&db.record_path(513))?
                    .unwrap()
                    .path
                    .exists()
            );
        } else {
            assert!(!next.exists());
            db.create_immutable(&next_key, "257".into()).await?;
            assert_eq!(*attempts.lock().unwrap(), 2);
        }
        for revision in [129, 130, 160, 224, 256, 257] {
            assert_eq!(
                cold.store
                    .get(&cold.record_path(revision))
                    .await?
                    .bytes()
                    .await?,
                revision.to_string()
            );
        }
    }
    Ok(())
}
