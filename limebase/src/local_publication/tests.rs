use super::*;
use crate::{Error, Result, checkpoint_blocks::pack_path};
use std::sync::{Arc, Mutex};

#[cfg(unix)]
mod power_cut;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn local_checkpoint_flushes_payload_pack_and_slot_in_order() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let store = Arc::new(open_local_store(temp.path().join("new/store"))?);
    let db = Database::new_local(store.clone(), "tenants/main".into(), [42; 32])
        .with_paged_checkpoints();
    let events = Arc::new(Mutex::new(Vec::new()));
    *db.publications.local_sync_probe.lock().unwrap() = Some(Arc::new({
        let events = events.clone();
        move |path, _| {
            events
                .lock()
                .unwrap()
                .push((path.to_owned(), path.exists()));
            Ok(())
        }
    }));
    let receipt = db
        .execute("CREATE TABLE docs AS SELECT zeroblob(8454144) AS body", ())
        .await?;
    let record = db.record(1).await?.unwrap();
    assert!(!record.ranges.as_ref().unwrap().blocks.is_empty());
    let mut expected = Vec::new();
    for key in [
        record.path(&db.prefix),
        pack_path(&db, receipt),
        db.record_path(1),
    ] {
        let file = store.path_to_filesystem(&key)?;
        // Flush the original writing handle before exposing its final name.
        expected.push((file.clone(), false));
        expected.extend(
            file.ancestors()
                .skip(1)
                .take(key.parts().count())
                .map(|dir| (dir.to_owned(), true)),
        );
    }
    assert_eq!(*events.lock().unwrap(), expected);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_local_barriers_prevent_acknowledgment() -> Result<()> {
    for failed in [
        "upload-intents",
        "images",
        "index-blocks",
        "slot file",
        "commits",
    ] {
        let temp = tempfile::tempdir()?;
        let store = Arc::new(open_local_store(temp.path())?);
        let db = Database::new_local(store.clone(), "nested/db".into(), [8; 32])
            .with_cleanup_tracking()
            .with_paged_checkpoints();
        let key = if failed == "slot file" {
            db.record_path(1)
        } else {
            db.prefix.child(failed)
        };
        let obstacle = store.path_to_filesystem(&key)?;
        *db.publications.local_sync_probe.lock().unwrap() = Some(Arc::new(move |path, _| {
            if path == obstacle {
                return Err(io::Error::other("injected flush failure"));
            }
            Ok(())
        }));
        let tx = db.begin().await?;
        let receipt = tx.receipt();
        let payload = crate::image::CommitPayload {
            bytes: vec![7; 8_454_144],
            patch: None,
        };
        let result = async {
            tx.prepare_payload(None, false, payload)
                .await?
                .publish()
                .await
        }
        .await;
        if failed == "commits" {
            assert!(
                matches!(result, Err(Error::OutcomeUnknown { receipt: uncertain, .. }) if uncertain == receipt)
            );
            // The create reached its final name. Neither reconciliation
            // inside commit nor a later receipt query can skip its barrier.
            assert_eq!(db.record(1).await?.unwrap().receipt, receipt);
            assert!(db.receipt_at(1).await.is_err());
            *db.publications.local_sync_probe.lock().unwrap() = None;
            assert_eq!(db.receipt_at(1).await?, Some(receipt));
        } else {
            assert!(result.is_err(), "{failed}");
            assert!(db.record(1).await?.is_none(), "{failed}");
        }
    }
    Ok(())
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn warm_local_directory_barriers_recheck_the_entire_chain() -> Result<()> {
    use std::sync::atomic::{AtomicBool, Ordering};
    let temp = tempfile::tempdir()?;
    let root = temp.path().canonicalize()?;
    let store = Arc::new(open_local_store(&root)?);
    let dirs = Arc::new(Mutex::new(Vec::new()));
    let fail = Arc::new(AtomicBool::new(false));
    let probe: SyncProbe = Arc::new({
        let dirs = dirs.clone();
        let fail = fail.clone();
        let root = root.clone();
        move |path, file| {
            if file.metadata()?.is_dir() {
                dirs.lock().unwrap().push(path.to_owned());
                if path == root && fail.load(Ordering::Relaxed) {
                    return Err(io::Error::other("interrupted ancestor barrier"));
                }
            }
            Ok(())
        }
    });
    let open = || {
        let db = Database::new_local(store.clone(), "tenant/db".into(), [0; 32]);
        *db.publications.local_sync_probe.lock().unwrap() = Some(probe.clone());
        db
    };
    let db = open();
    let other = open();
    let leaf = root.join("tenant/db/objects");
    let full: Vec<_> = leaf.ancestors().take(4).collect();
    let write = |db: &Database, n: u8| {
        let db = db.clone();
        async move {
            db.create_immutable(
                &db.prefix.child("objects").child(n.to_string()),
                Bytes::from(vec![n]),
            )
            .await
        }
    };
    let observed = || std::mem::take(&mut *dirs.lock().unwrap());

    // Independent handles may create the same directories concurrently.
    tokio::try_join!(write(&db, 1), write(&other, 2))?;
    let both = observed();
    for directory in &full {
        assert_eq!(both.iter().filter(|p| p.as_path() == *directory).count(), 2);
    }
    write(&db, 3).await?;
    assert_eq!(observed(), [leaf.as_path()]);

    // Replacing only the leaf invalidates both authorities independently.
    fs::rename(&leaf, leaf.with_file_name("original"))?;
    write(&other, 4).await?;
    assert_eq!(observed(), full);
    fail.store(true, Ordering::Relaxed);
    assert!(write(&db, 5).await.is_err());
    assert_eq!(observed(), full);
    fail.store(false, Ordering::Relaxed);
    write(&db, 6).await?;
    assert_eq!(observed(), full);
    write(&db, 7).await?;
    assert_eq!(observed(), [leaf.as_path()]);

    // The leaf survives, but its parent binding was replaced.
    let parent = leaf.parent().unwrap();
    let old = parent.with_file_name("old-db");
    fs::rename(parent, &old)?;
    fs::create_dir(parent)?;
    fs::rename(old.join("objects"), &leaf)?;
    write(&db, 8).await?;
    assert_eq!(observed(), full);
    Ok(())
}
