use super::*;
use crate::{Error, Result, checkpoint_blocks::pack_path};
use std::sync::{Arc, Mutex};

#[cfg(unix)]
mod power_cut;
mod rollover;

async fn wait_for_preparation(db: &Database) {
    use std::time::Duration;
    tokio::time::timeout(Duration::from_secs(10), async {
        while db.publications.journal.lock().unwrap().preparing {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("journal preparation must finish");
}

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
        db.storage_owner_path(),
        record.path(&db.prefix),
        pack_path(&db, receipt),
        db.record_path(1),
    ] {
        let object = db.local_object(&key)?.unwrap();
        let file = object.path;
        let is_journal = object.revision.is_some();
        // Install a synced empty journal. A separate data barrier precedes its
        // first watermark, which is itself synced before the directory chain.
        expected.push((file.clone(), false));
        if is_journal {
            expected.extend([(file.clone(), true), (file.clone(), true)]);
        }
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
        let obstacle = db.local_object(&key)?.unwrap().path;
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
            // Complete frame bytes are visible. Neither reconciliation nor
            // a later receipt query can skip the interrupted barrier.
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn journal_appends_sync_data_then_watermark_and_preserve_create_only_across_handles()
-> Result<()> {
    use futures_util::TryStreamExt;
    use object_store::ObjectStore;
    let dir = tempfile::tempdir()?;
    let disk = Arc::new(open_local_store(dir.path())?);
    let open = || Database::new_local(disk.clone(), "notes".into(), [6; 32]);
    let db = open();
    let other = open();
    let events = Arc::new(Mutex::new(Vec::new()));
    *db.publications.local_sync_probe.lock().unwrap() = Some(Arc::new({
        let events = events.clone();
        move |_, file| {
            events.lock().unwrap().push(file.metadata()?.is_dir());
            Ok(())
        }
    }));
    let one = db.record_path(1);
    let two = db.record_path(2);
    db.create_immutable(&one, Bytes::from_static(b"one"))
        .await?;
    events.lock().unwrap().clear();
    db.create_immutable(&two, Bytes::from_static(b"two"))
        .await?;
    assert_eq!(*events.lock().unwrap(), [false, false]);
    assert_eq!(other.store.get(&two).await?.bytes().await?, "two");
    let three = db.record_path(3);
    let (a, b) = tokio::join!(
        db.create_immutable(&three, Bytes::from_static(b"a")),
        other.create_immutable(&three, Bytes::from_static(b"b")),
    );
    assert_ne!(a.is_ok(), b.is_ok());
    let expected = if a.is_ok() { "a" } else { "b" };
    assert_eq!(open().store.get(&three).await?.bytes().await?, expected);
    let beyond = db.record_path(257);
    other
        .create_immutable(&beyond, Bytes::from_static(b"next"))
        .await?;
    let mut slots: Vec<_> = db
        .store
        .list(Some(&db.prefix.child("commits")))
        .map_ok(|meta| meta.location)
        .try_collect()
        .await?;
    slots.sort();
    assert_eq!(slots, [one, two, three, beyond]);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn torn_journal_tail_can_be_replaced_but_corruption_fails_closed() -> Result<()> {
    use object_store::ObjectStore;
    let dir = tempfile::tempdir()?;
    let disk = Arc::new(open_local_store(dir.path())?);
    let open = || Database::new_local(disk.clone(), "notes".into(), [6; 32]);
    let db = open();
    let one = db.record_path(1);
    let two = db.record_path(2);
    db.create_immutable(&one, Bytes::from_static(b"first"))
        .await?;
    let path = db.local_object(&one)?.unwrap().path;
    let first = fs::read(&path)?;
    db.create_immutable(&two, Bytes::from_static(b"interrupted publication"))
        .await?;
    let complete = fs::read(&path)?;
    drop(db);
    let next = first.len().next_multiple_of(4096);
    let mut unsealed = complete.clone();
    unsealed[..16384].copy_from_slice(&first[..16384]);
    let mut cuts: Vec<_> = [
        first.len() + 1,
        next + 1,
        next + 52,
        next + 83,
        next + 84,
        complete.len() - 1,
    ]
    .into_iter()
    .map(|length| unsealed[..length].to_vec())
    .collect();
    // Allocation may have reached its final size while the header or body
    // contains old sectors, zeroes or only part of the intended write.
    cuts.push(unsealed.clone());
    for range in [
        next..complete.len(),
        next..next + 84,
        next + 84..complete.len(),
        next + 20..next + 45,
    ] {
        let mut data = unsealed.clone();
        data[range].fill(0);
        cuts.push(data);
    }
    // A fully synced frame can still have a torn watermark. The previous
    // generation occupies a different sector and remains readable.
    for range in [0..28, 0..51, 28..45] {
        let mut data = unsealed.clone();
        for sector in [0, 8192] {
            let torn = sector + range.start..sector + range.end;
            data[torn.clone()].copy_from_slice(&complete[torn]);
        }
        cuts.push(data);
    }
    for bytes in cuts {
        fs::write(&path, bytes)?;
        let db = open();
        assert_eq!(db.store.get(&one).await?.bytes().await?, "first");
        assert!(matches!(
            db.store.get(&two).await,
            Err(object_store::Error::NotFound { .. })
        ));
        db.create_immutable(&two, Bytes::from_static(b"replacement"))
            .await?;
        assert_eq!(open().store.get(&two).await?.bytes().await?, "replacement");
    }
    // An acknowledged generation survives loss of either watermark sector.
    // Confirmation repairs its other copy before reporting the receipt again.
    for damaged in [0, 8192] {
        let mut bytes = complete.clone();
        if damaged == 0 {
            bytes[damaged..damaged + 4096].fill(0);
        } else {
            bytes.copy_within(4096..8192, damaged);
        }
        fs::write(&path, bytes)?;
        let db = open();
        let (a, b) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            tokio::try_join!(db.store.get(&two), db.store.get(&two))
        })
        .await
        .expect("concurrent journal repair completed")?;
        assert_eq!(a.bytes().await?, "interrupted publication");
        assert_eq!(b.bytes().await?, "interrupted publication");
        let restored = fs::read(&path)?;
        assert_eq!(
            &restored[damaged..damaged + 60],
            &complete[damaged..damaged + 60]
        );
    }
    // A crash may also leave an older, checksummed generation in one member
    // of the pair. The complete newer member wins and repairs the stale copy.
    let mut interrupted = complete.clone();
    interrupted[8192..8192 + 60].copy_from_slice(&first[8192..8192 + 60]);
    fs::write(&path, interrupted)?;
    assert_eq!(
        open().store.get(&two).await?.bytes().await?,
        "interrupted publication"
    );
    {
        use sha2::{Digest, Sha256};
        let mut disagreeing = complete.clone();
        disagreeing[20..28].copy_from_slice(&(first.len() as u64).to_be_bytes());
        let digest = Sha256::digest(&disagreeing[..28]);
        disagreeing[28..60].copy_from_slice(&digest);
        fs::write(&path, disagreeing)?;
        assert!(open().store.get(&two).await.is_err());
    }
    for damaged in [next + 12, next + 52, next + 84] {
        let mut bytes = complete.clone();
        bytes[damaged] ^= 1;
        fs::write(&path, &bytes)?;
        let db = open();
        assert!(matches!(
            db.store.get(&two).await,
            Err(object_store::Error::Generic { .. })
        ));
        assert!(
            db.create_immutable(&two, Bytes::from_static(b"replacement"))
                .await
                .is_err()
        );
        assert_eq!(fs::read(&path)?, bytes);
    }
    fs::write(&path, &complete[..complete.len() - 1])?;
    assert!(open().store.get(&two).await.is_err());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_watermark_barrier_requires_reconciliation_before_ack() -> Result<()> {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let dir = tempfile::tempdir()?;
    let disk = Arc::new(open_local_store(dir.path())?);
    let open = || Database::new_local(disk.clone(), "notes".into(), [6; 32]);
    let db = open();
    db.execute("CREATE TABLE values_table(n INTEGER)", ())
        .await?;
    let tx = db.begin().await?;
    tx.execute("INSERT INTO values_table VALUES(1)", ()).await?;
    let attempt = tx.receipt();
    let segment = db.local_object(&db.record_path(2))?.unwrap().path;
    let barriers = AtomicUsize::new(0);
    let failure: SyncProbe = Arc::new(move |path, _| {
        if path == segment && barriers.fetch_add(1, Ordering::Relaxed) >= 1 {
            return Err(io::Error::other("watermark barrier unavailable"));
        }
        Ok(())
    });
    *db.publications.local_sync_probe.lock().unwrap() = Some(failure.clone());
    assert!(
        matches!(tx.commit().await, Err(Error::OutcomeUnknown{receipt, ..}) if receipt == attempt)
    );
    let other = open();
    *other.publications.local_sync_probe.lock().unwrap() = Some(failure);
    assert!(other.receipt_at(2).await.is_err());
    *other.publications.local_sync_probe.lock().unwrap() = None;
    assert_eq!(other.receipt_at(2).await?, Some(attempt));
    Ok(())
}
