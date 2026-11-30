use super::*;
use object_store::{
    ObjectStore,
    memory::InMemory,
    throttle::{ThrottleConfig, ThrottledStore},
};

fn database(store: Arc<dyn ObjectStore>) -> Database {
    Database::new(store, "shop".into(), [19; 32]).with_paged_checkpoints()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stalled_read_snapshot_body_falls_back_to_healthy_canonical_objects() -> Result<()> {
    use std::time::Duration;
    let store = Arc::new(ThrottledStore::new(
        InMemory::new(),
        ThrottleConfig::default(),
    ));
    let archive = database(store.clone());
    let writer = database(Arc::new(InMemory::new()));
    let replica = database(Arc::new(InMemory::new()));
    prepare_fixed_writer(&writer, &archive, None, "standalone").await?;
    let receipt = writer
        .execute("CREATE TABLE orders(id INTEGER)", ())
        .await?;
    let checkpoint = copy_next(&writer, &archive, None, 0).await?.unwrap();
    confirm_receipt(&archive, &checkpoint).await?;
    let path = archive_path(&archive).child("read-snapshot");
    store.put(&path, vec![0; 128 * 1024].into()).await?;
    // The optional GET returns its headers immediately, then takes 13s to
    // deliver its body. The small identity, slot and receipt objects stay fast.
    store.config_mut(|cfg| cfg.wait_get_per_byte = Duration::from_micros(100));
    let (_, tip, index) = tokio::time::timeout(
        Duration::from_secs(5),
        verified_read_snapshot(
            &replica,
            &archive,
            None,
            "standalone",
            true,
            receipt.revision,
        ),
    )
    .await??;
    assert!(index.is_none());
    assert_eq!(tip.receipt, receipt);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn read_snapshot_observes_read_fences_and_binds_only_a_confirmed_replica() -> Result<()> {
    let make = || database(Arc::new(InMemory::new()));
    let (primary, archive, replica) = (make(), make(), make());
    let name = Some("shop");
    let url = "https://writer/";
    prepare_fixed_writer(&primary, &archive, name, url).await?;
    let owner = archive.read_owner().await?.unwrap();
    primary
        .execute("CREATE TABLE ledger AS SELECT 1 AS n", ())
        .await?;
    let first = copy_next(&primary, &archive, None, 0).await?.unwrap();
    assert!(
        verified_read_snapshot(&replica, &archive, name, url, true, 0)
            .await
            .is_err()
    );
    assert_eq!(fixed_archive_id(&replica, name).await?, None);
    confirm_receipt(&archive, &first).await?;
    let mut history = History::default();
    history.push(first.clone())?;
    assert!(super::super::read_snapshot::publish(&archive, owner, name, &history).await?);

    for (wrong_name, wrong_url) in [(name, "https://other/"), (Some("other"), url)] {
        assert!(
            verified_read_snapshot(&replica, &archive, wrong_name, wrong_url, true, 0)
                .await
                .is_err()
        );
        assert_eq!(fixed_archive_id(&replica, name).await?, None);
    }
    primary.execute("UPDATE ledger SET n = 2", ()).await?;
    let second = copy_next(&primary, &archive, Some(&first), 0)
        .await?
        .unwrap();
    let (_, staged, index) =
        verified_read_snapshot(&replica, &archive, name, url, true, second.receipt.revision)
            .await?;
    assert_eq!(staged.receipt, first.receipt);
    assert!(index.is_none());
    assert_eq!(fixed_archive_id(&replica, name).await?, Some(owner));

    confirm_receipt(&archive, &second).await?;
    let (_, indexed_tip, index) =
        verified_read_snapshot(&replica, &archive, name, url, true, 0).await?;
    assert_eq!(indexed_tip.receipt, first.receipt);
    let indexed = archive
        .at_confirmed_tip(&indexed_tip, index.unwrap())
        .await?;
    let tx = indexed.begin().await?;
    let mut rows = tx.query("SELECT n FROM ledger", ()).await?;
    assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 1);

    let (_, canonical_tip, index) =
        verified_read_snapshot(&replica, &archive, name, url, true, second.receipt.revision)
            .await?;
    assert_eq!(index.unwrap().last().unwrap().receipt, first.receipt);
    assert_eq!(canonical_tip.receipt, second.receipt);
    archive.store.delete(&archive.storage_owner_path()).await?;
    assert!(
        verified_read_snapshot(&replica, &archive, name, url, true, 0)
            .await
            .is_err()
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stale_read_snapshot_only_walks_the_suffix_to_the_requested_revision() -> Result<()> {
    let make = || database(Arc::new(InMemory::new()));
    let (primary, archive, replica) = (make(), make(), make());
    let url = "https://writer/";
    prepare_fixed_writer(&primary, &archive, None, url).await?;
    let owner = archive.read_owner().await?.unwrap();
    let seed = primary.begin().await?;
    seed.execute("CREATE TABLE ledger AS SELECT 0 AS balance", ())
        .await?;
    seed.execute(
        "CREATE TABLE padding AS SELECT zeroblob(262144) AS body",
        (),
    )
    .await?;
    seed.commit().await?;
    let base = copy_next(&primary, &archive, None, 0).await?.unwrap();
    confirm_receipt(&archive, &base).await?;
    let mut history = History::default();
    history.push(base)?;
    for n in 1..=65 {
        primary.execute("UPDATE ledger SET balance=?1", [n]).await?;
        let record = copy_next(&primary, &archive, history.last(), 0)
            .await?
            .unwrap();
        confirm_receipt(&archive, &record).await?;
        history.push(record)?;
        if n == 63 {
            assert!(super::super::read_snapshot::publish(&archive, owner, None, &history).await?);
        }
    }
    let floor = history.revision();
    // Remove an early, superseded slot which a scan from genesis would need.
    // Reading two later confirmed revisions must never revisit that slot.
    archive
        .store
        .delete(&archive.canonical_record_path(2))
        .await?;
    let (_, tip, anchor) =
        verified_read_snapshot(&replica, &archive, None, url, true, floor).await?;
    assert_eq!(tip.receipt, history.last().unwrap().receipt);
    let anchor = anchor.unwrap();
    assert_eq!(anchor.revision(), floor - 2);
    assert!(
        archive
            .at_confirmed_tip(&tip, History::default())
            .await
            .is_err()
    );
    let snapshot = archive.at_confirmed_tip(&tip, anchor).await?;
    let tx = snapshot.begin().await?;
    let mut rows = tx.query("SELECT balance FROM ledger", ()).await?;
    assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 65);

    // A damaged anchor also falls back. Its exact canonical record is
    // required before the archived projection can supply a prefix.
    archive
        .store
        .delete(&archive.canonical_record_path(floor - 2))
        .await?;
    let (_, _, anchor) =
        verified_read_snapshot(&replica, &archive, None, url, false, floor).await?;
    assert!(anchor.is_none());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn read_snapshot_copied_from_another_archive_cannot_bind_a_replica() -> Result<()> {
    let make = || database(Arc::new(InMemory::new()));
    let (from, to, primary, other, replica) = (make(), make(), make(), make(), make());
    let url = "https://writer/";
    prepare_fixed_writer(&primary, &from, None, url).await?;
    prepare_fixed_writer(&other, &to, None, url).await?;
    let owner = from.read_owner().await?.unwrap();
    primary.execute("CREATE TABLE orders(n)", ()).await?;
    let first = copy_next(&primary, &from, None, 0).await?.unwrap();
    confirm_receipt(&from, &first).await?;
    let mut history = History::default();
    history.push(first)?;
    assert!(super::super::read_snapshot::publish(&from, owner, None, &history).await?);
    let path = archive_path(&from).child("read-snapshot");
    let root = from.store.get(&path).await?.bytes().await?;
    to.store.put(&path, root.into()).await?;
    assert!(
        verified_read_snapshot(&replica, &to, None, url, true, 0)
            .await
            .is_err()
    );
    assert_eq!(fixed_archive_id(&replica, None).await?, None);

    other.execute("CREATE TABLE customers(n)", ()).await?;
    let other_tip = copy_next(&other, &to, None, 0).await?.unwrap();
    confirm_receipt(&to, &other_tip).await?;
    let (id, tip, index) = verified_read_snapshot(&replica, &to, None, url, true, 0).await?;
    assert_ne!(id, owner);
    assert_eq!(tip.receipt, other_tip.receipt);
    assert!(index.is_none());
    assert_eq!(fixed_archive_id(&replica, None).await?, Some(id));
    Ok(())
}

#[cfg(feature = "http")]
#[tokio::test]
async fn standalone_diagnostics_reports_only_confirmed_archive_revisions() -> Result<()> {
    use axum::{body::Body, http::Request};
    use tower_service::Service;

    let writer = database(Arc::new(InMemory::new()));
    let archive = database(Arc::new(InMemory::new()));
    prepare_fixed_writer(&writer, &archive, None, "standalone").await?;
    let pages = crate::ReadReplica::on_demand_handle(&archive, Arc::new(InMemory::new()));
    let (_, reader) = archive.replica_readers(&pages)?;
    let mut config = crate::LimebaseConfig::new().with_client_token("client");
    config.set_database(reader);
    let service = crate::Limebase::open(config).await?;
    let reported_revision = || async {
        let req = Request::get("/cluster/v1/diagnostics")
            .header("Authorization", "Bearer client")
            .body(Body::empty())?;
        let response = service.router().call(req).await?;
        assert_eq!(response.status(), axum::http::StatusCode::OK);
        let bytes = axum::body::to_bytes(response.into_body(), 4096).await?;
        let body: serde_json::Value = serde_json::from_slice(&bytes)?;
        body["applied_revision"]
            .as_u64()
            .context("applied revision")
    };
    let receipt = writer
        .execute("CREATE TABLE orders(id INTEGER)", ())
        .await?;
    let staged = copy_next(&writer, &archive, None, 0).await?.unwrap();
    assert_eq!(reported_revision().await?, 0);
    confirm_receipt(&archive, &staged).await?;
    assert_eq!(reported_revision().await?, receipt.revision);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bucket_readers_keep_the_verified_snapshot_for_offline_reads() -> Result<()> {
    let store = Arc::new(ThrottledStore::new(
        InMemory::new(),
        ThrottleConfig::default(),
    ));
    let writer = database(Arc::new(InMemory::new()));
    let archive = database(store.clone());
    prepare_fixed_writer(&writer, &archive, None, "standalone").await?;
    let pages = crate::ReadReplica::on_demand_handle(&archive, Arc::new(InMemory::new()));
    let (_, reader) = archive.replica_readers(&pages)?;
    let first = writer
        .execute("CREATE TABLE inventory AS SELECT 1 AS n", ())
        .await?;
    let initial = copy_next(&writer, &archive, None, 0).await?.unwrap();
    confirm_receipt(&archive, &initial).await?;
    let second = writer.execute("UPDATE inventory SET n=2", ()).await?;
    let staged = copy_next(&writer, &archive, Some(&initial), 0)
        .await?
        .unwrap();
    async fn count(db: &Database) -> Result<i64> {
        let tx = db.begin().await?;
        let mut rows = tx.query("SELECT n FROM inventory", ()).await?;
        Ok(rows.next().await?.unwrap().get(0)?)
    }
    assert_eq!(count(&reader).await?, 1);
    let old = reader
        .cached_replica_snapshot(first.revision)
        .context("first verified snapshot")?;
    assert!(reader.cached_replica_snapshot(second.revision).is_none());
    confirm_receipt(&archive, &staged).await?;
    assert_eq!(count(&reader).await?, 2);
    store.config_mut(|c| c.wait_get_per_call = std::time::Duration::from_secs(5));
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        assert_eq!(count(&old).await?, 1);
        let current = reader
            .cached_replica_snapshot(second.revision)
            .context("latest verified snapshot")?;
        assert_eq!(count(&current).await?, 2);
        anyhow::Ok(())
    })
    .await??;
    Ok(())
}

#[tokio::test]
async fn native_archive_reads_and_receipts_stop_at_the_confirmed_group() -> Result<()> {
    let writer = database(Arc::new(InMemory::new()));
    let archive = database(Arc::new(InMemory::new()));
    prepare_fixed_writer(&writer, &archive, None, "standalone").await?;
    let first = writer
        .execute("CREATE TABLE inventory AS SELECT 1 AS n", ())
        .await?;
    let first_record = copy_next(&writer, &archive, None, 0).await?.unwrap();
    confirm_receipt(&archive, &first_record).await?;
    let second = writer.execute("UPDATE inventory SET n = 2", ()).await?;
    let second_record = copy_next(&writer, &archive, Some(&first_record), 0)
        .await?
        .unwrap();

    let mut mirror = crate::ReadReplica::open_for(&archive, Arc::new(InMemory::new())).await?;
    assert_eq!(mirror.seed_from(&archive).await?, Some(first));
    assert_eq!(mirror.catch_up_from(&archive).await?, Some(first));
    let tx = archive.begin().await?;
    let read = "SELECT n FROM inventory";
    assert_eq!(
        tx.query(read, ())
            .await?
            .next()
            .await?
            .unwrap()
            .get::<i64>(0)?,
        1
    );
    let engine = crate::sql::Engine::new(archive.clone());
    let mut session = crate::sql::Session::default();
    let stmt = libsql_hrana::proto::Stmt::new(read, true);
    let row = session.execute(&engine, stmt.clone()).await?.rows.remove(0);
    assert!(matches!(
        row.values.as_slice(),
        [libsql_hrana::proto::Value::Integer { value: 1 }]
    ));
    assert_eq!(archive.receipt_at(second.revision).await?, None);
    assert!(archive.change_after(Some(first)).await?.is_none());
    assert!(archive.begin_concurrent().await.is_err());
    assert_eq!(archive.dump_sqlite(&mut std::io::sink()).await?, first);
    confirm_receipt(&archive, &second_record).await?;
    assert_eq!(mirror.catch_up_from(&archive).await?, Some(second));
    assert_eq!(archive.receipt_at(second.revision).await?, Some(second));
    assert_eq!(
        archive.change_after(Some(first)).await?.unwrap().receipt(),
        second
    );
    let row = session.execute(&engine, stmt).await?.rows.remove(0);
    assert!(matches!(
        row.values.as_slice(),
        [libsql_hrana::proto::Value::Integer { value: 2 }]
    ));
    assert_eq!(
        tx.query(read, ())
            .await?
            .next()
            .await?
            .unwrap()
            .get::<i64>(0)?,
        1
    );
    Ok(())
}

#[tokio::test]
async fn incomplete_backup_cannot_be_reopened_as_an_unowned_database() -> Result<()> {
    let writer = database(Arc::new(InMemory::new()));
    let store = Arc::new(InMemory::new());
    let archive = database(store.clone());
    prepare_fixed_writer(&writer, &archive, None, "standalone").await?;
    writer.execute("CREATE TABLE pending(n)", ()).await?;
    copy_next(&writer, &archive, None, 0).await?.unwrap();
    // A partial export may include only commits and their payloads, without
    // either marker. The unconfirmed SQL must stay unavailable on a fresh handle.
    let fragment = database(Arc::new(InMemory::new()));
    copy_next(&archive, &fragment, None, 0).await?.unwrap();
    assert!(fragment.begin().await.is_err());
    assert!(fragment.begin_concurrent().await.is_err());
    assert!(fragment.claim_fixed_archive().await.is_err());
    assert!(fragment.read_owner().await?.is_none());
    store.delete(&archive.storage_owner_path()).await?;
    let reader = database(store);
    assert!(
        matches!(reader.begin().await, Err(crate::Error::Invalid(reason)) if reason.contains("storage owner"))
    );
    assert!(reader.begin_concurrent().await.is_err());
    assert!(reader.read_owner().await?.is_none());
    Ok(())
}

#[tokio::test]
async fn retained_writer_refuses_a_missing_segment_before_a_durable_successor() -> Result<()> {
    let root = tempfile::tempdir()?;
    let archive = database(Arc::new(InMemory::new()));
    let address = "https://writer/";
    let open = || -> Result<_> {
        Ok(Database::new_local(
            Arc::new(crate::open_local_store(root.path())?),
            archive.prefix.clone(),
            archive.key,
        ))
    };
    let disk = open()?;
    prepare_fixed_writer(&disk, &archive, None, address).await?;
    prepare_fixed_writer(&open()?, &archive, None, address).await?;
    // Materialize a valid 513-revision history in three journal segments,
    // including publication groups that end exactly at the rollover boundary.
    let source = database(Arc::new(InMemory::new()));
    source
        .execute("CREATE TABLE ledger(id INTEGER)", ())
        .await?;
    for id in 2..=513 {
        source
            .execute("INSERT INTO ledger VALUES (?1)", [id])
            .await?;
    }
    let third = disk
        .local_object(&disk.canonical_record_path(513))?
        .unwrap()
        .path;
    let mut empty_segment = None;
    let mut previous = None;
    while let Some(last) =
        copy_group(&source, &disk, previous.as_ref(), 0, CopyMode::PackBackup).await?
    {
        if last.receipt.revision == 400 {
            tokio::time::timeout(TICK * 5, async {
                while !third.is_file() {
                    tokio::task::yield_now().await;
                }
            })
            .await?;
            assert!(disk.receipt_at(513).await?.is_none());
            empty_segment = Some(std::fs::read(&third)?);
            prepare_fixed_writer(&open()?, &archive, None, address).await?;
        }
        previous = Some(last);
    }
    assert_eq!(previous.unwrap().receipt.revision, 513);
    prepare_fixed_writer(&open()?, &archive, None, address).await?;
    let middle = disk
        .local_object(&disk.canonical_record_path(257))?
        .unwrap()
        .path;
    drop(disk);
    std::fs::remove_file(middle)?;
    let returned = open()?;
    assert!(returned.receipt_at(513).await?.is_some());
    let error = prepare_fixed_writer(&returned, &archive, None, address)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("gap"), "{error}");
    // A distant but empty preallocated file supplies no durable successor.
    std::fs::write(
        &third,
        empty_segment.context("expected preallocated third segment")?,
    )?;
    prepare_fixed_writer(&open()?, &archive, None, address).await?;
    Ok(())
}

#[tokio::test]
async fn established_fixed_writer_restarts_offline_and_storage_modes_are_exclusive() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let local = || -> Result<_> {
        Ok(Database::new_local(
            Arc::new(crate::open_local_store(directory.path())?),
            "shop".into(),
            [19; 32],
        ))
    };
    let store = Arc::new(ThrottledStore::new(
        InMemory::new(),
        ThrottleConfig::default(),
    ));
    let archive = database(store.clone());
    prepare_fixed_writer(&local()?, &archive, Some("shop"), "https://writer/").await?;
    assert!(archive.claim_direct_storage().await.is_err());
    let wrong = database(Arc::new(InMemory::new()));
    wrong.claim_direct_storage().await?;
    assert!(wrong.claim_fixed_archive().await.is_err());
    let receipt = local()?
        .execute("CREATE TABLE ledger AS SELECT 42 AS amount", ())
        .await?;

    store.config_mut(|c| c.wait_get_per_call = std::time::Duration::from_secs(60));
    let reopened = local()?;
    tokio::time::timeout(
        std::time::Duration::from_secs(1),
        prepare_fixed_writer(&reopened, &archive, Some("shop"), "https://writer/"),
    )
    .await??;
    assert!(
        prepare_fixed_writer(&reopened, &archive, Some("wrong"), "https://writer/")
            .await
            .is_err()
    );
    assert_eq!(reopened.receipt_at(receipt.revision).await?, Some(receipt));
    let empty = database(Arc::new(InMemory::new()));
    assert!(
        tokio::time::timeout(
            std::time::Duration::from_millis(30),
            prepare_fixed_writer(&empty, &archive, Some("shop"), "https://writer/")
        )
        .await
        .is_err()
    );
    assert!(fixed_archive_id(&empty, Some("shop")).await?.is_none());
    Ok(())
}

#[tokio::test]
async fn only_one_of_two_advertised_writers_can_activate_on_an_empty_archive() -> Result<()> {
    let archive = database(Arc::new(InMemory::new()));
    let a = database(Arc::new(InMemory::new()));
    let b = database(Arc::new(InMemory::new()));
    let (left, right) = tokio::join!(
        prepare_fixed_writer(&a, &archive, None, "https://primary/"),
        prepare_fixed_writer(&b, &archive, None, "https://other/"),
    );
    assert_ne!(left.is_ok(), right.is_ok());
    let (loser, wrong) = if left.is_ok() {
        (b, "https://other/")
    } else {
        (a, "https://primary/")
    };
    assert!(
        prepare_fixed_writer(&loser, &archive, None, wrong)
            .await
            .is_err()
    );
    Ok(())
}

#[tokio::test]
async fn only_the_retained_standalone_writer_registers_its_first_advertised_url() -> Result<()> {
    let archive = database(Arc::new(InMemory::new()));
    let disk = || database(Arc::new(InMemory::new()));
    let retained = disk();
    let url = "https://writer/";
    prepare_fixed_writer(&retained, &archive, None, "standalone").await?;
    assert!(
        prepare_fixed_writer(&disk(), &archive, None, url)
            .await
            .is_err()
    );
    prepare_fixed_writer(&retained, &archive, None, url).await?;
    prepare_fixed_writer(&retained, &archive, None, url).await?;
    assert!(
        prepare_fixed_writer(&disk(), &archive, None, url)
            .await
            .is_err()
    );
    assert!(
        prepare_fixed_writer(&retained, &archive, None, "standalone")
            .await
            .is_err()
    );
    assert!(
        prepare_fixed_writer(&retained, &archive, None, "https://other/")
            .await
            .is_err()
    );
    prepare_fixed_writer(&retained, &archive, None, url).await?;
    Ok(())
}

#[tokio::test]
async fn recovered_standalone_can_resume_after_a_rejected_address_change() -> Result<()> {
    let make = || database(Arc::new(InMemory::new()));
    let (writer, archive, restored) = (make(), make(), make());
    let original = "https://original/";
    prepare_fixed_writer(&writer, &archive, None, original).await?;
    let receipt = writer
        .execute("CREATE TABLE ledger AS SELECT 42 AS balance", ())
        .await?;
    let change = copy_next(&writer, &archive, None, 0).await?.unwrap();
    confirm_receipt(&archive, &change).await?;
    restore_fenced_writer(&restored, &archive, None, "standalone", None).await?;
    prepare_fixed_writer(&restored, &archive, None, "standalone").await?;

    assert!(
        prepare_fixed_writer(&restored, &archive, None, "https://other/")
            .await
            .is_err()
    );
    prepare_fixed_writer(&restored, &archive, None, "standalone").await?;
    assert_eq!(restored.committed_head().await?, Some(receipt));
    prepare_fixed_writer(&restored, &archive, None, original).await?;
    prepare_fixed_writer(&restored, &archive, None, original).await?;
    assert!(
        prepare_fixed_writer(&restored, &archive, None, "standalone")
            .await
            .is_err()
    );
    Ok(())
}

#[tokio::test]
async fn fixed_restore_reconciles_differently_grouped_copies_and_rejects_forks() -> Result<()> {
    let source = database(Arc::new(InMemory::new()));
    let archive = database(Arc::new(InMemory::new()));
    prepare_fixed_writer(&source, &archive, None, "standalone").await?;
    source
        .execute("CREATE TABLE ledger(id INTEGER)", ())
        .await?;
    for id in 1..=3 {
        source
            .execute("INSERT INTO ledger VALUES (?)", [id])
            .await?;
    }
    // The archive has a group through revision 3. The replica has one
    // record per group and can stop inside that group or beyond its end.
    let mut slots = Vec::new();
    let mut tip = None;
    for revision in 1..=3 {
        let next = copy_next(&source, &archive, tip.as_ref(), 0)
            .await?
            .unwrap();
        slots.push(next.encode()?.into());
        tip = Some(next);
        archive
            .store
            .delete(&archive.canonical_record_path(revision))
            .await?;
    }
    immutable(
        &archive,
        &archive.canonical_record_path(1),
        commit_group::encode(&archive, 1, &slots)?,
    )
    .await?;
    let archive = database(archive.store.clone());
    // An interrupted upload left this complete group without a confirmation.
    let pending = confirm_pending_group(&source, &archive, None)
        .await?
        .unwrap();
    assert!(Some(&pending) == tip.as_ref());

    for replica_tip in [1, 4] {
        let directory = tempfile::tempdir()?;
        let candidate = Database::new_local(
            Arc::new(crate::open_local_store(directory.path())?),
            source.prefix.clone(),
            source.key,
        );
        candidate.claim_direct_storage().await?;
        let mut previous = None;
        for _ in 1..=replica_tip {
            previous = copy_next(&source, &candidate, previous.as_ref(), 0).await?;
        }
        restore_fenced_writer(&candidate, &archive, None, "standalone", None).await?;
        let expected = replica_tip.max(3);
        for revision in 1..=expected {
            assert!(source.record(revision).await? == candidate.record(revision).await?);
        }
        assert!(candidate.record(expected + 1).await?.is_none());
        let tx = candidate.begin().await?;
        let mut rows = tx.query("SELECT count(*) FROM ledger", ()).await?;
        assert_eq!(
            rows.next().await?.unwrap().get::<i64>(0)?,
            expected as i64 - 1
        );
    }
    let fork = database(Arc::new(InMemory::new()));
    fork.execute("CREATE TABLE forked(id INTEGER)", ()).await?;
    assert!(
        restore_fenced_writer(&fork, &archive, None, "standalone", None)
            .await
            .is_err()
    );
    assert!(fixed_archive_id(&fork, None).await?.is_none());
    Ok(())
}

#[tokio::test]
async fn activating_a_prepared_disk_recovers_commits_archived_after_its_last_attempt() -> Result<()>
{
    let db = || database(Arc::new(InMemory::new()));
    let (writer, candidate, archive) = (db(), db(), db());
    let url = "https://writer/";
    prepare_fixed_writer(&writer, &archive, None, url).await?;
    let first = writer
        .execute("CREATE TABLE ledger(id INTEGER)", ())
        .await?;
    let base = copy_next(&writer, &archive, None, 0).await?.unwrap();
    assert_eq!(base.receipt, first);
    confirm_receipt(&archive, &base).await?;

    // Recreate a crash between reconciliation and persisting the writer address.
    candidate.claim_direct_storage().await?;
    let id = fixed_archive_id(&writer, None).await?.unwrap();
    reconcile(&candidate, &archive, None, id).await?;
    assert!(
        prepare_fixed_writer(&candidate, &archive, None, "https://other/")
            .await
            .is_err()
    );
    let last = writer.execute("INSERT INTO ledger VALUES (42)", ()).await?;
    let next = copy_next(&writer, &archive, Some(&base), 0).await?.unwrap();
    assert_eq!(next.receipt, last);
    confirm_receipt(&archive, &next).await?;
    assert!(candidate.receipt_at(last.revision).await?.is_none());

    prepare_fixed_writer(&candidate, &archive, None, url).await?;
    assert_eq!(candidate.receipt_at(last.revision).await?, Some(last));
    let after = candidate
        .execute("INSERT INTO ledger VALUES (43)", ())
        .await?;
    assert_eq!(after.revision, last.revision + 1);
    Ok(())
}

#[tokio::test]
async fn fixed_backup_packs_existing_slots_and_resumes_after_a_lost_confirmation() -> Result<()> {
    let primary = database(Arc::new(InMemory::new()));
    let archive = database(Arc::new(InMemory::new()));
    prepare_fixed_writer(&primary, &archive, None, "standalone").await?;
    primary
        .execute("CREATE TABLE ledger(n INTEGER)", ())
        .await?;
    for n in 1..=19 {
        primary
            .execute("INSERT INTO ledger VALUES (?1)", [n])
            .await?;
    }
    let first = copy_group(&primary, &archive, None, 0, CopyMode::PackBackup)
        .await?
        .context("expected first group")?;
    assert_eq!(first.receipt.revision, commit_group::WINDOW);
    let last = confirm_pending_group(&primary, &archive, None)
        .await?
        .unwrap();
    assert_eq!(first.receipt, last.receipt);
    let second = copy_group(&primary, &archive, Some(&last), 0, CopyMode::PackBackup)
        .await?
        .context("expected final group")?;
    confirm_receipt(&archive, &second).await?;
    let restored = database(Arc::new(InMemory::new()));
    restored.claim_direct_storage().await?;
    assert_eq!(
        restore_archive(&restored, &archive).await?.unwrap().receipt,
        second.receipt
    );
    let tx = restored.begin().await?;
    let mut rows = tx.query("SELECT sum(n) FROM ledger", ()).await?;
    assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 190);
    Ok(())
}

#[tokio::test]
async fn a_replica_only_accepts_its_original_archive_even_with_identical_keys_and_prefixes()
-> Result<()> {
    let new_db = || database(Arc::new(InMemory::new()));
    let a = new_db();
    let b = new_db();
    let primary_a = new_db();
    let primary_b = new_db();
    let replica = new_db();
    let name = Some("shop");
    let address = "https://primary/";
    prepare_fixed_writer(&primary_a, &a, name, address).await?;
    prepare_fixed_writer(&primary_b, &b, name, address).await?;
    let a_id = a.read_owner().await?.unwrap();
    let b_id = b.read_owner().await?.unwrap();
    assert_ne!(a_id, b_id);
    let proof_a = writer_proof(&primary_a, name).await?;
    let proof_b = writer_proof(&primary_b, name).await?;
    let raced = database(Arc::new(ThrottledStore::new(
        InMemory::new(),
        ThrottleConfig {
            wait_put_per_call: std::time::Duration::from_millis(20),
            ..Default::default()
        },
    )));
    let (a_claim, b_claim) = tokio::join!(
        bind_stream(&raced, name, None, &proof_a),
        bind_stream(&raced, name, None, &proof_b)
    );
    assert_ne!(a_claim.is_ok(), b_claim.is_ok());
    assert!(
        a_claim
            .err()
            .or_else(|| b_claim.err())
            .unwrap()
            .is::<WriterArchiveChanged>()
    );
    assert!(
        bind_stream(&replica, Some("different"), None, &proof_a)
            .await
            .is_err()
    );
    let altered = format!("{}{}", &proof_b[..32], &proof_a[32..]);
    assert!(bind_stream(&replica, name, None, &altered).await.is_err());
    assert_eq!(fixed_archive_id(&replica, name).await?, None);

    // The first stream may arrive while R2 is offline. Persist that identity
    // before applying anything, even if the backup still has zero commits.
    bind_stream(&replica, name, None, &proof_a).await?;
    assert_eq!(bind_backup(&replica, &a, name, address).await?, None);
    assert!(bind_stream(&replica, name, None, &proof_b).await.is_err());
    assert!(bind_backup(&replica, &b, name, address).await.is_err());
    assert_eq!(fixed_archive_id(&replica, name).await?, Some(a_id));

    let seeded_by_backup = new_db();
    let result = primary_b.execute("CREATE TABLE log(id)", ()).await?;
    let group = copy_next(&primary_b, &b, None, 0).await?.unwrap();
    assert_eq!(
        bind_backup(&seeded_by_backup, &b, name, address).await?,
        None
    );
    assert_eq!(fixed_archive_id(&seeded_by_backup, name).await?, None);
    confirm_receipt(&b, &group).await?;
    assert!(
        bind_backup(&seeded_by_backup, &b, name, "https://wrong/")
            .await
            .is_err()
    );
    assert_eq!(fixed_archive_id(&seeded_by_backup, name).await?, None);
    assert_eq!(
        bind_backup(&seeded_by_backup, &b, name, address).await?,
        Some((b_id, result))
    );
    assert!(
        bind_stream(&seeded_by_backup, name, None, &proof_a)
            .await
            .is_err()
    );
    bind_stream(&seeded_by_backup, name, None, &proof_b).await?;
    Ok(())
}

#[tokio::test]
async fn explicit_restore_verifies_an_existing_archive_and_binds_only_the_destination() -> Result<()>
{
    let make = || database(Arc::new(InMemory::new()));
    let (archive, source, restored) = (make(), make(), make());
    let a = "http://a/";
    let b = "http://b/";
    assert!(
        restore_fenced_writer(&restored, &archive, Some("shop"), b, None)
            .await
            .is_err()
    );
    assert!(archive.read_owner().await?.is_none());
    prepare_fixed_writer(&source, &archive, Some("shop"), a).await?;
    let end = source
        .execute("CREATE TABLE ledger AS SELECT 17 AS balance", ())
        .await?;
    let item = copy_next(&source, &archive, None, 0).await?.unwrap();
    confirm_receipt(&archive, &item).await?;
    assert!(
        restore_fenced_writer(&restored, &archive, Some("other"), b, None)
            .await
            .is_err()
    );
    restore_fenced_writer(&restored, &archive, Some("shop"), b, None).await?;
    // A fenced restore never writes an alternate ownership record to the archive.
    assert!(
        prepare_fixed_writer(&make(), &archive, Some("shop"), b)
            .await
            .is_err()
    );
    assert!(
        prepare_fixed_writer(&restored, &archive, Some("shop"), a)
            .await
            .is_err()
    );
    prepare_fixed_writer(&restored, &archive, Some("shop"), b).await?;
    assert_eq!(restored.committed_head().await?, Some(end));
    let tx = restored.begin().await?;
    let mut rows = tx.query("SELECT balance FROM ledger", ()).await?;
    assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 17);
    Ok(())
}

#[tokio::test]
async fn bootstrap_is_exclusive_to_the_original_disk_even_with_an_identical_url() -> Result<()> {
    let make = || database(Arc::new(InMemory::new()));
    for address in ["standalone", "http://writer/"] {
        let (archive, retained, other) = (make(), make(), make());
        // Crash after R2 has accepted the proposed owner but before the writer
        // has installed its local activation. Its bootstrap intent survives.
        let id = initialize_archive(&retained, &archive, None).await?;
        assert!(fixed_archive_id(&retained, None).await?.is_none());
        assert!(
            prepare_fixed_writer(&other, &archive, None, address)
                .await
                .is_err()
        );
        prepare_fixed_writer(&retained, &archive, None, address).await?;
        assert_eq!(fixed_archive_id(&retained, None).await?, Some(id));
        assert!(
            prepare_fixed_writer(&make(), &archive, None, address)
                .await
                .is_err()
        );
        restore_fenced_writer(&other, &archive, None, address, None).await?;
        prepare_fixed_writer(&other, &archive, None, address).await?;
    }
    Ok(())
}

#[tokio::test]
async fn fenced_replacement_at_a_new_address_keeps_the_verified_replica_suffix() -> Result<()> {
    use crate::cluster::{Cluster, fixed};
    let root = tempfile::tempdir()?;
    let source = root.path().join("replica");
    let target = root.path().join("writer");
    let make = || database(Arc::new(InMemory::new()));
    let (archive, writer) = (make(), make());
    let a = "http://a/";
    let b = "http://b/";
    prepare_fixed_writer(&writer, &archive, None, a).await?;
    writer
        .execute("CREATE TABLE orders (amount INTEGER)", ())
        .await?;
    let base = copy_next(&writer, &archive, None, 0).await?.unwrap();
    confirm_receipt(&archive, &base).await?;
    let receipt = writer.execute("INSERT INTO orders VALUES (72)", ()).await?;
    {
        let (_lock, replica) = fixed::open_disk(&source, &archive, None, false)?;
        replica.claim_direct_storage().await?;
        bind_stream(&replica, None, None, &writer_proof(&writer, None).await?).await?;
        let first = copy_next(&writer, &replica, None, 0).await?.unwrap();
        copy_next(&writer, &replica, Some(&first), 0)
            .await?
            .unwrap();
    }
    assert_eq!(
        Cluster::recover_from_replica(
            &archive,
            None,
            &source,
            &target,
            Some(reqwest::Url::parse(b)?)
        )
        .await?,
        Some(receipt)
    );
    let (_lock, restored) = fixed::open_disk(&target, &archive, None, true)?;
    prepare_fixed_writer(&restored, &archive, None, b).await?;
    assert!(
        prepare_fixed_writer(&restored, &archive, None, a)
            .await
            .is_err()
    );
    let tx = restored.begin().await?;
    let mut rows = tx.query("SELECT amount FROM orders", ()).await?;
    assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 72);
    assert_eq!(
        archive_tip(&archive).await?.0.unwrap().receipt,
        base.receipt
    );
    Ok(())
}

#[tokio::test]
async fn an_archive_only_follower_with_a_proven_fork_quarantines_its_disk() -> Result<()> {
    use crate::cluster::{Cluster, ClusterConfig, fixed};
    use std::time::Duration;
    let root = tempfile::tempdir()?;
    let backup = database(Arc::new(InMemory::new()));
    let writer = database(Arc::new(InMemory::new()));
    // Port zero keeps the writer unreachable throughout the test.
    let origin = reqwest::Url::parse("http://127.0.0.1:0/")?;
    prepare_fixed_writer(&writer, &backup, None, origin.as_str()).await?;
    writer
        .execute("CREATE TABLE ledger(amount INTEGER)", ())
        .await?;
    let base = copy_next(&writer, &backup, None, 0).await?.unwrap();
    confirm_receipt(&backup, &base).await?;
    let local_tip = {
        let (_lock, disk) = fixed::open_disk(root.path(), &backup, None, false)?;
        disk.claim_direct_storage().await?;
        bind_stream(&disk, None, None, &writer_proof(&writer, None).await?).await?;
        copy_next(&writer, &disk, None, 0).await?;
        disk.execute("INSERT INTO ledger VALUES (10)", ()).await?
    };
    let config = ClusterConfig::new(
        reqwest::Url::parse("http://replica.test/")?,
        root.path(),
        "peers",
    )
    .follow(origin);
    let replica = Cluster::open_configured(backup.clone(), config)?;
    let mut positions = replica.0.state.position.subscribe();
    tokio::time::timeout(
        Duration::from_secs(5),
        positions.wait_for(|p| *p == Some(local_tip)),
    )
    .await??;
    assert!(replica.begin_replica_read(local_tip.revision).await.is_ok());

    let replacement = writer.execute("INSERT INTO ledger VALUES (20)", ()).await?;
    assert_eq!(replacement.revision, local_tip.revision);
    assert_ne!(replacement.id, local_tip.id);
    let end = copy_next(&writer, &backup, Some(&base), 0).await?.unwrap();
    confirm_receipt(&backup, &end).await?;
    tokio::time::timeout(Duration::from_secs(5), positions.wait_for(Option::is_none)).await??;
    assert!(replica.begin_replica_read(0).await.is_err());
    let disk = &replica.0.state.local;
    let marker = disk.prefix.child("fixed-replica-conflict");
    tokio::time::timeout(Duration::from_secs(5), async {
        while disk.store.head(&marker).await.is_err() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    Ok(())
}
