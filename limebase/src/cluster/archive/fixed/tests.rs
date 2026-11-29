use super::*;
use object_store::{
    ObjectStore,
    memory::InMemory,
    throttle::{ThrottleConfig, ThrottledStore},
};

fn database(store: Arc<dyn ObjectStore>) -> Database {
    Database::new(store, "shop".into(), [19; 32]).with_paged_checkpoints()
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
        prepare_fixed(&reopened, &archive, Some("wrong"))
            .await
            .is_err()
    );
    assert_eq!(reopened.receipt_at(receipt.revision).await?, Some(receipt));
    let empty = database(Arc::new(InMemory::new()));
    assert!(
        tokio::time::timeout(
            std::time::Duration::from_millis(30),
            prepare_fixed(&empty, &archive, Some("shop"))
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
async fn fixed_restore_reconciles_differently_grouped_copies_and_rejects_forks() -> Result<()> {
    let source = database(Arc::new(InMemory::new()));
    let archive = database(Arc::new(InMemory::new()));
    prepare_fixed(&source, &archive, None).await?;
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
    let pending = pending_archive_group(&source, &archive, None)
        .await?
        .unwrap();
    assert!(Some(&pending) == tip.as_ref());
    confirm_receipt(&archive, &pending).await?;

    for replica_tip in [1, 4] {
        let directory = tempfile::tempdir()?;
        let candidate = Database::new_local(
            Arc::new(crate::open_local_store(directory.path())?),
            source.prefix.clone(),
            source.key,
        );
        let mut previous = None;
        for _ in 1..=replica_tip {
            previous = copy_next(&source, &candidate, previous.as_ref(), 0).await?;
        }
        prepare_fixed(&candidate, &archive, None).await?;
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
    assert!(prepare_fixed(&fork, &archive, None).await.is_err());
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

    prepare_fixed(&candidate, &archive, None).await?;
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
    let last = pending_archive_group(&primary, &archive, None)
        .await?
        .unwrap();
    assert_eq!(first.receipt, last.receipt);
    confirm_receipt(&archive, &last).await?;
    let second = copy_group(&primary, &archive, Some(&last), 0, CopyMode::PackBackup)
        .await?
        .context("expected final group")?;
    confirm_receipt(&archive, &second).await?;
    let restored = database(Arc::new(InMemory::new()));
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
        bind_stream(&raced, name, &proof_a),
        bind_stream(&raced, name, &proof_b)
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
        bind_stream(&replica, Some("different"), &proof_a)
            .await
            .is_err()
    );
    let altered = format!("{}{}", &proof_b[..32], &proof_a[32..]);
    assert!(bind_stream(&replica, name, &altered).await.is_err());
    assert_eq!(fixed_archive_id(&replica, name).await?, None);

    // The first stream may arrive while R2 is offline. Persist that identity
    // before applying anything, even if the backup still has zero commits.
    bind_stream(&replica, name, &proof_a).await?;
    assert_eq!(bind_backup(&replica, &a, name, address).await?, None);
    assert!(bind_stream(&replica, name, &proof_b).await.is_err());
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
        bind_stream(&seeded_by_backup, name, &proof_a)
            .await
            .is_err()
    );
    bind_stream(&seeded_by_backup, name, &proof_b).await?;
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
        restore_fenced_writer(&restored, &archive, Some("shop"), Some(b), None)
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
        restore_fenced_writer(&restored, &archive, Some("other"), Some(b), None)
            .await
            .is_err()
    );
    restore_fenced_writer(&restored, &archive, Some("shop"), Some(b), None).await?;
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
        restore_fenced_writer(&other, &archive, None, Some(address), None).await?;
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
        bind_stream(&replica, None, &writer_proof(&writer, None).await?).await?;
        let first = copy_next(&writer, &replica, None, 0).await?.unwrap();
        copy_next(&writer, &replica, Some(&first), 0)
            .await?
            .unwrap();
    }
    assert_eq!(
        Cluster::recover_from_replica_at(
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
