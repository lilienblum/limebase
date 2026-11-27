use super::*;
use object_store::{local::LocalFileSystem, memory::InMemory};

fn election(db: &Database, node: &str) -> Result<ClusterElection> {
    ClusterElection::new(
        db,
        Path::from("deployment"),
        node.into(),
        Duration::from_secs(30),
    )
}

async fn initialize_directory(grant: &ClusterLeadership) -> Result<Receipt> {
    let members = [(
        Uuid::new_v4(),
        ClusterMember {
            address: Some("https://one.example/".into()),
            voter: true,
        },
    )];
    Ok(grant.update_directory(None, members.into()).await?.version)
}

async fn contend(db: Database) -> Result<()> {
    let mut a = election(&db, "a")?;
    let mut b = election(&db, "b")?;
    let (first, second) = tokio::join!(a.tick(true), b.tick(true));
    let (first, second) = (first?, second?);
    assert_ne!(first.leadership.is_some(), second.leadership.is_some());
    let (mut owner, mut follower, first) = if let Some(grant) = first.leadership {
        (a, b, grant)
    } else {
        (b, a, second.leadership.unwrap())
    };
    let uninitialized = follower
        .replace_unreachable(first.epoch(), first.epoch(), async {
            panic!("takeover requires an initialized directory")
        })
        .await?;
    assert!(uninitialized.leadership.is_none());
    assert!(uninitialized.directory.is_none());
    let directory = initialize_directory(&first).await?;
    assert_eq!(
        owner.tick(false).await?.directory.unwrap().version,
        directory
    );
    let mut restarted = election(&db, &owner.node)?;
    assert!(
        restarted
            .tick_if_preferred(async { panic!("a live incumbent must skip peer ranking") })
            .await?
            .leadership
            .is_none()
    );
    // A renewal during the candidate's final vote check invalidates its CAS.
    let renewed = follower
        .replace_unreachable(first.epoch(), directory, async {
            assert!(owner.tick(false).await.unwrap().leadership.is_some());
            true
        })
        .await?;
    assert_eq!(renewed.epoch, Some(first.epoch()));
    assert!(renewed.leadership.is_none());
    assert!(
        follower
            .replace_unreachable(first.epoch(), directory, async { false })
            .await?
            .leadership
            .is_none()
    );
    follower.last_change = Instant::now() - follower.timeout;
    let raced = follower
        .tick_if_preferred(async {
            owner.tick(false).await.unwrap();
            true
        })
        .await?;
    assert_eq!(raced.epoch, Some(first.epoch()));
    assert!(raced.leadership.is_none());
    follower.last_change = Instant::now() - follower.timeout;
    let successor = follower.tick(true).await?.leadership.unwrap();
    assert_eq!(successor.epoch().revision, first.epoch().revision + 1);
    assert_ne!(successor.epoch().id, first.epoch().id);
    // A paused owner's conditional renewal cannot overwrite the successor.
    let late = owner.tick(false).await?;
    assert_eq!(late.epoch, Some(successor.epoch()));
    assert!(late.leadership.is_none());
    let stale_vote = owner
        .replace_unreachable(first.epoch(), directory, async { panic!("stale vote") })
        .await?;
    assert_eq!(stale_vote.epoch, Some(successor.epoch()));
    assert!(stale_vote.leadership.is_none());
    assert!(matches!(first.verify().await, Err(Error::Fenced { .. })));
    Ok(())
}

#[tokio::test]
async fn late_renewals_and_stale_majorities_cannot_displace_the_owner() -> Result<()> {
    contend(Database::new(
        Arc::new(InMemory::new()),
        Path::from("notes"),
        [42; 32],
    ))
    .await
}

#[tokio::test]
async fn filesystem_compare_and_swap_works_across_independent_elections() -> Result<()> {
    let dir = tempfile::tempdir()?;
    // Crash just before rename leaves a partial staging file and the stable
    // lock inode. A newly opened election must recover from both.
    let coord = dir.path().join("deployment/cluster/v1");
    std::fs::create_dir_all(&coord)?;
    std::fs::write(coord.join("lease.next"), b"partial write")?;
    std::fs::write(coord.join("lease.lock"), b"")?;
    contend(Database::new_local(
        Arc::new(LocalFileSystem::new_with_prefix(dir.path())?),
        Path::from("notes"),
        [42; 32],
    ))
    .await
}

#[tokio::test]
async fn a_contested_local_lock_does_not_queue_a_live_takeover() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = Database::new_local(
        Arc::new(LocalFileSystem::new_with_prefix(dir.path())?),
        Path::from("notes"),
        [42; 32],
    );
    let mut owner = election(&db, "owner")?;
    let grant = owner.tick(true).await?.leadership.unwrap();
    let epoch = grant.epoch();
    let directory = initialize_directory(&grant).await?;
    let mut candidate = election(&db, "candidate")?;
    let lock = std::fs::File::create(dir.path().join("deployment/cluster/v1/lease.lock"))?;
    lock.lock()?;
    let contested = tokio::time::timeout(
        Duration::from_secs(2),
        candidate.replace_unreachable(epoch, directory, async { true }),
    )
    .await
    .expect("contested file lock must return without blocking")?;
    assert!(contested.leadership.is_none());
    assert_eq!(contested.epoch, Some(epoch));
    drop(lock);
    assert!(
        candidate
            .replace_unreachable(epoch, directory, async { true })
            .await?
            .leadership
            .is_some()
    );
    Ok(())
}

#[tokio::test]
async fn visible_local_lease_needs_a_durable_directory_before_grant() -> Result<()> {
    use std::sync::atomic::{AtomicBool, Ordering};

    let dir = tempfile::tempdir()?;
    let store = Arc::new(LocalFileSystem::new_with_prefix(dir.path())?);
    let db = Database::new_local(store.clone(), Path::from("notes"), [42; 32]);
    let parent = store.path_to_filesystem(&Path::from("deployment/cluster/v1"))?;
    let fail = Arc::new(AtomicBool::new(true));
    *db.publications.local_sync_probe.lock().unwrap() = Some(Arc::new({
        let fail = fail.clone();
        move |path, _| {
            if path == parent && fail.load(Ordering::Relaxed) {
                return Err(std::io::Error::other(
                    "injected lease directory flush failure",
                ));
            }
            Ok(())
        }
    }));
    let mut owner = election(&db, "owner")?;
    assert!(owner.tick(true).await.is_err());
    assert!(owner.store.read().await?.is_some());
    fail.store(false, Ordering::Relaxed);
    assert!(owner.tick(true).await?.leadership.is_some());
    Ok(())
}

#[tokio::test]
async fn adoption_is_idempotent_and_one_damaged_database_does_not_hold_up_others() -> Result<()> {
    let store = Arc::new(InMemory::new());
    let a = Database::new(store.clone(), Path::from("deployment/a"), [42; 32]);
    let damaged = Database::new(store.clone(), Path::from("deployment/b"), [43; 32]);
    let mut owner = election(&a, "first")?;
    let initial = owner.tick(true).await?.leadership.unwrap();
    let directory = initialize_directory(&initial).await?;
    a.execute("CREATE TABLE t AS SELECT 42 AS value", ())
        .await?;
    let (writer, first_db_epoch) = initial.adopt(&a).await?;
    writer.execute("UPDATE t SET value = 12", ()).await?;
    assert_eq!(initial.adopt(&a).await?.1, first_db_epoch);
    assert!(a.receipt_at(4).await?.is_none());
    let pending = writer.begin().await?;
    pending.execute("UPDATE t SET value = 0", ()).await?;

    let broken_commit = damaged.execute("CREATE TABLE b (x)", ()).await?;
    let record = damaged.record(broken_commit.revision).await?.unwrap();
    store
        .put(&record.path(&damaged.prefix), b"corrupt".as_slice().into())
        .await?;

    let mut candidate = election(&a, "next")?;
    let next = candidate
        .replace_unreachable(initial.epoch(), directory, async { true })
        .await?
        .leadership
        .unwrap();
    // The old DB epoch is still current. A cached writer and a transaction
    // prepared before takeover must already reject the revoked cluster grant.
    assert_eq!(a.cluster_epoch().await?, Some(first_db_epoch));
    assert!(matches!(
        writer.execute("UPDATE t SET value = 0", ()).await,
        Err(Error::Fenced { .. })
    ));
    assert!(matches!(pending.commit().await, Err(Error::Fenced { .. })));
    let (a_result, b_result) = tokio::join!(next.adopt(&a), next.adopt(&damaged));
    assert!(matches!(b_result, Err(Error::Invalid(_))));
    let (writer, db_epoch) = a_result?;
    assert_eq!(db_epoch.revision, 4);
    assert!(matches!(initial.adopt(&a).await, Err(Error::Fenced { .. })));
    let tx = writer.begin().await?;
    assert_eq!(
        tx.query("SELECT value FROM t", ())
            .await?
            .next()
            .await?
            .unwrap()
            .get::<i64>(0)?,
        12
    );
    Ok(())
}
