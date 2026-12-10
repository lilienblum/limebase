use super::*;
#[cfg(feature = "http")]
use object_store::ObjectStoreExt;

fn archive(prefix: &str) -> Database {
    Database::new(
        Arc::new(object_store::memory::InMemory::new()),
        prefix.into(),
        [21; 32],
    )
}

#[test]
fn a_disk_is_bound_to_its_role_and_database_for_the_lifetime_of_all_handles() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let remote = archive("db");
    let (lock, db, fresh) = open_disk_with_freshness(dir.path(), &remote, None, true)?;
    assert!(fresh);
    let other = db.clone();
    drop((db, lock));
    assert!(open_disk(dir.path(), &remote, None, true).is_err());
    drop(other);
    assert!(open_disk(dir.path(), &remote, None, false).is_err());
    assert!(open_disk(dir.path(), &archive("other"), None, true).is_err());
    assert!(open_disk(dir.path(), &remote, Some(&"named".parse()?), true).is_err());
    let (_lock, _db, fresh) = open_disk_with_freshness(dir.path(), &remote, None, true)?;
    assert!(!fresh);
    Ok(())
}

#[cfg(feature = "http")]
#[tokio::test]
async fn only_authenticated_replica_sessions_resolve_to_peers() -> Result<()> {
    let root = tempfile::tempdir()?;
    let writer = Url::parse("http://writer.test/")?;
    let archive = archive("db");
    let attach = |node: &str, dir: &str, key: u8| -> Result<Cluster> {
        let config = ClusterConfig::new(Url::parse(node)?, root.path().join(dir), "peers")
            .follow(writer.clone());
        let mut db = archive.clone();
        db.key = [key; 32];
        Cluster::open_configured(db, config)
    };
    fn owner(cluster: &Cluster) -> &str {
        cluster
            .replica_baton_prefix()
            .unwrap()
            .strip_suffix(".replica.")
            .unwrap()
    }
    let deployment = Uuid::new_v4();
    let replica = attach("http://replica.test/", "one", 21)?;
    let peer = attach("http://peer.test/", "two", 21)?;
    let other = attach("http://other.test/", "three", 22)?;
    let independent = attach("http://independent.test/", "independent", 21)?;
    assert!(replica.replica_baton_prefix().is_none());
    for cluster in [&replica, &peer, &other] {
        cluster.0.state.bind_session_domain(deployment)?;
    }
    independent.0.state.bind_session_domain(Uuid::new_v4())?;
    let replica_owner = owner(&replica);
    assert!(independent.replica_session_url(replica_owner).is_none());
    assert_eq!(
        peer.replica_session_url(replica_owner),
        Some(replica.node_url().clone())
    );
    let (_, sig) = replica_owner.split_once('-').unwrap();
    let tampered = format!("{}-{sig}", hex::encode("http://third.test/"));
    assert_eq!(peer.replica_session_url(&tampered), None);
    assert_eq!(other.replica_session_url(replica_owner), None);
    assert!(matches!(replica.route()?, Route::Remote(url) if url == writer));

    let named = Cluster::open_named(
        ["orders", "inventory"].into_iter().map(|name| {
            (
                name.parse().unwrap(),
                archive.clone(),
                DatabaseRole::Replica(writer.clone()),
                Vec::new(),
            )
        }),
        ClusterConfig::new(
            Url::parse("http://replica.test/")?,
            root.path().join("mounts"),
            "peers",
        ),
    )?;
    for (_, cluster) in &named {
        cluster.0.state.bind_session_domain(deployment)?;
    }
    let named_owner = owner(&named[0].1);
    assert!(replica_url(&named[0].1.0.state, named_owner).is_some());
    assert!(replica_url(&named[1].1.0.state, named_owner).is_none());
    let writers = Cluster::open_named(
        std::iter::once((
            "orders".parse()?,
            archive,
            DatabaseRole::Writer,
            vec![Url::parse("http://replica.test/")?],
        )),
        ClusterConfig::new(writer, root.path().join("writer"), "peers"),
    )?;
    let writer = &writers[0].1;
    writer.0.state.bind_session_domain(deployment)?;
    assert!(writer.replica_session_url(named_owner).is_some());
    writer.set_database_peers(vec![]);
    assert!(writer.replica_session_url(named_owner).is_none());
    assert_eq!(
        named[0].1.replica_session_url(owner(writer)),
        Some(writer.node_url().clone()),
        "a named replica always trusts its configured writer"
    );
    Ok(())
}

#[cfg(feature = "http")]
#[tokio::test]
async fn a_fixed_replica_forwards_primary_batons_only_to_its_configured_url() -> Result<()> {
    let root = tempfile::tempdir()?;
    let db = archive("db");
    let primary = Cluster::open_configured(
        db.clone(),
        ClusterConfig::fixed(root.path().join("primary"), "peers")?,
    )?;
    assert!(primary.wait_for_startup().await);
    let id = archive::fixed_archive_id(&primary.local_database(), None)
        .await?
        .context("primary archive identity")?;
    let upstream = Url::parse("http://configured.example/")?;
    let replica = |directory: &str| {
        Cluster::open_configured(
            db.clone(),
            ClusterConfig::fixed(root.path().join(directory), "peers")?.follow(upstream.clone()),
        )
    };
    let follower = replica("follower")?;
    let other = replica("other")?;
    for node in [&follower, &other] {
        node.0.state.bind_session_domain(id)?;
    }
    let owner = |node: &Cluster| {
        node.replica_baton_prefix()
            .unwrap()
            .trim_end_matches(".replica.")
            .to_owned()
    };
    assert_eq!(
        follower.replica_session_url(&owner(&primary)),
        Some(upstream)
    );
    assert_eq!(follower.replica_session_url(&owner(&other)), None);
    assert_eq!(
        follower.replica_session_url(&owner(&follower)).as_ref(),
        Some(follower.node_url())
    );
    Ok(())
}

#[cfg(feature = "http")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_replica_serves_direct_suffixes_while_archive_is_blocked() -> Result<()> {
    use object_store::{limit::LimitStore, memory::InMemory};
    let storage = Arc::new(LimitStore::new(InMemory::new(), 1));
    let bucket = Database::new(storage.clone(), "shop".into(), [51; 32]);
    let root = tempfile::tempdir()?;
    let primary = Cluster::open_configured(
        bucket.clone(),
        ClusterConfig::fixed(root.path().join("primary"), "token")?,
    )?;
    assert!(primary.wait_for_startup().await);
    let db = primary.0.state.writer_db().unwrap();
    let first = db
        .execute("CREATE TABLE ledger AS SELECT 11 AS n", ())
        .await?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let url = Url::parse(&format!("http://{}/", listener.local_addr()?))?;
    let server = tokio::spawn(axum::serve(listener, primary.peer_router()).into_future());
    let gate = storage.get(&bucket.storage_owner_path()).await?;
    let replica = Cluster::open_configured(
        bucket.clone(),
        ClusterConfig::fixed(root.path().join("replica"), "token")?.follow(url),
    )?;
    let mut position = replica.0.state.position.subscribe();
    tokio::time::timeout(
        Duration::from_secs(10),
        position.wait_for(|r| *r == Some(first)),
    )
    .await??;
    let pinned = replica.begin_replica_read(first.revision).await?;
    let second = db.execute("UPDATE ledger SET n=29", ()).await?;
    tokio::time::timeout(
        Duration::from_secs(10),
        position.wait_for(|r| *r == Some(second)),
    )
    .await??;
    assert_eq!(
        pinned
            .query("SELECT n FROM ledger", ())
            .await?
            .next()
            .await?
            .unwrap()
            .get::<i64>(0)?,
        11
    );
    assert_eq!(
        replica
            .local_database()
            .query("SELECT n FROM ledger", ())
            .await?
            .next()
            .await?
            .unwrap()
            .get::<i64>(0)?,
        29
    );
    assert!(
        replica
            .begin_replica_read(second.revision + 1)
            .await
            .is_err()
    );
    assert!(
        replica
            .local_database()
            .execute("UPDATE ledger SET n=40", ())
            .await
            .is_err()
    );
    assert_eq!(
        replica.local_database().receipt_at(first.revision).await?,
        Some(first)
    );
    drop(gate);
    assert_eq!(primary.backup().await?.archived_revision, second.revision);
    let handle = replica.local_database();
    handle.check_replica_storage(second).await?;
    let marker = replica.0.state.directory.join("data/current");
    let hidden = marker.with_extension("hidden");
    std::fs::rename(&marker, &hidden)?;
    assert!(handle.check_replica_storage(second).await.is_err());
    // An idle successful peer poll cannot repair a damaged local generation.
    replica
        .0
        .state
        .installed(replica.0.state.receiver.get().unwrap());
    assert!(!handle.replica_available());
    std::fs::rename(hidden, marker)?;
    handle.check_replica_storage(second).await?;
    assert!(handle.replica_available());
    reject_primary(&replica.0.state);
    assert!(handle.begin().await.is_err());
    assert_eq!(
        pinned
            .query("SELECT n FROM ledger", ())
            .await?
            .next()
            .await?
            .unwrap()
            .get::<i64>(0)?,
        11
    );
    server.abort();
    Ok(())
}

#[cfg(feature = "http")]
#[tokio::test(flavor = "current_thread")]
async fn fresh_writer_reads_native_ranges_without_activating() -> Result<()> {
    let root = tempfile::tempdir()?;
    let bucket = archive("cold");
    let primary = Cluster::open_configured(
        bucket.clone(),
        ClusterConfig::single_node(root.path().join("source"))?,
    )?;
    assert!(primary.wait_for_startup().await);
    let db = primary.0.state.writer_db().unwrap();
    let tip = db
        .execute("CREATE TABLE facts AS SELECT 42 AS answer", ())
        .await?;
    primary.backup().await?;
    let cold = Cluster::open_configured(
        bucket.clone(),
        ClusterConfig::single_node(root.path().join("unfenced"))?,
    )?;
    let (db, read) = cold.open_replica_read(tip.revision).await?;
    assert_eq!(
        read.query("SELECT answer FROM facts", ())
            .await?
            .next()
            .await?
            .unwrap()
            .get::<i64>(0)?,
        42
    );
    assert_eq!(db.receipt_at(tip.revision).await?, Some(tip));
    assert!(read.execute("DELETE FROM facts", ()).await.is_err());
    assert!(!cold.status().write_ready);
    Ok(())
}

#[tokio::test]
async fn configured_node_refuses_an_embedded_primary_directory_without_touching_it()
-> anyhow::Result<()> {
    let disk = tempfile::tempdir()?;
    let key = [23; 32];
    let primary = Database::open_native_local(disk.path(), key).await?;
    let committed = primary
        .execute("CREATE TABLE ledger AS SELECT 47 AS id", ())
        .await?;
    drop(primary);
    let archive = Database::new(
        Arc::new(object_store::memory::InMemory::new()),
        "protected".into(),
        key,
    );
    assert!(open_disk(disk.path(), &archive, None, true).is_err());
    for name in [ROLE_FILE, ".limebase-fixed-lock", "control", "data"] {
        assert!(!disk.path().join(name).exists());
    }
    let reopened = Database::open_native_local(disk.path(), key).await?;
    assert_eq!(
        reopened.receipt_at(committed.revision).await?,
        Some(committed)
    );
    Ok(())
}
