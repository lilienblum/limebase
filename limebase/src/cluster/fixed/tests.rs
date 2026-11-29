use super::*;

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
    let replica = attach("http://replica.test/", "one", 21)?;
    let peer = attach("http://peer.test/", "two", 21)?;
    let other = attach("http://other.test/", "three", 22)?;
    let owner = replica.replica_session_owner();
    assert_eq!(
        peer.replica_session_url(&owner),
        Some(replica.node_url().clone())
    );
    let (_, sig) = owner.split_once('-').unwrap();
    let tampered = format!("{}-{sig}", hex::encode("http://third.test/"));
    assert_eq!(peer.replica_session_url(&tampered), None);
    assert_eq!(other.replica_session_url(&owner), None);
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
    let owner = named[0].1.replica_session_owner();
    assert!(replica_url(&named[0].1.0.state, &owner).is_some());
    assert!(replica_url(&named[1].1.0.state, &owner).is_none());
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
    assert!(writer.replica_session_url(&owner).is_some());
    writer.set_database_peers(vec![])?;
    assert!(writer.replica_session_url(&owner).is_none());
    assert_eq!(
        named[0]
            .1
            .replica_session_url(&writer.replica_session_owner()),
        Some(writer.node_url().clone()),
        "a named replica always trusts its configured writer"
    );
    Ok(())
}

#[cfg(feature = "http")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wrong_backup_preserves_reads_but_a_signed_writer_mismatch_quarantines_the_disk()
-> Result<()> {
    for status_only in [false, true] {
        check_quarantine(status_only).await?;
    }
    Ok(())
}

#[cfg(feature = "http")]
async fn check_quarantine(status_only: bool) -> Result<()> {
    use axum::{Router, response::IntoResponse, routing::post};
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    let (a, b, source_a, source_b) = (archive("db"), archive("db"), archive("db"), archive("db"));
    archive::prepare_fixed_writer(&source_a, &a, None, "https://origin/").await?;
    archive::prepare_fixed_writer(&source_b, &b, None, "https://origin/").await?;
    let good = archive::writer_proof(&source_a, None).await?;
    let other = archive::writer_proof(&source_b, None).await?;
    let root = tempfile::tempdir()?;
    let pos = source_a
        .execute("CREATE TABLE orders AS SELECT 5 AS id", ())
        .await?;
    {
        let (_lock, disk) = open_disk(root.path(), &a, None, false)?;
        archive::bind_stream(&disk, None, &good).await?;
        let mut replica = ReadReplica::open(disk).await?;
        replica
            .apply_change(source_a.change_after(None).await?.unwrap())
            .await?;
        assert_eq!(replica.position(), Some(pos));
    }

    let mismatch = Arc::new(AtomicBool::new(false));
    let attempts = Arc::new(AtomicUsize::new(0));
    let stream = post({
        let mismatch = mismatch.clone();
        let attempts = attempts.clone();
        let other = other.clone();
        move || {
            let proof = other.clone();
            let online = !status_only && mismatch.load(Ordering::Acquire);
            attempts.fetch_add(1, Ordering::Release);
            async move {
                if online {
                    // A signed mismatched writer gets quarantined even when
                    // it offers a successful stream rather than a cursor error.
                    ([(ARCHIVE_PROOF, proof)], [0_u8; 8].to_vec()).into_response()
                } else {
                    StatusCode::SERVICE_UNAVAILABLE.into_response()
                }
            }
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let upstream = Url::parse(&format!("http://{}/", listener.local_addr()?))?;
    let status_node = upstream.to_string();
    let status = axum::routing::get(move || {
        let json = serde_json::json!({
            "node":status_node, "id":Uuid::nil(), "leader":status_node,
            "write_ready":true, "local_ready":true, "applied_revision":pos.revision,
            "seed_download_complete":true,
        });
        let proof = other.clone();
        async move { ([(ARCHIVE_PROOF, proof)], axum::Json(json)) }
    });
    let router = Router::new()
        .route("/cluster/v1/stream", stream)
        .route("/cluster/v1/status", status);
    let server = tokio::spawn(axum::serve(listener, router).into_future());
    let config = || -> Result<ClusterConfig> {
        let config = ClusterConfig::new(Url::parse("http://replica.test/")?, root.path(), "peers")
            .follow(upstream.clone());
        Ok(config)
    };
    let member = Cluster::open_configured(b.clone(), config()?)?;
    let mut position = member.0.state.position.subscribe();
    tokio::time::timeout(
        Duration::from_secs(10),
        position.wait_for(|p| *p == Some(pos)),
    )
    .await??;
    // A second connection attempt means the worker has tried the wrong R2
    // fallback, rejected it and returned to its configured writer.
    tokio::time::timeout(Duration::from_secs(10), async {
        while attempts.load(Ordering::Acquire) < 2 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    assert!(member.begin_replica_read(pos.revision).await.is_ok());
    mismatch.store(true, Ordering::Release);
    if status_only {
        assert!(member.verified_read_peer(u64::MAX).await.is_none());
    }
    tokio::time::timeout(Duration::from_secs(15), position.wait_for(Option::is_none)).await??;
    assert!(member.begin_replica_read(0).await.is_err());
    let path = member.0.state.local.prefix.child("fixed-replica-conflict");
    tokio::time::timeout(Duration::from_secs(5), async {
        while member.0.state.local.store.head(&path).await.is_err() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    drop(member);
    let restarted = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Ok(member) = Cluster::open_configured(a.clone(), config()?) {
                break anyhow::Ok(member);
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await??;
    // Wait for startup to inspect the durable quarantine and exit the follower task.
    tokio::time::timeout(Duration::from_secs(5), async {
        while !restarted.0.tasks.lock().unwrap()[0].is_finished() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    assert!(restarted.local_position().is_none());
    assert!(restarted.begin_replica_read(0).await.is_err());
    server.abort();
    Ok(())
}
