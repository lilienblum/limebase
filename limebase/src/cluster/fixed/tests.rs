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

#[tokio::test]
async fn a_retained_database_handle_cannot_open_a_new_snapshot_across_unverified_recovery()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let bucket = archive("db");
    let source = archive("db");
    let writer = Url::parse("http://primary.test/")?;
    let selected = Url::parse("http://replacement.test/")?;
    archive::prepare_fixed_writer(&source, &bucket, None, writer.as_str()).await?;
    let id = archive::fixed_archive_id(&source, None).await?.unwrap();
    let cluster = Cluster::open_configured(
        bucket,
        ClusterConfig::new(Url::parse("http://replica.test/")?, root.path(), "peers")
            .follow(writer),
    )?;
    cluster.stop_workers().await;
    let state = &cluster.0.state;
    let handle = cluster.local_database();
    let mut replica = ReadReplica::resume_cluster(&state.primary, handle.clone()).await?;
    source
        .execute("CREATE TABLE t AS SELECT 5 AS n", ())
        .await?;
    replica
        .apply_change(source.change_after(None).await?.unwrap())
        .await?;
    let pinned = handle.begin().await?;

    let generation = 1 << 32;
    state.authority.learn(&discovery::Location {
        archive: id,
        disk: Uuid::new_v4(),
        primary: selected,
        generation,
    })?;
    pinned.run("SELECT n FROM t", ()).await?;
    assert!(matches!(
        handle.begin().await,
        Err(crate::Error::ReplicaWarming)
    ));
    state.authority.confirm_history(generation - 1)?;
    assert!(matches!(
        handle.begin().await,
        Err(crate::Error::ReplicaWarming)
    ));
    state.authority.confirm_history(generation)?;
    handle.begin().await?.run("SELECT n FROM t", ()).await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fenced_recovery_verifies_the_tip_after_a_cancelled_append_finishes() -> Result<()> {
    let root = tempfile::tempdir()?;
    let source = archive("db");
    let cluster = Cluster::open_configured(
        archive("db"),
        ClusterConfig::new(Url::parse("http://replica.test/")?, root.path(), "peers")
            .follow(Url::parse("http://primary.test/")?),
    )?;
    cluster.stop_workers().await;
    let state = &cluster.0.state;
    let local = cluster.local_database();
    let mut replica = ReadReplica::resume_cluster(&state.primary, local.clone()).await?;
    let lost = source.execute("CREATE TABLE abandoned(n)", ()).await?;
    let change = source.change_after(None).await?.unwrap();
    let slot = local.local_object(&local.record_path(1))?.unwrap().path;
    let (entered, wait) = tokio::sync::oneshot::channel();
    let (release, resume) = std::sync::mpsc::channel();
    let pause = std::sync::Mutex::new(Some((entered, resume)));
    *local.publications.local_sync_probe.lock().unwrap() = Some(Arc::new(move |path, _| {
        if path == slot
            && let Some((entered, resume)) = pause.lock().unwrap().take()
        {
            let _ = entered.send(());
            resume
                .recv_timeout(Duration::from_secs(10))
                .map_err(std::io::Error::other)?;
        }
        Ok(())
    }));
    let apply = tokio::spawn(async move { replica.apply_change(change).await });
    tokio::time::timeout(Duration::from_secs(10), wait).await??;
    apply.abort();
    assert!(apply.await.unwrap_err().is_cancelled());
    state.authority.learn(&discovery::Location {
        archive: Uuid::new_v4(),
        disk: Uuid::new_v4(),
        primary: Url::parse("http://restored.test/")?,
        generation: 1 << 32,
    })?;
    let verify = ReadReplica::resume_cluster(&state.primary, local);
    tokio::pin!(verify);
    let early = tokio::time::timeout(Duration::from_millis(150), &mut verify).await;
    release.send(())?;
    let reopened = match early {
        Ok(result) => result?,
        Err(_) => verify.await?,
    };
    assert_eq!(
        reopened.position(),
        Some(lost),
        "the cursor omitted a pending append from the retired stream"
    );
    let restored = archive("db");
    assert!(matches!(
        restored.change_after(reopened.position()).await,
        Err(crate::Error::Conflict(_))
    ));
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

    // An existing session may be continued via a follower after its route
    // moves to a new writer. Its signature still identifies the same archive.
    let route = discovery::Location {
        archive: deployment,
        generation: 1,
        primary: Url::parse("http://next-writer.test/")?,
        disk: Uuid::new_v4(),
    };
    peer.0.state.authority.learn(&route)?;
    assert!(matches!(peer.route()?, Route::Remote(url) if url == route.primary));
    assert_eq!(
        peer.replica_session_url(replica_owner).as_ref(),
        Some(replica.node_url())
    );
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
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wrong_backup_preserves_reads_but_a_signed_writer_mismatch_withdraws_that_route()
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
        archive::bind_stream(&disk, None, None, &good).await?;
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
            "node":status_node, "id":Uuid::nil(), "primary":status_node,
            "disk_id":Uuid::nil(), "writer_generation":0,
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
    assert!(member.0.state.authority.current().rejected_primary);
    assert!(member.route().is_err());
    assert!(!member.primary_ready().await);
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
    assert!(restarted.0.state.authority.current().rejected_primary);
    assert!(restarted.local_position().is_none());
    assert!(restarted.begin_replica_read(0).await.is_err());
    let state = &restarted.0.state;
    let selected = discovery::Location {
        archive: archive::fixed_archive_id(&state.local, None)
            .await?
            .unwrap(),
        disk: Uuid::new_v4(),
        primary: Url::parse("http://replacement.test/")?,
        generation: 1,
    };
    assert!(state.authority.learn(&selected)?);
    // A response from generation zero can arrive after the new role is ready.
    // It must have no effect even if its selected URL receives traffic again.
    state.prepared.send_replace(true);
    reject_primary(state, 0);
    assert!(*state.prepared.borrow());
    assert!(!state.authority.current().rejected_primary);
    server.abort();
    Ok(())
}

#[tokio::test]
async fn rapid_handback_cannot_reuse_the_retired_writer_before_activation() -> Result<()> {
    let root = tempfile::tempdir()?;
    let source = Url::parse("http://a/")?;
    let destination = Url::parse("http://b/")?;
    let cluster = Cluster::open_configured(
        archive("orders"),
        ClusterConfig::new(source.clone(), root.path(), "peers"),
    )?;
    let state = &cluster.0.state;
    tokio::time::timeout(
        Duration::from_secs(5),
        state.prepared.subscribe().wait_for(|p| *p),
    )
    .await??;
    let original = state.writer_db().context("expected original writer")?;
    let original_feed = state.with_writer(|writer| writer.feed.clone()).unwrap();
    let outgoing = WriterGrant {
        source: source.clone(),
        source_id: state.authority.disk_id(),
        target: destination.clone(),
        target_id: Uuid::new_v4(),
        generation: 1,
        archive_id: archive::fixed_archive_id(&original, None).await?.unwrap(),
        receipt: None,
    };
    original.pause_publications().await?.retire();
    state.authority.relinquish(&outgoing)?;
    let incoming = WriterGrant {
        source: destination,
        source_id: outgoing.target_id,
        target: source,
        target_id: outgoing.source_id,
        generation: 2,
        ..outgoing
    };
    // Advance disk authority twice before letting the role supervisor run.
    state.authority.acquire(&incoming)?;
    assert!(state.is_writer());
    assert!(!state.writer_ready());
    assert!(cluster.route().is_err());
    assert!(original.pause_publications().await.is_err());
    state.role_changed.send_replace(());
    tokio::time::timeout(Duration::from_secs(5), async {
        while !state.writer_ready() {
            tokio::task::yield_now().await;
        }
    })
    .await?;
    let replacement_feed = state.with_writer(|writer| writer.feed.clone()).unwrap();
    assert!(!Arc::ptr_eq(&replacement_feed, &original_feed));
    state
        .writer_db()
        .unwrap()
        .execute("CREATE TABLE current_writer(id INTEGER)", ())
        .await?;
    assert!(
        original
            .execute("CREATE TABLE stale(id INTEGER)", ())
            .await
            .is_err()
    );
    Ok(())
}
