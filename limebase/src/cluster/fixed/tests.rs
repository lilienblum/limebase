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

#[tokio::test]
async fn kv_waits_for_a_dirty_interval_or_manual_backup_and_never_streams() -> Result<()> {
    let disk = tempfile::tempdir()?;
    let bucket = archive("kv");
    let interval = Duration::from_millis(450);
    let config = ClusterConfig::fixed(disk.path(), "peers")?
        .with_backup_schedule(BackupSchedule::new(interval)?);
    let name = DatabaseName::kv("jobs")?;
    let cluster = Cluster::open_database(bucket.clone(), &config, Some(&name))?;
    tokio::time::timeout(Duration::from_secs(10), async {
        cluster
            .0
            .state
            .prepared
            .subscribe()
            .wait_for(|ready| *ready)
            .await?;
        let Route::Local { db } = cluster.route()? else {
            anyhow::bail!("expected a writer")
        };
        let remote = NativeArchive::new(&bucket, db.native_source_id()?);
        cluster.backup().await?;
        let initial = remote.tip().await?.unwrap();
        assert!(initial.is_checkpoint());
        let kv = crate::Kv::new(db, Arc::default());
        kv.set("one", vec![1], None).await?;
        tokio::time::sleep(interval / 3).await;
        assert_eq!(remote.tip().await?, Some(initial));
        let first = cluster.backup().await?;
        let manual = remote.tip().await?.unwrap();
        assert!(manual.is_checkpoint());
        assert_eq!(manual.receipt().unwrap().revision, first.archived_revision);
        kv.remove("one").await?;
        kv.set("two", vec![2], None).await?;
        while remote.tip().await? == Some(manual.clone()) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let scheduled = remote.tip().await?.unwrap();
        assert!(scheduled.is_checkpoint());
        assert!(scheduled.receipt().unwrap().revision > first.archived_revision);
        tokio::time::sleep(interval * 2).await;
        assert_eq!(remote.tip().await?, Some(scheduled));
        anyhow::Ok(())
    })
    .await??;
    Ok(())
}

#[tokio::test]
async fn restarted_sql_schedules_the_first_outstanding_full_without_another_writer() -> Result<()> {
    for (streamed, prune) in [(false, false), (true, false), (true, true)] {
        let disk = tempfile::tempdir()?;
        let bucket = archive("scheduled-restart");
        let (remote, last) = {
            let (_lock, metadata) = open_disk(disk.path(), &bucket, None, true)?;
            let db = prepare_primary(&metadata, &bucket, disk.path(), None).await?;
            db.execute("CREATE TABLE jobs(id INTEGER PRIMARY KEY)", ())
                .await?;
            if prune {
                db.execute("INSERT INTO jobs VALUES(100)", ()).await?;
                db.backup_full(&bucket).await?;
                db.execute("INSERT INTO jobs VALUES(200)", ()).await?;
            }
            db.backup_full(&bucket).await?;
            let mut last = db.execute("INSERT INTO jobs VALUES(1)", ()).await?;
            if streamed {
                db.backup(&bucket).await?;
            }
            if prune {
                db.prune_scheduled_backups(&bucket).await?;
                let tail = db.backup(&bucket).await?.unwrap();
                assert!(tail.revision > last.revision);
                last = tail;
            }
            (NativeArchive::new(&bucket, db.native_source_id()?), last)
        };
        let interval = Duration::from_millis(100);
        let config = ClusterConfig::fixed(disk.path(), "peers")?
            .with_backup_schedule(BackupSchedule::new(interval)?);
        let _cluster = Cluster::open_configured(bucket.clone(), config)?;
        // No client query, explicit backup or subsequent write may be needed.
        let full = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let tip = remote.tip().await?.unwrap();
                if tip.is_checkpoint() && tip.receipt() == Some(last) {
                    return anyhow::Ok(tip);
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await??;
        tokio::time::sleep(interval * 3).await;
        assert_eq!(remote.tip().await?, Some(full));
    }
    Ok(())
}

#[tokio::test]
async fn idle_reopen_streams_maintenance_without_scheduling_full_backups() -> Result<()> {
    let disk = tempfile::tempdir()?;
    let bucket = archive("idle");
    let (remote, head) = {
        let (_lock, metadata) = open_disk(disk.path(), &bucket, None, true)?;
        let db = prepare_primary(&metadata, &bucket, disk.path(), None).await?;
        db.execute("CREATE TABLE jobs(id INTEGER PRIMARY KEY)", ())
            .await?;
        db.execute("INSERT INTO jobs VALUES(1)", ()).await?;
        db.backup_full(&bucket).await?;
        let user = db.execute("INSERT INTO jobs VALUES(2)", ()).await?;
        db.backup_full(&bucket).await?;
        db.prune_scheduled_backups(&bucket).await?;
        let head = db.backup(&bucket).await?.unwrap();
        assert!(head.revision > user.revision);
        (NativeArchive::new(&bucket, db.native_source_id()?), head)
    };
    let before = remote.tip().await?;
    let interval = Duration::from_millis(100);
    let config = ClusterConfig::fixed(disk.path(), "peers")?
        .with_backup_schedule(BackupSchedule::new(interval)?.with_pruning());
    let cluster = Cluster::open_configured(bucket.clone(), config)?;
    tokio::time::timeout(Duration::from_secs(10), async {
        cluster
            .0
            .state
            .prepared
            .subscribe()
            .wait_for(|ready| *ready)
            .await?;
        let Route::Local { db } = cluster.route()? else {
            anyhow::bail!("expected a writer")
        };
        cluster.backup().await?;
        for _ in 0..3 {
            let mut rows = db.query("SELECT count(*) FROM jobs", ()).await?;
            assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 2);
            drop(rows);
            tokio::time::sleep(interval).await;
        }
        assert_eq!(remote.tip().await?, before);
        assert_eq!(db.latest_receipt().await?, Some(head));

        let checkpoint = || {
            bucket
                .publications
                .native_archive_checkpoint
                .load(std::sync::atomic::Ordering::Relaxed)
        };
        let last = checkpoint();
        let next = db.execute("INSERT INTO jobs VALUES(3)", ()).await?;
        assert!(cluster.backup().await?.archived_revision >= next.revision);
        while checkpoint() == last {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        anyhow::Ok(())
    })
    .await??;
    Ok(())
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
    let marker = replica.0.state.directory.join("data/current-v1");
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
    let key = crate::tests::test_key();
    let primary = Database::open(disk.path(), key).await?;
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
    let reopened = Database::open(disk.path(), key).await?;
    assert_eq!(
        reopened.receipt_at(committed.revision).await?,
        Some(committed)
    );
    Ok(())
}

#[cfg(feature = "http")]
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn expired_read_replica_proxies_then_returns_to_local_reads() -> Result<()> {
    use axum::Router;
    use reqwest::StatusCode;
    use serde_json::{Value, json};
    use tokio::net::TcpListener;

    for kv in [false, true] {
        let root = tempfile::tempdir()?;
        let bucket = archive("expired");
        let name = if kv {
            DatabaseName::kv("test")?
        } else {
            "test".parse()?
        };
        let writer_listener = TcpListener::bind("127.0.0.1:0").await?;
        let writer_url = Url::parse(&format!("http://{}/", writer_listener.local_addr()?))?;
        let replica_listener = TcpListener::bind("127.0.0.1:0").await?;
        let replica_url = Url::parse(&format!("http://{}/", replica_listener.local_addr()?))?;
        let primary = Cluster::open_database(
            bucket.clone(),
            &ClusterConfig::fixed(root.path().join("writer"), "peers")?,
            Some(&name),
        )?;
        assert!(primary.wait_for_startup().await);
        // Drive both background workers explicitly to hold the rebuild at
        // the precise point between authenticated history expiry and download.
        primary.stop_workers().await;
        let replica = Cluster::open_database(
            bucket.clone(),
            &ClusterConfig::fixed(root.path().join("follower"), "peers")?
                .follow(writer_url.clone()),
            Some(&name),
        )?;
        replica.stop_workers().await;
        let db = primary.0.state.writer_db().unwrap();
        let store = crate::Kv::new(db.clone(), Arc::default());
        store.set("nested/key", b"initial".to_vec(), None).await?;
        db.backup_full(&bucket).await?;
        let state = &replica.0.state;
        resume_replica(state).await?;
        catch_up_archive(state).await?;
        let pinned = replica.begin_replica_read(0).await?;
        let router = |member: &Cluster| -> Result<Router> {
            if kv {
                let (_, reads) =
                    crate::http::test_kv_routers(member.local_database(), Some(member.clone()));
                Ok(Router::new()
                    .nest("/kv/test-replica", reads)
                    .nest("/cluster/v1/kv/test", member.peer_router()))
            } else {
                crate::http::MountedSql::cluster(member.clone())
                    .named_router(&name, "client".into())
            }
        };
        let writer_server =
            tokio::spawn(axum::serve(writer_listener, router(&primary)?).into_future());
        let follower_server =
            tokio::spawn(axum::serve(replica_listener, router(&replica)?).into_future());
        for value in ["intermediate", "current"] {
            store
                .set("nested/key", value.as_bytes().to_vec(), None)
                .await?;
            db.backup_full(&bucket).await?;
        }
        db.prune_scheduled_backups(&bucket).await?;
        let target = db.latest_receipt().await?.unwrap();
        let peer = name.member_url(&writer_url)?;
        let error = tokio::time::timeout(Duration::from_secs(15), stream::follow(state, &peer))
            .await?
            .unwrap_err();
        assert!(
            error.is::<crate::native_archive::NativeHistoryExpired>(),
            "{error:#}"
        );
        assert!(replica.rebuilding_replica());
        assert!(!state.authority.current().rejected_primary);
        assert!(!state.directory.join("native-conflict").exists());

        let client = reqwest::Client::new();
        let query = |minimum: u64, write: bool| {
            let request = if kv {
                let url = replica_url.join("kv/test-replica/nested/key").unwrap();
                if write {
                    client.put(url)
                } else {
                    client.get(url)
                }
            } else {
                let sql = if write {
                    "DELETE FROM kv"
                } else {
                    "SELECT CAST(value AS TEXT) FROM kv"
                };
                client.post(replica_url.join("sql/test-replica/v1/pipeline").unwrap())
                    .json(&json!({"requests":[{"type":"execute","stmt":{"sql":sql}},{"type":"close"}]}))
            };
            request
                .bearer_auth("client")
                .header("x-limebase-min-revision", minimum)
                .send()
        };
        let read = || async {
            let result = query(target.revision, false).await?.error_for_status()?;
            if kv {
                assert_eq!(result.text().await?, "current");
            } else {
                let result: Value = result.json().await?;
                assert_eq!(
                    result["results"][0]["response"]["result"]["rows"][0][0]["value"], "current",
                    "{result}"
                );
            }
            anyhow::Ok(())
        };
        read().await?;
        assert_eq!(
            query(target.revision + 1, false).await?.status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
        let denied = query(0, true).await?;
        if kv {
            assert_eq!(denied.status(), StatusCode::METHOD_NOT_ALLOWED);
        } else {
            assert_eq!(denied.json::<Value>().await?["results"][0]["type"], "error");
        }
        catch_up_archive(state).await?;
        assert!(replica.rebuilding_replica());
        // A healthy subscription stays open. Observe installation directly
        // and cancel the stream only after the peer confirms this revision.
        let mut position = state.position.subscribe();
        tokio::time::timeout(Duration::from_secs(15), async {
            tokio::select! {
                result = stream::follow(state, &peer) => {
                    result?;
                    anyhow::bail!("subscription ended before confirmation")
                }
                result = position.changed() => result?,
            }
            anyhow::Ok(())
        })
        .await??;
        assert!(!replica.rebuilding_replica());
        assert_eq!(replica.local_position(), Some(target));
        writer_server.abort();
        read().await?;
        assert_eq!(
            pinned
                .query("SELECT CAST(value AS TEXT) FROM kv", ())
                .await?
                .next()
                .await?
                .unwrap()
                .get::<String>(0)?,
            "initial"
        );
        follower_server.abort();
    }
    Ok(())
}

#[cfg(feature = "http")]
#[tokio::test]
async fn kv_failed_backup_retries_a_full_and_recovers_dirty_restart_without_clients() -> Result<()>
{
    let disk = tempfile::tempdir()?;
    let bucket = archive("default-kv");
    let config = ClusterConfig::fixed(disk.path(), "peers")?;
    let name = DatabaseName::kv("queue")?;
    let open = || Cluster::open_database(bucket.clone(), &config, Some(&name));
    let cluster = open()?;
    assert!(cluster.wait_for_startup().await);
    cluster.backup().await?;
    let Route::Local { db } = cluster.route()? else {
        anyhow::bail!("missing primary")
    };
    let remote = NativeArchive::new(&bucket, db.native_source_id()?);
    let kv = crate::Kv::new(db, Arc::default());
    kv.set("pending", vec![1], None).await?;
    // Temporarily hide the signed tip. A failed confirmation must not make
    // the worker switch to streaming, or poison a retry for the same revision.
    let marker =
        object_store::path::Path::from("default-kv/archive/v1/through/00000000000000000001");
    let original = bucket.store.get(&marker).await?.bytes().await?;
    bucket.store.delete(&marker).await?;
    assert!(cluster.backup().await.is_err());
    bucket.store.put(&marker, original.into()).await?;
    let result = cluster.backup().await?;
    let committed = remote.tip().await?.unwrap();
    assert!(committed.is_checkpoint());
    assert_eq!(
        committed.receipt().unwrap().revision,
        result.archived_revision
    );
    kv.remove("pending").await?;
    tokio::time::sleep(TICK * 2).await;
    assert_eq!(remote.tip().await?, Some(committed.clone()));
    cluster.stop_workers().await;
    drop((kv, cluster));

    let reopened = open()?;
    tokio::time::timeout(Duration::from_secs(10), async {
        while remote.tip().await? == Some(committed.clone()) {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        anyhow::Ok(())
    })
    .await??;
    let recovered = remote.tip().await?.unwrap();
    assert!(recovered.is_checkpoint());
    assert!(recovered.receipt().unwrap().revision > result.archived_revision);
    reopened.stop_workers().await;
    Ok(())
}
