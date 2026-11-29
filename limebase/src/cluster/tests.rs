use super::*;

#[tokio::test]
async fn replica_read_reuses_only_the_healthy_verified_position() -> Result<()> {
    use object_store::{
        memory::InMemory,
        throttle::{ThrottleConfig, ThrottledStore},
    };

    let authority = Database::new(Arc::new(InMemory::new()), "data".into(), [3; 32]);
    authority.execute("CREATE TABLE t (x)", ()).await?;
    for _ in 0..6 {
        authority.execute("INSERT INTO t VALUES (1)", ()).await?;
    }
    let disk = Arc::new(ThrottledStore::new(
        InMemory::new(),
        ThrottleConfig::default(),
    ));
    let local = crate::ReadReplica::on_demand_handle(&authority, disk.clone());
    let mut replica = crate::ReadReplica::resume_for(&authority, local.clone()).await?;
    while let Some(change) = authority.change_after(replica.position()).await? {
        replica.apply_change(change).await?;
    }
    let position = replica.position().unwrap();
    assert_eq!(position.revision, 7);
    let (reader, _) = authority.replica_readers(&local)?;
    let cache = Default::default();
    drop(reader.begin_verified_replica_read(&cache, position).await?);

    // The next slot is inside the publication window. A hot read needs no
    // metadata probes, even when every GET on the mirror's disk is stalled.
    disk.config_mut(|cfg| cfg.wait_get_per_call = Duration::from_secs(30));
    let read = tokio::time::timeout(
        Duration::from_secs(1),
        reader.begin_verified_replica_read(&cache, position),
    )
    .await??;
    assert_eq!(
        read.query("SELECT count(*) FROM t", ())
            .await?
            .next()
            .await?
            .unwrap()
            .get::<i64>(0)?,
        6
    );

    // A different UUID at the same revision must take the normal scan.
    disk.config_mut(|cfg| cfg.wait_get_per_call = Duration::ZERO);
    disk.put(
        &local.record_path(position.revision + 1),
        b"damaged".as_slice().into(),
    )
    .await?;
    let other = Receipt {
        id: Uuid::new_v4(),
        ..position
    };
    assert!(
        reader
            .begin_verified_replica_read(&cache, other)
            .await
            .is_err()
    );
    assert!(!local.replica_available());
    assert!(matches!(
        reader.begin_verified_replica_read(&cache, position).await,
        Err(crate::Error::ReplicaWarming)
    ));
    Ok(())
}

#[test]
fn preferred_leaders_validate_and_normalize_advertised_addresses() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let authority = Database::new(
        Arc::new(crate::object_store::memory::InMemory::new()),
        "notes".into(),
        [7; 32],
    );
    let node = Url::parse("http://one.test/api/")?;
    for (addresses, expected) in [
        (
            vec!["http://one.test/api", "http://one.test/api/"],
            "duplicate preferred leader",
        ),
        (
            vec!["http://one.test/api?tenant=other"],
            "invalid preferred leader URL",
        ),
    ] {
        let mut config = ClusterConfig::bucket_election(node.clone(), directory.path(), "peers");
        config.preferred_leaders = addresses
            .into_iter()
            .map(Url::parse)
            .collect::<Result<_, _>>()?;
        let err = Cluster::open_configured(authority.clone(), config)
            .err()
            .expect("invalid list");
        assert!(err.to_string().contains(expected), "{err}");
    }
    Ok(())
}

#[test]
fn voter_preferences_require_members_and_bound_the_campaign_delay() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = Database::new(
        Arc::new(crate::object_store::memory::InMemory::new()),
        "db".into(),
        [7; 32],
    );
    let voters =
        ["http://a.test/", "http://b.test/", "http://c.test/"].map(|u| Url::parse(u).unwrap());
    let mut config = ClusterConfig::new(voters[0].clone(), dir.path(), "peers");
    config.voters = voters.to_vec();
    config.preferred_leaders = vec![Url::parse("http://outside.test/")?];
    let err = Cluster::open_configured(db, config)
        .err()
        .expect("nonvoter preference");
    assert!(err.to_string().contains("must be a configured voter"));
    use crate::quorum::campaign_delay_ticks;
    assert_eq!(campaign_delay_ticks(0, 0), 0);
    assert_eq!(
        (0..=2)
            .map(|rank| campaign_delay_ticks(rank, 2))
            .collect::<Vec<_>>(),
        [0, 10, 20]
    );
    assert_eq!(campaign_delay_ticks(100, 100), 20);
    Ok(())
}

#[tokio::test]
async fn simultaneous_stream_failures_wake_the_shared_election_once() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let authority = Database::new(
        Arc::new(crate::object_store::memory::InMemory::new()),
        "notes".into(),
        [7; 32],
    );
    let cluster = Cluster::open_with_bucket_election(
        authority,
        directory.path(),
        Url::parse("http://127.0.0.1:1/")?,
        "cluster-secret".into(),
    )
    .await?;
    let control = cluster.0.state.control();
    let mut wake = control.hints.subscribe();
    control.hint();
    assert!(wake.has_changed()?);
    wake.borrow_and_update();
    for _ in 0..100 {
        control.hint();
    }
    assert!(!wake.has_changed()?);
    *control.last_hint.lock().unwrap() = Some(Instant::now() - TICK);
    control.hint();
    assert!(wake.has_changed()?);
    Ok(())
}

#[test]
fn an_established_remote_feed_waits_for_a_confirmed_successor() {
    let owner = Url::parse("http://west.test/").unwrap();
    let route = Route::Remote(owner.clone());
    let term = Receipt {
        revision: 1,
        id: uuid::Uuid::new_v4(),
    };
    let mut view = DatabaseRole::default();
    // A failed lease GET withdraws the SQL route. A silent lease may
    // still carry the previous term. Neither identifies a new source.
    assert!(!view.ends_replication(&route, term));
    view.epoch = Some(term);
    assert!(!view.ends_replication(&route, term));
    view.leader = Some(owner.clone());
    assert!(!view.ends_replication(&route, term));

    view.leader = Some(Url::parse("http://east.test/").unwrap());
    assert!(view.ends_replication(&route, term));
    // A restarted owner may advertise the identical URL. Positive evidence
    // of the new term closes the old stream even before routing resumes.
    view.epoch = Some(Receipt {
        revision: 2,
        id: uuid::Uuid::new_v4(),
    });
    view.leader = Some(owner);
    assert!(view.ends_replication(&route, term));
    view.leader = None;
    assert!(view.ends_replication(&route, term));
}

#[cfg(feature = "http")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn same_term_readoption_replaces_the_hrana_writer_and_expires_its_sessions() -> Result<()> {
    use axum::{body::Body, http::Request};
    use hyper::service::Service;
    use hyper_util::service::TowerToHyperService;
    use object_store::memory::InMemory;
    use serde_json::{Value, json};

    let directory = tempfile::tempdir()?;
    let store = Arc::new(InMemory::new());
    let authority = Database::new(store.clone(), "notes".into(), [17; 32]);
    let member = Cluster::open_configured(
        authority.clone(),
        ClusterConfig::single_node_bucket_election(directory.path().to_owned())?,
    )?;
    let mut roles = member.0.state.elected.subscribe();
    let app = TowerToHyperService::new(member.router("client".into())?);
    let pipeline = |stmt: &str, baton: Option<&str>| {
        let request = Request::post("/v1/pipeline")
            .header("authorization", "Bearer client")
            .header("content-type", "application/json");
        let body = json!({"baton":baton,"requests":[{"type":"execute","stmt":{"sql":stmt}}]});
        app.call(request.body(Body::from(body.to_string())).unwrap())
    };

    tokio::time::timeout(Duration::from_secs(20), async {
        let (term, (old, epoch)) = {
            let ready = roles.wait_for(|role| role.writer.is_some()).await?;
            (ready.epoch, ready.writer.clone().unwrap())
        };
        let schema = pipeline("CREATE TABLE items(id INTEGER)", None).await?;
        assert!(schema.headers().contains_key("x-limebase-commit-revision"));
        let opened = pipeline("BEGIN", None).await?;
        let session: Value =
            serde_json::from_slice(&axum::body::to_bytes(opened.into_body(), 4096).await?)?;
        assert_eq!(session["results"][0]["type"], "ok");
        let baton = session["baton"].as_str().expect("open transaction baton");

        // Break only renewal. Restoring the original lease lets the same
        // campaign reacquire its grant without another database transfer.
        let lease = authority.prefix.child("cluster").child("v1").child("lease");
        let saved = store.get(&lease).await?.bytes().await?;
        store.delete(&lease).await?;
        roles
            .wait_for(|role| role.epoch.is_none() && role.writer.is_none())
            .await?;
        store.put(&lease, saved.into()).await?;
        {
            let ready = roles.wait_for(|role| role.writer.is_some()).await?;
            let (new, recovered) = ready.writer.as_ref().unwrap();
            assert_eq!(ready.epoch, term);
            assert_eq!(*recovered, epoch);
            assert!(!Arc::ptr_eq(
                old.cluster_leadership.as_ref().unwrap(),
                new.cluster_leadership.as_ref().unwrap()
            ));
        }

        // A request that resolved the old writer before the renewal failure
        // cannot open a new transaction when the same bucket term returns.
        assert!(matches!(
            old.begin_concurrent().await,
            Err(crate::Error::Fenced { .. })
        ));
        let rejected = pipeline("COMMIT", Some(baton)).await?;
        assert_eq!(rejected.status(), StatusCode::BAD_REQUEST);
        let local = pipeline("INSERT INTO items VALUES (1)", None).await?;
        assert!(local.headers().contains_key("x-limebase-commit-revision"));
        let backed = pipeline("INSERT INTO items VALUES (2)", None).await?;
        let confirmed = backed.headers()["x-limebase-commit-revision"]
            .to_str()?
            .parse::<u64>()?;
        assert!(authority.receipt_at(confirmed).await?.is_some());
        let tx = authority.begin().await?;
        let mut result = tx.query("SELECT sum(id) FROM items", ()).await?;
        assert_eq!(result.next().await?.unwrap().get::<i64>(0)?, 3);
        anyhow::Ok(())
    })
    .await?
}

#[tokio::test]
async fn writer_probes_warm_the_forwarding_connection() -> Result<()> {
    use axum::{
        Json, Router, extract::ConnectInfo, http::HeaderMap, response::IntoResponse, routing::post,
    };
    use std::net::SocketAddr;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let peer = Url::parse(&format!("http://{}/", listener.local_addr()?))?;
    let epoch = Receipt {
        revision: 1,
        id: Uuid::new_v4(),
    };
    let (seen, mut connections) = tokio::sync::mpsc::unbounded_channel();
    let route = post(
        move |ConnectInfo(addr): ConnectInfo<SocketAddr>, headers: HeaderMap| {
            let seen = seen.clone();
            async move {
                seen.send(addr).unwrap();
                let proof = [(WRITER_PROBE, epoch.id.to_string())];
                match headers.get(WRITER_PROBE).and_then(|v| v.to_str().ok()) {
                    Some("coordinator") => (StatusCode::NO_CONTENT, proof).into_response(),
                    Some("1") => (
                        proof,
                        Json(serde_json::json!({
                            "results": [{"response": {"is_autocommit": true}}]
                        })),
                    )
                        .into_response(),
                    _ => StatusCode::NO_CONTENT.into_response(),
                }
            }
        },
    );
    let server = Router::new().route("/v1/pipeline", route);
    let task = tokio::spawn(
        axum::serve(
            listener,
            server.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .into_future(),
    );

    let dir = tempfile::tempdir()?;
    let db = Database::new(
        Arc::new(object_store::memory::InMemory::new()),
        "shop".into(),
        [3; 32],
    );
    let mut cfg = ClusterConfig::new(Url::parse("http://127.0.0.1:1/")?, dir.path(), "peers");
    cfg.single_node = true;
    let cluster = Cluster::open_configured(db, cfg)?;
    cluster.set_sql_token("clients")?;
    let control = cluster.0.state.control();
    assert!(
        control
            .probe_ingress(&peer, "coordinator", &epoch.id.to_string())
            .await
    );
    assert!(control.probe_sql_writer(&peer, epoch).await);
    cluster
        .sql_client()
        .post(peer.join("v1/pipeline")?)
        .send()
        .await?
        .error_for_status()?;

    let first = connections.try_recv()?;
    assert_eq!(connections.try_recv()?, first);
    assert_eq!(connections.try_recv()?, first);
    task.abort();
    Ok(())
}
