//! Public embedding API. Invalid roles must fail before starting any worker.
use anyhow::Result;
use limebase::{
    Database,
    ha::{Config, NodeRole, NodeState, ReplicaConfig},
};
use object_store::local::LocalFileSystem;
use std::{path::Path, sync::Arc};

fn test_key() -> [u8; 32] {
    let mut key = [0; 32];
    getrandom::fill(&mut key).expect("generate ephemeral test key");
    key
}

fn voter(path: &Path, key: [u8; 32]) -> Config {
    Config {
        cluster_id: "19715bec-b4da-4cb1-b0ce-0ad5d8b16012".parse().unwrap(),
        peers: vec!["http://localhost:8080".parse().unwrap()],
        address: "http://localhost:8080".parse().unwrap(),
        preferred: "http://localhost:8080".parse().unwrap(),
        directory: path.into(),
        key,
        peer_secret: None,
        client_token: "clients".into(),
        archive: None,
        interval: None,
        prune: false,
        limits: Default::default(),
        databases: vec![],
    }
}

#[tokio::test]
async fn reader_disks_are_exclusive_and_roles_are_immutable() -> Result<()> {
    let dir = tempfile::tempdir()?;
    // Keep credentials identical so only the role changes on reopen.
    let key = test_key();
    let cfg = voter(dir.path(), key);
    let reader = ReplicaConfig {
        cluster_id: cfg.cluster_id,
        peers: cfg.peers,
        directory: cfg.directory,
        key: cfg.key,
        client_token: cfg.client_token,
        limits: cfg.limits,
        databases: cfg.databases,
    };
    let routes = reader.topology()?;
    assert!(routes.status().is_err());
    let reader = reader.router_with_topology(&routes)?;
    let starting = routes.status()?;
    assert_eq!(starting.role, NodeRole::ReadReplica);
    assert_eq!(starting.state, NodeState::Loading);
    assert!(!starting.is_leader);
    assert!(
        voter(dir.path(), key)
            .router()
            .unwrap_err()
            .to_string()
            .contains("already in use")
    );
    drop(reader);
    assert!(routes.status().is_err());
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        loop {
            let err = voter(dir.path(), key).router().unwrap_err().to_string();
            if err.contains("identity changed") {
                break;
            }
            assert!(err.contains("already in use"), "{err}");
            tokio::task::yield_now().await;
        }
    })
    .await?;
    Ok(())
}

#[tokio::test]
async fn shared_routes_never_report_a_different_nodes_status() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let key = test_key();
    let cfg = voter(&dir.path().join("member"), key);
    let routes = cfg.topology()?;
    let reader = ReplicaConfig {
        cluster_id: cfg.cluster_id,
        peers: cfg.peers.clone(),
        directory: dir.path().join("reader"),
        key,
        client_token: cfg.client_token.clone(),
        limits: Default::default(),
        databases: vec![],
    };
    let _voter = cfg.router_with_topology(&routes)?;
    let clone = routes.clone();
    let router = reader.router_with_topology(&clone)?;
    assert!(routes.status().is_err());
    drop(router);
    assert_eq!(clone.status()?.role, NodeRole::Voter);
    Ok(())
}

#[tokio::test]
async fn invalid_voting_sets_and_overlapping_archives_are_rejected() -> Result<()> {
    let root = tempfile::tempdir()?;
    let key = test_key();
    let peer_secret = Some(test_key());
    let cfg = || voter(root.path(), key);
    for address in ["http://elsewhere", "http://localhost:8080/invalid"] {
        assert!(
            Config {
                address: address.parse()?,
                ..cfg()
            }
            .router()
            .is_err()
        );
    }
    let peers = |n| -> Vec<reqwest::Url> {
        (0..n)
            .map(|i| format!("http://127.0.0.1:{}", 9000 + i).parse().unwrap())
            .collect()
    };
    for n in [0, 2, 4, 5] {
        assert!(
            Config {
                address: peers(1)[0].clone(),
                preferred: peers(1)[0].clone(),
                peers: peers(n),
                peer_secret,
                ..cfg()
            }
            .router()
            .is_err()
        );
    }
    let mut duplicate = peers(3);
    duplicate[0] = "http://LOCALHOST:80".parse()?;
    duplicate[1] = "http://localhost/".parse()?;
    assert!(
        Config {
            address: duplicate[0].clone(),
            preferred: duplicate[0].clone(),
            peers: duplicate,
            peer_secret,
            ..cfg()
        }
        .router()
        .unwrap_err()
        .to_string()
        .contains("distinct HTTP(S) origins")
    );
    let local = Arc::new(LocalFileSystem::new_with_prefix(root.path())?);
    for (disk, prefix) in [
        ("node", "node"),
        ("node", "node/archive"),
        ("node/disk", "node"),
    ] {
        let archive = Database::new_local(local.clone(), prefix.into(), key);
        assert!(
            Config {
                archive: Some(archive),
                ..voter(&root.path().join(disk), key)
            }
            .router()
            .unwrap_err()
            .to_string()
            .contains("overlaps")
        );
    }
    Ok(())
}

#[test]
fn topology_reload_rejects_invalid_replacements_atomically() -> Result<()> {
    use limebase::ha::{Endpoints, Topology};
    let urls = |port: u16| {
        format!("http://127.0.0.1:{port}")
            .parse::<reqwest::Url>()
            .unwrap()
    };
    let initial = Endpoints {
        voters: vec![urls(9001), urls(9002), urls(9003)],
        preferred: urls(9001),
        replicas: vec![urls(9004), urls(9005)],
    };
    let topology = Topology::new(initial.clone())?;
    let app = topology.clone();
    assert_eq!(app.next_replica(), Some(urls(9004)));
    assert_eq!(app.next_replica(), Some(urls(9005)));
    let update = |f: fn(&mut Endpoints)| {
        let mut invalid = initial.clone();
        f(&mut invalid);
        assert!(topology.reload(invalid).is_err());
        assert_eq!(app.current(), initial);
    };
    update(|e| e.voters.truncate(1));
    update(|e| e.voters.swap(1, 2));
    update(|e| std::mem::swap(&mut e.voters[2], &mut e.replicas[0]));
    update(|e| e.preferred = e.replicas[0].clone());
    update(|e| e.replicas.push(e.voters[0].clone()));
    update(|e| e.replicas.push(e.replicas[0].clone()));
    update(|e| e.voters[2].set_path("/wrong"));
    update(|e| e.replicas[0].set_query(Some("unexpected")));
    update(|e| e.voters[1].set_username("user").unwrap());
    let mut changed = initial.clone();
    assert!(changed.move_address(&urls(9001), urls(9004)).is_err());
    assert_eq!(changed, initial);
    // A route that now sorts last must still represent the first voter.
    changed.move_address(&urls(9001), urls(9999))?;
    assert_eq!(changed.preferred, urls(9999));
    assert_eq!(changed.voters[0], urls(9999));
    changed.replicas.clear();
    topology.reload(changed.clone())?;
    assert_eq!(app.current(), changed);
    assert_eq!(app.next_replica(), None);
    // A later reload cannot reuse the first voter's original URL for another voter.
    let mut reused = app.current();
    reused.move_address(&urls(9002), urls(9001))?;
    assert!(topology.reload(reused).is_err());
    assert_eq!(app.current(), changed);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn running_routers_follow_address_changes_and_transfer_leadership() -> Result<()> {
    use axum::{
        extract::Request,
        http::StatusCode,
        middleware::{self, Next},
    };
    use reqwest::{Client, Url};
    use std::{
        sync::atomic::{AtomicBool, Ordering},
        time::Duration,
    };
    use tokio::{
        net::TcpListener,
        time::{sleep, timeout},
    };

    async fn listen() -> Result<(TcpListener, Url)> {
        let socket = TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}/", socket.local_addr()?).parse()?;
        Ok((socket, url))
    }

    async fn wait_for(client: &Client, url: &Url, leader: &Url, min_commit: u64) -> Result<u64> {
        timeout(Duration::from_secs(30), async {
            loop {
                let status = client
                    .get(url.join("cluster/v1/raft/status")?)
                    .bearer_auth("clients")
                    .send()
                    .await?
                    .error_for_status()?
                    .json::<serde_json::Value>()
                    .await?;
                let commit = status["committed"].as_u64().unwrap();
                if status["leader"] == leader.as_str()
                    && commit >= min_commit
                    && (status["ready"] == true || status["replica_lag_entries"] == 0)
                {
                    return Ok(commit);
                }
                sleep(Duration::from_millis(25)).await;
            }
        })
        .await?
    }

    let dir = tempfile::tempdir()?;
    let key = test_key();
    let peer_secret = Some(test_key());
    let mut old = Vec::new();
    let mut new = Vec::new();
    let mut listeners = Vec::new();
    for _ in 0..3 {
        let (a, x) = listen().await?;
        let (b, y) = listen().await?;
        old.push(x);
        new.push(y);
        listeners.push((a, b));
    }
    let mut handles = Vec::new();
    let offline = Arc::new(AtomicBool::new(false));
    let written = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    for (i, (a, b)) in listeners.into_iter().enumerate() {
        let cfg = Config {
            address: old[i].clone(),
            preferred: old[0].clone(),
            peers: {
                let mut peers = old.clone();
                peers.rotate_left(i);
                peers
            },
            peer_secret,
            ..voter(&dir.path().join(format!("voter{i}")), key)
        };
        let handle = cfg.topology()?;
        let app = cfg
            .router_with_guard_and_topology(dir.path().join(format!("guard{i}")), true, &handle)
            .await?;
        handles.push(handle);
        // The same running router is served on two ports. Fail even pooled
        // connections to the original ports once the new routes are live.
        let down = offline.clone();
        let (committed, resume) = (written.clone(), release.clone());
        let original = app
            .clone()
            .layer(middleware::from_fn(move |req: Request, next: Next| {
                let down = down.clone();
                let (committed, resume) = (committed.clone(), resume.clone());
                async move {
                    if down.load(Ordering::SeqCst) {
                        return Err(StatusCode::SERVICE_UNAVAILABLE);
                    }
                    let write = req.method() == axum::http::Method::PUT;
                    let mut result = next.run(req).await;
                    if write {
                        committed.notify_one();
                        resume.notified().await;
                        result
                            .headers_mut()
                            .insert("x-old-route", "1".parse().unwrap());
                    }
                    Ok(result)
                }
            }));
        tokio::spawn(axum::serve(a, original).into_future());
        tokio::spawn(axum::serve(b, app).into_future());
    }

    let (socket, reader) = listen().await?;
    let base = voter(&dir.path().join("reader"), key);
    let cfg = ReplicaConfig {
        cluster_id: base.cluster_id,
        peers: old.clone(),
        directory: base.directory,
        key,
        client_token: base.client_token,
        limits: base.limits,
        databases: base.databases,
    };
    let handle = cfg.topology()?;
    let app = cfg.router_with_topology(&handle)?;
    tokio::spawn(axum::serve(socket, app).into_future());
    handles.push(handle);
    let client = Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(5))
        .build()?;
    wait_for(&client, &old[0], &old[0], 1).await?;
    wait_for(&client, &reader, &old[0], 1).await?;
    let leader = handles[0].status()?;
    assert_eq!(
        (leader.role, leader.state),
        (NodeRole::Voter, NodeState::Operating)
    );
    assert!(leader.is_leader);
    let follower = handles[3].status()?;
    assert_eq!(follower.role, NodeRole::ReadReplica);
    assert_eq!(follower.state, NodeState::Operating);
    assert!(!follower.is_leader);
    let put = |base: &Url, data: &'static str| {
        client
            .put(base.join("kv/jobs/item").unwrap())
            .bearer_auth("clients")
            .body(data)
            .send()
    };
    let mut next = handles[0].current();
    for (from, to) in old.iter().zip(&new) {
        next.move_address(from, to.clone())?;
    }
    next.replicas = vec![reader.clone()];
    // Switch addresses while a committed write is awaiting its reply.
    // The reader must return the original reply without repeating the PUT.
    let (first, changed) = tokio::join!(put(&reader, "before"), async {
        timeout(Duration::from_secs(5), written.notified()).await?;
        for handle in &handles {
            handle.reload(next.clone())?;
        }
        offline.store(true, Ordering::SeqCst);
        release.notify_one();
        anyhow::Ok(())
    });
    changed?;
    assert_eq!(first?.error_for_status()?.headers()["x-old-route"], "1");
    let endpoint = handles[0].next_replica().unwrap();
    put(&endpoint, "moved").await?.error_for_status()?;
    let commit = wait_for(&client, &new[0], &new[0], 2).await?;
    wait_for(&client, &reader, &new[0], commit).await?;

    next.preferred = new[1].clone();
    next.replicas.clear();
    for handle in &handles {
        handle.reload(next.clone())?;
    }
    assert!(handles[0].next_replica().is_none());
    wait_for(&client, &new[1], &new[1], commit).await?;
    wait_for(&client, &reader, &new[1], commit).await?;
    put(&new[2], "after").await?.error_for_status()?;
    let latest = wait_for(&client, &new[1], &new[1], commit + 1).await?;
    wait_for(&client, &reader, &new[1], latest).await?;
    assert_eq!(handles[0].status()?.role, NodeRole::Voter);
    assert!(!handles[0].status()?.is_leader);
    assert_eq!(handles[1].status()?.role, NodeRole::Voter);
    assert!(handles[1].status()?.is_leader);
    assert_eq!(handles[3].status()?.leader.as_ref(), Some(&new[1]));
    assert_eq!(handles[0].status()?.address.as_ref(), Some(&new[0]));
    let response = client
        .get(reader.join("kv/jobs-replica/item")?)
        .bearer_auth("clients")
        .send()
        .await?
        .error_for_status()?;
    assert_eq!(response.text().await?, "after");
    Ok(())
}

#[tokio::test]
async fn a_solo_journal_reopens_with_updated_routes_and_the_same_identity() -> Result<()> {
    let root = tempfile::tempdir()?;
    let key = test_key();
    let cfg = || voter(root.path(), key);
    let topology = cfg().topology()?;
    let router = cfg().router_with_topology(&topology)?;
    let mut latest = topology.current();
    latest.move_address(&latest.preferred.clone(), "http://127.0.0.1:9911".parse()?)?;
    topology.reload(latest.clone())?;
    drop(router);
    drop(topology);

    let restarted = cfg().topology()?;
    restarted.reload(latest.clone())?;
    let _router = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            match cfg().router_with_topology(&restarted) {
                Ok(router) => break Ok(router),
                Err(err) if err.to_string().contains("already in use") => {
                    tokio::task::yield_now().await
                }
                Err(err) => break Err(err),
            }
        }
    })
    .await??;
    assert_eq!(restarted.current(), latest);
    Ok(())
}
