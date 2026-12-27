use super::*;
use axum::{
    body::{Body, to_bytes},
    extract::Request,
    middleware::{self, Next},
    response::{IntoResponse, Response},
};
use raft::prelude::{EntryType, Message};
use reqwest::{Client, Url};
use std::{net::TcpListener, sync::atomic::AtomicBool};
use tokio::time::{sleep, timeout};

#[derive(Default)]
struct Network {
    isolate: AtomicU64,
    hold_leave: AtomicBool,
}

async fn gate(network: Arc<Network>, request: Request, next: Next) -> Response {
    if request.uri().path() != "/cluster/v1/raft/step" {
        return next.run(request).await;
    }
    let (parts, body) = request.into_parts();
    // Cutting a route may reset an HTTP/2 stream while its body is in flight.
    let Ok(buf) = to_bytes(body, 36 * 1024 * 1024).await else {
        return axum::http::StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let msg = Message::parse_from_bytes(&buf).unwrap();
    let blocked = network.isolate.load(Ordering::SeqCst);
    let leave = network.hold_leave.load(Ordering::SeqCst)
        && msg.entries.iter().any(|e| {
            e.get_entry_type() == EntryType::EntryConfChangeV2
                && ConfChangeV2::parse_from_bytes(&e.data)
                    .unwrap()
                    .leave_joint()
        });
    if leave || blocked & ((1 << msg.from) | (1 << msg.to)) != 0 {
        return axum::http::StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    next.run(Request::from_parts(parts, Body::from(buf))).await
}

#[tokio::test]
async fn delayed_backup_cannot_replace_the_writer_after_an_election() -> Result<()> {
    let cluster = Cluster::new(1)?;
    let mut cfg = cluster.config(1);
    cfg.peer_secret = None;
    let topology = cfg.topology()?;
    let _router = cfg.router_with_topology(&topology)?;
    let node = topology.local_node()?;
    let mut status = node.group.status.clone();
    let old = timeout(Duration::from_secs(10), status.wait_for(|s| s.ready))
        .await??
        .term;
    node.group.events.try_send(Event::Retire(old)).unwrap();
    let term = timeout(
        Duration::from_secs(10),
        status.wait_for(|s| s.ready && s.term > old),
    )
    .await??
    .term;
    let name = "shop".parse()?;
    let current = node.mount(&name, false, term).await?;
    // The scheduler captured its term before iterating the due stores.
    assert!(node.mount(&name, false, old).await.is_err());
    let next = node.mount(&name, false, term).await?;
    assert!(Arc::ptr_eq(
        current.db.native_primary.as_ref().unwrap(),
        next.db.native_primary.as_ref().unwrap()
    ));
    Ok(())
}

struct Cluster {
    dir: tempfile::TempDir,
    sockets: Vec<TcpListener>,
    peers: Vec<Url>,
    secret: [u8; 32],
    key: [u8; 32],
    id: Uuid,
    network: Arc<Network>,
    archive: Option<Database>,
}

impl Cluster {
    fn new(n: usize) -> Result<Self> {
        let mut sockets = vec![];
        let mut peers = vec![];
        for _ in 0..n {
            let listener = TcpListener::bind("127.0.0.1:0")?;
            listener.set_nonblocking(true)?;
            peers.push(format!("http://{}/", listener.local_addr()?).parse()?);
            sockets.push(listener);
        }
        // Keep the fault injector's per-machine socket labels aligned with the
        // canonical internal slots. Hosts below supply different input orders.
        let mut pairs: Vec<_> = peers.into_iter().zip(sockets).collect();
        pairs.sort_unstable_by(|a, b| Url::cmp(&a.0, &b.0));
        let (peers, sockets) = pairs.into_iter().unzip();
        Ok(Self {
            dir: tempfile::tempdir()?,
            sockets,
            peers,
            secret: crate::tests::test_key(),
            key: crate::tests::test_key(),
            id: Uuid::new_v4(),
            network: Default::default(),
            archive: None,
        })
    }

    fn origins(&self, ids: &[u64]) -> Vec<Url> {
        ids.iter()
            .map(|id| self.peers[*id as usize - 1].clone())
            .collect()
    }

    fn config(&self, id: u64) -> Config {
        let mut peers = self.peers.clone();
        peers.rotate_left((id - 1) as usize);
        Config {
            cluster_id: self.id,
            address: self.peers[id as usize - 1].clone(),
            peers,
            preferred: self.peers[0].clone(),
            directory: self.dir.path().join(id.to_string()),
            key: self.key,
            peer_secret: Some(self.secret),
            client_token: "membership-test".into(),
            archive: self.archive.clone(),
            interval: None,
            prune: false,
            limits: Default::default(),
            databases: vec![],
        }
    }

    async fn start(&self, initial: &[u64], initialize: bool) -> Result<Vec<Membership>> {
        self.start_with(initial, initialize, true).await
    }

    async fn start_with(
        &self,
        initial: &[u64],
        initialize: bool,
        guarded: bool,
    ) -> Result<Vec<Membership>> {
        let initial = self.origins(initial);
        let mut members = vec![];
        for (i, listener) in self.sockets.iter().enumerate() {
            let cfg = self.config(i as u64 + 1);
            let routes = cfg.topology()?;
            let guard = self.dir.path().join(format!("guard{i}"));
            let (router, handle) = if guarded {
                cfg.router_with_guard_and_membership(guard, initialize, &routes, &initial)
                    .await?
            } else {
                cfg.router_with_membership(&routes, &initial, initialize)?
            };
            let network = self.network.clone();
            let router = router.layer(middleware::from_fn(move |request, next| {
                gate(network.clone(), request, next)
            }));
            let socket = tokio::net::TcpListener::from_std(listener.try_clone()?)?;
            tokio::spawn(axum::serve(socket, router).into_future());
            members.push(handle);
        }
        Ok(members)
    }

    async fn put(&self, id: usize, value: &str) -> Result<()> {
        let client = Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(5))
            .build()?;
        client
            .put(self.peers[id - 1].join("kv/jobs/k")?)
            .bearer_auth("membership-test")
            .body(value.to_owned())
            .send()
            .await?
            .error_for_status()?;
        Ok(())
    }
    async fn read(&self, id: usize) -> Result<String> {
        Ok(Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(5))
            .build()?
            .get(self.peers[id - 1].join("kv/jobs-replica/k")?)
            .bearer_auth("membership-test")
            .send()
            .await?
            .error_for_status()?
            .text()
            .await?)
    }
}

async fn wait(members: &[Membership], check: impl Fn(&[Status]) -> bool) {
    for _ in 0..500 {
        let states = members
            .iter()
            .map(|m| *m.status.borrow())
            .collect::<Vec<_>>();
        if check(&states) {
            return;
        }
        sleep(Duration::from_millis(25)).await;
    }
    panic!(
        "membership did not settle: {:?}",
        members
            .iter()
            .map(|m| {
                let s = *m.status.borrow();
                (s.id, s.leader, s.term, s.committed, s.membership, s.matched)
            })
            .collect::<Vec<_>>()
    );
}
async fn settled(members: &[Membership], voters: &[u64]) -> usize {
    wait(members, |s| {
        s.iter().any(|m| m.ready)
            && s.iter().all(|m| {
                m.membership
                    .is_some_and(|c| c.voters() == voters && c.outgoing().is_none())
                    && m.leader != 0
                    && m.leader == s[0].leader
                    && m.committed == s[0].committed
            })
    })
    .await;
    members[0].status.borrow().leader as usize
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn promote_swap_demote_and_enforce_quorums() -> Result<()> {
    let cluster = Cluster::new(4)?;
    let members = cluster.start(&[1], true).await?;
    assert_eq!(settled(&members, &[1]).await, 1);
    assert_eq!(members[0].status().role, NodeRole::Voter);
    assert!(members[0].status().is_leader);
    assert_eq!(members[1].status().role, NodeRole::Learner);
    cluster.put(4, "first").await?;
    for invalid in [&[1, 2][..], &[2, 1, 2], &[]] {
        assert!(
            members[0]
                .reload(0, &cluster.origins(invalid))
                .await
                .is_err()
        );
    }
    assert!(
        members[0]
            .reload(0, &["http://unlisted".parse()?])
            .await
            .is_err()
    );
    assert!(members[1].reload(0, &cluster.peers[..3]).await.is_err());
    // A previously caught-up learner cannot be promoted on stale progress.
    cluster.network.isolate.store(1 << 3, Ordering::SeqCst);
    assert!(
        timeout(
            Duration::from_millis(600),
            members[0].reload(0, &cluster.origins(&[1, 2, 3]))
        )
        .await
        .is_err()
    );
    assert_eq!(members[0].current()?.revision, 0);
    cluster.network.isolate.store(0, Ordering::SeqCst);
    let first = members[0].reload(0, &cluster.origins(&[1, 2, 3])).await?;
    assert_eq!(settled(&members, &[1, 2, 3]).await, 1);
    assert_eq!(members[0].learners()?, cluster.origins(&[4]));
    let follower = members[1].status();
    assert_eq!(follower.role, NodeRole::Voter);
    assert_eq!(follower.state, NodeState::Operating);
    assert!(!follower.is_leader);
    assert!(members[0].reload(0, &cluster.origins(&[1])).await.is_err());
    // A learner plus one surviving voter cannot authorize a downgrade.
    cluster
        .network
        .isolate
        .store((1 << 2) | (1 << 3), Ordering::SeqCst);
    wait(&members, |s| !s[0].ready).await;
    assert!(
        members[0]
            .reload(first.revision, &cluster.origins(&[1]))
            .await
            .is_err()
    );
    assert!(cluster.put(1, "minority").await.is_err());
    cluster.network.isolate.store(0, Ordering::SeqCst);
    let leader = settled(&members, &[1, 2, 3]).await;
    assert_eq!(cluster.read(leader).await?, "first");
    let next = members[leader - 1]
        .reload(first.revision, &cluster.origins(&[2, 3, 4]))
        .await?;
    let leader = settled(&members, &[2, 3, 4]).await;
    assert_ne!(leader, 1);
    assert_eq!(members[0].learners()?, cluster.origins(&[1]));
    assert_eq!(members[0].status().role, NodeRole::Learner);
    assert!(!members[0].status().is_leader);
    cluster.put(1, "demoted").await?;
    let target = if leader == 4 { 2 } else { 4 };
    members[leader - 1]
        .reload(next.revision, &cluster.origins(&[target]))
        .await?;
    assert_eq!(settled(&members, &[target]).await, target as usize);
    assert_eq!(cluster.read(1).await?, "demoted");
    cluster.network.isolate.store(1 << target, Ordering::SeqCst);
    cluster.put(target as usize, "solo").await?;
    sleep(Duration::from_secs(2)).await;
    assert!(
        members
            .iter()
            .enumerate()
            .all(|(i, m)| m.status.borrow().ready == (i + 1 == target as usize))
    );
    Ok(())
}

fn run<T>(cluster: &Cluster, f: impl Future<Output = Result<T>>) -> Result<T> {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()?;
    let result = rt.block_on(f);
    drop(rt);
    // The Raft worker is a dedicated thread. Wait for its last background
    // journal operation and directory lock before reopening the same volume.
    for id in 1..=cluster.sockets.len() {
        let file = std::fs::File::open(cluster.dir.path().join(id.to_string()).join(".raft.lock"))?;
        let start = std::time::Instant::now();
        while file.try_lock().is_err() {
            ensure!(
                start.elapsed() < Duration::from_secs(5),
                "worker failed to stop"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
    }
    result
}

#[test]
fn restart_in_joint_state_then_restart_past_trim_and_rebuild() -> Result<()> {
    let cluster = Cluster::new(3)?;
    cluster.network.hold_leave.store(true, Ordering::SeqCst);
    run(&cluster, async {
        let nodes = cluster.start(&[1], true).await?;
        settled(&nodes, &[1]).await;
        cluster.put(1, "before").await?;
        let control = nodes[0].clone();
        let voters = cluster.peers.clone();
        let change = tokio::spawn(async move { control.reload(0, &voters).await });
        wait(&nodes, |s| {
            s.iter()
                .all(|m| m.membership.is_some_and(|c| c.outgoing() == Some(&[1][..])))
        })
        .await;
        assert!(!change.is_finished());
        // The old quorum alone cannot commit the leave entry or a user write.
        cluster.network.isolate.store(1 << 1, Ordering::SeqCst);
        wait(&nodes, |s| !s[0].ready).await;
        assert!(cluster.put(1, "unconfirmed").await.is_err());
        Ok(())
    })?;

    cluster.network.hold_leave.store(false, Ordering::SeqCst);
    cluster.network.isolate.store(0, Ordering::SeqCst);
    let stable = run(&cluster, async {
        let nodes = cluster.start(&[1], false).await?;
        let leader = settled(&nodes, &[1, 2, 3]).await;
        assert_eq!(cluster.read(leader).await?, "before");
        let stable = nodes[leader - 1].current()?;
        for i in 0..80 {
            cluster.put(leader, &i.to_string()).await?;
        }
        settled(&nodes, &[1, 2, 3]).await;
        Ok(stable)
    })?;

    let path = cluster.config(1).directory.join("raft.sqlite");
    let floor: u64 = crate::ha::journal_db::Connection::read(&path)?.query_row(
        "SELECT floor FROM state",
        [],
        |r| r.get(0),
    )?;
    assert!(floor > stable.revision);
    // Exercise a real guarded rebuild from a compacted journal. Quarantine
    // the former volume instead of modifying it.
    std::fs::rename(cluster.config(3).directory, cluster.dir.path().join("lost"))?;
    run(&cluster, async {
        let nodes = timeout(Duration::from_secs(30), cluster.start(&[1], false)).await??;
        settled(&nodes, &[1, 2, 3]).await;
        for node in &nodes {
            assert_eq!(node.current()?, stable);
        }
        assert_eq!(cluster.read(3).await?, "79");
        Ok(())
    })
}

#[test]
fn concurrent_replacements_cannot_reactivate_the_old_single_voter() -> Result<()> {
    let cluster = Cluster::new(3)?;
    let stable = run(&cluster, async {
        let routes = cluster.config(1).topology()?;
        assert!(
            cluster
                .config(1)
                .router_with_membership(&routes, &cluster.origins(&[1]), false)
                .is_err()
        );
        let nodes = cluster.start_with(&[1], true, false).await?;
        settled(&nodes, &[1]).await;
        cluster.put(1, "original").await?;
        let (left, right) = tokio::join!(
            nodes[0].reload(0, &cluster.peers[1..2]),
            nodes[0].reload(0, &cluster.peers[2..3])
        );
        assert_ne!(left.is_ok(), right.is_ok(), "{left:?} {right:?}");
        let next = left.or(right)?;
        let leader = settled(
            &nodes,
            &topology::resolve_voters(&cluster.peers, next.voters())?,
        )
        .await;
        assert_ne!(leader, 1);
        assert_eq!(cluster.read(leader).await?, "original");
        cluster.put(1, "moved").await?;
        settled(
            &nodes,
            &topology::resolve_voters(&cluster.peers, next.voters())?,
        )
        .await;
        Ok(next)
    })?;
    run(&cluster, async {
        let routes = cluster.config(1).topology()?;
        assert!(
            cluster
                .config(1)
                .router_with_membership(&routes, &cluster.origins(&[1]), true)
                .is_err()
        );
        assert!(
            cluster
                .config(1)
                .router_with_membership(&routes, &cluster.origins(&[2]), false)
                .is_err()
        );
        // The old sole voter must still be a learner when booted in isolation.
        cluster.network.isolate.store(1 << 1, Ordering::SeqCst);
        let nodes = cluster.start_with(&[1], false, false).await?;
        let votes = topology::resolve_voters(&cluster.peers, stable.voters())?;
        wait(&nodes, |s| s[votes[0] as usize - 1].ready).await;
        assert_eq!(nodes[0].current()?, stable);
        assert!(!nodes[0].status.borrow().ready);
        assert!(cluster.put(1, "fork").await.is_err());
        cluster.network.isolate.store(0, Ordering::SeqCst);
        let leader = settled(&nodes, &votes).await;
        assert_eq!(cluster.read(leader).await?, "moved");
        nodes[leader - 1]
            .reload(stable.revision, &cluster.origins(&[1, 2, 3]))
            .await?;
        settled(&nodes, &[1, 2, 3]).await;
        Ok(())
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reader_and_sql_recovery_follow_a_new_single_voter() -> Result<()> {
    use crate::cluster::DatabaseName;
    use serde_json::{Value, json};
    let mut cluster = Cluster::new(4)?;
    let store = Arc::new(object_store::memory::InMemory::new());
    let root = Database::new(store.clone(), "archive".into(), cluster.key);
    let name: DatabaseName = "shop".parse()?;
    let archive = Database::new(
        store,
        name.storage_prefix(root.storage_prefix()),
        cluster.key,
    );
    cluster.archive = Some(root);
    let nodes = cluster.start(&[1, 2, 3], true).await?;
    let leader = settled(&nodes, &[1, 2, 3]).await;
    let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let origin: Url = format!("http://{}/", socket.local_addr()?).parse()?;
    let auth = "membership-test";
    let reader = ReplicaConfig {
        cluster_id: cluster.id,
        peers: cluster.peers.clone(),
        key: cluster.key,
        directory: cluster.dir.path().join("independent"),
        client_token: auth.into(),
        limits: Default::default(),
        databases: vec![],
    }
    .router()?;
    tokio::spawn(axum::serve(socket, reader).into_future());
    let client = Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(10))
        .build()?;
    let wait_reader = async |id: usize, floor: u64| -> Result<()> {
        timeout(Duration::from_secs(15), async {
            loop {
                let s = client
                    .get(origin.join("cluster/v1/raft/status")?)
                    .bearer_auth(auth)
                    .send()
                    .await?
                    .error_for_status()?
                    .json::<Value>()
                    .await?;
                if s["leader"] == cluster.peers[id - 1].as_str()
                    && s["committed"].as_u64().unwrap() >= floor
                    && s["replica_lag_entries"] == 0
                {
                    assert_eq!(s["role"], "read-replica");
                    return anyhow::Ok(());
                }
                sleep(Duration::from_millis(40)).await;
            }
        })
        .await?
    };
    let sql = async |db: &str, stmt: &str| -> Result<Value> {
        let result = client
            .post(origin.join(&format!("sql/{db}/v1/pipeline"))?)
            .bearer_auth(auth)
            .json(&json!({"requests":[{"type":"execute","stmt":{"sql":stmt}},{"type":"close"}]}))
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?;
        ensure!(result["results"][0]["type"] == "ok", "sql failed: {result}");
        Ok(result["results"][0]["response"]["result"].clone())
    };
    let point = async || -> Result<u64> {
        client
            .post(origin.join("sql/shop/cluster/v1/backup")?)
            .bearer_auth(auth)
            .send()
            .await?
            .error_for_status()?;
        archive.latest_recovery_time().await
    };
    wait_reader(leader, 1).await?;
    sql("shop", "CREATE TABLE ledger AS SELECT 1 AS amount").await?;
    let first = point().await?;
    // Move every vote to a machine that began as a learner.
    nodes[leader - 1].reload(0, &cluster.origins(&[4])).await?;
    assert_eq!(settled(&nodes, &[4]).await, 4);
    wait_reader(4, nodes[3].current()?.revision).await?;
    sql("shop", "UPDATE ledger SET amount=2").await?;
    let second = point().await?;
    assert!(second > first);
    let commit = nodes[3].status.borrow().committed;
    wait_reader(4, commit).await?;
    let query = "SELECT amount FROM ledger";
    assert_eq!(
        sql("shop-replica", query).await?["rows"][0][0]["value"],
        "2"
    );
    for (stamp, expected) in [(first, 1_i64), (second, 2)] {
        let dest = cluster.dir.path().join(format!("restore-{stamp}"));
        let db = archive.restore_at(&dest, stamp).await?;
        let row = db.query(query, ()).await?.next().await?.unwrap();
        assert_eq!(row.get::<i64>(0)?, expected);
    }
    Ok(())
}

#[test]
fn restart_with_all_original_voters_pending_demotion() -> Result<()> {
    let cluster = Cluster::new(4)?;
    let initial = &[1, 2, 3];
    cluster.network.hold_leave.store(true, Ordering::SeqCst);
    run(&cluster, async {
        let nodes = cluster.start(initial, true).await?;
        let leader = settled(&nodes, initial).await;
        cluster.put(leader, "before shrink").await?;
        let handle = nodes[leader - 1].clone();
        let voters = cluster.origins(&[4]);
        let task = tokio::spawn(async move { handle.reload(0, &voters).await });
        wait(&nodes, |s| {
            s[3].ready
                && s.iter().all(|m| {
                    m.membership
                        .is_some_and(|c| c.outgoing() == Some(initial.as_slice()))
                })
        })
        .await;
        assert!(!task.is_finished());
        assert!(nodes[3].learners()?.is_empty());
        Ok(())
    })?;
    // The new voter can reach its own majority but lacks the old one.
    cluster.network.isolate.store(1 << 4, Ordering::SeqCst);
    cluster.network.hold_leave.store(false, Ordering::SeqCst);
    run(&cluster, async {
        let nodes = cluster.start(initial, false).await?;
        sleep(Duration::from_secs(2)).await;
        assert!(nodes.iter().all(|node| !node.status.borrow().ready));
        assert!(cluster.put(4, "fork").await.is_err());
        cluster.network.isolate.store(0, Ordering::SeqCst);
        assert_eq!(settled(&nodes, &[4]).await, 4);
        assert_eq!(nodes[3].learners()?, cluster.origins(&[1, 2, 3]));
        assert_eq!(cluster.read(4).await?, "before shrink");
        Ok(())
    })
}
