use super::*;
use axum::{
    Router,
    body::Bytes,
    http::{HeaderMap, StatusCode},
    routing::post,
};
use openraft::{Snapshot, Vote, testing::blank_ent};
use tokio::{net::TcpListener, sync::mpsc, time::timeout};

const GROUP: [u8; 32] = [7; 32];
const SECOND: Duration = Duration::from_secs(1);

fn factory(url: String) -> Result<Factory> {
    Ok(Factory::new(
        1,
        Arc::new(Network {
            retention: Default::default(),
            group: GROUP,
            urls: vec!["http://unused".into(), url, "http://third".into()],
            client: reqwest::Client::builder().no_proxy().build()?,
            token: "cluster-token".into(),
        }),
    ))
}

#[tokio::test]
async fn heartbeats_reach_a_peer_with_one_append_and_one_heartbeat_stalled() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}", listener.local_addr()?);
    let (seen, mut arrived) = mpsc::channel(3);
    let gate = Arc::new(Semaphore::new(0));
    let held = gate.clone();
    let server = Router::new().route(
        "/cluster/quorum/message",
        post(move |headers: HeaderMap, data: Bytes| {
            let (seen, held) = (seen.clone(), held.clone());
            async move {
                assert_eq!(headers["authorization"], "Bearer cluster-token");
                let (sender, body) = unpack(&data, GROUP, 2, 3).unwrap();
                let Rpc::Append(req) = postcard::from_bytes(body).unwrap() else {
                    panic!("expected append")
                };
                seen.send(req.vote.leader_id.term).await.unwrap();
                if req.vote.leader_id.term < 3 {
                    held.acquire().await.unwrap().forget();
                }
                let reply: StreamAppendResult<TypeConfig> = Ok(req.last_log_id());
                packet(GROUP, 2, sender, &reply).unwrap()
            }
        }),
    );
    let server = tokio::spawn(async move {
        axum::serve(listener, server).await.unwrap();
    });
    let mut factory = factory(url)?;
    let node = BasicNode::default();
    let mut workers = tokio::task::JoinSet::new();
    for term in 1..=3 {
        let mut peer = if term == 1 {
            factory.new_client(2, &node).await
        } else {
            factory.new_heartbeat_client(2, &node).await
        };
        workers.spawn(async move {
            let rpc = AppendEntriesRequest {
                vote: Vote::new_committed(term, 1),
                prev_log_id: None,
                leader_commit: None,
                entries: if term == 1 {
                    vec![blank_ent::<TypeConfig>(1, 1, 0)]
                } else {
                    vec![]
                },
            };
            let timeout = if term == 1 {
                Duration::from_millis(160)
            } else {
                10 * SECOND
            };
            peer.append_entries(rpc, RPCOption::new(timeout)).await
        });
        assert_eq!(timeout(SECOND, arrived.recv()).await?, Some(term));
    }
    // A nonempty append can legitimately take longer than a heartbeat period.
    tokio::time::sleep(Duration::from_millis(240)).await;
    gate.add_permits(2);
    while let Some(result) = workers.join_next().await {
        assert!(result??.is_ok());
    }
    server.abort();
    Ok(())
}

#[test]
fn authentication_envelope_rejects_wrong_group_target_and_sender() -> Result<()> {
    let data = packet(GROUP, 2, 1, &())?;
    assert!(unpack(&data, GROUP, 1, 3).is_ok());
    assert!(unpack(&data, [1; 32], 1, 3).is_err());
    assert!(unpack(&data, GROUP, 3, 3).is_err());
    for from in [0, 1, 4] {
        assert!(unpack(&packet(GROUP, from, 1, &())?, GROUP, 1, 3).is_err());
    }
    Ok(())
}

#[tokio::test]
async fn canceled_and_timed_out_snapshots_abort_unacknowledged_transfers() -> Result<()> {
    use std::{future::pending, io::Write};
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}", listener.local_addr()?);
    let (started, mut starts) = mpsc::channel(2);
    let (aborted, mut aborts) = mpsc::channel(2);
    let server = Router::new().route(
        "/cluster/quorum/message",
        post(move |data: Bytes| {
            let (started, aborted) = (started.clone(), aborted.clone());
            async move {
                let (_, body) = unpack(&data, GROUP, 2, 3).unwrap();
                match postcard::from_bytes(body).unwrap() {
                    Rpc::Start(_) => packet(GROUP, 2, 1, &()).unwrap(),
                    Rpc::Chunk(_) => {
                        started.send(()).await.unwrap();
                        pending().await
                    }
                    Rpc::Abort(id) => {
                        aborted.send(id).await.unwrap();
                        packet(GROUP, 2, 1, &()).unwrap()
                    }
                    _ => panic!("unexpected RPC"),
                }
            }
        }),
    );
    let server = tokio::spawn(async move {
        axum::serve(listener, server).await.unwrap();
    });
    let mut file = tempfile::tempfile()?;
    file.write_all(b"snapshot")?;
    let file = SnapshotFile::new(file);
    let peer = factory(url)?.new_client(2, &BasicNode::default()).await;
    for cancel_it in [true, false] {
        let mut sender = peer.clone();
        let (tx, rx) = tokio::sync::oneshot::channel();
        let snapshot = Snapshot {
            meta: Default::default(),
            snapshot: file.clone(),
        };
        let budget = if cancel_it {
            10 * SECOND
        } else {
            Duration::from_millis(400)
        };
        let task = tokio::spawn(async move {
            sender
                .full_snapshot(
                    Vote::new_committed(1, 1),
                    snapshot,
                    async move {
                        let _ = rx.await;
                        ReplicationClosed::new("test canceled")
                    },
                    RPCOption::new(budget),
                )
                .await
        });
        timeout(SECOND, starts.recv())
            .await?
            .context("sender did not upload")?;
        if cancel_it {
            tx.send(()).unwrap();
        }
        let err = timeout(SECOND, task).await??.unwrap_err();
        if cancel_it {
            assert!(matches!(err, StreamingError::Closed(_)));
        } else {
            assert!(matches!(err, StreamingError::Timeout(_)));
        }
        timeout(SECOND, aborts.recv())
            .await?
            .context("missing abort")?;
    }
    server.abort();
    Ok(())
}

#[tokio::test]
async fn multichunk_http_snapshot_returns_only_after_durable_install() -> Result<()> {
    use crate::quorum::{Command, Outcome, VoterDisk, snapshot::Writer};
    use openraft::{
        StoredMembership,
        type_config::alias::{MembershipOf, SnapshotMetaOf},
    };
    use std::collections::BTreeMap;

    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}", listener.local_addr()?);
    let dir = tempfile::tempdir()?;
    let urls = vec![
        url.clone(),
        "http://127.0.0.1:1".into(),
        "http://127.0.0.1:2".into(),
    ];
    let voter = VoterDisk::open(dir.path(), &url, urls, Uuid::new_v4(), true)?
        .join(
            "replication".into(),
            reqwest::Client::builder().no_proxy().build()?,
            20,
        )
        .await?;
    let network = voter.0.network.clone();
    let local = voter.node_id();
    let sender = if local == 1 { 2 } else { 1 };
    let remote = voter.clone();
    let server = Router::new().route(
        "/cluster/quorum/message",
        post(move |data: Bytes| {
            let remote = remote.clone();
            async move {
                assert!(data.len() < transfer::CHUNK_BYTES + 1000);
                remote
                    .receive(&data)
                    .await
                    .map_err(|err| (StatusCode::BAD_REQUEST, err.to_string()))
            }
        }),
    );
    let server = tokio::spawn(async move {
        axum::serve(listener, server).await.unwrap();
    });
    let mut peer = Factory::new(sender, network.clone())
        .new_snapshot_client(local, &BasicNode::new(&url))
        .await;
    let nodes: BTreeMap<_, _> = network
        .urls
        .iter()
        .enumerate()
        .map(|(i, url)| (i as u64 + 1, BasicNode::new(url)))
        .collect();
    let meta = SnapshotMetaOf::<TypeConfig> {
        last_log_id: Some(openraft::testing::log_id::<TypeConfig>(5, sender, 90)),
        last_membership: StoredMembership::new(
            Some(openraft::testing::log_id::<TypeConfig>(0, 0, 0)),
            MembershipOf::<TypeConfig>::new(vec![(1..=3).collect()], nodes)?,
        ),
    };
    let value = vec![23; transfer::CHUNK_BYTES * 2 + 15];
    let mut writer = Writer::new(network.group, &meta)?;
    writer.push("cart", 80, &value)?;
    peer.full_snapshot(
        Vote::new_committed(6, sender),
        Snapshot {
            meta,
            snapshot: writer.finish()?,
        },
        std::future::pending(),
        RPCOption::new(10 * SECOND),
    )
    .await?;
    let Outcome::Object(obj) = voter.0.disk.query(&Command::Get { key: "cart".into() })? else {
        anyhow::bail!("installed snapshot object missing")
    };
    assert_eq!((obj.version, obj.value), (80, value));
    server.abort();
    Ok(())
}
