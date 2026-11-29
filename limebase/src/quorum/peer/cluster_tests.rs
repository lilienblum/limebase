use super::*;
use crate::quorum::{Command, Condition, LocalRaft, Outcome, Quorum, VoterDisk};
use axum::{Router, body::Bytes, extract::State, http::StatusCode, routing::post};
use futures_util::TryStreamExt;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::{
    net::TcpListener,
    sync::Semaphore,
    task::JoinSet,
    time::{Duration, sleep, timeout},
};

const WAIT: Duration = Duration::from_secs(15);

struct SnapshotGate {
    transfers: AtomicUsize,
    chunks: AtomicUsize,
    resume: Semaphore,
}

struct Pair {
    offline: (String, TcpListener),
    leader: Quorum,
    follower: Quorum,
    tasks: JoinSet<std::io::Result<()>>,
    dir: tempfile::TempDir,
    generation: uuid::Uuid,
}

async fn serve(
    dir: &std::path::Path,
    url: &str,
    listener: TcpListener,
    roster: Vec<String>,
    generation: uuid::Uuid,
    tasks: &mut JoinSet<std::io::Result<()>>,
    gate: Option<Arc<SnapshotGate>>,
) -> Result<Quorum> {
    let disk = VoterDisk::open(
        &dir.join(listener.local_addr()?.port().to_string()),
        url,
        roster,
        generation,
        true,
    )?;
    serve_disk(disk, listener, tasks, gate).await
}

async fn serve_disk(
    disk: VoterDisk,
    listener: TcpListener,
    tasks: &mut JoinSet<std::io::Result<()>>,
    gate: Option<Arc<SnapshotGate>>,
) -> Result<Quorum> {
    let voter = disk
        .join(
            "cluster-token".into(),
            reqwest::Client::builder().no_proxy().build()?,
            0,
        )
        .await?;
    let api = Router::new()
        .route(
            "/cluster/quorum/message",
            post(move |State(q): State<Quorum>, body: Bytes| {
                let gate = gate.clone();
                async move {
                    if let Some(gate) = gate {
                        let (_, payload) = unpack(
                            &body,
                            q.0.network.group,
                            q.node_id(),
                            q.0.network.urls.len(),
                        )
                        .unwrap();
                        match postcard::from_bytes::<Rpc>(payload).unwrap() {
                            Rpc::Start(_) => {
                                gate.transfers.fetch_add(1, Ordering::Relaxed);
                            }
                            Rpc::Chunk(_) => {
                                gate.chunks.fetch_add(1, Ordering::Relaxed);
                                let _permit = gate.resume.acquire().await.unwrap();
                            }
                            _ => {}
                        }
                    }
                    q.receive(&body)
                        .await
                        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)
                }
            }),
        )
        .route(
            "/cluster/quorum/execute",
            post(|State(q): State<Quorum>, body: Bytes| async move {
                q.execute_rpc(&body)
                    .await
                    .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)
            }),
        )
        .route(
            "/cluster/quorum/replacement",
            post(
                |State(q): State<Quorum>,
                 axum::Json(request): axum::Json<crate::quorum::Replacement>| async move {
                    q.replace(&request)
                        .await
                        .map(|state| axum::Json((request.generation, request.new, state)))
                        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)
                },
            ),
        )
        .with_state(voter.clone());
    tasks.spawn(async move { axum::serve(listener, api).await });
    Ok(voter)
}

async fn pair() -> Result<Pair> {
    let dir = tempfile::tempdir()?;
    let generation = uuid::Uuid::new_v4();
    let mut listeners = Vec::new();
    for _ in 0..3 {
        let socket = TcpListener::bind("127.0.0.1:0").await?;
        listeners.push((format!("http://{}", socket.local_addr()?), socket));
    }
    listeners.sort_by(|a, b| a.0.cmp(&b.0));
    let roster = listeners
        .iter()
        .map(|(url, _)| url.clone())
        .collect::<Vec<_>>();
    let mut voters = Vec::new();
    let mut tasks = JoinSet::new();
    let offline = listeners.remove(0);
    for (url, listener) in listeners {
        voters.push(
            serve(
                dir.path(),
                &url,
                listener,
                roster.clone(),
                generation,
                &mut tasks,
                None,
            )
            .await?,
        );
    }
    let leader_index = timeout(WAIT, async {
        loop {
            if let Some(i) = voters
                .iter()
                .position(|voter| voter.leader_term().is_some())
                && voters[1 - i].leader_id() == Some(voters[i].node_id())
            {
                break i;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await?;
    let leader = voters.swap_remove(leader_index);
    Ok(Pair {
        offline,
        leader,
        follower: voters.pop().unwrap(),
        tasks,
        dir,
        generation,
    })
}

#[tokio::test]
async fn one_read_index_pins_all_object_reads_through_a_concurrent_write() -> Result<()> {
    let group = pair().await?;
    let leader = &group.leader;
    let key = "cart-total".to_owned();
    let get = Command::Get { key: key.clone() };
    let put = Command::Put {
        key,
        condition: Condition::Absent,
        value: vec![42],
    };
    leader
        .with_read_view(async {
            assert!(matches!(
                leader.execute(get.clone()).await.unwrap(),
                Outcome::Missing
            ));
            // A new task represents an independent client, outside the pinned read.
            let writer = leader.clone();
            let concurrent = put.clone();
            let reply = tokio::spawn(async move { writer.execute(concurrent).await })
                .await
                .unwrap()
                .unwrap();
            assert!(matches!(reply, Outcome::Stored(_)));
            assert!(matches!(
                leader.execute(get.clone()).await.unwrap(),
                Outcome::Missing
            ));
            assert!(leader.execute(put).await.is_err());
            Ok(())
        })
        .await?;
    assert!(matches!(leader.execute(get).await?, Outcome::Object(o) if o.value == [42]));
    Ok(())
}

#[tokio::test]
async fn two_fresh_voters_bootstrap_and_forward_without_the_first_voter() -> Result<()> {
    let group = pair().await?;
    let version = group
        .follower
        .execute(Command::Put {
            key: "receipt".into(),
            condition: Condition::Absent,
            value: b"paid".to_vec(),
        })
        .await?;
    let Outcome::Stored(version) = version else {
        panic!("expected a committed receipt")
    };
    let read = Command::Get {
        key: "receipt".into(),
    };
    let Outcome::Object(receipt) = group.leader.execute_local(read.clone()).await? else {
        panic!("committed receipt missing");
    };
    assert_eq!(
        (receipt.version, &receipt.value[..]),
        (version, &b"paid"[..])
    );

    group.follower.0.raft.try_shutdown().await?;
    assert!(group.leader.execute_local(read).await.is_err());
    Ok(())
}

async fn write_and_snapshot(leader: &LocalRaft, entries: u64) -> Result<u64> {
    let commands = (0..entries).map(|_| Command::Put {
        key: "counter".into(),
        value: vec![1],
        condition: Condition::Any,
    });
    let mut results = leader
        .client_write_many(
            commands.map(crate::quorum::LogCommand::Inline),
            Default::default(),
        )
        .await?;
    let mut last = None;
    while let Some(result) = results.try_next().await? {
        last = Some(result?.log_id);
    }
    let last = last.unwrap();
    leader.trigger().snapshot().await?;
    leader
        .wait(Some(WAIT))
        .snapshot(last, "new snapshot")
        .await?;
    Ok(last.index)
}

#[tokio::test]
async fn new_snapshot_preserves_suffix_while_an_older_transfer_is_in_flight() -> Result<()> {
    let Pair {
        offline: (url, listener),
        leader,
        mut tasks,
        dir,
        generation,
        ..
    } = pair().await?;
    leader
        .execute_local(Command::Put {
            key: "large".into(),
            condition: Condition::Any,
            value: vec![11; 512 * 1024],
        })
        .await?;
    let raft = &leader.0.raft;
    let old = write_and_snapshot(raft, 1500).await?;
    raft.wait(Some(WAIT))
        .metrics(
            |m| m.purged.is_some_and(|id| id.index > 10),
            "old history purged",
        )
        .await?;
    let gate = Arc::new(SnapshotGate {
        transfers: 0.into(),
        chunks: 0.into(),
        resume: Semaphore::new(0),
    });
    let lagging = serve(
        dir.path(),
        &url,
        listener,
        leader.0.network.urls.clone(),
        generation,
        &mut tasks,
        Some(gate.clone()),
    )
    .await?;
    timeout(WAIT, async {
        while gate.chunks.load(Ordering::Relaxed) == 0 {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    // The first chunk is still waiting to be acknowledged. A second snapshot
    // now covers both the old snapshot and this new batch of commits.
    let new = write_and_snapshot(raft, 1200).await?;
    raft.wait(Some(WAIT))
        .metrics(
            |m| m.purged.is_some_and(|id| id.index == old),
            "only purge through the active transfer",
        )
        .await?;
    gate.resume.add_permits(1);
    lagging
        .0
        .raft
        .wait(Some(WAIT))
        .applied_index_at_least(Some(new), "suffix replayed")
        .await?;
    assert_eq!(gate.transfers.load(Ordering::Relaxed), 1);
    raft.wait(Some(WAIT))
        .metrics(
            |m| m.purged.is_some_and(|id| id.index > old),
            "replay pin released",
        )
        .await?;
    Ok(())
}

#[tokio::test]
async fn lost_learner_can_be_replaced_without_reusing_its_disk_identity() -> Result<()> {
    use crate::quorum::{Replacement, ReplacementStatus};
    let Pair {
        offline: (url, listener),
        leader,
        follower,
        mut tasks,
        dir,
        generation,
    } = pair().await?;
    let abandoned = VoterDisk::open_with_id(
        &dir.path().join("abandoned"),
        &url,
        leader.0.network.urls.clone(),
        generation,
        true,
        Some(4),
    )?;
    let mut lost = Replacement {
        old: 1,
        new: 4,
        generation,
        incarnation: abandoned.incarnation(),
        promote: false,
    };
    leader.replace(&lost).await?;
    leader.replace(&lost).await?;
    let other_disk = Replacement {
        incarnation: Uuid::new_v4(),
        ..lost.clone()
    };
    assert!(leader.replace(&other_disk).await.is_err());
    lost.promote = true;
    assert_eq!(leader.replace(&lost).await?, ReplacementStatus::CatchingUp);
    assert!(
        leader
            .0
            .disk
            .applied_membership()
            .get_node(&lost.new)
            .is_some()
    );

    let disk = VoterDisk::open_with_id(
        dir.path(),
        &url,
        leader.0.network.urls.clone(),
        generation,
        true,
        Some(7),
    )?;
    let mut next = Replacement {
        new: 7,
        incarnation: disk.incarnation(),
        promote: false,
        ..lost.clone()
    };
    leader.replace(&next).await?;
    let replacement = serve_disk(disk, listener, &mut tasks, None).await?;
    next.promote = true;
    timeout(WAIT, async {
        while !matches!(leader.replace(&next).await, Ok(ReplacementStatus::Complete)) {
            sleep(Duration::from_millis(40)).await;
        }
    })
    .await?;
    assert_eq!(leader.voters(), vec![[2, 3, 7].into()]);
    assert_eq!(leader.replace(&lost).await?, ReplacementStatus::Superseded);
    assert!(follower.replace(&lost).await.is_err());
    // The old learner never received the winner's membership. Its worker can stop
    // only on a correlated terminal reply from the serving majority.
    let abandoned = abandoned
        .join(
            "cluster-token".into(),
            reqwest::Client::builder().no_proxy().build()?,
            0,
        )
        .await?;
    assert!(abandoned.voters().is_empty());
    timeout(WAIT, abandoned.finish_replacement(lost)).await??;
    let old_vote = Rpc::Vote(VoteRequest::new(openraft::Vote::new(9999, 1), None));
    let bytes = packet(leader.0.network.group, 1, leader.node_id(), &old_vote)?;
    assert!(
        leader
            .receive(&bytes)
            .await
            .unwrap_err()
            .to_string()
            .contains("retired")
    );
    assert!(leader.leader_term().is_some());

    leader.0.raft.try_shutdown().await?;
    let elected = timeout(WAIT, async {
        loop {
            if let Some(q) = [&replacement, &follower]
                .into_iter()
                .find(|q| q.leader_term().is_some())
            {
                break q;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await?;
    let receipt = elected
        .execute_local(Command::Put {
            key: "new-majority".into(),
            condition: Condition::Absent,
            value: vec![1],
        })
        .await?;
    assert!(matches!(receipt, Outcome::Stored(_)));
    Ok(())
}

#[tokio::test]
async fn replacement_resumes_after_leadership_changes_in_joint_consensus() -> Result<()> {
    use crate::quorum::{Replacement, ReplacementStatus};
    use std::collections::BTreeMap;
    let Pair {
        offline: (url, listener),
        leader,
        follower,
        mut tasks,
        dir,
        generation,
    } = pair().await?;
    let disk = VoterDisk::open_with_id(
        &dir.path().join("lost-candidate"),
        &url,
        leader.0.network.urls.clone(),
        generation,
        true,
        Some(4),
    )?;
    let mut change = Replacement {
        old: 1,
        new: 4,
        generation,
        incarnation: disk.incarnation(),
        promote: false,
    };
    leader.replace(&change).await?;
    let mut candidate_tasks = JoinSet::new();
    let candidate = serve_disk(disk, listener, &mut candidate_tasks, None).await?;
    change.promote = true;
    assert_eq!(
        leader.replace(&change).await?,
        ReplacementStatus::CatchingUp
    );
    let raft = &leader.0.raft;
    let prev = leader.0.disk.applied_membership();
    raft.wait(Some(WAIT))
        .replication(4, prev.log_id().map(|id| id.index), 0)
        .await?;

    // Commit just the first of the normal two membership records and interrupt
    // the driving process here. The new leader has to recover the pending intent.
    let target = [2, 3, 4].into();
    let nodes = prev
        .nodes()
        .map(|(&id, n)| (id, n.clone()))
        .collect::<BTreeMap<_, _>>();
    let joint = openraft::Membership::new(vec![prev.get_joint_config()[0].clone(), target], nodes)?;
    raft.append_membership(joint, openraft::EntryPayload::Blank, [])
        .await?;
    candidate.0.raft.try_shutdown().await?;
    candidate_tasks.shutdown().await;
    drop(candidate);
    raft.trigger().transfer_leader(follower.node_id()).await?;
    timeout(WAIT, async {
        while follower.leader_term().is_none() {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await?;
    // No call to replace() and no candidate disk. Only the surviving voters drive recovery.
    timeout(WAIT, async {
        while follower.voters() != vec![[2, 3, 4].into()] {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await?;
    // The next empty disk must install a snapshot containing the changed voter
    // roster and the permanent ID reservations before it can replay later commits.
    write_and_snapshot(&follower.0.raft, 1200).await?;
    follower
        .0
        .raft
        .wait(Some(WAIT))
        .metrics(
            |m| m.purged.is_some_and(|id| id.index > 10),
            "original membership history purged",
        )
        .await?;
    let next = VoterDisk::open_with_id(
        &dir.path().join("fresh-candidate"),
        &url,
        leader.0.network.urls.clone(),
        generation,
        true,
        Some(7),
    )?;
    let mut retry = Replacement {
        old: 4,
        new: 7,
        generation,
        incarnation: next.incarnation(),
        promote: false,
    };
    follower.replace(&retry).await?;
    let socket = TcpListener::bind(url.trim_start_matches("http://")).await?;
    let recovered = serve_disk(next, socket, &mut tasks, None).await?;
    retry.promote = true;
    timeout(WAIT, async {
        while !matches!(
            follower.replace(&retry).await,
            Ok(ReplacementStatus::Complete)
        ) {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await?;
    timeout(WAIT, async {
        while recovered.voters() != vec![[2, 3, 7].into()] {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await?;
    let Outcome::Object(bound) = recovered.0.disk.query(&Command::Get {
        key: "!voter/4".into(),
    })?
    else {
        panic!("new voter lost the retired disk reservation during snapshot installation")
    };
    assert_eq!(bound.value, change.incarnation.as_bytes());
    Ok(())
}
