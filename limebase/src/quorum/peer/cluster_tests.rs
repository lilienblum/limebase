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
