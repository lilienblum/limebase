use super::{
    Authority, Command, Event, MAILBOX, Network, Outcome, Reply, disk::Disk, peer, snapshot,
};
use anyhow::{Result, anyhow, ensure};

use raft::{
    Config, RawNode, SnapshotStatus, StateRole,
    eraftpb::{Message, MessageType},
};
use std::{
    collections::HashMap,
    sync::{Arc, atomic::Ordering},
    time::Duration,
};
use tokio::{sync::mpsc, task::JoinHandle};
use uuid::Uuid;

const TICK: Duration = Duration::from_millis(80);
const ELECTION_TICKS: usize = 10;

// Keep the normal randomized window for the first choice. Spread later
// choices (and unlisted voters) across at most two additional windows.
// Pre-vote, log freshness, quorum checks and heartbeat timing stay identical.
pub(crate) fn campaign_delay_ticks(rank: usize, ranked: usize) -> usize {
    rank * (2 * ELECTION_TICKS) / ranked.max(2)
}

pub(super) const MAX_OBJECT: usize = 32 * 1024 * 1024;
type Pending = HashMap<Uuid, (Option<Command>, Reply)>;

pub(super) fn start(
    id: u64,
    disk: Disk,
    mut events: mpsc::Receiver<Event>,
    feedback: mpsc::WeakSender<Event>,
    authority: Arc<Authority>,
    network: Arc<Network>,
    campaign_delay_ticks: usize,
) -> Result<JoinHandle<()>> {
    let config = Config {
        id,
        applied: disk.applied()?,
        heartbeat_tick: 2,
        election_tick: ELECTION_TICKS,
        min_election_tick: ELECTION_TICKS + campaign_delay_ticks,
        max_election_tick: 2 * ELECTION_TICKS + campaign_delay_ticks,
        max_size_per_msg: 512 * 1024,
        max_inflight_msgs: 16,
        max_uncommitted_size: 2 * MAX_OBJECT as u64,
        max_committed_size_per_ready: 2 * MAX_OBJECT as u64,
        check_quorum: true,
        pre_vote: true,
        ..Default::default()
    };
    let raw = RawNode::new(
        &config,
        disk.clone(),
        &slog::Logger::root(slog::Discard, slog::o!()),
    )?;
    let mut peers = Vec::new();
    for (i, url) in network.urls.iter().enumerate() {
        let (tx, rx) = peer::channel();
        peers.push(tx);
        if i as u64 + 1 != id {
            tokio::spawn(rx.send(
                network.clone(),
                format!("{url}/cluster/quorum/message"),
                feedback.clone(),
                i as u64 + 1,
            ));
        }
    }
    let mut state = Driver {
        raw,
        disk,
        peers,
        pending: HashMap::new(),
        reads: Vec::new(),
        authority,
    };
    Ok(tokio::spawn(async move {
        let mut tick = tokio::time::interval(TICK);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let run = async {
            loop {
                tokio::select! {
                    _ = tick.tick() => {
                        state.raw.tick();
                        state.pending.retain(|_, (_, tx)| !tx.is_closed());
                    }
                    event = events.recv() => {
                        let Some(event) = event else { return Ok::<_, anyhow::Error>(()); };
                        state.event(event)?;
                        for _ in 1..32 {
                            let Ok(event) = events.try_recv() else { break };
                            state.event(event)?;
                        }
                    }
                }
                state.ready()?;
            }
        }
        .await;

        if let Err(error) = run {
            eprintln!("quorum stopped on node {id}: {error:#}");
        }
    }))
}

struct Driver {
    raw: RawNode<Disk>,
    disk: Disk,
    peers: Vec<peer::Sender>,
    pending: Pending,
    reads: Vec<(u64, Uuid)>,
    authority: Arc<Authority>,
}

impl Drop for Driver {
    fn drop(&mut self) {
        self.authority.local_term.store(0, Ordering::Release);
        self.authority.leader_id.store(0, Ordering::Release);
    }
}

impl Driver {
    fn event(&mut self, event: Event) -> Result<()> {
        match event {
            Event::Peer(msg) => {
                let peer = msg.from;
                let appended = msg.get_msg_type() == MessageType::MsgAppendResponse && !msg.reject;
                self.raw.step(msg)?;
                if appended
                    && self.raw.raft.state == StateRole::Leader
                    && let Some(progress) = self.raw.raft.prs().get(peer)
                {
                    self.disk.matched(peer, progress.matched);
                }
            }
            Event::Install(msg, spool) => {
                self.disk.install(Some(spool));
                self.raw.step(msg)?;
                // Finish (or reject) this snapshot before allowing another sender to replace its spool.
                self.ready()?;
                self.disk.install(None);
            }
            Event::Unreachable(id) => self.raw.report_unreachable(id),
            Event::Snapshot(id, ok) => self.raw.report_snapshot(
                id,
                if ok {
                    SnapshotStatus::Finish
                } else {
                    SnapshotStatus::Failure
                },
            ),
            Event::Client(id, command, tx) => {
                if self.raw.raft.state != StateRole::Leader || self.pending.len() >= MAILBOX {
                    let _ = tx.send(Err(anyhow!("quorum leader unavailable or busy")));
                    return Ok(());
                }
                match command {
                    Command::Get { .. } | Command::List { .. } | Command::ReadPart { .. } => {
                        self.raw.read_index(id.as_bytes().to_vec());
                        self.pending.insert(id, (Some(command), tx));
                    }
                    _ => {
                        let proposed = postcard::to_allocvec(&(id, command))?;
                        match self.raw.propose(Vec::new(), proposed) {
                            Ok(()) => {
                                self.pending.insert(id, (None, tx));
                            }
                            Err(error) => {
                                let _ = tx.send(Err(error.into()));
                            }
                        }
                    }
                }
            }
        }
        Ok(())
    }

    fn dispatch(&mut self, messages: Vec<Message>) {
        for msg in messages {
            let id = msg.to;
            let snapshot = msg.get_msg_type() == MessageType::MsgSnapshot;
            if snapshot::queued(msg, &self.disk)
                .ok()
                .is_none_or(|m| !self.peers[id as usize - 1].enqueue(m))
            {
                self.raw.report_unreachable(id);
                if snapshot {
                    self.raw.report_snapshot(id, SnapshotStatus::Failure);
                }
            }
        }
    }

    fn complete(&mut self, results: Vec<(Uuid, Outcome)>) {
        for (id, out) in results {
            if let Some((_, tx)) = self.pending.remove(&id) {
                let _ = tx.send(Ok(out));
            }
        }
    }

    fn ready(&mut self) -> Result<()> {
        while self.raw.has_ready() {
            let mut rd = self.raw.ready();
            // raft-rs only exposes non-persistence-dependent messages here. In
            // particular this allows leader disk I/O to overlap follower replication.
            self.dispatch(rd.take_messages());
            self.disk.persist(rd.entries(), rd.hs(), rd.snapshot())?;
            self.dispatch(rd.take_persisted_messages());
            let completed = self.disk.apply(&rd.take_committed_entries(), None)?;
            self.complete(completed);
            for read in rd.take_read_states() {
                self.reads
                    .push((read.index, Uuid::from_slice(&read.request_ctx)?));
            }
            let mut light = self.raw.advance(rd);
            self.dispatch(light.take_messages());
            let completed = self
                .disk
                .apply(&light.take_committed_entries(), light.commit_index())?;
            self.complete(completed);
            self.raw.advance_apply();
        }
        let current = self.raw.raft.leader_id;
        ensure!(current <= self.peers.len() as u64, "unknown raft leader");
        self.authority.leader_id.store(current, Ordering::Release);
        self.authority.local_term.store(
            if self.raw.raft.state == StateRole::Leader {
                self.raw.raft.term
            } else {
                0
            },
            Ordering::Release,
        );
        if self.raw.raft.state != StateRole::Leader {
            for (_, (_, tx)) in self.pending.drain() {
                let _ = tx.send(Err(anyhow!("quorum leadership changed")));
            }
            self.reads.clear();
        } else if !self.reads.is_empty() {
            let applied = self.disk.applied()?;
            let mut waiting = Vec::new();
            for (index, id) in self.reads.drain(..) {
                if index > applied {
                    if self.pending.contains_key(&id) {
                        waiting.push((index, id));
                    }
                } else if let Some((Some(cmd), tx)) = self.pending.remove(&id) {
                    let _ = tx.send(self.disk.query(&cmd));
                }
            }
            self.reads = waiting;
        }
        Ok(())
    }
}
