//! One Raft group multiplexes every SQL and KV database.
use super::*;
use futures_util::{StreamExt, stream::FuturesUnordered};
use protobuf::Message as _;
use raft::{
    RawNode, StateRole, Storage,
    prelude::{Entry, EntryType, Message, MessageType},
};
use std::{collections::HashMap, sync::mpsc as inbox, time::Instant};
use tokio::sync::{mpsc, oneshot, watch};

pub(super) const MAX_UNCOMMITTED: u64 = 128 * 1024 * 1024;
pub(super) const MAX_PAYLOAD: usize = 4 * 1024 * 1024;

pub(super) type Reply = oneshot::Sender<u64>;
pub(super) enum Event {
    Peer(Message),
    Change(membership::Change),
    Unreachable(u64),
    Retire(u64),
    Propose(u64, Box<Meta>, Bytes, Reply),
    Read(u64, Reply),
    Fence(u64, Reply),
}
#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct Status {
    pub id: u64,
    pub leader: u64,
    pub term: u64,
    pub committed: u64,
    pub ready: bool,
    pub stopped: bool,
    pub catching_up: bool,
    pub membership: Option<MembershipState>,
    pub replica_lag_entries: Option<u64>,
    pub matched: [u64; 3],
}
#[derive(Clone)]
pub(super) struct Group {
    pub events: Arc<inbox::SyncSender<Event>>,
    pub status: watch::Receiver<Status>,
    pub journal: Journal,
    pub archived: Arc<AtomicU64>,
}
impl Group {
    pub fn start(
        cfg: &Config,
        journal: Journal,
        auth: String,
        topology: &Topology,
    ) -> Result<Self> {
        let (events, rx) = inbox::sync_channel(128);
        let events = Arc::new(events);
        let membership = journal.membership()?;
        let (state, status) = watch::channel(Status {
            id: cfg.id,
            membership,
            ..Status::default()
        });
        let n = cfg.peers.len() as u64;
        let archived = Arc::new(AtomicU64::new(if cfg.archive.is_some() {
            0
        } else {
            u64::MAX
        }));
        let mut senders = HashMap::new();
        for id in 1..=n {
            if id != cfg.id {
                senders.insert(
                    id,
                    PeerSender {
                        appends: sender(&events, id, topology, true, auth.clone()),
                        control: sender(&events, id, topology, false, auth.clone()),
                    },
                );
            }
        }
        let raft = RawNode::new(
            &raft::Config {
                id: cfg.id,
                applied: journal.hard()?.commit,
                election_tick: 15,
                heartbeat_tick: 3,
                check_quorum: true,
                read_only_option: reads::MODE,
                pre_vote: true,
                max_size_per_msg: MAX_PAYLOAD as u64,
                max_inflight_msgs: 8,
                max_uncommitted_size: MAX_UNCOMMITTED,
                ..Default::default()
            },
            journal.clone(),
            &slog::Logger::root(slog::Discard, slog::o!()),
        )?;
        let mut worker = Worker {
            raft,
            state,
            rx,
            senders,
            n,
            topology: topology.subscribe(),
            membership,
            archived: archived.clone(),
            clock: journal.timestamp()?,
            writes: HashMap::new(),
            reads: reads::Reads::default(),
            unreachable: Vec::new(),
        };
        std::thread::Builder::new()
            .name("limebase-raft".into())
            .spawn(move || {
                if let Err(e) = worker.run() {
                    eprintln!("Raft voter stopped: {e:#}");
                }
                worker.state.send_modify(Status::stop);
            })?;
        Ok(Self {
            events,
            status,
            journal,
            archived,
        })
    }
    async fn request(&self, make: impl FnOnce(Reply) -> Event) -> Result<u64> {
        let (tx, rx) = oneshot::channel();
        self.events
            .try_send(make(tx))
            .map_err(|_| anyhow::anyhow!("Raft unavailable or overloaded"))?;
        tokio::time::timeout(Duration::from_secs(12), rx)
            .await
            .context("quorum timeout")?
            .context("leader changed or proposal rejected")
    }
    pub async fn barrier(&self, term: u64) -> Result<u64> {
        let start = Instant::now();
        let result = self.request(|tx| Event::Read(term, tx)).await;
        self.journal.timing.read_index.record(start);
        result
    }
    // A new marker requires a durable acknowledgment from the surviving
    // follower. A stale match index from the failed disk cannot cover it.
    pub async fn fence(&self, term: u64) -> Result<u64> {
        self.request(|tx| Event::Fence(term, tx)).await
    }
    pub async fn propose(&self, term: u64, m: Meta, payload: Bytes) -> Result<u64> {
        self.request(|tx| Event::Propose(term, Box::new(m), payload, tx))
            .await
    }
}

// A large entry can take longer to transfer than an election timeout.
// Use a separate queue and HTTP/2 connection for heartbeats, votes and
// replies. A transport response only confirms admission to the peer inbox.
struct PeerSender {
    appends: mpsc::Sender<Message>,
    control: mpsc::Sender<Message>,
}

fn sender(
    events: &Arc<inbox::SyncSender<Event>>,
    id: u64,
    topology: &Topology,
    append: bool,
    token: String,
) -> mpsc::Sender<Message> {
    let mut routes = topology.subscribe();
    let (tx, mut messages) = mpsc::channel::<Message>(16);
    let weak = Arc::downgrade(events);
    tokio::spawn(async move {
        // Multiplex small control messages and commit notifications. Once
        // an append carries entries, drain before dispatching another append
        // so probes cannot overtake the data and cause costly retransmits.
        let index = id as usize - 1;
        let address = |active: &topology::Active| {
            let mut url = active.endpoints.voters[index].clone();
            url.set_path("/cluster/v1/raft/step");
            url
        };
        let mut active = routes.borrow_and_update().clone();
        let mut peer = address(&active);
        let mut pending = FuturesUnordered::new();
        let mut sending_entries = false;
        loop {
            tokio::select! {
                biased;
                changed = routes.changed() => {
                    if changed.is_err() { break; }
                    let next = routes.borrow_and_update().clone();
                    if active.endpoints.voters[index] != next.endpoints.voters[index] {
                        peer = address(&next);
                        // Drop old in-flight Raft RPCs. Raft will probe the new
                        // route and resend any missing entries from the log.
                        pending.clear();
                        sending_entries = false;
                        if append && let Some(events) = weak.upgrade() {
                            let _ = events.try_send(Event::Unreachable(id));
                        }
                    }
                    active = next;
                }
                result = pending.next(), if !pending.is_empty() => {
                    if result != Some(true) {
                        pending.clear();
                        while messages.try_recv().is_ok() {}
                        if let Some(events) = weak.upgrade() {
                            let _ = events.try_send(Event::Unreachable(id));
                        }
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                    if pending.is_empty() {
                        sending_entries = false;
                    }
                }
                message = messages.recv(), if !sending_entries && pending.len() < 4 => {
                    let Some(message) = message else { break };
                    let Ok(body) = message.write_to_bytes() else { break };
                    sending_entries = !message.entries.is_empty();
                    let client = if append { &active.clients.append } else { &active.clients.control };
                    let request = client
                        .post(peer.clone())
                        .bearer_auth(&token)
                        .header("content-type", "application/x-protobuf")
                        .body(body);
                    pending.push(async move {
                        request.send().await.is_ok_and(|r| r.status().is_success())
                    });
                }
            }
        }
    });
    tx
}

struct Worker {
    raft: RawNode<Journal>,
    rx: inbox::Receiver<Event>,
    state: watch::Sender<Status>,
    senders: HashMap<u64, PeerSender>,
    archived: Arc<AtomicU64>,
    clock: u64,
    n: u64,
    topology: watch::Receiver<Arc<topology::Active>>,
    membership: Option<MembershipState>,
    writes: HashMap<Vec<u8>, Reply>,
    reads: reads::Reads,
    unreachable: Vec<u64>,
}
impl Worker {
    fn leader(&self) -> bool {
        self.raft.raft.state == StateRole::Leader
    }
    fn ready(&self) -> bool {
        let r = &self.raft.raft;
        self.leader()
            && r.promotable()
            && r.raft_log.committed > 0
            && r.raft_log.term(r.raft_log.committed).ok() == Some(r.term)
    }
    fn run(&mut self) -> Result<()> {
        let start = Instant::now();
        let mut last = start;
        let mut preferred = self.topology.borrow_and_update().endpoints.preferred;
        let mut campaign = false;
        let mut contact = None;
        let mut recent = start;
        let mut handoff = start;
        let mut pending = Vec::new();
        let mut clock_term = 0;
        // Diagnostics only. Append carries the leader's commit even when
        // the entries need several round trips to reach this member.
        let mut advertised_commit = 0;
        let mut queued = None;
        loop {
            let now = Instant::now();
            if now.duration_since(last) >= Duration::from_millis(50) {
                last = now;
                let target = self.topology.borrow_and_update().endpoints.preferred;
                if target != preferred {
                    // Contact with the old preferred voter proves nothing about this one.
                    preferred = target;
                    contact = None;
                }
                self.raft.tick();
                if !self.leader() {
                    self.reads.clear();
                    self.writes.clear();
                }
                if !campaign
                    && self.raft.raft.promotable()
                    && (self.n == 1 || preferred == self.raft.raft.id)
                    && start.elapsed() >= Duration::from_millis(150)
                {
                    campaign = true;
                    if self.raft.raft.leader_id == 0 {
                        self.raft.campaign()?;
                    }
                }
                if preferred != self.raft.raft.id
                    && self
                        .membership
                        .is_none_or(|m| m.outgoing().is_none() && m.is_voter(preferred))
                    && !self.raft.raft.has_pending_conf()
                    && self.ready()
                    && handoff.elapsed() > Duration::from_secs(5)
                    && recent.elapsed() < Duration::from_millis(400)
                    && contact.is_some_and(|t: Instant| t.elapsed() > Duration::from_secs(3))
                    && self
                        .raft
                        .raft
                        .prs()
                        .get(preferred)
                        .is_some_and(|p| p.matched >= self.raft.raft.raft_log.committed)
                {
                    self.raft.transfer_leader(preferred);
                    handoff = now;
                    contact = None;
                }
                self.reads.expire();
                self.writes.retain(|_, r| !r.is_closed());
            }
            for _ in 0..64 {
                let e = match queued.take().map(Ok).unwrap_or_else(|| self.rx.try_recv()) {
                    Ok(e) => e,
                    Err(inbox::TryRecvError::Empty) => break,
                    Err(inbox::TryRecvError::Disconnected) => return Ok(()),
                };
                match e {
                    Event::Change(request) => {
                        let ready = self.ready();
                        request.propose(&mut self.raft, self.membership, ready);
                    }
                    Event::Peer(m) => {
                        if m.from == preferred && self.leader() && m.term == self.raft.raft.term {
                            if recent.elapsed() > Duration::from_millis(500) {
                                contact = None;
                            }
                            recent = Instant::now();
                            contact.get_or_insert(recent);
                        }
                        let (from, term, commit) = (m.from, m.term, m.commit);
                        let append = m.get_msg_type() == MessageType::MsgAppend;
                        if self.raft.step(m).is_ok()
                            && append
                            && from == self.raft.raft.leader_id
                            && term == self.raft.raft.term
                        {
                            advertised_commit = advertised_commit.max(commit);
                        }
                    }
                    Event::Unreachable(id) => self.raft.report_unreachable(id),
                    Event::Retire(term) if term == self.raft.raft.term && self.leader() => {
                        self.raft.raft.become_follower(term, 0)
                    }
                    Event::Read(term, reply) if self.ready() && self.raft.raft.term == term => {
                        self.reads.enqueue(reply);
                    }
                    Event::Fence(term, reply) if self.ready() && self.raft.raft.term == term => {
                        let key = Uuid::new_v4().as_bytes().to_vec();
                        if self.raft.propose(key.clone(), Vec::new()).is_ok() {
                            self.writes.insert(key, reply);
                        }
                    }
                    Event::Propose(term, mut m, bytes, reply)
                        if self.ready() && self.raft.raft.term == term =>
                    {
                        let key = Uuid::new_v4().as_bytes().to_vec();
                        // Seed from the whole durable history after each election. A
                        // follower may have received timestamps ahead of its own wall clock.
                        if clock_term != term {
                            self.clock = self.clock.max(self.raft.store().timestamp()?);
                            clock_term = term;
                        }
                        self.clock = now_micros().max(self.clock + 1);
                        m.stamp = self.clock;
                        let r = &self.raft.raft;
                        let floor = (1..=self.n)
                            .map(|id| r.prs().get(id).map_or(0, |p| p.matched))
                            .min()
                            .unwrap_or(0)
                            .min(self.archived.load(Ordering::Acquire))
                            .min(r.raft_log.committed);
                        if floor >= self.raft.store().first_index()?.saturating_add(63) {
                            m.trim = floor;
                        }
                        let data = join(&m, &bytes)?;
                        if self.raft.propose(key.clone(), data).is_ok() {
                            self.writes.insert(key, reply);
                        }
                    }
                    _ => {}
                }
                if !self.leader() {
                    self.reads.clear();
                    self.writes.clear();
                }
            }
            // A pause or clock jump must never extend our authority. Keep
            // ReadOnlyOption::Safe and submit only a sealed set of waiters.
            if self.ready()
                && let Some(key) = self.reads.seal(self.raft.raft.term)
            {
                self.raft.read_index(key);
            }
            while self.raft.has_ready() {
                let mut rd = self.raft.ready();
                ensure!(rd.snapshot().is_empty(), "unexpected Raft snapshot");
                // raft-rs separates speculative leader traffic from messages
                // requiring persistence. Overlap only ordinary append traffic
                // in an already durable term with the leader's local sync.
                // Never advance Ready, count a vote or reply before save returns.
                let messages = rd.take_messages();
                if !rd.entries().is_empty()
                    && rd.hs().is_none()
                    && self.leader()
                    && messages.iter().all(|m| {
                        matches!(
                            m.get_msg_type(),
                            MessageType::MsgAppend | MessageType::MsgHeartbeat
                        )
                    })
                {
                    let journal = self.raft.store().clone();
                    journal.save_with(rd.entries(), None, || self.send(messages))?;
                } else {
                    self.raft.store().save(rd.entries(), rd.hs())?;
                    self.send(messages);
                }

                self.send(rd.take_persisted_messages());
                for read in rd.take_read_states() {
                    pending.push((read.index, read.request_ctx.to_vec()));
                }
                let committed = rd.take_committed_entries();
                let mut light = self.raft.advance_append(rd);
                if let Some(index) = light.commit_index() {
                    let mut h = self.raft.store().hard()?;
                    h.commit = index;
                    self.raft.store().save(&[], Some(&h))?;
                }
                self.send(light.take_messages());
                self.completions(committed, &mut pending)?;
                self.completions(light.take_committed_entries(), &mut pending)?;
                self.raft.advance_apply();
                // Never step Raft while handling an outstanding Ready, or
                // while the journal callback owns its writer reservation.
                for peer in self.unreachable.drain(..) {
                    self.raft.report_unreachable(peer);
                }
            }
            if let Some(state) = self.membership
                && state.outgoing().is_some()
                && self.ready()
            {
                membership::finish(&mut self.raft, state)?;
            }
            let r = &self.raft.raft;
            let s = Status {
                id: r.id,
                leader: r.leader_id,
                term: r.term,
                committed: r.raft_log.committed,
                ready: self.ready(),
                stopped: false,
                catching_up: r.raft_log.committed < advertised_commit,
                membership: self.membership,
                replica_lag_entries: None,
                matched: std::array::from_fn(|i| {
                    let id = self
                        .membership
                        .as_ref()
                        .map_or(i as u64 + 1, |m| m.voters().get(i).copied().unwrap_or(0));
                    r.prs().get(id).map_or(0, |p| p.matched)
                }),
            };
            if !s.ready {
                self.reads.clear();
                self.writes.clear();
                contact = None;
            }
            self.state.send_if_modified(|old| {
                if *old == s {
                    return false;
                }
                *old = s;
                true
            });
            for (index, key) in pending.drain(..) {
                if s.ready && index <= s.committed {
                    if let Some(tx) = self.writes.remove(&key) {
                        let _ = tx.send(index);
                    } else {
                        self.reads.confirm(&key, s.term, index);
                    }
                }
            }
            if self.reads.ready()
                || (self.membership.is_some_and(|m| m.outgoing().is_some())
                    && self.raft.has_ready())
            {
                continue;
            }
            // Sleep until the next tick or request. An idle voter should
            // neither poll SQLite thousands of times a second nor impose
            // a polling delay on every quorum round-trip.
            let timeout = Duration::from_millis(50).saturating_sub(last.elapsed());
            match self.rx.recv_timeout(timeout) {
                Ok(e) => queued = Some(e),
                Err(inbox::RecvTimeoutError::Timeout) => {}
                Err(inbox::RecvTimeoutError::Disconnected) => return Ok(()),
            }
        }
    }
    fn completions(
        &mut self,
        entries: Vec<Entry>,
        pending: &mut Vec<(u64, Vec<u8>)>,
    ) -> Result<()> {
        for e in entries {
            if e.get_entry_type() == EntryType::EntryConfChangeV2 {
                ensure!(self.membership.is_some(), "unexpected membership entry");
                self.membership = Some(membership::apply(&mut self.raft, &e, self.n)?);
                self.reads.clear();
                // raft-rs does not step down a removed leader on its own.
                if !self.raft.raft.promotable() && self.raft.raft.state != StateRole::Follower {
                    let term = self.raft.raft.term;
                    self.raft.raft.become_follower(term, 0);
                }
            } else if !e.context.is_empty() {
                pending.push((e.index, e.context.to_vec()));
            }
        }
        Ok(())
    }
    fn send(&mut self, msgs: Vec<Message>) {
        for m in msgs {
            let to = m.to;
            let Some(peer) = self.senders.get(&to) else {
                continue;
            };
            let append = m.get_msg_type() == MessageType::MsgAppend;
            let tx = if append { &peer.appends } else { &peer.control };
            let carries_entries = !m.entries.is_empty();
            if tx.try_send(m).is_err() && carries_entries {
                self.unreachable.push(to);
            }
        }
    }
}

pub(super) fn parse(body: &[u8], me: u64, n: u64) -> Result<Message> {
    let m = Message::parse_from_bytes(body)?;
    ensure!(
        m.to == me && m.from != me && (1..=n).contains(&m.from),
        "invalid Raft endpoints"
    );
    ensure!(
        matches!(
            m.get_msg_type(),
            MessageType::MsgAppend
                | MessageType::MsgAppendResponse
                | MessageType::MsgHeartbeat
                | MessageType::MsgHeartbeatResponse
                | MessageType::MsgRequestVote
                | MessageType::MsgRequestVoteResponse
                | MessageType::MsgRequestPreVote
                | MessageType::MsgRequestPreVoteResponse
                | MessageType::MsgTimeoutNow
        ),
        "unexpected Raft request"
    );
    Ok(m)
}
