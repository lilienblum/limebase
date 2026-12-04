//! Live notifications are scoped to one mounted store. Only data mutations enter the WAL.
use anyhow::{Context, Result, ensure};
use limebase::kv::{KvStore, Reply, WatchedKeys};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::{broadcast, watch};

type Channels = HashMap<Vec<u8>, broadcast::Sender<Arc<Vec<u8>>>>;
type Message = (Arc<Vec<u8>>, Arc<Vec<u8>>);
type Patterns = HashMap<Vec<u8>, (super::pattern::Pattern, broadcast::Sender<Message>)>;

pub(crate) struct Store {
    patterns: Mutex<Patterns>,
    pub(super) db: Arc<KvStore>,
    list_changes: watch::Sender<()>,
    channels: Mutex<Channels>,
}

pub(crate) struct Subscription {
    store: Arc<Store>,
    channel: Vec<u8>,
    receiver: Option<broadcast::Receiver<Arc<Vec<u8>>>>,
}

impl Subscription {
    pub(crate) async fn recv(&mut self) -> Result<Arc<Vec<u8>>, broadcast::error::RecvError> {
        self.receiver
            .as_mut()
            .expect("active subscription")
            .recv()
            .await
    }
}

impl Drop for Subscription {
    fn drop(&mut self) {
        let mut channels = self.store.channels.lock().unwrap();
        self.receiver.take();
        if channels
            .get(&self.channel)
            .is_some_and(|s| s.receiver_count() == 0)
        {
            channels.remove(&self.channel);
        }
    }
}

pub(crate) struct PatternSubscription {
    store: Arc<Store>,
    pattern: Vec<u8>,
    receiver: Option<broadcast::Receiver<Message>>,
}
impl PatternSubscription {
    pub(crate) async fn recv(&mut self) -> Result<Message, broadcast::error::RecvError> {
        self.receiver
            .as_mut()
            .expect("active subscription")
            .recv()
            .await
    }
}
impl Drop for PatternSubscription {
    fn drop(&mut self) {
        let mut patterns = self.store.patterns.lock().unwrap();
        self.receiver.take();
        if patterns
            .get(&self.pattern)
            .is_some_and(|(_, s)| s.receiver_count() == 0)
        {
            patterns.remove(&self.pattern);
        }
    }
}

impl Store {
    pub(super) fn new(db: Arc<KvStore>) -> Arc<Self> {
        Arc::new(Self {
            db,
            channels: Mutex::default(),
            patterns: Mutex::default(),
            list_changes: watch::channel(()).0,
        })
    }

    pub(crate) fn subscribe(self: &Arc<Self>, channel: &[u8]) -> Subscription {
        let receiver = self
            .channels
            .lock()
            .unwrap()
            .entry(channel.to_vec())
            .or_insert_with(|| broadcast::channel(32).0)
            .subscribe();
        Subscription {
            store: self.clone(),
            channel: channel.to_vec(),
            receiver: Some(receiver),
        }
    }

    pub(crate) fn psubscribe(self: &Arc<Self>, pattern: &[u8]) -> PatternSubscription {
        let receiver = self
            .patterns
            .lock()
            .unwrap()
            .entry(pattern.to_vec())
            .or_insert_with(|| {
                (
                    super::pattern::Pattern::new(pattern),
                    broadcast::channel(32).0,
                )
            })
            .1
            .subscribe();
        PatternSubscription {
            store: self.clone(),
            pattern: pattern.to_vec(),
            receiver: Some(receiver),
        }
    }

    fn publish(&self, channel: &[u8], payload: Option<&[u8]>) -> i64 {
        let payload = payload.map(|p| Arc::new(p.to_vec()));
        let channels = self.channels.lock().unwrap();
        let mut count = channels.get(channel).map_or(0, |s| match &payload {
            None => s.receiver_count(),
            Some(p) => s.send(p.clone()).unwrap_or(0),
        });
        drop(channels);
        let patterns = self.patterns.lock().unwrap();
        let mut channel_bytes = None;
        for (pattern, sender) in patterns.values() {
            if pattern.matches(channel) {
                count += match &payload {
                    None => sender.receiver_count(),
                    Some(p) => sender
                        .send((
                            channel_bytes
                                .get_or_insert_with(|| Arc::new(channel.to_vec()))
                                .clone(),
                            p.clone(),
                        ))
                        .unwrap_or(0),
                };
            }
        }
        count as i64
    }

    pub(super) fn immediate(&self, args: &[Vec<u8>]) -> Result<Reply> {
        let command = args.first().context("ERR empty command")?;
        let result = self
            .db
            .command_with_publish(args, &|c, p| self.publish(c, p));
        if self.list_changes.receiver_count() > 0
            && [
                b"LPUSH".as_slice(),
                b"RPUSH",
                b"RPOPLPUSH",
                b"LMOVE",
                b"EVAL",
                b"EVALSHA",
            ]
            .iter()
            .any(|c| command.eq_ignore_ascii_case(c))
        {
            self.list_changes.send_replace(());
        }
        result
    }

    pub(crate) async fn watch(self: &Arc<Self>, keys: Vec<Vec<u8>>) -> Result<WatchedKeys> {
        let store = self.clone();
        tokio::task::spawn_blocking(move || store.db.watch(&keys)).await?
    }

    pub(crate) async fn transaction(
        self: &Arc<Self>,
        commands: Vec<Vec<Vec<u8>>>,
        watched: Vec<WatchedKeys>,
    ) -> Result<Option<Vec<Reply>>> {
        let store = self.clone();
        tokio::task::spawn_blocking(move || {
            let result = store
                .db
                .transaction_if_unchanged(&commands, &watched, &|c, p| store.publish(c, p));
            if matches!(&result, Ok(Some(_))) && store.list_changes.receiver_count() > 0 {
                store.list_changes.send_replace(());
            }
            result
        })
        .await?
    }

    pub(crate) async fn execute(self: &Arc<Self>, args: Vec<Vec<u8>>) -> Result<Reply> {
        let Some(block) = Blocking::parse(&args)? else {
            let store = self.clone();
            return tokio::task::spawn_blocking(move || store.immediate(&args)).await?;
        };
        let deadline = block.deadline;
        let mut changes = self.list_changes.subscribe();
        let probes = Arc::new(block.probes);
        loop {
            let store = self.clone();
            let probes = probes.clone();
            let found = tokio::task::spawn_blocking(move || -> Result<Option<Reply>> {
                let Some((index, reply)) = store.db.probe_lists(&probes)? else {
                    return Ok(None);
                };
                if block.return_key
                    && let Reply::Value(Some(value)) = reply
                {
                    return Ok(Some(Reply::Array(vec![probes[index][1].clone(), value])));
                }
                if !block.return_key && store.list_changes.receiver_count() > 0 {
                    store.list_changes.send_replace(());
                }
                Ok(Some(reply))
            })
            .await??;
            if let Some(reply) = found {
                return Ok(reply);
            }
            if let Some(deadline) = deadline {
                if tokio::time::Instant::now() >= deadline
                    || tokio::time::timeout_at(deadline, changes.changed())
                        .await
                        .is_err()
                {
                    return Ok(Reply::Value(None));
                }
            } else {
                changes.changed().await?;
            }
        }
    }
}

pub(super) fn blocking(command: &[u8]) -> bool {
    [b"BLPOP".as_slice(), b"BRPOP", b"BLMOVE", b"BRPOPLPUSH"]
        .iter()
        .any(|c| command.eq_ignore_ascii_case(c))
}

struct Blocking {
    deadline: Option<tokio::time::Instant>,
    probes: Vec<Vec<Vec<u8>>>,
    return_key: bool,
}

impl Blocking {
    fn parse(args: &[Vec<u8>]) -> Result<Option<Self>> {
        let Some(command) = args.first().filter(|c| blocking(c)) else {
            return Ok(None);
        };
        let legacy_move = command.eq_ignore_ascii_case(b"BRPOPLPUSH");
        let move_job = legacy_move || command.eq_ignore_ascii_case(b"BLMOVE");
        ensure!(
            if legacy_move {
                args.len() == 4
            } else if move_job {
                args.len() == 6
            } else {
                args.len() >= 3
            },
            "ERR wrong number of blocking command arguments"
        );
        let seconds = std::str::from_utf8(args.last().unwrap())?
            .parse::<f64>()
            .context("ERR invalid timeout")?;
        let timeout = Duration::try_from_secs_f64(seconds).context("ERR invalid timeout")?;
        let deadline = if seconds == 0.0 {
            None
        } else {
            Some(
                tokio::time::Instant::now()
                    .checked_add(timeout)
                    .context("ERR timeout out of range")?,
            )
        };
        let probes = if legacy_move {
            vec![vec![
                b"LMOVE".to_vec(),
                args[1].clone(),
                args[2].clone(),
                b"RIGHT".to_vec(),
                b"LEFT".to_vec(),
            ]]
        } else if move_job {
            let mut args = args[..5].to_vec();
            args[0] = b"LMOVE".to_vec();
            vec![args]
        } else {
            let op = if command.eq_ignore_ascii_case(b"BLPOP") {
                b"LPOP"
            } else {
                b"RPOP"
            };
            args[1..args.len() - 1]
                .iter()
                .map(|key| vec![op.to_vec(), key.clone()])
                .collect()
        };
        Ok(Some(Self {
            deadline,
            probes,
            return_key: !move_job,
        }))
    }
}
