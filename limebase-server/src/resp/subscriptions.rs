use super::frame::{bulk, error, number};
use crate::kv::{PatternSubscription, Store, Subscription};
use futures_util::future::select_all;
use std::{
    collections::{BTreeMap, HashSet},
    io,
    sync::Arc,
};

const MAX_CHANNELS: usize = 256;

enum Listener {
    Channel(Subscription),
    Pattern(PatternSubscription),
}

#[derive(Default)]
pub(super) struct Subscriptions {
    listeners: BTreeMap<(bool, Vec<u8>), Listener>,
}

impl Subscriptions {
    pub(super) fn active(&self) -> bool {
        !self.listeners.is_empty()
    }

    pub(super) async fn recv(&mut self) -> io::Result<Vec<u8>> {
        let waits = self.listeners.iter_mut().map(|((_, name), listener)| {
            Box::pin(async move {
                match listener {
                    Listener::Channel(sub) => {
                        let msg = sub.recv().await.map_err(io::Error::other)?;
                        Ok(super::bulk_array(&[b"message", name, &msg]))
                    }
                    Listener::Pattern(sub) => {
                        let (channel, msg) = sub.recv().await.map_err(io::Error::other)?;
                        Ok(super::bulk_array(&[b"pmessage", name, &channel, &msg]))
                    }
                }
            })
        });
        select_all(waits).await.0
    }

    pub(super) fn change(&mut self, store: &Arc<Store>, verb: &[u8], args: &[Vec<u8>]) -> Vec<u8> {
        let pattern = verb[0] == b'P';
        let register = matches!(verb, b"SUBSCRIBE" | b"PSUBSCRIBE");
        let label = verb.to_ascii_lowercase();
        let mut keys: Vec<_> = args.iter().map(|a| (pattern, a.clone())).collect();
        if register {
            if keys.is_empty() {
                return error("ERR missing subscription channel");
            }
            let new = keys
                .iter()
                .filter(|k| !self.listeners.contains_key(*k))
                .collect::<HashSet<_>>();
            let bytes = self.listeners.keys().map(|(_, k)| k.len()).sum::<usize>()
                + new.iter().map(|(_, k)| k.len()).sum::<usize>();
            if self.listeners.len() + new.len() > MAX_CHANNELS || bytes > super::frame::MAX_FRAME {
                return error("ERR subscription limit reached");
            }
        } else if keys.is_empty() {
            keys.extend(
                self.listeners
                    .keys()
                    .filter(|(p, _)| *p == pattern)
                    .cloned(),
            );
        }
        let mut out = Vec::new();
        if keys.is_empty() {
            confirmation(&mut out, &label, None, self.listeners.len());
        }
        for key in keys {
            if register {
                self.listeners.entry(key.clone()).or_insert_with(|| {
                    if pattern {
                        Listener::Pattern(store.psubscribe(&key.1))
                    } else {
                        Listener::Channel(store.subscribe(&key.1))
                    }
                });
            } else {
                self.listeners.remove(&key);
            }
            confirmation(&mut out, &label, Some(&key.1), self.listeners.len());
        }
        out
    }
}

fn confirmation(out: &mut Vec<u8>, label: &[u8], channel: Option<&[u8]>, count: usize) {
    number(out, b'*', 3);
    bulk(out, label);
    if let Some(channel) = channel {
        bulk(out, channel);
    } else {
        out.extend_from_slice(b"$-1\r\n");
    }
    number(out, b':', count);
}
