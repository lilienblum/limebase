//! Optimistic transaction stamps exist only while clients watch a key.
use super::*;
use std::collections::HashMap;

#[derive(Default)]
pub(super) struct Registry {
    slots: Mutex<HashMap<Vec<u8>, Arc<AtomicU64>>>,
}

struct Entry {
    index: Vec<u8>,
    slot: Arc<AtomicU64>,
    observed: u64,
    expires: i64,
}

pub struct WatchedKeys {
    registry: Arc<Registry>,
    entries: Vec<Entry>,
}

impl Registry {
    pub(super) fn mark_written<'a>(&self, indices: impl Iterator<Item = &'a Vec<u8>>) {
        let slots = self.slots.lock().unwrap();
        if slots.is_empty() {
            return;
        }
        for index in indices {
            if let Some(slot) = slots.get(index) {
                slot.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}

impl KvStore {
    /// Capture logical key versions and absolute expiry at one writer position.
    pub fn watch(&self, keys: &[Vec<u8>]) -> Result<WatchedKeys> {
        ensure!(!keys.is_empty(), "ERR WATCH requires keys");
        let _writer = self
            .writer
            .lock()
            .map_err(|_| anyhow!("KV writer unavailable"))?;
        let now = now_ms()?;
        let mut snapshots = HashMap::new();
        for key in keys {
            let index = hmac::sign(&self.codec.index, key).as_ref().to_vec();
            if let std::collections::hash_map::Entry::Vacant(e) = snapshots.entry(index) {
                e.insert(self.read(key, now)?.map_or(0, |(expiry, _)| expiry));
            }
        }
        let mut slots = self.watchers.slots.lock().unwrap();
        let entries = snapshots
            .into_iter()
            .map(|(index, expires)| {
                let slot = slots.entry(index.clone()).or_default().clone();
                let observed = slot.load(Ordering::Relaxed);
                Entry {
                    index,
                    slot,
                    observed,
                    expires,
                }
            })
            .collect();
        Ok(WatchedKeys {
            registry: self.watchers.clone(),
            entries,
        })
    }
}

impl WatchedKeys {
    // The caller holds the same writer mutex used for watch and durable commit.
    pub(super) fn valid(&self, store: &KvStore, now: i64) -> bool {
        Arc::ptr_eq(&self.registry, &store.watchers)
            && self.entries.iter().all(|e| {
                (e.expires == 0 || e.expires > now) && e.slot.load(Ordering::Relaxed) == e.observed
            })
    }
}

impl Drop for WatchedKeys {
    fn drop(&mut self) {
        let mut slots = self.registry.slots.lock().unwrap();
        for entry in self.entries.drain(..) {
            if Arc::strong_count(&entry.slot) == 2 {
                slots.remove(&entry.index);
            }
        }
    }
}
