use super::*;

use std::collections::HashMap;

pub(super) type Publish<'a> = dyn Fn(&[u8], Option<&[u8]>) -> i64 + 'a;

pub(super) struct RedisTransaction<'a> {
    store: &'a KvStore,
    now: i64,
    micros: i64,
    overlay: HashMap<Vec<u8>, Option<Vec<u8>>>,
    delta: Vec<(Vec<u8>, Option<Vec<u8>>)>,
    messages: Vec<(Vec<u8>, Vec<u8>)>,
    publish: &'a Publish<'a>,
    buffered: usize,
    limited: bool,
    pub(super) reply_budget: usize,
}

impl<'a> RedisTransaction<'a> {
    pub(super) fn new(
        store: &'a KvStore,
        micros: i64,
        publish: &'a Publish<'a>,
        limited: bool,
    ) -> Self {
        Self {
            store,
            now: micros / 1000,
            micros,
            overlay: HashMap::new(),
            delta: Vec::new(),
            messages: Vec::new(),
            publish,
            buffered: 0,
            limited,
            reply_budget: MAX_REPLY_BYTES,
        }
    }
    pub(super) fn read(&self, key: &[u8]) -> Result<Option<(i64, Data)>> {
        let index = hmac::sign(&self.store.codec.index, key);
        let record = self.record(index.as_ref())?;
        self.store.decode_record(index.as_ref(), record, self.now)
    }

    fn record(&self, index: &[u8]) -> Result<Option<Vec<u8>>> {
        match self.overlay.get(index) {
            Some(v) => Ok(v.clone()),
            None => Ok(self.store.db.get(index)?),
        }
    }

    fn string(&self, key: &[u8], max_bytes: usize, non_strings_are_nil: bool) -> Result<Reply> {
        let index = hmac::sign(&self.store.codec.index, key);
        let Some(mut record) = self.record(index.as_ref())? else {
            return Ok(Reply::Value(None));
        };
        let (expiry, typed) = self.store.codec.decode(index.as_ref(), &mut record)?;
        if expiry != 0 && expiry <= self.now {
            return Ok(Reply::Value(None));
        }
        let (tag, value) = typed.split_first().context("missing KV type tag")?;
        if *tag != 0 {
            return if non_strings_are_nil {
                Ok(Reply::Value(None))
            } else {
                Err(wrong_type())
            };
        }
        ensure!(value.len() <= max_bytes, "ERR reply exceeds size limit");
        Ok(Reply::Value(Some(value.to_vec())))
    }
    pub(super) fn put(&mut self, key: &[u8], expiry: i64, data: Data) -> Result<()> {
        let index = hmac::sign(&self.store.codec.index, key);
        let record = self.store.codec.encode(index.as_ref(), expiry, &data)?;
        self.delta.push((index.as_ref().to_vec(), Some(record)));
        Ok(())
    }
    pub(super) fn delete(&mut self, key: &[u8]) {
        let index = hmac::sign(&self.store.codec.index, key);
        self.delta.push((index.as_ref().to_vec(), None));
    }

    pub(super) fn commit(self) -> Result<()> {
        if !self.overlay.is_empty() {
            let mut batch = WriteBatch::default();
            for (key, value) in &self.overlay {
                match value {
                    Some(value) => batch.put(key, value),
                    None => batch.delete(key),
                }
            }
            self.store.db.write_opt(batch, &self.store.options)?;
            self.store.watchers.mark_written(self.overlay.keys());
        }
        for (channel, body) in self.messages {
            (self.publish)(&channel, Some(&body));
        }
        Ok(())
    }

    // Each command validates and stages its changes before making them visible
    // to the next command in the script or EXEC batch.
    pub(super) fn call(&mut self, cmd: &[u8], args: &[Vec<u8>]) -> Result<Reply> {
        self.delta.clear();
        let reply = self.dispatch(cmd, args)?;
        let added = self
            .delta
            .iter()
            .map(|(key, v)| key.len() + v.as_ref().map_or(0, Vec::len))
            .sum::<usize>();
        self.charge(added)?;
        self.overlay.extend(self.delta.drain(..));
        Ok(reply)
    }

    fn charge(&mut self, bytes: usize) -> Result<()> {
        if self.limited {
            let new = self.buffered.saturating_add(bytes);
            ensure!(
                new <= 32 * 1024 * 1024,
                "ERR Redis transaction write budget exceeded"
            );
            self.buffered = new;
        }
        Ok(())
    }

    fn dispatch(&mut self, cmd: &[u8], args: &[Vec<u8>]) -> Result<Reply> {
        let reply = match (cmd, args) {
            (b"TIME", []) => Reply::Array(vec![
                (self.micros / 1_000_000).to_string().into_bytes(),
                (self.micros % 1_000_000).to_string().into_bytes(),
            ]),
            (b"MGET", keys) if !keys.is_empty() => {
                let mut out = Vec::new();
                let mut budget = self
                    .reply_budget
                    .saturating_sub(std::mem::size_of::<Reply>());
                for key in keys {
                    let item = self.string(
                        key,
                        budget.saturating_sub(std::mem::size_of::<Reply>()),
                        true,
                    )?;
                    budget = budget
                        .checked_sub(item.owned_bytes())
                        .context("ERR MGET reply budget exceeded")?;
                    out.push(item);
                }
                Reply::Nested(out)
            }
            (b"GET", [key]) => self.string(
                key,
                self.reply_budget
                    .saturating_sub(std::mem::size_of::<Reply>()),
                false,
            )?,
            (b"EXISTS", keys) if !keys.is_empty() => {
                let mut count = 0;
                for key in keys {
                    if self.read(key)?.is_some() {
                        count += 1;
                    }
                }
                Reply::Count(count)
            }
            (b"PTTL" | b"TTL", [key]) => {
                let ttl = match self.read(key)? {
                    None => -2,
                    Some((0, _)) => -1,
                    Some((expiry, _)) => {
                        let remaining = expiry - self.now;
                        if cmd == b"TTL" {
                            remaining.saturating_add(500) / 1000
                        } else {
                            remaining
                        }
                    }
                };
                Reply::Count(ttl)
            }
            (b"PUBLISH", [channel, body]) => {
                self.charge(channel.len() + body.len() + 32)?;
                let count = (self.publish)(channel, None);
                self.messages.push((channel.clone(), body.clone()));
                Reply::Count(count)
            }
            (b"SET", [key, value, options @ ..]) => self.set(key, value, options)?,
            (b"SETEX" | b"PSETEX", [key, duration, value]) => {
                let amount = integer(duration)?;
                ensure!(amount > 0, "ERR invalid expire time");
                let expires = deadline(self.now, amount, if cmd == b"SETEX" { 1000 } else { 1 })?;
                self.put(key, expires, Data::String(value.clone()))?;
                Reply::Ok
            }
            (b"INCR", [key]) => {
                let (expiry, current) = match self.read(key)? {
                    None => (0, 0),
                    Some((expiry, Data::String(v))) => (expiry, integer(&v)?),
                    Some(_) => return Err(wrong_type()),
                };
                let next = current
                    .checked_add(1)
                    .context("ERR increment would overflow")?;
                self.put(key, expiry, Data::String(next.to_string().into_bytes()))?;
                Reply::Count(next)
            }
            (b"DEL", keys) if !keys.is_empty() => {
                let mut seen = HashSet::new();
                for key in keys {
                    if seen.insert(key) && self.read(key)?.is_some() {
                        self.delete(key);
                    }
                }
                Reply::Count(self.delta.len() as i64)
            }
            (b"EXPIRE" | b"PEXPIRE", [key, seconds]) => {
                let seconds = integer(seconds)?;
                let expires = deadline(self.now, seconds, if cmd == b"EXPIRE" { 1000 } else { 1 })?;
                if let Some((_, data)) = self.read(key)? {
                    if seconds <= 0 {
                        self.delete(key);
                    } else {
                        self.put(key, expires, data)?;
                    }
                    Reply::Count(1)
                } else {
                    Reply::Count(0)
                }
            }
            (b"GET" | b"SET" | b"INCR" | b"DEL" | b"EXPIRE", _) => {
                bail!("ERR wrong number of arguments or unsupported options")
            }
            (
                b"LPUSH" | b"RPUSH" | b"LPOP" | b"RPOP" | b"LLEN" | b"LRANGE" | b"LREM" | b"LMOVE"
                | b"RPOPLPUSH" | b"LINDEX" | b"LTRIM",
                _,
            ) => lists::execute(self, cmd, args)?,
            _ => collections::execute(self, cmd, args)?,
        };
        Ok(reply)
    }

    fn set(&mut self, key: &[u8], value: &[u8], options: &[Vec<u8>]) -> Result<Reply> {
        let mut require_exists = None;
        let mut expiry = None;
        let mut options = options.iter();
        while let Some(option) = options.next() {
            if option.eq_ignore_ascii_case(b"NX") || option.eq_ignore_ascii_case(b"XX") {
                let xx = option.eq_ignore_ascii_case(b"XX");
                ensure!(
                    require_exists.is_none_or(|v| v == xx),
                    "ERR conflicting SET conditions"
                );
                require_exists = Some(xx);
            } else if option.eq_ignore_ascii_case(b"EX") || option.eq_ignore_ascii_case(b"PX") {
                ensure!(expiry.is_none(), "ERR conflicting SET expiry options");
                let duration = integer(options.next().context("ERR missing SET expiry")?)?;
                ensure!(duration > 0, "ERR invalid expire time in SET");
                let scale = if option.eq_ignore_ascii_case(b"EX") {
                    1000
                } else {
                    1
                };
                expiry = Some(deadline(self.now, duration, scale)?);
            } else {
                bail!("ERR unsupported SET option");
            }
        }
        if let Some(expected) = require_exists
            && self.read(key)?.is_some() != expected
        {
            return Ok(Reply::Value(None));
        }
        self.put(key, expiry.unwrap_or(0), Data::String(value.to_vec()))?;
        Ok(Reply::Ok)
    }
}

// Redis range endpoints are inclusive; negative endpoints count from the tail.
pub(super) fn index_range(len: usize, start: i64, stop: i64) -> std::ops::Range<usize> {
    let len = len as i64;
    let absolute = |n: i64| if n < 0 { n.saturating_add(len) } else { n };
    let start = absolute(start).clamp(0, len);
    let end = absolute(stop).saturating_add(1).clamp(start, len);
    start as usize..end as usize
}

pub(super) fn wrong_type() -> anyhow::Error {
    anyhow!("WRONGTYPE Operation against a key holding the wrong kind of value")
}
