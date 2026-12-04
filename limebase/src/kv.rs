//! Authenticated KV records stored in RocksDB.
pub mod archive;
mod backup;
mod collections;
mod commands;
mod data;
mod lists;
mod script;
mod watch;
pub use watch::WatchedKeys;

use commands::{Publish, RedisTransaction, index_range, wrong_type};
use data::Data;

use anyhow::{Context, Result, anyhow, bail, ensure};
use ring::{
    aead, hmac,
    rand::{SecureRandom, SystemRandom},
};
use rocksdb::{DB, Env, Options, WriteBatch, WriteOptions, compaction_filter::Decision};
use std::{
    collections::HashSet,
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{SystemTime, UNIX_EPOCH},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum KvMode {
    Disk,
    Memory,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Reply {
    Value(Option<Vec<u8>>),
    Count(i64),
    Array(Vec<Vec<u8>>),
    Nested(Vec<Reply>),
    Status(Vec<u8>),
    Error(String),
    Ok,
}

const MAX_REPLY_BYTES: usize = 16 * 1024 * 1024;

impl Reply {
    fn owned_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
            + match self {
                Self::Value(Some(v)) | Self::Status(v) => v.len(),
                Self::Error(e) => e.len(),
                Self::Array(v) => v
                    .iter()
                    .map(|s| std::mem::size_of::<Vec<u8>>() + s.len())
                    .sum(),
                Self::Nested(v) => v.iter().map(Self::owned_bytes).sum(),
                _ => 0,
            }
    }
}

// User keys are always 32-byte keyed hashes. This marker authenticates the key
// even in an empty database and prevents accidentally reopening with another.
const MARKER: &[u8] = b"key-check";

struct Codec {
    index: hmac::Key,
    cipher: aead::LessSafeKey,
    rng: SystemRandom,
}
impl Codec {
    fn new(key: [u8; 32], identity: &str) -> Self {
        let root = hmac::Key::new(hmac::HMAC_SHA256, &key);
        let scope = hmac::sign(&root, identity.as_bytes());
        let scoped = hmac::Key::new(hmac::HMAC_SHA256, scope.as_ref());
        let index = hmac::Key::new(
            hmac::HMAC_SHA256,
            hmac::sign(&scoped, b"kv/key-index/v1").as_ref(),
        );
        let encryption = hmac::sign(&scoped, b"kv/value-aead/v2");
        let cipher = aead::UnboundKey::new(&aead::AES_256_GCM, encryption.as_ref()).unwrap();
        Self {
            index,
            cipher: aead::LessSafeKey::new(cipher),
            rng: SystemRandom::new(),
        }
    }

    fn encode(&self, key: &[u8], expires: i64, value: &Data) -> Result<Vec<u8>> {
        let mut nonce = [0; 12];
        self.rng
            .fill(&mut nonce)
            .map_err(|_| anyhow!("KV nonce generation failed"))?;
        let mut record = Vec::with_capacity(
            37 + match value {
                Data::String(bytes) => bytes.len(),
                _ => 0,
            },
        );
        record.extend(nonce);
        record.extend(expires.to_be_bytes());
        value.encode(&mut record)?;
        let tag = self
            .cipher
            .seal_in_place_separate_tag(
                aead::Nonce::assume_unique_for_key(nonce),
                aead::Aad::from(key),
                &mut record[12..],
            )
            .map_err(|_| anyhow!("KV encryption failed"))?;
        record.extend(tag.as_ref());
        Ok(record)
    }

    fn decode<'a>(&self, key: &[u8], record: &'a mut [u8]) -> Result<(i64, &'a [u8])> {
        ensure!(record.len() >= 36, "invalid KV record");
        let (nonce, ciphertext) = record.split_at_mut(12);
        let plaintext = self
            .cipher
            .open_in_place(
                aead::Nonce::assume_unique_for_key(nonce.try_into()?),
                aead::Aad::from(key),
                ciphertext,
            )
            .map_err(|_| anyhow!("KV authentication failed"))?;
        Ok((
            i64::from_be_bytes(plaintext[..8].try_into()?),
            &plaintext[8..],
        ))
    }
}

pub struct KvStore {
    db: DB,
    mode: KvMode,
    codec: Arc<Codec>,
    writer: Mutex<script::Cache>,
    watchers: Arc<watch::Registry>,
    options: WriteOptions,
    statistics: Options,
    // A logical in-memory snapshot contains current records only. Align its new
    // native sequence numbers with the original archive after a restore.
    sequence_offset: u64,
    pub(crate) confirmed_sequence: AtomicU64,
    _memory_dir: Option<tempfile::TempDir>,
}

fn now_micros() -> Result<i64> {
    Ok(SystemTime::now()
        .duration_since(UNIX_EPOCH)?
        .as_micros()
        .try_into()?)
}

fn now_ms() -> Result<i64> {
    Ok(now_micros()? / 1000)
}

impl KvStore {
    pub fn open(mode: KvMode, path: &Path, key: [u8; 32], identity: &str) -> Result<Self> {
        let codec = Arc::new(Codec::new(key, identity));
        let mut opts = Options::default();
        opts.create_if_missing(true);
        opts.enable_statistics();
        opts.set_statistics_level(rocksdb::statistics::StatsLevel::ExceptHistogramOrTimers);
        opts.set_wal_ttl_seconds(3600);
        opts.set_wal_size_limit_mb(128);
        opts.set_write_buffer_size(4 * 1024 * 1024);
        opts.set_compression_type(rocksdb::DBCompressionType::None);
        let filter_codec = codec.clone();
        opts.set_compaction_filter("expired-kv", move |_, k, v| {
            if k != MARKER
                && filter_codec
                    .decode(k, &mut v.to_vec())
                    .is_ok_and(|(deadline, _)| {
                        deadline != 0 && now_ms().is_ok_and(|n| deadline <= n)
                    })
            {
                Decision::Remove
            } else {
                Decision::Keep
            }
        });
        let memory_dir = if mode == KvMode::Memory {
            opts.set_env(&Env::mem_env()?);
            // The Rust wrapper creates the empty host directory before opening
            // the DB. MemEnv keeps every RocksDB file (including WAL) in RAM.
            Some(tempfile::tempdir()?)
        } else {
            None
        };
        let path = memory_dir.as_ref().map_or(path, |dir| dir.path());
        let db = DB::open(&opts, path)?;
        let mut options = WriteOptions::default();
        options.set_sync(mode == KvMode::Disk);
        if let Some(mut marker) = db.get(MARKER)? {
            codec
                .decode(MARKER, &mut marker)
                .context("cannot open KV store with provided identity and key")?;
        } else {
            ensure!(
                db.latest_sequence_number() == 0,
                "KV store key marker missing"
            );
            db.put_opt(
                MARKER,
                codec.encode(MARKER, 0, &Data::String(Vec::new()))?,
                &options,
            )?;
        }
        Ok(Self {
            db,
            mode,
            codec,
            writer: Mutex::default(),
            watchers: Arc::default(),
            options,
            statistics: opts,
            sequence_offset: 0,
            confirmed_sequence: AtomicU64::new(0),
            _memory_dir: memory_dir,
        })
    }
    pub fn sequence(&self) -> u64 {
        self.sequence_offset + self.db.latest_sequence_number()
    }
    pub fn compacted_bytes(&self) -> u64 {
        self.statistics
            .get_ticker_count(rocksdb::statistics::Ticker::CompactWriteBytes)
    }
    pub fn confirmed_sequence(&self) -> u64 {
        self.confirmed_sequence.load(Ordering::Acquire)
    }

    fn read(&self, key: &[u8], now: i64) -> Result<Option<(i64, Data)>> {
        let index = hmac::sign(&self.codec.index, key);
        self.decode_record(index.as_ref(), self.db.get(index.as_ref())?, now)
    }
    fn decode_record(
        &self,
        index: &[u8],
        record: Option<Vec<u8>>,
        now: i64,
    ) -> Result<Option<(i64, Data)>> {
        let Some(mut record) = record else {
            return Ok(None);
        };
        let (deadline, value) = self.codec.decode(index, &mut record)?;
        if deadline != 0 && deadline <= now {
            return Ok(None);
        }
        Ok(Some((deadline, Data::decode(value)?)))
    }

    pub fn command(&self, args: &[Vec<u8>]) -> Result<Reply> {
        self.command_with_publish(args, &|_, _| 0)
    }

    pub fn command_with_publish(&self, args: &[Vec<u8>], publish: &Publish<'_>) -> Result<Reply> {
        let (cmd, rest) = args.split_first().context("ERR empty command")?;
        let cmd = cmd.to_ascii_uppercase();
        if let (b"GET", [key]) = (cmd.as_slice(), rest) {
            return match self.read(key, now_ms()?)? {
                None => Ok(Reply::Value(None)),
                Some((_, Data::String(v))) => Ok(Reply::Value(Some(v))),
                Some(_) => Err(wrong_type()),
            };
        }
        let mut cache = self
            .writer
            .lock()
            .map_err(|_| anyhow!("KV writer unavailable"))?;
        let mut tx = RedisTransaction::new(
            self,
            now_micros()?,
            publish,
            matches!(cmd.as_slice(), b"EVAL" | b"EVALSHA"),
        );
        let result = dispatch(&mut cache, &mut tx, &cmd, rest);
        // Redis retains the successful commands preceding a script runtime error.
        tx.commit()?;
        result
    }

    /// Atomically reserve from the first ready list in the caller's key order.
    pub fn probe_lists(&self, probes: &[Vec<Vec<u8>>]) -> Result<Option<(usize, Reply)>> {
        let _writer = self
            .writer
            .lock()
            .map_err(|_| anyhow!("KV writer unavailable"))?;
        let mut tx = RedisTransaction::new(self, now_micros()?, &|_, _| 0, false);
        for (index, args) in probes.iter().enumerate() {
            let (cmd, rest) = args.split_first().context("ERR empty list probe")?;
            let cmd = cmd.to_ascii_uppercase();
            ensure!(
                matches!(
                    (cmd.as_slice(), rest.len()),
                    (b"LPOP" | b"RPOP", 1) | (b"LMOVE", 4) | (b"RPOPLPUSH", 2)
                ),
                "ERR invalid blocking list probe"
            );
            if let reply @ Reply::Value(Some(_)) = tx.call(&cmd, rest)? {
                tx.commit()?;
                return Ok(Some((index, reply)));
            }
        }
        Ok(None)
    }

    pub fn transaction(
        &self,
        commands: &[Vec<Vec<u8>>],
        publish: &Publish<'_>,
    ) -> Result<Vec<Reply>> {
        Ok(self
            .transaction_if_unchanged(commands, &[], publish)?
            .expect("no watched keys"))
    }

    /// Returns None when any watched key was modified or expired before EXEC.
    pub fn transaction_if_unchanged(
        &self,
        commands: &[Vec<Vec<u8>>],
        watched: &[WatchedKeys],
        publish: &Publish<'_>,
    ) -> Result<Option<Vec<Reply>>> {
        let mut cache = self
            .writer
            .lock()
            .map_err(|_| anyhow!("KV writer unavailable"))?;
        let micros = now_micros()?;
        if !watched.iter().all(|w| w.valid(self, micros / 1000)) {
            return Ok(None);
        }
        let mut tx = RedisTransaction::new(self, micros, publish, true);
        let mut budget = MAX_REPLY_BYTES;
        let mut replies = Vec::with_capacity(commands.len());
        for args in commands {
            tx.reply_budget = budget;
            let result = args
                .split_first()
                .context("ERR empty command")
                .and_then(|(cmd, rest)| {
                    if cmd.eq_ignore_ascii_case(b"UNWATCH") && rest.is_empty() {
                        return Ok(Reply::Ok);
                    }
                    dispatch(&mut cache, &mut tx, &cmd.to_ascii_uppercase(), rest)
                });
            let reply = result.unwrap_or_else(|err| Reply::Error(err.to_string()));
            match budget.checked_sub(reply.owned_bytes()) {
                Some(left) => {
                    budget = left;
                    replies.push(reply);
                }
                None => replies.push(Reply::Error("ERR transaction reply budget exceeded".into())),
            }
        }
        tx.commit()?;
        Ok(Some(replies))
    }
}

fn dispatch(
    cache: &mut script::Cache,
    tx: &mut RedisTransaction<'_>,
    cmd: &[u8],
    args: &[Vec<u8>],
) -> Result<Reply> {
    match cmd {
        b"EVAL" | b"EVALSHA" | b"SCRIPT" => cache.run(tx, cmd, args),
        _ => tx.call(cmd, args),
    }
}

fn deadline(now: i64, duration: i64, scale: i64) -> Result<i64> {
    duration
        .checked_mul(scale)
        .and_then(|v| now.checked_add(v))
        .context("ERR invalid expire time")
}

fn integer(s: &[u8]) -> Result<i64> {
    let n = std::str::from_utf8(s)
        .ok()
        .and_then(|s| s.parse::<i64>().ok())
        .context("ERR value is not an integer or out of range")?;
    ensure!(
        n.to_string().as_bytes() == s,
        "ERR value is not an integer or out of range"
    );
    Ok(n)
}

#[cfg(test)]
mod tests;
