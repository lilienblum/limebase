//! Authenticated KV records stored in RocksDB.
pub mod archive;
mod backup;

use anyhow::{Context, Result, anyhow, bail, ensure};
use ring::{
    aead, hmac,
    rand::{SecureRandom, SystemRandom},
};
use rocksdb::{DB, Env, Options, WriteBatch, WriteOptions, compaction_filter::Decision};
use std::{
    collections::{HashMap, HashSet},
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

#[derive(Debug, PartialEq, Eq)]
pub enum Reply {
    Value(Option<Vec<u8>>),
    Count(i64),
    Ok,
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
        let encryption = hmac::sign(&scoped, b"kv/value-aead/v1");
        let cipher = aead::UnboundKey::new(&aead::AES_256_GCM, encryption.as_ref()).unwrap();
        Self {
            index,
            cipher: aead::LessSafeKey::new(cipher),
            rng: SystemRandom::new(),
        }
    }

    fn encode(&self, key: &[u8], expires: i64, value: &[u8]) -> Result<Vec<u8>> {
        let mut nonce = [0; 12];
        self.rng
            .fill(&mut nonce)
            .map_err(|_| anyhow!("KV nonce generation failed"))?;
        let mut record = Vec::with_capacity(12 + 8 + value.len() + 16);
        record.extend(nonce);
        record.extend(expires.to_be_bytes());
        record.extend(value);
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
    writer: Mutex<()>,
    options: WriteOptions,
    statistics: Options,
    // A logical in-memory snapshot contains current records only. Align its new
    // native sequence numbers with the original archive after a restore.
    sequence_offset: u64,
    pub(crate) confirmed_sequence: AtomicU64,
    _memory_dir: Option<tempfile::TempDir>,
}

fn now_ms() -> Result<i64> {
    Ok(SystemTime::now()
        .duration_since(UNIX_EPOCH)?
        .as_millis()
        .try_into()?)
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
            db.put_opt(MARKER, codec.encode(MARKER, 0, b"")?, &options)?;
        }
        Ok(Self {
            db,
            mode,
            codec,
            writer: Mutex::new(()),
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

    fn read_live<T>(&self, key: &[u8], now: i64, f: impl FnOnce(&[u8]) -> T) -> Result<Option<T>> {
        let Some(mut record) = self.db.get(key)? else {
            return Ok(None);
        };
        let (deadline, value) = self.codec.decode(key, &mut record)?;
        Ok((deadline == 0 || deadline > now).then(|| f(value)))
    }

    fn contains_live(&self, key: &[u8], now: i64) -> Result<bool> {
        Ok(self.read_live(key, now, |_| ())?.is_some())
    }

    pub fn command(&self, args: &[Vec<u8>]) -> Result<Reply> {
        let (cmd, rest) = args.split_first().context("ERR empty command")?;
        let cmd = cmd.to_ascii_uppercase();
        let key_hash = |k: &[u8]| hmac::sign(&self.codec.index, k);
        match (cmd.as_slice(), rest) {
            (b"GET", [key]) => {
                return Ok(Reply::Value(self.read_live(
                    key_hash(key).as_ref(),
                    now_ms()?,
                    <[u8]>::to_vec,
                )?));
            }
            (b"EXISTS", [key]) => {
                return Ok(Reply::Count(i64::from(
                    self.contains_live(key_hash(key).as_ref(), now_ms()?)?,
                )));
            }
            _ => {}
        }
        let _guard = self
            .writer
            .lock()
            .map_err(|_| anyhow!("KV writer unavailable"))?;
        let now = now_ms()?;
        match (cmd.as_slice(), rest) {
            (b"SET", [key, value, options @ ..]) => {
                let expiry = match options {
                    [] => 0,
                    [unit, amount]
                        if unit.eq_ignore_ascii_case(b"EX") || unit.eq_ignore_ascii_case(b"PX") =>
                    {
                        let scale = if unit.eq_ignore_ascii_case(b"EX") {
                            1000
                        } else {
                            1
                        };
                        let duration = integer(amount)?;
                        ensure!(duration > 0, "ERR invalid expire time in SET");
                        deadline(now, duration, scale)?
                    }
                    _ => bail!(
                        "ERR unsupported SET options (expected EX seconds or PX milliseconds)"
                    ),
                };
                let key = key_hash(key);
                self.db.put_opt(
                    key.as_ref(),
                    self.codec.encode(key.as_ref(), expiry, value)?,
                    &self.options,
                )?;
                Ok(Reply::Ok)
            }
            (b"UNLINK", keys) if !keys.is_empty() => {
                let mut batch = WriteBatch::default();
                let mut seen = HashSet::new();
                for key in keys {
                    if seen.insert(key) {
                        let key = key_hash(key);
                        if self.contains_live(key.as_ref(), now)? {
                            batch.delete(key.as_ref());
                        }
                    }
                }
                let count = batch.len();
                if count > 0 {
                    self.db.write_opt(batch, &self.options)?;
                }
                Ok(Reply::Count(count as i64))
            }
            (b"EXISTS", keys) if !keys.is_empty() => {
                let mut occurrences = HashMap::new();
                for key in keys {
                    *occurrences.entry(key).or_insert(0) += 1;
                }
                let mut count = 0;
                for (key, times) in occurrences {
                    if self
                        .read_live(key_hash(key).as_ref(), now, |_| ())?
                        .is_some()
                    {
                        count += times;
                    }
                }
                Ok(Reply::Count(count))
            }
            (b"GET" | b"SET" | b"UNLINK" | b"EXISTS", _) => {
                bail!("ERR wrong number of arguments or unsupported options")
            }
            _ => bail!("ERR unsupported command"),
        }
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
mod tests {
    use super::*;
    fn command(db: &KvStore, words: &[&str]) -> Result<Reply> {
        db.command(
            &words
                .iter()
                .map(|s| s.as_bytes().to_vec())
                .collect::<Vec<_>>(),
        )
    }
    fn value(text: &str) -> Reply {
        Reply::Value(Some(text.as_bytes().to_vec()))
    }

    #[test]
    fn set_expire_delete_and_options() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let db = KvStore::open(KvMode::Memory, temp.path(), [2; 32], "kv/memory/test")?;
        assert_eq!(command(&db, &["get", "k"])?, Reply::Value(None));
        assert_eq!(command(&db, &["exists", "k"])?, Reply::Count(0));
        command(&db, &["set", "k", "old", "px", "1"])?;
        command(&db, &["set", "k", "new"])?;
        command(&db, &["set", "stale", "old", "px", "1"])?;
        std::thread::sleep(std::time::Duration::from_millis(5));
        db.db.compact_range(None::<&[u8]>, None::<&[u8]>);
        assert_eq!(command(&db, &["get", "k"])?, value("new"));
        let stale_index = hmac::sign(&db.codec.index, b"stale");
        assert!(db.db.get(stale_index.as_ref())?.is_none());
        command(&db, &["set", "l", "v", "ex", "99"])?;
        assert_eq!(
            command(&db, &["exists", "l", "l", "missing"])?,
            Reply::Count(2)
        );
        assert_eq!(
            command(&db, &["unlink", "l", "k", "l", "missing"])?,
            Reply::Count(2)
        );
        command(&db, &["set", "x", "v"])?;
        assert_eq!(command(&db, &["unlink", "x"])?, Reply::Count(1));
        assert_eq!(command(&db, &["unlink", "x"])?, Reply::Count(0));
        for args in [
            &["set", "x", "v", "nx"][..],
            &["expire", "x", "30"],
            &["del", "x"],
            &["set", "k", "v", "px", "0"],
            &["hget", "k", "field"],
        ] {
            assert!(command(&db, args).is_err());
        }
        Ok(())
    }

    #[test]
    fn compaction_of_expired_versions_preserves_concurrent_overwrites() -> Result<()> {
        for mode in [KvMode::Memory, KvMode::Disk] {
            let temp = tempfile::tempdir()?;
            let db = KvStore::open(mode, temp.path(), [3; 32], "compaction")?;
            let keys: Vec<_> = (0..32).map(|i| format!("key-{i}")).collect();
            // Flush known-expired records to an SST before racing compaction
            // against writes to the same keys in the current memtable.
            let mut expired = WriteBatch::default();
            for key in keys.iter().map(String::as_str).chain(["expired-only"]) {
                let index = hmac::sign(&db.codec.index, key.as_bytes());
                expired.put(
                    index.as_ref(),
                    db.codec.encode(index.as_ref(), 1, &[0; 4096])?,
                );
            }
            db.db.write_opt(expired, &db.options)?;
            db.db.flush()?;
            let start = std::sync::Barrier::new(2);
            std::thread::scope(|scope| -> Result<()> {
                scope.spawn(|| {
                    start.wait();
                    db.db.compact_range(None::<&[u8]>, None::<&[u8]>);
                });
                start.wait();
                for key in &keys {
                    command(&db, &["SET", key, "replacement"])?;
                }
                Ok(())
            })?;
            for key in keys {
                assert_eq!(command(&db, &["GET", &key])?, value("replacement"));
            }
            let expired_only = hmac::sign(&db.codec.index, b"expired-only");
            assert!(db.db.get(expired_only.as_ref())?.is_none());
        }
        Ok(())
    }

    #[test]
    fn missing_archived_rocksdb_wals_require_a_new_checkpoint() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let open = || KvStore::open(KvMode::Disk, temp.path(), [4; 32], "kv/disk/test");
        let db = open()?;
        let confirmed = db.sequence();
        for value in ["first", "second", "third"] {
            command(&db, &["SET", "key", value])?;
            db.db.flush()?;
        }
        drop(db);
        // Expire the closed log files while the DB is offline, exactly the
        // files reclaimed by RocksDB's time/size retention policy.
        let mut removed = 0;
        for entry in std::fs::read_dir(temp.path().join("archive"))? {
            let path = entry?.path();
            if path.extension().is_some_and(|s| s == "log") {
                std::fs::remove_file(path)?;
                removed += 1;
            }
        }
        assert!(removed > 0);
        let db = open()?;
        command(&db, &["SET", "key", "latest"])?;
        assert!(db.wal_since(confirmed)?.is_none());
        assert_eq!(db.checkpoint()?.0, db.sequence());
        Ok(())
    }

    #[test]
    fn checkpoint_wal_and_expiry_survive_restore() -> Result<()> {
        for mode in [KvMode::Memory, KvMode::Disk] {
            let temp = tempfile::tempdir()?;
            let path = temp.path().join("primary");
            let db = KvStore::open(mode, &path, [5; 32], "sessions")?;
            command(
                &db,
                &[
                    "set",
                    "private-key-canary",
                    "sensitive-value-canary",
                    "px",
                    "1",
                ],
            )?;
            command(&db, &["set", "other", "here"])?;
            let (_, initial_wal) = db.wal_since(1)?.context("missing initial WAL")?;
            let (seq, files) = db.checkpoint()?;
            for file in files.iter().map(|(_, f)| f).chain([&initial_wal]) {
                for needle in ["private-key-canary", "sensitive-value-canary"] {
                    assert!(!file.windows(needle.len()).any(|s| s == needle.as_bytes()));
                }
            }
            command(&db, &["set", "new", "after"])?;
            command(&db, &["unlink", "other", "new"])?;
            command(&db, &["set", "new", "latest"])?;
            let (end, wal) = db.wal_since(seq)?.unwrap();
            let restored = KvStore::from_checkpoint(
                mode,
                &temp.path().join("restored"),
                [5; 32],
                "sessions",
                seq,
                files,
            )?;
            restored.apply_wal(seq, end, &wal)?;
            std::thread::sleep(std::time::Duration::from_millis(3));
            assert_eq!(
                command(&restored, &["get", "private-key-canary"])?,
                Reply::Value(None)
            );
            assert_eq!(command(&restored, &["get", "new"])?, value("latest"));
            assert_eq!(command(&restored, &["get", "other"])?, Reply::Value(None));
            command(&restored, &["set", "more", "new"])?;
            assert_eq!(restored.wal_since(end)?.unwrap().0, end + 1);
            if mode == KvMode::Disk {
                drop(db);
                assert!(KvStore::open(mode, &path, [6; 32], "sessions").is_err());
                let reopened = KvStore::open(mode, &path, [5; 32], "sessions")?;
                assert_eq!(command(&reopened, &["get", "new"])?, value("latest"));
            }
        }
        Ok(())
    }
}
