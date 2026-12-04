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
    assert_eq!(command(&db, &["expire", "k", "33"])?, Reply::Count(0));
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
        command(&db, &["del", "l", "k", "l", "missing"])?,
        Reply::Count(2)
    );
    command(&db, &["set", "x", "v"])?;
    assert_eq!(command(&db, &["expire", "x", "-1"])?, Reply::Count(1));
    assert_eq!(command(&db, &["del", "x"])?, Reply::Count(0));
    for args in [
        &["set", "x", "v", "unknown"][..],
        &["expire", "x", "30", "xx"],
        &["set", "k", "v", "px", "0"],
        &["unsupported", "command"],
    ] {
        assert!(command(&db, args).is_err());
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
        command(&db, &["del", "other", "new"])?;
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

fn array(items: &[&str]) -> Reply {
    Reply::Array(items.iter().map(|s| s.as_bytes().to_vec()).collect())
}

#[test]
fn list_directions_counts_and_atomic_move() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = KvStore::open(KvMode::Memory, dir.path(), [5; 32], "lists")?;
    let cmd = |words: &[&str]| command(&db, words);
    assert_eq!(cmd(&["lpop", "missing", "2"])?, Reply::Value(None));
    assert_eq!(
        cmd(&["RPUSH", "q", "1", "2", "1", "3", "1"])?,
        Reply::Count(5)
    );
    assert_eq!(cmd(&["LREM", "q", "-2", "1"])?, Reply::Count(2));
    assert_eq!(cmd(&["LRANGE", "q", "0", "-1"])?, array(&["1", "2", "3"]));
    assert_eq!(cmd(&["LRANGE", "q", "1", "-99"])?, array(&[]));
    assert_eq!(cmd(&["LRANGE", "q", "-2", "999"])?, array(&["2", "3"]));
    assert_eq!(cmd(&["LPUSH", "q", "a", "b"])?, Reply::Count(5));
    assert_eq!(cmd(&["LMOVE", "q", "q", "RIGHT", "LEFT"])?, value("3"));
    assert_eq!(cmd(&["LPOP", "q", "2"])?, array(&["3", "b"]));
    assert_eq!(cmd(&["RPOP", "q", "2"])?, array(&["2", "1"]));
    cmd(&["SET", "string", "x"])?;
    let seq = db.sequence();
    assert!(
        cmd(&["LMOVE", "q", "string", "LEFT", "RIGHT"])
            .unwrap_err()
            .to_string()
            .starts_with("WRONGTYPE")
    );
    assert_eq!(db.sequence(), seq);
    assert_eq!(cmd(&["LLEN", "q"])?, Reply::Count(1));
    assert_eq!(cmd(&["RPOP", "q"])?, value("a"));
    assert_eq!(cmd(&["DEL", "q"])?, Reply::Count(0));
    Ok(())
}

#[test]
fn conditional_sets_and_counters_preserve_redis_types_and_deadlines() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = KvStore::open(KvMode::Memory, dir.path(), [9; 32], "locks")?;
    let cmd = |words: &[&str]| command(&db, words);
    assert_eq!(
        cmd(&["SET", "lock", "1", "XX", "EX", "10"])?,
        Reply::Value(None)
    );
    assert_eq!(cmd(&["SET", "lock", "1", "NX", "PX", "60000"])?, Reply::Ok);
    let original = db.read(b"lock", now_ms()?)?.unwrap().0;
    assert_eq!(cmd(&["SET", "lock", "4", "NX"])?, Reply::Value(None));
    assert_eq!(cmd(&["INCR", "lock"])?, Reply::Count(2));
    assert_eq!(db.read(b"lock", now_ms()?)?.unwrap().0, original);
    assert_eq!(cmd(&["SET", "lock", "3", "XX"])?, Reply::Ok);
    assert_eq!(db.read(b"lock", now_ms()?)?.unwrap().0, 0);
    cmd(&["SET", "lock", "9223372036854775807"])?;
    assert!(cmd(&["INCR", "lock"]).is_err());
    assert_eq!(cmd(&["GET", "lock"])?, value("9223372036854775807"));
    cmd(&["LPUSH", "typed", "job"])?;
    assert!(
        cmd(&["GET", "typed"])
            .unwrap_err()
            .to_string()
            .starts_with("WRONGTYPE")
    );
    assert!(
        cmd(&["INCR", "typed"])
            .unwrap_err()
            .to_string()
            .starts_with("WRONGTYPE")
    );
    cmd(&["SET", "typed", "string", "XX"])?;
    assert_eq!(cmd(&["GET", "typed"])?, value("string"));
    Ok(())
}

#[test]
fn moved_job_and_destination_deadline_recover_together() -> Result<()> {
    for mode in [KvMode::Disk, KvMode::Memory] {
        let dir = tempfile::tempdir()?;
        let db = KvStore::open(mode, &dir.path().join("db"), [1; 32], "workers")?;
        command(&db, &["RPUSH", "jobs", "sensitive-job-canary"])?;
        command(&db, &["RPUSH", "processing", "existing"])?;
        command(&db, &["EXPIRE", "processing", "99"])?;
        let expiry = db.read(b"processing", now_ms()?)?.unwrap().0;
        let (seq, files) = db.checkpoint()?;
        assert_eq!(
            command(&db, &["LMOVE", "jobs", "processing", "LEFT", "RIGHT"])?,
            value("sensitive-job-canary")
        );
        let (end, wal) = db.wal_since(seq)?.unwrap();
        assert_eq!(end, seq + 2);
        assert!(
            !wal.windows(b"sensitive-job-canary".len())
                .any(|s| s == b"sensitive-job-canary")
        );
        let restored = KvStore::from_checkpoint(
            mode,
            &dir.path().join("recover"),
            [1; 32],
            "workers",
            seq,
            files,
        )?;
        restored.apply_wal(seq, end, &wal)?;
        assert_eq!(command(&restored, &["LLEN", "jobs"])?, Reply::Count(0));
        assert_eq!(
            command(&restored, &["LRANGE", "processing", "0", "-1"])?,
            array(&["existing", "sensitive-job-canary"])
        );
        assert_eq!(restored.read(b"processing", now_ms()?)?.unwrap().0, expiry);
    }
    Ok(())
}

#[test]
fn competing_workers_claim_each_job_once() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = Arc::new(KvStore::open(
        KvMode::Memory,
        dir.path(),
        [3; 32],
        "workers",
    )?);
    for i in 0..32 {
        command(&db, &["RPUSH", "jobs", &i.to_string()])?;
    }
    std::thread::scope(|s| -> Result<()> {
        let workers: Vec<_> = (0..4)
            .map(|_| {
                s.spawn(|| -> Result<Vec<Vec<u8>>> {
                    let mut claimed = Vec::new();
                    while let Reply::Value(Some(job)) =
                        command(&db, &["LMOVE", "jobs", "claimed", "LEFT", "RIGHT"])?
                    {
                        claimed.push(job);
                    }
                    Ok(claimed)
                })
            })
            .collect();
        let mut all = HashSet::new();
        for worker in workers {
            for job in worker.join().unwrap()? {
                assert!(all.insert(job));
            }
        }
        assert_eq!(all.len(), 32);
        Ok(())
    })?;
    assert_eq!(command(&db, &["LLEN", "claimed"])?, Reply::Count(32));
    Ok(())
}

#[test]
fn script_cache_errors_and_read_your_writes() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = KvStore::open(KvMode::Memory, dir.path(), [7; 32], "script")?;
    let cmd = |words: &[&str]| command(&db, words);
    let body = "local id=redis.call('INCR',KEYS[1]); redis.call('RPUSH',KEYS[2],ARGV[1]); return {id,redis.call('LPOP',KEYS[2]),redis.call('GET','missing')}";
    let Reply::Value(Some(sha)) = cmd(&["SCRIPT", "LOAD", body])? else {
        panic!("expected sha")
    };
    let sha = std::str::from_utf8(&sha)?;
    assert_eq!(
        cmd(&["SCRIPT", "EXISTS", sha, "missing"])?,
        Reply::Nested(vec![Reply::Count(1), Reply::Count(0)])
    );
    assert_eq!(
        cmd(&["EVALSHA", sha, "2", "counter", "queue", "job"])?,
        Reply::Nested(vec![Reply::Count(1), value("job"), Reply::Value(None)])
    );
    assert!(
        cmd(&[
            "EVAL",
            "redis.call('INCR','counter'); error('job failed')",
            "0"
        ])
        .is_err()
    );
    assert_eq!(cmd(&["GET", "counter"])?, value("2"));
    assert_eq!(cmd(&["SCRIPT", "FLUSH"])?, Reply::Ok);
    assert!(
        cmd(&["EVALSHA", sha, "0"])
            .unwrap_err()
            .to_string()
            .starts_with("NOSCRIPT")
    );
    Ok(())
}

#[test]
fn vm_has_bounded_execution_and_isolated_globals() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = KvStore::open(KvMode::Memory, dir.path(), [7; 32], "safe")?;
    let cmd = |words: &[&str]| command(&db, words);
    assert_eq!(
        cmd(&[
            "EVAL",
            "return {type(os),type(io),type(require),type(debug),type(dofile),type(loadstring),type(getfenv),type(pcall)}",
            "0"
        ])?,
        Reply::Nested(vec![value("nil"); 8])
    );
    assert_eq!(
        cmd(&["EVAL", "hello='once';return hello", "0"])?,
        value("once")
    );
    assert_eq!(cmd(&["EVAL", "return hello", "0"])?, Reply::Value(None));
    assert!(
        cmd(&["EVAL", "while true do end", "0"])
            .unwrap_err()
            .to_string()
            .contains("budget")
    );
    assert_eq!(
        cmd(&[
            "EVAL",
            "return cmsgpack.unpack(cmsgpack.pack(cjson.decode('[4,5]')))",
            "0"
        ])?,
        Reply::Nested(vec![Reply::Count(4), Reply::Count(5)])
    );
    Ok(())
}

#[test]
fn multi_keeps_command_errors_local_and_delivers_publish_after_commit() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = KvStore::open(KvMode::Disk, dir.path(), [7; 32], "multi")?;
    let observed = std::cell::Cell::new(false);
    let notify = |channel: &[u8], msg: Option<&[u8]>| {
        assert_eq!(channel, b"jobs");
        if let Some(body) = msg {
            assert_eq!(body, b"ready");
            assert_eq!(command(&db, &["GET", "id"]).unwrap(), value("42"));
            observed.set(true);
        }
        3
    };
    let batch = [
        vec!["SET", "id", "41"],
        vec!["RPUSH", "id", "bad"],
        vec!["INCR", "id"],
        vec!["PUBLISH", "jobs", "ready"],
    ]
    .into_iter()
    .map(|cmd| cmd.into_iter().map(|s| s.as_bytes().to_vec()).collect())
    .collect::<Vec<_>>();
    let replies = db.transaction(&batch, &notify)?;
    assert!(matches!(
        replies.as_slice(),
        [
            Reply::Ok,
            Reply::Error(_),
            Reply::Count(42),
            Reply::Count(3)
        ]
    ));
    assert!(observed.get());
    Ok(())
}

#[test]
fn watches_detect_expiry_and_aba_and_ignore_unrelated_keys() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = KvStore::open(KvMode::Memory, dir.path(), [7; 32], "optimistic")?;
    let watch = || db.watch(&[b"k".to_vec()]);
    let exec = |watch| {
        db.transaction_if_unchanged(
            &[vec![b"INCR".to_vec(), b"commits".to_vec()]],
            &[watch],
            &|_, _| 0,
        )
    };
    let absent = watch()?;
    command(&db, &["SET", "other", "ok"])?;
    assert_eq!(exec(absent)?, Some(vec![Reply::Count(1)]));
    let absent = watch()?;
    command(&db, &["SET", "k", "1"])?;
    command(&db, &["DEL", "k"])?;
    assert_eq!(exec(absent)?, None);
    command(&db, &["SET", "k", "same"])?;
    let changed = watch()?;
    let identical = watch()?;
    command(&db, &["SET", "k", "same"])?;
    assert_eq!(exec(changed)?, None);
    assert_eq!(exec(identical)?, None);
    command(&db, &["SET", "k", "expired", "PX", "10"])?;
    let expiring = watch()?;
    std::thread::sleep(std::time::Duration::from_millis(20));
    assert_eq!(exec(expiring)?, None);
    assert_eq!(exec(watch()?)?, Some(vec![Reply::Count(2)]));
    Ok(())
}

#[test]
fn time_is_frozen_across_eval_and_exec_and_mget_preserves_nils() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = KvStore::open(KvMode::Memory, dir.path(), [7; 32], "timed")?;
    let cmd = |words: &[&str]| command(&db, words);
    let result = cmd(&[
        "EVAL",
        "local a=redis.call('TIME');local b=redis.call('TIME');return a[1]==b[1] and a[2]==b[2]",
        "0",
    ])?;
    assert_eq!(result, Reply::Count(1));
    let ticks = db.transaction(&[vec![b"TIME".to_vec()], vec![b"TIME".to_vec()]], &|_, _| 0)?;
    assert_eq!(ticks[0], ticks[1]);
    let Reply::Array(parts) = &ticks[0] else {
        panic!("expected TIME pair")
    };
    assert!(integer(&parts[0])? >= now_ms()? / 1000 - 1);
    assert!((0..1_000_000).contains(&integer(&parts[1])?));
    cmd(&["SETEX", "a", "60", "v"])?;
    cmd(&["LPUSH", "list", "v"])?;
    assert_eq!(
        cmd(&["MGET", "a", "list", "missing", "a"])?,
        Reply::Nested(vec![
            value("v"),
            Reply::Value(None),
            Reply::Value(None),
            value("v")
        ])
    );
    Ok(())
}

#[test]
fn amplified_reads_are_bounded_and_exec_commits_later_commands() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = KvStore::open(KvMode::Memory, dir.path(), [7; 32], "limits")?;
    let key = b"k".to_vec();
    db.command(&[b"SET".to_vec(), key.clone(), vec![0x42; 1024 * 1024]])?;
    let repeated = (0..17).map(|_| key.clone());
    let mget = std::iter::once(b"MGET".to_vec())
        .chain(repeated)
        .collect::<Vec<_>>();
    assert!(db.command(&mget).unwrap_err().to_string().contains("limit"));
    let mut commands = vec![vec![b"GET".to_vec(), key]; 17];
    commands.push(vec![b"SET".to_vec(), b"after".to_vec(), b"saved".to_vec()]);
    let replies = db.transaction(&commands, &|_, _| 0)?;
    assert!(matches!(&replies[16], Reply::Error(_)));
    assert_eq!(command(&db, &["GET", "after"])?, value("saved"));
    Ok(())
}

#[test]
fn blocking_probe_reserves_only_first_ready_list() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = KvStore::open(KvMode::Memory, dir.path(), [7; 32], "priorities")?;
    let probes = vec![
        vec![b"LPOP".to_vec(), b"a".to_vec()],
        vec![b"LPOP".to_vec(), b"b".to_vec()],
    ];
    assert_eq!(db.probe_lists(&probes)?, None);
    command(&db, &["RPUSH", "b", "second"])?;
    command(&db, &["RPUSH", "a", "first"])?;
    assert_eq!(db.probe_lists(&probes)?, Some((0, value("first"))));
    assert_eq!(db.probe_lists(&probes)?, Some((1, value("second"))));
    Ok(())
}
