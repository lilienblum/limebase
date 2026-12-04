use super::*;
use crate::kv::{KvMode, KvStore};

fn run(db: &KvStore, args: &[&str]) -> Result<Reply> {
    db.command(
        &args
            .iter()
            .map(|s| s.as_bytes().to_vec())
            .collect::<Vec<_>>(),
    )
}

fn array(elements: &[&str]) -> Reply {
    Reply::Array(elements.iter().map(|s| s.as_bytes().to_vec()).collect())
}

#[test]
fn sorted_set_rank_score_limits_and_pop_order() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let store = KvStore::open(KvMode::Memory, dir.path(), [5; 32], "test")?;
    let cmd = |args: &[&str]| run(&store, args);
    assert_eq!(
        cmd(&[
            "ZADD",
            "scheduled",
            "10",
            "z",
            "5",
            "a",
            "10",
            "b",
            "+inf",
            "last"
        ])?,
        Reply::Count(4)
    );
    assert_eq!(
        cmd(&["ZRANGE", "scheduled", "-2", "-1"])?,
        array(&["z", "last"])
    );
    assert_eq!(cmd(&["ZRANGE", "scheduled", "0", "-9"])?, array(&[]));
    assert_eq!(
        cmd(&[
            "ZRANGE",
            "scheduled",
            "-inf",
            "10",
            "BYSCORE",
            "LIMIT",
            "1",
            "1"
        ])?,
        array(&["b"])
    );
    assert_eq!(
        cmd(&[
            "ZRANGE",
            "scheduled",
            "+inf",
            "(5",
            "BYSCORE",
            "REV",
            "LIMIT",
            "1",
            "-1",
            "WITHSCORES"
        ])?,
        array(&["z", "10", "b", "10"])
    );
    assert_eq!(cmd(&["ZCOUNT", "scheduled", "(5", "10"])?, Reply::Count(2));
    assert_eq!(
        cmd(&["ZADD", "scheduled", "XX", "INCR", "1", "missing"])?,
        Reply::Value(None)
    );
    assert_eq!(
        cmd(&["ZADD", "scheduled", "NX", "20", "a"])?,
        Reply::Count(0)
    );
    assert_eq!(
        cmd(&["ZADD", "scheduled", "GT", "CH", "11", "b"])?,
        Reply::Count(1)
    );
    assert!(cmd(&["ZADD", "scheduled", "1", "ghost", "NaN", "another"]).is_err());
    assert_eq!(cmd(&["ZSCORE", "scheduled", "ghost"])?, Reply::Value(None));
    assert_eq!(
        cmd(&["ZREM", "scheduled", "last", "missing"])?,
        Reply::Count(1)
    );
    assert_eq!(
        cmd(&["ZPOPMIN", "scheduled", "2"])?,
        array(&["a", "5", "z", "10"])
    );
    assert_eq!(cmd(&["ZPOPMIN", "scheduled"])?, array(&["b", "11"]));
    assert_eq!(cmd(&["DEL", "scheduled"])?, Reply::Count(0));
    assert!(cmd(&["ZRANGE", "absent", "0", "-1", "LIMIT", "0", "1"]).is_err());
    Ok(())
}

#[test]
fn hashes_and_sets_preserve_types_counts_and_ttl() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let store = KvStore::open(KvMode::Memory, dir.path(), [7; 32], "test")?;
    let cmd = |args: &[&str]| run(&store, args);
    assert_eq!(
        cmd(&["HSET", "h", "field", "v", "field", "v2", "n", "4"])?,
        Reply::Count(2)
    );
    assert_eq!(cmd(&["HGETALL", "h"])?, array(&["field", "v2", "n", "4"]));
    assert_eq!(cmd(&["HINCRBY", "h", "n", "-2"])?, Reply::Count(2));
    assert!(cmd(&["HINCRBY", "h", "field", "2"]).is_err());
    assert!(cmd(&["HINCRBY", "h", "n", "9223372036854775807"]).is_err());
    assert_eq!(cmd(&["HGET", "h", "n"])?, Reply::Value(Some(b"2".to_vec())));
    assert!(cmd(&["SADD", "h", "x"]).is_err());
    assert!(cmd(&["GET", "h"]).is_err());
    assert_eq!(cmd(&["HDEL", "h", "field", "n", "n"])?, Reply::Count(2));
    assert_eq!(cmd(&["SADD", "h", "x", "x", "y"])?, Reply::Count(2));
    assert_eq!(cmd(&["SREM", "h", "x", "x"])?, Reply::Count(1));
    assert_eq!(cmd(&["EXPIRE", "h", "60"])?, Reply::Count(1));
    let (expiry, _) = store.read(b"h", 0)?.unwrap();
    assert!(expiry > 0);
    assert_eq!(cmd(&["SADD", "h", "z"])?, Reply::Count(1));
    assert_eq!(cmd(&["SMEMBERS", "h"])?, array(&["y", "z"]));
    // Type-specific mutation retains the existing absolute deadline.
    assert_eq!(store.read(b"h", 0)?.unwrap().0, expiry);
    assert_eq!(cmd(&["SREM", "h", "y", "z"])?, Reply::Count(2));
    assert_eq!(cmd(&["EXPIRE", "h", "60"])?, Reply::Count(0));
    Ok(())
}

#[test]
fn typed_collections_round_trip_checkpoint_then_wal() -> Result<()> {
    for mode in [KvMode::Disk, KvMode::Memory] {
        let dir = tempfile::tempdir()?;
        let store = KvStore::open(mode, &dir.path().join("data"), [9; 32], "test")?;
        run(
            &store,
            &["ZADD", "schedule", "-inf", "start", "+inf", "end"],
        )?;
        run(&store, &["HSET", "job", "attempt", "1"])?;
        let (seq, files) = store.checkpoint()?;
        run(&store, &["SADD", "done", "abc"])?;
        run(&store, &["HINCRBY", "job", "attempt", "1"])?;
        let (end, batch) = store.wal_since(seq)?.context("expected WAL")?;
        let restored = KvStore::from_checkpoint(
            mode,
            &dir.path().join("recovered"),
            [9; 32],
            "test",
            seq,
            files,
        )?;
        restored.apply_wal(seq, end, &batch)?;
        assert_eq!(run(&restored, &["SMEMBERS", "done"])?, array(&["abc"]));
        assert_eq!(
            run(&restored, &["HGET", "job", "attempt"])?,
            Reply::Value(Some(b"2".to_vec()))
        );
        assert_eq!(
            run(
                &restored,
                &["ZRANGEBYSCORE", "schedule", "-inf", "+inf", "WITHSCORES"]
            )?,
            array(&["start", "-inf", "end", "inf"])
        );
    }
    Ok(())
}
