//! Collection records share the key's type, expiry and atomic commit boundary.
use super::{Data, RedisTransaction, Reply, index_range, integer, wrong_type};
use anyhow::{Context, Result, bail, ensure};
use std::collections::{BTreeMap, BTreeSet};

pub(super) fn execute(
    tx: &mut RedisTransaction<'_>,
    cmd: &[u8],
    args: &[Vec<u8>],
) -> Result<Reply> {
    let (key, fields) = args
        .split_first()
        .context("ERR wrong number of arguments")?;
    match cmd {
        b"HSET" | b"HMSET" | b"HMGET" | b"HSETNX" | b"HGET" | b"HDEL" | b"HGETALL" | b"HKEYS"
        | b"HVALS" | b"HLEN" | b"HEXISTS" | b"HINCRBY" => hash(tx, cmd, key, fields),
        b"SADD" | b"SREM" | b"SMEMBERS" | b"SCARD" | b"SISMEMBER" => set(tx, cmd, key, fields),
        b"ZADD" | b"ZREM" | b"ZPOPMIN" | b"ZRANGE" | b"ZRANGEBYSCORE" | b"ZREVRANGEBYSCORE"
        | b"ZREVRANGE" | b"ZCARD" | b"ZSCORE" | b"ZCOUNT" | b"ZINCRBY" | b"ZREMRANGEBYRANK"
        | b"ZREMRANGEBYSCORE" => sorted_set(tx, cmd, key, fields),
        _ => bail!("ERR unsupported command"),
    }
}

fn hash(tx: &mut RedisTransaction<'_>, cmd: &[u8], key: &[u8], args: &[Vec<u8>]) -> Result<Reply> {
    let (expiry, mut values) = match tx.read(key)? {
        Some((expiry, Data::Hash(values))) => (expiry, values),
        None => (0, BTreeMap::new()),
        _ => return Err(wrong_type()),
    };
    match (cmd, args) {
        (b"HSET" | b"HMSET", pairs) if !pairs.is_empty() && pairs.len().is_multiple_of(2) => {
            let mut added = 0;
            for [field, value] in pairs.as_chunks::<2>().0 {
                added += i64::from(values.insert(field.clone(), value.clone()).is_none());
            }
            tx.put(key, expiry, Data::Hash(values))?;
            Ok(if cmd == b"HMSET" {
                Reply::Ok
            } else {
                Reply::Count(added)
            })
        }
        (b"HDEL", fields) if !fields.is_empty() => {
            let removed = fields
                .iter()
                .filter(|f| values.remove(*f).is_some())
                .count();
            if removed > 0 {
                if values.is_empty() {
                    tx.delete(key);
                } else {
                    tx.put(key, expiry, Data::Hash(values))?;
                }
            }
            Ok(Reply::Count(removed as i64))
        }
        (b"HINCRBY", [field, amount]) => {
            let increment = integer(amount)?;
            let prior = match values.get(field) {
                Some(value) => integer(value).context("ERR hash value is not an integer")?,
                None => 0,
            };
            let next = prior
                .checked_add(increment)
                .context("ERR increment would overflow")?;
            values.insert(field.clone(), next.to_string().into_bytes());
            tx.put(key, expiry, Data::Hash(values))?;
            Ok(Reply::Count(next))
        }
        (b"HSETNX", [field, value]) => {
            if values.contains_key(field) {
                return Ok(Reply::Count(0));
            }
            values.insert(field.clone(), value.clone());
            tx.put(key, expiry, Data::Hash(values))?;
            Ok(Reply::Count(1))
        }
        (b"HMGET", fields) if !fields.is_empty() => {
            // Account for repeated fields before cloning any bulk values.
            let bytes = fields.iter().fold(0usize, |n, field| {
                n.saturating_add(std::mem::size_of::<Reply>())
                    .saturating_add(values.get(field).map_or(0, Vec::len))
            });
            ensure!(
                bytes <= tx.reply_budget.min(super::MAX_REPLY_BYTES),
                "ERR reply exceeds size limit"
            );
            Ok(Reply::Nested(
                fields
                    .iter()
                    .map(|field| Reply::Value(values.get(field).cloned()))
                    .collect(),
            ))
        }
        (b"HGET", [field]) => Ok(Reply::Value(values.remove(field))),
        (b"HEXISTS", [field]) => Ok(Reply::Count(i64::from(values.contains_key(field)))),
        (b"HKEYS", []) => Ok(Reply::Array(values.into_keys().collect())),
        (b"HVALS", []) => Ok(Reply::Array(values.into_values().collect())),
        (b"HLEN", []) => Ok(Reply::Count(values.len() as i64)),
        (b"HGETALL", []) => Ok(Reply::Array(
            values.into_iter().flat_map(|(k, v)| [k, v]).collect(),
        )),
        _ => bail!("ERR wrong number of arguments"),
    }
}

fn set(tx: &mut RedisTransaction<'_>, cmd: &[u8], key: &[u8], args: &[Vec<u8>]) -> Result<Reply> {
    let (expiry, mut values) = match tx.read(key)? {
        Some((expiry, Data::Set(values))) => (expiry, values),
        None => (0, BTreeSet::new()),
        _ => return Err(wrong_type()),
    };
    match (cmd, args) {
        (b"SADD" | b"SREM", members) if !members.is_empty() => {
            let changed = if cmd == b"SADD" {
                members
                    .iter()
                    .filter(|m| values.insert((*m).clone()))
                    .count()
            } else {
                members.iter().filter(|m| values.remove(*m)).count()
            };
            if changed > 0 {
                if values.is_empty() {
                    tx.delete(key);
                } else {
                    tx.put(key, expiry, Data::Set(values))?;
                }
            }
            Ok(Reply::Count(changed as i64))
        }
        (b"SMEMBERS", []) => Ok(Reply::Array(values.into_iter().collect())),
        (b"SCARD", []) => Ok(Reply::Count(values.len() as i64)),
        (b"SISMEMBER", [member]) => Ok(Reply::Count(i64::from(values.contains(member)))),
        _ => bail!("ERR wrong number of arguments"),
    }
}

type Scores = BTreeMap<Vec<u8>, f64>;

fn sorted_set(
    tx: &mut RedisTransaction<'_>,
    cmd: &[u8],
    key: &[u8],
    args: &[Vec<u8>],
) -> Result<Reply> {
    let (expiry, mut scores) = match tx.read(key)? {
        Some((expiry, Data::SortedSet(scores))) => (expiry, scores),
        None => (0, BTreeMap::new()),
        _ => return Err(wrong_type()),
    };
    let (reply, changed) = match (cmd, args) {
        (b"ZADD", _) => add_scores(&mut scores, args)?,
        (b"ZINCRBY", [delta, member]) => {
            let next = score(delta)? + scores.get(member).copied().unwrap_or_default();
            ensure!(!next.is_nan(), "ERR resulting score is not a number");
            let changed = scores.insert(member.clone(), next) != Some(next);
            (Reply::Value(Some(score_text(next))), changed)
        }
        (b"ZREM", members) if !members.is_empty() => {
            let removed = members
                .iter()
                .filter(|m| scores.remove(*m).is_some())
                .count();
            (Reply::Count(removed as i64), removed > 0)
        }
        (b"ZREMRANGEBYSCORE", [start, end]) => {
            let (min, max) = (bound(start)?, bound(end)?);
            let original = scores.len();
            scores.retain(|_, s| !between(*s, min, max));
            let removed = original - scores.len();
            (Reply::Count(removed as i64), removed > 0)
        }
        (b"ZREMRANGEBYRANK", [start, end]) => {
            let range = index_range(scores.len(), integer(start)?, integer(end)?);
            let removed = range.len();
            let members = ordered(&scores)[range]
                .iter()
                .map(|(m, _)| (*m).clone())
                .collect::<Vec<_>>();
            for member in members {
                scores.remove(&member);
            }
            (Reply::Count(removed as i64), removed > 0)
        }
        (b"ZPOPMIN", [] | [_]) => {
            let count = args.first().map(|n| integer(n)).transpose()?.unwrap_or(1);
            ensure!(count >= 0, "ERR count must be positive");
            let members = ordered(&scores)
                .into_iter()
                .take(count as usize)
                .map(|(m, _)| m.clone())
                .collect::<Vec<_>>();
            let mut reply = Vec::with_capacity(members.len() * 2);
            for member in members {
                let score = scores.remove(&member).unwrap();
                reply.extend([member, score_text(score)]);
            }
            let changed = !reply.is_empty();
            (Reply::Array(reply), changed)
        }
        (
            b"ZRANGE" | b"ZRANGEBYSCORE" | b"ZREVRANGE" | b"ZREVRANGEBYSCORE",
            [first, last, options @ ..],
        ) => {
            return range(&scores, first, last, options, cmd);
        }
        (b"ZCARD", []) => return Ok(Reply::Count(scores.len() as i64)),
        (b"ZSCORE", [member]) => {
            return Ok(Reply::Value(scores.get(member).copied().map(score_text)));
        }
        (b"ZCOUNT", [min, max]) => {
            let (min, max) = (bound(min)?, bound(max)?);
            return Ok(Reply::Count(
                scores.values().filter(|s| between(**s, min, max)).count() as i64,
            ));
        }
        _ => bail!("ERR wrong number of arguments"),
    };
    if changed {
        if scores.is_empty() {
            tx.delete(key);
        } else {
            tx.put(key, expiry, Data::SortedSet(scores))?;
        }
    }
    Ok(reply)
}

fn add_scores(scores: &mut Scores, mut args: &[Vec<u8>]) -> Result<(Reply, bool)> {
    let (mut nx, mut xx, mut gt, mut lt, mut ch, mut incr) =
        (false, false, false, false, false, false);
    while let Some((arg, tail)) = args.split_first() {
        let flag = match arg.to_ascii_uppercase().as_slice() {
            b"NX" => &mut nx,
            b"XX" => &mut xx,
            b"GT" => &mut gt,
            b"LT" => &mut lt,
            b"CH" => &mut ch,
            b"INCR" => &mut incr,
            _ => break,
        };
        *flag = true;
        args = tail;
    }
    ensure!(
        !args.is_empty() && args.len().is_multiple_of(2),
        "ERR expected score/member pairs"
    );
    ensure!(
        !(nx && (xx || gt || lt) || gt && lt),
        "ERR incompatible ZADD options"
    );
    ensure!(
        !incr || args.len() == 2,
        "ERR INCR supports a single score/member pair"
    );
    let mut added = 0;
    let mut updated = 0;
    let mut result = None;
    for [amount, member] in args.as_chunks::<2>().0 {
        let mut next = score(amount)?;
        let old = scores.get(member).copied();
        if (nx && old.is_some()) || (xx && old.is_none()) {
            continue;
        }
        if incr {
            next += old.unwrap_or_default();
            ensure!(!next.is_nan(), "ERR resulting score is not a number");
        }
        if old.is_some_and(|v| (gt && next <= v) || (lt && next >= v)) {
            continue;
        }
        result = Some(next);
        if old != Some(next) {
            scores.insert(member.clone(), next);
            if old.is_none() {
                added += 1;
            } else {
                updated += 1;
            }
        }
    }
    let reply = if incr {
        Reply::Value(result.map(score_text))
    } else {
        Reply::Count(added + if ch { updated } else { 0 })
    };
    Ok((reply, added + updated > 0))
}

fn ordered(scores: &Scores) -> Vec<(&Vec<u8>, f64)> {
    let mut sorted = scores
        .iter()
        .map(|(member, &s)| (member, s))
        .collect::<Vec<_>>();
    // Redis resolves equal scores lexicographically by raw member bytes.
    sorted.sort_unstable_by(|(a, x), (b, y)| x.partial_cmp(y).unwrap().then_with(|| a.cmp(b)));
    sorted
}

fn score(bytes: &[u8]) -> Result<f64> {
    let value = std::str::from_utf8(bytes)
        .ok()
        .and_then(|s| s.parse::<f64>().ok())
        .filter(|s| !s.is_nan())
        .context("ERR value is not a valid float")?;
    // Overflowing a decimal literal is a parse error, and explicit infinities are valid.
    ensure!(
        value.is_finite()
            || [
                b"+inf".as_slice(),
                b"-inf",
                b"inf",
                b"+infinity",
                b"-infinity",
                b"infinity"
            ]
            .iter()
            .any(|s| bytes.eq_ignore_ascii_case(s)),
        "ERR value is not a valid float"
    );
    Ok(value)
}

fn score_text(score: f64) -> Vec<u8> {
    if score == 0.0 {
        return b"0".to_vec();
    }
    score.to_string().into_bytes()
}

type Bound = (f64, bool);

fn bound(bytes: &[u8]) -> Result<Bound> {
    let exclusive = bytes.strip_prefix(b"(");
    Ok((score(exclusive.unwrap_or(bytes))?, exclusive.is_some()))
}

fn between(value: f64, (min, open_min): Bound, (max, open_max): Bound) -> bool {
    (value > min || !open_min && value == min) && (value < max || !open_max && value == max)
}

fn range(
    scores: &Scores,
    first: &[u8],
    last: &[u8],
    mut opts: &[Vec<u8>],
    cmd: &[u8],
) -> Result<Reply> {
    let legacy = cmd != b"ZRANGE";
    let mut by_score = cmd.ends_with(b"BYSCORE");
    let mut reverse = cmd.starts_with(b"ZREV");
    let mut with_scores = false;
    let mut limit = None;
    while let Some((arg, tail)) = opts.split_first() {
        opts = tail;
        match arg.to_ascii_uppercase().as_slice() {
            b"BYSCORE" if !legacy => by_score = true,
            b"REV" if !legacy => reverse = true,
            b"WITHSCORES" => with_scores = true,
            b"LIMIT" if opts.len() >= 2 => {
                limit = Some((integer(&opts[0])?, integer(&opts[1])?));
                opts = &opts[2..];
            }
            _ => bail!("ERR unsupported ZRANGE options"),
        }
    }
    ensure!(by_score || limit.is_none(), "ERR LIMIT requires BYSCORE");
    let mut entries = ordered(scores);
    if reverse {
        entries.reverse();
    }
    if by_score {
        let (min, max) = if reverse {
            (bound(last)?, bound(first)?)
        } else {
            (bound(first)?, bound(last)?)
        };
        entries.retain(|(_, s)| between(*s, min, max));
    }
    let slice = if let Some((offset, count)) = limit {
        let start = usize::try_from(offset)
            .unwrap_or(usize::MAX)
            .min(entries.len());
        let count = usize::try_from(count).unwrap_or(usize::MAX);
        start..start.saturating_add(count).min(entries.len())
    } else if by_score {
        0..entries.len()
    } else {
        index_range(entries.len(), integer(first)?, integer(last)?)
    };
    let mut result = Vec::new();
    for (member, score) in &entries[slice] {
        result.push((*member).clone());
        if with_scores {
            result.push(score_text(*score));
        }
    }
    Ok(Reply::Array(result))
}

#[cfg(test)]
mod tests;
