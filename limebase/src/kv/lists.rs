use super::*;
use std::collections::VecDeque;

enum Side {
    Left,
    Right,
}

impl Side {
    fn parse(arg: &[u8]) -> Result<Self> {
        if arg.eq_ignore_ascii_case(b"LEFT") {
            Ok(Self::Left)
        } else if arg.eq_ignore_ascii_case(b"RIGHT") {
            Ok(Self::Right)
        } else {
            bail!("ERR expected LEFT or RIGHT")
        }
    }
    fn pop(&self, list: &mut VecDeque<Vec<u8>>) -> Option<Vec<u8>> {
        match self {
            Self::Left => list.pop_front(),
            Self::Right => list.pop_back(),
        }
    }
    fn push(&self, list: &mut VecDeque<Vec<u8>>, value: Vec<u8>) {
        match self {
            Self::Left => list.push_front(value),
            Self::Right => list.push_back(value),
        }
    }
}

fn list(tx: &RedisTransaction<'_>, key: &[u8]) -> Result<(i64, VecDeque<Vec<u8>>)> {
    match tx.read(key)? {
        None => Ok((0, VecDeque::new())),
        Some((expiry, Data::List(list))) => Ok((expiry, list)),
        Some(_) => Err(wrong_type()),
    }
}

fn save(
    tx: &mut RedisTransaction<'_>,
    key: &[u8],
    expiry: i64,
    list: VecDeque<Vec<u8>>,
) -> Result<()> {
    if list.is_empty() {
        tx.delete(key);
        Ok(())
    } else {
        tx.put(key, expiry, Data::List(list))
    }
}

pub(super) fn execute(
    tx: &mut RedisTransaction<'_>,
    cmd: &[u8],
    args: &[Vec<u8>],
) -> Result<Reply> {
    match (cmd, args) {
        (b"LPUSH" | b"RPUSH", [key, values @ ..]) if !values.is_empty() => {
            let (expiry, mut list) = list(tx, key)?;
            let side = if cmd == b"LPUSH" {
                Side::Left
            } else {
                Side::Right
            };
            for value in values {
                side.push(&mut list, value.clone());
            }
            let count = list.len();
            tx.put(key, expiry, Data::List(list))?;
            Ok(Reply::Count(count as i64))
        }
        (b"LPOP" | b"RPOP", [key, rest @ ..]) if rest.len() <= 1 => {
            let count = rest.first().map(|v| integer(v)).transpose()?;
            ensure!(
                count.is_none_or(|n| n >= 0),
                "ERR value is out of range, must be positive"
            );
            let (expiry, mut list) = list(tx, key)?;
            if list.is_empty() {
                return Ok(Reply::Value(None));
            }
            let side = if cmd == b"LPOP" {
                Side::Left
            } else {
                Side::Right
            };
            let reply = match count {
                None => Reply::Value(side.pop(&mut list)),
                Some(0) => return Ok(Reply::Array(Vec::new())),
                Some(n) => Reply::Array(
                    (0..n.min(list.len() as i64))
                        .filter_map(|_| side.pop(&mut list))
                        .collect(),
                ),
            };
            save(tx, key, expiry, list)?;
            Ok(reply)
        }
        (b"LLEN", [key]) => Ok(Reply::Count(list(tx, key)?.1.len() as i64)),
        (b"LRANGE", [key, start, stop]) => {
            let (start, stop) = (integer(start)?, integer(stop)?);
            let (_, mut list) = list(tx, key)?;
            Ok(Reply::Array(
                list.drain(index_range(list.len(), start, stop)).collect(),
            ))
        }
        (b"LREM", [key, count, value]) => {
            let count = integer(count)?;
            let (expiry, mut list) = list(tx, key)?;
            let previous = list.len();
            let mut remaining = if count == 0 {
                u64::MAX
            } else {
                count.unsigned_abs()
            };
            if count < 0 {
                list.make_contiguous().reverse();
            }
            list.retain(|element| {
                if remaining > 0 && element == value {
                    remaining -= 1;
                    false
                } else {
                    true
                }
            });
            let removed = previous - list.len();
            if removed > 0 {
                if count < 0 {
                    list.make_contiguous().reverse();
                }
                save(tx, key, expiry, list)?;
            }
            Ok(Reply::Count(removed as i64))
        }
        (b"LMOVE", [source, dest, from, to]) => {
            let from = Side::parse(from)?;
            let to = Side::parse(to)?;
            move_item(tx, source, dest, from, to)
        }
        (b"RPOPLPUSH", [source, dest]) => move_item(tx, source, dest, Side::Right, Side::Left),
        (b"LINDEX", [key, idx]) => {
            let idx = integer(idx)?;
            let (_, list) = list(tx, key)?;
            let mut range = index_range(list.len(), idx, idx);
            Ok(Reply::Value(
                range.next().and_then(|i| list.get(i).cloned()),
            ))
        }
        (b"LTRIM", [key, start, stop]) => {
            let (start, stop) = (integer(start)?, integer(stop)?);
            let (expiry, mut list) = list(tx, key)?;
            let range = index_range(list.len(), start, stop);
            if range.len() != list.len() {
                list.truncate(range.end);
                list.drain(..range.start);
                save(tx, key, expiry, list)?;
            }
            Ok(Reply::Ok)
        }
        _ => bail!("ERR wrong number of arguments or unsupported list options"),
    }
}

fn move_item(
    tx: &mut RedisTransaction<'_>,
    source: &[u8],
    dest: &[u8],
    from: Side,
    to: Side,
) -> Result<Reply> {
    let (expiry, mut src) = list(tx, source)?;
    let Some(item) = from.pop(&mut src) else {
        return Ok(Reply::Value(None));
    };
    if source == dest {
        to.push(&mut src, item.clone());
        tx.put(source, expiry, Data::List(src))?;
    } else {
        let (dest_expiry, mut dst) = list(tx, dest)?;
        to.push(&mut dst, item.clone());
        tx.put(dest, dest_expiry, Data::List(dst))?;
        save(tx, source, expiry, src)?;
    }
    Ok(Reply::Value(Some(item)))
}
