use super::frame::{Command, MAX_FRAME, error};

/// Redis validates command names and arity when queuing. An admission error
/// dirties the transaction; EXEC then skips every queued mutation.
#[derive(Default)]
pub(super) struct Transaction {
    commands: Vec<Command>,
    bytes: usize,
    invalid: bool,
}

impl Transaction {
    pub(super) fn push(&mut self, verb: &[u8], cmd: Command) -> Vec<u8> {
        let argc = cmd.len() - 1;
        let arity_ok = match verb {
            b"GET" | b"INCR" | b"TTL" | b"PTTL" | b"LLEN" | b"HLEN" | b"HGETALL" | b"HKEYS"
            | b"HVALS" | b"SCARD" | b"SMEMBERS" | b"ZCARD" => argc == 1,
            b"EXPIRE" | b"PEXPIRE" | b"HEXISTS" | b"HGET" | b"SISMEMBER" | b"ZSCORE"
            | b"RPOPLPUSH" | b"LINDEX" => argc == 2,
            b"HINCRBY" | b"HSETNX" | b"ZINCRBY" | b"SETEX" | b"PSETEX" | b"LREM" | b"LRANGE"
            | b"LTRIM" | b"ZCOUNT" | b"ZREMRANGEBYRANK" | b"ZREMRANGEBYSCORE" => argc == 3,
            b"LMOVE" => argc == 4,
            b"TIME" | b"UNWATCH" => argc == 0,
            b"LPOP" | b"RPOP" | b"ZPOPMIN" => (1..=2).contains(&argc),
            b"SET" => argc >= 2,
            b"HSET" | b"HMSET" | b"ZADD" | b"ZRANGE" | b"ZREVRANGE" | b"ZRANGEBYSCORE"
            | b"ZREVRANGEBYSCORE" => argc >= 3,
            b"LPUSH" | b"RPUSH" | b"HDEL" | b"SADD" | b"SREM" | b"ZREM" | b"HMGET" | b"EVAL"
            | b"EVALSHA" => argc >= 2,
            b"DEL" | b"EXISTS" | b"MGET" => argc >= 1,
            b"SCRIPT" => match &cmd[1..] {
                [sub] if sub.eq_ignore_ascii_case(b"FLUSH") => true,
                [sub, _] if sub.eq_ignore_ascii_case(b"LOAD") => true,
                [sub, _, ..] if sub.eq_ignore_ascii_case(b"EXISTS") => true,
                _ => false,
            },
            b"PUBLISH" => argc == 2,
            _ => return self.reject("ERR unsupported command inside MULTI"),
        };
        if !arity_ok {
            return self.reject("ERR wrong number of arguments");
        }
        self.bytes = self.bytes.saturating_add(super::command_size(&cmd));
        if self.commands.len() >= 1024 || self.bytes > MAX_FRAME {
            return self.reject("ERR transaction queue exceeds limit");
        }
        if !self.invalid {
            self.commands.push(cmd);
        }
        b"+QUEUED\r\n".to_vec()
    }

    pub(super) fn reject(&mut self, message: &str) -> Vec<u8> {
        self.invalid = true;
        self.commands.clear();
        error(message)
    }

    pub(super) fn commands(self) -> Option<Vec<Command>> {
        (!self.invalid).then_some(self.commands)
    }
}
