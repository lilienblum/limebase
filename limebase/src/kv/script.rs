//! Redis 5.1 Lua scripts run in a fresh VM against the surrounding write batch.
//! The script cache holds source only; globals and host handles never survive a call.
mod codec;
mod wire;

use super::*;
use mlua::{ChunkMode, HookTriggers, Lua, LuaOptions, MultiValue, StdLib, Table, Value, VmState};
use sha1::{Digest, Sha1};
use std::{
    cell::{Cell, RefCell},
    collections::HashMap,
    time::{Duration, Instant},
};

const MAX_SOURCE: usize = 128 * 1024;
const MAX_CACHE: usize = 8 * 1024 * 1024;
const MAX_SHA_COUNT: usize = 1024;
const VM_BYTES: usize = 16 * 1024 * 1024;

#[derive(Default)]
pub(super) struct Cache {
    source: HashMap<Vec<u8>, Arc<[u8]>>,
    bytes: usize,
}

impl Cache {
    pub(super) fn run(
        &mut self,
        tx: &mut RedisTransaction<'_>,
        cmd: &[u8],
        args: &[Vec<u8>],
    ) -> Result<Reply> {
        if cmd == b"SCRIPT" {
            match args {
                [sub, hashes @ ..] if sub.eq_ignore_ascii_case(b"EXISTS") && !hashes.is_empty() => {
                    return Ok(Reply::Nested(
                        hashes
                            .iter()
                            .map(|h| {
                                Reply::Count(
                                    self.source.contains_key(&h.to_ascii_lowercase()) as i64
                                )
                            })
                            .collect(),
                    ));
                }
                [sub] if sub.eq_ignore_ascii_case(b"FLUSH") => {
                    *self = Self::default();
                    return Ok(Reply::Ok);
                }
                [sub, source] if sub.eq_ignore_ascii_case(b"LOAD") => {
                    let id = sha(source);
                    if !self.source.contains_key(&id) {
                        let vm = vm()?;
                        compile(&vm, source)?;
                        self.remember(&id, source)?;
                    }
                    return Ok(Reply::Value(Some(id)));
                }
                _ => bail!("ERR unsupported SCRIPT subcommand or arguments"),
            }
        }
        let [body, count, params @ ..] = args else {
            bail!("ERR expected script and key count")
        };
        let count = usize::try_from(integer(count)?).context("ERR invalid script key count")?;
        ensure!(
            count <= params.len(),
            "ERR number of keys exceeds argument count"
        );
        let (id, source) = if cmd == b"EVALSHA" {
            let id = body.to_ascii_lowercase();
            let source = self
                .source
                .get(&id)
                .context("NOSCRIPT No matching script. Please use EVAL.")?
                .clone();
            (id, source)
        } else {
            ensure!(body.len() <= MAX_SOURCE, "ERR script exceeds 128 KiB");
            (sha(body), Arc::from(body.as_slice()))
        };
        let vm = vm()?;
        let function = compile(&vm, &source)?;
        self.remember(&id, &source)?;
        let env = environment(&vm)?;
        for (name, values) in [("KEYS", &params[..count]), ("ARGV", &params[count..])] {
            let table = vm.create_table_with_capacity(values.len(), 0)?;
            for (i, v) in values.iter().enumerate() {
                table.raw_set(i + 1, vm.create_string(v)?)?;
            }
            env.raw_set(name, table)?;
        }
        function.set_environment(env.clone())?;
        let starts = Instant::now();
        let ticks = Cell::new(0u32);
        vm.set_hook(
            HookTriggers::new().every_nth_instruction(1000),
            move |_, _| {
                ticks.set(ticks.get() + 1);
                if ticks.get() > 1000 || starts.elapsed() > Duration::from_millis(500) {
                    return Err(mlua::Error::runtime("script execution budget exceeded"));
                }
                Ok(VmState::Continue)
            },
        )?;
        let tx = RefCell::new(tx);
        let calls = Cell::new(0usize);
        let value = vm.scope(|scope| {
            let redis = vm.create_table()?;
            for (name, protected) in [("call", false), ("pcall", true)] {
                let tx = &tx;
                let calls = &calls;
                let callback = scope.create_function(move |lua, args: MultiValue| {
                    calls.set(calls.get() + 1);
                    if calls.get() > 4096 || starts.elapsed() > Duration::from_millis(500) {
                        return Err(mlua::Error::runtime("script command budget exceeded"));
                    }
                    let reply = wire::command(&mut tx.borrow_mut(), args);
                    match reply {
                        Ok(reply) => wire::to_lua(lua, reply),
                        Err(err) if protected => wire::to_lua(lua, Reply::Error(err.to_string())),
                        Err(err) => Err(mlua::Error::runtime(err.to_string())),
                    }
                })?;
                redis.raw_set(name, callback)?;
            }
            for (name, key) in [("status_reply", "ok"), ("error_reply", "err")] {
                redis.raw_set(
                    name,
                    vm.create_function(move |lua, msg: mlua::String| {
                        let table = lua.create_table()?;
                        table.raw_set(key, msg)?;
                        Ok(table)
                    })?,
                )?;
            }
            env.raw_set("redis", redis)?;
            function.call::<Value>(())
        })?;
        wire::from_lua(value)
    }

    fn remember(&mut self, id: &[u8], source: &[u8]) -> Result<()> {
        if !self.source.contains_key(id) {
            ensure!(
                self.bytes + source.len() <= MAX_CACHE && self.source.len() < MAX_SHA_COUNT,
                "ERR script cache full"
            );
            self.source.insert(id.to_vec(), Arc::from(source));
            self.bytes += source.len();
        }
        Ok(())
    }
}

fn sha(source: &[u8]) -> Vec<u8> {
    hex::encode(Sha1::digest(source)).into_bytes()
}

fn vm() -> mlua::Result<Lua> {
    let vm = Lua::new_with(
        StdLib::STRING | StdLib::TABLE | StdLib::MATH,
        LuaOptions::default(),
    )?;
    vm.set_memory_limit(VM_BYTES)?;
    Ok(vm)
}
fn compile(vm: &Lua, source: &[u8]) -> Result<mlua::Function> {
    ensure!(source.len() <= MAX_SOURCE, "ERR script exceeds 128 KiB");
    ensure!(
        !source.starts_with(b"\x1b"),
        "ERR only Lua source text is accepted"
    );
    Ok(vm
        .load(source)
        .set_mode(ChunkMode::Text)
        .set_name("redis-script")
        .into_function()?)
}

// Allowlist globals. Neither the inherited string metatable nor a loader or
// environment-introspection function may reintroduce the host's libraries.
// Native pattern functions run outside the Lua instruction hook.
fn environment(vm: &Lua) -> mlua::Result<Table> {
    let base = vm.globals();
    let env = vm.create_table()?;
    for name in [
        "assert", "error", "ipairs", "next", "pairs", "select", "tonumber", "tostring", "type",
        "unpack", "_VERSION",
    ] {
        env.raw_set(name, base.raw_get::<Value>(name)?)?;
    }
    let strings = base.raw_get::<Table>("string")?;
    for name in [
        "dump", "find", "gfind", "gmatch", "gsub", "match", "rep", "format",
    ] {
        strings.raw_set(name, Value::Nil)?;
    }
    env.raw_set("string", strings)?;
    let math = base.raw_get::<Table>("math")?;
    math.raw_set("randomseed", Value::Nil)?;
    math.raw_set("random", Value::Nil)?;
    env.raw_set("math", math)?;
    let tables = vm.create_table()?;
    let insert = base
        .raw_get::<Table>("table")?
        .raw_get::<mlua::Function>("insert")?;
    tables.raw_set("insert",vm.create_function(move |_,args:MultiValue|{
        if !matches!(args.front(),Some(Value::Table(t)) if t.raw_len()<65536 && (args.len()==2 || (args.len()==3 && matches!(args.get(1), Some(Value::Integer(n)) if *n>=1 && *n<=t.raw_len() as i64+1)))){
            return Err(mlua::Error::runtime("invalid or oversized table"));
        }
        insert.call::<()>(args)
    })?)?;
    env.raw_set("table", tables)?;
    let bit = vm.create_table()?;
    bit.raw_set(
        "band",
        vm.create_function(|_, (a, b): (i64, i64)| Ok((a as i32) & (b as i32)))?,
    )?;
    env.raw_set("bit", bit)?;
    codec::install(vm, &env)?;
    Ok(env)
}
