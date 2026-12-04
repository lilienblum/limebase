use super::*;

pub(super) fn command(tx: &mut RedisTransaction<'_>, args: MultiValue) -> Result<Reply> {
    let mut parts = Vec::with_capacity(args.len());
    let mut total = 0;
    for arg in args {
        let bytes = match arg {
            Value::String(s) => {
                ensure!(
                    total + s.as_bytes().len() <= 16 * 1024 * 1024,
                    "ERR script command exceeds byte limit"
                );
                s.as_bytes().to_vec()
            }
            Value::Integer(n) => n.to_string().into_bytes(),
            Value::Number(n) if n.is_finite() => n.to_string().into_bytes(),
            _ => bail!("ERR Redis command arguments must be strings or integers"),
        };
        total += bytes.len();
        parts.push(bytes);
    }
    let (cmd, rest) = parts.split_first().context("ERR empty Lua command")?;
    tx.call(&cmd.to_ascii_uppercase(), rest)
}

pub(super) fn to_lua(vm: &Lua, reply: Reply) -> mlua::Result<Value> {
    match reply {
        Reply::Value(None) => Ok(Value::Boolean(false)),
        Reply::Value(Some(s)) => Ok(Value::String(vm.create_string(s)?)),
        Reply::Count(n) => Ok(Value::Integer(n)),
        Reply::Ok => to_lua(vm, Reply::Status(b"OK".to_vec())),
        Reply::Status(status) => {
            let table = vm.create_table()?;
            table.raw_set("ok", vm.create_string(status)?)?;
            Ok(Value::Table(table))
        }
        Reply::Error(error) => {
            let table = vm.create_table()?;
            table.raw_set("err", vm.create_string(error)?)?;
            Ok(Value::Table(table))
        }
        Reply::Array(items) => {
            let table = vm.create_table_with_capacity(items.len(), 0)?;
            for (i, v) in items.into_iter().enumerate() {
                table.raw_set(i + 1, vm.create_string(v)?)?;
            }
            Ok(Value::Table(table))
        }
        Reply::Nested(items) => {
            let table = vm.create_table_with_capacity(items.len(), 0)?;
            for (i, v) in items.into_iter().enumerate() {
                table.raw_set(i + 1, to_lua(vm, v)?)?;
            }
            Ok(Value::Table(table))
        }
    }
}

pub(super) fn from_lua(value: Value) -> Result<Reply> {
    decode(value, 0, &mut (16 * 1024 * 1024))
}

fn consume(budget: &mut usize, bytes: usize) -> Result<()> {
    *budget = budget
        .checked_sub(bytes)
        .context("ERR script reply exceeds size limit")?;
    Ok(())
}

fn decode(value: Value, depth: usize, budget: &mut usize) -> Result<Reply> {
    consume(budget, std::mem::size_of::<Reply>())?;
    ensure!(depth <= 32, "ERR nested script reply exceeds depth limit");
    Ok(match value {
        Value::Nil | Value::Boolean(false) => Reply::Value(None),
        Value::Boolean(true) => Reply::Count(1),
        Value::Number(n) => Reply::Count(n as i64),
        Value::Integer(n) => Reply::Count(n),
        Value::String(s) => {
            consume(budget, s.as_bytes().len())?;
            Reply::Value(Some(s.as_bytes().to_vec()))
        }
        Value::Table(t) => {
            if let Value::String(s) = t.raw_get::<Value>("err")? {
                consume(budget, s.as_bytes().len())?;
                Reply::Error(s.to_string_lossy())
            } else if let Value::String(s) = t.raw_get::<Value>("ok")? {
                consume(budget, s.as_bytes().len())?;
                Reply::Status(s.as_bytes().to_vec())
            } else {
                let mut values = Vec::new();
                for i in 1usize.. {
                    let v = t.raw_get::<Value>(i)?;
                    if v == Value::Nil {
                        break;
                    }
                    values.push(decode(v, depth + 1, budget)?);
                }
                Reply::Nested(values)
            }
        }
        _ => Reply::Value(None),
    })
}
