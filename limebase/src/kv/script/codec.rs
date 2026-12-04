//! Lua JSON and MessagePack bindings used by Redis scripts. Binary strings
//! use the MessagePack string family, as in Redis's bundled cmsgpack.
use mlua::{Error, Lua, LuaSerdeExt, MultiValue, Result, String as LuaString, Table, Value};
use rmpv::Value as Msg;
use serde_json::Value as Json;

const BYTES: usize = 1024 * 1024;
const NODES: usize = 65_536;
const DEPTH: usize = 32;

fn limit() -> Error {
    Error::runtime("script codec size or nesting limit exceeded")
}

fn from_lua(v: Value, depth: usize, nodes: &mut usize, bytes_left: &mut usize) -> Result<Msg> {
    if depth > DEPTH || *nodes == 0 {
        return Err(limit());
    }
    *nodes -= 1;
    Ok(match v {
        Value::Nil => Msg::Nil,
        Value::LightUserData(p) if p.0.is_null() => Msg::Nil,
        Value::Boolean(b) => b.into(),
        Value::Integer(n) => Msg::from(n),
        Value::Number(n) => Msg::F64(n),
        Value::String(s) => {
            *bytes_left = bytes_left
                .checked_sub(s.as_bytes().len())
                .ok_or_else(limit)?;
            Msg::Binary(s.as_bytes().to_vec())
        }
        Value::Table(t) => {
            let mut entries = Vec::new();
            let mut max_index = Some(0u64);
            for pair in t.pairs::<Value, Value>() {
                let (key, value) = pair?;
                max_index = match (&key, max_index) {
                    (Value::Integer(i), Some(max)) if *i > 0 => Some(max.max(*i as u64)),
                    _ => None,
                };
                entries.push((
                    from_lua(key, depth + 1, nodes, bytes_left)?,
                    from_lua(value, depth + 1, nodes, bytes_left)?,
                ));
            }
            if max_index == Some(entries.len() as u64) {
                entries.sort_unstable_by_key(|(k, _)| k.as_u64());
                Msg::Array(entries.into_iter().map(|(_, v)| v).collect())
            } else {
                Msg::Map(entries)
            }
        }
        other => {
            return Err(Error::runtime(format!(
                "cannot encode {}",
                other.type_name()
            )));
        }
    })
}

// Lua's recursive/shared tables are bounded by depth and total expanded nodes,
// independently of how many Lua heap objects are reachable from the root.
fn bounded(v: Value) -> Result<Msg> {
    let (mut nodes, mut bytes) = (NODES, BYTES);
    from_lua(v, 0, &mut nodes, &mut bytes)
}

fn to_json(value: Msg) -> Result<Json> {
    Ok(match value {
        Msg::Nil => Json::Null,
        Msg::Boolean(b) => b.into(),
        Msg::Integer(i) => {
            if let Some(n) = i.as_i64() {
                n.into()
            } else {
                i.as_u64().unwrap().into()
            }
        }
        Msg::F64(n) => serde_json::Number::from_f64(n)
            .ok_or_else(|| Error::runtime("invalid JSON number"))?
            .into(),
        Msg::Binary(b) => String::from_utf8(b).map_err(Error::external)?.into(),
        Msg::Array(a) if a.is_empty() => Json::Object(Default::default()),
        Msg::Array(a) => Json::Array(a.into_iter().map(to_json).collect::<Result<_>>()?),
        Msg::Map(m) => {
            let mut obj = serde_json::Map::new();
            for (k, v) in m {
                let name = match k {
                    Msg::Binary(bytes) => String::from_utf8(bytes).map_err(Error::external)?,
                    Msg::Integer(n) => n.to_string(),
                    Msg::F64(n) if n.is_finite() => n.to_string(),
                    _ => return Err(Error::runtime("invalid JSON object key")),
                };
                obj.insert(name, to_json(v)?);
            }
            obj.into()
        }
        _ => return Err(Error::runtime("invalid JSON value")),
    })
}

fn encode_msg(v: &Msg, out: &mut Vec<u8>) -> Result<()> {
    match v {
        Msg::Binary(s) => {
            rmp::encode::write_str_len(out, s.len() as u32).map_err(Error::external)?;
            out.extend(s);
        }
        Msg::Array(elems) => {
            rmp::encode::write_array_len(out, elems.len() as u32).map_err(Error::external)?;
            for e in elems {
                encode_msg(e, out)?;
            }
        }
        Msg::Map(entries) => {
            rmp::encode::write_map_len(out, entries.len() as u32).map_err(Error::external)?;
            for (k, v) in entries {
                encode_msg(k, out)?;
                encode_msg(v, out)?;
            }
        }
        v => rmpv::encode::write_value(out, v).map_err(Error::external)?,
    };
    if out.len() > BYTES {
        return Err(limit());
    }
    Ok(())
}

fn to_lua(lua: &Lua, v: Msg, nodes: &mut usize) -> Result<Value> {
    *nodes = nodes.checked_sub(1).ok_or_else(limit)?;
    Ok(match v {
        Msg::Nil => Value::Nil,
        Msg::Boolean(b) => Value::Boolean(b),
        Msg::Integer(n) => match n.as_i64() {
            Some(i) => Value::Integer(i as mlua::Integer),
            None => Value::Number(n.as_u64().unwrap() as f64),
        },
        Msg::F32(f) => Value::Number(f64::from(f)),
        Msg::F64(f) => Value::Number(f),
        Msg::String(s) => Value::String(lua.create_string(s.as_bytes())?),
        Msg::Binary(b) => Value::String(lua.create_string(b)?),
        Msg::Array(a) => {
            let table = lua.create_table()?;
            for (i, v) in a.into_iter().enumerate() {
                table.raw_set(i + 1, to_lua(lua, v, nodes)?)?;
            }
            Value::Table(table)
        }
        Msg::Map(m) => {
            let table = lua.create_table()?;
            for (k, v) in m {
                table.raw_set(to_lua(lua, k, nodes)?, to_lua(lua, v, nodes)?)?;
            }
            Value::Table(table)
        }
        Msg::Ext(_, _) => return Err(Error::runtime("unsupported MessagePack extension")),
    })
}

pub(super) fn install(lua: &Lua, globals: &Table) -> Result<()> {
    let json = lua.create_table()?;
    json.raw_set("null", Value::NULL)?;
    json.raw_set(
        "encode",
        lua.create_function(|lua, v: Value| {
            let out = serde_json::to_vec(&to_json(bounded(v)?)?).map_err(Error::external)?;
            if out.len() > BYTES {
                return Err(limit());
            }
            lua.create_string(out)
        })?,
    )?;
    json.raw_set(
        "decode",
        lua.create_function(|lua, s: LuaString| {
            let bytes = s.as_bytes();
            if bytes.len() > BYTES {
                return Err(limit());
            }
            let value: Json = serde_json::from_slice(&bytes).map_err(Error::external)?;
            let mut nodes = NODES;
            validate_json(&value, 0, &mut nodes)?;
            lua.to_value(&value)
        })?,
    )?;
    globals.raw_set("cjson", json)?;
    let msg = lua.create_table()?;
    msg.raw_set(
        "pack",
        lua.create_function(|lua, args: MultiValue| {
            let mut out = Vec::new();
            let (mut nodes, mut budget) = (NODES, BYTES);
            for v in args {
                encode_msg(&from_lua(v, 0, &mut nodes, &mut budget)?, &mut out)?;
            }
            lua.create_string(out)
        })?,
    )?;
    msg.raw_set(
        "unpack",
        lua.create_function(|lua, s: LuaString| {
            let bytes = s.as_bytes();
            if bytes.len() > BYTES {
                return Err(limit());
            }
            let mut input = bytes.as_ref();
            let mut values = MultiValue::new();
            let mut nodes = NODES;
            while !input.is_empty() {
                let value = rmpv::decode::read_value_with_max_depth(&mut input, DEPTH)
                    .map_err(Error::external)?;
                values.push_back(to_lua(lua, value, &mut nodes)?);
            }
            Ok(values)
        })?,
    )?;
    globals.raw_set("cmsgpack", msg)
}

fn validate_json(value: &Json, depth: usize, nodes: &mut usize) -> Result<()> {
    if depth > DEPTH || *nodes == 0 {
        return Err(limit());
    }
    *nodes -= 1;
    match value {
        Json::Array(a) => {
            for v in a {
                validate_json(v, depth + 1, nodes)?;
            }
        }
        Json::Object(m) => {
            for v in m.values() {
                validate_json(v, depth + 1, nodes)?;
            }
        }
        _ => {}
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn queue_script_arguments_and_nested_binary_data_round_trip() -> Result<()> {
        let lua = Lua::new();
        install(&lua, &lua.globals())?;
        let result: bool = lua
            .load(
                r#"
            local input = { key = {17, string.char(255,0), false}, attempts = 2 }
            local encoded = cmsgpack.pack(input, 19)
            local unpacked, tail = cmsgpack.unpack(encoded)
            local json = cjson.decode('{"delayed":true,"children":[1,null,{}]}')
            return unpacked.key[1] == 17 and unpacked.key[2] == string.char(255,0)
              and unpacked.key[3] == false and unpacked.attempts == 2 and tail == 19
              and cjson.decode(cjson.encode(json)).children[2] == cjson.null
              and cmsgpack.pack(string.char(255,0)) == string.char(162,255,0)
        "#,
            )
            .eval()?;
        assert!(result);
        Ok(())
    }

    #[test]
    fn codecs_reject_cyclic_deep_and_oversized_input() -> Result<()> {
        let lua = Lua::new();
        install(&lua, &lua.globals())?;
        for source in [
            "local t = {}; t.x=t; return cmsgpack.pack(t)",
            "local t = {}; t.x=t; return cjson.encode(t)",
            "return cmsgpack.unpack(string.char(0xdd,255,255,255,255))",
            "return cjson.decode(string.rep('[', 64)..'1'..string.rep(']', 64))",
            "return cmsgpack.pack(string.rep('a', 1048577))",
        ] {
            assert!(lua.load(source).eval::<Value>().is_err());
        }
        Ok(())
    }
}
