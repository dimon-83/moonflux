// SPDX-License-Identifier: Apache-2.0
// Event-time key TTL for std.counter (shared by wasm guest and native
// builtin). Empty config and `key_ttl_ms: 0` preserve the historical
// decimal-count state (watermark control records are ignored); `key_ttl_ms >
// 0` stores a small JSON state and relies on the host watermark.

///|
pub struct CounterConfig {
  mut enabled : Bool
  mut time_field : String
  mut time_format : String
  mut key_ttl_ms : Int64
  mut late : String
}

///|
pub fn counter_default_config() -> CounterConfig {
  CounterConfig::{
    enabled: false,
    time_field: "",
    time_format: "epoch_ms",
    key_ttl_ms: 0L,
    late: "reject",
  }
}

///|
pub fn counter_config_from_bytes(
  config : Bytes,
) -> Result[CounterConfig, String] {
  let cfg = match @sdk.parse_config(config) {
    Ok(cfg) => cfg
    Err(e) => return Err(e)
  }
  let out = counter_default_config()
  if cfg.length() == 0 {
    return Ok(out)
  }
  match check_keys(cfg, ["time_field", "time_format", "key_ttl_ms", "late"]) {
    Err(e) => return Err(e)
    Ok(_) => ()
  }
  out.time_field = match cfg.get("time_field") {
    Some(String(t)) =>
      if t.length() == 0 {
        return Err("time_field must not be empty")
      } else {
        t
      }
    _ => return Err("time_field is required when key_ttl_ms is configured")
  }
  match cfg.get("time_format") {
    None => ()
    Some(String(t)) =>
      if t == "epoch_ms" || t == "iso8601" {
        out.time_format = t
      } else {
        return Err("time_format must be epoch_ms or iso8601")
      }
    Some(_) => return Err("time_format must be a string")
  }
  out.key_ttl_ms = match cfg.get("key_ttl_ms") {
    Some(Number(n, ..)) => {
      let i = n.to_int64()
      if !n.is_finite() || i.to_double() != n || i < 0L || i > 9007199254740991L {
        return Err(
          "key_ttl_ms must be 0 (disabled) or a positive integer below 2^53",
        )
      }
      i
    }
    _ =>
      return Err(
        "key_ttl_ms is required and must be 0 (disabled) or a positive integer",
      )
  }
  match cfg.get("late") {
    None => ()
    Some(String(t)) =>
      if t == "reject" || t == "drop" {
        out.late = t
      } else {
        return Err("late must be reject or drop")
      }
    Some(_) => return Err("late must be a string")
  }
  // `key_ttl_ms: 0` (FlowSpec injects it when no rule `key_ttl` is set) is
  // TTL-disabled, not an error: it keeps the legacy state encoding/behavior.
  out.enabled = out.key_ttl_ms > 0L
  Ok(out)
}

///|
priv struct CounterState {
  mut count : Int64
  mut last_ts : Int64
  mut wm : Int64
}

///|
fn c_int(obj : Map[String, Json], name : String) -> Result[Int64, String] {
  match obj.get(name) {
    Some(Number(n, ..)) => {
      let i = n.to_int64()
      if !n.is_finite() || i.to_double() != n || i < 0L {
        Err("state field '\{name}' must be a non-negative integer")
      } else {
        Ok(i)
      }
    }
    _ => Err("state field '\{name}' must be a number")
  }
}

///|
fn counter_state_text(cfg : CounterConfig, s : CounterState) -> String {
  let obj : Map[String, Json] = Map([])
  obj["v"] = Json::number(1.0)
  obj["time_field"] = Json::string(cfg.time_field)
  obj["time_format"] = Json::string(cfg.time_format)
  obj["key_ttl_ms"] = Json::number(cfg.key_ttl_ms.to_double())
  obj["count"] = Json::number(s.count.to_double())
  obj["last_ts"] = Json::number(s.last_ts.to_double())
  obj["wm"] = Json::number(s.wm.to_double())
  Json::object(obj).stringify()
}

///|
fn counter_state_parse(
  cfg : CounterConfig,
  text : String,
) -> Result[CounterState, String] {
  let parsed = match (Ok(@json.parse(text)) catch { e => Err(e) }) {
    Ok(json) => json
    Err(e) => return Err("counter TTL state is not JSON: \{e}")
  }
  let obj = match parsed {
    Object(obj) => obj
    _ => return Err("counter TTL state must be a JSON object")
  }
  match
    check_keys(obj, [
      "v", "time_field", "time_format", "key_ttl_ms", "count", "last_ts", "wm",
    ]) {
    Err(e) => return Err(e)
    Ok(_) => ()
  }
  match obj.get("v") {
    Some(Number(n, ..)) if n.to_int64() == 1L && n == 1.0 => ()
    _ => return Err("unsupported counter TTL state version")
  }
  match obj.get("time_field") {
    Some(String(t)) if t == cfg.time_field => ()
    _ => return Err("state was written with a different time_field")
  }
  match obj.get("time_format") {
    Some(String(t)) if t == cfg.time_format => ()
    _ => return Err("state was written with a different time_format")
  }
  match c_int(obj, "key_ttl_ms") {
    Ok(v) if v == cfg.key_ttl_ms => ()
    Ok(_) => return Err("state was written with a different key_ttl_ms")
    Err(e) => return Err(e)
  }
  let count = match c_int(obj, "count") {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  let last_ts = match c_int(obj, "last_ts") {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  let wm = match c_int(obj, "wm") {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  Ok(CounterState::{ count, last_ts, wm, })
}

///|
fn counter_ts(
  cfg : CounterConfig,
  obj : Map[String, Json],
) -> Result[Int64, String] {
  let ts = match obj.get(cfg.time_field) {
    Some(String(text)) if cfg.time_format == "iso8601" =>
      match @sdk.parse_iso8601_ms(text) {
        Ok(ms) => ms
        Err(e) => return Err("record: \{e}")
      }
    Some(Number(n, ..)) if cfg.time_format == "epoch_ms" => {
      let i = n.to_int64()
      if !n.is_finite() || i.to_double() != n {
        return Err(
          "time field '\{cfg.time_field}' must be an integer epoch_ms value",
        )
      }
      i
    }
    _ =>
      return Err("record has no \{cfg.time_field} usable as \{cfg.time_format}")
  }
  if ts < 0L {
    return Err("event time must be non-negative")
  }
  Ok(ts)
}

///|
pub fn counter_process_with_config(
  cfg : CounterConfig,
  state_in : Array[@operator.StateEntry],
  records : Array[@protocol.Record],
) -> Result[(Array[@operator.StateEntry], Array[@protocol.Record]), String] {
  if !cfg.enabled {
    let seen : Map[String, Int32] = Map([])
    for e in state_in {
      let k = match
        (Ok(@utf8.decode(e.key[0:e.key.length()])) catch { e => Err(e) }) {
        Ok(text) => text
        Err(_) => return Err("state key is not UTF-8 text")
      }
      let v = match
        (Ok(@utf8.decode(e.value[0:e.value.length()])) catch { e => Err(e) }) {
        Ok(text) => text
        Err(_) => return Err("state value is not UTF-8 text")
      }
      seen[k] = match (Ok(@string.parse_int(v)) catch { e => Err(e) }) {
        Ok(n) => n
        Err(_) => 0
      }
    }
    let out : Array[@protocol.Record] = []
    let order : Array[String] = []
    let latest : Map[String, Bytes] = Map([])
    for r in records {
      if r.key.length() == 0 {
        return Err(
          "a counter needs a key on every record (produce --key or a key-setting operator)",
        )
      }
      let k = match
        (Ok(@utf8.decode(r.key[0:r.key.length()])) catch { e => Err(e) }) {
        Ok(text) => text
        Err(_) => return Err("record key is not UTF-8 text")
      }
      if k == @operator.WATERMARK_KEY {
        continue
      }
      let next = (match seen.get(k) {
          Some(n) => n
          None => 0
        }) +
        1
      seen[k] = next
      let value = @utf8.encode(next.to_string())
      if !latest.contains(k) {
        order.push(k)
      }
      latest[k] = value
      out.push(@protocol.Record::{
        timestamp: r.timestamp,
        key: r.key,
        value,
        headers: r.headers,
      })
    }
    let updates : Array[@operator.StateEntry] = []
    for k in order {
      let value = match latest.get(k) {
        Some(v) => v
        None => b""
      }
      updates.push(@operator.StateEntry::{ key: @utf8.encode(k), value, })
    }
    return Ok((updates, out))
  }
  let states : Map[String, CounterState] = Map([])
  let all_keys : Array[String] = []
  for e in state_in {
    let k = match
      (Ok(@utf8.decode(e.key[0:e.key.length()])) catch { e => Err(e) }) {
      Ok(text) => text
      Err(_) => return Err("state key is not UTF-8 text")
    }
    let text = match
      (Ok(@utf8.decode(e.value[0:e.value.length()])) catch { e => Err(e) }) {
      Ok(text) => text
      Err(_) => return Err("state value for \{k} is not UTF-8 text")
    }
    match counter_state_parse(cfg, text) {
      Ok(s) => {
        states[k] = s
        all_keys.push(k)
      }
      Err(err) => return Err("state for \{k}: \{err}")
    }
  }
  let out : Array[@protocol.Record] = []
  let touched : Array[String] = []
  let touched_set : Map[String, Bool] = Map([])
  for r in records {
    if r.key.length() == 0 {
      return Err(
        "a counter needs a key on every record (produce --key or a key-setting operator)",
      )
    }
    let k = match
      (Ok(@utf8.decode(r.key[0:r.key.length()])) catch { e => Err(e) }) {
      Ok(text) => text
      Err(_) => return Err("record key is not UTF-8 text")
    }
    if k == @operator.WATERMARK_KEY {
      let (finish, wm) = match dedupe_parse_control(r.value) {
        Ok(pair) => pair
        Err(e) => return Err(e)
      }
      if finish {
        continue
      }
      for key in all_keys {
        let s = states[key]
        if wm > s.wm {
          s.wm = wm
        }
        if s.last_ts + cfg.key_ttl_ms <= s.wm {
          let _ = states.remove(key)
        }
        match touched_set.get(key) {
          Some(_) => ()
          None => {
            touched_set[key] = true
            touched.push(key)
          }
        }
      }
      continue
    }
    let text = @utf8.decode_lossy(r.value[0:r.value.length()])
    let parsed = match (Ok(@json.parse(text)) catch { e => Err(e) }) {
      Ok(json) => json
      Err(e) => return Err("record value is not JSON: \{e}")
    }
    let obj = match parsed {
      Object(obj) => obj
      _ => return Err("record value must be a JSON object")
    }
    let ts = match counter_ts(cfg, obj) {
      Ok(ts) => ts
      Err(e) => return Err(e)
    }
    let existing = states.get(k)
    if existing is Some(s) && ts < s.wm {
      if cfg.late == "drop" {
        continue
      }
      return Err(
        "late record for group '\{k}': event time \{ts} is older than watermark \{s.wm} (late=reject)",
      )
    }
    let s = match existing {
      Some(s) => s
      None => {
        let fresh = CounterState::{ count: 0L, last_ts: 0L, wm: 0L, }
        states[k] = fresh
        all_keys.push(k)
        fresh
      }
    }
    s.count = s.count + 1L
    if ts > s.last_ts {
      s.last_ts = ts
    }
    out.push(@protocol.Record::{
      timestamp: r.timestamp,
      key: r.key,
      value: @utf8.encode(s.count.to_string()),
      headers: r.headers,
    })
    match touched_set.get(k) {
      Some(_) => ()
      None => {
        touched_set[k] = true
        touched.push(k)
      }
    }
  }
  let updates : Array[@operator.StateEntry] = []
  for key in touched {
    match states.get(key) {
      Some(s) =>
        updates.push(@operator.StateEntry::{
          key: @utf8.encode(key),
          value: @utf8.encode(counter_state_text(cfg, s)),
        })
      None =>
        updates.push(@operator.StateEntry::{
          key: @utf8.encode(key),
          value: b"",
        })
    }
  }
  Ok((updates, out))
}
