// SPDX-License-Identifier: Apache-2.0
// Event-time key TTL for std.dedupe (shared by the wasm guest and the native
// builtin). Empty config and `key_ttl_ms: 0` keep the historical "state value
// is 1" encoding and exact first-seen-only behavior (watermark control records
// are ignored). Enabling TTL (`key_ttl_ms > 0`) turns the state into a small
// JSON record and requires a host watermark to expire groups; no clock is read.

///|
pub struct DedupeConfig {
  mut enabled : Bool
  mut time_field : String
  mut time_format : String
  mut key_ttl_ms : Int64
  mut late : String
}

///|
pub fn dedupe_default_config() -> DedupeConfig {
  DedupeConfig::{
    enabled: false,
    time_field: "",
    time_format: "epoch_ms",
    key_ttl_ms: 0L,
    late: "reject",
  }
}

///|
/// Parses the optional dedupe TTL config. An empty object is the legacy
/// behavior. Once any TTL key is present, a non-empty `time_field` and
/// `key_ttl_ms` are required (`0` disables TTL and keeps the legacy state
/// encoding, a positive value enables TTL); unknown keys are refused by name.
pub fn dedupe_parse_config(
  cfg : Map[String, Json],
) -> Result[DedupeConfig, String] {
  let out = dedupe_default_config()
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
pub fn dedupe_config_from_bytes(config : Bytes) -> Result[DedupeConfig, String] {
  let cfg = match @sdk.parse_config(config) {
    Ok(cfg) => cfg
    Err(e) => return Err(e)
  }
  dedupe_parse_config(cfg)
}

///|
priv struct DedupeState {
  mut last_ts : Int64
  mut wm : Int64
}

///|
fn d_int(obj : Map[String, Json], name : String) -> Result[Int64, String] {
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
fn dedupe_state_text(cfg : DedupeConfig, s : DedupeState) -> String {
  let obj : Map[String, Json] = Map([])
  obj["v"] = Json::number(1.0)
  obj["time_field"] = Json::string(cfg.time_field)
  obj["time_format"] = Json::string(cfg.time_format)
  obj["key_ttl_ms"] = Json::number(cfg.key_ttl_ms.to_double())
  obj["last_ts"] = Json::number(s.last_ts.to_double())
  obj["wm"] = Json::number(s.wm.to_double())
  Json::object(obj).stringify()
}

///|
fn dedupe_state_parse(
  cfg : DedupeConfig,
  text : String,
) -> Result[DedupeState, String] {
  let parsed = match (Ok(@json.parse(text)) catch { e => Err(e) }) {
    Ok(json) => json
    Err(e) => return Err("dedupe TTL state is not JSON: \{e}")
  }
  let obj = match parsed {
    Object(obj) => obj
    _ => return Err("dedupe TTL state must be a JSON object")
  }
  match
    check_keys(obj, [
      "v", "time_field", "time_format", "key_ttl_ms", "last_ts", "wm",
    ]) {
    Err(e) => return Err(e)
    Ok(_) => ()
  }
  match obj.get("v") {
    Some(Number(n, ..)) if n.to_int64() == 1L && n == 1.0 => ()
    _ => return Err("unsupported dedupe TTL state version")
  }
  match obj.get("time_field") {
    Some(String(t)) if t == cfg.time_field => ()
    _ => return Err("state was written with a different time_field")
  }
  match obj.get("time_format") {
    Some(String(t)) if t == cfg.time_format => ()
    _ => return Err("state was written with a different time_format")
  }
  match d_int(obj, "key_ttl_ms") {
    Ok(v) if v == cfg.key_ttl_ms => ()
    Ok(_) => return Err("state was written with a different key_ttl_ms")
    Err(e) => return Err(e)
  }
  let last_ts = match d_int(obj, "last_ts") {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  let wm = match d_int(obj, "wm") {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  Ok(DedupeState::{ last_ts, wm, })
}

///|
fn dedupe_ts(
  cfg : DedupeConfig,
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
fn dedupe_parse_control(value : Bytes) -> Result[(Bool, Int64), String] {
  let text = @utf8.decode_lossy(value[0:value.length()])
  let parsed = match (Ok(@json.parse(text)) catch { e => Err(e) }) {
    Ok(json) => json
    Err(e) => return Err("watermark record is not JSON: \{e}")
  }
  let obj = match parsed {
    Object(obj) => obj
    _ => return Err("watermark record must be a JSON object")
  }
  match obj.get("finish") {
    Some(True) => Ok((true, 0L))
    _ =>
      match obj.get("watermark") {
        Some(Number(n, ..)) => Ok((false, n.to_int64()))
        _ =>
          Err(
            "watermark record needs \"watermark\" (number) or \"finish\":true",
          )
      }
  }
}

///|
/// Dedupe with an optional event-time key TTL. Empty config (or
/// `key_ttl_ms: 0`) keeps the exact legacy state encoding and emits only the
/// first record per key, ignoring the host watermark control record. With
/// TTL, the state is JSON and the operator accepts the host watermark control
/// record: keys whose last accepted event is at least key_ttl_ms old are
/// removed with a tombstone and can be seen again later.
pub fn dedupe_process_with_config(
  cfg : DedupeConfig,
  state_in : Array[@operator.StateEntry],
  records : Array[@protocol.Record],
) -> Result[(Array[@operator.StateEntry], Array[@protocol.Record]), String] {
  if !cfg.enabled {
    let seen : Map[String, Bool] = Map([])
    for e in state_in {
      let k = match
        (Ok(@utf8.decode(e.key[0:e.key.length()])) catch { e => Err(e) }) {
        Ok(text) => text
        Err(_) => return Err("state key is not UTF-8 text")
      }
      seen[k] = true
    }
    let out : Array[@protocol.Record] = []
    let updates : Array[@operator.StateEntry] = []
    for r in records {
      if r.key.length() == 0 {
        return Err(
          "dedupe needs a key on every record: the key IS the deduplication dimension (set it with operator-keyfield, or make a window part of it with operator-tumble)",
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
      match seen.get(k) {
        Some(_) => ()
        None => {
          seen[k] = true
          updates.push(@operator.StateEntry::{
            key: @utf8.encode(k),
            value: @utf8.encode("1"),
          })
          out.push(r)
        }
      }
    }
    return Ok((updates, out))
  }
  let states : Map[String, DedupeState] = Map([])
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
    match dedupe_state_parse(cfg, text) {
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
        "dedupe needs a key on every record: the key IS the deduplication dimension (set it with operator-keyfield, or make a window part of it with operator-tumble)",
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
    let ts = match dedupe_ts(cfg, obj) {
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
    let first = existing is None
    let s = match existing {
      Some(s) => s
      None => {
        let fresh = DedupeState::{ last_ts: 0L, wm: 0L, }
        states[k] = fresh
        all_keys.push(k)
        fresh
      }
    }
    if ts > s.last_ts {
      s.last_ts = ts
    }
    if first {
      out.push(r)
    }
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
          value: @utf8.encode(dedupe_state_text(cfg, s)),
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
