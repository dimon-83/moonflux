// SPDX-License-Identifier: Apache-2.0
// apps/operator-timeout: the pure logic of std.timeout, a keyed absence
// detector over event time. It is compiled into the host as a native builtin.
//
// Config (through the builtin transform config; unknown keys are refused):
//   {"time_field":"ts","time_format":"epoch_ms"|"iso8601",
//    "timeout_ms":30000,"key_ttl_ms":0,"late":"reject"|"drop"}
//
// Every record must carry a key (the group, normally a device id) and a JSON
// object value with the configured event-time field. The operator tracks the
// latest event time seen for each group. A watermark W closes the silence
// period of a group when last_ts + timeout_ms <= W: exactly one TIMEOUT event
// is emitted for that silent period. A later record for the group emits one
// RECOVERED event and opens a new silence period. A finish signal emits every
// still-open silence period once (trigger="finish").
//
// Late input: a record whose event time is below the group watermark is
// rejected (late="reject", the whole batch fails) or skipped and counted
// (late="drop"). No wall clock, random source or IO is read here.
//
// Output (JSON, schema moonflux.timeout.v1, key = group):
//   TIMEOUT:   {"schema","group","status":"TIMEOUT","last_ts","deadline",
//               "watermark","trigger":"watermark"|"finish"}
//   RECOVERED: {"schema","group","status":"RECOVERED","last_ts","deadline",
//               "watermark","previous_ts"}
//
// State is one JSON entry per group (version 1, semantic config signature):
//   {"v":1,"time_field":"ts","time_format":"epoch_ms","timeout_ms":30000,
//    "wm":W,"last_ts":T,"fired":false,"late_dropped":0,"timeouts":0,
//    "recoveries":0}

///|
const MAX_SAFE_MS = 9007199254740991L

///|
pub struct TimeoutConfig {
  mut time_field : String
  mut time_format : String
  mut timeout_ms : Int64
  /// Optional event-time key TTL: when the watermark reaches
  /// `last_ts + key_ttl_ms` the group's state is removed with a tombstone
  /// (and a later record starts a fresh silence period). 0 disables it.
  mut key_ttl_ms : Int64
  mut late : String
}

///|
pub fn timeout_default_config() -> TimeoutConfig {
  TimeoutConfig::{
    time_field: "",
    time_format: "epoch_ms",
    timeout_ms: 0L,
    key_ttl_ms: 0L,
    late: "reject",
  }
}

///|
fn parse_config(config : Bytes) -> Result[TimeoutConfig, String] {
  let raw = match @sdk.parse_config(config) {
    Ok(raw) => raw
    Err(e) => return Err(e)
  }
  let out = timeout_default_config()
  for key in raw.keys() {
    match key {
      "time_field" =>
        match raw.get(key) {
          Some(String(text)) => out.time_field = text
          _ => return Err("time_field must be a string")
        }
      "time_format" =>
        match raw.get(key) {
          Some(String(text)) => out.time_format = text
          _ => return Err("time_format must be a string")
        }
      "timeout_ms" =>
        match raw.get(key) {
          Some(Number(n, ..)) => {
            let i = n.to_int64()
            if i.to_double() != n {
              return Err("timeout_ms must be an integer")
            }
            out.timeout_ms = i
          }
          _ => return Err("timeout_ms must be a number")
        }
      "key_ttl_ms" =>
        match raw.get(key) {
          Some(Number(n, ..)) => {
            let i = n.to_int64()
            if i.to_double() != n {
              return Err("key_ttl_ms must be an integer")
            }
            out.key_ttl_ms = i
          }
          _ => return Err("key_ttl_ms must be a number")
        }
      "late" =>
        match raw.get(key) {
          Some(String(text)) => out.late = text
          _ => return Err("late must be a string")
        }
      _ => return Err("unknown config key \{key}")
    }
  }
  if out.time_field.length() == 0 {
    return Err("time_field is required")
  }
  if out.time_format != "iso8601" && out.time_format != "epoch_ms" {
    return Err("time_format must be iso8601 or epoch_ms")
  }
  if out.timeout_ms <= 0L || out.timeout_ms > MAX_SAFE_MS {
    return Err("timeout_ms must be a positive integer below 2^53")
  }
  if out.key_ttl_ms < 0L || out.key_ttl_ms > MAX_SAFE_MS {
    return Err(
      "key_ttl_ms must be 0 (disabled) or a positive integer below 2^53",
    )
  }
  if out.key_ttl_ms > 0L && out.key_ttl_ms < out.timeout_ms {
    return Err("key_ttl_ms must be >= timeout_ms when enabled")
  }
  if out.late != "reject" && out.late != "drop" {
    return Err("late must be reject or drop")
  }
  Ok(out)
}

///|
/// The config accepted at construction (empty config is refused by init so a
/// misconfigured builtin fails at apply time, not on the first record).
pub fn timeout_parse_config(config : Bytes) -> Result[TimeoutConfig, String] {
  parse_config(config)
}

///|
priv struct TimeoutState {
  mut wm : Int64
  mut last_ts : Int64
  mut fired : Bool
  mut late_dropped : Int64
  mut timeouts : Int64
  mut recoveries : Int64
}

///|
fn fresh_state() -> TimeoutState {
  TimeoutState::{
    wm: 0L,
    last_ts: 0L,
    fired: false,
    late_dropped: 0L,
    timeouts: 0L,
    recoveries: 0L,
  }
}

///|
fn int_field(obj : Map[String, Json], name : String) -> Result[Int64, String] {
  match obj.get(name) {
    Some(Number(n, ..)) => {
      let i = n.to_int64()
      if i.to_double() != n {
        return Err("state field '\{name}' must be an integer")
      }
      Ok(i)
    }
    _ => Err("state field '\{name}' must be a number")
  }
}

///|
fn bool_field(obj : Map[String, Json], name : String) -> Result[Bool, String] {
  match obj.get(name) {
    Some(True) => Ok(true)
    Some(False) => Ok(false)
    _ => Err("state field '\{name}' must be a boolean")
  }
}

///|
fn parse_state(
  cfg : TimeoutConfig,
  text : String,
) -> Result[TimeoutState, String] {
  let parsed = match (Ok(@json.parse(text)) catch { e => Err(e) }) {
    Ok(json) => json
    Err(e) => return Err("state is not JSON: \{e}")
  }
  let obj = match parsed {
    Object(obj) => obj
    _ => return Err("state must be a JSON object")
  }
  match obj.get("v") {
    Some(Number(n, ..)) if n.to_int64() == 1L && n == 1.0 => ()
    _ => return Err("unsupported state version")
  }
  match obj.get("time_field") {
    Some(String(s)) if s == cfg.time_field => ()
    _ => return Err("state was written with a different time_field")
  }
  match obj.get("time_format") {
    Some(String(s)) if s == cfg.time_format => ()
    _ => return Err("state was written with a different time_format")
  }
  match int_field(obj, "timeout_ms") {
    Ok(v) if v == cfg.timeout_ms => ()
    Ok(_) => return Err("state was written with a different timeout_ms")
    Err(e) => return Err(e)
  }
  match obj.get("key_ttl_ms") {
    None => ()
    Some(_) =>
      match int_field(obj, "key_ttl_ms") {
        Ok(v) if v == cfg.key_ttl_ms => ()
        Ok(_) => return Err("state was written with a different key_ttl_ms")
        Err(e) => return Err(e)
      }
  }
  let s = fresh_state()
  s.wm = match int_field(obj, "wm") {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  s.last_ts = match int_field(obj, "last_ts") {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  s.fired = match bool_field(obj, "fired") {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  s.late_dropped = match int_field(obj, "late_dropped") {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  s.timeouts = match int_field(obj, "timeouts") {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  s.recoveries = match int_field(obj, "recoveries") {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  Ok(s)
}

///|
fn state_text(cfg : TimeoutConfig, s : TimeoutState) -> String {
  let obj : Map[String, Json] = {}
  obj["v"] = Json::number(1.0)
  obj["time_field"] = Json::string(cfg.time_field)
  obj["time_format"] = Json::string(cfg.time_format)
  obj["timeout_ms"] = Json::number(cfg.timeout_ms.to_double())
  obj["key_ttl_ms"] = Json::number(cfg.key_ttl_ms.to_double())
  obj["wm"] = Json::number(s.wm.to_double())
  obj["last_ts"] = Json::number(s.last_ts.to_double())
  obj["fired"] = Json::boolean(s.fired)
  obj["late_dropped"] = Json::number(s.late_dropped.to_double())
  obj["timeouts"] = Json::number(s.timeouts.to_double())
  obj["recoveries"] = Json::number(s.recoveries.to_double())
  Json::object(obj).stringify()
}

///|
fn record_timestamp(
  cfg : TimeoutConfig,
  obj : Map[String, Json],
) -> Result[Int64, String] {
  let ts_ms = match obj.get(cfg.time_field) {
    Some(String(text)) if cfg.time_format == "iso8601" =>
      match @sdk.parse_iso8601_ms(text) {
        Ok(ms) => ms
        Err(e) => return Err("record: \{e}")
      }
    Some(Number(n, ..)) if cfg.time_format == "epoch_ms" => {
      let i = n.to_int64()
      if i.to_double() != n {
        return Err(
          "time field '\{cfg.time_field}' must be an integer epoch_ms value",
        )
      }
      i
    }
    _ =>
      return Err("record has no \{cfg.time_field} usable as \{cfg.time_format}")
  }
  if ts_ms < 0L {
    return Err("event time must be non-negative")
  }
  Ok(ts_ms)
}

///|
fn status_record(
  group : String,
  ts : Int64,
  fields : Map[String, Json],
) -> @protocol.Record {
  let obj : Map[String, Json] = {}
  obj["schema"] = Json::string("moonflux.timeout.v1")
  obj["group"] = Json::string(group)
  for k, v in fields {
    obj[k] = v
  }
  @protocol.Record::{
    timestamp: ts,
    key: @utf8.encode(group),
    value: @utf8.encode(Json::object(obj).stringify()),
    headers: [],
  }
}

///|
fn timeout_record(
  group : String,
  last_ts : Int64,
  deadline : Int64,
  watermark : Int64,
  trigger : String,
) -> @protocol.Record {
  let fields : Map[String, Json] = {}
  fields["status"] = Json::string("TIMEOUT")
  fields["last_ts"] = Json::number(last_ts.to_double())
  fields["deadline"] = Json::number(deadline.to_double())
  fields["watermark"] = Json::number(watermark.to_double())
  fields["trigger"] = Json::string(trigger)
  let ts = if trigger == "finish" { deadline } else { watermark }
  status_record(group, ts, fields)
}

///|
fn recovered_record(
  group : String,
  previous_ts : Int64,
  ts : Int64,
  deadline : Int64,
  watermark : Int64,
) -> @protocol.Record {
  let fields : Map[String, Json] = {}
  fields["status"] = Json::string("RECOVERED")
  fields["last_ts"] = Json::number(ts.to_double())
  fields["deadline"] = Json::number(deadline.to_double())
  fields["watermark"] = Json::number(watermark.to_double())
  fields["previous_ts"] = Json::number(previous_ts.to_double())
  status_record(group, ts, fields)
}

///|
fn parse_control(value : Bytes) -> Result[(Bool, Int64), String] {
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
fn watermark_ts(s : TimeoutState, wm : Int64) -> Int64 {
  if wm > s.wm {
    s.wm = wm
  }
  s.wm
}

///|
/// One stateful batch for std.timeout. `cfg` was parsed and validated once at
/// construction. The reserved watermark/finish record is host-injected only;
/// it advances every tracked group, exactly like std.aggregate.
pub fn timeout_process(
  cfg : TimeoutConfig,
  state_in : Array[@operator.StateEntry],
  records : Array[@protocol.Record],
) -> Result[(Array[@operator.StateEntry], Array[@protocol.Record]), String] {
  if cfg.time_field.length() == 0 || cfg.timeout_ms <= 0L {
    return Err(
      "timeout is not configured (time_field and timeout_ms are required)",
    )
  }
  let states : Map[String, TimeoutState] = {}
  let all_keys : Array[String] = []
  for entry in state_in {
    let key = match
      (Ok(@utf8.decode(entry.key[0:entry.key.length()])) catch { e => Err(e) }) {
      Ok(text) => text
      Err(_) => return Err("state key is not UTF-8 text")
    }
    let value = match
      (Ok(@utf8.decode(entry.value[0:entry.value.length()])) catch {
        e => Err(e)
      }) {
      Ok(text) => text
      Err(_) => return Err("state value for \{key} is not UTF-8 text")
    }
    match parse_state(cfg, value) {
      Ok(s) => {
        states[key] = s
        all_keys.push(key)
      }
      Err(e) => return Err("state for \{key}: \{e}")
    }
  }
  let out : Array[@protocol.Record] = []
  let touched : Array[String] = []
  let touched_set : Map[String, Bool] = {}
  for r in records {
    if r.key.length() == 0 {
      return Err(
        "timeout needs a key on every record (set it with operator-keyfield)",
      )
    }
    let group = match
      (Ok(@utf8.decode(r.key[0:r.key.length()])) catch { e => Err(e) }) {
      Ok(text) => text
      Err(_) => return Err("record key is not UTF-8 text")
    }
    if group == @operator.WATERMARK_KEY {
      let (finish, wm) = match parse_control(r.value) {
        Ok(pair) => pair
        Err(e) => return Err(e)
      }
      for key in all_keys {
        let s = states[key]
        match touched_set.get(key) {
          Some(_) => ()
          None => {
            touched_set[key] = true
            touched.push(key)
          }
        }
        let w = watermark_ts(s, wm)
        if !s.fired {
          let deadline = s.last_ts + cfg.timeout_ms
          if finish {
            s.fired = true
            s.timeouts = s.timeouts + 1L
            out.push(timeout_record(key, s.last_ts, deadline, w, "finish"))
          } else if deadline <= w {
            s.fired = true
            s.timeouts = s.timeouts + 1L
            out.push(timeout_record(key, s.last_ts, deadline, w, "watermark"))
          }
        }
        // Event-time key TTL: once the watermark is past the group's last
        // activity + ttl, the state is removed with a tombstone. A later
        // record starts a fresh group (and can time out again).
        if cfg.key_ttl_ms > 0L && !finish && s.last_ts + cfg.key_ttl_ms <= w {
          let _ = states.remove(key)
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
    let ts = match record_timestamp(cfg, obj) {
      Ok(ts) => ts
      Err(e) => return Err(e)
    }
    let s = match states.get(group) {
      Some(s) => s
      None => {
        let fresh = fresh_state()
        states[group] = fresh
        all_keys.push(group)
        fresh
      }
    }
    if ts < s.wm {
      if cfg.late == "drop" {
        s.late_dropped = s.late_dropped + 1L
        match touched_set.get(group) {
          Some(_) => ()
          None => {
            touched_set[group] = true
            touched.push(group)
          }
        }
        continue
      }
      return Err(
        "late record for group '\{group}': event time \{ts} is older than watermark \{s.wm} (late=reject)",
      )
    }
    if s.fired {
      s.fired = false
      s.recoveries = s.recoveries + 1L
      out.push(
        recovered_record(group, s.last_ts, ts, ts + cfg.timeout_ms, s.wm),
      )
    }
    if ts > s.last_ts {
      s.last_ts = ts
    }
    match touched_set.get(group) {
      Some(_) => ()
      None => {
        touched_set[group] = true
        touched.push(group)
      }
    }
  }
  let updates : Array[@operator.StateEntry] = []
  for key in touched {
    match states.get(key) {
      Some(s) =>
        updates.push(@operator.StateEntry::{
          key: @utf8.encode(key),
          value: @utf8.encode(state_text(cfg, s)),
        })
      None =>
        // an explicit tombstone: the host removes the key from its view and
        // the state topic records the deletion for replay.
        updates.push(@operator.StateEntry::{
          key: @utf8.encode(key),
          value: b"",
        })
    }
  }
  Ok((updates, out))
}
