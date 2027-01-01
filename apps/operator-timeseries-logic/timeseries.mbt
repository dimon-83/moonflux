// SPDX-License-Identifier: Apache-2.0
// apps/operator-timeseries-logic/timeseries.mbt: the pure logic of
// std.timeseries (per-key rate / EWMA over event time), shared by the
// wasm ABI wrapper and the compiled-in native wrapper. Config parsing,
// state JSON and per-batch computation live here; no ABI, no globals,
// no IO.
//

///|
pub struct ColSpec {
  op : String
  field : String
  alias : String
  alpha : Double
  half_life_ms : Double
  has_alpha : Bool
  has_half_life : Bool
}

///|
pub struct TsConfig {
  mut time_field : String
  mut time_format : String
  mut columns : Array[ColSpec]
  /// Event-time key TTL (0 disabled): a host watermark past last_ts + ttl
  /// removes the group state with a tombstone. Not part of the state
  /// signature (policy, like late/max_active in other operators).
  mut key_ttl_ms : Int64
}

///|
fn default_config() -> TsConfig {
  TsConfig::{
    time_field: "",
    time_format: "iso8601",
    columns: [],
    key_ttl_ms: 0L,
  }
}

///|
fn is_identifier(s : String) -> Bool {
  let n = s.length()
  if n == 0 {
    return false
  }
  for i in 0..<n {
    let c = s[i]
    let ok = if i == 0 {
      (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_'
    } else {
      (c >= 'a' && c <= 'z') ||
      (c >= 'A' && c <= 'Z') ||
      (c >= '0' && c <= '9') ||
      c == '_'
    }
    if !ok {
      return false
    }
  }
  true
}

///|
fn contains_string(xs : Array[String], want : String) -> Bool {
  for x in xs {
    if x == want {
      return true
    }
  }
  false
}

///|
fn allowed_key(op : String, key : String) -> Bool {
  if key == "op" || key == "field" || key == "as" {
    return true
  }
  if op == "ewma" {
    key == "alpha" || key == "half_life_ms"
  } else {
    false
  }
}

///|
fn parse_columns(value : Json) -> Result[Array[ColSpec], String] {
  let items = match value {
    Array(items) => items
    _ => return Err("columns must be an array")
  }
  if items.length() == 0 {
    return Err("columns must not be empty")
  }
  let out : Array[ColSpec] = []
  let aliases : Array[String] = []
  for i, item in items {
    let obj = match item {
      Object(obj) => obj
      _ => return Err("columns[\{i}] must be an object")
    }
    let op = match obj.get("op") {
      Some(String(text)) => text
      _ => return Err("columns[\{i}].op must be a string")
    }
    if op != "rate" && op != "ewma" {
      return Err("columns[\{i}].op must be rate or ewma")
    }
    for key in obj.keys() {
      if !allowed_key(op, key) {
        return Err("columns[\{i}]: unknown config key \{key} for \{op}")
      }
    }
    let field = match obj.get("field") {
      Some(String(text)) => text
      _ => return Err("columns[\{i}].field must be a string")
    }
    if field.length() == 0 {
      return Err("columns[\{i}].field must not be empty")
    }
    let alias = match obj.get("as") {
      Some(String(text)) => text
      _ => return Err("columns[\{i}].as must be a string")
    }
    if !is_identifier(alias) {
      return Err("columns[\{i}].as must be an identifier")
    }
    if contains_string(aliases, alias) {
      return Err("duplicate timeseries alias '\{alias}'")
    }
    aliases.push(alias)
    let mut alpha = 0.0
    let mut half_life_ms = 0.0
    let mut has_alpha = false
    let mut has_half_life = false
    if op == "ewma" {
      match obj.get("alpha") {
        None => ()
        Some(Number(n, ..)) => {
          alpha = n
          has_alpha = true
        }
        Some(_) => return Err("columns[\{i}].alpha must be a number")
      }
      match obj.get("half_life_ms") {
        None => ()
        Some(Number(n, ..)) => {
          half_life_ms = n
          has_half_life = true
        }
        Some(_) => return Err("columns[\{i}].half_life_ms must be a number")
      }
      if has_alpha && has_half_life {
        return Err(
          "columns[\{i}]: ewma takes exactly one of alpha or half_life_ms",
        )
      }
      if !has_alpha && !has_half_life {
        return Err("columns[\{i}]: ewma requires alpha or half_life_ms")
      }
      if has_alpha {
        // NaN fails both comparisons and is rejected with out-of-range values.
        if !(alpha > 0.0 && alpha <= 1.0) {
          return Err("columns[\{i}].alpha must be > 0 and <= 1")
        }
      } else if !(half_life_ms > 0.0) {
        return Err("columns[\{i}].half_life_ms must be > 0")
      }
    }
    out.push(ColSpec::{
      op,
      field,
      alias,
      alpha,
      half_life_ms,
      has_alpha,
      has_half_life,
    })
  }
  Ok(out)
}

///|
fn parse_config(config : Bytes) -> Result[TsConfig, String] {
  let raw = match @sdk.parse_config(config) {
    Ok(raw) => raw
    Err(e) => return Err(e)
  }
  let out = default_config()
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
      "key_ttl_ms" =>
        match raw.get(key) {
          Some(Number(n, ..)) => {
            let i = n.to_int64()
            if !n.is_finite() ||
              i.to_double() != n ||
              i < 0L ||
              i > 9007199254740991L {
              return Err(
                "key_ttl_ms must be 0 (disabled) or a positive integer below 2^53",
              )
            }
            out.key_ttl_ms = i
          }
          _ =>
            return Err(
              "key_ttl_ms must be 0 (disabled) or a positive integer below 2^53",
            )
        }
      "columns" =>
        match raw.get(key) {
          Some(value) =>
            match parse_columns(value) {
              Ok(columns) => out.columns = columns
              Err(e) => return Err(e)
            }
          None => ()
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
  if out.columns.length() == 0 {
    return Err("columns is required")
  }
  Ok(out)
}

///|
fn signature_of(cfg : TsConfig) -> Json {
  let columns : Array[Json] = []
  for spec in cfg.columns {
    let row : Array[Json] = [
      Json::string(spec.op),
      Json::string(spec.field),
      Json::string(spec.alias),
    ]
    if spec.has_alpha {
      row.push(Json::number(spec.alpha))
    } else {
      row.push(Json::null())
    }
    if spec.has_half_life {
      row.push(Json::number(spec.half_life_ms))
    } else {
      row.push(Json::null())
    }
    columns.push(Json::array(row))
  }
  let obj : Map[String, Json] = {}
  obj["time_field"] = Json::string(cfg.time_field)
  obj["time_format"] = Json::string(cfg.time_format)
  obj["columns"] = Json::array(columns)
  Json::object(obj)
}

///|
priv struct ColState {
  mut has : Bool
  mut value : Double
  mut ts_ms : Int64
}

///|
priv struct KeyState {
  mut has_last : Bool
  mut last_ts : Int64
  cols : Array[ColState]
}

///|
fn new_col_state() -> ColState {
  ColState::{ has: false, value: 0.0, ts_ms: 0L, }
}

///|
fn new_key_state(ncols : Int32) -> KeyState {
  let cols : Array[ColState] = []
  for _ in 0..<ncols {
    cols.push(new_col_state())
  }
  KeyState::{ has_last: false, last_ts: 0L, cols, }
}

///|
fn state_text(cfg : TsConfig, ks : KeyState) -> String {
  let cols : Array[Json] = []
  for st in ks.cols {
    let m : Map[String, Json] = {}
    m["h"] = Json::boolean(st.has)
    m["v"] = Json::number(st.value)
    m["t"] = Json::number(st.ts_ms.to_double())
    cols.push(Json::object(m))
  }
  let obj : Map[String, Json] = {}
  obj["v"] = Json::number(1.0)
  obj["sig"] = signature_of(cfg)
  obj["last_ts"] = Json::number(ks.last_ts.to_double())
  obj["cols"] = Json::array(cols)
  Json::object(obj).stringify()
}

///|
fn check_state_keys(
  obj : Map[String, Json],
  allowed : Array[String],
) -> Result[Unit, String] {
  for key in obj.keys() {
    if !contains_string(allowed, key) {
      return Err("unknown state member \{key}")
    }
  }
  Ok(())
}

///|
fn json_i64(v : Json, what : String) -> Result[Int64, String] {
  match v {
    Number(n, ..) => {
      let i = n.to_int64()
      if i.to_double() != n {
        Err("\{what} must be an integer")
      } else {
        Ok(i)
      }
    }
    _ => Err("\{what} must be a number")
  }
}

///|
fn json_f64(v : Json, what : String) -> Result[Double, String] {
  match v {
    Number(n, ..) => Ok(n)
    _ => Err("\{what} must be a number")
  }
}

///|
fn json_bool(v : Json, what : String) -> Result[Bool, String] {
  match v {
    True => Ok(true)
    False => Ok(false)
    _ => Err("\{what} must be a boolean")
  }
}

///|
fn parse_state(cfg : TsConfig, text : String) -> Result[KeyState, String] {
  let parsed = match (Ok(@json.parse(text)) catch { e => Err(e) }) {
    Ok(json) => json
    Err(e) => return Err("state is not JSON: \{e}")
  }
  let obj = match parsed {
    Object(obj) => obj
    _ => return Err("state envelope must be a JSON object")
  }
  match check_state_keys(obj, ["v", "sig", "last_ts", "cols"]) {
    Ok(_) => ()
    Err(e) => return Err(e)
  }
  let version = match obj.get("v") {
    Some(v) =>
      match json_i64(v, "v") {
        Ok(v) => v
        Err(e) => return Err(e)
      }
    None => return Err("state has no version")
  }
  if version != 1L {
    return Err("unknown timeseries state version \{version}")
  }
  let sig = match obj.get("sig") {
    Some(sig) => sig
    None => return Err("state envelope has no configuration signature")
  }
  if sig != signature_of(cfg) {
    return Err(
      "timeseries state was written for a different configuration; use a new state topic or clear the old state",
    )
  }
  let last_ts = match obj.get("last_ts") {
    Some(v) =>
      match json_i64(v, "last_ts") {
        Ok(v) => v
        Err(e) => return Err(e)
      }
    None => return Err("state has no last_ts")
  }
  if last_ts < 0L {
    return Err("state last_ts must be non-negative")
  }
  let cols_json = match obj.get("cols") {
    Some(Array(items)) => items
    _ => return Err("state has no cols array")
  }
  if cols_json.length() != cfg.columns.length() {
    return Err(
      "timeseries state has \{cols_json.length()} columns, config declares \{cfg.columns.length()}",
    )
  }
  let cols : Array[ColState] = []
  for i, item in cols_json {
    let co = match item {
      Object(o) => o
      _ => return Err("state cols[\{i}] must be an object")
    }
    match check_state_keys(co, ["h", "v", "t"]) {
      Ok(_) => ()
      Err(e) => return Err("state cols[\{i}]: \{e}")
    }
    let has = match co.get("h") {
      Some(v) =>
        match json_bool(v, "h") {
          Ok(b) => b
          Err(e) => return Err("state cols[\{i}]: \{e}")
        }
      None => return Err("state cols[\{i}] is missing h")
    }
    let value = match co.get("v") {
      Some(v) =>
        match json_f64(v, "v") {
          Ok(d) => d
          Err(e) => return Err("state cols[\{i}]: \{e}")
        }
      None => return Err("state cols[\{i}] is missing v")
    }
    let t = match co.get("t") {
      Some(v) =>
        match json_i64(v, "t") {
          Ok(x) => x
          Err(e) => return Err("state cols[\{i}]: \{e}")
        }
      None => return Err("state cols[\{i}] is missing t")
    }
    if t < 0L {
      return Err("state cols[\{i}] timestamp must be non-negative")
    }
    if has && t > last_ts {
      return Err("state cols[\{i}] timestamp is newer than last_ts")
    }
    cols.push(ColState::{ has, value, ts_ms: t, })
  }
  Ok(KeyState::{ has_last: true, last_ts, cols, })
}

///|
fn field_value(obj : Map[String, Json], field : String) -> Json {
  match obj.get(field) {
    Some(v) => v
    None => Json::null()
  }
}

///|
fn record_timestamp(
  cfg : TsConfig,
  obj : Map[String, Json],
) -> Result[Int64, String] {
  let ts_ms = match obj.get(cfg.time_field) {
    Some(String(text)) if cfg.time_format == "iso8601" =>
      match @sdk.parse_iso8601_ms(text) {
        Ok(ms) => ms
        Err(e) => return Err("row: \{e}")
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
    _ => return Err("row has no \{cfg.time_field} usable as \{cfg.time_format}")
  }
  if ts_ms < 0L {
    return Err("event time must be non-negative")
  }
  Ok(ts_ms)
}

///|
/// Deterministic 1 - 2^(-x) for x >= 0, without platform math imports.
///
/// x = k + f with k = floor(x) and f in [0, 1): 2^(-x) = 2^(-k) * exp(-f*ln2).
/// The exponential is the Taylor series of exp(y), |y| < ln2; 19 terms are
/// far below one double ulp of accuracy. For k == 0 the weight is taken
/// directly from the series remainder (-rest), so small x keeps its relative
/// precision instead of subtracting two nearly equal numbers. x >= 60 returns
/// 1.0: 2^-60 is below half an ulp of 1, so the weight rounds to 1 anyway.
fn one_minus_exp2_neg(x : Double) -> Double {
  if x <= 0.0 {
    return 0.0
  }
  if x >= 60.0 {
    return 1.0
  }
  let k = x.to_int()
  let f = x - k.to_double()
  let y = -f * 0.6931471805599453
  let mut term = 1.0
  let mut rest = 0.0
  for n in 1..<20 {
    term = term * y / n.to_double()
    rest += term
  }
  if k == 0 {
    return -rest
  }
  let mut scale = 1.0
  for _ in 0..<k {
    scale = scale * 0.5
  }
  let decay = scale * (1.0 + rest)
  let weight = 1.0 - decay
  if weight < 0.0 {
    0.0
  } else if weight > 1.0 {
    1.0
  } else {
    weight
  }
}

///|
fn is_finite_double(x : Double) -> Bool {
  x == x && x - x == 0.0
}

///|
fn apply_column(
  spec : ColSpec,
  st : ColState,
  ts_ms : Int64,
  current : Json,
) -> Result[Json, String] {
  match current {
    Null => Ok(Json::null())
    Number(n, ..) =>
      match spec.op {
        "rate" => {
          let out = if !st.has {
            Json::null()
          } else {
            let dt_ms = ts_ms - st.ts_ms
            if dt_ms == 0L {
              Json::null()
            } else {
              let rate = (n - st.value) / (dt_ms.to_double() / 1000.0)
              if !is_finite_double(rate) {
                return Err("field '\{spec.field}' produced a non-finite rate")
              }
              Json::number(rate)
            }
          }
          // Baseline updates on every numeric sample, including dt == 0.
          st.has = true
          st.value = n
          st.ts_ms = ts_ms
          Ok(out)
        }
        "ewma" => {
          let out = if !st.has {
            st.has = true
            st.value = n
            st.ts_ms = ts_ms
            Json::number(n)
          } else if spec.has_half_life {
            let dt_ms = ts_ms - st.ts_ms
            let next = if dt_ms == 0L {
              // dt == 0 leaves the half-life EWMA unchanged.
              st.value
            } else {
              let weight = one_minus_exp2_neg(
                dt_ms.to_double() / spec.half_life_ms,
              )
              st.value + weight * (n - st.value)
            }
            if !is_finite_double(next) {
              return Err("field '\{spec.field}' produced a non-finite EWMA")
            }
            st.value = next
            st.ts_ms = ts_ms
            Json::number(next)
          } else {
            let next = spec.alpha * n + (1.0 - spec.alpha) * st.value
            if !is_finite_double(next) {
              return Err("field '\{spec.field}' produced a non-finite EWMA")
            }
            st.value = next
            st.ts_ms = ts_ms
            Json::number(next)
          }
          Ok(out)
        }
        _ => Err("unsupported timeseries op '\{spec.op}'")
      }
    _ => Err("field '\{spec.field}' must be numeric or null")
  }
}

///|

///|
pub fn timeseries_default_config() -> TsConfig {
  default_config()
}

///|
pub fn timeseries_parse_config(config : Bytes) -> Result[TsConfig, String] {
  parse_config(config)
}

///|
fn ts_parse_control(value : Bytes) -> Result[(Bool, Int64), String] {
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
/// One stateful batch for std.timeseries. `cfg` was parsed/validated
/// once at construction; the body is the same code the wasm guest runs.
pub fn timeseries_process(
  cfg : TsConfig,
  state_in : Array[@operator.StateEntry],
  records : Array[@protocol.Record],
) -> Result[(Array[@operator.StateEntry], Array[@protocol.Record]), String] {
  if cfg.columns.length() == 0 {
    return Err("timeseries is not configured (columns is required)")
  }
  let states : Map[String, KeyState] = {}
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
      Ok(ks) => {
        states[key] = ks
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
        "timeseries needs a key on every record (set it with operator-keyfield)",
      )
    }
    let key = match
      (Ok(@utf8.decode(r.key[0:r.key.length()])) catch { e => Err(e) }) {
      Ok(text) => text
      Err(_) => return Err("record key is not UTF-8 text")
    }
    if key == @operator.WATERMARK_KEY {
      let (finish, wm) = match ts_parse_control(r.value) {
        Ok(pair) => pair
        Err(e) => return Err(e)
      }
      if !finish && cfg.key_ttl_ms > 0L {
        for k in all_keys {
          let ks = states[k]
          if ks.has_last && ks.last_ts + cfg.key_ttl_ms <= wm {
            let _ = states.remove(k)
          }
          // Mark every group touched: the host view still holds the keys, but
          // the returned state set must carry both survivors and tombstones
          // so a caller replaying the returned entries sees the same view.
          match touched_set.get(k) {
            Some(_) => ()
            None => {
              touched_set[k] = true
              touched.push(k)
            }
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
    let ts_ms = match record_timestamp(cfg, obj) {
      Ok(ts) => ts
      Err(e) => return Err(e)
    }
    let ks = match states.get(key) {
      Some(ks) => ks
      None => {
        let fresh = new_key_state(cfg.columns.length())
        states[key] = fresh
        all_keys.push(key)
        fresh
      }
    }
    if ks.has_last && ts_ms < ks.last_ts {
      return Err(
        "out-of-order record for key '\{key}': event time \{ts_ms} is earlier than \{ks.last_ts}",
      )
    }
    for spec in cfg.columns {
      match obj.get(spec.alias) {
        Some(_) =>
          return Err(
            "timeseries alias '\{spec.alias}' collides with an existing field",
          )
        None => ()
      }
    }
    for i, spec in cfg.columns {
      let current = field_value(obj, spec.field)
      let value = match apply_column(spec, ks.cols[i], ts_ms, current) {
        Ok(value) => value
        Err(e) => return Err("column '\{spec.alias}': \{e}")
      }
      obj[spec.alias] = value
    }
    ks.has_last = true
    ks.last_ts = ts_ms
    out.push(@protocol.Record::{
      timestamp: r.timestamp,
      key: @utf8.encode(key),
      value: @utf8.encode(Json::object(obj).stringify()),
      headers: r.headers,
    })
    match touched_set.get(key) {
      Some(_) => ()
      None => {
        touched_set[key] = true
        touched.push(key)
      }
    }
  }
  let final_updates : Array[@operator.StateEntry] = []
  for key in touched {
    match states.get(key) {
      Some(ks) =>
        final_updates.push(@operator.StateEntry::{
          key: @utf8.encode(key),
          value: @utf8.encode(state_text(cfg, ks)),
        })
      None =>
        final_updates.push(@operator.StateEntry::{
          key: @utf8.encode(key),
          value: b"",
        })
    }
  }
  Ok((final_updates, out))
}

///|
/// Columnar snapshot of one EWMA column's state.
pub(all) struct TimeseriesColSnapshot {
  has : Bool
  value : Double
  ts_ms : Int64
}

///|
pub(all) struct TimeseriesStateSnapshot {
  last_ts : Int64
  cols : Array[TimeseriesColSnapshot]
}

///|
/// Encodes a typed snapshot through the row engine's `state_text`.
pub fn timeseries_ewma_snapshot_text(
  cfg : TsConfig,
  snap : TimeseriesStateSnapshot,
) -> Result[String, String] {
  if snap.cols.length() != cfg.columns.length() {
    return Err(
      "timeseries snapshot has \{snap.cols.length()} columns, config declares \{cfg.columns.length()}",
    )
  }
  let cols : Array[ColState] = []
  for i, spec in cfg.columns {
    if spec.op != "ewma" || spec.has_half_life {
      return Err(
        "timeseries state for column '\{spec.alias}' is not an alpha EWMA; the columnar snapshot API supports alpha EWMA only",
      )
    }
    let c = snap.cols[i]
    cols.push(ColState::{ has: c.has, value: c.value, ts_ms: c.ts_ms, })
  }
  let ks = KeyState::{ has_last: true, last_ts: snap.last_ts, cols, }
  Ok(state_text(cfg, ks))
}

///|
/// Decodes row-engine state text into typed EWMA snapshots after validating it
/// with the row engine's own `parse_state`.
pub fn timeseries_ewma_snapshot_load(
  cfg : TsConfig,
  text : String,
) -> Result[TimeseriesStateSnapshot, String] {
  let ks = match parse_state(cfg, text) {
    Ok(ks) => ks
    Err(e) => return Err(e)
  }
  let cols : Array[TimeseriesColSnapshot] = []
  for i, spec in cfg.columns {
    if spec.op != "ewma" || spec.has_half_life {
      return Err(
        "timeseries state for column '\{spec.alias}' is not an alpha EWMA; the columnar snapshot API supports alpha EWMA only",
      )
    }
    let c = ks.cols[i]
    cols.push(TimeseriesColSnapshot::{
      has: c.has,
      value: c.value,
      ts_ms: c.ts_ms,
    })
  }
  Ok(TimeseriesStateSnapshot::{ last_ts: ks.last_ts, cols, })
}
