// SPDX-License-Identifier: Apache-2.0
// ABI v1 + v3 surface of the time-series rate/EWMA operator.
//
// Config (through mf_op_init; unknown keys are refused):
//   {"time_field":"ts",
//    "time_format":"iso8601|epoch_ms",           // default iso8601
//    "columns":[
//      {"op":"rate","field":"counter","as":"rate_s"},
//      {"op":"ewma","field":"temperature","alpha":0.2,"as":"ewma"},
//      {"op":"ewma","field":"temperature","half_life_ms":1000,"as":"ewma_time"}
//    ]}
//
// Groups come from the record key (set it with operator-keyfield first).
// Every input record must carry a usable event time in time_field: an
// epoch-millisecond number for `epoch_ms`, or an ISO-8601 string with a fixed
// offset for `iso8601` (parsed by the SDK's pure date parser). Event times per
// key must be non-decreasing; a record older than the last event time seen for
// its key is refused by name and the whole batch is fail-closed (no records
// emitted, no state committed). There is no clock and no timer.
//
// The operator emits exactly one record per input event: the original JSON
// object plus one aliased field per configured column. Existing fields are
// preserved. Aliases must be unique identifiers and must not collide with an
// existing input field (a colliding record is refused by name; overwriting an
// input field is deliberately not implicit).
//
// rate: delta value / delta seconds against the last numeric sample of the
// same column for the same key. The first numeric sample, or a sample whose
// time equals the baseline time (dt == 0), emits null; the numeric sample
// still becomes the new baseline ("baseline updates on each numeric sample").
// Negative deltas are allowed: rate is a derivative, and counter-reset
// semantics are out of scope (a reset simply produces a negative rate).
//
// ewma: exactly one of
//   alpha (0 < alpha <= 1)        per-record update: ewma = alpha*v + (1-alpha)*ewma
//   half_life_ms (> 0)            time decay: ewma = ewma + (1 - 2^(-dt/hl))*(v-ewma)
// The first numeric sample initializes ewma = v. For half-life, dt is measured
// from the column's previous numeric sample; dt == 0 leaves ewma unchanged.
// 2^(-x) is computed in this guest from a Taylor series for exp(-f*ln2) and
// exact powers of two (no platform math imports).
//
// Missing/null field for a column: that column emits null and its state is not
// updated; the other columns still process the record. A non-numeric non-null
// field is refused by name. Missing/null samples therefore leave a column's
// baseline/ewma timestamp untouched, so the next numeric sample is measured
// from the last numeric sample for that column (missing samples gap the time
// base).
//
// State is keyed by the record key. It is JSON text carrying a version, a
// configuration signature (time field, time format and every column), the
// key's global last event time, and one slot per configured column (baseline
// value for rate, current EWMA for ewma, plus the slot's last numeric sample
// time). A state value written under a different configuration is refused by
// name instead of being reinterpreted as data of another shape.

///|
priv struct ColSpec {
  op : String
  field : String
  alias : String
  alpha : Double
  half_life_ms : Double
  has_alpha : Bool
  has_half_life : Bool
}

///|
priv struct TsConfig {
  mut time_field : String
  mut time_format : String
  mut columns : Array[ColSpec]
}

///|
priv struct ConfigCell {
  mut cfg : TsConfig?
}

///|
let config_cell : ConfigCell = ConfigCell::{ cfg: None, }

///|
fn default_config() -> TsConfig {
  TsConfig::{ time_field: "", time_format: "iso8601", columns: [], }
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
fn active_config() -> Result[TsConfig, String] {
  match config_cell.cfg {
    Some(cfg) => Ok(cfg)
    None => Err("mf_op_init was not called before mf_op_state_apply")
  }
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
pub fn mf_op_abi_version() -> Int32 {
  @sdk.abi_version()
}

///|
pub fn mf_op_alloc_input(len : Int32) -> Bytes {
  @sdk.alloc_input(len)
}

///|
pub fn mf_op_init(config : Bytes) -> Int32 {
  match parse_config(config) {
    Ok(cfg) => {
      config_cell.cfg = Some(cfg)
      0
    }
    Err(_) => -1
  }
}

///|
pub fn mf_op_process(input : Bytes) -> Bytes {
  let refusing = @sdk.GuestOperator::{
    name: "timeseries",
    process: fn(_records) {
      Err(
        "this operator keeps state: it is called through mf_op_state_apply (ABI v3), not mf_op_process",
      )
    },
  }
  let _ = @sdk.run_buffered(refusing, input)
  @sdk.buffered_output()
}

///|
pub fn mf_op_output_len() -> Int32 {
  @sdk.output_len()
}

///|
pub fn mf_op_last_status() -> Int32 {
  @sdk.last_status()
}

///|
pub fn mf_op_last_error() -> Bytes {
  @sdk.last_error_bytes()
}

///|
pub fn mf_op_state_abi_version() -> Int32 {
  @sdk.state_abi_version()
}

///|
pub fn mf_op_state_apply(input : Bytes) -> Bytes {
  let run = @sdk.GuestStatefulOperator::{
    name: "timeseries",
    process: fn(state_in, records) {
      let cfg = match active_config() {
        Ok(cfg) => cfg
        Err(e) => return Err(e)
      }
      if cfg.columns.length() == 0 {
        return Err("timeseries is not configured (columns is required)")
      }
      let states : Map[String, KeyState] = {}
      for entry in state_in {
        let key = match
          (Ok(@utf8.decode(entry.key[0:entry.key.length()])) catch {
            e => Err(e)
          }) {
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
          Ok(ks) => states[key] = ks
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
        let ks = states[key]
        final_updates.push(@operator.StateEntry::{
          key: @utf8.encode(key),
          value: @utf8.encode(state_text(cfg, ks)),
        })
      }
      Ok((final_updates, out))
    },
  }
  let _ = @sdk.run_stateful(run, input)
  @sdk.buffered_output()
}

///|
fn main {
  let _ = mf_op_state_abi_version()
}
