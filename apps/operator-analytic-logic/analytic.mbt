// SPDX-License-Identifier: Apache-2.0
// apps/operator-analytic-logic/analytic.mbt: the pure logic of
// std.analytic (lag/latest/changed_col/had_changed/acc_*), shared by
// the wasm ABI wrapper and the compiled-in native wrapper. Config
// parsing, state JSON and per-batch computation live here; no ABI,
// no globals, no IO.
//

///|
pub struct ColumnSpec {
  op : String
  fields : Array[String]
  alias : String
  offset : Int32
  ignore_null : Bool
  default_value : Json
  has_default : Bool
}

///|
pub struct AnalyticConfig {
  mut columns : Array[ColumnSpec]
  /// Optional event-time key TTL (0 disabled). time_field/time_format are
  /// required only when the TTL is enabled; legacy config handles none of
  /// these keys and keeps its old signature/state.
  mut key_ttl_ms : Int64
  mut time_field : String
  mut time_format : String
}

///|

///|
fn default_config() -> AnalyticConfig {
  AnalyticConfig::{
    columns: [],
    key_ttl_ms: 0L,
    time_field: "",
    time_format: "epoch_ms",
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
fn is_known_op(op : String) -> Bool {
  op == "lag" ||
  op == "latest" ||
  op == "changed_col" ||
  op == "had_changed" ||
  op == "acc_sum" ||
  op == "acc_max" ||
  op == "acc_min" ||
  op == "acc_count" ||
  op == "acc_avg"
}

///|
fn allowed_key(op : String, key : String) -> Bool {
  if key == "op" || key == "as" {
    return true
  }
  match op {
    "lag" =>
      key == "field" ||
      key == "offset" ||
      key == "default" ||
      key == "ignore_null"
    "latest" => key == "field" || key == "default"
    "changed_col" => key == "field" || key == "ignore_null"
    "had_changed" => key == "fields" || key == "ignore_null"
    "acc_sum" | "acc_max" | "acc_min" | "acc_count" | "acc_avg" =>
      key == "field"
    _ => false
  }
}

///|
fn parse_columns(value : Json) -> Result[Array[ColumnSpec], String] {
  let items = match value {
    Array(items) => items
    _ => return Err("columns must be an array")
  }
  if items.length() == 0 {
    return Err("columns must not be empty")
  }
  let out : Array[ColumnSpec] = []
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
    if !is_known_op(op) {
      return Err(
        "columns[\{i}].op must be lag, latest, changed_col, had_changed, acc_sum, acc_max, acc_min, acc_count or acc_avg",
      )
    }
    for key in obj.keys() {
      if !allowed_key(op, key) {
        return Err("columns[\{i}]: unknown config key \{key} for \{op}")
      }
    }
    let alias = match obj.get("as") {
      Some(String(text)) => text
      _ => return Err("columns[\{i}].as must be a string")
    }
    if !is_identifier(alias) {
      return Err("columns[\{i}].as must be an identifier")
    }
    if contains_string(aliases, alias) {
      return Err("duplicate analytic alias '\{alias}'")
    }
    aliases.push(alias)
    let fields : Array[String] = []
    if op == "had_changed" {
      let raws = match obj.get("fields") {
        Some(Array(raws)) => raws
        _ => return Err("columns[\{i}].fields must be an array of strings")
      }
      if raws.length() == 0 {
        return Err("columns[\{i}].fields must not be empty")
      }
      for raw in raws {
        match raw {
          String(field) =>
            if field.length() == 0 {
              return Err("columns[\{i}].fields must not contain an empty name")
            } else {
              fields.push(field)
            }
          _ => return Err("columns[\{i}].fields must contain strings")
        }
      }
    } else {
      let field = match obj.get("field") {
        Some(String(text)) => text
        _ => return Err("columns[\{i}].field must be a string")
      }
      if field.length() == 0 {
        return Err("columns[\{i}].field must not be empty")
      }
      fields.push(field)
    }
    let offset = if op == "lag" {
      match obj.get("offset") {
        None => 1
        Some(Number(n, ..)) => {
          let i = n.to_int64()
          if i.to_double() != n {
            return Err("columns[\{i}].offset must be an integer")
          }
          if i < 1L || i > 1024L {
            return Err("columns[\{i}].offset must be between 1 and 1024")
          }
          i.to_int()
        }
        _ => return Err("columns[\{i}].offset must be a number")
      }
    } else {
      0
    }
    let ignore_null = if op == "lag" ||
      op == "changed_col" ||
      op == "had_changed" {
      match obj.get("ignore_null") {
        None => false
        Some(True) => true
        Some(False) => false
        _ => return Err("columns[\{i}].ignore_null must be a boolean")
      }
    } else {
      false
    }
    let default_value = match obj.get("default") {
      Some(value) => value
      None => Json::null()
    }
    let has_default = match obj.get("default") {
      Some(_) => true
      None => false
    }
    out.push(ColumnSpec::{
      op,
      fields,
      alias,
      offset,
      ignore_null,
      default_value,
      has_default,
    })
  }
  Ok(out)
}

///|
fn parse_config(config : Bytes) -> Result[AnalyticConfig, String] {
  let raw = match @sdk.parse_config(config) {
    Ok(raw) => raw
    Err(e) => return Err(e)
  }
  let out = default_config()
  for key in raw.keys() {
    match key {
      "columns" =>
        match raw.get(key) {
          Some(value) =>
            match parse_columns(value) {
              Ok(columns) => out.columns = columns
              Err(e) => return Err(e)
            }
          None => ()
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
      "time_field" =>
        match raw.get(key) {
          Some(String(t)) => out.time_field = t
          _ => return Err("time_field must be a string")
        }
      "time_format" =>
        match raw.get(key) {
          Some(String(t)) =>
            if t == "epoch_ms" || t == "iso8601" {
              out.time_format = t
            } else {
              return Err("time_format must be epoch_ms or iso8601")
            }
          _ => return Err("time_format must be a string")
        }
      _ => return Err("unknown config key \{key}")
    }
  }
  if out.columns.length() == 0 {
    return Err("columns is required")
  }
  if out.key_ttl_ms > 0L && out.time_field.length() == 0 {
    return Err("time_field is required when key_ttl_ms is configured")
  }
  Ok(out)
}

///|
fn signature_of(cfg : AnalyticConfig) -> Json {
  let rows : Array[Json] = []
  for spec in cfg.columns {
    let fields : Array[Json] = []
    for field in spec.fields {
      fields.push(Json::string(field))
    }
    let row : Array[Json] = [
      Json::string(spec.op),
      Json::array(fields),
      Json::number(spec.offset.to_double()),
      Json::boolean(spec.ignore_null),
    ]
    rows.push(Json::array(row))
  }
  if cfg.key_ttl_ms > 0L {
    rows.push(
      Json::array([
        Json::string("__ttl__"),
        Json::string(cfg.time_field),
        Json::string(cfg.time_format),
        Json::number(cfg.key_ttl_ms.to_double()),
      ]),
    )
  }
  Json::array(rows)
}

///|
priv struct SlotState {
  lag_hist : Array[Json]
  mut has : Bool
  mut last : Json
  mut had_last : Array[Json]
  mut had_has : Array[Bool]
  mut acc_n : Int64
  mut acc_sum : Double
  mut acc_min : Double
  mut acc_max : Double
}

///|
fn new_slot(spec : ColumnSpec) -> SlotState {
  let had_last : Array[Json] = []
  let had_has : Array[Bool] = []
  if spec.op == "had_changed" {
    for _ in 0..<spec.fields.length() {
      had_last.push(Json::null())
      had_has.push(false)
    }
  }
  SlotState::{
    lag_hist: [],
    has: false,
    last: Json::null(),
    had_last,
    had_has,
    acc_n: 0L,
    acc_sum: 0.0,
    acc_min: 0.0,
    acc_max: 0.0,
  }
}

///|
fn slot_to_json(spec : ColumnSpec, st : SlotState) -> Json {
  let m : Map[String, Json] = {}
  match spec.op {
    "lag" => {
      let hist : Array[Json] = []
      for v in st.lag_hist {
        hist.push(v)
      }
      m["h"] = Json::array(hist)
    }
    "latest" | "changed_col" => {
      m["has"] = Json::boolean(st.has)
      m["last"] = st.last
    }
    "had_changed" => {
      let entries : Array[Json] = []
      for i, last in st.had_last {
        let e : Map[String, Json] = {}
        e["has"] = Json::boolean(st.had_has[i])
        e["last"] = last
        entries.push(Json::object(e))
      }
      m["h"] = Json::array(entries)
    }
    _ => {
      m["n"] = Json::number(st.acc_n.to_double())
      m["sum"] = Json::number(st.acc_sum)
      m["min"] = Json::number(st.acc_min)
      m["max"] = Json::number(st.acc_max)
    }
  }
  Json::object(m)
}

///|
fn read_bool(obj : Map[String, Json], key : String) -> Result[Bool, String] {
  match obj.get(key) {
    Some(True) => Ok(true)
    Some(False) => Ok(false)
    Some(_) => Err("state member \{key} must be a boolean")
    None => Err("state is missing \{key}")
  }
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
fn parse_state_slot(
  spec : ColumnSpec,
  json : Json,
) -> Result[SlotState, String] {
  let st = new_slot(spec)
  let obj = match json {
    Object(obj) => obj
    _ => return Err("state slot must be an object")
  }
  match spec.op {
    "lag" => {
      match check_state_keys(obj, ["h"]) {
        Ok(_) => ()
        Err(e) => return Err(e)
      }
      let hist = match obj.get("h") {
        Some(Array(hist)) => hist
        _ => return Err("lag state is missing its history array")
      }
      if hist.length() > spec.offset {
        return Err("lag state history is longer than its offset")
      }
      for v in hist {
        st.lag_hist.push(v)
      }
    }
    "latest" | "changed_col" => {
      match check_state_keys(obj, ["has", "last"]) {
        Ok(_) => ()
        Err(e) => return Err(e)
      }
      st.has = match read_bool(obj, "has") {
        Ok(has) => has
        Err(e) => return Err(e)
      }
      st.last = match obj.get("last") {
        Some(v) => v
        None => return Err("state is missing last")
      }
    }
    "had_changed" => {
      match check_state_keys(obj, ["h"]) {
        Ok(_) => ()
        Err(e) => return Err(e)
      }
      let entries = match obj.get("h") {
        Some(Array(entries)) => entries
        _ => return Err("had_changed state is missing its history array")
      }
      if entries.length() != spec.fields.length() {
        return Err(
          "had_changed state has \{entries.length()} fields, config declares \{spec.fields.length()}",
        )
      }
      let lasts : Array[Json] = []
      let hases : Array[Bool] = []
      for entry in entries {
        let e = match entry {
          Object(e) => e
          _ => return Err("had_changed state entry must be an object")
        }
        match check_state_keys(e, ["has", "last"]) {
          Ok(_) => ()
          Err(err) => return Err(err)
        }
        let has = match read_bool(e, "has") {
          Ok(has) => has
          Err(err) => return Err(err)
        }
        let last = match e.get("last") {
          Some(v) => v
          None => return Err("had_changed state entry is missing last")
        }
        hases.push(has)
        lasts.push(last)
      }
      st.had_last = lasts
      st.had_has = hases
    }
    _ => {
      match check_state_keys(obj, ["n", "sum", "min", "max"]) {
        Ok(_) => ()
        Err(e) => return Err(e)
      }
      let n = match obj.get("n") {
        Some(Number(n, ..)) => {
          let i = n.to_int64()
          if i.to_double() != n || i < 0L {
            return Err("accumulator count must be a non-negative integer")
          }
          i
        }
        _ => return Err("accumulator state is missing its count")
      }
      let sum = match obj.get("sum") {
        Some(Number(n, ..)) => n
        _ => return Err("accumulator state is missing its sum")
      }
      let min = match obj.get("min") {
        Some(Number(n, ..)) => n
        _ => return Err("accumulator state is missing its min")
      }
      let max = match obj.get("max") {
        Some(Number(n, ..)) => n
        _ => return Err("accumulator state is missing its max")
      }
      st.acc_n = n
      st.acc_sum = sum
      st.acc_min = min
      st.acc_max = max
    }
  }
  Ok(st)
}

///|
fn parse_state_full(
  cfg : AnalyticConfig,
  text : String,
) -> Result[(Array[SlotState], Int64), String] {
  let parsed = match (Ok(@json.parse(text)) catch { e => Err(e) }) {
    Ok(json) => json
    Err(e) => return Err("state is not JSON: \{e}")
  }
  let obj = match parsed {
    Object(obj) => obj
    _ => return Err("state envelope must be a JSON object")
  }
  let version = match obj.get("v") {
    Some(Number(n, ..)) => n
    _ => return Err("state envelope has no version")
  }
  if version != 1.0 && version != 2.0 {
    return Err("unknown analytic state version")
  }
  let allowed = if version == 2.0 {
    ["v", "sig", "slots", "last_ts"]
  } else {
    ["v", "sig", "slots"]
  }
  match check_state_keys(obj, allowed) {
    Ok(_) => ()
    Err(e) => return Err(e)
  }
  let sig = match obj.get("sig") {
    Some(sig) => sig
    None => return Err("state envelope has no configuration signature")
  }
  if sig != signature_of(cfg) {
    return Err(
      "analytic state was written for a different configuration; use a new state topic or clear the old state",
    )
  }
  let slots_json = match obj.get("slots") {
    Some(Array(slots)) => slots
    _ => return Err("state envelope has no slots array")
  }
  if slots_json.length() != cfg.columns.length() {
    return Err(
      "analytic state has \{slots_json.length()} slots, config declares \{cfg.columns.length()}",
    )
  }
  let out : Array[SlotState] = []
  for i, spec in cfg.columns {
    match parse_state_slot(spec, slots_json[i]) {
      Ok(st) => out.push(st)
      Err(e) => return Err("slot \{i}: \{e}")
    }
  }
  let last_ts = if version == 2.0 {
    match obj.get("last_ts") {
      Some(Number(n, ..)) => {
        let i = n.to_int64()
        if !n.is_finite() || i.to_double() != n || i < 0L {
          return Err("analytic state last_ts must be a non-negative integer")
        }
        i
      }
      _ => return Err("analytic state v2 has no last_ts")
    }
  } else {
    if cfg.key_ttl_ms > 0L {
      return Err(
        "analytic state has no last_ts while key_ttl_ms is enabled; use a new state topic",
      )
    }
    0L
  }
  Ok((out, last_ts))
}

///|
fn parse_state(
  cfg : AnalyticConfig,
  text : String,
) -> Result[Array[SlotState], String] {
  match parse_state_full(cfg, text) {
    Ok((slots, _)) => Ok(slots)
    Err(e) => Err(e)
  }
}

///|
fn state_text(cfg : AnalyticConfig, slots : Array[SlotState]) -> String {
  let slot_json : Array[Json] = []
  for i, spec in cfg.columns {
    slot_json.push(slot_to_json(spec, slots[i]))
  }
  let obj : Map[String, Json] = {}
  obj["v"] = Json::number(1.0)
  obj["sig"] = signature_of(cfg)
  obj["slots"] = Json::array(slot_json)
  Json::object(obj).stringify()
}

///|
fn state_text_with_ttl(
  cfg : AnalyticConfig,
  slots : Array[SlotState],
  last_ts : Int64,
) -> String {
  let slot_json : Array[Json] = []
  for i, spec in cfg.columns {
    slot_json.push(slot_to_json(spec, slots[i]))
  }
  let obj : Map[String, Json] = {}
  obj["v"] = Json::number(2.0)
  obj["sig"] = signature_of(cfg)
  obj["slots"] = Json::array(slot_json)
  obj["last_ts"] = Json::number(last_ts.to_double())
  Json::object(obj).stringify()
}

///|
fn field_value(obj : Map[String, Json], field : String) -> Json {
  match obj.get(field) {
    Some(v) => v
    None => Json::null()
  }
}

///|
fn is_null(v : Json) -> Bool {
  match v {
    Null => true
    _ => false
  }
}

///|
fn compute_column(
  spec : ColumnSpec,
  st : SlotState,
  obj : Map[String, Json],
) -> Result[Json, String] {
  match spec.op {
    "lag" => {
      let current = field_value(obj, spec.fields[0])
      let current_null = is_null(current)
      let n = st.lag_hist.length()
      let at = n - spec.offset
      let result = if at >= 0 {
        st.lag_hist[at]
      } else if spec.has_default {
        spec.default_value
      } else {
        Json::null()
      }
      if !(spec.ignore_null && current_null) {
        st.lag_hist.push(current)
        while st.lag_hist.length() > spec.offset {
          let _ = st.lag_hist.remove(0)
        }
      }
      Ok(result)
    }
    "latest" => {
      let current = field_value(obj, spec.fields[0])
      if !is_null(current) {
        st.last = current
        st.has = true
      }
      Ok(
        if st.has {
          st.last
        } else if spec.has_default {
          spec.default_value
        } else {
          Json::null()
        },
      )
    }
    "changed_col" => {
      let current = field_value(obj, spec.fields[0])
      if spec.ignore_null && is_null(current) {
        return Ok(Json::null())
      }
      let changed = if st.has { st.last != current } else { true }
      if changed {
        st.last = current
        st.has = true
        Ok(current)
      } else {
        Ok(Json::null())
      }
    }
    "had_changed" => {
      let mut any = false
      for i, field in spec.fields {
        let current = field_value(obj, field)
        if spec.ignore_null && is_null(current) {
          continue
        }
        let changed = if st.had_has[i] {
          st.had_last[i] != current
        } else {
          true
        }
        if changed {
          any = true
          st.had_last[i] = current
          st.had_has[i] = true
        }
      }
      Ok(Json::boolean(any))
    }
    "acc_sum" | "acc_max" | "acc_min" | "acc_count" | "acc_avg" => {
      let field = spec.fields[0]
      let current = field_value(obj, field)
      match current {
        Null => ()
        Number(n, ..) => {
          st.acc_n += 1L
          st.acc_sum += n
          if st.acc_n == 1L {
            st.acc_min = n
            st.acc_max = n
          } else {
            if n < st.acc_min {
              st.acc_min = n
            }
            if n > st.acc_max {
              st.acc_max = n
            }
          }
        }
        _ => return Err("field '\{field}' must be numeric or null")
      }
      Ok(
        match spec.op {
          "acc_sum" =>
            if st.acc_n == 0L {
              Json::null()
            } else {
              Json::number(st.acc_sum)
            }
          "acc_max" =>
            if st.acc_n == 0L {
              Json::null()
            } else {
              Json::number(st.acc_max)
            }
          "acc_min" =>
            if st.acc_n == 0L {
              Json::null()
            } else {
              Json::number(st.acc_min)
            }
          "acc_count" => Json::number(st.acc_n.to_double())
          _ =>
            if st.acc_n == 0L {
              Json::null()
            } else {
              Json::number(st.acc_sum / st.acc_n.to_double())
            }
        },
      )
    }
    _ => Err("unsupported analytic op '\{spec.op}'")
  }
}

///|
pub fn analytic_default_config() -> AnalyticConfig {
  default_config()
}

///|
pub fn analytic_parse_config(config : Bytes) -> Result[AnalyticConfig, String] {
  parse_config(config)
}

///|
fn analytic_parse_control(value : Bytes) -> Result[(Bool, Int64), String] {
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
fn analytic_ts(
  cfg : AnalyticConfig,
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
/// One stateful batch for std.analytic. `cfg` was parsed/validated once
/// at construction; the body is the same code the wasm guest runs.
pub fn analytic_process(
  cfg : AnalyticConfig,
  state_in : Array[@operator.StateEntry],
  records : Array[@protocol.Record],
) -> Result[(Array[@operator.StateEntry], Array[@protocol.Record]), String] {
  if cfg.columns.length() == 0 {
    return Err("analytic is not configured (columns is required)")
  }
  let states : Map[String, Array[SlotState]] = {}
  let last_times : Map[String, Int64] = Map([])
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
    match parse_state_full(cfg, value) {
      Ok((slots, last_ts)) => {
        states[key] = slots
        last_times[key] = last_ts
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
        "analytic needs a key on every record (set it with operator-keyfield)",
      )
    }
    let key = match
      (Ok(@utf8.decode(r.key[0:r.key.length()])) catch { e => Err(e) }) {
      Ok(text) => text
      Err(_) => return Err("record key is not UTF-8 text")
    }
    if key == @operator.WATERMARK_KEY {
      let (finish, wm) = match analytic_parse_control(r.value) {
        Ok(pair) => pair
        Err(e) => return Err(e)
      }
      if !finish && cfg.key_ttl_ms > 0L {
        for k in all_keys {
          let last = match last_times.get(k) {
            Some(t) => t
            None => 0L
          }
          if last + cfg.key_ttl_ms <= wm {
            let _ = states.remove(k)
            let _ = last_times.remove(k)
          }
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
    let ts = if cfg.key_ttl_ms > 0L {
      match analytic_ts(cfg, obj) {
        Ok(ts) => ts
        Err(e) => return Err(e)
      }
    } else {
      0L
    }
    let slots = match states.get(key) {
      Some(slots) => slots
      None => {
        let fresh : Array[SlotState] = []
        for spec in cfg.columns {
          fresh.push(new_slot(spec))
        }
        states[key] = fresh
        last_times[key] = 0L
        all_keys.push(key)
        fresh
      }
    }
    if cfg.key_ttl_ms > 0L {
      let previous = match last_times.get(key) {
        Some(t) => t
        None => 0L
      }
      if ts > previous {
        last_times[key] = ts
      }
    }
    for spec in cfg.columns {
      match obj.get(spec.alias) {
        Some(_) =>
          return Err(
            "analytic alias '\{spec.alias}' collides with an existing field",
          )
        None => ()
      }
    }
    for i, spec in cfg.columns {
      let value = match compute_column(spec, slots[i], obj) {
        Ok(value) => value
        Err(e) => return Err("column '\{spec.alias}': \{e}")
      }
      obj[spec.alias] = value
    }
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
      Some(slots) => {
        let value = if cfg.key_ttl_ms > 0L {
          let last = match last_times.get(key) {
            Some(t) => t
            None => 0L
          }
          state_text_with_ttl(cfg, slots, last)
        } else {
          state_text(cfg, slots)
        }
        final_updates.push(@operator.StateEntry::{
          key: @utf8.encode(key),
          value: @utf8.encode(value),
        })
      }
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
/// Columnar snapshot of the per-key analytic state. The row engine's
/// `state_text`/`parse_state` remain the only encoder/decoder of the state
/// format; the columnar streaming engine exchanges this typed snapshot so the
/// two runtimes cannot drift on JSON shape or configuration signatures.
pub(all) struct AnalyticSlotSnapshot {
  op : String
  history : Array[Json]
  n : Int64
  sum : Double
  min : Double
  max : Double
}

///|
pub(all) struct AnalyticStateSnapshot {
  slots : Array[AnalyticSlotSnapshot]
}

///|
/// Encodes a typed snapshot through the row engine's `state_text`.
pub fn analytic_snapshot_text(
  cfg : AnalyticConfig,
  snap : AnalyticStateSnapshot,
) -> Result[String, String] {
  if snap.slots.length() != cfg.columns.length() {
    return Err(
      "analytic snapshot has \{snap.slots.length()} slots, config declares \{cfg.columns.length()}",
    )
  }
  let slots : Array[SlotState] = []
  for i, spec in cfg.columns {
    let s = snap.slots[i]
    match spec.op {
      "lag" => {
        if s.op != "lag" {
          return Err("analytic snapshot slot \{i} is not a lag state")
        }
        let st = new_slot(spec)
        for v in s.history {
          st.lag_hist.push(v)
        }
        if st.lag_hist.length() > spec.offset {
          return Err(
            "analytic lag snapshot has \{st.lag_hist.length()} history values, offset is \{spec.offset}",
          )
        }
        slots.push(st)
      }
      "acc_sum" => {
        if s.op != "acc_sum" {
          return Err("analytic snapshot slot \{i} is not an acc_sum state")
        }
        let st = new_slot(spec)
        st.acc_n = s.n
        st.acc_sum = s.sum
        st.acc_min = s.min
        st.acc_max = s.max
        slots.push(st)
      }
      op =>
        return Err(
          "analytic state op '\{op}' is not supported by the columnar snapshot API",
        )
    }
  }
  Ok(state_text(cfg, slots))
}

///|
/// Decodes row-engine state text into typed snapshots after validating it with
/// the row engine's own `parse_state`.
pub fn analytic_snapshot_load(
  cfg : AnalyticConfig,
  text : String,
) -> Result[AnalyticStateSnapshot, String] {
  let slots = match parse_state(cfg, text) {
    Ok(s) => s
    Err(e) => return Err(e)
  }
  let out : Array[AnalyticSlotSnapshot] = []
  for i, spec in cfg.columns {
    let st = slots[i]
    match spec.op {
      "lag" =>
        out.push(AnalyticSlotSnapshot::{
          op: "lag",
          history: st.lag_hist.copy(),
          n: 0L,
          sum: 0.0,
          min: 0.0,
          max: 0.0,
        })
      "acc_sum" =>
        out.push(AnalyticSlotSnapshot::{
          op: "acc_sum",
          history: [],
          n: st.acc_n,
          sum: st.acc_sum,
          min: st.acc_min,
          max: st.acc_max,
        })
      op =>
        return Err(
          "analytic state op '\{op}' is not supported by the columnar snapshot API",
        )
    }
  }
  Ok(AnalyticStateSnapshot::{ slots: out, })
}
