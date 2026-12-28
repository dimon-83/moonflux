// SPDX-License-Identifier: Apache-2.0
// ABI v1 + v3 surface of the tumbling-window aggregate operator.
//
// Config (through mf_op_init; unknown keys are refused):
//   {"time_field":"ts","time_format":"iso8601|epoch_ms","window_ms":5000,
//    "late":"reject",
//    "aggregates":[{"op":"count","as":"count"},
//                  {"op":"avg","field":"temperature","as":"avg_temp"},
//                  {"op":"max","field":"humidity","as":"max_hum"}]}
//
// Groups come from the record key (set it with operator-keyfield first). The
// event time of each row selects a tumbling window [start, start+window_ms).
// A group has one ACTIVE window; a row for a later window closes the active
// one and emits exactly one aggregate record for it. Rows for an older window
// are refused (late:"reject"). The last window closes only when a later row
// arrives: the operator has no clock and no idle timer (same data-driven close
// rule as operator-topwords).
//
// The emitted record's key is `<group>@<window_start>`; its value is
//   {"window_start":W,"window_end":E,"group":"...", "<as>": ...}
// with sum/avg/min/max = null when no numeric value was present.
// Supported aggregates: count, sum, avg, min, max over flat numeric fields
// (missing/null values are ignored; non-numeric non-null values are refused).

///|
priv struct AggSpec {
  op : String
  field : String
  alias : String
  field_idx : Int32
}

///|
priv struct AggConfig {
  mut time_field : String
  mut time_format : String
  mut window_ms : Int64
  mut late : String
  mut aggregates : Array[AggSpec]
  mut fields : Array[String]
}

///|
priv struct ConfigCell {
  mut cfg : AggConfig?
}

///|
let config_cell : ConfigCell = ConfigCell::{ cfg: None, }

///|
fn default_config() -> AggConfig {
  AggConfig::{
    time_field: "",
    time_format: "iso8601",
    window_ms: 0L,
    late: "reject",
    aggregates: [],
    fields: [],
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
fn json_safe(text : String) -> Bool {
  for c in text {
    if c == '"' || c == '\\' || c.to_int() < 0x20 {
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
fn field_index(fields : Array[String], field : String) -> Int32 {
  for i, f in fields {
    if f == field {
      return i
    }
  }
  -1
}

///|
fn parse_aggregates(cfg : AggConfig, value : Json) -> Result[Unit, String] {
  let items = match value {
    Array(items) => items
    _ => return Err("aggregates must be an array")
  }
  if items.length() == 0 {
    return Err("aggregates must not be empty")
  }
  let raw_ops : Array[(String, String, String)] = []
  let fields : Array[String] = []
  for i, item in items {
    let obj = match item {
      Object(obj) => obj
      _ => return Err("aggregates[\{i}] must be an object")
    }
    for key in obj.keys() {
      if key != "op" && key != "field" && key != "as" {
        return Err("aggregates[\{i}]: unknown config key \{key}")
      }
    }
    let op = match obj.get("op") {
      Some(String(text)) => text
      _ => return Err("aggregates[\{i}].op must be a string")
    }
    if op != "count" && op != "sum" && op != "avg" && op != "min" && op != "max" {
      return Err("aggregates[\{i}].op must be count, sum, avg, min or max")
    }
    let alias = match obj.get("as") {
      Some(String(text)) => text
      _ => return Err("aggregates[\{i}].as must be a string")
    }
    if !is_identifier(alias) {
      return Err("aggregates[\{i}].as must be an identifier")
    }
    let field = match obj.get("field") {
      None => ""
      Some(String(text)) => text
      Some(Null) => ""
      _ => return Err("aggregates[\{i}].field must be a string")
    }
    if op != "count" && field.length() == 0 {
      return Err("aggregates[\{i}].field is required for \{op}")
    }
    if field.length() > 0 && !contains_string(fields, field) {
      fields.push(field)
    }
    raw_ops.push((op, field, alias))
  }
  let aliases : Array[String] = []
  for _, tuple in raw_ops {
    let alias = tuple.2
    if contains_string(aliases, alias) {
      return Err("duplicate aggregate alias '\{alias}'")
    }
    aliases.push(alias)
  }
  let aggregates : Array[AggSpec] = []
  for _, tuple in raw_ops {
    let (op, field, alias) = tuple
    let idx = if field.length() == 0 { -1 } else { field_index(fields, field) }
    aggregates.push(AggSpec::{ op, field, alias, field_idx: idx, })
  }
  cfg.aggregates = aggregates
  cfg.fields = fields
  Ok(())
}

///|
fn parse_config(config : Bytes) -> Result[AggConfig, String] {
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
      "window_ms" =>
        match raw.get(key) {
          Some(Number(n, ..)) => {
            let i = n.to_int64()
            if i.to_double() != n {
              return Err("window_ms must be an integer")
            }
            out.window_ms = i
          }
          _ => return Err("window_ms must be a number")
        }
      "late" =>
        match raw.get(key) {
          Some(String(text)) => out.late = text
          _ => return Err("late must be a string")
        }
      "aggregates" =>
        match raw.get(key) {
          Some(value) =>
            match parse_aggregates(out, value) {
              Ok(_) => ()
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
  if out.window_ms <= 0L {
    return Err("window_ms must be > 0")
  }
  if out.late != "reject" {
    return Err("late must be reject (the only supported policy)")
  }
  if out.aggregates.length() == 0 {
    return Err("aggregates is required")
  }
  Ok(out)
}

///|
fn active_config() -> Result[AggConfig, String] {
  match config_cell.cfg {
    Some(cfg) => Ok(cfg)
    None => Err("mf_op_init was not called before mf_op_state_apply")
  }
}

///|
priv struct Row {
  ts_ms : Int64
  obj : Map[String, Json]
}

///|
fn row_of(cfg : AggConfig, obj : Map[String, Json]) -> Result[Row, String] {
  let ts_ms = match obj.get(cfg.time_field) {
    Some(String(text)) if cfg.time_format == "iso8601" =>
      match @sdk.parse_iso8601_ms(text) {
        Ok(ms) => ms
        Err(e) => return Err("row: \{e}")
      }
    Some(Number(n, ..)) if cfg.time_format == "epoch_ms" => n.to_int64()
    _ => return Err("row has no \{cfg.time_field} usable as \{cfg.time_format}")
  }
  if ts_ms < 0L {
    return Err("event time must be non-negative")
  }
  Ok(Row::{ ts_ms, obj, })
}

///|
fn rows_of(cfg : AggConfig, value : Bytes) -> Result[Array[Row], String] {
  let text = @utf8.decode_lossy(value[0:value.length()])
  let parsed = match (Ok(@json.parse(text)) catch { e => Err(e) }) {
    Ok(json) => json
    Err(e) => return Err("record value is not JSON: \{e}")
  }
  let items : Array[Json] = match parsed {
    Array(items) => items
    Object(_) => [parsed]
    _ => return Err("record value must be a JSON object or array of objects")
  }
  let out : Array[Row] = []
  for item in items {
    let obj = match item {
      Object(obj) => obj
      _ => return Err("record value array items must be objects")
    }
    match row_of(cfg, obj) {
      Ok(row) => out.push(row)
      Err(e) => return Err(e)
    }
  }
  Ok(out)
}

///|
priv struct Stats {
  mut nv : Int64
  mut sum : Double
  mut min : Double
  mut max : Double
  mut has : Bool
}

///|
fn new_stats() -> Stats {
  Stats::{ nv: 0L, sum: 0.0, min: 0.0, max: 0.0, has: false, }
}

///|
priv struct AggState {
  mut window_ms : Int64
  mut has_window : Bool
  mut rows : Int64
  mut stats : Array[Stats]
}

///|
fn new_state(nfields : Int32) -> AggState {
  let stats : Array[Stats] = []
  for _ in 0..<nfields {
    stats.push(new_stats())
  }
  AggState::{ window_ms: 0L, has_window: false, rows: 0L, stats, }
}

///|
fn reset_stats(st : AggState) -> Unit {
  let n = st.stats.length()
  st.stats = []
  for _ in 0..<n {
    st.stats.push(new_stats())
  }
}

///|
fn state_text(st : AggState) -> String {
  let sb = StringBuilder::new()
  sb.write_string("v=1;w=\{st.window_ms};n=\{st.rows};nf=\{st.stats.length()}")
  for i, fs in st.stats {
    sb.write_string(
      ";f\{i}=\{fs.nv},\{fs.sum},\{fs.min},\{fs.max},\{if fs.has { 1 } else { 0 }}",
    )
  }
  sb.to_string()
}

///|
fn parse_i64(text : String) -> Result[Int64, String] {
  Ok(@string.parse_int64(text)) catch {
    e => Err("\{e}")
  }
}

///|
fn parse_f64(text : String) -> Result[Double, String] {
  Ok(@string.parse_double(text)) catch {
    e => Err("\{e}")
  }
}

///|
fn parse_state(text : String, nfields : Int32) -> Result[AggState, String] {
  let st = new_state(nfields)
  let mut version = ""
  let mut declared_fields = -1L
  let mut seen_window = false
  for part in text.split(";") {
    let idx = match part.find("=") {
      Some(idx) => idx
      None => return Err("malformed state entry")
    }
    let key = part[0:idx].to_owned()
    let value = part[idx + 1:part.length()].to_owned()
    match key {
      "v" => version = value
      "w" => {
        let n = match parse_i64(value) {
          Ok(n) => n
          Err(e) => return Err(e)
        }
        st.window_ms = n
        st.has_window = true
        seen_window = true
      }
      "n" =>
        match parse_i64(value) {
          Ok(n) => st.rows = n
          Err(e) => return Err(e)
        }
      "nf" =>
        match parse_i64(value) {
          Ok(n) => declared_fields = n
          Err(e) => return Err(e)
        }
      _ =>
        if key.has_prefix("f") {
          let i64 = match parse_i64(key[1:key.length()].to_owned()) {
            Ok(n) => n
            Err(_) => return Err("bad state field key '\{key}'")
          }
          if i64 < 0L || i64 >= nfields.to_int64() {
            return Err("state field index out of range: \{i64}")
          }
          let parts : Array[String] = []
          for piece in value.split(",") {
            parts.push(piece.to_owned())
          }
          if parts.length() != 5 {
            return Err("state field '\{key}' must have 5 components")
          }
          let fs = st.stats[i64.to_int()]
          fs.nv = match parse_i64(parts[0]) {
            Ok(n) => n
            Err(e) => return Err(e)
          }
          fs.sum = match parse_f64(parts[1]) {
            Ok(n) => n
            Err(e) => return Err(e)
          }
          fs.min = match parse_f64(parts[2]) {
            Ok(n) => n
            Err(e) => return Err(e)
          }
          fs.max = match parse_f64(parts[3]) {
            Ok(n) => n
            Err(e) => return Err(e)
          }
          fs.has = parts[4] == "1"
        } else {
          return Err("unknown state field \{key}")
        }
    }
  }
  if version != "1" {
    return Err("unknown aggregate state version '\{version}'")
  }
  if declared_fields != nfields.to_int64() {
    return Err(
      "aggregate state has \{declared_fields} fields, config declares \{nfields}",
    )
  }
  if !seen_window {
    return Err("aggregate state has no window")
  }
  Ok(st)
}

///|
fn is_null_only(v : Json) -> Bool {
  match v {
    Null => true
    _ => false
  }
}

///|
fn add_row(cfg : AggConfig, st : AggState, row : Row) -> Result[Unit, String] {
  for i, field in cfg.fields {
    match row.obj.get(field) {
      None => ()
      Some(v) =>
        if is_null_only(v) {
          ()
        } else {
          match v {
            Number(n, ..) => {
              let fs = st.stats[i]
              fs.nv += 1L
              fs.sum += n
              if !fs.has {
                fs.min = n
                fs.max = n
                fs.has = true
              } else {
                if n < fs.min {
                  fs.min = n
                }
                if n > fs.max {
                  fs.max = n
                }
              }
            }
            _ => return Err("field '\{field}' must be numeric or null")
          }
        }
    }
  }
  st.rows += 1L
  Ok(())
}

///|
fn aggregate_value(cfg : AggConfig, st : AggState, agg : AggSpec) -> String {
  match agg.op {
    "count" =>
      if agg.field_idx < 0 {
        st.rows.to_string()
      } else {
        st.stats[agg.field_idx].nv.to_string()
      }
    "sum" => {
      let fs = st.stats[agg.field_idx]
      if fs.nv == 0L {
        "null"
      } else {
        fs.sum.to_string()
      }
    }
    "avg" => {
      let fs = st.stats[agg.field_idx]
      if fs.nv == 0L {
        "null"
      } else {
        (fs.sum / fs.nv.to_double()).to_string()
      }
    }
    "min" => {
      let fs = st.stats[agg.field_idx]
      if fs.nv == 0L {
        "null"
      } else {
        fs.min.to_string()
      }
    }
    _ => {
      let fs = st.stats[agg.field_idx]
      if fs.nv == 0L {
        "null"
      } else {
        fs.max.to_string()
      }
    }
  }
}

///|
fn emit_window(
  cfg : AggConfig,
  group : String,
  st : AggState,
  out : Array[@protocol.Record],
  r : @protocol.Record,
) -> Unit {
  let sb = StringBuilder::new()
  sb.write_string(
    "{\"window_start\":\{st.window_ms},\"window_end\":\{st.window_ms + cfg.window_ms},\"group\":\"\{group}\"",
  )
  for agg in cfg.aggregates {
    sb.write_string(",\"\{agg.alias}\":\{aggregate_value(cfg, st, agg)}")
  }
  sb.write_string("}")
  let key = "\{group}@\{st.window_ms}"
  out.push(@protocol.Record::{
    timestamp: r.timestamp,
    key: @utf8.encode(key),
    value: @utf8.encode(sb.to_string()),
    headers: r.headers,
  })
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
  let raw = match @sdk.parse_config(config) {
    Ok(raw) => raw
    Err(_) => return -1
  }
  if raw.length() == 0 {
    config_cell.cfg = Some(default_config())
    return 0
  }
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
    name: "aggregate",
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
    name: "aggregate",
    process: fn(state_in, records) {
      let cfg = match active_config() {
        Ok(cfg) => cfg
        Err(e) => return Err(e)
      }
      if cfg.time_field.length() == 0 ||
        cfg.window_ms <= 0L ||
        cfg.aggregates.length() == 0 {
        return Err(
          "aggregate is not configured (time_field, window_ms and aggregates are required)",
        )
      }
      let states : Map[String, AggState] = {}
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
        match parse_state(value, cfg.fields.length()) {
          Ok(st) => states[key] = st
          Err(e) => return Err("state for \{key}: \{e}")
        }
      }
      let out : Array[@protocol.Record] = []
      let touched : Array[String] = []
      let touched_set : Map[String, Bool] = {}
      for r in records {
        if r.key.length() == 0 {
          return Err(
            "aggregate needs a key on every record (set it with operator-keyfield)",
          )
        }
        let group = match
          (Ok(@utf8.decode(r.key[0:r.key.length()])) catch { e => Err(e) }) {
          Ok(text) => text
          Err(_) => return Err("record key is not UTF-8 text")
        }
        if !json_safe(group) {
          return Err("record key is not JSON-safe text")
        }
        let rows = match rows_of(cfg, r.value) {
          Ok(rows) => rows
          Err(e) => return Err(e)
        }
        for row in rows {
          let st = match states.get(group) {
            Some(st) => st
            None => {
              let fresh = new_state(cfg.fields.length())
              states[group] = fresh
              fresh
            }
          }
          match touched_set.get(group) {
            Some(_) => ()
            None => {
              touched_set[group] = true
              touched.push(group)
            }
          }
          let window = row.ts_ms / cfg.window_ms * cfg.window_ms
          if st.has_window {
            if window < st.window_ms {
              return Err(
                "late record for \{group}: window \{window} is older than active window \{st.window_ms} (late=reject)",
              )
            }
            if window > st.window_ms {
              emit_window(cfg, group, st, out, r)
              reset_stats(st)
              st.window_ms = window
              st.rows = 0L
            }
          } else {
            st.has_window = true
            st.window_ms = window
            st.rows = 0L
          }
          match add_row(cfg, st, row) {
            Ok(_) => ()
            Err(e) => return Err(e)
          }
          states[group] = st
        }
      }
      let final_updates : Array[@operator.StateEntry] = []
      for key in touched {
        let st = states[key]
        final_updates.push(@operator.StateEntry::{
          key: @utf8.encode(key),
          value: @utf8.encode(state_text(st)),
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
