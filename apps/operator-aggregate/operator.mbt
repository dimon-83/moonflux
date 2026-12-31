// SPDX-License-Identifier: Apache-2.0
// ABI v1 + v3 surface of the windowed aggregate operator.
//
// Config (through mf_op_init; unknown keys are refused):
//   {"window":"tumbling","time_field":"ts","time_format":"iso8601|epoch_ms",
//    "window_ms":5000,"late":"reject|drop",
//    "aggregates":[{"op":"count","as":"count"},
//                  {"op":"avg","field":"temperature","as":"avg_temp"},
//                  {"op":"max","field":"humidity","as":"max_hum"},
//                  {"op":"percentile","field":"temperature","p":95,"as":"p95"}]}
//
//   {"window":"hopping","window_ms":5000,"hop_ms":2500, ...}
//   {"window":"session","gap_ms":2000,"max_ms":6000, ...}
//   {"window":"count","count_size":5,"count_interval":1, ...}
//   {"window":"sliding","window_ms":5000,"late":"reject", ...}
//
// Groups come from the record key (set it with operator-keyfield first). Event
// time windows are selected by time_field in milliseconds (epoch_ms number or
// iso8601 text). A window closes when a record with a later event time arrives:
// there is no clock and no idle timer (the same data-driven close rule as
// operator-topwords). Rows that would belong to an already-closed window are
// refused by name (late:"reject", the default) or skipped and counted
// (late:"drop"; emitted windows carry "late_dropped": N, and the per-key
// counter is part of the persisted state).
//
// Window shapes:
//   tumbling  fixed [S, S+window_ms), S = floor(ts/window_ms)*window_ms;
//             one active window per group.
//   hopping   fixed [S, S+window_ms), S = k*hop_ms; overlapping when
//             hop_ms < window_ms; each row enters every open window that
//             contains it. A window closes when the watermark (max event time
//             seen for the group) reaches its end.
//   session   consecutive rows with gap <= gap_ms belong to one session;
//             a gap > gap_ms closes it at last_ts+gap_ms, and a session that
//             reaches max_ms closes at start+max_ms. The closing row starts the
//             next session and is not part of the closed one.
//   sliding   event-triggered: every row emits one result over the retained
//             rows in [ts-window_ms, ts] (inclusive; start floors at 0);
//             rows older than the last seen event time are rejected.
//   count     no time field; count_size rows form a window and a window is
//             emitted every count_interval rows once count_size rows have been
//             seen (count_interval == count_size is the tumbling count window,
//             count_interval == 1 triggers on every row). Window start/end are
//             row sequence numbers [start, end).
//
// The emitted record's key is `<group>@<window_start>`; its value is
//   {"window_start":W,"window_end":E,"group":"...", "<as>": ...}
// with sum/avg/min/max/var/stddev/stddevs/percentile/last_value = null when
// no usable numeric value was present.
// Supported aggregates over flat numeric fields (missing/null values are
// ignored; non-numeric non-null values are refused): count, sum, avg, min,
// max, collect (array of values in arrival order), stddev (population standard
// deviation, eKuiper stddev), var (population variance), stddevs (sample
// standard deviation, null for n < 2), percentile (nearest-rank; requires an
// integer p in 0..100; p=0 is the minimum and p=100 the maximum), and
// last_value (last non-null numeric value in arrival order).
//
// State is keyed by the record key. It is JSON text carrying a version, the
// window mode and a configuration signature; state written for a different
// configuration is refused by name instead of being reinterpreted. The v1
// text encoding of the previous tumbling-only implementation and the v2..v5
// JSON encodings are still parsed. Percentile and last_value state lives in
// the existing per-field stats (collected vals and the last numeric value).

///|
priv struct AggSpec {
  op : String
  field : String
  alias : String
  field_idx : Int32
  p : Int64
}

///|
priv struct AggConfig {
  mut window : String
  mut time_field : String
  mut time_format : String
  mut window_ms : Int64
  mut hop_ms : Int64
  mut gap_ms : Int64
  mut max_ms : Int64
  mut count_size : Int64
  mut count_interval : Int64
  mut late : String
  mut aggregates : Array[AggSpec]
  mut fields : Array[String]
  mut collect_mask : Array[Bool]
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
    window: "tumbling",
    time_field: "",
    time_format: "iso8601",
    window_ms: 0L,
    hop_ms: 0L,
    gap_ms: 0L,
    max_ms: 0L,
    count_size: 0L,
    count_interval: 0L,
    late: "reject",
    aggregates: [],
    fields: [],
    collect_mask: [],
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
  let raw_ops : Array[(String, String, String, Int64)] = []
  let fields : Array[String] = []
  for i, item in items {
    let obj = match item {
      Object(obj) => obj
      _ => return Err("aggregates[\{i}] must be an object")
    }
    for key in obj.keys() {
      if key != "op" && key != "field" && key != "as" && key != "p" {
        return Err("aggregates[\{i}]: unknown config key \{key}")
      }
    }
    let op = match obj.get("op") {
      Some(String(text)) => text
      _ => return Err("aggregates[\{i}].op must be a string")
    }
    if op != "count" &&
      op != "sum" &&
      op != "avg" &&
      op != "min" &&
      op != "max" &&
      op != "collect" &&
      op != "stddev" &&
      op != "var" &&
      op != "stddevs" &&
      op != "percentile" &&
      op != "last_value" {
      return Err(
        "aggregates[\{i}].op must be count, sum, avg, min, max, collect, stddev, var, stddevs, percentile or last_value",
      )
    }
    let mut p = 0L
    if op == "percentile" {
      p = match obj.get("p") {
        Some(Number(n, ..)) => {
          let pi = n.to_int64()
          if pi.to_double() != n || pi < 0L || pi > 100L {
            return Err(
              "aggregates[\{i}].p must be an integer between 0 and 100",
            )
          }
          pi
        }
        Some(_) =>
          return Err("aggregates[\{i}].p must be an integer between 0 and 100")
        None => return Err("aggregates[\{i}].p is required for percentile")
      }
    } else {
      match obj.get("p") {
        Some(_) =>
          return Err("aggregates[\{i}].p is only allowed for percentile")
        None => ()
      }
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
    raw_ops.push((op, field, alias, p))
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
    let (op, field, alias, p) = tuple
    let idx = if field.length() == 0 { -1 } else { field_index(fields, field) }
    aggregates.push(AggSpec::{ op, field, alias, field_idx: idx, p, })
  }
  let collect_mask : Array[Bool] = []
  for _ in fields {
    collect_mask.push(false)
  }
  for agg in aggregates {
    if (agg.op == "collect" || agg.op == "percentile") && agg.field_idx >= 0 {
      collect_mask[agg.field_idx.to_int()] = true
    }
  }
  cfg.aggregates = aggregates
  cfg.fields = fields
  cfg.collect_mask = collect_mask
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
      "window" =>
        match raw.get(key) {
          Some(String(text)) => out.window = text
          _ => return Err("window must be a string")
        }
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
      "hop_ms" =>
        match raw.get(key) {
          Some(Number(n, ..)) => {
            let i = n.to_int64()
            if i.to_double() != n {
              return Err("hop_ms must be an integer")
            }
            out.hop_ms = i
          }
          _ => return Err("hop_ms must be a number")
        }
      "gap_ms" =>
        match raw.get(key) {
          Some(Number(n, ..)) => {
            let i = n.to_int64()
            if i.to_double() != n {
              return Err("gap_ms must be an integer")
            }
            out.gap_ms = i
          }
          _ => return Err("gap_ms must be a number")
        }
      "max_ms" =>
        match raw.get(key) {
          Some(Number(n, ..)) => {
            let i = n.to_int64()
            if i.to_double() != n {
              return Err("max_ms must be an integer")
            }
            out.max_ms = i
          }
          _ => return Err("max_ms must be a number")
        }
      "count_size" =>
        match raw.get(key) {
          Some(Number(n, ..)) => {
            let i = n.to_int64()
            if i.to_double() != n {
              return Err("count_size must be an integer")
            }
            out.count_size = i
          }
          _ => return Err("count_size must be a number")
        }
      "count_interval" =>
        match raw.get(key) {
          Some(Number(n, ..)) => {
            let i = n.to_int64()
            if i.to_double() != n {
              return Err("count_interval must be an integer")
            }
            out.count_interval = i
          }
          _ => return Err("count_interval must be a number")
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
  if out.window != "tumbling" &&
    out.window != "hopping" &&
    out.window != "session" &&
    out.window != "count" &&
    out.window != "sliding" {
    return Err("window must be tumbling, hopping, session, count or sliding")
  }
  if out.late != "reject" && out.late != "drop" {
    return Err("late must be reject or drop")
  }
  if out.aggregates.length() == 0 {
    return Err("aggregates is required")
  }
  if out.window == "count" {
    if out.count_size <= 0L || out.count_size > 1024L {
      return Err("count_size must be between 1 and 1024")
    }
    if out.count_interval == 0L {
      out.count_interval = out.count_size
    }
    if out.count_interval < 1L || out.count_interval > out.count_size {
      return Err("count_interval must be between 1 and count_size")
    }
  } else {
    if out.time_field.length() == 0 {
      return Err("time_field is required")
    }
    if out.time_format != "iso8601" && out.time_format != "epoch_ms" {
      return Err("time_format must be iso8601 or epoch_ms")
    }
    if out.window == "session" {
      if out.gap_ms <= 0L {
        return Err("gap_ms must be > 0")
      }
      if out.max_ms <= 0L {
        return Err("max_ms must be > 0")
      }
    } else if out.window == "sliding" {
      if out.window_ms <= 0L {
        return Err("window_ms must be > 0")
      }
    } else {
      if out.window_ms <= 0L {
        return Err("window_ms must be > 0")
      }
      if out.window == "tumbling" {
        out.hop_ms = out.window_ms
      } else {
        if out.hop_ms <= 0L {
          return Err("hop_ms must be > 0")
        }
        if out.hop_ms > out.window_ms {
          return Err("hop_ms must be <= window_ms")
        }
      }
      if (out.window_ms + out.hop_ms - 1L) / out.hop_ms > 64L {
        return Err("at most 64 overlapping windows are supported")
      }
    }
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
  if cfg.window == "count" {
    return Ok(Row::{ ts_ms: 0L, obj, })
  }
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
  mut sumsq : Double
  mut min : Double
  mut max : Double
  mut has : Bool
  mut last : Double
  mut has_last : Bool
  mut vals : Array[Double]
}

///|
fn new_stats() -> Stats {
  Stats::{
    nv: 0L,
    sum: 0.0,
    sumsq: 0.0,
    min: 0.0,
    max: 0.0,
    has: false,
    last: 0.0,
    has_last: false,
    vals: [],
  }
}

///|
priv struct Win {
  mut start : Int64
  mut end : Int64
  mut last_ts : Int64
  mut rows : Int64
  stats : Array[Stats]
}

///|
fn new_win(nfields : Int32) -> Win {
  let stats : Array[Stats] = []
  for _ in 0..<nfields {
    stats.push(new_stats())
  }
  Win::{ start: 0L, end: 0L, last_ts: 0L, rows: 0L, stats, }
}

///|
priv struct KeyState {
  mut wm : Int64
  mut seq : Int64
  mut wins : Array[Win]
  mut events : Array[Array[Json]]
  mut event_ts : Array[Int64]
  mut late_dropped : Int64
}

///|
fn new_key_state() -> KeyState {
  KeyState::{
    wm: 0L,
    seq: 0L,
    wins: [],
    events: [],
    event_ts: [],
    late_dropped: 0L,
  }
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
fn check_members(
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
fn stats_to_json(stats : Array[Stats]) -> Json {
  let items : Array[Json] = []
  for fs in stats {
    let m : Map[String, Json] = {}
    m["n"] = Json::number(fs.nv.to_double())
    m["s"] = Json::number(fs.sum)
    m["ss"] = Json::number(fs.sumsq)
    m["mn"] = Json::number(fs.min)
    m["mx"] = Json::number(fs.max)
    m["h"] = Json::boolean(fs.has)
    m["last"] = if fs.has_last { Json::number(fs.last) } else { Json::null() }
    let vs : Array[Json] = []
    for v in fs.vals {
      vs.push(Json::number(v))
    }
    m["vals"] = Json::array(vs)
    items.push(Json::object(m))
  }
  Json::array(items)
}

///|
fn parse_stats(v : Json, nfields : Int32) -> Result[Array[Stats], String] {
  let items = match v {
    Array(items) => items
    _ => return Err("state stats must be an array")
  }
  if items.length() != nfields.to_int() {
    return Err(
      "state has \{items.length()} stats, config declares \{nfields} fields",
    )
  }
  let out : Array[Stats] = []
  for i, item in items {
    let obj = match item {
      Object(obj) => obj
      _ => return Err("state stats[\{i}] must be an object")
    }
    match
      check_members(obj, ["n", "s", "ss", "mn", "mx", "h", "last", "vals"]) {
      Ok(_) => ()
      Err(e) => return Err("stats[\{i}]: \{e}")
    }
    let fs = new_stats()
    let nv = match obj.get("n") {
      Some(n) =>
        match json_i64(n, "n") {
          Ok(n) => n
          Err(e) => return Err("stats[\{i}]: \{e}")
        }
      None => return Err("stats[\{i}] is missing n")
    }
    if nv < 0L {
      return Err("stats[\{i}] has a negative count")
    }
    let sum = match obj.get("s") {
      Some(n) =>
        match json_f64(n, "s") {
          Ok(n) => n
          Err(e) => return Err("stats[\{i}]: \{e}")
        }
      None => return Err("stats[\{i}] is missing s")
    }
    let mn = match obj.get("mn") {
      Some(n) =>
        match json_f64(n, "mn") {
          Ok(n) => n
          Err(e) => return Err("stats[\{i}]: \{e}")
        }
      None => return Err("stats[\{i}] is missing mn")
    }
    let mx = match obj.get("mx") {
      Some(n) =>
        match json_f64(n, "mx") {
          Ok(n) => n
          Err(e) => return Err("stats[\{i}]: \{e}")
        }
      None => return Err("stats[\{i}] is missing mx")
    }
    let has = match obj.get("h") {
      Some(h) =>
        match json_bool(h, "h") {
          Ok(h) => h
          Err(e) => return Err("stats[\{i}]: \{e}")
        }
      None => return Err("stats[\{i}] is missing h")
    }
    if !has && nv != 0L {
      return Err("stats[\{i}] has counts but no numeric values")
    }
    let sumsq = match obj.get("ss") {
      Some(n) =>
        match json_f64(n, "ss") {
          Ok(n) => n
          Err(e) => return Err("stats[\{i}]: \{e}")
        }
      None => 0.0
    }
    let vals : Array[Double] = []
    match obj.get("vals") {
      None => ()
      Some(Array(items)) =>
        for j, item in items {
          match item {
            Number(n, ..) => vals.push(n)
            _ => return Err("stats[\{i}].vals[\{j}] must be a number")
          }
        }
      Some(_) => return Err("stats[\{i}].vals must be an array")
    }
    let mut has_last = false
    let mut last_val = 0.0
    match obj.get("last") {
      None => ()
      Some(Null) => ()
      Some(v) =>
        match json_f64(v, "last") {
          Ok(n) => {
            has_last = true
            last_val = n
          }
          Err(e) => return Err("stats[\{i}]: \{e}")
        }
    }
    if has_last && nv == 0L {
      return Err("stats[\{i}] has a last value but no numeric values")
    }
    fs.nv = nv
    fs.sum = sum
    fs.sumsq = sumsq
    fs.min = mn
    fs.max = mx
    fs.has = has
    fs.last = last_val
    fs.has_last = has_last
    fs.vals = vals
    out.push(fs)
  }
  Ok(out)
}

///|
fn win_to_json(w : Win) -> Json {
  let m : Map[String, Json] = {}
  m["start"] = Json::number(w.start.to_double())
  m["end"] = Json::number(w.end.to_double())
  m["last"] = Json::number(w.last_ts.to_double())
  m["rows"] = Json::number(w.rows.to_double())
  m["stats"] = stats_to_json(w.stats)
  Json::object(m)
}

///|
fn parse_win(v : Json, nfields : Int32) -> Result[Win, String] {
  let obj = match v {
    Object(obj) => obj
    _ => return Err("state window must be an object")
  }
  match check_members(obj, ["start", "end", "last", "rows", "stats"]) {
    Ok(_) => ()
    Err(e) => return Err(e)
  }
  let start = match obj.get("start") {
    Some(n) =>
      match json_i64(n, "window.start") {
        Ok(n) => n
        Err(e) => return Err(e)
      }
    None => return Err("window is missing start")
  }
  let end = match obj.get("end") {
    Some(n) =>
      match json_i64(n, "window.end") {
        Ok(n) => n
        Err(e) => return Err(e)
      }
    None => return Err("window is missing end")
  }
  let last_ts = match obj.get("last") {
    Some(n) =>
      match json_i64(n, "window.last") {
        Ok(n) => n
        Err(e) => return Err(e)
      }
    None => return Err("window is missing last")
  }
  let rows = match obj.get("rows") {
    Some(n) =>
      match json_i64(n, "window.rows") {
        Ok(n) => n
        Err(e) => return Err(e)
      }
    None => return Err("window is missing rows")
  }
  if rows < 0L {
    return Err("window row count must be non-negative")
  }
  let stats = match obj.get("stats") {
    Some(v) =>
      match parse_stats(v, nfields) {
        Ok(stats) => stats
        Err(e) => return Err(e)
      }
    None => return Err("window is missing stats")
  }
  Ok(Win::{ start, end, last_ts, rows, stats, })
}

///|
fn parse_events(
  v : Json,
  nfields : Int32,
) -> Result[Array[Array[Json]], String] {
  let items = match v {
    Array(items) => items
    _ => return Err("state events must be an array")
  }
  let out : Array[Array[Json]] = []
  for i, item in items {
    let row = match item {
      Array(row) => row
      _ => return Err("state events[\{i}] must be an array")
    }
    if row.length() != nfields.to_int() {
      return Err(
        "state events[\{i}] has \{row.length()} values, config declares \{nfields} fields",
      )
    }
    let vals : Array[Json] = []
    for j, val in row {
      match val {
        Null => vals.push(Json::null())
        Number(n, ..) => vals.push(Json::number(n))
        _ => return Err("state events[\{i}][\{j}] must be a number or null")
      }
    }
    out.push(vals)
  }
  Ok(out)
}

///|
fn config_sig(cfg : AggConfig) -> String {
  let sb = StringBuilder::new()
  sb.write_string(cfg.window)
  sb.write_string("|")
  sb.write_string(cfg.window_ms.to_string())
  sb.write_string("|")
  sb.write_string(cfg.hop_ms.to_string())
  sb.write_string("|")
  sb.write_string(cfg.gap_ms.to_string())
  sb.write_string("|")
  sb.write_string(cfg.max_ms.to_string())
  sb.write_string("|")
  sb.write_string(cfg.count_size.to_string())
  sb.write_string("|")
  sb.write_string(cfg.count_interval.to_string())
  sb.write_string("|")
  sb.write_string(cfg.time_field)
  sb.write_string("|")
  sb.write_string(cfg.time_format)
  for field in cfg.fields {
    sb.write_string("|")
    sb.write_string(field)
  }
  let mut extended = false
  for agg in cfg.aggregates {
    if agg.op == "collect" ||
      agg.op == "stddev" ||
      agg.op == "var" ||
      agg.op == "stddevs" ||
      agg.op == "percentile" ||
      agg.op == "last_value" {
      extended = true
    }
  }
  if extended {
    sb.write_string("|ext")
    for agg in cfg.aggregates {
      sb.write_string("|")
      sb.write_string(agg.op)
      sb.write_string(":")
      sb.write_string(agg.field)
      sb.write_string(":")
      sb.write_string(agg.alias)
      if agg.op == "percentile" {
        sb.write_string(":")
        sb.write_string(agg.p.to_string())
      }
    }
  }
  sb.to_string()
}

///|
fn state_text(cfg : AggConfig, ks : KeyState) -> String {
  let wins : Array[Json] = []
  for w in ks.wins {
    wins.push(win_to_json(w))
  }
  let events : Array[Json] = []
  for row in ks.events {
    let vals : Array[Json] = []
    for v in row {
      vals.push(v)
    }
    events.push(Json::array(vals))
  }
  let ets : Array[Json] = []
  for ts in ks.event_ts {
    ets.push(Json::number(ts.to_double()))
  }
  let m : Map[String, Json] = {}
  m["v"] = Json::number(5.0)
  m["mode"] = Json::string(cfg.window)
  m["sig"] = Json::string(config_sig(cfg))
  m["wm"] = Json::number(ks.wm.to_double())
  m["seq"] = Json::number(ks.seq.to_double())
  m["wins"] = Json::array(wins)
  m["events"] = Json::array(events)
  m["ets"] = Json::array(ets)
  m["late_dropped"] = Json::number(ks.late_dropped.to_double())
  Json::object(m).stringify()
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
/// Reads a v1 tumbling-window state text (`v=1;w=...;n=...;nf=...;f0=...`)
/// written by the earlier tumbling-only implementation.
fn parse_legacy_state(
  text : String,
  nfields : Int32,
  window_ms : Int64,
) -> Result[KeyState, String] {
  let win = new_win(nfields)
  let mut version = ""
  let mut declared_fields = -1L
  let mut seen_window = false
  let mut first_field = -1L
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
        win.start = n
        win.end = n + window_ms
        win.last_ts = n
        seen_window = true
      }
      "n" =>
        match parse_i64(value) {
          Ok(n) => win.rows = n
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
          if first_field < 0L {
            first_field = i64
          }
          let parts : Array[String] = []
          for piece in value.split(",") {
            parts.push(piece.to_owned())
          }
          if parts.length() != 5 {
            return Err("state field '\{key}' must have 5 components")
          }
          let fs = win.stats[i64.to_int()]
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
  let ks = new_key_state()
  ks.wm = win.start
  ks.wins.push(win)
  Ok(ks)
}

///|
fn parse_state(cfg : AggConfig, text : String) -> Result[KeyState, String] {
  if text.has_prefix("v=1;") {
    if cfg.window != "tumbling" {
      return Err(
        "legacy aggregate state is tumbling-only; use a new state topic",
      )
    }
    return parse_legacy_state(text, cfg.fields.length(), cfg.window_ms)
  }
  let parsed = match (Ok(@json.parse(text)) catch { e => Err(e) }) {
    Ok(json) => json
    Err(e) => return Err("state is not JSON: \{e}")
  }
  let obj = match parsed {
    Object(obj) => obj
    _ => return Err("state envelope must be a JSON object")
  }
  match
    check_members(obj, [
      "v", "mode", "sig", "wm", "seq", "wins", "events", "ets", "late_dropped",
    ]) {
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
  if version != 2L && version != 3L && version != 4L && version != 5L {
    return Err("unknown aggregate state version \{version}")
  }
  let mode = match obj.get("mode") {
    Some(String(text)) => text
    _ => return Err("state has no mode")
  }
  if mode != cfg.window {
    return Err(
      "aggregate state mode '\{mode}' does not match configured window '\{cfg.window}'",
    )
  }
  let sig = match obj.get("sig") {
    Some(String(text)) => text
    _ => return Err("state has no configuration signature")
  }
  if sig != config_sig(cfg) {
    return Err(
      "aggregate state was written for a different configuration; use a new state topic or clear the old state",
    )
  }
  let wm = match obj.get("wm") {
    Some(v) =>
      match json_i64(v, "wm") {
        Ok(v) => v
        Err(e) => return Err(e)
      }
    None => return Err("state has no wm")
  }
  let seq = match obj.get("seq") {
    Some(v) =>
      match json_i64(v, "seq") {
        Ok(v) => v
        Err(e) => return Err(e)
      }
    None => return Err("state has no seq")
  }
  if seq < 0L {
    return Err("state sequence must be non-negative")
  }
  let wins_json = match obj.get("wins") {
    Some(Array(items)) => items
    _ => return Err("state has no wins array")
  }
  let wins : Array[Win] = []
  for item in wins_json {
    match parse_win(item, cfg.fields.length()) {
      Ok(w) => wins.push(w)
      Err(e) => return Err("window: \{e}")
    }
  }
  if wins.length() > 64 {
    return Err("state has more than 64 windows")
  }
  let events_json = match obj.get("events") {
    Some(Array(items)) => items
    _ => return Err("state has no events array")
  }
  let events = match
    parse_events(Json::array(events_json), cfg.fields.length()) {
    Ok(events) => events
    Err(e) => return Err(e)
  }
  let ets : Array[Int64] = []
  match obj.get("ets") {
    None => ()
    Some(Array(items)) =>
      for item in items {
        match json_i64(item, "ets") {
          Ok(ts) => ets.push(ts)
          Err(e) => return Err(e)
        }
      }
    Some(_) => return Err("state ets must be an array")
  }
  if cfg.window == "count" {
    if wins.length() > 0 {
      return Err("count state must not carry time windows")
    }
    if ets.length() > 0 {
      return Err("count state must not carry event times")
    }
    if events.length().to_int64() > cfg.count_size {
      return Err(
        "count state retains \{events.length()} events, count_size is \{cfg.count_size}",
      )
    }
  } else if cfg.window == "sliding" {
    if wins.length() > 0 {
      return Err("sliding state must not carry closed windows")
    }
    if events.length() != ets.length() {
      return Err(
        "sliding state has \{events.length()} events but \{ets.length()} event times",
      )
    }
  } else if events.length() > 0 || ets.length() > 0 {
    return Err("time-window state must not carry retained events")
  }
  let ks = new_key_state()
  ks.wm = wm
  ks.seq = seq
  ks.wins = wins
  ks.events = events
  ks.event_ts = ets
  ks.late_dropped = match obj.get("late_dropped") {
    Some(v) =>
      match json_i64(v, "late_dropped") {
        Ok(n) =>
          if n < 0L {
            return Err("state late_dropped must be non-negative")
          } else {
            n
          }
        Err(e) => return Err(e)
      }
    None => 0L
  }
  Ok(ks)
}

///|
fn is_null(v : Json) -> Bool {
  match v {
    Null => true
    _ => false
  }
}

///|
fn field_value(obj : Map[String, Json], field : String) -> Json {
  match obj.get(field) {
    Some(v) => v
    None => Json::null()
  }
}

///|
fn add_value_to_stats(fs : Stats, n : Double, collect : Bool) -> Unit {
  fs.nv += 1L
  fs.sum += n
  fs.sumsq += n * n
  fs.last = n
  fs.has_last = true
  if collect {
    fs.vals.push(n)
  }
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

///|
fn add_row_to_win(
  cfg : AggConfig,
  w : Win,
  obj : Map[String, Json],
) -> Result[Unit, String] {
  for i, field in cfg.fields {
    match obj.get(field) {
      None => ()
      Some(v) =>
        if is_null(v) {
          ()
        } else {
          match v {
            Number(n, ..) =>
              add_value_to_stats(w.stats[i], n, cfg.collect_mask[i])
            _ => return Err("field '\{field}' must be numeric or null")
          }
        }
    }
  }
  w.rows += 1L
  Ok(())
}

///|
/// Deterministic Newton square root (no platform math import in the sandbox).
fn sqrt_double(x : Double) -> Double {
  if x <= 0.0 {
    return 0.0
  }
  let mut g = x
  for _ in 0..<64 {
    g = 0.5 * (g + x / g)
  }
  g
}

///|
fn aggregate_value(agg : AggSpec, w : Win) -> String {
  match agg.op {
    "count" =>
      if agg.field_idx < 0 {
        w.rows.to_string()
      } else {
        w.stats[agg.field_idx].nv.to_string()
      }
    "sum" => {
      let fs = w.stats[agg.field_idx]
      if fs.nv == 0L {
        "null"
      } else {
        fs.sum.to_string()
      }
    }
    "avg" => {
      let fs = w.stats[agg.field_idx]
      if fs.nv == 0L {
        "null"
      } else {
        (fs.sum / fs.nv.to_double()).to_string()
      }
    }
    "min" => {
      let fs = w.stats[agg.field_idx]
      if fs.nv == 0L {
        "null"
      } else {
        fs.min.to_string()
      }
    }
    "collect" => {
      let fs = w.stats[agg.field_idx]
      let sb = StringBuilder::new()
      sb.write_string("[")
      for i, v in fs.vals {
        if i > 0 {
          sb.write_string(",")
        }
        sb.write_string(v.to_string())
      }
      sb.write_string("]")
      sb.to_string()
    }
    "stddev" => {
      let fs = w.stats[agg.field_idx]
      if fs.nv == 0L {
        "null"
      } else {
        let n = fs.nv.to_double()
        let mean = fs.sum / n
        let variance = fs.sumsq / n - mean * mean
        let clamped = if variance < 0.0 { 0.0 } else { variance }
        sqrt_double(clamped).to_string()
      }
    }
    "var" => {
      let fs = w.stats[agg.field_idx]
      if fs.nv == 0L {
        "null"
      } else {
        let n = fs.nv.to_double()
        let mean = fs.sum / n
        let variance = fs.sumsq / n - mean * mean
        let clamped = if variance < 0.0 { 0.0 } else { variance }
        clamped.to_string()
      }
    }
    "stddevs" => {
      let fs = w.stats[agg.field_idx]
      if fs.nv < 2L {
        "null"
      } else {
        let n = fs.nv.to_double()
        let mean = fs.sum / n
        let variance = fs.sumsq / n - mean * mean
        let clamped = if variance < 0.0 { 0.0 } else { variance }
        sqrt_double(clamped * n / (n - 1.0)).to_string()
      }
    }
    "percentile" => {
      let fs = w.stats[agg.field_idx]
      if fs.nv == 0L || fs.vals.length() == 0 {
        "null"
      } else if agg.p <= 0L {
        fs.min.to_string()
      } else if agg.p >= 100L {
        fs.max.to_string()
      } else {
        let sorted = fs.vals.copy()
        sorted.sort()
        let mut rank = (agg.p * fs.nv + 99L) / 100L
        if rank < 1L {
          rank = 1L
        }
        if rank > sorted.length().to_int64() {
          rank = sorted.length().to_int64()
        }
        sorted[rank.to_int() - 1].to_string()
      }
    }
    "last_value" => {
      let fs = w.stats[agg.field_idx]
      if fs.has_last {
        fs.last.to_string()
      } else {
        "null"
      }
    }
    _ => {
      let fs = w.stats[agg.field_idx]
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
  w : Win,
  out : Array[@protocol.Record],
  r : @protocol.Record,
  late_dropped : Int64,
) -> Unit {
  let sb = StringBuilder::new()
  sb.write_string(
    "{\"window_start\":\{w.start},\"window_end\":\{w.end},\"group\":\"\{group}\"",
  )
  for agg in cfg.aggregates {
    sb.write_string(",\"\{agg.alias}\":\{aggregate_value(agg, w)}")
  }
  if cfg.late == "drop" {
    sb.write_string(",\"late_dropped\":\{late_dropped}")
  }
  sb.write_string("}")
  let key = "\{group}@\{w.start}"
  out.push(@protocol.Record::{
    timestamp: r.timestamp,
    key: @utf8.encode(key),
    value: @utf8.encode(sb.to_string()),
    headers: r.headers,
  })
}

///|
fn insert_win(wins : Array[Win], w : Win) -> Unit {
  let mut idx = wins.length()
  for i, x in wins {
    if x.start > w.start {
      idx = i
      break
    }
  }
  wins.insert(idx, w)
}

///|
fn find_win(wins : Array[Win], start : Int64) -> Win? {
  for w in wins {
    if w.start == start {
      return Some(w)
    }
  }
  None
}

///|
/// Fixed-size time windows: tumbling (hop_ms == window_ms) and hopping.
/// Overlap is bounded by parse_config (<= 64 overlapping windows).
fn fixed_add_row(
  cfg : AggConfig,
  ks : KeyState,
  ts : Int64,
  obj : Map[String, Json],
  group : String,
  out : Array[@protocol.Record],
  r : @protocol.Record,
) -> Result[Unit, String] {
  let wsize = cfg.window_ms
  let hop = cfg.hop_ms
  let k_hi = ts / hop
  let start_min = if ts >= wsize - 1L { ts - wsize + 1L } else { 0L }
  let k_lo = (start_min + hop - 1L) / hop
  // Refuse a row that would belong to a window that has already closed.
  let mut k = k_lo
  while k <= k_hi {
    let start = k * hop
    if start + wsize <= ks.wm {
      if cfg.late == "drop" {
        ks.late_dropped += 1L
        return Ok(())
      }
      return Err(
        "late record for \{group}: window \{start} was already closed by watermark \{ks.wm} (late=reject)",
      )
    }
    k += 1
  }
  let new_wm = if ts > ks.wm { ts } else { ks.wm }
  let remaining : Array[Win] = []
  for w in ks.wins {
    if w.end <= new_wm {
      emit_window(cfg, group, w, out, r, ks.late_dropped)
    } else {
      remaining.push(w)
    }
  }
  ks.wins = remaining
  ks.wm = new_wm
  k = k_lo
  while k <= k_hi {
    let start = k * hop
    let w = match find_win(ks.wins, start) {
      Some(w) => w
      None => {
        let fresh = new_win(cfg.fields.length())
        fresh.start = start
        fresh.end = start + wsize
        fresh.last_ts = ts
        insert_win(ks.wins, fresh)
        fresh
      }
    }
    match add_row_to_win(cfg, w, obj) {
      Ok(_) => ()
      Err(e) => return Err(e)
    }
    k += 1
  }
  Ok(())
}

///|
fn session_add_row(
  cfg : AggConfig,
  ks : KeyState,
  ts : Int64,
  obj : Map[String, Json],
  group : String,
  out : Array[@protocol.Record],
  r : @protocol.Record,
) -> Result[Unit, String] {
  if ks.wins.length() == 0 {
    let w = new_win(cfg.fields.length())
    w.start = ts
    w.last_ts = ts
    w.end = ts + cfg.gap_ms
    match add_row_to_win(cfg, w, obj) {
      Ok(_) => ()
      Err(e) => return Err(e)
    }
    ks.wins.push(w)
    ks.wm = ts
    return Ok(())
  }
  let w = ks.wins[0]
  if ts < w.last_ts {
    if cfg.late == "drop" {
      ks.late_dropped += 1L
      return Ok(())
    }
    return Err(
      "late record for \{group}: event time \{ts} is older than session watermark \{w.last_ts} (late=reject)",
    )
  }
  let mut close_end = -1L
  if ts - w.start >= cfg.max_ms {
    close_end = w.start + cfg.max_ms
  } else if ts - w.last_ts > cfg.gap_ms {
    close_end = w.last_ts + cfg.gap_ms
  }
  if close_end >= 0L {
    w.end = close_end
    emit_window(cfg, group, w, out, r, ks.late_dropped)
    let fresh = new_win(cfg.fields.length())
    fresh.start = ts
    fresh.last_ts = ts
    fresh.end = ts + cfg.gap_ms
    match add_row_to_win(cfg, fresh, obj) {
      Ok(_) => ()
      Err(e) => return Err(e)
    }
    ks.wins = [fresh]
    ks.wm = ts
    return Ok(())
  }
  match add_row_to_win(cfg, w, obj) {
    Ok(_) => ()
    Err(e) => return Err(e)
  }
  w.last_ts = ts
  w.end = ts + cfg.gap_ms
  ks.wm = ts
  Ok(())
}

///|
fn row_values(
  cfg : AggConfig,
  obj : Map[String, Json],
) -> Result[Array[Json], String] {
  let out : Array[Json] = []
  for field in cfg.fields {
    match obj.get(field) {
      None => out.push(Json::null())
      Some(Null) => out.push(Json::null())
      Some(Number(n, ..)) => out.push(Json::number(n))
      Some(_) => return Err("field '\{field}' must be numeric or null")
    }
  }
  Ok(out)
}

///|
fn emit_count_window(
  cfg : AggConfig,
  ks : KeyState,
  group : String,
  out : Array[@protocol.Record],
  r : @protocol.Record,
) -> Result[Unit, String] {
  let w = new_win(cfg.fields.length())
  w.start = ks.seq - cfg.count_size
  w.end = ks.seq
  for ev in ks.events {
    w.rows += 1L
    for i, v in ev {
      match v {
        Number(n, ..) => add_value_to_stats(w.stats[i], n, cfg.collect_mask[i])
        Null => ()
        _ => return Err("retained count event value must be numeric or null")
      }
    }
  }
  emit_window(cfg, group, w, out, r, ks.late_dropped)
  Ok(())
}

///|
fn count_add_row(
  cfg : AggConfig,
  ks : KeyState,
  obj : Map[String, Json],
  group : String,
  out : Array[@protocol.Record],
  r : @protocol.Record,
) -> Result[Unit, String] {
  let vals = match row_values(cfg, obj) {
    Ok(vals) => vals
    Err(e) => return Err(e)
  }
  ks.seq += 1L
  ks.events.push(vals)
  while ks.events.length().to_int64() > cfg.count_size {
    let _ = ks.events.remove(0)
  }
  if ks.seq >= cfg.count_size && ks.seq % cfg.count_interval == 0L {
    match emit_count_window(cfg, ks, group, out, r) {
      Ok(_) => ()
      Err(e) => return Err(e)
    }
  }
  Ok(())
}

///|
/// Event-triggered sliding window: every row emits one result covering the
/// retained rows in [ts - window_ms, ts] (inclusive; start floors at 0). The
/// retaining queue is ordered by event time and rejects a row older than the
/// last seen event time (late=reject).
fn sliding_add_row(
  cfg : AggConfig,
  ks : KeyState,
  ts : Int64,
  obj : Map[String, Json],
  group : String,
  out : Array[@protocol.Record],
  r : @protocol.Record,
) -> Result[Unit, String] {
  if ts < ks.wm {
    if cfg.late == "drop" {
      ks.late_dropped += 1L
      return Ok(())
    }
    return Err(
      "late record for \{group}: event time \{ts} is older than sliding watermark \{ks.wm} (late=reject)",
    )
  }
  let vals = match row_values(cfg, obj) {
    Ok(vals) => vals
    Err(e) => return Err(e)
  }
  ks.wm = ts
  ks.seq += 1L
  ks.events.push(vals)
  ks.event_ts.push(ts)
  let start = if ts >= cfg.window_ms { ts - cfg.window_ms } else { 0L }
  while ks.event_ts.length() > 0 && ks.event_ts[0] < start {
    let _ = ks.event_ts.remove(0)
    let _ = ks.events.remove(0)
  }
  let w = new_win(cfg.fields.length())
  w.start = start
  w.end = ts
  w.last_ts = ts
  for ev in ks.events {
    w.rows += 1L
    for i, v in ev {
      match v {
        Number(n, ..) => add_value_to_stats(w.stats[i], n, cfg.collect_mask[i])
        Null => ()
        _ => return Err("retained sliding event value must be numeric or null")
      }
    }
  }
  emit_window(cfg, group, w, out, r, ks.late_dropped)
  Ok(())
}

///|
/// Routes one row into the configured window shape.
fn feed_row(
  cfg : AggConfig,
  ks : KeyState,
  row : Row,
  group : String,
  out : Array[@protocol.Record],
  r : @protocol.Record,
) -> Result[Unit, String] {
  match cfg.window {
    "tumbling" | "hopping" =>
      fixed_add_row(cfg, ks, row.ts_ms, row.obj, group, out, r)
    "session" => session_add_row(cfg, ks, row.ts_ms, row.obj, group, out, r)
    "sliding" => sliding_add_row(cfg, ks, row.ts_ms, row.obj, group, out, r)
    _ => count_add_row(cfg, ks, row.obj, group, out, r)
  }
}

///|
/// Parses the reserved control record value: (is_finish, watermark_ms).
fn parse_watermark(value : Bytes) -> Result[(Bool, Int64), String] {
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
/// Advances one group's state through an explicit watermark or finish signal.
/// Time windows close when their end <= watermark; finish closes every open
/// time window (session end = min(last+gap, start+max)). Count windows keep
/// their row state; sliding windows drop rows outside the watermark horizon.
fn apply_watermark(
  cfg : AggConfig,
  ks : KeyState,
  group : String,
  finish : Bool,
  watermark : Int64,
  out : Array[@protocol.Record],
  r : @protocol.Record,
) -> Result[Unit, String] {
  if cfg.window == "count" {
    return Ok(())
  }
  if finish {
    for w in ks.wins {
      let mut end = w.end
      if cfg.window == "session" {
        let gap_end = w.last_ts + cfg.gap_ms
        let max_end = w.start + cfg.max_ms
        end = if gap_end < max_end { gap_end } else { max_end }
      }
      w.end = end
      emit_window(cfg, group, w, out, r, ks.late_dropped)
    }
    ks.wins = []
    ks.events = []
    ks.event_ts = []
    return Ok(())
  }
  if watermark > ks.wm {
    ks.wm = watermark
  }
  match cfg.window {
    "tumbling" | "hopping" => {
      let remaining : Array[Win] = []
      for w in ks.wins {
        if w.end <= ks.wm {
          emit_window(cfg, group, w, out, r, ks.late_dropped)
        } else {
          remaining.push(w)
        }
      }
      ks.wins = remaining
    }
    "session" =>
      if ks.wins.length() > 0 {
        let w = ks.wins[0]
        let mut close_end = -1L
        if ks.wm >= w.start + cfg.max_ms {
          close_end = w.start + cfg.max_ms
        } else if ks.wm >= w.last_ts + cfg.gap_ms {
          close_end = w.last_ts + cfg.gap_ms
        }
        if close_end >= 0L {
          w.end = close_end
          emit_window(cfg, group, w, out, r, ks.late_dropped)
          ks.wins = []
        }
      }
    "sliding" => {
      let start = if ks.wm >= cfg.window_ms {
        ks.wm - cfg.window_ms
      } else {
        0L
      }
      while ks.event_ts.length() > 0 && ks.event_ts[0] < start {
        let _ = ks.event_ts.remove(0)
        let _ = ks.events.remove(0)
      }
    }
    _ => ()
  }
  Ok(())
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
pub fn mf_op_watermark_abi_version() -> Int32 {
  @sdk.watermark_abi_version()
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
      if cfg.aggregates.length() == 0 {
        return Err("aggregate is not configured (aggregates is required)")
      }
      let states : Map[String, KeyState] = {}
      let state_keys : Array[String] = []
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
          Ok(ks) => {
            states[key] = ks
            state_keys.push(key)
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
        if group == @operator.WATERMARK_KEY {
          let (finish, wm) = match parse_watermark(r.value) {
            Ok(pair) => pair
            Err(e) => return Err(e)
          }
          for key in state_keys {
            let ks = states[key]
            match apply_watermark(cfg, ks, key, finish, wm, out, r) {
              Ok(_) => ()
              Err(e) => return Err(e)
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
        let rows = match rows_of(cfg, r.value) {
          Ok(rows) => rows
          Err(e) => return Err(e)
        }
        let ks = match states.get(group) {
          Some(ks) => ks
          None => {
            let fresh = new_key_state()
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
        for row in rows {
          match feed_row(cfg, ks, row, group, out, r) {
            Ok(_) => ()
            Err(e) => return Err(e)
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
