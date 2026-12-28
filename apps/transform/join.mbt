// SPDX-License-Identifier: Apache-2.0
// Windowed two-input join (M2 + durable state). The left side is the current
// record stream; the right side is a named extra source (`spec.sources.<name>`).
// Both sides must be JSON objects. Event time is the protocol timestamp unless
// a side declares a time field; pairs match when |left.ts - right.ts| <=
// window_ms and the optional `on` expression is true.
//
// State is bucketed by optional equal `left_key`/`right_key` expressions
// (constant "" when omitted) and written to the spec.state.topic through the
// pipeline's staged state entries. The host loads/commits it; this module only
// serializes/parses the reserved key space:
//   __moonflux_host__/join/<pipeline>/<node-index>/wm
//   __moonflux_host__/join/<pipeline>/<node-index>/buf/<base64(join key)>

///|
pub struct JoinTransform {
  right : String
  how : String
  on : Transform?
  window_ms : Int64
  left_key : Transform?
  right_key : Transform?
  left_time_field : String?
  right_time_field : String?
  time_format : String
  signature : String
}

///|
pub struct JoinRow {
  ts : Int64
  payload : @ast.Value
  record : @protocol.Record
  mut matched : Bool
  bucket : String
}

///|
pub struct JoinBucket {
  mut left : Array[JoinRow]
  mut right : Array[JoinRow]
}

///|
pub struct JoinState {
  mut buckets : Map[String, JoinBucket]
  mut watermark : Int64
  mut has_watermark : Bool
  mut dirty_wm : Bool
  mut dirty_keys : Array[String]
}

///|
pub fn new_join_state() -> JoinState {
  JoinState::{
    buckets: {},
    watermark: 0L,
    has_watermark: false,
    dirty_wm: false,
    dirty_keys: [],
  }
}

///|
fn join_side_context(
  payload : @ast.Value,
  record : @protocol.Record,
) -> @ast.Value {
  let key = @utf8.decode_lossy(record.key[0:record.key.length()])
  let meta = @ast.ObjectVal([
    ("key", @ast.StrVal(key)),
    ("timestamp", @ast.NumVal(record.timestamp.to_double())),
    ("headers_count", @ast.NumVal(record.headers.length().to_double())),
  ])
  @ast.ObjectVal([("payload", payload), ("meta", meta)])
}

///|
fn compile_join_key(
  expr : String,
  functions : Array[RuleFunction],
  label : String,
) -> Result[Transform, String] {
  match check_purity(expr) {
    Ok(_) => ()
    Err(e) => return Err("\{label}: \{e}")
  }
  let engine = match engine_with_functions(functions) {
    Ok(engine) => engine
    Err(e) => return Err(e)
  }
  let ctx = record_context(@ast.ObjectVal([]), None)
  let _ = engine.check_expr_checked(expr, ctx) catch {
    e => return Err("\{label}: static check: \{bounded(error_text(e))}")
  }
  let compiled = engine.compile(expr) catch {
    e => return Err("\{label}: compile: \{bounded(error_text(e))}")
  }
  Ok(Transform::{ source: expr, expr: compiled, })
}

///|
fn join_signature(
  right : String,
  how : String,
  on : String?,
  window_ms : Int64,
  left_time_field : String?,
  right_time_field : String?,
  time_format : String,
  left_key : String?,
  right_key : String?,
) -> String {
  let parts : Array[Json] = [
    Json::string(right),
    Json::string(how),
    match on {
      Some(s) => Json::string(s)
      None => Json::null()
    },
    Json::number(window_ms.to_double()),
    match left_time_field {
      Some(s) => Json::string(s)
      None => Json::null()
    },
    match right_time_field {
      Some(s) => Json::string(s)
      None => Json::null()
    },
    Json::string(time_format),
    match left_key {
      Some(s) => Json::string(s)
      None => Json::null()
    },
    match right_key {
      Some(s) => Json::string(s)
      None => Json::null()
    },
  ]
  Json::array(parts).stringify()
}

///|
pub fn compile_join(
  right : String,
  how : String,
  on : String?,
  window_ms : Int64,
  left_key : String?,
  right_key : String?,
  left_time_field : String?,
  right_time_field : String?,
  time_format : String,
  functions : Array[RuleFunction],
) -> Result[JoinTransform, String] {
  if right.length() == 0 {
    return Err("join right source name must not be empty")
  }
  if how != "inner" &&
    how != "left" &&
    how != "right" &&
    how != "full" &&
    how != "cross" {
    return Err("join how must be inner, left, right, full or cross")
  }
  if window_ms <= 0L {
    return Err("join window_ms must be > 0")
  }
  if time_format != "epoch_ms" && time_format != "iso8601" {
    return Err("join time_format must be epoch_ms or iso8601")
  }
  let on_t : Transform? = match on {
    None => {
      if how != "cross" {
        return Err("join requires on unless how is cross")
      }
      None
    }
    Some(expr) => {
      match check_purity(expr) {
        Ok(_) => ()
        Err(e) => return Err("on: \{e}")
      }
      let engine = match engine_with_functions(functions) {
        Ok(engine) => engine
        Err(e) => return Err(e)
      }
      let side : @ast.Value = @ast.ObjectVal([
        ("payload", @ast.ObjectVal([])),
        (
          "meta",
          @ast.ObjectVal([
            ("key", @ast.StrVal("k")),
            ("timestamp", @ast.NumVal(0.0)),
            ("headers_count", @ast.NumVal(0.0)),
          ]),
        ),
      ])
      let ctx = @ast.ObjectVal([("left", side), ("right", side)])
      let _ = engine.check_expr_checked(expr, ctx) catch {
        e => return Err("on: static check: \{bounded(error_text(e))}")
      }
      let compiled = engine.compile(expr) catch {
        e => return Err("on: compile: \{bounded(error_text(e))}")
      }
      Some(Transform::{ source: expr, expr: compiled, })
    }
  }
  let left_key_t = match left_key {
    None => None
    Some(expr) =>
      match compile_join_key(expr, functions, "left_key") {
        Ok(t) => Some(t)
        Err(e) => return Err(e)
      }
  }
  let right_key_t = match right_key {
    None => None
    Some(expr) =>
      match compile_join_key(expr, functions, "right_key") {
        Ok(t) => Some(t)
        Err(e) => return Err(e)
      }
  }
  Ok(JoinTransform::{
    right,
    how,
    on: on_t,
    window_ms,
    left_key: left_key_t,
    right_key: right_key_t,
    left_time_field,
    right_time_field,
    time_format,
    signature: join_signature(
      right, how, on, window_ms, left_time_field, right_time_field, time_format,
      left_key, right_key,
    ),
  })
}

///|
fn join_row(
  t : JoinTransform,
  record : @protocol.Record,
  is_left : Bool,
) -> Result[JoinRow, String] {
  let value = @utf8.decode_lossy(record.value[0:record.value.length()])
  let parsed = match (Ok(@json.parse(value)) catch { e => Err(e) }) {
    Ok(json) => json
    Err(e) => return Err("record value is not JSON: \{e}")
  }
  let obj = match parsed {
    Object(obj) => obj
    _ => return Err("join record value must be a JSON object")
  }
  let payload = @mbel_builtin.json_to_value(Json::object(obj))
  let field = if is_left { t.left_time_field } else { t.right_time_field }
  let ts = match field {
    None => record.timestamp
    Some(name) =>
      match t.time_format {
        "iso8601" =>
          match obj.get(name) {
            Some(String(text)) =>
              match @sdk.parse_iso8601_ms(text) {
                Ok(ms) => ms
                Err(e) => return Err("time field '\{name}': \{e}")
              }
            _ => return Err("join has no ISO-8601 time field '\{name}'")
          }
        _ =>
          match obj.get(name) {
            Some(Number(n, ..)) => {
              let ms = n.to_int64()
              if ms.to_double() != n {
                return Err(
                  "join time field '\{name}' must be whole milliseconds",
                )
              }
              ms
            }
            _ =>
              return Err("join has no numeric time field '\{name}' (epoch_ms)")
          }
      }
  }
  if ts < 0L {
    return Err("join event time must be non-negative")
  }
  let key_expr = if is_left { t.left_key } else { t.right_key }
  let bucket = match key_expr {
    None => ""
    Some(expr) => {
      let ctx = record_context(payload, None)
      let side_label = if is_left { "left" } else { "right" }
      match
        (Ok(expr.expr.eval(ctx)) catch {
          e => Err(bounded("eval: \{error_text(e)}"))
        }) {
        Ok(@ast.StrVal(s)) => s
        Ok(other) =>
          return Err(
            "join \{side_label}_key must evaluate to a string, got \{value_kind(other)} (\{expr.source})",
          )
        Err(e) => return Err("join \{side_label}_key: \{e}")
      }
    }
  }
  Ok(JoinRow::{ ts, payload, record, matched: false, bucket, })
}

///|
fn join_eval_on(
  t : JoinTransform,
  left : JoinRow,
  right : JoinRow,
) -> Result[Bool, String] {
  match t.on {
    None => Ok(true)
    Some(expr) => {
      let ctx = @ast.ObjectVal([
        ("left", join_side_context(left.payload, left.record)),
        ("right", join_side_context(right.payload, right.record)),
      ])
      match
        (Ok(expr.expr.eval(ctx)) catch {
          e => Err(bounded("eval: \{error_text(e)}"))
        }) {
        Ok(@ast.BoolVal(true)) => Ok(true)
        Ok(@ast.BoolVal(false)) => Ok(false)
        Ok(other) =>
          Err(
            "join on must evaluate to a boolean, got \{value_kind(other)} (\{expr.source})",
          )
        Err(e) => Err("join on: \{e}")
      }
    }
  }
}

///|
fn join_emit(
  left : JoinRow?,
  right : JoinRow?,
  out : Array[@protocol.Record],
) -> Result[Unit, String] {
  let left_value : @ast.Value = match left {
    Some(l) => l.payload
    None => @ast.NullVal
  }
  let right_value : @ast.Value = match right {
    Some(r) => r.payload
    None => @ast.NullVal
  }
  let value = @ast.ObjectVal([("left", left_value), ("right", right_value)])
  let text = match
    (Ok(@mbel_builtin.to_json_string(value)) catch {
      @evaluator.EvalErr(msg) => Err(bounded(msg))
    }) {
    Ok(text) => text
    Err(e) => return Err("cannot encode join result: \{e}")
  }
  let record = match left {
    Some(l) => l.record
    None =>
      match right {
        Some(r) => r.record
        None => return Err("internal: join_emit without either side")
      }
  }
  out.push(@protocol.Record::{
    timestamp: record.timestamp,
    key: record.key,
    value: @utf8.encode(text),
    headers: record.headers,
  })
  Ok(())
}

///|
fn join_wants_left_unmatched(how : String) -> Bool {
  how == "left" || how == "full"
}

///|
fn join_wants_right_unmatched(how : String) -> Bool {
  how == "right" || how == "full"
}

///|
fn mark_bucket_dirty(state : JoinState, key : String) -> Unit {
  let mut seen = false
  for k in state.dirty_keys {
    if k == key {
      seen = true
      break
    }
  }
  if !seen {
    state.dirty_keys.push(key)
  }
}

///|
fn sorted_bucket_keys(state : JoinState) -> Array[String] {
  let keys : Array[String] = []
  for key, _ in state.buckets {
    keys.push(key)
  }
  keys.sort_by(fn(a, b) { a.compare(b) })
  keys
}

///|
/// Emit unmatched outer rows whose window has expired under the watermark and
/// drop them from the buffers. Inner/left/right rows past the window are simply
/// dropped (they can no longer match any future event).
fn join_expire(
  t : JoinTransform,
  state : JoinState,
  out : Array[@protocol.Record],
) -> Result[Unit, String] {
  if !state.has_watermark {
    return Ok(())
  }
  let wm = state.watermark
  let keys = sorted_bucket_keys(state)
  for key in keys {
    match state.buckets.get(key) {
      None => ()
      Some(b) => {
        let mut changed = false
        let keep_left : Array[JoinRow] = []
        for row in b.left {
          if row.ts + t.window_ms < wm {
            changed = true
            if !row.matched && join_wants_left_unmatched(t.how) {
              match join_emit(Some(row), None, out) {
                Ok(_) => ()
                Err(e) => return Err(e)
              }
            }
          } else {
            keep_left.push(row)
          }
        }
        if changed {
          b.left = keep_left
        }
        let keep_right : Array[JoinRow] = []
        let mut changed_right = false
        for row in b.right {
          if row.ts + t.window_ms < wm {
            changed_right = true
            if !row.matched && join_wants_right_unmatched(t.how) {
              match join_emit(None, Some(row), out) {
                Ok(_) => ()
                Err(e) => return Err(e)
              }
            }
          } else {
            keep_right.push(row)
          }
        }
        if changed_right {
          b.right = keep_right
        }
        if changed || changed_right {
          mark_bucket_dirty(state, key)
        }
        if b.left.length() == 0 && b.right.length() == 0 {
          let _ = state.buckets.remove(key)
        }
      }
    }
  }
  Ok(())
}

///|
fn join_ingest(
  t : JoinTransform,
  state : JoinState,
  row : JoinRow,
  is_left : Bool,
  out : Array[@protocol.Record],
) -> Result[Unit, String] {
  if state.has_watermark && row.ts + t.window_ms < state.watermark {
    return Err(
      "late record for join: event time \{row.ts} is older than window \{t.window_ms} behind watermark \{state.watermark} (late=reject)",
    )
  }
  if !state.has_watermark || row.ts > state.watermark {
    state.watermark = row.ts
    state.has_watermark = true
    state.dirty_wm = true
  }
  match join_expire(t, state, out) {
    Ok(_) => ()
    Err(e) => return Err(e)
  }
  let bucket = match state.buckets.get(row.bucket) {
    Some(b) => b
    None => {
      let fresh = JoinBucket::{ left: [], right: [], }
      state.buckets[row.bucket] = fresh
      fresh
    }
  }
  if is_left {
    for other in bucket.right {
      let diff = if row.ts >= other.ts {
        row.ts - other.ts
      } else {
        other.ts - row.ts
      }
      if diff <= t.window_ms {
        match join_eval_on(t, row, other) {
          Ok(true) => {
            row.matched = true
            other.matched = true
            match join_emit(Some(row), Some(other), out) {
              Ok(_) => ()
              Err(e) => return Err(e)
            }
          }
          Ok(false) => ()
          Err(e) => return Err(e)
        }
      }
    }
    bucket.left.push(row)
  } else {
    for other in bucket.left {
      let diff = if row.ts >= other.ts {
        row.ts - other.ts
      } else {
        other.ts - row.ts
      }
      if diff <= t.window_ms {
        match join_eval_on(t, other, row) {
          Ok(true) => {
            row.matched = true
            other.matched = true
            match join_emit(Some(other), Some(row), out) {
              Ok(_) => ()
              Err(e) => return Err(e)
            }
          }
          Ok(false) => ()
          Err(e) => return Err(e)
        }
      }
    }
    bucket.right.push(row)
  }
  mark_bucket_dirty(state, row.bucket)
  Ok(())
}

///|
/// Feed right-source records (from spec.sources.<right>). Matches against
/// buffered left rows and outer-unmatched right rows may be emitted.
pub fn join_ingest_right(
  t : JoinTransform,
  state : JoinState,
  records : Array[@protocol.Record],
) -> Result[Array[@protocol.Record], String] {
  let out : Array[@protocol.Record] = []
  for r in records {
    let row = match join_row(t, r, false) {
      Ok(row) => row
      Err(e) => return Err("right record: \{e}")
    }
    match join_ingest(t, state, row, false, out) {
      Ok(_) => ()
      Err(e) => return Err(e)
    }
  }
  Ok(out)
}

///|
/// Feed left records (the pipeline's current stream). Matches and
/// outer-unmatched left rows may be emitted.
pub fn join_ingest_left(
  t : JoinTransform,
  state : JoinState,
  records : Array[@protocol.Record],
) -> Result[Array[@protocol.Record], String] {
  let out : Array[@protocol.Record] = []
  for r in records {
    let row = match join_row(t, r, true) {
      Ok(row) => row
      Err(e) => return Err("left record: \{e}")
    }
    match join_ingest(t, state, row, true, out) {
      Ok(_) => ()
      Err(e) => return Err(e)
    }
  }
  Ok(out)
}

///|
/// End of a finite input: flush buffered outer-unmatched rows in bucket-key
/// order and clear the buffers (tombstones are collected as dirty keys).
pub fn join_finish(
  t : JoinTransform,
  state : JoinState,
) -> Result[Array[@protocol.Record], String] {
  let out : Array[@protocol.Record] = []
  let keys = sorted_bucket_keys(state)
  for key in keys {
    match state.buckets.get(key) {
      None => ()
      Some(b) => {
        if join_wants_left_unmatched(t.how) {
          for row in b.left {
            if !row.matched {
              match join_emit(Some(row), None, out) {
                Ok(_) => ()
                Err(e) => return Err(e)
              }
            }
          }
        }
        if join_wants_right_unmatched(t.how) {
          for row in b.right {
            if !row.matched {
              match join_emit(None, Some(row), out) {
                Ok(_) => ()
                Err(e) => return Err(e)
              }
            }
          }
        }
        mark_bucket_dirty(state, key)
      }
    }
  }
  state.buckets = {}
  Ok(out)
}

///|
/// Feed both sides of one round in event-time order. Round-level batching must
/// not make an early left event look late merely because its right batch was
/// ingested first: parse every row first (so a bad row mutates no state), then
/// merge by event time with a deterministic left-before-right tie break.
pub fn join_ingest_both(
  t : JoinTransform,
  state : JoinState,
  left_records : Array[@protocol.Record],
  right_records : Array[@protocol.Record],
) -> Result[Array[@protocol.Record], String] {
  let events : Array[(Bool, JoinRow)] = []
  for r in left_records {
    let row = match join_row(t, r, true) {
      Ok(row) => row
      Err(e) => return Err("left record: \{e}")
    }
    events.push((true, row))
  }
  for r in right_records {
    let row = match join_row(t, r, false) {
      Ok(row) => row
      Err(e) => return Err("right record: \{e}")
    }
    events.push((false, row))
  }
  events.sort_by(fn(a, b) {
    let (a_left, ra) = a
    let (b_left, rb) = b
    if ra.ts < rb.ts {
      -1
    } else if ra.ts > rb.ts {
      1
    } else if a_left == b_left {
      0
    } else if a_left {
      -1
    } else {
      1
    }
  })
  let out : Array[@protocol.Record] = []
  for _, pair in events {
    let (is_left, row) = pair
    match join_ingest(t, state, row, is_left, out) {
      Ok(_) => ()
      Err(e) => return Err(e)
    }
  }
  Ok(out)
}

// ---- durable state (state topic, host-reserved keys) ---------------------

///|
pub const JOIN_STATE_ROOT : String = "__moonflux_host__/join/"

///|
pub fn join_state_prefix(pipeline : String, node_index : Int32) -> String {
  "\{JOIN_STATE_ROOT}\{pipeline}/\{node_index}/"
}

///|
fn json_i64(v : Json, what : String) -> Result[Int64, String] {
  match v {
    Number(n, ..) => {
      let i = n.to_int64()
      if i.to_double() == n {
        Ok(i)
      } else {
        Err("\{what} must be an integer")
      }
    }
    _ => Err("\{what} must be a number")
  }
}

///|
fn join_row_to_json(row : JoinRow) -> Json {
  let headers : Array[Json] = []
  for pair in row.record.headers {
    let (k, v) = pair
    headers.push(
      Json::array([
        Json::string(@mbel_builtin.encode64_bytes(k)),
        Json::string(@mbel_builtin.encode64_bytes(v)),
      ]),
    )
  }
  let m : Map[String, Json] = {}
  m["ts"] = Json::number(row.ts.to_double())
  m["matched"] = Json::boolean(row.matched)
  m["key"] = Json::string(@mbel_builtin.encode64_bytes(row.record.key))
  m["timestamp"] = Json::number(row.record.timestamp.to_double())
  m["headers"] = Json::array(headers)
  m["value"] = Json::string(@mbel_builtin.encode64_bytes(row.record.value))
  Json::object(m)
}

///|
fn join_decode_bytes(text : String, what : String) -> Result[Bytes, String] {
  match
    (Ok(@mbel_builtin.decode64_bytes(text)) catch {
      @evaluator.EvalErr(msg) => Err("\{what}: \{msg}")
    }) {
    Ok(bytes) => Ok(bytes)
    Err(e) => Err(e)
  }
}

///|
fn join_row_from_json(v : Json, bucket : String) -> Result[JoinRow, String] {
  let obj = match v {
    Object(obj) => obj
    _ => return Err("state join row must be an object")
  }
  let ts = match obj.get("ts") {
    Some(v) =>
      match json_i64(v, "row.ts") {
        Ok(n) => n
        Err(e) => return Err(e)
      }
    None => return Err("state join row is missing ts")
  }
  let matched = match obj.get("matched") {
    Some(True) => true
    Some(False) => false
    _ => return Err("state join row is missing matched")
  }
  let key_bytes = match obj.get("key") {
    Some(String(s)) =>
      match join_decode_bytes(s, "row.key") {
        Ok(b) => b
        Err(e) => return Err(e)
      }
    _ => return Err("state join row is missing key")
  }
  let timestamp = match obj.get("timestamp") {
    Some(v) =>
      match json_i64(v, "row.timestamp") {
        Ok(n) => n
        Err(e) => return Err(e)
      }
    None => return Err("state join row is missing timestamp")
  }
  let value_bytes = match obj.get("value") {
    Some(String(s)) =>
      match join_decode_bytes(s, "row.value") {
        Ok(b) => b
        Err(e) => return Err(e)
      }
    _ => return Err("state join row is missing value")
  }
  let value_text = @utf8.decode_lossy(value_bytes[0:value_bytes.length()])
  let parsed = match (Ok(@json.parse(value_text)) catch { e => Err(e) }) {
    Ok(json) => json
    Err(e) => return Err("state join row value is not JSON: \{e}")
  }
  let payload_obj = match parsed {
    Object(obj) => obj
    _ => return Err("state join row value must be a JSON object")
  }
  let header_json = match obj.get("headers") {
    Some(Array(items)) => items
    _ => return Err("state join row is missing headers array")
  }
  let headers : Array[(Bytes, Bytes)] = []
  for item in header_json {
    let pair = match item {
      Array(pair) => pair
      _ => return Err("state join row header must be an array pair")
    }
    if pair.length() != 2 {
      return Err("state join row header must have two entries")
    }
    let hk = match pair[0] {
      String(s) =>
        match join_decode_bytes(s, "header name") {
          Ok(b) => b
          Err(e) => return Err(e)
        }
      _ => return Err("state join row header name must be a string")
    }
    let hv = match pair[1] {
      String(s) =>
        match join_decode_bytes(s, "header value") {
          Ok(b) => b
          Err(e) => return Err(e)
        }
      _ => return Err("state join row header value must be a string")
    }
    headers.push((hk, hv))
  }
  Ok(JoinRow::{
    ts,
    payload: @mbel_builtin.json_to_value(Json::object(payload_obj)),
    record: @protocol.Record::{
      timestamp,
      key: key_bytes,
      value: value_bytes,
      headers,
    },
    matched,
    bucket,
  })
}

///|
fn join_rows_from_json(
  v : Json,
  bucket : String,
) -> Result[Array[JoinRow], String] {
  let items = match v {
    Array(items) => items
    _ => return Err("state join rows must be an array")
  }
  let out : Array[JoinRow] = []
  for item in items {
    match join_row_from_json(item, bucket) {
      Ok(row) => out.push(row)
      Err(e) => return Err(e)
    }
  }
  Ok(out)
}

///|
fn join_bucket_to_json(jt : JoinTransform, b : JoinBucket) -> Json {
  let left : Array[Json] = []
  for row in b.left {
    left.push(join_row_to_json(row))
  }
  let right : Array[Json] = []
  for row in b.right {
    right.push(join_row_to_json(row))
  }
  let m : Map[String, Json] = {}
  m["v"] = Json::number(1.0)
  m["sig"] = Json::string(jt.signature)
  m["left"] = Json::array(left)
  m["right"] = Json::array(right)
  Json::object(m)
}

///|
/// Restore a join's state from the state view entries under its prefix. The
/// state topic is the truth; entries are already the compacted view.
pub fn join_restore(
  jt : JoinTransform,
  js : JoinState,
  pipeline : String,
  node_index : Int32,
  entries : Array[(String, Bytes)],
) -> Result[Unit, String] {
  let prefix = join_state_prefix(pipeline, node_index)
  let buckets : Map[String, JoinBucket] = {}
  let mut watermark = 0L
  let mut has_watermark = false
  for entry in entries {
    let (state_key, value) = entry
    if !state_key.has_prefix(prefix) {
      continue
    }
    if value.length() == 0 {
      continue
    }
    let suffix = state_key[prefix.length():state_key.length()].to_owned()
    let text = @utf8.decode_lossy(value[0:value.length()])
    let parsed = match (Ok(@json.parse(text)) catch { e => Err(e) }) {
      Ok(json) => json
      Err(e) => return Err("join state is not JSON: \{e}")
    }
    let obj = match parsed {
      Object(obj) => obj
      _ => return Err("join state envelope must be a JSON object")
    }
    match obj.get("v") {
      Some(Number(n, ..)) if n == 1.0 => ()
      _ => return Err("unknown join state version")
    }
    match obj.get("sig") {
      Some(String(sig)) =>
        if sig != jt.signature {
          return Err(
            "join state was written for a different configuration; use a new state topic or clear the old state",
          )
        }
      _ => return Err("join state has no configuration signature")
    }
    if suffix == "wm" {
      has_watermark = match obj.get("has") {
        Some(True) => true
        Some(False) => false
        _ => return Err("join state wm is missing hasWatermark")
      }
      watermark = match obj.get("watermark") {
        Some(v) =>
          match json_i64(v, "join state watermark") {
            Ok(n) => n
            Err(e) => return Err(e)
          }
        None => return Err("join state wm is missing watermark")
      }
    } else if suffix.has_prefix("buf/") {
      let b64 = suffix[4:suffix.length()].to_owned()
      let bucket_key = match
        (Ok(@mbel_builtin.decode64(b64)) catch {
          @evaluator.EvalErr(msg) => Err("join state bucket key: \{msg}")
        }) {
        Ok(key) => key
        Err(e) => return Err(e)
      }
      let left = match obj.get("left") {
        Some(v) =>
          match join_rows_from_json(v, bucket_key) {
            Ok(rows) => rows
            Err(e) => return Err(e)
          }
        None => return Err("join state bucket is missing left")
      }
      let right = match obj.get("right") {
        Some(v) =>
          match join_rows_from_json(v, bucket_key) {
            Ok(rows) => rows
            Err(e) => return Err(e)
          }
        None => return Err("join state bucket is missing right")
      }
      buckets[bucket_key] = JoinBucket::{ left, right, }
    } else {
      return Err("unknown join state key suffix '\{suffix}'")
    }
  }
  js.buckets = buckets
  js.watermark = watermark
  js.has_watermark = has_watermark
  js.dirty_wm = false
  js.dirty_keys = []
  Ok(())
}

///|
/// Serialize the dirty part of a join's state as host-reserved state entries.
/// Empty buckets become tombstones (empty bytes); oversize values are refused
/// before anything is committed.
pub fn join_collect_updates(
  jt : JoinTransform,
  js : JoinState,
  pipeline : String,
  node_index : Int32,
) -> Result[Array[(String, Bytes)], String] {
  let prefix = join_state_prefix(pipeline, node_index)
  let out : Array[(String, Bytes)] = []
  if js.dirty_wm {
    let m : Map[String, Json] = {}
    m["v"] = Json::number(1.0)
    m["sig"] = Json::string(jt.signature)
    m["watermark"] = Json::number(js.watermark.to_double())
    m["has"] = Json::boolean(js.has_watermark)
    let value = @utf8.encode(Json::object(m).stringify())
    if value.length() > @protocol.MAX_RECORD_BYTES {
      return Err(
        "join state watermark exceeds the \{@protocol.MAX_RECORD_BYTES}-byte state record limit",
      )
    }
    out.push((prefix + "wm", value))
  }
  let keys = js.dirty_keys.copy()
  for key in keys {
    let entry_key = prefix +
      "buf/" +
      @mbel_builtin.encode64_bytes(@utf8.encode(key))
    if entry_key.length() > @protocol.MAX_RECORD_BYTES {
      return Err(
        "join state key for bucket '\{key}' exceeds the \{@protocol.MAX_RECORD_BYTES}-byte state record limit",
      )
    }
    let value : Bytes = match js.buckets.get(key) {
      None => b""
      Some(b) =>
        if b.left.length() == 0 && b.right.length() == 0 {
          b""
        } else {
          @utf8.encode(join_bucket_to_json(jt, b).stringify())
        }
    }
    if value.length() > @protocol.MAX_RECORD_BYTES {
      return Err(
        "join state buffer for bucket '\{key}' (\{value.length()} bytes) exceeds the \{@protocol.MAX_RECORD_BYTES}-byte state record limit; shorten window_ms or partition with left_key/right_key",
      )
    }
    out.push((entry_key, value))
  }
  js.dirty_wm = false
  js.dirty_keys = []
  Ok(out)
}
