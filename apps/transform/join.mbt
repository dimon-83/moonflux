// SPDX-License-Identifier: Apache-2.0
// Windowed two-input join (M2). The left side is the current record stream;
// the right side is a named extra source (`spec.sources.<name>`). Both sides
// must be JSON objects. Event time is the protocol timestamp unless a side
// declares a time field; pairs match when |left.ts - right.ts| <= window_ms
// and the optional `on` expression is true. Matches are emitted when both
// events become known; unmatched outer rows are emitted when the watermark
// (max event time seen) passes their window, or at finish for finite inputs.
// There is no clock and no timer. State lives in memory for one pipeline run
// (the sources themselves restart per spec on the next run).

///|
pub struct JoinTransform {
  right : String
  how : String
  on : Transform?
  window_ms : Int64
  left_time_field : String?
  right_time_field : String?
  time_format : String
}

///|
pub struct JoinRow {
  ts : Int64
  payload : @ast.Value
  record : @protocol.Record
  mut matched : Bool
}

///|
pub struct JoinState {
  mut left : Array[JoinRow]
  mut right : Array[JoinRow]
  mut watermark : Int64
  mut has_watermark : Bool
}

///|
pub fn new_join_state() -> JoinState {
  JoinState::{ left: [], right: [], watermark: 0L, has_watermark: false, }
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
pub fn compile_join(
  right : String,
  how : String,
  on : String?,
  window_ms : Int64,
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
  Ok(JoinTransform::{
    right,
    how,
    on: on_t,
    window_ms,
    left_time_field,
    right_time_field,
    time_format,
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
  Ok(JoinRow::{
    ts,
    payload: @mbel_builtin.json_to_value(Json::object(obj)),
    record,
    matched: false,
  })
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
  let keep_left : Array[JoinRow] = []
  for row in state.left {
    if row.ts + t.window_ms < wm {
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
  state.left = keep_left
  let keep_right : Array[JoinRow] = []
  for row in state.right {
    if row.ts + t.window_ms < wm {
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
  state.right = keep_right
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
  }
  match join_expire(t, state, out) {
    Ok(_) => ()
    Err(e) => return Err(e)
  }
  if is_left {
    for other in state.right {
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
    state.left.push(row)
  } else {
    for other in state.left {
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
    state.right.push(row)
  }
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
/// End of a finite input: flush buffered outer-unmatched rows in insertion
/// order (all buffered left first, then right) and clear the buffers.
pub fn join_finish(
  t : JoinTransform,
  state : JoinState,
) -> Result[Array[@protocol.Record], String] {
  let out : Array[@protocol.Record] = []
  if join_wants_left_unmatched(t.how) {
    for row in state.left {
      if !row.matched {
        match join_emit(Some(row), None, out) {
          Ok(_) => ()
          Err(e) => return Err(e)
        }
      }
    }
  }
  if join_wants_right_unmatched(t.how) {
    for row in state.right {
      if !row.matched {
        match join_emit(None, Some(row), out) {
          Ok(_) => ()
          Err(e) => return Err(e)
        }
      }
    }
  }
  state.left = []
  state.right = []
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
