// SPDX-License-Identifier: Apache-2.0
// ABI v1 + v3 surface of the generic windowed top-N operator (std.topn).
//
// Config (through mf_op_init; unknown keys are refused):
//   {"label_field":"customer","score_field":"total","n":3,
//    "order":"desc"|"asc","time_field":"ts",
//    "time_format":"iso8601"|"epoch_ms","window_ms":10000,
//    "late":"reject"|"drop"}
//
//   label_field / score_field / n / time_field / window_ms are required.
//   order defaults to "desc", time_format to "iso8601", late to "reject".
//   n must be an integer in 1..1000; window_ms must be a positive integer;
//   unknown keys and wrong-typed values are refused.
//
// Input: JSON-object records whose value resolves label_field to a JSON string
// or number (the type is preserved in the output), score_field to a number,
// and time_field to an event time. The record key is the group; use
// operator-keyconst for one global ranking. Each incoming record is ONE
// candidate: duplicates of the same label are not aggregated.
//
// Windows are tumbling and data-driven (the same rule as operator-topwords and
// operator-aggregate): a record in a later window closes the current window and
// emits it; nothing closes on a clock, a timer or end-of-input, so the active
// window stays un-emitted until a later-window record arrives. Empty windows
// are not emitted.
//
// Ranking is deterministic: score descending (order="desc") or ascending
// (order="asc"), ties broken by the label's canonical JSON text ascending in
// lexicographic code-unit order (a string label is compared with its JSON
// quotes/escapes, a number label by its canonical numeric text), and further
// ties keep arrival order (a stable insertion sort). Only the top n candidates
// are kept in state. Note that MoonBit's String::compare is shortlex (length
// first), so the tie-break uses String::lexical_compare on purpose: "10" sorts
// before "2" and "aa" before "b", which is what "JSON text ascending" means.
//
// A record whose score field is missing or null contributes no candidate but
// still participates in window progression and late handling. A non-numeric
// score and a missing/null/non-string/non-number label are refused by name.
//
// Late records (a record whose window is older than the active window):
//   late="reject" (default) fails the whole batch by name; nothing is emitted
//                 and no state is written (fail-closed);
//   late="drop"   skips the row and increments a cumulative per-group
//                 late_dropped counter, reported on every emitted window.
//
// Output: one record per closed non-empty window, key `<group>@<window_start>`,
// value:
//   {"window_start":W,"window_end":E,"group":"G",
//    "top":[{"rank":1,"label":...,"score":...},...],
//    "late_dropped":N}
// (`late_dropped` is present only with late="drop").
//
// State is keyed by the group, carries a version and a configuration
// signature, and is refused by name when it was written for another config:
//   {"v":1,"sig":"...","window_start":W,
//    "candidates":[{"label":...,"score":...},...],"late_dropped":N}
// The state is text because the host treats it as opaque bytes; the guest
// still has no imports, so determinism remains structural.

///|
priv struct TopnConfig {
  label_field : String
  score_field : String
  n : Int32
  order : String
  time_field : String
  time_format : String
  window_ms : Int64
  late : String
}

///|
priv struct ConfigCell {
  mut cfg : TopnConfig?
}

///|
let config_cell : ConfigCell = ConfigCell::{ cfg: None, }

///|
priv struct Candidate {
  label_json : String
  score : Double
}

///|
priv struct GroupState {
  mut started : Bool
  mut window_start : Int64
  mut candidates : Array[Candidate]
  mut late_dropped : Int64
}

///|
fn new_group_state() -> GroupState {
  GroupState::{
    started: false,
    window_start: 0L,
    candidates: [],
    late_dropped: 0L,
  }
}

///|
fn active_config() -> Result[TopnConfig, String] {
  match config_cell.cfg {
    Some(cfg) => Ok(cfg)
    None => Err("mf_op_init was not called before mf_op_state_apply")
  }
}

///|
/// Checks that every key in `obj` is in `allowed`.
fn check_members(
  obj : Map[String, Json],
  allowed : Array[String],
  what : String,
) -> Result[Unit, String] {
  for key in obj.keys() {
    if !allowed.contains(key) {
      return Err("\{what} has unknown field \{key}")
    }
  }
  Ok(())
}

///|
/// Reads a JSON integer (a number with no fractional part).
fn json_i64(v : Json, what : String) -> Result[Int64, String] {
  match v {
    Number(n, ..) => {
      if !n.is_finite() {
        return Err("\{what} must be an integer")
      }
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
/// Reads a finite JSON number.
fn json_score(v : Json, what : String) -> Result[Double, String] {
  match v {
    Number(n, ..) =>
      if n.is_finite() {
        Ok(n)
      } else {
        Err("\{what} must be a finite number")
      }
    _ => Err("\{what} must be a number")
  }
}

///|
fn parse_config(config : Bytes) -> Result[TopnConfig, String] {
  let raw = match @sdk.parse_config(config) {
    Ok(raw) => raw
    Err(e) => return Err(e)
  }
  let mut label_field = ""
  let mut score_field = ""
  let mut have_n = false
  let mut n = 0
  let mut order = "desc"
  let mut time_field = ""
  let mut time_format = "iso8601"
  let mut have_window = false
  let mut window_ms = 0L
  let mut late = "reject"
  for key in raw.keys() {
    match key {
      "label_field" =>
        match raw.get(key) {
          Some(String(text)) => label_field = text
          _ => return Err("label_field must be a string")
        }
      "score_field" =>
        match raw.get(key) {
          Some(String(text)) => score_field = text
          _ => return Err("score_field must be a string")
        }
      "n" =>
        match raw.get(key) {
          Some(Number(num, ..)) => {
            if !num.is_finite() || num < 1.0 || num > 1000.0 {
              return Err("n must be an integer between 1 and 1000")
            }
            let value = num.to_int()
            if value.to_double() != num {
              return Err("n must be an integer between 1 and 1000")
            }
            n = value
            have_n = true
          }
          _ => return Err("n must be an integer between 1 and 1000")
        }
      "order" =>
        match raw.get(key) {
          Some(String(text)) => order = text
          _ => return Err("order must be desc or asc")
        }
      "time_field" =>
        match raw.get(key) {
          Some(String(text)) => time_field = text
          _ => return Err("time_field must be a string")
        }
      "time_format" =>
        match raw.get(key) {
          Some(String(text)) => time_format = text
          _ => return Err("time_format must be iso8601 or epoch_ms")
        }
      "window_ms" =>
        match raw.get(key) {
          Some(Number(num, ..)) => {
            if !num.is_finite() || num <= 0.0 {
              return Err("window_ms must be a positive integer")
            }
            let value = num.to_int64()
            if value.to_double() != num || value <= 0L {
              return Err("window_ms must be a positive integer")
            }
            window_ms = value
            have_window = true
          }
          _ => return Err("window_ms must be a positive integer")
        }
      "late" =>
        match raw.get(key) {
          Some(String(text)) => late = text
          _ => return Err("late must be reject or drop")
        }
      _ => return Err("unknown config key \{key}")
    }
  }
  if label_field.length() == 0 {
    return Err("label_field is required and must not be empty")
  }
  if score_field.length() == 0 {
    return Err("score_field is required and must not be empty")
  }
  if time_field.length() == 0 {
    return Err("time_field is required and must not be empty")
  }
  if !have_n {
    return Err("n is required (an integer between 1 and 1000)")
  }
  if !have_window {
    return Err("window_ms is required and must be a positive integer")
  }
  if order != "desc" && order != "asc" {
    return Err("order must be desc or asc")
  }
  if time_format != "iso8601" && time_format != "epoch_ms" {
    return Err("time_format must be iso8601 or epoch_ms")
  }
  if late != "reject" && late != "drop" {
    return Err("late must be reject or drop")
  }
  Ok(TopnConfig::{
    label_field,
    score_field,
    n,
    order,
    time_field,
    time_format,
    window_ms,
    late,
  })
}

///|
/// The state configuration signature: every semantic config value, with
/// numbers as exact decimal text so two different window lengths cannot
/// collide through a rounded double.
fn config_sig(cfg : TopnConfig) -> String {
  let items : Array[Json] = [
    Json::string("std.topn/1"),
    Json::string(cfg.label_field),
    Json::string(cfg.score_field),
    Json::string(cfg.n.to_string()),
    Json::string(cfg.order),
    Json::string(cfg.time_field),
    Json::string(cfg.time_format),
    Json::string(cfg.window_ms.to_string()),
    Json::string(cfg.late),
  ]
  Json::array(items).stringify()
}

///|
/// Canonical JSON text of a label: strings keep their JSON quoting/escaping and
/// numbers keep their numeric type. This is both the output form and the tie
/// breaker, so two runs that rank equal scores agree byte for byte.
fn canonical_label(v : Json) -> Result[String, String] {
  match v {
    String(text) => Ok(Json::string(text).stringify())
    Number(num, ..) =>
      if num.is_finite() {
        Ok(Json::number(num).stringify())
      } else {
        Err("label must be a finite number")
      }
    _ => Err("label must be a JSON string or number")
  }
}

///|
/// Reads event time from an already-parsed record object.
fn event_time(
  cfg : TopnConfig,
  obj : Map[String, Json],
) -> Result[Int64, String] {
  let field = cfg.time_field
  if cfg.time_format == "iso8601" {
    return match obj.get(field) {
      Some(String(text)) =>
        match @sdk.parse_iso8601_ms(text) {
          Ok(ms) => Ok(ms)
          Err(e) => Err("field \{field}: \{e}")
        }
      Some(_) => Err("field \{field} is not ISO-8601 text")
      None => Err("field \{field} is missing")
    }
  }
  match obj.get(field) {
    Some(Number(num, ..)) => {
      if !num.is_finite() {
        return Err("field \{field} is not whole milliseconds")
      }
      let ms = num.to_int64()
      if ms.to_double() != num {
        Err("field \{field} is not whole milliseconds")
      } else {
        Ok(ms)
      }
    }
    Some(_) => Err("field \{field} is not a number")
    None => Err("field \{field} is missing")
  }
}

///|
fn score_of(
  cfg : TopnConfig,
  obj : Map[String, Json],
) -> Result[Double?, String] {
  let field = cfg.score_field
  match obj.get(field) {
    None => Ok(None)
    Some(Null) => Ok(None)
    Some(Number(num, ..)) =>
      if num.is_finite() {
        Ok(Some(num))
      } else {
        Err("score_field \{field} must be a finite number")
      }
    Some(_) => Err("score_field \{field} must be a number")
  }
}

///|
fn label_of(
  cfg : TopnConfig,
  obj : Map[String, Json],
) -> Result[String, String] {
  let field = cfg.label_field
  match obj.get(field) {
    None =>
      Err("label_field \{field} is missing (must be a JSON string or number)")
    Some(Null) => Err("label_field \{field} must be a JSON string or number")
    Some(v) =>
      match canonical_label(v) {
        Ok(text) => Ok(text)
        Err(e) => Err("label_field \{field}: \{e}")
      }
  }
}

///|
/// True when `a` strictly precedes `b` in the ranking order. Equal score AND
/// equal label text returns false, which makes the insertion sort stable: the
/// earlier arrival stays in front (the output tuples are identical anyway).
fn candidate_before(order : String, a : Candidate, b : Candidate) -> Bool {
  if a.score != b.score {
    if order == "asc" {
      a.score < b.score
    } else {
      a.score > b.score
    }
  } else {
    a.label_json.lexical_compare(b.label_json) < 0
  }
}

///|
fn sort_candidates(cands : Array[Candidate], order : String) -> Unit {
  let n = cands.length()
  for i = 1; i < n; i = i + 1 {
    let key = cands[i]
    let mut j = i
    while j > 0 && candidate_before(order, key, cands[j - 1]) {
      cands[j] = cands[j - 1]
      j = j - 1
    }
    cands[j] = key
  }
}

///|
/// Inserts one candidate and keeps only the top `n`, in rank order.
fn add_candidate(
  cands : Array[Candidate],
  cand : Candidate,
  order : String,
  n : Int32,
) -> Unit {
  cands.push(cand)
  let mut i = cands.length() - 1
  while i > 0 && candidate_before(order, cands[i], cands[i - 1]) {
    let prev = cands[i - 1]
    cands[i - 1] = cands[i]
    cands[i] = prev
    i = i - 1
  }
  if cands.length() > n {
    let _ = cands.pop()
  }
}

///|
fn render_top(cands : Array[Candidate]) -> String {
  let sb = StringBuilder()
  sb.write_string("[")
  for i, c in cands {
    if i > 0 {
      sb.write_string(",")
    }
    sb.write_string("{\"rank\":")
    sb.write_string((i + 1).to_string())
    sb.write_string(",\"label\":")
    sb.write_string(c.label_json)
    sb.write_string(",\"score\":")
    sb.write_string(Json::number(c.score).stringify())
    sb.write_string("}")
  }
  sb.write_string("]")
  sb.to_string()
}

///|
fn emit_window(
  cfg : TopnConfig,
  group : String,
  gs : GroupState,
  r : @protocol.Record,
  out : Array[@protocol.Record],
) -> Unit {
  let sb = StringBuilder()
  sb.write_string("{\"window_start\":")
  sb.write_string(gs.window_start.to_string())
  sb.write_string(",\"window_end\":")
  sb.write_string((gs.window_start + cfg.window_ms).to_string())
  sb.write_string(",\"group\":")
  sb.write_string(Json::string(group).stringify())
  sb.write_string(",\"top\":")
  sb.write_string(render_top(gs.candidates))
  if cfg.late == "drop" {
    sb.write_string(",\"late_dropped\":")
    sb.write_string(gs.late_dropped.to_string())
  }
  sb.write_string("}")
  let key = "\{group}@\{gs.window_start}"
  out.push(@protocol.Record::{
    timestamp: r.timestamp,
    key: @utf8.encode(key),
    value: @utf8.encode(sb.to_string()),
    headers: r.headers,
  })
}

///|
fn state_text(cfg : TopnConfig, gs : GroupState) -> String {
  let sb = StringBuilder()
  sb.write_string("{\"v\":1,\"sig\":")
  sb.write_string(Json::string(config_sig(cfg)).stringify())
  sb.write_string(",\"window_start\":")
  sb.write_string(gs.window_start.to_string())
  sb.write_string(",\"candidates\":[")
  for i, c in gs.candidates {
    if i > 0 {
      sb.write_string(",")
    }
    sb.write_string("{\"label\":")
    sb.write_string(c.label_json)
    sb.write_string(",\"score\":")
    sb.write_string(Json::number(c.score).stringify())
    sb.write_string("}")
  }
  sb.write_string("],\"late_dropped\":")
  sb.write_string(gs.late_dropped.to_string())
  sb.write_string("}")
  sb.to_string()
}

///|
fn parse_state(cfg : TopnConfig, text : String) -> Result[GroupState, String] {
  let parsed = match (Ok(@json.parse(text)) catch { e => Err(e) }) {
    Ok(json) => json
    Err(e) => return Err("topn state is not JSON: \{e}")
  }
  let obj = match parsed {
    Object(obj) => obj
    _ => return Err("topn state envelope must be a JSON object")
  }
  match
    check_members(
      obj,
      ["v", "sig", "window_start", "candidates", "late_dropped"],
      "topn state",
    ) {
    Ok(_) => ()
    Err(e) => return Err(e)
  }
  let version = match obj.get("v") {
    Some(v) =>
      match json_i64(v, "topn state version") {
        Ok(v) => v
        Err(e) => return Err(e)
      }
    None => return Err("topn state has no version")
  }
  if version != 1L {
    return Err("unknown topn state version \{version}")
  }
  let sig = match obj.get("sig") {
    Some(String(text)) => text
    _ => return Err("topn state has no configuration signature")
  }
  if sig != config_sig(cfg) {
    return Err(
      "topn state was written for a different configuration; use a new state topic or clear the old state",
    )
  }
  let window_start = match obj.get("window_start") {
    Some(v) =>
      match json_i64(v, "topn state window_start") {
        Ok(v) => v
        Err(e) => return Err(e)
      }
    None => return Err("topn state has no window_start")
  }
  if window_start < 0L {
    return Err("topn state window_start must be non-negative")
  }
  if window_start % cfg.window_ms != 0L {
    return Err(
      "topn state window_start \{window_start} is not aligned to window_ms \{cfg.window_ms}",
    )
  }
  if window_start > 9223372036854775807L - cfg.window_ms {
    return Err("topn state window_end overflows")
  }
  let raw_candidates = match obj.get("candidates") {
    Some(Array(items)) => items
    _ => return Err("topn state has no candidates array")
  }
  if raw_candidates.length() > cfg.n.to_int() {
    return Err(
      "topn state holds \{raw_candidates.length()} candidates, config n is \{cfg.n}",
    )
  }
  let cands : Array[Candidate] = []
  for item in raw_candidates {
    let cobj = match item {
      Object(obj) => obj
      _ => return Err("topn state candidate must be an object")
    }
    match check_members(cobj, ["label", "score"], "topn state candidate") {
      Ok(_) => ()
      Err(e) => return Err(e)
    }
    let label_json = match cobj.get("label") {
      Some(v) =>
        match canonical_label(v) {
          Ok(text) => text
          Err(e) => return Err("topn state candidate: \{e}")
        }
      None => return Err("topn state candidate has no label")
    }
    let score = match cobj.get("score") {
      Some(v) =>
        match json_score(v, "topn state candidate score") {
          Ok(n) => n
          Err(e) => return Err(e)
        }
      None => return Err("topn state candidate has no score")
    }
    cands.push(Candidate::{ label_json, score, })
  }
  sort_candidates(cands, cfg.order)
  let late_dropped = match obj.get("late_dropped") {
    Some(v) =>
      match json_i64(v, "topn state late_dropped") {
        Ok(n) =>
          if n < 0L {
            return Err("topn state late_dropped must be non-negative")
          } else {
            n
          }
        Err(e) => return Err(e)
      }
    None => return Err("topn state has no late_dropped")
  }
  Ok(GroupState::{
    started: true,
    window_start,
    candidates: cands,
    late_dropped,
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
    name: "topn",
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
  let topn = @sdk.GuestStatefulOperator::{
    name: "topn",
    process: fn(state_in, records) {
      let cfg = match active_config() {
        Ok(cfg) => cfg
        Err(e) => return Err(e)
      }
      // An empty batch must not clobber the accumulator: the host can hand
      // over one empty batch when a pull has nothing in it.
      if records.length() == 0 {
        let no_updates : Array[@operator.StateEntry] = []
        let no_out : Array[@protocol.Record] = []
        return Ok((no_updates, no_out))
      }
      let states : Map[String, GroupState] = Map([])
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
          Ok(gs) => states[key] = gs
          Err(e) => return Err("state for \{key}: \{e}")
        }
      }
      let out : Array[@protocol.Record] = []
      let touched : Array[String] = []
      let touched_set : Map[String, Bool] = Map([])
      for r in records {
        if r.key.length() == 0 {
          return Err(
            "topn needs a key on every record (use operator-keyconst for a global ranking)",
          )
        }
        let group = match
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
        let ts = match event_time(cfg, obj) {
          Ok(ts) => ts
          Err(e) => return Err(e)
        }
        if ts < 0L {
          return Err("topn needs non-negative event times (got \{ts})")
        }
        let w = ts / cfg.window_ms * cfg.window_ms
        if w > 9223372036854775807L - cfg.window_ms {
          return Err("window end overflows for event time \{ts}")
        }
        let gs = match states.get(group) {
          Some(gs) => gs
          None => {
            let fresh = new_group_state()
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
        if gs.started {
          if w < gs.window_start {
            if cfg.late == "drop" {
              gs.late_dropped = gs.late_dropped + 1L
              continue
            }
            return Err(
              "late record for \{group}: event time \{ts} belongs to closed window \{w} (current window is \{gs.window_start}, late=reject)",
            )
          }
          if w > gs.window_start {
            // The current window closes here, on the record that leaves it.
            // An empty window is not emitted.
            if gs.candidates.length() > 0 {
              emit_window(cfg, group, gs, r, out)
            }
            gs.window_start = w
            gs.candidates = []
          }
        } else {
          gs.started = true
          gs.window_start = w
        }
        // A missing/null score contributes no candidate, but the record still
        // took part in the window progression above.
        let score = match score_of(cfg, obj) {
          Ok(score) => score
          Err(e) => return Err(e)
        }
        match score {
          None => ()
          Some(score) => {
            let label = match label_of(cfg, obj) {
              Ok(label) => label
              Err(e) => return Err(e)
            }
            add_candidate(
              gs.candidates,
              Candidate::{ label_json: label, score, },
              cfg.order,
              cfg.n,
            )
          }
        }
      }
      let updates : Array[@operator.StateEntry] = []
      for key in touched {
        let gs = states[key]
        updates.push(@operator.StateEntry::{
          key: @utf8.encode(key),
          value: @utf8.encode(state_text(cfg, gs)),
        })
      }
      Ok((updates, out))
    },
  }
  let _ = @sdk.run_stateful(topn, input)
  @sdk.buffered_output()
}

///|
fn main {
  let _ = mf_op_state_abi_version()
}
