// SPDX-License-Identifier: Apache-2.0
// ABI v1 + v3 surface of the consecutive-threshold operator.
//
// Config (through mf_op_init; unknown keys are refused):
//   {"value_field":"cod","time_field":"ts","op":"gt","threshold":300,
//    "bucket_ms":3600000,"consecutive":8,
//    "event_firing":"COD_CONSECUTIVE_EXCEED","event_resolved":"COD_RECOVERED",
//    "firing_status":"FIRING","resolved_status":"RESOLVED",
//    "time_format":"iso8601","late":"reject|drop",
//    "quality_field":"quality","good_quality":["good"]}
//
// One record's value is either one row object or a JSON array of row objects
// (the shape a polling HTTP source returns). The record key is the state key
// (set it with operator-keyfield before this operator).
//
// Semantics: event time is bucketed by bucket_ms. A run counts consecutive
// buckets whose sample exceeds the threshold. A missing bucket (gap > 1), a
// non-exceeding sample, or a bad-quality sample ends the run. On the Nth
// consecutive exceedance the operator emits FIRING once; when the run ends
// after an alert it emits RESOLVED once. A record in an already-seen bucket is
// a duplicate and is ignored; a record in an older bucket is rejected
// (late:"reject", the default) or skipped and counted (late:"drop"; the
// per-key dropped counter is persisted in state as `dropped`).
// State is the durable truth and is encoded with an explicit version.

///|
priv struct ThresholdConfig {
  mut value_field : String
  mut time_field : String
  mut time_format : String
  mut op : String
  mut threshold : Double
  mut bucket_ms : Int64
  mut consecutive : Int64
  mut late : String
  mut quality_field : String
  mut good_quality : Array[String]
  mut event_firing : String
  mut event_resolved : String
  mut firing_status : String
  mut resolved_status : String
}

///|
priv struct ConfigCell {
  mut cfg : ThresholdConfig?
}

///|
let config_cell : ConfigCell = ConfigCell::{ cfg: None, }

///|
fn default_config() -> ThresholdConfig {
  ThresholdConfig::{
    value_field: "",
    time_field: "",
    time_format: "iso8601",
    op: "gt",
    threshold: 0.0,
    bucket_ms: 0L,
    consecutive: 0L,
    late: "reject",
    quality_field: "",
    good_quality: [],
    event_firing: "",
    event_resolved: "",
    firing_status: "FIRING",
    resolved_status: "RESOLVED",
  }
}

///|
fn parse_config(config : Bytes) -> Result[ThresholdConfig, String] {
  let raw = match @sdk.parse_config(config) {
    Ok(raw) => raw
    Err(e) => return Err(e)
  }
  let out = default_config()
  for key in raw.keys() {
    let value = raw.get(key)
    match key {
      "value_field"
      | "time_field"
      | "time_format"
      | "op"
      | "late"
      | "quality_field"
      | "event_firing"
      | "event_resolved"
      | "firing_status"
      | "resolved_status" =>
        match value {
          Some(String(text)) =>
            match key {
              "value_field" => out.value_field = text
              "time_field" => out.time_field = text
              "time_format" => out.time_format = text
              "op" => out.op = text
              "late" => out.late = text
              "quality_field" => out.quality_field = text
              "event_firing" => out.event_firing = text
              "event_resolved" => out.event_resolved = text
              "firing_status" => out.firing_status = text
              _ => out.resolved_status = text
            }
          _ => return Err("\{key} must be a string")
        }
      "threshold" =>
        match value {
          Some(Number(n)) => out.threshold = n
          _ => return Err("threshold must be a number")
        }
      "bucket_ms" | "consecutive" =>
        match value {
          Some(Number(n)) => {
            let i = n.to_int64()
            if i.to_double() != n {
              return Err("\{key} must be an integer")
            }
            if key == "bucket_ms" {
              out.bucket_ms = i
            } else {
              out.consecutive = i
            }
          }
          _ => return Err("\{key} must be a number")
        }
      "good_quality" =>
        match value {
          Some(Array(items)) => {
            let texts : Array[String] = []
            for item in items {
              match item {
                String(text) => texts.push(text)
                _ => return Err("good_quality must be an array of strings")
              }
            }
            out.good_quality = texts
          }
          _ => return Err("good_quality must be an array of strings")
        }
      _ => return Err("unknown config key \{key}")
    }
  }
  if out.value_field.length() == 0 {
    return Err("value_field is required")
  }
  if out.time_field.length() == 0 {
    return Err("time_field is required")
  }
  if out.bucket_ms <= 0L {
    return Err("bucket_ms must be > 0")
  }
  if out.consecutive <= 0L {
    return Err("consecutive must be > 0")
  }
  if out.time_format != "iso8601" && out.time_format != "epoch_ms" {
    return Err("time_format must be iso8601 or epoch_ms")
  }
  if out.op != "gt" && out.op != "ge" && out.op != "lt" && out.op != "le" {
    return Err("op must be gt, ge, lt or le")
  }
  if out.late != "reject" && out.late != "drop" {
    return Err("late must be reject or drop")
  }
  if out.event_firing.length() == 0 || out.event_resolved.length() == 0 {
    return Err("event_firing and event_resolved are required")
  }
  Ok(out)
}

///|
fn active_config() -> Result[ThresholdConfig, String] {
  match config_cell.cfg {
    Some(cfg) => Ok(cfg)
    None => Err("mf_op_init was not called before mf_op_state_apply")
  }
}

///|
/// Output strings are concatenated into JSON without an escaping layer; the
/// operator refuses strings that would make that invalid instead of emitting
/// malformed JSON (fail-closed).
fn json_safe(text : String) -> Bool {
  for c in text {
    if c == '"' || c == '\\' || c.to_int() < 0x20 {
      return false
    }
  }
  true
}

///|
priv struct Row {
  value : Double
  ts_ms : Int64
  valid : Bool
}

///|
fn exceeded(cfg : ThresholdConfig, value : Double) -> Bool {
  match cfg.op {
    "gt" => value > cfg.threshold
    "ge" => value >= cfg.threshold
    "lt" => value < cfg.threshold
    "le" => value <= cfg.threshold
    _ => false
  }
}

///|
fn row_of(cfg : ThresholdConfig, obj : Json) -> Result[Row, String] {
  let value = match obj.value(cfg.value_field) {
    Some(Number(n)) => n
    _ => return Err("row has no numeric \{cfg.value_field}")
  }
  let ts_ms = match obj.value(cfg.time_field) {
    Some(String(text)) if cfg.time_format == "iso8601" =>
      match @sdk.parse_iso8601_ms(text) {
        Ok(ms) => ms
        Err(e) => return Err("row: \{e}")
      }
    Some(Number(n)) if cfg.time_format == "epoch_ms" => n.to_int64()
    _ => return Err("row has no \{cfg.time_field} usable as \{cfg.time_format}")
  }
  if ts_ms < 0L {
    return Err("event time must be non-negative")
  }
  let mut valid = true
  if cfg.quality_field.length() > 0 && cfg.good_quality.length() > 0 {
    match obj.value(cfg.quality_field) {
      Some(String(text)) =>
        if !cfg.good_quality.contains(text) {
          valid = false
        }
      None => ()
      Some(_) => valid = false
    }
  }
  Ok(Row::{ value, ts_ms, valid, })
}

///|
fn rows_of(cfg : ThresholdConfig, value : Bytes) -> Result[Array[Row], String] {
  let text = @utf8.decode_lossy(value[0:value.length()])
  let parsed = match (Ok(@json.parse(text)) catch { e => Err(e) }) {
    Ok(json) => json
    Err(e) => return Err("record value is not JSON: \{e}")
  }
  let out : Array[Row] = []
  let items : Array[Json] = match parsed {
    Array(items) => items
    Object(_) => [parsed]
    _ => return Err("record value must be a JSON object or array of objects")
  }
  for item in items {
    match row_of(cfg, item) {
      Ok(row) => out.push(row)
      Err(e) => return Err(e)
    }
  }
  Ok(out)
}

///|
/// One key's durable run state.
priv struct RunState {
  mut last_bucket : Int64
  mut has_last : Bool
  mut count : Int64
  mut alerted : Bool
  mut anchor_ms : Int64
  mut first_ms : Int64
  mut last_ms : Int64
  mut alerted_count : Int64
  mut dropped : Int64
}

///|
fn new_run_state() -> RunState {
  RunState::{
    last_bucket: 0L,
    has_last: false,
    count: 0L,
    alerted: false,
    anchor_ms: 0L,
    first_ms: 0L,
    last_ms: 0L,
    alerted_count: 0L,
    dropped: 0L,
  }
}

///|
fn parse_int_field(text : String) -> Result[Int64, String] {
  Ok(@string.parse_int64(text)) catch {
    e => Err("\{e}")
  }
}

///|
fn read_state_int(value : String) -> Result[Int64, String] {
  parse_int_field(value)
}

///|
fn parse_state(text : String) -> Result[RunState, String] {
  let st = new_run_state()
  let mut version = ""
  for part in text.split(";") {
    match part.find("=") {
      Some(idx) => {
        let key = part[0:idx].to_owned()
        let value = part[idx + 1:part.length()].to_owned()
        match key {
          "v" => version = value
          "last" => {
            let n = match read_state_int(value) {
              Ok(n) => n
              Err(e) => return Err(e)
            }
            st.last_bucket = n
            st.has_last = true
          }
          "count" =>
            match read_state_int(value) {
              Ok(n) => st.count = n
              Err(e) => return Err(e)
            }
          "alerted" => st.alerted = value == "1"
          "anchor" =>
            match read_state_int(value) {
              Ok(n) => st.anchor_ms = n
              Err(e) => return Err(e)
            }
          "first" =>
            match read_state_int(value) {
              Ok(n) => st.first_ms = n
              Err(e) => return Err(e)
            }
          "last_ts" =>
            match read_state_int(value) {
              Ok(n) => st.last_ms = n
              Err(e) => return Err(e)
            }
          "acount" =>
            match read_state_int(value) {
              Ok(n) => st.alerted_count = n
              Err(e) => return Err(e)
            }
          "dropped" =>
            match read_state_int(value) {
              Ok(n) => st.dropped = n
              Err(e) => return Err(e)
            }
          _ => return Err("unknown state field \{key}")
        }
      }
      None => return Err("malformed state entry")
    }
  }
  if version != "1" && version != "2" {
    return Err("unknown threshold-run state version '\{version}'")
  }
  Ok(st)
}

///|
fn state_text(st : RunState) -> String {
  "v=2;last=\{st.last_bucket};count=\{st.count};alerted=\{if st.alerted { 1 } else { 0 }};anchor=\{st.anchor_ms};first=\{st.first_ms};last_ts=\{st.last_ms};acount=\{st.alerted_count};dropped=\{st.dropped}"
}

///|
fn pad2(n : Int64) -> String {
  if n < 10L {
    "0" + n.to_string()
  } else {
    n.to_string()
  }
}

///|
fn pad3(n : Int64) -> String {
  if n < 10L {
    "00" + n.to_string()
  } else if n < 100L {
    "0" + n.to_string()
  } else {
    n.to_string()
  }
}

///|
fn pad4(n : Int64) -> String {
  if n < 10L {
    "000" + n.to_string()
  } else if n < 100L {
    "00" + n.to_string()
  } else if n < 1000L {
    "0" + n.to_string()
  } else {
    n.to_string()
  }
}

///|
/// Epoch milliseconds -> UTC ISO-8601 (millisecond precision, trailing Z).
/// Pure integer arithmetic; no clock and no timezone database.
fn iso8601_of_ms(ms : Int64) -> String {
  let secs = ms / 1000L
  let millis = ms % 1000L
  let days = secs / 86400L
  let rem = secs % 86400L
  let hour = rem / 3600L
  let minute = rem % 3600L / 60L
  let second = rem % 60L
  let z = days + 719468L
  let era = (if z >= 0L { z } else { z - 146096L }) / 146097L
  let doe = z - era * 146097L
  let yoe = (doe - doe / 1460L + doe / 36524L - doe / 146096L) / 365L
  let y0 = yoe + era * 400L
  let doy = doe - (365L * yoe + yoe / 4L - yoe / 100L)
  let mp = (5L * doy + 2L) / 153L
  let d = doy - (153L * mp + 2L) / 5L + 1L
  let m0 = mp + (if mp < 10L { 3L } else { -9L })
  let y = y0 + (if m0 <= 2L { 1L } else { 0L })
  pad4(y) +
  "-" +
  pad2(m0) +
  "-" +
  pad2(d) +
  "T" +
  pad2(hour) +
  ":" +
  pad2(minute) +
  ":" +
  pad2(second) +
  "." +
  pad3(millis) +
  "Z"
}

///|
fn alert_json(
  cfg : ThresholdConfig,
  event : String,
  status : String,
  point : String,
  alert_id : String,
  value : Double,
  count : Int64,
  first_ms : Int64,
  last_ms : Int64,
) -> String {
  "{\"schema\":\"moonflux.alert.v1\",\"alertId\":\"" +
  alert_id +
  "\",\"type\":\"" +
  event +
  "\",\"status\":\"" +
  status +
  "\",\"point\":\"" +
  point +
  "\",\"metric\":\"COD\",\"value\":" +
  value.to_string() +
  ",\"threshold\":" +
  cfg.threshold.to_string() +
  ",\"count\":" +
  count.to_string() +
  ",\"firstAt\":\"" +
  iso8601_of_ms(first_ms) +
  "\",\"lastAt\":\"" +
  iso8601_of_ms(last_ms) +
  "\"}"
}

///|
fn alert_id_of(point : String, anchor_ms : Int64) -> String {
  point + ":" + anchor_ms.to_string()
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
  // operator verify/describe/list call init with "{}" to prove the ABI loads.
  // A real pipeline always passes the compiled rule config; an unconfigured
  // instance is accepted here and refused by name at mf_op_state_apply.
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
    name: "threshold-run",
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
    name: "threshold-run",
    process: fn(state_in, records) {
      let cfg = match active_config() {
        Ok(cfg) => cfg
        Err(e) => return Err(e)
      }
      if cfg.value_field.length() == 0 ||
        cfg.time_field.length() == 0 ||
        cfg.bucket_ms <= 0L ||
        cfg.consecutive <= 0L ||
        cfg.event_firing.length() == 0 ||
        cfg.event_resolved.length() == 0 {
        return Err(
          "threshold-run is not configured (value_field/time_field/bucket_ms/consecutive/events are required)",
        )
      }
      if !json_safe(cfg.event_firing) ||
        !json_safe(cfg.event_resolved) ||
        !json_safe(cfg.firing_status) ||
        !json_safe(cfg.resolved_status) {
        return Err("event and status names must be JSON-safe text")
      }
      let states : Map[String, RunState] = {}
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
        match parse_state(value) {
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
            "threshold-run needs a key on every record (set it with operator-keyfield)",
          )
        }
        let point = match
          (Ok(@utf8.decode(r.key[0:r.key.length()])) catch { e => Err(e) }) {
          Ok(text) => text
          Err(_) => return Err("record key is not UTF-8 text")
        }
        if !json_safe(point) {
          return Err("record key is not JSON-safe text")
        }
        let rows = match rows_of(cfg, r.value) {
          Ok(rows) => rows
          Err(e) => return Err(e)
        }
        for row in rows {
          let st = match states.get(point) {
            Some(st) => st
            None => {
              let fresh = new_run_state()
              states[point] = fresh
              fresh
            }
          }
          match touched_set.get(point) {
            Some(_) => ()
            None => {
              touched_set[point] = true
              touched.push(point)
            }
          }
          if !row.valid {
            // a bad-quality sample is not evidence of an exceedance; it ends
            // the run (and closes an open alert) instead of being ignored.
            if st.has_last && st.alerted {
              let id = alert_id_of(point, st.anchor_ms)
              out.push(@protocol.Record::{
                timestamp: r.timestamp,
                key: @utf8.encode(id),
                value: @utf8.encode(
                  alert_json(
                    cfg,
                    cfg.event_resolved,
                    cfg.resolved_status,
                    point,
                    id,
                    row.value,
                    st.alerted_count,
                    st.first_ms,
                    st.last_ms,
                  ),
                ),
                headers: r.headers,
              })
            }
            let fresh = new_run_state()
            states[point] = fresh
            continue
          }
          let bucket = row.ts_ms / cfg.bucket_ms
          let is_over = exceeded(cfg, row.value)
          if st.has_last {
            if bucket < st.last_bucket {
              if cfg.late == "drop" {
                st.dropped += 1L
                continue
              }
              return Err(
                "late record for \{point}: bucket \{bucket} is older than \{st.last_bucket} (late=reject)",
              )
            }
            if bucket == st.last_bucket {
              // duplicate sample for an hour already absorbed: old news
              continue
            }
          }
          let gap = !st.has_last || bucket > st.last_bucket + 1L
          if gap {
            if st.has_last && st.alerted {
              let id = alert_id_of(point, st.anchor_ms)
              out.push(@protocol.Record::{
                timestamp: r.timestamp,
                key: @utf8.encode(id),
                value: @utf8.encode(
                  alert_json(
                    cfg,
                    cfg.event_resolved,
                    cfg.resolved_status,
                    point,
                    id,
                    row.value,
                    st.alerted_count,
                    st.first_ms,
                    st.last_ms,
                  ),
                ),
                headers: r.headers,
              })
            }
            st.has_last = true
            st.last_bucket = bucket
            st.alerted = false
            st.alerted_count = 0L
            st.last_ms = row.ts_ms
            if is_over {
              st.count = 1L
              st.anchor_ms = bucket * cfg.bucket_ms
              st.first_ms = row.ts_ms
            } else {
              st.count = 0L
              st.anchor_ms = 0L
              st.first_ms = row.ts_ms
            }
          } else if is_over {
            if st.count == 0L {
              st.anchor_ms = bucket * cfg.bucket_ms
              st.first_ms = row.ts_ms
            }
            st.count += 1L
            st.last_ms = row.ts_ms
            st.last_bucket = bucket
          } else {
            if st.alerted {
              let id = alert_id_of(point, st.anchor_ms)
              out.push(@protocol.Record::{
                timestamp: r.timestamp,
                key: @utf8.encode(id),
                value: @utf8.encode(
                  alert_json(
                    cfg,
                    cfg.event_resolved,
                    cfg.resolved_status,
                    point,
                    id,
                    row.value,
                    st.alerted_count,
                    st.first_ms,
                    st.last_ms,
                  ),
                ),
                headers: r.headers,
              })
            }
            st.has_last = true
            st.last_bucket = bucket
            st.count = 0L
            st.alerted = false
            st.alerted_count = 0L
            st.anchor_ms = 0L
            st.first_ms = row.ts_ms
            st.last_ms = row.ts_ms
          }
          if is_over && !st.alerted && st.count >= cfg.consecutive {
            st.alerted = true
            st.alerted_count = st.count
            let id = alert_id_of(point, st.anchor_ms)
            out.push(@protocol.Record::{
              timestamp: r.timestamp,
              key: @utf8.encode(id),
              value: @utf8.encode(
                alert_json(
                  cfg,
                  cfg.event_firing,
                  cfg.firing_status,
                  point,
                  id,
                  row.value,
                  st.count,
                  st.first_ms,
                  st.last_ms,
                ),
              ),
              headers: r.headers,
            })
          }
          states[point] = st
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
