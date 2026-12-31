// SPDX-License-Identifier: Apache-2.0
// Durable scheduler bookkeeping for one scheduled task, under
// `<data_dir>/schedules/<task>.json`.
//
// Why a file rather than runner memory: "at most once per matching minute"
// must survive a runner restart inside that minute, and the operator-visible
// counters (skipped / missed / failed / timeouts) plus a queued run's pending
// flag must survive a crash too. The runner is the only writer. Corrupt state
// fails loudly: silently resetting it would duplicate a fire or hide misses.

///|
struct ScheduleState {
  /// Last UTC minute the runner observed while scheduling this task. Used to
  /// count matching minutes missed while the runner was down.
  mut last_seen_minute : Int64?
  /// Last UTC minute in which a matching fire was handled (started, skipped,
  /// queued, or blocked by another runner's lock). Restart-safe dedupe.
  mut last_minute : Int64?
  /// `overlap:"queue"`: a fire was requested while a run was active; start
  /// one run as soon as the active one exits.
  mut pending : Bool
  mut skipped : Int64
  mut missed : Int64
  mut failed : Int64
  mut timeouts : Int64
  mut last_exit_code : Int64?
  mut last_fire_ms : Int64?
}

///|
fn sched_state_path(data_dir : String, task : String) -> String {
  "\{data_dir}/schedules/\{task}.json"
}

///|
fn new_schedule_state() -> ScheduleState {
  ScheduleState::{
    last_seen_minute: None,
    last_minute: None,
    pending: false,
    skipped: 0L,
    missed: 0L,
    failed: 0L,
    timeouts: 0L,
    last_exit_code: None,
    last_fire_ms: None,
  }
}

///|
fn schedule_state_opt_minute(
  doc : Json,
  key : String,
) -> Result[Int64?, String] {
  match doc.value(key) {
    None => Ok(None)
    Some(Number(n)) => Ok(Some(n.to_int64()))
    Some(_) => Err("\{key} must be a number")
  }
}

///|
fn schedule_state_count(doc : Json, key : String) -> Result[Int64, String] {
  match doc.value(key) {
    None => Ok(0L)
    Some(Number(n)) if n >= 0.0 => Ok(n.to_int64())
    Some(_) => Err("\{key} must be a non-negative number")
  }
}

///|
fn load_schedule_state(
  data_dir : String,
  task : String,
) -> Result[ScheduleState, String] {
  let path = sched_state_path(data_dir, task)
  match @fs.exists(path) {
    Ok(false) => return Ok(new_schedule_state())
    Ok(true) => ()
    Err(e) => return Err("stat \{path}: \{e}")
  }
  let text = match @fs.read_file(path) {
    Ok(bytes) => @utf8.decode_lossy(bytes[0:bytes.length()])
    Err(e) => return Err("read schedule state \{path}: \{e}")
  }
  let doc = @json.parse(text[0:text.length()]) catch {
    e => return Err("corrupt schedule state \{path}: \{e}")
  }
  match doc.value("v") {
    Some(Number(n)) if n.to_int64() == 1L => ()
    _ => return Err("corrupt schedule state \{path}: unsupported version")
  }
  let last_seen = match schedule_state_opt_minute(doc, "last_seen_minute") {
    Ok(v) => v
    Err(e) => return Err("corrupt schedule state \{path}: \{e}")
  }
  let last_minute = match schedule_state_opt_minute(doc, "last_minute") {
    Ok(v) => v
    Err(e) => return Err("corrupt schedule state \{path}: \{e}")
  }
  let last_exit = match schedule_state_opt_minute(doc, "last_exit_code") {
    Ok(v) => v
    Err(e) => return Err("corrupt schedule state \{path}: \{e}")
  }
  let last_fire = match schedule_state_opt_minute(doc, "last_fire_ms") {
    Ok(v) => v
    Err(e) => return Err("corrupt schedule state \{path}: \{e}")
  }
  let pending = match doc.value("pending") {
    None => false
    Some(True) => true
    Some(False) => false
    Some(_) =>
      return Err("corrupt schedule state \{path}: pending must be a boolean")
  }
  let skipped = match schedule_state_count(doc, "skipped") {
    Ok(v) => v
    Err(e) => return Err("corrupt schedule state \{path}: \{e}")
  }
  let missed = match schedule_state_count(doc, "missed") {
    Ok(v) => v
    Err(e) => return Err("corrupt schedule state \{path}: \{e}")
  }
  let failed = match schedule_state_count(doc, "failed") {
    Ok(v) => v
    Err(e) => return Err("corrupt schedule state \{path}: \{e}")
  }
  let timeouts = match schedule_state_count(doc, "timeouts") {
    Ok(v) => v
    Err(e) => return Err("corrupt schedule state \{path}: \{e}")
  }
  Ok(ScheduleState::{
    last_seen_minute: last_seen,
    last_minute,
    pending,
    skipped,
    missed,
    failed,
    timeouts,
    last_exit_code: last_exit,
    last_fire_ms: last_fire,
  })
}

///|
fn save_schedule_state(
  data_dir : String,
  task : String,
  st : ScheduleState,
) -> Result[Unit, String] {
  match @fs.mkdirs("\{data_dir}/schedules") {
    Ok(_) => ()
    Err(e) => return Err("mkdir \{data_dir}/schedules: \{e}")
  }
  let doc : Map[String, Json] = {}
  doc["v"] = Json::number(1.0)
  match st.last_seen_minute {
    Some(v) => doc["last_seen_minute"] = Json::number(v.to_double())
    None => ()
  }
  match st.last_minute {
    Some(v) => doc["last_minute"] = Json::number(v.to_double())
    None => ()
  }
  doc["pending"] = Json::boolean(st.pending)
  doc["skipped"] = Json::number(st.skipped.to_double())
  doc["missed"] = Json::number(st.missed.to_double())
  doc["failed"] = Json::number(st.failed.to_double())
  doc["timeouts"] = Json::number(st.timeouts.to_double())
  match st.last_exit_code {
    Some(v) => doc["last_exit_code"] = Json::number(v.to_double())
    None => ()
  }
  match st.last_fire_ms {
    Some(v) => doc["last_fire_ms"] = Json::number(v.to_double())
    None => ()
  }
  let path = sched_state_path(data_dir, task)
  let tmp = "\{path}.tmp"
  let text = Json::object(doc).stringify(indent=2)
  match @fs.write_file(tmp, @utf8.encode(text[0:text.length()])) {
    Ok(_) => ()
    Err(e) => return Err("write \{tmp}: \{e}")
  }
  match @fs.rename(tmp, path) {
    Ok(_) => Ok(())
    Err(e) => Err("rename \{tmp} -> \{path}: \{e}")
  }
}
