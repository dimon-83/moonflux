// SPDX-License-Identifier: Apache-2.0
// Task-level incremental cursors (the runtime half of `source.cursor`).
//
// The spec declares HOW a source interprets a cursor; the VALUE lives here,
// one file per task under `<data_dir>/cursors/<task>.json`. It is written only
// after the batch's sinks have flushed successfully (BatchDelivery.deliver),
// so a crash repeats a batch instead of skipping it — at least once. The new
// value comes from the batch's SOURCE records (before transforms), so a
// transform that drops or renames a field cannot break progress accounting.
//
// Which data dir: the runner passes the worker's data dir to every child; a
// cursor therefore belongs to the worker that runs the task. Moving a cursor
// to another worker is the cluster follow-up (control-plane metadata / state
// topic); in v1 a scheduled task with a cursor stays pinned to its worker.

///|
fn cursors_dir(data_dir : String) -> String {
  "\{data_dir}/cursors"
}

///|
fn cursor_path(data_dir : String, task : String) -> String {
  "\{cursors_dir(data_dir)}/\{task}.json"
}

///|
/// Loads one source's cursor from the task file. A missing file (or a file
/// without this source's entry) yields `initial`. A corrupt file is an error:
/// silently starting over would replay from the beginning behind the
/// operator's back.
fn load_cursor(
  data_dir : String,
  task : String,
  source : String,
  initial : String,
) -> Result[String, String] {
  let path = cursor_path(data_dir, task)
  match @fs.exists(path) {
    Ok(false) => return Ok(initial)
    Ok(true) => ()
    Err(e) => return Err("stat \{path}: \{e}")
  }
  let text = match @fs.read_file(path) {
    Ok(bytes) => @utf8.decode_lossy(bytes[0:bytes.length()])
    Err(e) => return Err("read cursor \{path}: \{e}")
  }
  let doc = @json.parse(text[0:text.length()]) catch {
    e => return Err("corrupt cursor file \{path}: \{e}")
  }
  match doc.value("v") {
    Some(Number(n)) if n.to_int64() == 1L => ()
    _ => return Err("corrupt cursor file \{path}: unsupported version")
  }
  match doc.value("cursors") {
    Some(Object(map)) =>
      match map.get(source) {
        None => Ok(initial)
        Some(String(v)) => Ok(v)
        Some(_) =>
          Err(
            "corrupt cursor file \{path}: cursor for \{source} is not a string",
          )
      }
    _ => Err("corrupt cursor file \{path}: missing cursors object")
  }
}

///|
/// Stores one source's cursor atomically (temp + rename), preserving the
/// entries of the other sources in the same task file.
fn save_cursor(
  data_dir : String,
  task : String,
  source : String,
  value : String,
) -> Result[Unit, String] {
  let dir = cursors_dir(data_dir)
  match @fs.mkdirs(dir) {
    Ok(_) => ()
    Err(e) => return Err("mkdir \{dir}: \{e}")
  }
  let path = cursor_path(data_dir, task)
  let entries : Map[String, Json] = {}
  match @fs.exists(path) {
    Ok(true) => {
      let text = match @fs.read_file(path) {
        Ok(bytes) => @utf8.decode_lossy(bytes[0:bytes.length()])
        Err(e) => return Err("read cursor \{path}: \{e}")
      }
      let doc = @json.parse(text[0:text.length()]) catch {
        e => return Err("corrupt cursor file \{path}: \{e}")
      }
      match doc.value("v") {
        Some(Number(n)) if n.to_int64() == 1L => ()
        _ => return Err("corrupt cursor file \{path}: unsupported version")
      }
      match doc.value("cursors") {
        Some(Object(map)) =>
          for pair in map {
            let (k, v) = pair
            entries[k] = v
          }
        _ => return Err("corrupt cursor file \{path}: missing cursors object")
      }
    }
    _ => ()
  }
  entries[source] = Json::string(value)
  let root : Map[String, Json] = {}
  root["v"] = Json::number(1.0)
  root["cursors"] = Json::object(entries)
  let text = Json::object(root).stringify(indent=2)
  let tmp = "\{path}.tmp"
  match @fs.write_file(tmp, @utf8.encode(text[0:text.length()])) {
    Ok(_) => ()
    Err(e) => return Err("write \{tmp}: \{e}")
  }
  match @fs.rename(tmp, path) {
    Ok(_) => Ok(())
    Err(e) => Err("rename \{tmp} -> \{path}: \{e}")
  }
}

///|
/// Replaces the literal `{cursor}` placeholder in a template. Only the exact
/// cursor placeholder is substituted (other braces stay literal, matching
/// the repository's `{identifier}` convention); the value is inserted
/// verbatim, so operators should choose URL-safe cursor values (epoch numbers,
/// ISO-8601 timestamps) when building query strings.
fn substitute_cursor(template : String, value : String) -> String {
  let out = StringBuilder::new()
  let mut rest = template
  while true {
    match rest.find("{cursor}") {
      None => {
        out.write_string(rest)
        break
      }
      Some(at) => {
        out.write_string(rest[0:at].to_owned())
        out.write_string(value)
        // 8 = "{cursor}".length()
        rest = rest[at + 8:rest.length()].to_owned()
      }
    }
  }
  out.to_string()
}

///|
/// Applies a cursor value to an HTTP source's url and header values.
fn http_apply_cursor(
  url : String,
  headers : Array[(String, String)],
  value : String,
) -> (String, Array[(String, String)]) {
  let out_headers : Array[(String, String)] = []
  for pair in headers {
    let (k, v) = pair
    out_headers.push((k, substitute_cursor(v, value)))
  }
  (substitute_cursor(url, value), out_headers)
}

///|
/// Extracts the maximum of `field` from this batch's source records.
/// Only top-level JSON fields are considered. Numbers compare numerically,
/// strings lexicographically; mixing the two in one batch is refused by name.
/// `Ok(None)` means the batch had no records, so nothing advances.
fn cursor_max_field(
  records : Array[@protocol.Record],
  field : String,
) -> Result[String?, String] {
  let mut best : String? = None
  let mut numeric = false
  let mut saw_value = false
  for record in records {
    let text = @utf8.decode_lossy(record.value[0:record.value.length()])
    let doc = @json.parse(text[0:text.length()]) catch {
      e => return Err("cursor field \{field}: source record is not JSON: \{e}")
    }
    let value = match doc.value(field) {
      Some(v) => v
      None =>
        return Err(
          "cursor field \{field}: source record has no such field (cannot advance the cursor)",
        )
    }
    match value {
      String(s) => {
        if saw_value && numeric {
          return Err(
            "cursor field \{field}: mixed string and numeric values in one batch",
          )
        }
        saw_value = true
        numeric = false
        best = match best {
          None => Some(s)
          Some(old) => Some(if s > old { s } else { old })
        }
      }
      Number(n) => {
        if saw_value && !numeric {
          return Err(
            "cursor field \{field}: mixed string and numeric values in one batch",
          )
        }
        saw_value = true
        numeric = true
        let s = cursor_number_text(n)
        best = match best {
          None => Some(s)
          Some(old) => {
            let old_n = cursor_parse_number(old)
            Some(if n > old_n { s } else { old })
          }
        }
      }
      _ => return Err("cursor field \{field}: value must be a string or number")
    }
  }
  Ok(best)
}

///|
fn cursor_number_text(n : Double) -> String {
  let as_int = n.to_int64()
  if as_int.to_double() == n {
    as_int.to_string()
  } else {
    n.to_string()
  }
}

///|
fn cursor_parse_number(text : String) -> Double {
  match (Ok(@string.parse_int64(text[0:text.length()])) catch { e => Err(e) }) {
    Ok(n) => n.to_double()
    Err(_) => 0.0
  }
}

///|
/// Monotomatic guard: only advance when the candidate is strictly greater
/// than the stored value. Numbers compare numerically; anything else falls
/// back to lexicographic order (ISO-8601 timestamps compare correctly).
fn cursor_is_greater(candidate : String, current : String) -> Bool {
  match
    (
      Ok(@string.parse_int64(candidate[0:candidate.length()])) catch {
        e => Err(e)
      },
      Ok(@string.parse_int64(current[0:current.length()])) catch {
        e => Err(e)
      },
    ) {
    (Ok(a), Ok(b)) => a > b
    _ => candidate > current
  }
}

///|
/// The cursor declaration for one source name, if the spec has one.
fn cursor_spec_of(
  spec : @spec.PipelineSpec,
  name : String,
) -> @spec.CursorSpec? {
  for pair in spec.cursors {
    let (source, cursor) = pair
    if source == name {
      return Some(cursor)
    }
  }
  None
}

///|
/// What the file-offset source remembers across its single pull: that it has
/// delivered, and where the last COMPLETE line ended. A trailing partial line
/// is deliberately left unconsumed so its completion is not lost on the next
/// scheduled run.
priv struct FileOffsetState {
  mut delivered : Bool
  consumed_end : Ref[Int64]
}

///|
/// A file source that reads newline-delimited records from `start_offset` up
/// to the last complete line once (then Exhausted). The byte offset after the
/// last newline is written to `end_ref`; the caller advances the task cursor
/// only after the batch's sinks flush. A missing trailing newline leaves that
/// partial line unconsumed (offset unchanged for it).
fn file_offset_source(
  path : String,
  timestamp : Int64,
  start_offset : Int64,
  end_ref : Ref[Int64],
) -> @connectors.Source {
  let state = FileOffsetState::{ delivered: false, consumed_end: end_ref, }
  @connectors.Source::{
    name: "file-offset:\{path}",
    retryable: false,
    pull: fn() {
      if state.delivered {
        return Ok(@connectors.Exhausted)
      }
      let bytes = match @fs.read_file(path) {
        Ok(bytes) => bytes
        Err(e) => return Err("read \{path}: \{e}")
      }
      let total = bytes.length()
      if start_offset > total.to_int64() {
        return Err(
          "file \{path} is shorter than the stored cursor offset \{start_offset} (rotated?); refusing silently",
        )
      }
      // find the last newline in [start_offset, total)
      let mut last_nl = -1
      let mut i = start_offset.to_int()
      while i < total {
        if bytes[i] == b'\n' {
          last_nl = i
        }
        i = i + 1
      }
      state.delivered = true
      if last_nl < 0 {
        // no complete line yet: nothing to deliver, offset stays put
        state.consumed_end.val = start_offset
        return Ok(@connectors.Records([]))
      }
      let end = last_nl.to_int64() + 1L
      state.consumed_end.val = end
      let text = @utf8.decode_lossy(bytes[start_offset.to_int():last_nl + 1])
      Ok(@connectors.Records(@connectors.records_from_text(text, timestamp)))
    },
  }
}

///|
/// The file's current byte length, or None when it does not exist. Used for
/// rotation detection (the file shrank below the stored offset).
fn file_byte_length(path : String) -> Result[Int64, String] {
  match @fs.read_file(path) {
    Ok(bytes) => Ok(bytes.length().to_int64())
    Err(e) => Err("read \{path}: \{e}")
  }
}
