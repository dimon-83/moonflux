// SPDX-License-Identifier: Apache-2.0
// Two-input as-of stream-table lookup (host-side transform).
//
// Probes are the pipeline's current stream; table updates come from a named
// extra source (`spec.sources.<table>`). For each probe the lookup selects the
// latest table row whose effective time is <= the probe time. There is no
// pairing window and no watermark: table versions are retained per key (the
// newest `max_versions` distinct effective times), and old probes are not late.
//
// One processing round ingests all table updates before evaluating probes, so
// a table row collected in the same round is visible to that round's probes.
// Visibility is processing-time: a table update arriving in a later round
// affects later probes only and never rewrites output already emitted.
//
// State is one host-reserved row per lookup key:
//   __moonflux_host__/as-of/<pipeline>/<id>/v/<base64url(utf8 key)>
// The row carries the versioned, config-signed retained history. Probes do not
// write state; table updates do, and the host commits them sink-first.

///|
pub const ASOF_STATE_ROOT : String = "__moonflux_host__/as-of/"

///|
pub struct AsofTransform {
  id : String
  table : String
  probe_key : Transform
  table_key : Transform
  probe_time_field : String?
  table_time_field : String?
  time_format : String
  max_versions : Int32
  signature : String
}

///|
pub struct AsofVersion {
  t : Int64
  row : Json
}

///|
pub struct AsofKeyState {
  versions : Array[AsofVersion]
  mut evicted_min : Int64?
}

///|
pub struct AsofState {
  mut rows : Map[String, AsofKeyState]
  mut dirty_keys : Array[String]
}

///|
pub fn new_asof_state() -> AsofState {
  AsofState::{ rows: {}, dirty_keys: [], }
}

///|
pub fn asof_state_prefix(pipeline : String, id : String) -> String {
  "\{ASOF_STATE_ROOT}\{pipeline}/\{id}/v/"
}

///|
fn asof_id_ok(text : String) -> Bool {
  let n = text.length()
  if n == 0 || n > 64 {
    return false
  }
  for i in 0..<n {
    let c = text[i]
    let alnum = (c >= 'a' && c <= 'z') ||
      (c >= 'A' && c <= 'Z') ||
      (c >= '0' && c <= '9')
    if i == 0 {
      if !alnum {
        return false
      }
    } else if !(alnum || c == '.' || c == '_' || c == '-') {
      return false
    }
  }
  true
}

///|
fn asof_signature(
  id : String,
  table : String,
  probe_key : String,
  table_key : String,
  probe_time_field : String?,
  table_time_field : String?,
  time_format : String,
  max_versions : Int32,
  functions_binding : String,
) -> String {
  let parts : Array[Json] = [
    Json::string("as-of"),
    Json::string(id),
    Json::string(table),
    Json::string(probe_key),
    Json::string(table_key),
    match probe_time_field {
      Some(s) => Json::string(s)
      None => Json::null()
    },
    match table_time_field {
      Some(s) => Json::string(s)
      None => Json::null()
    },
    Json::string(time_format),
    Json::number(max_versions.to_double()),
    Json::string(functions_binding),
  ]
  Json::array(parts).stringify()
}

///|
fn asof_compile_key(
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
pub fn compile_asof(
  id : String,
  table : String,
  probe_key : String,
  table_key : String,
  probe_time_field : String?,
  table_time_field : String?,
  time_format : String,
  max_versions : Int32,
  functions : Array[RuleFunction],
  functions_binding : String,
) -> Result[AsofTransform, String] {
  if !asof_id_ok(id) {
    return Err("as-of id must be 1..64 chars of [A-Za-z0-9][A-Za-z0-9._-]*")
  }
  if table.length() == 0 {
    return Err("as-of table source name must not be empty")
  }
  if probe_key.length() == 0 || table_key.length() == 0 {
    return Err("as-of requires non-empty probe_key and table_key expressions")
  }
  if time_format != "epoch_ms" && time_format != "iso8601" {
    return Err("as-of time_format must be epoch_ms or iso8601")
  }
  if max_versions < 1 || max_versions > 1024 {
    return Err("as-of max_versions must be between 1 and 1024")
  }
  match probe_time_field {
    Some(s) =>
      if s.length() == 0 {
        return Err("as-of probe_time_field must not be empty")
      }
    None => ()
  }
  match table_time_field {
    Some(s) =>
      if s.length() == 0 {
        return Err("as-of table_time_field must not be empty")
      }
    None => ()
  }
  let probe_key_t = match asof_compile_key(probe_key, functions, "probe_key") {
    Ok(t) => t
    Err(e) => return Err(e)
  }
  let table_key_t = match asof_compile_key(table_key, functions, "table_key") {
    Ok(t) => t
    Err(e) => return Err(e)
  }
  Ok(AsofTransform::{
    id,
    table,
    probe_key: probe_key_t,
    table_key: table_key_t,
    probe_time_field,
    table_time_field,
    time_format,
    max_versions,
    signature: asof_signature(
      id, table, probe_key, table_key, probe_time_field, table_time_field, time_format,
      max_versions, functions_binding,
    ),
  })
}

// ---- JSON, keys and time -------------------------------------------------

///|
fn asof_parse_object(
  record : @protocol.Record,
  what : String,
) -> Result[Map[String, Json], String] {
  let text = @utf8.decode_lossy(record.value[0:record.value.length()])
  let parsed = match (Ok(@json.parse(text)) catch { e => Err(e) }) {
    Ok(json) => json
    Err(e) => return Err("as-of \{what} value is not JSON: \{e}")
  }
  match parsed {
    Object(obj) => Ok(obj)
    _ => Err("as-of \{what} value must be a JSON object")
  }
}

///|
fn asof_eval_key(
  key_expr : Transform,
  obj : Map[String, Json],
  record : @protocol.Record,
  label : String,
) -> Result[String, String] {
  let payload = @mbel_builtin.json_to_value(Json::object(obj))
  let meta_key = @utf8.decode_lossy(record.key[0:record.key.length()])
  let meta = @ast.ObjectVal([
    ("key", @ast.StrVal(meta_key)),
    ("timestamp", @ast.NumVal(record.timestamp.to_double())),
    ("headers_count", @ast.NumVal(record.headers.length().to_double())),
  ])
  let ctx = @ast.ObjectVal([("payload", payload), ("meta", meta)])
  match
    (Ok(key_expr.expr.eval(ctx)) catch {
      e => Err(bounded("eval: \{error_text(e)}"))
    }) {
    Ok(@ast.StrVal(s)) =>
      if s.length() == 0 {
        Err("as-of \{label} must evaluate to a non-empty string")
      } else {
        Ok(s)
      }
    Ok(other) =>
      Err(
        "as-of \{label} must evaluate to a string, got \{value_kind(other)} (\{key_expr.source})",
      )
    Err(e) => Err("as-of \{label}: \{e}")
  }
}

///|
fn asof_time(
  record : @protocol.Record,
  obj : Map[String, Json],
  field : String?,
  time_format : String,
  what : String,
) -> Result[Int64, String] {
  let ts = match field {
    None => record.timestamp
    Some(name) =>
      match time_format {
        "iso8601" =>
          match obj.get(name) {
            Some(String(text)) =>
              match @sdk.parse_iso8601_ms(text) {
                Ok(ms) => ms
                Err(e) => return Err("as-of \{what} time field '\{name}': \{e}")
              }
            Some(_) =>
              return Err(
                "as-of \{what} time field '\{name}' must be an ISO-8601 string (time_format=iso8601)",
              )
            None =>
              return Err(
                "as-of \{what} record has no time field '\{name}' (time_format=iso8601)",
              )
          }
        _ =>
          match obj.get(name) {
            Some(Number(n, ..)) => {
              let ms = n.to_int64()
              if ms.to_double() != n {
                return Err(
                  "as-of \{what} time field '\{name}' must be whole milliseconds",
                )
              }
              ms
            }
            Some(_) =>
              return Err(
                "as-of \{what} time field '\{name}' must be a number (time_format=epoch_ms)",
              )
            None =>
              return Err(
                "as-of \{what} record has no time field '\{name}' (time_format=epoch_ms)",
              )
          }
      }
  }
  if ts < 0L {
    return Err("as-of \{what} time must be non-negative")
  }
  Ok(ts)
}

// ---- version history -----------------------------------------------------

///|
fn asof_mark_dirty(st : AsofState, key : String) -> Unit {
  let mut seen = false
  for k in st.dirty_keys {
    if k == key {
      seen = true
      break
    }
  }
  if !seen {
    st.dirty_keys.push(key)
  }
}

///|
/// Insert one table version. Versions are unique by effective time; a later
/// ingest at the same effective time replaces that slot. When the retained
/// count exceeds `max_versions`, the smallest effective time is evicted and
/// `evicted_min` records the earliest time ever evicted.
fn asof_add_version(
  st : AsofState,
  key : String,
  t : Int64,
  row : Json,
  max_versions : Int32,
) -> Unit {
  let ks = match st.rows.get(key) {
    Some(ks) => ks
    None => {
      let fresh = AsofKeyState::{ versions: [], evicted_min: None, }
      st.rows[key] = fresh
      fresh
    }
  }
  let mut existing = -1
  for i in 0..<ks.versions.length() {
    if ks.versions[i].t == t {
      existing = i
      break
    }
  }
  if existing >= 0 {
    ks.versions[existing] = AsofVersion::{ t, row, }
  } else {
    let mut pos = ks.versions.length()
    for i in 0..<ks.versions.length() {
      if t < ks.versions[i].t {
        pos = i
        break
      }
    }
    ks.versions.insert(pos, AsofVersion::{ t, row, })
    if ks.versions.length() > max_versions {
      let removed = ks.versions.remove(0)
      ks.evicted_min = match ks.evicted_min {
        None => Some(removed.t)
        Some(old) => Some(if removed.t < old { removed.t } else { old })
      }
    }
  }
  asof_mark_dirty(st, key)
}

///|
/// Table updates are side effects only: they update retained versions and
/// never produce downstream records.
pub fn asof_ingest_table(
  t : AsofTransform,
  st : AsofState,
  records : Array[@protocol.Record],
) -> Result[Unit, String] {
  for r in records {
    let obj = match asof_parse_object(r, "table record") {
      Ok(obj) => obj
      Err(e) => return Err(e)
    }
    let key = match asof_eval_key(t.table_key, obj, r, "table_key") {
      Ok(key) => key
      Err(e) => return Err(e)
    }
    let ts = match
      asof_time(r, obj, t.table_time_field, t.time_format, "table") {
      Ok(ts) => ts
      Err(e) => return Err(e)
    }
    asof_add_version(st, key, ts, Json::object(obj), t.max_versions)
  }
  Ok(())
}

///|
/// Select the retained version a probe sees, or explain why none is eligible.
/// `versions` is sorted strictly by effective time.
fn asof_select(
  ks : AsofKeyState,
  probe_time : Int64,
) -> (String, Int64?, Json?) {
  let mut best = -1
  for i in 0..<ks.versions.length() {
    if ks.versions[i].t <= probe_time {
      best = i
    }
  }
  if best >= 0 {
    let v = ks.versions[best]
    return ("matched", Some(v.t), Some(v.row))
  }
  match ks.evicted_min {
    Some(floor) =>
      if probe_time >= floor {
        ("too_old", None, None)
      } else {
        ("future_only", None, None)
      }
    None => ("future_only", None, None)
  }
}

///|
/// Evaluate probes in their current order. Every probe emits exactly one
/// record, including no-match, future-only and truncated-history cases.
pub fn asof_lookup_probes(
  t : AsofTransform,
  st : AsofState,
  records : Array[@protocol.Record],
) -> Result[Array[@protocol.Record], String] {
  let out : Array[@protocol.Record] = []
  for r in records {
    let obj = match asof_parse_object(r, "probe record") {
      Ok(obj) => obj
      Err(e) => return Err(e)
    }
    let key = match asof_eval_key(t.probe_key, obj, r, "probe_key") {
      Ok(key) => key
      Err(e) => return Err(e)
    }
    let probe_time = match
      asof_time(r, obj, t.probe_time_field, t.time_format, "probe") {
      Ok(ts) => ts
      Err(e) => return Err(e)
    }
    let (status, version_time, row) = match st.rows.get(key) {
      None => ("no_version", None, None)
      Some(ks) => asof_select(ks, probe_time)
    }
    let result : Map[String, Json] = {}
    result["probe"] = Json::object(obj)
    result["table"] = match row {
      Some(value) => value
      None => Json::null()
    }
    let meta : Map[String, Json] = {}
    meta["matched"] = Json::boolean(status == "matched")
    meta["status"] = Json::string(status)
    meta["key"] = Json::string(key)
    meta["probe_time"] = Json::number(probe_time.to_double())
    meta["version_time"] = match version_time {
      Some(ts) => Json::number(ts.to_double())
      None => Json::null()
    }
    result["as_of"] = Json::object(meta)
    out.push(@protocol.Record::{
      timestamp: r.timestamp,
      key: r.key,
      value: @utf8.encode(Json::object(result).stringify()),
      headers: r.headers,
    })
  }
  Ok(out)
}

// ---- state encoding, restore and commit ----------------------------------

///|
fn asof_state_b64url_encode(bytes : Bytes) -> String {
  let text = @mbel_builtin.encode64_bytes(bytes)
  let out = StringBuilder::new()
  for ch in text {
    match ch {
      '+' => out.write_string("-")
      '/' => out.write_string("_")
      '=' => ()
      c => out.write_char(c)
    }
  }
  out.to_string()
}

///|
fn asof_state_b64url_decode(text : String) -> Result[Bytes, String] {
  let out = StringBuilder::new()
  for ch in text {
    match ch {
      '-' => out.write_string("+")
      '_' => out.write_string("/")
      c => out.write_char(c)
    }
  }
  let mut std = out.to_string()
  while std.length() % 4 != 0 {
    std = std + "="
  }
  match
    (Ok(@mbel_builtin.decode64_bytes(std)) catch {
      @evaluator.EvalErr(msg) => Err("state key is not valid base64url: \{msg}")
    }) {
    Ok(bytes) => Ok(bytes)
    Err(e) => Err(e)
  }
}

///|
fn asof_json_i64(v : Json, what : String) -> Result[Int64, String] {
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
fn asof_check_state_keys(
  obj : Map[String, Json],
  allowed : Array[String],
  what : String,
) -> Result[Unit, String] {
  for key, _ in obj {
    if !allowed.contains(key) {
      return Err("\{what} has unknown field '\{key}'")
    }
  }
  Ok(())
}

///|
fn asof_state_to_json(t : AsofTransform, ks : AsofKeyState) -> Json {
  let versions : Array[Json] = []
  for v in ks.versions {
    let item : Map[String, Json] = {}
    item["t"] = Json::number(v.t.to_double())
    item["row"] = v.row
    versions.push(Json::object(item))
  }
  let m : Map[String, Json] = {}
  m["v"] = Json::number(1.0)
  m["sig"] = Json::string(t.signature)
  m["evicted_min"] = match ks.evicted_min {
    Some(ts) => Json::number(ts.to_double())
    None => Json::null()
  }
  m["versions"] = Json::array(versions)
  Json::object(m)
}

///|
fn asof_state_from_json(
  t : AsofTransform,
  text : String,
) -> Result[AsofKeyState, String] {
  let parsed = match (Ok(@json.parse(text)) catch { e => Err(e) }) {
    Ok(json) => json
    Err(e) => return Err("state is not JSON: \{e}")
  }
  let obj = match parsed {
    Object(obj) => obj
    _ => return Err("state envelope must be a JSON object")
  }
  match
    asof_check_state_keys(
      obj,
      ["v", "sig", "evicted_min", "versions"],
      "state envelope",
    ) {
    Ok(_) => ()
    Err(e) => return Err(e)
  }
  match obj.get("v") {
    Some(Number(n, ..)) if n == 1.0 => ()
    Some(_) => return Err("unknown as-of state version")
    None => return Err("state envelope has no version")
  }
  match obj.get("sig") {
    Some(String(sig)) =>
      if sig != t.signature {
        return Err(
          "as-of state was written for a different configuration; use a new id/state topic or replay the table history",
        )
      }
    Some(_) => return Err("state configuration signature must be a string")
    None => return Err("state envelope has no configuration signature")
  }
  let evicted_min : Int64? = match obj.get("evicted_min") {
    Some(Null) => None
    Some(v) => {
      let n = match asof_json_i64(v, "state evicted_min") {
        Ok(n) => n
        Err(e) => return Err(e)
      }
      if n < 0L {
        return Err("state evicted_min must be non-negative")
      }
      Some(n)
    }
    None => return Err("state envelope has no evicted_min")
  }
  let items = match obj.get("versions") {
    Some(Array(items)) => items
    Some(_) => return Err("state versions must be an array")
    None => return Err("state envelope has no versions")
  }
  if items.length() == 0 {
    return Err("state versions must not be empty")
  }
  if items.length() > t.max_versions {
    return Err(
      "state has \{items.length()} versions but max_versions is \{t.max_versions}",
    )
  }
  let versions : Array[AsofVersion] = []
  let mut last = -1L
  let mut has_last = false
  for item in items {
    let vo = match item {
      Object(vo) => vo
      _ => return Err("state version must be an object")
    }
    match asof_check_state_keys(vo, ["t", "row"], "state version") {
      Ok(_) => ()
      Err(e) => return Err(e)
    }
    let ts = match vo.get("t") {
      Some(v) =>
        match asof_json_i64(v, "state version t") {
          Ok(n) => n
          Err(e) => return Err(e)
        }
      None => return Err("state version is missing t")
    }
    if ts < 0L {
      return Err("state version t must be non-negative")
    }
    if has_last && ts <= last {
      return Err("state versions must be ordered by strictly increasing t")
    }
    has_last = true
    last = ts
    let row = match vo.get("row") {
      Some(row) =>
        match row {
          Object(_) => row
          _ => return Err("state version row must be an object")
        }
      None => return Err("state version is missing row")
    }
    versions.push(AsofVersion::{ t: ts, row, })
  }
  match evicted_min {
    Some(floor) if floor >= versions[0].t =>
      return Err("state evicted_min must be earlier than retained versions")
    _ => ()
  }
  Ok(AsofKeyState::{ versions, evicted_min, })
}

///|
/// Restore every as-of row for one node. The state topic is the truth; the
/// entries arrive in the compacted view. Signature, version shape, ordering
/// and retention bound are checked before the node can run.
pub fn asof_restore(
  t : AsofTransform,
  st : AsofState,
  pipeline : String,
  entries : Array[(String, Bytes)],
) -> Result[Unit, String] {
  let prefix = asof_state_prefix(pipeline, t.id)
  st.rows = {}
  st.dirty_keys = []
  for entry in entries {
    let (state_key, value) = entry
    if !state_key.has_prefix(prefix) {
      continue
    }
    if value.length() == 0 {
      continue
    }
    let suffix = state_key[prefix.length():state_key.length()].to_owned()
    let key_bytes = match asof_state_b64url_decode(suffix) {
      Ok(bytes) => bytes
      Err(e) => return Err("as-of state for key suffix '\{suffix}': \{e}")
    }
    let key = match
      (Ok(@utf8.decode(key_bytes[0:key_bytes.length()])) catch { e => Err(e) }) {
      Ok(text) => text
      Err(_) => return Err("as-of state key is not UTF-8 text")
    }
    if key.length() == 0 {
      return Err("as-of state key must not be empty")
    }
    match st.rows.get(key) {
      Some(_) => return Err("as-of state has duplicate row for key '\{key}'")
      None => ()
    }
    let text = @utf8.decode_lossy(value[0:value.length()])
    let ks = match asof_state_from_json(t, text) {
      Ok(ks) => ks
      Err(e) => return Err("as-of state for key '\{key}': \{e}")
    }
    st.rows[key] = ks
  }
  Ok(())
}

///|
/// Serialize the dirty rows for one commit. The caller stages these entries
/// alongside the batch; they are committed only after the sink flush succeeds.
/// Oversize keys/rows are refused here, before any sink output.
pub fn asof_collect_updates(
  t : AsofTransform,
  st : AsofState,
  pipeline : String,
) -> Result[Array[(String, Bytes)], String] {
  let out : Array[(String, Bytes)] = []
  for key in st.dirty_keys {
    match st.rows.get(key) {
      None => ()
      Some(ks) => {
        let entry_key = asof_state_prefix(pipeline, t.id) +
          asof_state_b64url_encode(@utf8.encode(key))
        if entry_key.length() > @protocol.MAX_RECORD_BYTES {
          return Err(
            "as-of state key for '\{key}' exceeds the \{@protocol.MAX_RECORD_BYTES}-byte state record limit",
          )
        }
        let value = @utf8.encode(asof_state_to_json(t, ks).stringify())
        if value.length() > @protocol.MAX_RECORD_BYTES {
          return Err(
            "as-of state row for key '\{key}' (\{value.length()} bytes) exceeds the \{@protocol.MAX_RECORD_BYTES}-byte state record limit; lower max_versions or compact the table row",
          )
        }
        out.push((entry_key, value))
      }
    }
  }
  st.dirty_keys = []
  Ok(out)
}
