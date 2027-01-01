// SPDX-License-Identifier: Apache-2.0
// ABI v1 + v3 surface of the bounded ordered sequence operator (std.sequence).
//
// Config (through mf_op_init; unknown keys are refused):
//   {"time_field":"ts","time_format":"epoch_ms"|"iso8601",
//    "within_ms":5000,"late":"reject"|"drop",
//    "max_active":8,"max_state_bytes":16384,
//    "steps":[
//      {"where":[{"field":"event","op":"eq","value":"login"}],
//       "capture":["user"]},
//      {"where":[{"field":"event","op":"eq","value":"purchase"},
//                {"field":"amount","op":"gt","value":100}],
//       "capture":["order_id","amount"]}
//    ]}
//
// One ordered pattern per operator instance. The record key is the group;
// the record value is a JSON object carrying the event time. A step consumes
// exactly one event. All predicates in a step's `where` are ANDed; ops are
// eq/ne/lt/le/gt/ge/in/not_in/exists/not_exists/any. Field paths traverse
// JSON objects only. Missing/wrongly-typed fields make comparison predicates
// false; `exists` sees a present null, `not_exists` sees absence. `any` is the
// explicit wildcard step. There are no negative steps, absence checks, joins,
// multiple patterns, regexes, or expression evaluation in this version.
//
// Matching: bounded multi-attempt NFA, eager all-overlap.
//   - Event times per group must be non-decreasing; equal timestamps keep
//     arrival order. A record below the group watermark is late:
//     late="reject" fails the whole batch; late="drop" skips it and counts.
//   - `within_ms` is the total first-to-last span. An attempt expires when the
//     watermark is more than within_ms past its first event. An event at
//     exactly first+within_ms may still complete.
//   - Expiry is checked before advancing. Existing attempts advance in
//     creation order; every attempt whose next step matches takes the event
//     (one step per attempt per event). A completed attempt is emitted and
//     removed. A new attempt starts after advancing and is never advanced by
//     the same event. A one-step pattern emits immediately and stores no
//     attempt. Events may be shared by overlapping matches.
//   - Matches are emitted in input order; concurrent completions emit oldest
//     attempt first. `seq` is a per-group 1-based match counter.
//   - Starting a new attempt while max_active attempts are already open is a
//     structured refusal (no eviction, no silent drop). A pattern state larger
//     than max_state_bytes or an emitted match larger than max_state_bytes is
//     refused before returning.
//
// Timeout means an attempt can no longer complete; v1 emits no timeout record
// and counts the expiry in state. The optional watermark control capability
// accepts {"watermark":W} (raise the group watermark and expire) and
// {"finish":true} (count and clear open attempts, emit nothing). There is no
// clock, timer, random source, IO or import in the guest.
//
// Output: one record per complete match, keyed by the original group bytes:
//   {"schema":"moonflux.sequence.match.v1","group":"u1","seq":1,
//    "first_ts":1000,"last_ts":1600,
//    "steps":[{"step":0,"ts":1000,"fields":{"user":"u1"}},
//             {"step":1,"ts":1600,"fields":{"order_id":"o-1","amount":120}}]}
// Only declared capture fields are retained and emitted; missing captures are
// null. Record timestamp is last_ts; headers are the completing record's.
//
// State: one entry per group, JSON text, version 1, full normalized semantic
// configuration signature (late/max_active/max_state_bytes are policy and are
// excluded). A different semantic configuration is refused by name. State:
//   {"v":1,"sig":{...},"wm":W,"seq":N,"late_dropped":D,"expired":X,
//    "attempts":[{"ev":[{"t":1000,"f":{"user":"u1"}}]}]}
// `attempts` preserves creation order; an attempt's event count is its next
// step index. Complete attempts are never stored.

///|
const MAX_CONFIG_BYTES = 8192

///|
const MAX_SAFE_MS = 9007199254740991L

///|
const MIN_STATE_BYTES = 16384

///|
const MAX_STATE_BYTES = 262144

///|
priv struct Predicate {
  field : String
  op : String
  value : Json
  has_value : Bool
}

///|
priv struct StepSpec {
  predicates : Array[Predicate]
  captures : Array[String]
  /// Terminal negative step: matches an event whose presence would break
  /// the pattern; a completed attempt is emitted only when the watermark
  /// reaches its deadline without such an event.
  absent : Bool
  /// Bounded repetition of this step. 1..1 is the ordinary single match;
  /// min..max is expanded to the OR of fixed repetition alternatives at
  /// config parse time (each alternative emits its own match).
  repeat_min : Int32
  repeat_max : Int32
}

///|
priv struct SeqConfig {
  mut time_field : String
  mut time_format : String
  mut within_ms : Int64
  mut late : String
  mut max_active : Int32
  mut max_state_bytes : Int32
  /// Optional event-time key TTL (0 disabled): a group whose last event is
  /// older than key_ttl_ms by the watermark is removed with a tombstone.
  mut key_ttl_ms : Int64
  mut steps : Array[StepSpec]
  /// Optional ordered alternatives (2..8). Empty = legacy single `steps`.
  mut patterns : Array[PatternSpec]
}

///|
priv struct ConfigCell {
  mut cfg : SeqConfig?
}

///|
let config_cell : ConfigCell = ConfigCell::{ cfg: None, }

///|
fn default_config() -> SeqConfig {
  SeqConfig::{
    time_field: "",
    time_format: "epoch_ms",
    within_ms: 0L,
    late: "reject",
    max_active: 8,
    max_state_bytes: MIN_STATE_BYTES,
    key_ttl_ms: 0L,
    steps: [],
    patterns: [],
  }
}

///|
priv struct AttemptEvent {
  t : Int64
  fields : Map[String, Json]
}

///|
priv struct Attempt {
  ev : Array[AttemptEvent]
  /// Which pattern this attempt belongs to (0 for the legacy single pattern).
  pattern : Int32
}

///|
priv struct PatternSpec {
  steps : Array[StepSpec]
}

///|
priv struct KeyState {
  mut wm : Int64
  mut seq : Int64
  mut late_dropped : Int64
  mut expired : Int64
  /// Latest accepted event time for this group (v2 state); drives key TTL.
  mut last_ts : Int64
  mut attempts : Array[Attempt]
}

///|
fn new_key_state() -> KeyState {
  KeyState::{
    wm: 0L,
    seq: 0L,
    late_dropped: 0L,
    expired: 0L,
    last_ts: 0L,
    attempts: [],
  }
}

///|
fn active_config() -> Result[SeqConfig, String] {
  match config_cell.cfg {
    Some(cfg) => Ok(cfg)
    None => Err("mf_op_init was not called before mf_op_state_apply")
  }
}

///|
fn valid_path(path : String) -> Bool {
  if path.length() == 0 || path.length() > 128 {
    return false
  }
  for part in path.split(".") {
    if part.length() == 0 {
      return false
    }
  }
  true
}

///|
fn scalar_json(v : Json) -> Result[Json, String] {
  match v {
    String(_) => Ok(v)
    Number(n, ..) =>
      if n.is_finite() {
        Ok(Json::number(n))
      } else {
        Err("value number must be finite")
      }
    True => Ok(Json::boolean(true))
    False => Ok(Json::boolean(false))
    Null => Ok(Json::null())
    _ => Err("value must be a JSON scalar")
  }
}

///|
fn predicate_allows(op : String, key : String) -> Bool {
  if key == "op" {
    return true
  }
  match op {
    "any" => false
    "exists" | "not_exists" => key == "field"
    "eq" | "ne" | "lt" | "le" | "gt" | "ge" | "in" | "not_in" =>
      key == "field" || key == "value"
    _ => false
  }
}

///|
fn is_known_op(op : String) -> Bool {
  op == "eq" ||
  op == "ne" ||
  op == "lt" ||
  op == "le" ||
  op == "gt" ||
  op == "ge" ||
  op == "in" ||
  op == "not_in" ||
  op == "exists" ||
  op == "not_exists" ||
  op == "any"
}

///|
fn parse_predicate(
  item : Json,
  step_index : Int32,
  pred_index : Int32,
) -> Result[Predicate, String] {
  let prefix = "steps[\{step_index}].where[\{pred_index}]"
  let obj = match item {
    Object(obj) => obj
    _ => return Err("\{prefix} must be an object")
  }
  let op = match obj.get("op") {
    Some(String(text)) => text
    Some(_) => return Err("\{prefix}.op must be a string")
    None => return Err("\{prefix}.op is required")
  }
  if !is_known_op(op) {
    return Err(
      "\{prefix}.op must be eq, ne, lt, le, gt, ge, in, not_in, exists, not_exists or any",
    )
  }
  for key in obj.keys() {
    if !predicate_allows(op, key) {
      return Err("\{prefix} has unknown field \{key} for op \{op}")
    }
  }
  if op == "any" {
    return Ok(Predicate::{
      field: "",
      op,
      value: Json::null(),
      has_value: false,
    })
  }
  let field = match obj.get("field") {
    Some(String(text)) => text
    Some(_) => return Err("\{prefix}.field must be a string")
    None => return Err("\{prefix}.field is required")
  }
  if !valid_path(field) {
    return Err(
      "\{prefix}.field must be a non-empty dotted path (segments non-empty, at most 128 bytes)",
    )
  }
  if op == "exists" || op == "not_exists" {
    return Ok(Predicate::{ field, op, value: Json::null(), has_value: false, })
  }
  let raw_value = match obj.get("value") {
    Some(v) => v
    None => return Err("\{prefix}.value is required for op \{op}")
  }
  match op {
    "eq" | "ne" => {
      let value = match scalar_json(raw_value) {
        Ok(v) => v
        Err(e) => return Err("\{prefix}.value: \{e}")
      }
      Ok(Predicate::{ field, op, value, has_value: true, })
    }
    "lt" | "le" | "gt" | "ge" => {
      let value = match raw_value {
        Number(n, ..) =>
          if n.is_finite() {
            Json::number(n)
          } else {
            return Err("\{prefix}.value must be a finite number")
          }
        _ => return Err("\{prefix}.value must be a number for op \{op}")
      }
      Ok(Predicate::{ field, op, value, has_value: true, })
    }
    "in" | "not_in" => {
      let items = match raw_value {
        Array(items) => items
        _ => return Err("\{prefix}.value must be an array of scalars")
      }
      if items.length() == 0 {
        return Err("\{prefix}.value must not be empty")
      }
      let values : Array[Json] = []
      for i, it in items {
        match scalar_json(it) {
          Ok(v) => values.push(v)
          Err(e) => return Err("\{prefix}.value[\{i}]: \{e}")
        }
      }
      Ok(Predicate::{ field, op, value: Json::array(values), has_value: true, })
    }
    _ => Err("internal: unhandled predicate op \{op}")
  }
}

///|
fn parse_steps(value : Json) -> Result[Array[StepSpec], String] {
  let items = match value {
    Array(items) => items
    _ => return Err("steps must be an array")
  }
  if items.length() < 1 || items.length() > 16 {
    return Err("steps must contain between 1 and 16 steps")
  }
  let steps : Array[StepSpec] = []
  for si, item in items {
    let prefix = "steps[\{si}]"
    let obj = match item {
      Object(obj) => obj
      _ => return Err("\{prefix} must be an object")
    }
    for key in obj.keys() {
      if key != "where" &&
        key != "capture" &&
        key != "absent" &&
        key != "repeat" {
        return Err("\{prefix} has unknown config key \{key}")
      }
    }
    let where_value = match obj.get("where") {
      Some(v) => v
      None => return Err("\{prefix}.where is required")
    }
    let raw_preds = match where_value {
      Array(items) => items
      _ => return Err("\{prefix}.where must be an array")
    }
    if raw_preds.length() < 1 || raw_preds.length() > 8 {
      return Err("\{prefix}.where must contain between 1 and 8 predicates")
    }
    let predicates : Array[Predicate] = []
    for pi, raw in raw_preds {
      match parse_predicate(raw, si, pi) {
        Ok(p) => predicates.push(p)
        Err(e) => return Err(e)
      }
    }
    let captures : Array[String] = []
    match obj.get("capture") {
      None => ()
      Some(Array(items)) => {
        if items.length() > 8 {
          return Err("\{prefix}.capture may contain at most 8 paths")
        }
        for ci, raw in items {
          let path = match raw {
            String(text) => text
            _ => return Err("\{prefix}.capture[\{ci}] must be a string")
          }
          if !valid_path(path) {
            return Err(
              "\{prefix}.capture[\{ci}] must be a non-empty dotted path (segments non-empty, at most 128 bytes)",
            )
          }
          if captures.contains(path) {
            return Err("\{prefix}.capture has duplicate path \{path}")
          }
          captures.push(path)
        }
      }
      Some(_) => return Err("\{prefix}.capture must be an array of strings")
    }
    let absent = match obj.get("absent") {
      None => false
      Some(True) => true
      Some(False) => false
      Some(_) => return Err("\{prefix}.absent must be a boolean")
    }
    if absent && si != items.length() - 1 {
      return Err("\{prefix}.absent is only allowed on the last step")
    }
    if absent && captures.length() > 0 {
      return Err("\{prefix}.absent must not declare capture fields")
    }
    let (repeat_min, repeat_max) = match obj.get("repeat") {
      None => (1, 1)
      Some(Object(robj)) => {
        for rk in robj.keys() {
          if rk != "min" && rk != "max" {
            return Err("\{prefix}.repeat has unknown config key \{rk}")
          }
        }
        let min = match robj.get("min") {
          Some(Number(n)) => {
            let i = n.to_int()
            if !n.is_finite() || i.to_double() != n || i < 1 || i > 8 {
              return Err("\{prefix}.repeat.min must be an integer 1..8")
            }
            i
          }
          _ => return Err("\{prefix}.repeat.min is required and must be 1..8")
        }
        let max = match robj.get("max") {
          Some(Number(n)) => {
            let i = n.to_int()
            if !n.is_finite() || i.to_double() != n || i < 1 || i > 8 {
              return Err("\{prefix}.repeat.max must be an integer 1..8")
            }
            i
          }
          _ => return Err("\{prefix}.repeat.max is required and must be 1..8")
        }
        if max < min {
          return Err("\{prefix}.repeat.max must be >= min")
        }
        (min, max)
      }
      Some(_) => return Err("\{prefix}.repeat must be an object {min,max}")
    }
    if absent && (repeat_min != 1 || repeat_max != 1) {
      return Err("\{prefix}.repeat cannot repeat an absent step")
    }
    steps.push(StepSpec::{
      predicates,
      captures,
      absent,
      repeat_min,
      repeat_max,
    })
  }
  if steps.length() >= 1 &&
    steps[steps.length() - 1].absent &&
    steps.length() < 2 {
    return Err("an absent step needs at least one positive step before it")
  }
  Ok(steps)
}

///|
fn expand_repeat_steps(
  steps : Array[StepSpec],
) -> Result[Array[Array[StepSpec]], String] {
  let mut combos : Array[Array[StepSpec]] = [[]]
  for step in steps {
    if step.repeat_max > 1 {
      let next : Array[Array[StepSpec]] = []
      let base = StepSpec::{
        predicates: step.predicates,
        captures: step.captures,
        absent: step.absent,
        repeat_min: 1,
        repeat_max: 1,
      }
      for k in step.repeat_min..<(step.repeat_max + 1) {
        for combo in combos {
          let c = combo.copy()
          for _ in 0..<k {
            c.push(base)
          }
          if c.length() > 16 {
            return Err(
              "repeating a step expands past the 16-step pattern limit",
            )
          }
          next.push(c)
        }
      }
      combos = next
    } else {
      for combo in combos {
        combo.push(step)
      }
    }
  }
  Ok(combos)
}

///|
fn parse_config(config : Bytes) -> Result[SeqConfig, String] {
  if config.length() > MAX_CONFIG_BYTES {
    return Err(
      "config is \{config.length()} bytes; the limit is \{MAX_CONFIG_BYTES} bytes",
    )
  }
  let raw = match @sdk.parse_config(config) {
    Ok(raw) => raw
    Err(e) => return Err(e)
  }
  let out = default_config()
  let mut have_steps = false
  let mut have_patterns = false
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
      "within_ms" =>
        match raw.get(key) {
          Some(Number(n, ..)) => {
            if !n.is_finite() || n <= 0.0 || n > MAX_SAFE_MS.to_double() {
              return Err("within_ms must be a positive safe integer")
            }
            let i = n.to_int64()
            if i.to_double() != n || i <= 0L || i > MAX_SAFE_MS {
              return Err("within_ms must be a positive safe integer")
            }
            out.within_ms = i
          }
          _ => return Err("within_ms must be a positive safe integer")
        }
      "late" =>
        match raw.get(key) {
          Some(String(text)) => out.late = text
          _ => return Err("late must be reject or drop")
        }
      "max_active" =>
        match raw.get(key) {
          Some(Number(n, ..)) => {
            if !n.is_finite() || n < 1.0 || n > 64.0 {
              return Err("max_active must be an integer between 1 and 64")
            }
            let i = n.to_int()
            if i.to_double() != n || i < 1 || i > 64 {
              return Err("max_active must be an integer between 1 and 64")
            }
            out.max_active = i
          }
          _ => return Err("max_active must be an integer between 1 and 64")
        }
      "max_state_bytes" =>
        match raw.get(key) {
          Some(Number(n, ..)) => {
            if !n.is_finite() ||
              n < MIN_STATE_BYTES.to_double() ||
              n > MAX_STATE_BYTES.to_double() {
              return Err(
                "max_state_bytes must be an integer between 16384 and 262144",
              )
            }
            let i = n.to_int()
            if i.to_double() != n || i < MIN_STATE_BYTES || i > MAX_STATE_BYTES {
              return Err(
                "max_state_bytes must be an integer between 16384 and 262144",
              )
            }
            out.max_state_bytes = i
          }
          _ =>
            return Err(
              "max_state_bytes must be an integer between 16384 and 262144",
            )
        }
      "key_ttl_ms" =>
        match raw.get(key) {
          Some(Number(n, ..)) => {
            if !n.is_finite() || n < 0.0 || n > MAX_SAFE_MS.to_double() {
              return Err(
                "key_ttl_ms must be 0 (disabled) or a positive safe integer",
              )
            }
            let i = n.to_int64()
            if i.to_double() != n || i < 0L || i > MAX_SAFE_MS {
              return Err(
                "key_ttl_ms must be 0 (disabled) or a positive safe integer",
              )
            }
            out.key_ttl_ms = i
          }
          _ =>
            return Err(
              "key_ttl_ms must be 0 (disabled) or a positive safe integer",
            )
        }
      "steps" => {
        let value = match raw.get(key) {
          Some(value) => value
          None => continue
        }
        match parse_steps(value) {
          Ok(steps) => {
            out.steps = steps
            have_steps = true
          }
          Err(e) => return Err(e)
        }
      }
      "patterns" => {
        let value = match raw.get(key) {
          Some(value) => value
          None => continue
        }
        match parse_patterns(value) {
          Ok(patterns) => {
            out.patterns = patterns
            have_patterns = true
          }
          Err(e) => return Err(e)
        }
      }
      _ => return Err("unknown config key \{key}")
    }
  }
  if out.time_field.length() == 0 {
    return Err("time_field is required and must not be empty")
  }
  if !valid_path(out.time_field) {
    return Err(
      "time_field must be a non-empty dotted path (segments non-empty, at most 128 bytes)",
    )
  }
  if out.time_format != "epoch_ms" && out.time_format != "iso8601" {
    return Err("time_format must be epoch_ms or iso8601")
  }
  if out.within_ms <= 0L {
    return Err("within_ms is required and must be a positive safe integer")
  }
  if out.late != "reject" && out.late != "drop" {
    return Err("late must be reject or drop")
  }
  if have_steps && have_patterns {
    return Err("configure either steps or patterns, not both")
  }
  if !have_steps && !have_patterns {
    return Err("steps or patterns is required")
  }
  // Bounded quantifiers are expanded here into the OR of each fixed
  // repetition count; the runtime NFA stays one-step-per-event.
  if have_steps {
    let mut needs_expand = false
    for step in out.steps {
      if step.repeat_max > 1 {
        needs_expand = true
      }
    }
    if needs_expand {
      match expand_repeat_steps(out.steps) {
        Ok(alts) => {
          if alts.length() > 8 {
            return Err(
              "repeat expansion produces \{alts.length()} patterns; at most 8 are supported",
            )
          }
          let patterns : Array[PatternSpec] = []
          for alt in alts {
            patterns.push(PatternSpec::{ steps: alt, })
          }
          out.patterns = patterns
          out.steps = []
        }
        Err(e) => return Err(e)
      }
    }
  } else {
    let patterns : Array[PatternSpec] = []
    for pat in out.patterns {
      let mut needs_expand = false
      for step in pat.steps {
        if step.repeat_max > 1 {
          needs_expand = true
        }
      }
      if needs_expand {
        match expand_repeat_steps(pat.steps) {
          Ok(alts) =>
            for alt in alts {
              patterns.push(PatternSpec::{ steps: alt, })
            }
          Err(e) => return Err(e)
        }
      } else {
        patterns.push(pat)
      }
    }
    if patterns.length() > 8 {
      return Err(
        "repeat expansion produces \{patterns.length()} patterns; at most 8 are supported",
      )
    }
    out.patterns = patterns
  }
  if out.key_ttl_ms > 0L && out.key_ttl_ms < out.within_ms {
    return Err("key_ttl_ms must be 0 (disabled) or >= within_ms")
  }
  Ok(out)
}

///|
fn predicate_signature(p : Predicate) -> Json {
  let m : Map[String, Json] = Map([])
  m["op"] = Json::string(p.op)
  if p.op != "any" {
    m["field"] = Json::string(p.field)
  }
  if p.has_value {
    m["value"] = p.value
  }
  Json::object(m)
}

///|
fn pattern_count(cfg : SeqConfig) -> Int32 {
  if cfg.patterns.length() > 0 {
    cfg.patterns.length()
  } else {
    1
  }
}

///|
fn pattern_steps(cfg : SeqConfig, pattern : Int32) -> Array[StepSpec] {
  if cfg.patterns.length() > 0 &&
    pattern >= 0 &&
    pattern < cfg.patterns.length() {
    cfg.patterns[pattern.to_int()].steps
  } else {
    cfg.steps
  }
}

///|
fn parse_patterns(value : Json) -> Result[Array[PatternSpec], String] {
  let items = match value {
    Array(items) => items
    _ => return Err("patterns must be an array")
  }
  if items.length() < 1 || items.length() > 8 {
    return Err("patterns must contain between 1 and 8 patterns")
  }
  let out : Array[PatternSpec] = []
  for pi, item in items {
    let obj = match item {
      Object(obj) => obj
      _ => return Err("patterns[\{pi}] must be an object")
    }
    for key in obj.keys() {
      if key != "steps" {
        return Err("patterns[\{pi}] has unknown config key \{key}")
      }
    }
    let steps_json = match obj.get("steps") {
      Some(v) => v
      None => return Err("patterns[\{pi}].steps is required")
    }
    match parse_steps(steps_json) {
      Ok(steps) => out.push(PatternSpec::{ steps, })
      Err(e) => return Err("patterns[\{pi}]: \{e}")
    }
  }
  Ok(out)
}

///|
fn steps_signature(steps : Array[StepSpec]) -> Array[Json] {
  let out : Array[Json] = []
  for step in steps {
    let preds : Array[Json] = []
    for p in step.predicates {
      preds.push(predicate_signature(p))
    }
    let captures : Array[Json] = []
    for path in step.captures {
      captures.push(Json::string(path))
    }
    let sm : Map[String, Json] = Map([])
    sm["where"] = Json::array(preds)
    sm["capture"] = Json::array(captures)
    if step.absent {
      sm["absent"] = Json::boolean(true)
    }
    out.push(Json::object(sm))
  }
  out
}

///|
fn signature_of(cfg : SeqConfig) -> Json {
  let m : Map[String, Json] = Map([])
  m["time_field"] = Json::string(cfg.time_field)
  m["time_format"] = Json::string(cfg.time_format)
  m["within_ms"] = Json::number(cfg.within_ms.to_double())
  if cfg.patterns.length() > 0 {
    let patterns : Array[Json] = []
    for pat in cfg.patterns {
      let pm : Map[String, Json] = Map([])
      pm["steps"] = Json::array(steps_signature(pat.steps))
      patterns.push(Json::object(pm))
    }
    m["patterns"] = Json::array(patterns)
  } else {
    m["steps"] = Json::array(steps_signature(cfg.steps))
  }
  Json::object(m)
}

///|
fn lookup_path(obj : Map[String, Json], path : String) -> Json? {
  let mut current = Json::object(obj)
  for segment in path.split(".") {
    let next = match current {
      Object(map) => map.get(segment.to_owned())
      _ => None
    }
    match next {
      Some(value) => current = value
      None => return None
    }
  }
  Some(current)
}

///|
fn is_scalar(v : Json) -> Bool {
  match v {
    String(_) => true
    Number(n, ..) => n.is_finite()
    True => true
    False => true
    Null => true
    _ => false
  }
}

///|
fn scalar_eq(a : Json, b : Json) -> Bool {
  match (a, b) {
    (String(x), String(y)) => x == y
    (Number(x, ..), Number(y, ..)) => x == y
    (True, True) => true
    (False, False) => true
    (Null, Null) => true
    _ => false
  }
}

///|
fn in_literal(field_value : Json, literal : Json) -> Bool {
  match literal {
    Array(items) => {
      if !is_scalar(field_value) {
        return false
      }
      for item in items {
        if scalar_eq(field_value, item) {
          return true
        }
      }
      false
    }
    _ => false
  }
}

///|
fn predicate_matches(pred : Predicate, obj : Map[String, Json]) -> Bool {
  match pred.op {
    "any" => true
    "exists" =>
      match lookup_path(obj, pred.field) {
        Some(_) => true
        None => false
      }
    "not_exists" =>
      match lookup_path(obj, pred.field) {
        Some(_) => false
        None => true
      }
    "eq" =>
      match lookup_path(obj, pred.field) {
        Some(v) => scalar_eq(v, pred.value)
        None => false
      }
    "ne" =>
      match lookup_path(obj, pred.field) {
        Some(v) => is_scalar(v) && !scalar_eq(v, pred.value)
        None => false
      }
    "in" =>
      match lookup_path(obj, pred.field) {
        Some(v) => in_literal(v, pred.value)
        None => false
      }
    "not_in" =>
      match lookup_path(obj, pred.field) {
        Some(v) => is_scalar(v) && !in_literal(v, pred.value)
        None => false
      }
    "lt" | "le" | "gt" | "ge" =>
      match (lookup_path(obj, pred.field), pred.value) {
        (Some(Number(a, ..)), Number(b, ..)) =>
          if pred.op == "lt" {
            a < b
          } else if pred.op == "le" {
            a <= b
          } else if pred.op == "gt" {
            a > b
          } else {
            a >= b
          }
        _ => false
      }
    _ => false
  }
}

///|
fn step_matches(step : StepSpec, obj : Map[String, Json]) -> Bool {
  for p in step.predicates {
    if !predicate_matches(p, obj) {
      return false
    }
  }
  true
}

///|
fn captures_of(step : StepSpec, obj : Map[String, Json]) -> Map[String, Json] {
  let fields : Map[String, Json] = Map([])
  for path in step.captures {
    fields[path] = match lookup_path(obj, path) {
      Some(v) => v
      None => Json::null()
    }
  }
  fields
}

///|
fn event_time(
  cfg : SeqConfig,
  obj : Map[String, Json],
) -> Result[Int64, String] {
  let raw = match lookup_path(obj, cfg.time_field) {
    Some(v) => v
    None => return Err("event-time field \{cfg.time_field} is missing")
  }
  if cfg.time_format == "iso8601" {
    let text = match raw {
      String(text) => text
      _ =>
        return Err("event-time field \{cfg.time_field} must be ISO-8601 text")
    }
    if !text.has_suffix("Z") {
      return Err(
        "event-time field \{cfg.time_field} must be UTC ISO-8601 text ending in Z",
      )
    }
    let ms = match @sdk.parse_iso8601_ms(text) {
      Ok(ms) => ms
      Err(e) => return Err("event-time field \{cfg.time_field}: \{e}")
    }
    if ms < 0L || ms > MAX_SAFE_MS {
      return Err(
        "event-time field \{cfg.time_field} must be between 0 and 9007199254740991 ms",
      )
    }
    return Ok(ms)
  }
  match raw {
    Number(n, ..) => {
      if !n.is_finite() || n < 0.0 || n > MAX_SAFE_MS.to_double() {
        return Err(
          "event-time field \{cfg.time_field} must be non-negative whole epoch milliseconds",
        )
      }
      let ms = n.to_int64()
      if ms.to_double() != n {
        return Err(
          "event-time field \{cfg.time_field} must be non-negative whole epoch milliseconds",
        )
      }
      Ok(ms)
    }
    _ =>
      return Err(
        "event-time field \{cfg.time_field} must be a non-negative integer",
      )
  }
}

///|
fn write_capture_fields(
  sb : StringBuilder,
  captures : Array[String],
  fields : Map[String, Json],
) -> Unit {
  sb.write_string("{")
  for i, path in captures {
    if i > 0 {
      sb.write_string(",")
    }
    sb.write_string(Json::string(path).stringify())
    sb.write_string(":")
    match fields.get(path) {
      Some(v) => sb.write_string(v.stringify())
      None => sb.write_string("null")
    }
  }
  sb.write_string("}")
}

///|
/// Renders one complete match. The record shape is fixed and the captured
/// fields follow capture declaration order.
fn render_match(
  cfg : SeqConfig,
  group : String,
  seq : Int64,
  events : Array[AttemptEvent],
  pattern : Int32,
  absent_step : Int32,
  absent_deadline : Int64,
  absent_at : Int64,
) -> Result[String, String] {
  if events.length() == 0 {
    return Err("internal: a match has no events")
  }
  let first_ts = events[0].t
  let last_ts = events[events.length() - 1].t
  let sb = StringBuilder()
  sb.write_string("{\"schema\":\"moonflux.sequence.match.v1\",\"group\":")
  sb.write_string(Json::string(group).stringify())
  sb.write_string(",\"seq\":")
  sb.write_string(seq.to_string())
  if cfg.patterns.length() > 0 {
    sb.write_string(",\"pattern\":")
    sb.write_string(pattern.to_string())
  }
  sb.write_string(",\"first_ts\":")
  sb.write_string(first_ts.to_string())
  sb.write_string(",\"last_ts\":")
  sb.write_string(last_ts.to_string())
  sb.write_string(",\"steps\":[")
  for i, ev in events {
    if i > 0 {
      sb.write_string(",")
    }
    sb.write_string("{\"step\":")
    sb.write_string(i.to_string())
    sb.write_string(",\"ts\":")
    sb.write_string(ev.t.to_string())
    sb.write_string(",\"fields\":")
    write_capture_fields(sb, pattern_steps(cfg, pattern)[i].captures, ev.fields)
    sb.write_string("}")
  }
  sb.write_string("]")
  if absent_step >= 0 {
    sb.write_string(",\"absent\":{\"step\":")
    sb.write_string(absent_step.to_string())
    sb.write_string(",\"deadline\":")
    sb.write_string(absent_deadline.to_string())
    sb.write_string(",\"at\":")
    sb.write_string(absent_at.to_string())
    sb.write_string("}")
  }
  sb.write_string("}")
  let value = sb.to_string()
  if value.length() > cfg.max_state_bytes.to_int() {
    return Err(
      "match for group '\{group}' seq \{seq} would be \{value.length()} bytes, exceeding max_state_bytes \{cfg.max_state_bytes}; no output or state was written",
    )
  }
  Ok(value)
}

///|
fn emit_match(
  cfg : SeqConfig,
  group : String,
  seq : Int64,
  events : Array[AttemptEvent],
  pattern : Int32,
  r : @protocol.Record,
  out : Array[@protocol.Record],
) -> Result[Unit, String] {
  let value = match render_match(cfg, group, seq, events, pattern, -1, 0L, 0L) {
    Ok(value) => value
    Err(e) => return Err(e)
  }
  let last_ts = events[events.length() - 1].t
  out.push(@protocol.Record::{
    timestamp: last_ts,
    key: r.key,
    value: @utf8.encode(value),
    headers: r.headers,
  })
  Ok(())
}

///|
/// Emits a completed attempt whose terminal step was negative (ABSENT): the
/// positive events are rendered as usual and an `absent` object records the
/// forbidden step, its deadline and the watermark (or finish deadline) that
/// satisfied it. The record key is the group, not the control record's key.
fn emit_absent_match(
  cfg : SeqConfig,
  group : String,
  seq : Int64,
  events : Array[AttemptEvent],
  pattern : Int32,
  deadline : Int64,
  at : Int64,
  out : Array[@protocol.Record],
) -> Result[Unit, String] {
  let absent_step = pattern_steps(cfg, pattern).length() - 1
  let value = match
    render_match(cfg, group, seq, events, pattern, absent_step, deadline, at) {
    Ok(value) => value
    Err(e) => return Err(e)
  }
  out.push(@protocol.Record::{
    timestamp: deadline,
    key: @utf8.encode(group),
    value: @utf8.encode(value),
    headers: [],
  })
  Ok(())
}

///|
/// Processes one accepted (non-late) event for a group. The caller has already
/// checked/raised the group watermark and recorded the event time.
fn process_event(
  cfg : SeqConfig,
  group : String,
  ks : KeyState,
  obj : Map[String, Json],
  ts : Int64,
  r : @protocol.Record,
  out : Array[@protocol.Record],
) -> Result[Unit, String] {
  // 1. Expire attempts that cannot complete within within_ms, then advance the
  // surviving attempts in creation order. One event advances each attempt by
  // at most one step, and never advances an attempt started by this event.
  let mut expired_now = 0L
  let survivors : Array[Attempt] = []
  for a in ks.attempts {
    let steps = pattern_steps(cfg, a.pattern)
    if ts - a.ev[0].t > cfg.within_ms {
      expired_now += 1L
      continue
    }
    let step_index = a.ev.length()
    if step_index >= steps.length() {
      return Err("internal: stored attempt already has all steps")
    }
    let step = steps[step_index]
    if step.absent {
      // A matching event violates the negative terminal step; a non-matching
      // event leaves the attempt pending until the watermark closes it.
      if step_matches(step, obj) {
        expired_now += 1L
      } else {
        survivors.push(a)
      }
    } else if step_matches(step, obj) {
      let evs = a.ev.copy()
      evs.push(AttemptEvent::{ t: ts, fields: captures_of(step, obj), })
      if evs.length() == steps.length() {
        let next_seq = ks.seq + 1L
        ks.seq = next_seq
        match emit_match(cfg, group, next_seq, evs, a.pattern, r, out) {
          Ok(_) => ()
          Err(e) => return Err(e)
        }
      } else {
        survivors.push(Attempt::{ ev: evs, pattern: a.pattern, })
      }
    } else {
      survivors.push(a)
    }
  }
  ks.expired += expired_now
  ks.attempts = survivors

  // 2. Start a new attempt only after advancing old ones; a newly started
  // attempt cannot also be advanced by this event. Every pattern is tried.
  let pattern_len = pattern_count(cfg)
  for pattern in 0..<pattern_len {
    let steps = pattern_steps(cfg, pattern)
    let first = steps[0]
    if step_matches(first, obj) {
      let ev = AttemptEvent::{ t: ts, fields: captures_of(first, obj), }
      if steps.length() == 1 {
        let next_seq = ks.seq + 1L
        ks.seq = next_seq
        match emit_match(cfg, group, next_seq, [ev], pattern, r, out) {
          Ok(_) => ()
          Err(e) => return Err(e)
        }
      } else if ks.attempts.length() >= cfg.max_active.to_int() {
        return Err(
          "active attempt limit max_active=\{cfg.max_active} reached for group '\{group}' at event time \{ts}; refusing rather than evicting a candidate (raise max_active or narrow the pattern)",
        )
      } else {
        ks.attempts.push(Attempt::{ ev: [ev], pattern, })
      }
    }
  }
  Ok(())
}

///|
fn mark_touched(
  key : String,
  touched : Array[String],
  touched_set : Map[String, Bool],
) -> Unit {
  match touched_set.get(key) {
    Some(_) => ()
    None => {
      touched_set[key] = true
      touched.push(key)
    }
  }
}

///|
fn parse_control(value : Bytes) -> Result[(Bool, Int64), String] {
  let text = @utf8.decode_lossy(value[0:value.length()])
  let parsed = match (Ok(@json.parse(text)) catch { e => Err(e) }) {
    Ok(json) => json
    Err(e) => return Err("watermark control record is not JSON: \{e}")
  }
  let obj = match parsed {
    Object(obj) => obj
    _ => return Err("watermark control record must be a JSON object")
  }
  for key in obj.keys() {
    if key != "finish" && key != "watermark" {
      return Err("watermark control record has unknown field \{key}")
    }
  }
  match obj.get("finish") {
    Some(True) => {
      match obj.get("watermark") {
        Some(_) =>
          return Err(
            "watermark control record must not combine finish and watermark",
          )
        None => ()
      }
      Ok((true, 0L))
    }
    Some(_) => Err("watermark control finish must be true")
    None => {
      let raw = match obj.get("watermark") {
        Some(v) => v
        None =>
          return Err(
            "watermark control record needs \"watermark\" (number) or \"finish\":true",
          )
      }
      match raw {
        Number(n, ..) => {
          if !n.is_finite() || n < 0.0 || n > MAX_SAFE_MS.to_double() {
            return Err(
              "watermark control must be a non-negative whole millisecond value",
            )
          }
          let wm = n.to_int64()
          if wm.to_double() != n {
            return Err(
              "watermark control must be a non-negative whole millisecond value",
            )
          }
          Ok((false, wm))
        }
        _ =>
          Err(
            "watermark control record needs \"watermark\" (number) or \"finish\":true",
          )
      }
    }
  }
}

///|
/// Applies one explicit watermark or finish to a group. Returns true when the
/// state changed and must be written back. No matches are emitted.

///|
/// True when this control record should remove the group's whole state: the
/// key TTL is enabled, this is not a finish record, and the group's last
/// accepted event is at least key_ttl_ms behind the current watermark. Called
/// after apply_control so ks.wm already reflects the new watermark.
fn control_ttl_expired(
  cfg : SeqConfig,
  ks : KeyState,
  finish : Bool,
  watermark : Int64,
) -> Bool {
  if cfg.key_ttl_ms <= 0L || finish {
    return false
  }
  let w = if watermark > ks.wm { watermark } else { ks.wm }
  ks.last_ts + cfg.key_ttl_ms <= w
}

///|
fn apply_control(
  cfg : SeqConfig,
  group : String,
  ks : KeyState,
  finish : Bool,
  watermark : Int64,
  out : Array[@protocol.Record],
) -> Result[Bool, String] {
  if finish {
    let mut changed = false
    for a in ks.attempts {
      let steps = pattern_steps(cfg, a.pattern)
      let step_index = a.ev.length()
      if step_index < steps.length() && steps[step_index].absent {
        let deadline = a.ev[0].t + cfg.within_ms
        let next_seq = ks.seq + 1L
        ks.seq = next_seq
        match
          emit_absent_match(
            cfg,
            group,
            next_seq,
            a.ev,
            a.pattern,
            deadline,
            deadline,
            out,
          ) {
          Ok(_) => ()
          Err(e) => return Err(e)
        }
        changed = true
      } else {
        ks.expired += 1L
        changed = true
      }
    }
    ks.attempts = []
    return Ok(changed)
  }
  let mut changed = false
  if watermark > ks.wm {
    ks.wm = watermark
    changed = true
  }
  let survivors : Array[Attempt] = []
  let mut expired_now = 0L
  for a in ks.attempts {
    let steps = pattern_steps(cfg, a.pattern)
    let step_index = a.ev.length()
    if step_index < steps.length() && steps[step_index].absent {
      let deadline = a.ev[0].t + cfg.within_ms
      if watermark >= deadline {
        let next_seq = ks.seq + 1L
        ks.seq = next_seq
        match
          emit_absent_match(
            cfg,
            group,
            next_seq,
            a.ev,
            a.pattern,
            deadline,
            watermark,
            out,
          ) {
          Ok(_) => ()
          Err(e) => return Err(e)
        }
        changed = true
      } else {
        survivors.push(a)
      }
    } else if watermark > a.ev[0].t && watermark - a.ev[0].t > cfg.within_ms {
      expired_now += 1L
    } else {
      survivors.push(a)
    }
  }
  if expired_now > 0L {
    ks.expired += expired_now
    ks.attempts = survivors
    changed = true
  } else {
    ks.attempts = survivors
  }
  Ok(changed)
}

///|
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
fn check_members(
  obj : Map[String, Json],
  allowed : Array[String],
  what : String,
) -> Result[Unit, String] {
  for key in obj.keys() {
    if !allowed.contains(key) {
      return Err("\{what} has unknown member \{key}")
    }
  }
  Ok(())
}

///|
fn state_text(cfg : SeqConfig, ks : KeyState) -> Result[String, String] {
  let sb = StringBuilder()
  sb.write_string("{\"v\":3,\"sig\":")
  sb.write_string(signature_of(cfg).stringify())
  sb.write_string(",\"wm\":")
  sb.write_string(ks.wm.to_string())
  sb.write_string(",\"seq\":")
  sb.write_string(ks.seq.to_string())
  sb.write_string(",\"late_dropped\":")
  sb.write_string(ks.late_dropped.to_string())
  sb.write_string(",\"expired\":")
  sb.write_string(ks.expired.to_string())
  sb.write_string(",\"last_ts\":")
  sb.write_string(ks.last_ts.to_string())
  sb.write_string(",\"attempts\":[")
  for i, a in ks.attempts {
    if i > 0 {
      sb.write_string(",")
    }
    sb.write_string("{\"p\":")
    sb.write_string(a.pattern.to_string())
    sb.write_string(",\"ev\":[")
    let steps = pattern_steps(cfg, a.pattern)
    for j, ev in a.ev {
      if j > 0 {
        sb.write_string(",")
      }
      sb.write_string("{\"t\":")
      sb.write_string(ev.t.to_string())
      sb.write_string(",\"f\":")
      write_capture_fields(sb, steps[j].captures, ev.fields)
      sb.write_string("}")
    }
    sb.write_string("]}")
  }
  sb.write_string("]}")
  let value = sb.to_string()
  if value.length() > cfg.max_state_bytes.to_int() {
    return Err(
      "state would be \{value.length()} bytes, exceeding max_state_bytes \{cfg.max_state_bytes}; no state was written",
    )
  }
  Ok(value)
}

///|
fn parse_attempt_event(
  steps : Array[StepSpec],
  step_index : Int32,
  item : Json,
  wm : Int64,
  what : String,
) -> Result[AttemptEvent, String] {
  let obj = match item {
    Object(obj) => obj
    _ => return Err("\{what} must be an object")
  }
  match check_members(obj, ["t", "f"], what) {
    Ok(_) => ()
    Err(e) => return Err(e)
  }
  let t = match obj.get("t") {
    Some(v) =>
      match json_i64(v, "\{what}.t") {
        Ok(t) => t
        Err(e) => return Err(e)
      }
    None => return Err("\{what}.t is missing")
  }
  if t < 0L || t > MAX_SAFE_MS {
    return Err("\{what}.t must be between 0 and 9007199254740991 ms")
  }
  if t > wm {
    return Err("\{what}.t is later than the state watermark \{wm}")
  }
  let f = match obj.get("f") {
    Some(Object(f)) => f
    Some(_) => return Err("\{what}.f must be an object")
    None => return Err("\{what}.f is missing")
  }
  let captures = steps[step_index].captures
  let fields : Map[String, Json] = Map([])
  for path in captures {
    match f.get(path) {
      Some(v) => fields[path] = v
      None => return Err("\{what}.f is missing capture field \{path}")
    }
  }
  for key in f.keys() {
    if !captures.contains(key) {
      return Err("\{what}.f has unexpected field \{key}")
    }
  }
  Ok(AttemptEvent::{ t, fields, })
}

///|
fn parse_state(cfg : SeqConfig, text : String) -> Result[KeyState, String] {
  if text.length() > cfg.max_state_bytes.to_int() {
    return Err(
      "state is \{text.length()} bytes, exceeding max_state_bytes \{cfg.max_state_bytes}",
    )
  }
  let parsed = match (Ok(@json.parse(text)) catch { e => Err(e) }) {
    Ok(json) => json
    Err(e) => return Err("sequence state is not JSON: \{e}")
  }
  let obj = match parsed {
    Object(obj) => obj
    _ => return Err("sequence state envelope must be a JSON object")
  }
  let version = match obj.get("v") {
    Some(v) =>
      match json_i64(v, "sequence state version") {
        Ok(v) => v
        Err(e) => return Err(e)
      }
    None => return Err("sequence state has no version")
  }
  if version != 1L && version != 2L && version != 3L {
    return Err("unknown sequence state version \{version}")
  }
  let allowed = if version >= 2L {
    ["v", "sig", "wm", "seq", "late_dropped", "expired", "last_ts", "attempts"]
  } else {
    ["v", "sig", "wm", "seq", "late_dropped", "expired", "attempts"]
  }
  match check_members(obj, allowed, "sequence state") {
    Ok(_) => ()
    Err(e) => return Err(e)
  }
  let sig = match obj.get("sig") {
    Some(v) => v
    None => return Err("sequence state has no configuration signature")
  }
  if sig != signature_of(cfg) {
    return Err(
      "sequence state was written for a different configuration; use a new state topic or clear the old state",
    )
  }
  let wm = match obj.get("wm") {
    Some(v) =>
      match json_i64(v, "sequence state wm") {
        Ok(v) => v
        Err(e) => return Err(e)
      }
    None => return Err("sequence state has no wm")
  }
  if wm < 0L || wm > MAX_SAFE_MS {
    return Err("sequence state wm must be between 0 and 9007199254740991 ms")
  }
  let seq = match obj.get("seq") {
    Some(v) =>
      match json_i64(v, "sequence state seq") {
        Ok(v) => v
        Err(e) => return Err(e)
      }
    None => return Err("sequence state has no seq")
  }
  if seq < 0L {
    return Err("sequence state seq must be non-negative")
  }
  let late_dropped = match obj.get("late_dropped") {
    Some(v) =>
      match json_i64(v, "sequence state late_dropped") {
        Ok(v) => v
        Err(e) => return Err(e)
      }
    None => return Err("sequence state has no late_dropped")
  }
  if late_dropped < 0L {
    return Err("sequence state late_dropped must be non-negative")
  }
  let expired = match obj.get("expired") {
    Some(v) =>
      match json_i64(v, "sequence state expired") {
        Ok(v) => v
        Err(e) => return Err(e)
      }
    None => return Err("sequence state has no expired")
  }
  if expired < 0L {
    return Err("sequence state expired must be non-negative")
  }
  let last_ts = if version >= 2L {
    match obj.get("last_ts") {
      Some(v) =>
        match json_i64(v, "sequence state last_ts") {
          Ok(t) => t
          Err(e) => return Err(e)
        }
      None => return Err("sequence state has no last_ts")
    }
  } else {
    // v1 had no last-seen field: use its watermark as a conservative upper
    // bound on last activity; the next accepted event lowers no clock.
    wm
  }
  if last_ts < 0L || last_ts > MAX_SAFE_MS {
    return Err(
      "sequence state last_ts must be between 0 and 9007199254740991 ms",
    )
  }
  let raw_attempts = match obj.get("attempts") {
    Some(Array(items)) => items
    Some(_) => return Err("sequence state attempts must be an array")
    None => return Err("sequence state has no attempts array")
  }
  if raw_attempts.length() > cfg.max_active.to_int() {
    return Err(
      "sequence state holds \{raw_attempts.length()} active attempts, exceeding max_active \{cfg.max_active}",
    )
  }
  let attempts : Array[Attempt] = []
  for ai, item in raw_attempts {
    let aobj = match item {
      Object(obj) => obj
      _ => return Err("sequence state attempt \{ai} must be an object")
    }
    let pattern = if version == 3L {
      match aobj.get("p") {
        Some(v) =>
          match json_i64(v, "sequence state attempt \{ai}.p") {
            Ok(p) =>
              if p < 0L || p >= pattern_count(cfg).to_int64() {
                return Err("sequence state attempt \{ai}.p is out of range")
              } else {
                p.to_int()
              }
            Err(e) => return Err(e)
          }
        None => return Err("sequence state attempt \{ai}.p is missing")
      }
    } else {
      0
    }
    match
      check_members(
        aobj,
        if version == 3L {
          ["p", "ev"]
        } else {
          ["ev"]
        },
        "sequence state attempt \{ai}",
      ) {
      Ok(_) => ()
      Err(e) => return Err(e)
    }
    let raw_ev = match aobj.get("ev") {
      Some(Array(items)) => items
      Some(_) => return Err("sequence state attempt \{ai}.ev must be an array")
      None => return Err("sequence state attempt \{ai}.ev is missing")
    }
    if raw_ev.length() == 0 {
      return Err("sequence state attempt \{ai} has no events")
    }
    let steps = pattern_steps(cfg, pattern)
    if raw_ev.length() >= steps.length() {
      return Err(
        "sequence state attempt \{ai} has \{raw_ev.length()} events, but a complete attempt is never stored",
      )
    }
    let evs : Array[AttemptEvent] = []
    let mut prev_t = 0L
    for j, raw in raw_ev {
      let ev = match
        parse_attempt_event(
          steps,
          j,
          raw,
          wm,
          "sequence state attempt \{ai} event \{j}",
        ) {
        Ok(ev) => ev
        Err(e) => return Err(e)
      }
      if j > 0 && ev.t < prev_t {
        return Err(
          "sequence state attempt \{ai} has decreasing event time at event \{j}",
        )
      }
      prev_t = ev.t
      evs.push(ev)
    }
    let first_ts = evs[0].t
    let last_ts = evs[evs.length() - 1].t
    if last_ts - first_ts > cfg.within_ms {
      return Err(
        "sequence state attempt \{ai} spans \{last_ts - first_ts} ms, exceeding within_ms \{cfg.within_ms}",
      )
    }
    attempts.push(Attempt::{ ev: evs, pattern, })
  }
  Ok(KeyState::{ wm, seq, late_dropped, expired, last_ts, attempts, })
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
  if config.length() > MAX_CONFIG_BYTES {
    return -1
  }
  let raw = match @sdk.parse_config(config) {
    Ok(raw) => raw
    Err(_) => return -1
  }
  // "{}" is accepted only so operator verify/describe can prove the module
  // loads. A real pipeline must configure steps; state_apply refuses the
  // unconfigured instance by name.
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
    name: "sequence",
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
    name: "sequence",
    process: fn(state_in, records) {
      let cfg = match active_config() {
        Ok(cfg) => cfg
        Err(e) => return Err(e)
      }
      if cfg.steps.length() == 0 && cfg.patterns.length() == 0 {
        return Err(
          "sequence is not configured (steps is required; {} only proves the module loads)",
        )
      }
      // An empty pull must not manufacture state or clobber an accumulator.
      if records.length() == 0 {
        let no_updates : Array[@operator.StateEntry] = []
        let no_out : Array[@protocol.Record] = []
        return Ok((no_updates, no_out))
      }
      let states : Map[String, KeyState] = Map([])
      let state_keys : Array[String] = []
      for entry in state_in {
        let key = match
          (Ok(@utf8.decode(entry.key[0:entry.key.length()])) catch {
            e => Err(e)
          }) {
          Ok(text) => text
          Err(_) => return Err("state key is not UTF-8 text")
        }
        if key.length() == 0 {
          return Err("state key must not be empty")
        }
        if states.contains(key) {
          return Err("state input has duplicate key \{key}")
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
      let touched_set : Map[String, Bool] = Map([])

      // A watermark/finish control record is host-injected and always arrives
      // as the sole record of its call, together with every state entry of
      // this node. Refuse a mixed call rather than guessing.
      let mut has_control = false
      for r in records {
        if r.key.length() == 0 {
          return Err(
            "sequence needs a key on every record (use operator-keyfield or operator-keyconst for a global pattern)",
          )
        }
        let group = match
          (Ok(@utf8.decode(r.key[0:r.key.length()])) catch { e => Err(e) }) {
          Ok(text) => text
          Err(_) => return Err("record key is not UTF-8 text")
        }
        if group == @operator.WATERMARK_KEY {
          has_control = true
        }
      }
      if has_control && records.length() != 1 {
        return Err(
          "watermark control record must be the only record in its apply call",
        )
      }

      if has_control {
        let r = records[0]
        let (finish, watermark) = match parse_control(r.value) {
          Ok(pair) => pair
          Err(e) => return Err(e)
        }
        for key in state_keys {
          let ks = states[key]
          let changed = match
            apply_control(cfg, key, ks, finish, watermark, out) {
            Ok(changed) => changed
            Err(e) => return Err(e)
          }
          // Event-time key TTL: after the watermark is past the group's last
          // accepted event + ttl, drop the whole group with a tombstone. The
          // attempt expiry above runs first so matched/expired counts settle.
          if control_ttl_expired(cfg, ks, finish, watermark) {
            let _ = states.remove(key)
            mark_touched(key, touched, touched_set)
            continue
          }
          if changed {
            mark_touched(key, touched, touched_set)
          }
        }
      } else {
        for r in records {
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
          let mut fresh = false
          let ks = match states.get(group) {
            Some(ks) => ks
            None => {
              let state = new_key_state()
              states[group] = state
              fresh = true
              state
            }
          }
          if !fresh && ts < ks.wm {
            if cfg.late == "drop" {
              ks.late_dropped += 1L
              mark_touched(group, touched, touched_set)
              continue
            }
            return Err(
              "late record for group '\{group}': event time \{ts} is older than group watermark \{ks.wm} (late=reject)",
            )
          }
          if ts > ks.wm {
            ks.wm = ts
          }
          if ts > ks.last_ts {
            ks.last_ts = ts
          }
          match process_event(cfg, group, ks, obj, ts, r, out) {
            Ok(_) => ()
            Err(e) => return Err(e)
          }
          mark_touched(group, touched, touched_set)
        }
      }

      let updates : Array[@operator.StateEntry] = []
      for key in touched {
        match states.get(key) {
          Some(ks) => {
            let text = match state_text(cfg, ks) {
              Ok(text) => text
              Err(e) => return Err("state for \{key}: \{e}")
            }
            updates.push(@operator.StateEntry::{
              key: @utf8.encode(key),
              value: @utf8.encode(text),
            })
          }
          None =>
            // Explicit tombstone for an expired key (TTL): replay removes it.
            updates.push(@operator.StateEntry::{
              key: @utf8.encode(key),
              value: b"",
            })
        }
      }
      // The host adapter caps the result envelope at MAX_BATCH_BYTES. Check
      // the same envelope here so a CEP fan-out fails as a named operator
      // error instead of returning an oversized buffer.
      let envelope = @operator.encode_state_payload(updates, out)
      if envelope.length() > @protocol.MAX_BATCH_BYTES.to_int() {
        return Err(
          "sequence result would be \{envelope.length()} bytes, exceeding the host batch budget MAX_BATCH_BYTES=\{@protocol.MAX_BATCH_BYTES}; reduce max_active/captures or input batch size",
        )
      }
      Ok((updates, out))
    },
  }
  let _ = @sdk.run_stateful(run, input)
  @sdk.buffered_output()
}

///|
fn main {
  let _ = mf_op_state_abi_version()
}
