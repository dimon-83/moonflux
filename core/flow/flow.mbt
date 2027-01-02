// SPDX-License-Identifier: Apache-2.0
// FlowSpec v1 (M1): a declarative pipeline document.
//
// M1 deliberately supports one source, one `consecutive` rule, one step and
// one result with a topic store plus webhook subscriptions. Everything else
// is rejected by name so a document can never be half-understood. The output
// is a CompiledFlow: concrete operator id@version + config pairs that the host
// resolves through the operator catalog into a runtime PipelineSpec.

///|
#derive(Debug, Eq)
pub(all) struct FlowIssue {
  path : String
  code : String
  message : String
}

///|
/// Internal checked error carrying one or more issues; public entry points
/// turn it back into `Result`.
suberror FlowFailure {
  FlowFailure(Array[FlowIssue])
}

///|
#derive(Debug, Eq)
pub(all) struct CompiledTransform {
  operator_id : String
  version : String
  config : Json
}

///|
pub(all) struct CompiledSubscription {
  url : String
  headers : Json
  ca : String
}

///|
pub(all) struct CompiledOutput {
  topic : String
  key : String
  subscriptions : Array[CompiledSubscription]
}

///|
/// The rule-level `notify` hint of a FlowSpec rule: a boolean shorthand or
/// `{"enabled": bool, "reason": string}`. `reason` is "" when absent. It only
/// affects projection when `result_bus` is declared; it is still validated
/// (and stored) when it is not.
#derive(Debug, Eq, Show)
pub(all) struct NotifyHint {
  enabled : Bool
  reason : String
}

///|
/// One E2 `kind:"operator"` rule. The core compiler records the requested
/// catalog `id@version`; the host (which owns the embedded catalog) checks
/// that the operator exists, is keyed and declares TTL support (`state.ttl`).
pub(all) struct CompiledOperatorRequirement {
  rule_name : String
  spec : String
}

///|
/// One node of a compiled FlowSpec DAG. Operator nodes stay unresolved
/// `CompiledTransform`s so the host can resolve the catalog to a builtin or a
/// wasm module exactly as it does for linear rules; `DagRaw` carries an
/// mbel-record/join transform document; `DagSink` carries a topic sink.
#derive(Debug, Eq)
pub(all) enum CompiledDagNodeKind {
  DagOperator(CompiledTransform)
  DagRaw(Json)
  DagSink(Json)
}

///|
#derive(Debug, Eq)
pub(all) struct CompiledDagNode {
  id : String
  kind : CompiledDagNodeKind
}

///|
#derive(Debug, Eq)
pub(all) struct CompiledDagEdge {
  from : String
  to : String
  when : String?
}

///|
/// A FlowSpec rule's place in a DAG: the first node records enter (the rule's
/// `when` filter when present, otherwise its keyfield node) and the tail node
/// whose output leaves the rule (operator or post/HAVING filter).
#derive(Debug, Eq)
pub(all) struct CompiledDagRule {
  name : String
  first_node : String
  tail_node : String
}

///|
/// W3 single-task DAG: a multi-rule FlowSpec with a top-level `dag` compiles
/// to one `spec.graph` task. Node and edge ids are generated deterministically
/// (`p0..` prefix transforms, `r<i>-...` rule chains in sorted rule-name order,
/// `o<j>` result sinks in sorted result-name order).
#derive(Debug, Eq)
pub(all) struct CompiledDag {
  routing : String
  on_no_match : String
  nodes : Array[CompiledDagNode]
  edges : Array[CompiledDagEdge]
  rules : Array[CompiledDagRule]
}

///|
pub(all) struct CompiledFlow {
  id : String
  /// Task name: the flow id for the legacy single-task shape, or
  /// `<flow-id>-r<index>` for the multi-rule/multi-result shape.
  task_name : String
  title : String
  source : Json
  /// Extra source name -> connector JSON (join right inputs); empty object when none.
  extra_sources : Json
  /// Validated mbel-record/join transform documents applied before the rule
  /// operators (same shape as PipelineSpec transforms).
  pre_transforms : Array[Json]
  /// Post-rule transforms (e.g. aggregate HAVING filter) applied after the
  /// rule operators and before the sink.
  post_transforms : Array[Json]
  /// Optional dead-letter topic for mbel-record on_error="dead_letter".
  dead_letter : String?
  /// Optional host watermark policy (`{"idle_ms":N,"eof_flush":bool}`),
  /// validated by PipelineSpec and passed through to every compiled task.
  watermark : Json?
  /// Opt-in per-sink outbox (`delivery.outbox`): batch/sink progress lives in
  /// the state topic and retries resume only unfinished sinks. Still
  /// at-least-once; the receiver must be idempotent.
  outbox : Bool
  data_topic : String
  state_topic : String
  result_topic : String
  result_key : String
  transforms : Array[CompiledTransform]
  subscriptions : Array[CompiledSubscription]
  /// All result outputs of this task (one per result sharing the rule); the
  /// scalar result_* / subscriptions fields mirror the first output.
  outputs : Array[CompiledOutput]
  /// FlowSpec `result_bus` (None = result log keeps the flat business records).
  result_bus : @result.ResultBusConfig?
  /// The rule name of this task (the rule operators were compiled from).
  rule_name : String
  /// Optional rule-level `notify` hint.
  rule_notify : NotifyHint?
  /// Sorted field names of the result schema this task emits (the host uses
  /// them to pick a default `event_time_field` for result_bus).
  result_schema_fields : Array[String]
  /// Rule-level `when` filter as an mbel-record document, or None. The same
  /// document is also the last entry of `pre_transforms` for linear flows; it
  /// is exposed separately so a FlowSpec DAG can place it inside the rule
  /// chain instead of the shared prefix.
  rule_when : Json?
  /// E2 operator rules in this task. Empty for the four legacy rule kinds.
  operator_rules : Array[CompiledOperatorRequirement]
  /// W3 single-task DAG; None for linear flows (including multi-rule flows
  /// without a top-level `dag`).
  dag : CompiledDag?
}

///|
priv struct FlowSourceInfo {
  connector : Json
  schema_name : String
  schema : Map[String, FieldDef]
  key_field : String
  event_time : String
  time_format : String
}

///|
fn issue(path : String, code : String, message : String) -> Array[FlowIssue] {
  [FlowIssue::{ path, code, message, }]
}

///|
fn[T] fail_flow(
  path : String,
  code : String,
  message : String,
) -> T raise FlowFailure {
  raise FlowFailure::FlowFailure(issue(path, code, message))
}

///|
fn valid_flow_id(s : String) -> Bool {
  let n = s.length()
  if n == 0 || n > 63 {
    return false
  }
  for i in 0..<n {
    let c = s[i]
    let ok = if i == 0 || i == n - 1 {
      (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9')
    } else {
      (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-'
    }
    if !ok {
      return false
    }
  }
  true
}

///|
fn valid_ident(s : String) -> Bool {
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
fn req_positive_int(
  obj : Map[String, Json],
  key : String,
  path : String,
) -> Int64 raise FlowFailure {
  match obj.get(key) {
    Some(v) =>
      match v {
        Number(n, ..) => {
          let i = n.to_int64()
          if i.to_double() != n || i <= 0L {
            fail_flow(
              "\{path}.\{key}",
              "bad-value",
              "must be a positive integer",
            )
          }
          i
        }
        _ => fail_flow("\{path}.\{key}", "bad-type", "must be a number")
      }
    None => fail_flow("\{path}.\{key}", "missing-field", "required")
  }
}

///|
fn clone_map(src : Map[String, Json]) -> Map[String, Json] {
  let out : Map[String, Json] = {}
  for k, v in src {
    out[k] = v
  }
  out
}

///|
fn unknown_keys(
  map : Map[String, Json],
  allowed : Array[String],
  path : String,
) -> Unit raise FlowFailure {
  for key in map.keys() {
    if !allowed.contains(key) {
      fail_flow(path, "unknown-field", "unknown field \{key}")
    }
  }
}

///|
fn req_string(
  map : Map[String, Json],
  key : String,
  path : String,
) -> String raise FlowFailure {
  match map.get(key) {
    Some(String(text)) => text
    Some(_) => fail_flow("\{path}.\{key}", "bad-type", "must be a string")
    None => fail_flow("\{path}.\{key}", "missing-field", "required string")
  }
}

///|
fn req_object(
  map : Map[String, Json],
  key : String,
  path : String,
) -> Map[String, Json] raise FlowFailure {
  match map.get(key) {
    Some(Object(obj)) => obj
    Some(_) => fail_flow("\{path}.\{key}", "bad-type", "must be an object")
    None => fail_flow("\{path}.\{key}", "missing-field", "required object")
  }
}

///|
fn req_array(
  map : Map[String, Json],
  key : String,
  path : String,
) -> Array[Json] raise FlowFailure {
  match map.get(key) {
    Some(Array(items)) => items
    Some(_) => fail_flow("\{path}.\{key}", "bad-type", "must be an array")
    None => fail_flow("\{path}.\{key}", "missing-field", "required array")
  }
}

///|
fn req_int(json : Json, path : String) -> Int64 raise FlowFailure {
  match json {
    Number(n, ..) => {
      let i = n.to_int64()
      if i.to_double() == n {
        i
      } else {
        fail_flow(path, "bad-value", "must be an integer")
      }
    }
    _ => fail_flow(path, "bad-type", "must be a number")
  }
}

///|
fn is_numeric_type(ty : String) -> Bool {
  ty == "float" || ty == "int" || ty == "int64" || ty == "number"
}

///|
fn is_known_type(ty : String) -> Bool {
  ty == "string" ||
  ty == "float" ||
  ty == "int" ||
  ty == "int64" ||
  ty == "number" ||
  ty == "bool" ||
  ty == "datetime" ||
  ty == "enum" ||
  ty == "object" ||
  ty == "array"
}

///|
priv struct FieldDef {
  ty : String
}

///|
fn parse_schemas(
  raw : Map[String, Json],
) -> Map[String, Map[String, FieldDef]] raise FlowFailure {
  let out : Map[String, Map[String, FieldDef]] = {}
  for name, value in raw {
    let def = match value {
      Object(def) => def
      _ => fail_flow("schemas.\{name}", "bad-type", "must be an object")
    }
    unknown_keys(def, ["fields", "key"], "schemas.\{name}")
    let fields = req_object(def, "fields", "schemas.\{name}")
    let parsed : Map[String, FieldDef] = {}
    for field, fval in fields {
      let fobj = match fval {
        Object(obj) => obj
        _ =>
          fail_flow(
            "schemas.\{name}.fields.\{field}",
            "bad-type",
            "must be an object",
          )
      }
      unknown_keys(
        fobj,
        ["type", "optional", "values", "description"],
        "schemas.\{name}.fields.\{field}",
      )
      let ty = req_string(fobj, "type", "schemas.\{name}.fields.\{field}")
      if !is_known_type(ty) {
        fail_flow(
          "schemas.\{name}.fields.\{field}.type",
          "bad-value",
          "unknown type '\{ty}'",
        )
      }
      match fobj.get("optional") {
        None | Some(True) | Some(False) => ()
        _ =>
          fail_flow(
            "schemas.\{name}.fields.\{field}.optional",
            "bad-type",
            "must be a boolean",
          )
      }
      match fobj.get("values") {
        None | Some(Array(_)) => ()
        _ =>
          fail_flow(
            "schemas.\{name}.fields.\{field}.values",
            "bad-type",
            "must be an array",
          )
      }
      parsed[field] = FieldDef::{ ty, }
    }
    match def.get("key") {
      None => ()
      Some(String(k)) =>
        if !parsed.contains(k) {
          fail_flow(
            "schemas.\{name}.key",
            "bad-value",
            "key field '\{k}' is not declared in fields",
          )
        }
      Some(_) =>
        fail_flow("schemas.\{name}.key", "bad-type", "must be a string")
    }
    out[name] = parsed
  }
  out
}

///|
fn parse_bucket(json : Json) -> Int64 raise FlowFailure {
  match json {
    String("1h") | String("60m") | String("3600s") => 3600000L
    Number(n, ..) => {
      let i = n.to_int64()
      if i.to_double() == n && i > 0L {
        i
      } else {
        fail_flow(
          "rules.bucket", "bad-value", "must be a positive millisecond count",
        )
      }
    }
    _ =>
      fail_flow(
        "rules.bucket", "bad-value", "must be \"1h\" (or \"60m\", \"3600s\", a positive millisecond count)",
      )
  }
}

///|

///|
/// True code-unit lexicographic order for two field names. MoonBit's built-in
/// `String::compare` compares lengths first (so "type" would sort before
/// "alertId"), which is not what "sorted field names" means to a reader.
fn field_name_compare(a : String, b : String) -> Int32 {
  let na = a.length()
  let nb = b.length()
  let n = if na < nb { na } else { nb }
  let mut i = 0
  while i < n {
    let ca = a.unsafe_charcode_at(i)
    let cb = b.unsafe_charcode_at(i)
    if ca < cb {
      return -1
    }
    if ca > cb {
      return 1
    }
    i = i + 1
  }
  if na < nb {
    -1
  } else if na > nb {
    1
  } else {
    0
  }
}

///|

///|
/// Parses a rule timeout duration: a positive millisecond number or a string
/// with an explicit unit (`ms`, `s`, `m`, `h`). Used by the absence rule,
/// whose semantics need arbitrary durations rather than the bucket's
/// historical three spellings. The result is multiplied in Int64 and refused
/// on overflow or non-positive values.
fn parse_timeout_ms(json : Json) -> Int64 raise FlowFailure {
  match json {
    Number(n, ..) => {
      let i = n.to_int64()
      if i.to_double() == n && i > 0L && i <= 9007199254740991L {
        i
      } else {
        fail_flow(
          "rules.timeout", "bad-value", "must be a positive millisecond count",
        )
      }
    }
    String(text) => {
      let n = text.length()
      if n < 2 {
        fail_flow(
          "rules.timeout", "bad-value", "must be a positive duration such as 30s, 5m, 1h or 5000ms",
        )
      }
      let (digits, mult) = if text.has_suffix("ms") {
        (text[0:n - 2].to_owned(), 1L)
      } else if text.has_suffix("s") {
        (text[0:n - 1].to_owned(), 1000L)
      } else if text.has_suffix("m") {
        (text[0:n - 1].to_owned(), 60000L)
      } else if text.has_suffix("h") {
        (text[0:n - 1].to_owned(), 3600000L)
      } else {
        fail_flow("rules.timeout", "bad-value", "must end with ms, s, m or h")
      }
      if digits.length() == 0 {
        fail_flow("rules.timeout", "bad-value", "must be a positive duration")
      }
      let mut value = 0L
      for i = 0; i < digits.length(); i = i + 1 {
        let c = digits[i]
        if c < '0' || c > '9' {
          fail_flow(
            "rules.timeout", "bad-value", "duration must be digits followed by a unit",
          )
        }
        let d = (c.to_int() - '0'.to_int()).to_int64()
        // Keep well below Int64 overflow before multiplying by the unit.
        if value > 9007199254740991L / 10L {
          fail_flow("rules.timeout", "bad-value", "duration is too large")
        }
        value = value * 10L + d
      }
      if value <= 0L || value > 9007199254740991L / mult {
        fail_flow("rules.timeout", "bad-value", "duration is too large or zero")
      }
      value * mult
    }
    _ =>
      fail_flow(
        "rules.timeout", "bad-type", "must be a number or a duration string",
      )
  }
}

///|
/// A projection ledger topic must differ from the task's data, state and
/// result topics: a ledger inside the result/data log is a ring, and a ledger
/// in the state log would corrupt recovery.
fn check_result_bus_ledger(
  bus : @result.ResultBusConfig?,
  data_topic : String,
  state_topic : String,
  result_topics : Array[String],
) -> Unit raise FlowFailure {
  match bus {
    None => ()
    Some(cfg) =>
      match cfg.ledger_topic {
        None => ()
        Some(ledger) => {
          if ledger == data_topic {
            fail_flow(
              "result_bus.ledger_topic",
              "bad-value",
              "ledger topic must differ from the data topic '\{data_topic}'",
            )
          }
          if ledger == state_topic {
            fail_flow(
              "result_bus.ledger_topic",
              "bad-value",
              "ledger topic must differ from the state topic '\{state_topic}'",
            )
          }
          for result_topic in result_topics {
            if ledger == result_topic {
              fail_flow(
                "result_bus.ledger_topic",
                "bad-value",
                "ledger topic must differ from the result topic '\{result_topic}'",
              )
            }
          }
        }
      }
  }
}

///|

///|
/// Validates one FlowSpec sequence pattern's steps. `base` is the JSON path
/// prefix (e.g. rules.r.steps or rules.r.patterns[0].steps). The sequence
/// operator still performs the full init validation; this catches structural
/// and obvious predicate errors at plan time.
fn validate_flow_sequence_steps(
  steps_json : Array[Json],
  base : String,
) -> Unit raise FlowFailure {
  if steps_json.length() == 0 || steps_json.length() > 16 {
    fail_flow(base, "bad-value", "steps must contain 1..16 steps")
  }
  let valid_ops = [
    "eq", "ne", "lt", "le", "gt", "ge", "in", "not_in", "exists", "not_exists", "any",
  ]
  for i, item in steps_json {
    let spath = "\{base}[\{i}]"
    let sobj = match item {
      Object(obj) => obj
      _ => fail_flow(spath, "bad-type", "must be an object")
    }
    unknown_keys(sobj, ["where", "capture", "absent", "repeat"], spath)
    let absent = match sobj.get("absent") {
      None => false
      Some(True) => true
      Some(False) => false
      Some(_) =>
        fail_flow("\{spath}.absent", "bad-type", "absent must be a boolean")
    }
    match sobj.get("repeat") {
      None => ()
      Some(Object(robj)) => {
        unknown_keys(robj, ["min", "max"], "\{spath}.repeat")
        let rmin = req_positive_int(robj, "min", "\{spath}.repeat")
        let rmax = req_positive_int(robj, "max", "\{spath}.repeat")
        if rmin < 1L || rmax < 1L || rmin > 8L || rmax > 8L {
          fail_flow(
            "\{spath}.repeat",
            "bad-value",
            "repeat min/max must be integers 1..8",
          )
        }
        if rmax < rmin {
          fail_flow(
            "\{spath}.repeat.max",
            "bad-value",
            "repeat max must be >= min",
          )
        }
        if absent {
          fail_flow(
            "\{spath}.repeat",
            "bad-value",
            "repeat cannot repeat an absent step",
          )
        }
      }
      Some(_) =>
        fail_flow(
          "\{spath}.repeat",
          "bad-type",
          "repeat must be an object {min,max}",
        )
    }
    if absent && i != steps_json.length() - 1 {
      fail_flow(
        "\{spath}.absent",
        "bad-value",
        "absent is only allowed on the last step",
      )
    }
    let where_json = req_array(sobj, "where", spath)
    if where_json.length() == 0 || where_json.length() > 8 {
      fail_flow(
        "\{spath}.where",
        "bad-value",
        "where must contain 1..8 predicates",
      )
    }
    for j, pitem in where_json {
      let ppath = "\{spath}.where[\{j}]"
      let pobj = match pitem {
        Object(obj) => obj
        _ => fail_flow(ppath, "bad-type", "must be an object")
      }
      unknown_keys(pobj, ["field", "op", "value"], ppath)
      let op = req_string(pobj, "op", ppath)
      if !valid_ops.contains(op) {
        fail_flow(
          "\{ppath}.op",
          "bad-value",
          "op must be eq, ne, lt, le, gt, ge, in, not_in, exists, not_exists or any",
        )
      }
      if op != "any" && !pobj.contains("field") {
        fail_flow("\{ppath}.field", "missing-field", "required")
      }
    }
    match sobj.get("capture") {
      None => ()
      Some(Array(caps)) =>
        if caps.length() > 8 {
          fail_flow(
            "\{spath}.capture",
            "bad-value",
            "capture accepts at most 8 fields",
          )
        } else {
          for cap in caps {
            match cap {
              String(_) => ()
              _ =>
                fail_flow(
                  "\{spath}.capture",
                  "bad-type",
                  "capture must be an array of strings",
                )
            }
          }
        }
      Some(_) => fail_flow("\{spath}.capture", "bad-type", "must be an array")
    }
  }
  let last_absent = match steps_json[steps_json.length() - 1] {
    Object(m) => m.get("absent") is Some(True)
    _ => false
  }
  if last_absent && steps_json.length() < 2 {
    fail_flow(
      base, "bad-value", "an absent step needs at least one positive step before it",
    )
  }
}

///|
fn compile_flow_inner(text : String) -> CompiledFlow raise FlowFailure {
  let root = @json.parse(text) catch {
    e => raise FlowFailure::FlowFailure(issue("$", "invalid-json", "\{e}"))
  }
  let top = match root {
    Object(obj) => obj
    _ => fail_flow("$", "bad-type", "document must be a JSON object")
  }
  unknown_keys(
    top,
    [
      "version", "id", "title", "mode", "connection", "schemas", "sources", "rules",
      "steps", "results", "execution", "transforms", "dead_letter", "watermark",
      "delivery", "result_bus",
    ],
    "$",
  )
  match top.get("version") {
    Some(Number(n, ..)) =>
      if n.to_int64() != 1L || n != 1.0 {
        fail_flow("version", "bad-value", "only version 1 is supported")
      }
    _ => fail_flow("version", "missing-field", "required number 1")
  }
  let id = req_string(top, "id", "$")
  if !valid_flow_id(id) {
    fail_flow(
      "id", "bad-name", "must be a DNS-1123 label ([a-z0-9]([-a-z0-9]*[a-z0-9])?, max 63)",
    )
  }
  let title = match top.get("title") {
    Some(String(text)) => text
    None => id
    Some(_) => fail_flow("title", "bad-type", "must be a string")
  }
  let mode = req_string(top, "mode", "$")
  if mode != "stream" {
    fail_flow("mode", "unsupported", "M1 supports mode \"stream\" only")
  }
  match top.get("connection") {
    None | Some(String(_)) => ()
    _ => fail_flow("connection", "bad-type", "must be a string")
  }
  let schemas = parse_schemas(req_object(top, "schemas", "$"))
  let dead_letter : String? = match top.get("dead_letter") {
    None => None
    Some(Object(o)) => {
      unknown_keys(o, ["topic"], "dead_letter")
      let topic = req_string(o, "topic", "dead_letter")
      if !@spec.valid_topic_name(topic) {
        fail_flow(
          "dead_letter.topic", "bad-name", "must be 1..128 of [a-z0-9._-] (ASCII)",
        )
      }
      Some(topic)
    }
    Some(_) =>
      fail_flow(
        "dead_letter", "bad-type", "must be an object {\"topic\": \"...\"}",
      )
  }
  // ---- result_bus (optional): Result Bus projection declared once per flow ----
  let result_bus : @result.ResultBusConfig? = match top.get("result_bus") {
    None => None
    Some(Object(obj)) =>
      match @result.parse_result_bus(obj, "result_bus") {
        Ok(cfg) => {
          match cfg.ledger_topic {
            Some(topic) =>
              if !@spec.valid_topic_name(topic) {
                fail_flow(
                  "result_bus.ledger_topic", "bad-name", "must be 1..128 of [a-z0-9._-] (ASCII)",
                )
              }
            None => ()
          }
          Some(cfg)
        }
        Err(issues) => {
          let mapped : Array[FlowIssue] = []
          for iss in issues {
            mapped.push(FlowIssue::{
              path: iss.path,
              code: iss.code,
              message: iss.message,
            })
          }
          raise FlowFailure::FlowFailure(mapped)
        }
      }
    Some(_) => fail_flow("result_bus", "bad-type", "must be an object")
  }
  let watermark : Json? = top.get("watermark")
  let outbox : Bool = match top.get("delivery") {
    None => false
    Some(Object(o)) => {
      unknown_keys(o, ["outbox"], "delivery")
      match o.get("outbox") {
        None => false
        Some(True) => true
        Some(False) => false
        Some(_) =>
          fail_flow("delivery.outbox", "bad-type", "outbox must be a boolean")
      }
    }
    Some(_) =>
      fail_flow(
        "delivery", "bad-type", "must be an object {\"outbox\": <bool>}",
      )
  }
  // ---- sources (the rule's input is the primary/left source; every other
  // source is a join right input named by spec.transforms' join.right) ----
  let sources = req_object(top, "sources", "$")
  if sources.length() == 0 {
    fail_flow("sources", "missing-field", "at least one source is required")
  }
  let source_infos : Map[String, FlowSourceInfo] = {}
  for name, src_value in sources {
    let path = "sources.\{name}"
    let src = match src_value {
      Object(obj) => obj
      _ => fail_flow(path, "bad-type", "must be an object")
    }
    unknown_keys(
      src,
      ["connector", "schema", "key", "eventTime", "timeFormat", "start"],
      path,
    )
    let connector = match src.get("connector") {
      Some(Object(obj)) => Json::object(clone_map(obj))
      _ =>
        fail_flow(
          "\{path}.connector",
          "bad-type",
          "must be an object ({type:'http'|'file'|...})",
        )
    }
    let connector_type = match connector.value("type") {
      Some(String(t)) => t
      _ =>
        fail_flow(
          "\{path}.connector.type",
          "missing-field",
          "required connector type",
        )
    }
    if connector_type != "http" &&
      connector_type != "file" &&
      connector_type != "mqtt" &&
      connector_type != "kafka" &&
      connector_type != "topic" &&
      connector_type != "group" {
      fail_flow(
        "\{path}.connector.type",
        "unsupported",
        "connectors: http, file, mqtt, kafka, topic, group",
      )
    }
    if connector_type == "topic" {
      match connector.value("name") {
        Some(String(topic_name)) =>
          if !@spec.valid_topic_name(topic_name) {
            fail_flow(
              "\{path}.connector.name",
              "bad-name",
              "topic name must be 1..128 of [a-z0-9._-]",
            )
          }
        _ =>
          fail_flow(
            "\{path}.connector.name",
            "missing-field",
            "topic sources require a name",
          )
      }
      match connector.value("from") {
        None | Some(String("beginning")) | Some(String("end")) => ()
        Some(Number(n, ..)) =>
          if n < 0.0 || n.to_int64().to_double() != n {
            fail_flow(
              "\{path}.connector.from",
              "bad-value",
              "from must be \"beginning\", \"end\", or a non-negative offset",
            )
          }
        Some(_) =>
          fail_flow(
            "\{path}.connector.from",
            "bad-value",
            "from must be \"beginning\", \"end\", or a non-negative offset",
          )
      }
    }
    if connector_type == "group" {
      match connector.value("name") {
        Some(String(topic_name)) =>
          if !@spec.valid_topic_name(topic_name) {
            fail_flow(
              "\{path}.connector.name",
              "bad-name",
              "topic name must be 1..128 of [a-z0-9._-]",
            )
          }
        _ =>
          fail_flow(
            "\{path}.connector.name",
            "missing-field",
            "group sources require a topic name",
          )
      }
      match connector.value("group") {
        Some(String(group_name)) =>
          if !@spec.valid_topic_name(group_name) {
            fail_flow(
              "\{path}.connector.group",
              "bad-name",
              "group name must be 1..128 of [a-z0-9._-]",
            )
          }
        _ =>
          fail_flow(
            "\{path}.connector.group",
            "missing-field",
            "group sources require a group",
          )
      }
    }
    let schema_name = req_string(src, "schema", path)
    let sample_schema = match schemas.get(schema_name) {
      Some(s) => s
      None =>
        fail_flow(
          "\{path}.schema",
          "bad-value",
          "unknown schema '\{schema_name}'",
        )
    }
    let key_fields = req_array(src, "key", path)
    if key_fields.length() != 1 {
      fail_flow(
        "\{path}.key",
        "unsupported",
        "M1 supports exactly one key field",
      )
    }
    let key_field = match key_fields[0] {
      String(field) => field
      _ => fail_flow("\{path}.key[0]", "bad-type", "must be a string")
    }
    match sample_schema.get(key_field) {
      Some(def) =>
        if def.ty != "string" {
          fail_flow(
            "\{path}.key[0]",
            "bad-value",
            "key field '\{key_field}' must be a string field",
          )
        }
      None =>
        fail_flow(
          "\{path}.key[0]",
          "bad-value",
          "key field '\{key_field}' is not in schema \{schema_name}",
        )
    }
    let event_time = req_string(src, "eventTime", path)
    match sample_schema.get(event_time) {
      Some(def) =>
        if def.ty != "datetime" && def.ty != "string" {
          fail_flow(
            "\{path}.eventTime",
            "bad-value",
            "eventTime field must be datetime or string",
          )
        }
      None =>
        fail_flow(
          "\{path}.eventTime",
          "bad-value",
          "eventTime field '\{event_time}' is not in schema \{schema_name}",
        )
    }
    let time_format = match src.get("timeFormat") {
      Some(String(fmt)) =>
        if fmt == "iso8601" || fmt == "epoch_ms" {
          fmt
        } else {
          fail_flow(
            "\{path}.timeFormat",
            "bad-value",
            "must be iso8601 or epoch_ms",
          )
        }
      None => "iso8601"
      Some(_) => fail_flow("\{path}.timeFormat", "bad-type", "must be a string")
    }
    match src.get("start") {
      None | Some(String(_)) => ()
      _ => fail_flow("\{path}.start", "bad-type", "must be a string")
    }
    source_infos[name] = FlowSourceInfo::{
      connector,
      schema_name,
      schema: sample_schema,
      key_field,
      event_time,
      time_format,
    }
  }
  // ---- rule (exactly one `consecutive` rule in M1) ----
  let rules = req_object(top, "rules", "$")
  if rules.length() != 1 {
    fail_flow("rules", "unsupported", "M1 supports exactly one rule")
  }
  let mut rule_name = ""
  for name, _ in rules {
    rule_name = name
  }
  let rule = match rules.get(rule_name) {
    Some(Object(obj)) => obj
    _ => fail_flow("rules.\{rule_name}", "bad-type", "must be an object")
  }
  let kind = req_string(rule, "kind", "rules.\{rule_name}")
  if kind != "consecutive" &&
    kind != "aggregate" &&
    kind != "absent" &&
    kind != "sequence" &&
    kind != "operator" {
    fail_flow(
      "rules.\{rule_name}.kind",
      "unsupported",
      "supported rule kinds: consecutive, aggregate, absent, sequence, operator",
    )
  }
  let when_filter : Json? = match rule.get("when") {
    None => None
    Some(String(text)) =>
      if text.length() == 0 {
        fail_flow(
          "rules.\{rule_name}.when",
          "bad-value",
          "when must not be empty",
        )
      } else {
        let filter : Map[String, Json] = {}
        filter["type"] = Json::string("mbel-record")
        filter["filter"] = Json::string(text)
        Some(Json::object(filter))
      }
    Some(_) =>
      fail_flow("rules.\{rule_name}.when", "bad-type", "must be a string")
  }
  if kind == "consecutive" {
    unknown_keys(
      rule,
      [
        "kind", "input", "when", "condition", "by", "bucket", "count", "gap", "late",
        "quality", "key_ttl", "emits", "notify",
      ],
      "rules.\{rule_name}",
    )
  } else if kind == "aggregate" {
    unknown_keys(
      rule,
      [
        "kind", "input", "when", "window", "aggregates", "having", "late", "key_ttl",
        "emits", "notify",
      ],
      "rules.\{rule_name}",
    )
  } else if kind == "sequence" {
    unknown_keys(
      rule,
      [
        "kind", "input", "when", "within", "key_ttl", "late", "maxActive", "maxStateBytes",
        "steps", "patterns", "emits",
      ],
      "rules.\{rule_name}",
    )
  } else if kind == "operator" {
    unknown_keys(
      rule,
      [
        "kind", "input", "when", "operator", "config", "key_ttl", "emits", "notify",
      ],
      "rules.\{rule_name}",
    )
  } else {
    unknown_keys(
      rule,
      ["kind", "input", "when", "timeout", "key_ttl", "late", "emits"],
      "rules.\{rule_name}",
    )
  }
  // Rule-level notify hint: `true`/`false` or {"enabled": bool, "reason": str}.
  // Validated always, even without result_bus (a malformed hint is a typo, not
  // a dormant field); it only influences projection when result_bus is set.
  let rule_notify : NotifyHint? = match rule.get("notify") {
    None => None
    Some(True) => Some(NotifyHint::{ enabled: true, reason: "", })
    Some(False) => Some(NotifyHint::{ enabled: false, reason: "", })
    Some(Object(obj)) => {
      unknown_keys(obj, ["enabled", "reason"], "rules.\{rule_name}.notify")
      let enabled = match obj.get("enabled") {
        Some(True) => true
        Some(False) => false
        Some(_) =>
          fail_flow(
            "rules.\{rule_name}.notify.enabled",
            "bad-type",
            "must be a boolean",
          )
        None =>
          fail_flow(
            "rules.\{rule_name}.notify.enabled",
            "missing-field",
            "required boolean (a notify object requires enabled)",
          )
      }
      let reason = match obj.get("reason") {
        None => ""
        Some(String(text)) => text
        Some(_) =>
          fail_flow(
            "rules.\{rule_name}.notify.reason",
            "bad-type",
            "must be a string",
          )
      }
      Some(NotifyHint::{ enabled, reason, })
    }
    Some(_) =>
      fail_flow(
        "rules.\{rule_name}.notify",
        "bad-type",
        "must be a boolean or an object {\"enabled\": bool, \"reason\": string}",
      )
  }
  let input = req_string(rule, "input", "rules.\{rule_name}")
  let primary = match source_infos.get(input) {
    Some(info) => info
    None =>
      fail_flow(
        "rules.\{rule_name}.input",
        "bad-value",
        "rule input must name one of the declared sources",
      )
  }
  let schema_name = primary.schema_name
  let sample_schema = primary.schema
  let key_field = primary.key_field
  let event_time = primary.event_time
  let time_format = primary.time_format
  // Extra sources are join right inputs; their names live in spec.sources.
  let extra_sources : Map[String, Json] = {}
  for name, info in source_infos {
    if name != input {
      extra_sources[name] = info.connector
    }
  }
  // Pre-rule transforms are the same mbel-record/join documents PipelineSpec
  // accepts. Validate them through @spec.parse_spec on a synthetic pipeline so
  // the FlowSpec and PipelineSpec rules cannot drift; only those two transform
  // kinds are allowed here (the rule operators stay compiled by FlowSpec).
  let pre_transforms : Array[Json] = match top.get("transforms") {
    None => []
    Some(Array(items)) => {
      for i, item in items {
        let obj = match item {
          Object(obj) => obj
          _ => fail_flow("transforms[\{i}]", "bad-type", "must be an object")
        }
        let ty = match obj.get("type") {
          Some(String(t)) => t
          _ =>
            fail_flow(
              "transforms[\{i}].type",
              "missing-field",
              "required transform type",
            )
        }
        if ty != "mbel-record" && ty != "join" {
          fail_flow(
            "transforms[\{i}].type",
            "unsupported",
            "FlowSpec transforms support mbel-record and join only",
          )
        }
      }
      items
    }
    Some(_) => fail_flow("transforms", "bad-type", "must be an array")
  }
  match when_filter {
    Some(filter) => pre_transforms.push(filter)
    None => ()
  }
  if pre_transforms.length() > 0 ||
    extra_sources.length() > 0 ||
    watermark is Some(_) {
    let pdoc : Map[String, Json] = {}
    pdoc["apiVersion"] = Json::string("moonflux.io/v1alpha1")
    pdoc["kind"] = Json::string("Pipeline")
    let pmeta : Map[String, Json] = {}
    pmeta["name"] = Json::string(id)
    pdoc["metadata"] = Json::object(pmeta)
    let pspec : Map[String, Json] = {}
    pspec["source"] = primary.connector
    if extra_sources.length() > 0 {
      pspec["sources"] = Json::object(extra_sources)
    }
    pspec["transforms"] = Json::array(pre_transforms)
    let ptopic : Map[String, Json] = {}
    let primary_topic = match primary.connector.value("type") {
      Some(String("topic")) | Some(String("group")) =>
        match primary.connector.value("name") {
          Some(String(n)) => n
          _ => "flow-validation"
        }
      _ => "flow-validation"
    }
    ptopic["name"] = Json::string(primary_topic)
    pspec["topic"] = Json::object(ptopic)
    let psink : Map[String, Json] = {}
    psink["type"] = Json::string("stdout")
    pspec["sink"] = Json::object(psink)
    // join state is durable, so the synthetic pipeline declares a dummy state
    // topic (FlowSpec itself requires execution.state.topic separately)
    let pstate : Map[String, Json] = {}
    pstate["topic"] = Json::string("flow-validation-state")
    pspec["state"] = Json::object(pstate)
    match dead_letter {
      Some(topic) => {
        let pdead : Map[String, Json] = {}
        pdead["topic"] = Json::string(topic)
        pspec["dead_letter"] = Json::object(pdead)
      }
      None => ()
    }
    match watermark {
      Some(w) => pspec["watermark"] = w
      None => ()
    }
    pdoc["spec"] = Json::object(pspec)
    match @spec.parse_spec(Json::object(pdoc).stringify()) {
      Ok(_) => ()
      Err(errors) => {
        let issues : Array[FlowIssue] = []
        for e in errors {
          let path = if e.path.has_prefix("$.spec.") {
            e.path[7:e.path.length()].to_owned()
          } else {
            e.path
          }
          issues.push(FlowIssue::{ path, code: e.code, message: e.message, })
        }
        raise FlowFailure::FlowFailure(issues)
      }
    }
  }
  let mut result_schema_name = ""
  let mut result_schema : Map[String, FieldDef] = {}
  let mut aggregate_config : Json? = None
  let post_transforms : Array[Json] = []
  let mut cond_field = ""
  let mut cond_op = ""
  let mut cond_value = 0.0
  let mut bucket_ms = 0L
  let mut count = 0L
  let mut late = ""
  let mut quality_field = ""
  let mut good_quality : Json = Json::array([])
  let mut event_firing = ""
  let mut event_resolved = ""
  let mut firing_status = ""
  let mut resolved_status = ""
  let mut absent_timeout_ms = 0L
  let mut absent_key_ttl_ms = 0L
  let mut absent_late = ""
  let mut sequence_config : Json? = None
  let mut consecutive_key_ttl_ms = 0L
  let mut aggregate_key_ttl_ms = 0L
  // E2 operator rule: catalog id@version plus the config FlowSpec will hand to
  // the operator (user config with time/TTL fields injected).
  let mut operator_id = ""
  let mut operator_version = ""
  let mut operator_config : Json? = None
  if kind == "aggregate" {
    let wpath = "rules.\{rule_name}.window"
    let window = req_object(rule, "window", "rules.\{rule_name}")
    let wtype = req_string(window, "type", wpath)
    aggregate_key_ttl_ms = match rule.get("key_ttl") {
      None => 0L
      Some(v) => parse_timeout_ms(v)
    }
    if aggregate_key_ttl_ms > 0L && wtype == "count" {
      fail_flow(
        "rules.\{rule_name}.key_ttl",
        "bad-value",
        "key_ttl is not supported for count windows (no event time)",
      )
    }
    let cfg : Map[String, Json] = {}
    cfg["window"] = Json::string(wtype)
    cfg["late"] = Json::string(
      match rule.get("late") {
        None => "reject"
        Some(String(text)) =>
          if text == "reject" || text == "drop" {
            text
          } else {
            fail_flow(
              "rules.\{rule_name}.late",
              "bad-value",
              "late must be reject or drop",
            )
          }
        Some(_) =>
          fail_flow(
            "rules.\{rule_name}.late",
            "bad-type",
            "late must be a string",
          )
      },
    )
    match wtype {
      "tumbling" => {
        unknown_keys(window, ["type", "ms"], wpath)
        cfg["window_ms"] = Json::number(
          req_positive_int(window, "ms", wpath).to_double(),
        )
        cfg["time_field"] = Json::string(event_time)
        cfg["time_format"] = Json::string(time_format)
      }
      "hopping" => {
        unknown_keys(window, ["type", "ms", "hopMs"], wpath)
        cfg["window_ms"] = Json::number(
          req_positive_int(window, "ms", wpath).to_double(),
        )
        cfg["hop_ms"] = Json::number(
          req_positive_int(window, "hopMs", wpath).to_double(),
        )
        cfg["time_field"] = Json::string(event_time)
        cfg["time_format"] = Json::string(time_format)
      }
      "session" => {
        unknown_keys(window, ["type", "gapMs", "maxMs"], wpath)
        cfg["gap_ms"] = Json::number(
          req_positive_int(window, "gapMs", wpath).to_double(),
        )
        cfg["max_ms"] = Json::number(
          req_positive_int(window, "maxMs", wpath).to_double(),
        )
        cfg["time_field"] = Json::string(event_time)
        cfg["time_format"] = Json::string(time_format)
      }
      "sliding" => {
        unknown_keys(window, ["type", "ms"], wpath)
        cfg["window_ms"] = Json::number(
          req_positive_int(window, "ms", wpath).to_double(),
        )
        cfg["time_field"] = Json::string(event_time)
        cfg["time_format"] = Json::string(time_format)
      }
      "count" => {
        unknown_keys(window, ["type", "size", "interval"], wpath)
        let size = req_positive_int(window, "size", wpath)
        cfg["count_size"] = Json::number(size.to_double())
        let interval = match window.get("interval") {
          None => size
          Some(_) => req_positive_int(window, "interval", wpath)
        }
        if interval > size {
          fail_flow(
            "\{wpath}.interval",
            "bad-value",
            "interval must be <= size",
          )
        }
        cfg["count_interval"] = Json::number(interval.to_double())
      }
      _ =>
        fail_flow(
          "\{wpath}.type",
          "unsupported",
          "window type must be tumbling, hopping, session, count or sliding",
        )
    }
    let aggs = req_array(rule, "aggregates", "rules.\{rule_name}")
    if aggs.length() == 0 {
      fail_flow(
        "rules.\{rule_name}.aggregates",
        "bad-value",
        "aggregates must not be empty",
      )
    }
    let agg_json : Array[Json] = []
    let aliases : Array[String] = []
    for i, item in aggs {
      let apath = "rules.\{rule_name}.aggregates[\{i}]"
      let obj = match item {
        Object(obj) => obj
        _ => fail_flow(apath, "bad-type", "must be an object")
      }
      unknown_keys(obj, ["op", "field", "as"], apath)
      let op = req_string(obj, "op", apath)
      if op != "count" &&
        op != "sum" &&
        op != "avg" &&
        op != "min" &&
        op != "max" &&
        op != "collect" &&
        op != "stddev" {
        fail_flow(
          "\{apath}.op",
          "bad-value",
          "op must be count, sum, avg, min, max, collect or stddev",
        )
      }
      let alias = req_string(obj, "as", apath)
      if !valid_ident(alias) {
        fail_flow("\{apath}.as", "bad-value", "as must be an identifier")
      }
      if aliases.contains(alias) {
        fail_flow(
          "\{apath}.as",
          "bad-value",
          "duplicate aggregate alias '\{alias}'",
        )
      }
      aliases.push(alias)
      let field = match obj.get("field") {
        None => ""
        Some(String(field)) => field
        Some(_) => fail_flow("\{apath}.field", "bad-type", "must be a string")
      }
      if op != "count" && field.length() == 0 {
        fail_flow("\{apath}.field", "missing-field", "required for \{op}")
      }
      if field.length() > 0 {
        match sample_schema.get(field) {
          Some(def) =>
            if !is_numeric_type(def.ty) {
              fail_flow(
                "\{apath}.field",
                "bad-value",
                "field '\{field}' must be numeric",
              )
            }
          None =>
            fail_flow(
              "\{apath}.field",
              "bad-value",
              "field '\{field}' is not in schema \{schema_name}",
            )
        }
      }
      let am : Map[String, Json] = {}
      am["op"] = Json::string(op)
      am["as"] = Json::string(alias)
      if field.length() > 0 {
        am["field"] = Json::string(field)
      }
      agg_json.push(Json::object(am))
    }
    cfg["aggregates"] = Json::array(agg_json)
    cfg["key_ttl_ms"] = Json::number(aggregate_key_ttl_ms.to_double())
    aggregate_config = Some(Json::object(cfg))
    match rule.get("having") {
      None => ()
      Some(String(having)) =>
        if having.length() == 0 {
          fail_flow(
            "rules.\{rule_name}.having",
            "bad-value",
            "must not be empty",
          )
        } else {
          let post : Map[String, Json] = {}
          post["type"] = Json::string("mbel-record")
          post["filter"] = Json::string(having)
          post_transforms.push(Json::object(post))
        }
      Some(_) =>
        fail_flow("rules.\{rule_name}.having", "bad-type", "must be a string")
    }
    let emits = req_object(rule, "emits", "rules.\{rule_name}")
    unknown_keys(emits, ["schema"], "rules.\{rule_name}.emits")
    let schema_name = req_string(emits, "schema", "rules.\{rule_name}.emits")
    let schema = match schemas.get(schema_name) {
      Some(s) => s
      None =>
        fail_flow(
          "rules.\{rule_name}.emits.schema",
          "bad-value",
          "unknown schema '\{schema_name}'",
        )
    }
    result_schema_name = schema_name
    result_schema = schema
  } else if kind == "sequence" {
    let within_ms = parse_timeout_ms(
      match rule.get("within") {
        Some(v) => v
        None =>
          fail_flow("rules.\{rule_name}.within", "missing-field", "required")
      },
    )
    let seq_key_ttl_ms = match rule.get("key_ttl") {
      None => 0L
      Some(v) => parse_timeout_ms(v)
    }
    if seq_key_ttl_ms > 0L && seq_key_ttl_ms < within_ms {
      fail_flow(
        "rules.\{rule_name}.key_ttl",
        "bad-value",
        "key_ttl must be at least within when set",
      )
    }
    let seq_late = match rule.get("late") {
      None => "reject"
      Some(String(text)) =>
        if text == "reject" || text == "drop" {
          text
        } else {
          fail_flow(
            "rules.\{rule_name}.late",
            "bad-value",
            "late must be reject or drop",
          )
        }
      Some(_) =>
        fail_flow("rules.\{rule_name}.late", "bad-type", "must be a string")
    }
    let max_active = match rule.get("maxActive") {
      None => 8
      Some(Number(n, ..)) => {
        let i = n.to_int()
        if !n.is_finite() || i.to_double() != n || i < 1 || i > 64 {
          fail_flow(
            "rules.\{rule_name}.maxActive",
            "bad-value",
            "maxActive must be an integer between 1 and 64",
          )
        }
        i
      }
      Some(_) =>
        fail_flow(
          "rules.\{rule_name}.maxActive",
          "bad-type",
          "maxActive must be a number",
        )
    }
    let max_state_bytes = match rule.get("maxStateBytes") {
      None => 16384
      Some(Number(n, ..)) => {
        let i = n.to_int()
        if !n.is_finite() || i.to_double() != n || i < 16384 || i > 262144 {
          fail_flow(
            "rules.\{rule_name}.maxStateBytes",
            "bad-value",
            "maxStateBytes must be an integer between 16384 and 262144",
          )
        }
        i
      }
      Some(_) =>
        fail_flow(
          "rules.\{rule_name}.maxStateBytes",
          "bad-type",
          "maxStateBytes must be a number",
        )
    }
    let has_steps = rule.contains("steps")
    let has_patterns = rule.contains("patterns")
    if has_steps && has_patterns {
      fail_flow(
        "rules.\{rule_name}",
        "bad-value",
        "configure either steps or patterns, not both",
      )
    }
    if !has_steps && !has_patterns {
      fail_flow(
        "rules.\{rule_name}",
        "missing-field",
        "steps or patterns is required",
      )
    }
    let mut steps_json : Array[Json] = []
    let patterns_json : Array[Json] = []
    if has_steps {
      steps_json = req_array(rule, "steps", "rules.\{rule_name}")
      validate_flow_sequence_steps(steps_json, "rules.\{rule_name}.steps")
    } else {
      let pats = req_array(rule, "patterns", "rules.\{rule_name}")
      if pats.length() == 0 || pats.length() > 8 {
        fail_flow(
          "rules.\{rule_name}.patterns",
          "bad-value",
          "patterns must contain 1..8 patterns",
        )
      }
      for i, item in pats {
        let ppath = "rules.\{rule_name}.patterns[\{i}]"
        let pobj = match item {
          Object(obj) => obj
          _ => fail_flow(ppath, "bad-type", "must be an object")
        }
        unknown_keys(pobj, ["steps"], ppath)
        let ps = req_array(pobj, "steps", ppath)
        validate_flow_sequence_steps(ps, "\{ppath}.steps")
        patterns_json.push(Json::object(pobj))
      }
    }
    let emits = req_object(rule, "emits", "rules.\{rule_name}")
    unknown_keys(emits, ["schema"], "rules.\{rule_name}.emits")
    let schema_name = req_string(emits, "schema", "rules.\{rule_name}.emits")
    let schema = match schemas.get(schema_name) {
      Some(s) => s
      None =>
        fail_flow(
          "rules.\{rule_name}.emits.schema",
          "bad-value",
          "unknown schema '\{schema_name}'",
        )
    }
    result_schema_name = schema_name
    result_schema = schema
    let scfg : Map[String, Json] = {}
    scfg["time_field"] = Json::string(event_time)
    scfg["time_format"] = Json::string(time_format)
    scfg["within_ms"] = Json::number(within_ms.to_double())
    scfg["key_ttl_ms"] = Json::number(seq_key_ttl_ms.to_double())
    scfg["late"] = Json::string(seq_late)
    scfg["max_active"] = Json::number(max_active.to_double())
    scfg["max_state_bytes"] = Json::number(max_state_bytes.to_double())
    if has_steps {
      scfg["steps"] = Json::array(steps_json)
    } else {
      scfg["patterns"] = Json::array(patterns_json)
    }
    sequence_config = Some(Json::object(scfg))
  } else if kind == "absent" {
    absent_timeout_ms = parse_timeout_ms(
      match rule.get("timeout") {
        Some(v) => v
        None =>
          fail_flow("rules.\{rule_name}.timeout", "missing-field", "required")
      },
    )
    absent_key_ttl_ms = match rule.get("key_ttl") {
      None => 0L
      Some(v) => parse_timeout_ms(v)
    }
    if absent_key_ttl_ms > 0L && absent_key_ttl_ms < absent_timeout_ms {
      fail_flow(
        "rules.\{rule_name}.key_ttl",
        "bad-value",
        "key_ttl must be at least timeout when set",
      )
    }
    absent_late = match rule.get("late") {
      None => "reject"
      Some(String(text)) =>
        if text == "reject" || text == "drop" {
          text
        } else {
          fail_flow(
            "rules.\{rule_name}.late",
            "bad-value",
            "late must be reject or drop",
          )
        }
      Some(_) =>
        fail_flow("rules.\{rule_name}.late", "bad-type", "must be a string")
    }
    let emits = req_object(rule, "emits", "rules.\{rule_name}")
    unknown_keys(emits, ["schema"], "rules.\{rule_name}.emits")
    let schema_name = req_string(emits, "schema", "rules.\{rule_name}.emits")
    let schema = match schemas.get(schema_name) {
      Some(s) => s
      None =>
        fail_flow(
          "rules.\{rule_name}.emits.schema",
          "bad-value",
          "unknown schema '\{schema_name}'",
        )
    }
    result_schema_name = schema_name
    result_schema = schema
  } else if kind == "operator" {
    // E2: a generic rule over a catalog keyed stateful operator with declared
    // TTL support. FlowSpec owns key/time/TTL mapping; the operator owns the
    // rest of the config. Catalog existence and the keyed/TTL-capability
    // checks happen in the host, which carries the embedded catalog.
    let spec = req_string(rule, "operator", "rules.\{rule_name}")
    let (oid, oversion) = match spec.rev_split_once("@") {
      Some((id, version)) => (id.to_owned(), version.to_owned())
      None => ("", "")
    }
    if oid.length() == 0 ||
      oversion.length() == 0 ||
      oid.contains("@") ||
      oversion.contains("@") {
      fail_flow(
        "rules.\{rule_name}.operator",
        "bad-value",
        "operator must be a catalog id@version (e.g. std.counter@1.0.0)",
      )
    }
    operator_id = oid
    operator_version = oversion
    let user_config : Map[String, Json] = match rule.get("config") {
      None => Map([])
      Some(Object(obj)) => clone_map(obj)
      Some(_) =>
        fail_flow(
          "rules.\{rule_name}.config",
          "bad-type",
          "config must be an object",
        )
    }
    for owned in ["key_ttl_ms", "time_field", "time_format"] {
      if user_config.contains(owned) {
        fail_flow(
          "rules.\{rule_name}.config.\{owned}",
          "bad-value",
          "config must not set '\{owned}'; FlowSpec injects time_field, time_format and key_ttl_ms from the source and the rule key_ttl",
        )
      }
    }
    let op_key_ttl_ms = match rule.get("key_ttl") {
      None => 0L
      Some(v) => parse_timeout_ms(v)
    }
    let emits = req_object(rule, "emits", "rules.\{rule_name}")
    unknown_keys(emits, ["schema"], "rules.\{rule_name}.emits")
    let schema_name = req_string(emits, "schema", "rules.\{rule_name}.emits")
    let schema = match schemas.get(schema_name) {
      Some(s) => s
      None =>
        fail_flow(
          "rules.\{rule_name}.emits.schema",
          "bad-value",
          "unknown schema '\{schema_name}'",
        )
    }
    result_schema_name = schema_name
    result_schema = schema
    user_config["time_field"] = Json::string(event_time)
    user_config["time_format"] = Json::string(time_format)
    user_config["key_ttl_ms"] = Json::number(op_key_ttl_ms.to_double())
    operator_config = Some(Json::object(user_config))
  } else {
    let condition = req_object(rule, "condition", "rules.\{rule_name}")
    unknown_keys(
      condition,
      ["field", "op", "value"],
      "rules.\{rule_name}.condition",
    )
    cond_field = req_string(condition, "field", "rules.\{rule_name}.condition")
    match sample_schema.get(cond_field) {
      Some(def) =>
        if !is_numeric_type(def.ty) {
          fail_flow(
            "rules.\{rule_name}.condition.field",
            "bad-value",
            "field '\{cond_field}' must be numeric",
          )
        }
      None =>
        fail_flow(
          "rules.\{rule_name}.condition.field",
          "bad-value",
          "field '\{cond_field}' is not in schema \{schema_name}",
        )
    }
    cond_op = req_string(condition, "op", "rules.\{rule_name}.condition")
    if cond_op != "gt" && cond_op != "ge" && cond_op != "lt" && cond_op != "le" {
      fail_flow(
        "rules.\{rule_name}.condition.op",
        "bad-value",
        "op must be gt, ge, lt or le",
      )
    }
    cond_value = match condition.get("value") {
      Some(Number(n, ..)) => n
      _ =>
        fail_flow(
          "rules.\{rule_name}.condition.value",
          "bad-type",
          "must be a number",
        )
    }
    let by = req_array(rule, "by", "rules.\{rule_name}")
    if by.length() != 1 {
      fail_flow(
        "rules.\{rule_name}.by",
        "unsupported",
        "M1 supports one key field",
      )
    }
    let by_field = match by[0] {
      String(field) => field
      _ => fail_flow("rules.\{rule_name}.by[0]", "bad-type", "must be a string")
    }
    if by_field != key_field {
      fail_flow(
        "rules.\{rule_name}.by[0]",
        "bad-value",
        "M1 requires by[0] to equal the source key field '\{key_field}'",
      )
    }
    bucket_ms = parse_bucket(
      match rule.get("bucket") {
        Some(v) => v
        None =>
          fail_flow("rules.\{rule_name}.bucket", "missing-field", "required")
      },
    )
    consecutive_key_ttl_ms = match rule.get("key_ttl") {
      None => 0L
      Some(v) => parse_timeout_ms(v)
    }
    count = match rule.get("count") {
      Some(v) => req_int(v, "rules.\{rule_name}.count")
      None => fail_flow("rules.\{rule_name}.count", "missing-field", "required")
    }
    if count <= 0L {
      fail_flow("rules.\{rule_name}.count", "bad-value", "must be > 0")
    }
    let gap = req_string(rule, "gap", "rules.\{rule_name}")
    if gap != "break" {
      fail_flow(
        "rules.\{rule_name}.gap",
        "unsupported",
        "M1 supports gap \"break\"",
      )
    }
    late = req_string(rule, "late", "rules.\{rule_name}")
    if late != "reject" && late != "drop" {
      fail_flow(
        "rules.\{rule_name}.late",
        "bad-value",
        "late must be reject or drop",
      )
    }
    let (q_field, q_good) = match rule.get("quality") {
      None => ("", Json::array([]))
      Some(Object(q)) => {
        unknown_keys(
          q,
          ["field", "good", "optional"],
          "rules.\{rule_name}.quality",
        )
        let field = req_string(q, "field", "rules.\{rule_name}.quality")
        match sample_schema.get(field) {
          Some(_) => ()
          None =>
            fail_flow(
              "rules.\{rule_name}.quality.field",
              "bad-value",
              "field '\{field}' is not in schema \{schema_name}",
            )
        }
        let good = req_array(q, "good", "rules.\{rule_name}.quality")
        if good.length() == 0 {
          fail_flow(
            "rules.\{rule_name}.quality.good",
            "bad-value",
            "good must not be empty",
          )
        }
        for item in good {
          match item {
            String(_) => ()
            _ =>
              fail_flow(
                "rules.\{rule_name}.quality.good",
                "bad-type",
                "good must be an array of strings",
              )
          }
        }
        match q.get("optional") {
          None | Some(True) | Some(False) => ()
          _ =>
            fail_flow(
              "rules.\{rule_name}.quality.optional",
              "bad-type",
              "must be a boolean",
            )
        }
        (field, Json::array(good))
      }
      Some(_) =>
        fail_flow("rules.\{rule_name}.quality", "bad-type", "must be an object")
    }
    quality_field = q_field
    good_quality = q_good
    let emits = req_object(rule, "emits", "rules.\{rule_name}")
    unknown_keys(emits, ["firing", "resolved"], "rules.\{rule_name}.emits")
    let emit_firing = req_object(emits, "firing", "rules.\{rule_name}.emits")
    let emit_resolved = req_object(
      emits,
      "resolved",
      "rules.\{rule_name}.emits",
    )
    unknown_keys(
      emit_firing,
      ["event", "status", "schema"],
      "rules.\{rule_name}.emits.firing",
    )
    unknown_keys(
      emit_resolved,
      ["event", "status", "schema"],
      "rules.\{rule_name}.emits.resolved",
    )
    event_firing = req_string(
      emit_firing,
      "event",
      "rules.\{rule_name}.emits.firing",
    )
    event_resolved = req_string(
      emit_resolved,
      "event",
      "rules.\{rule_name}.emits.resolved",
    )
    firing_status = req_string(
      emit_firing,
      "status",
      "rules.\{rule_name}.emits.firing",
    )
    resolved_status = req_string(
      emit_resolved,
      "status",
      "rules.\{rule_name}.emits.resolved",
    )
    result_schema_name = req_string(
      emit_firing,
      "schema",
      "rules.\{rule_name}.emits.firing",
    )
    let result_schema_name2 = req_string(
      emit_resolved,
      "schema",
      "rules.\{rule_name}.emits.resolved",
    )
    if result_schema_name != result_schema_name2 {
      fail_flow(
        "rules.\{rule_name}.emits",
        "bad-value",
        "firing and resolved must use the same result schema in M1",
      )
    }
    result_schema = match schemas.get(result_schema_name) {
      Some(s) => s
      None =>
        fail_flow(
          "rules.\{rule_name}.emits.firing.schema",
          "bad-value",
          "unknown schema '\{result_schema_name}'",
        )
    }
    if event_firing.length() == 0 ||
      event_resolved.length() == 0 ||
      firing_status.length() == 0 ||
      resolved_status.length() == 0 {
      fail_flow(
        "rules.\{rule_name}.emits",
        "bad-value",
        "event and status must not be empty",
      )
    }
  }
  // Sorted field names of the result schema this task emits. The host uses
  // them to choose a default business event-time field (e.g. lastAt /
  // window_end) for result_bus.
  let result_schema_fields : Array[String] = []
  for field_name, _ in result_schema {
    result_schema_fields.push(field_name)
  }
  result_schema_fields.sort_by(fn(a, b) { field_name_compare(a, b) })
  // A result_bus event_time_field must name a field of the emitted result
  // schema: a typo would make every record fail at runtime instead of here.
  match result_bus {
    Some(bus) =>
      match bus.event.event_time_field {
        Some(field_name) if field_name.length() > 0 =>
          if !result_schema.contains(field_name) {
            let fields = result_schema_fields.join(", ")
            fail_flow(
              "result_bus.event.event_time_field",
              "bad-value",
              "'\{field_name}' is not a field of the result schema '\{result_schema_name}' (fields: \{fields})",
            )
          }
        _ => ()
      }
    None => ()
  }
  // ---- steps (exactly one in M1) ----
  let steps = req_array(top, "steps", "$")
  if steps.length() != 1 {
    fail_flow("steps", "unsupported", "M1 supports exactly one step")
  }
  let step = match steps[0] {
    Object(obj) => obj
    _ => fail_flow("steps[0]", "bad-type", "must be an object")
  }
  unknown_keys(step, ["id", "rule"], "steps[0]")
  let step_id = req_string(step, "id", "steps[0]")
  if !valid_flow_id(step_id) {
    fail_flow("steps[0].id", "bad-name", "must be a DNS-1123 label")
  }
  let step_rule = req_string(step, "rule", "steps[0]")
  if step_rule != rule_name {
    fail_flow(
      "steps[0].rule",
      "bad-value",
      "step must reference rule '\{rule_name}'",
    )
  }
  // ---- results (exactly one in M1, keyed by the step output) ----
  let results = req_object(top, "results", "$")
  if results.length() != 1 || !results.contains(step_id) {
    fail_flow(
      "results",
      "unsupported",
      "M1 requires exactly one result named after the step output '\{step_id}'",
    )
  }
  let result = match results.get(step_id) {
    Some(Object(obj)) => obj
    _ => fail_flow("results.\{step_id}", "bad-type", "must be an object")
  }
  unknown_keys(
    result,
    ["schema", "key", "store", "subscriptions"],
    "results.\{step_id}",
  )
  let res_schema_name = req_string(result, "schema", "results.\{step_id}")
  if res_schema_name != result_schema_name {
    fail_flow(
      "results.\{step_id}.schema",
      "bad-value",
      "must match the schema emitted by rule '\{rule_name}'",
    )
  }
  let result_key = req_string(result, "key", "results.\{step_id}")
  match result_schema.get(result_key) {
    Some(_) => ()
    None =>
      fail_flow(
        "results.\{step_id}.key",
        "bad-value",
        "key field '\{result_key}' is not in schema \{res_schema_name}",
      )
  }
  let stores = req_array(result, "store", "results.\{step_id}")
  if stores.length() != 1 {
    fail_flow(
      "results.\{step_id}.store",
      "unsupported",
      "M1 supports exactly one topic store (append-only result log)",
    )
  }
  let store = match stores[0] {
    Object(obj) => obj
    _ =>
      fail_flow("results.\{step_id}.store[0]", "bad-type", "must be an object")
  }
  unknown_keys(store, ["type", "name"], "results.\{step_id}.store[0]")
  let store_type = req_string(store, "type", "results.\{step_id}.store[0]")
  if store_type != "topic" {
    fail_flow(
      "results.\{step_id}.store[0].type",
      "unsupported",
      "M1 supports store type \"topic\" only (views arrive with the Mesa bridge)",
    )
  }
  let result_topic = req_string(store, "name", "results.\{step_id}.store[0]")
  if !@spec.valid_topic_name(result_topic) {
    fail_flow(
      "results.\{step_id}.store[0].name",
      "bad-name",
      "must be 1..128 of [a-z0-9._-]",
    )
  }
  let subscriptions : Array[CompiledSubscription] = []
  let subs = match result.get("subscriptions") {
    None => []
    Some(Array(items)) => items
    _ =>
      fail_flow(
        "results.\{step_id}.subscriptions",
        "bad-type",
        "must be an array",
      )
  }
  for i, sub in subs {
    let path = "results.\{step_id}.subscriptions[\{i}]"
    let obj = match sub {
      Object(obj) => obj
      _ => fail_flow(path, "bad-type", "must be an object")
    }
    unknown_keys(obj, ["on", "to"], path)
    let on = req_string(obj, "on", path)
    if on != "transition" {
      fail_flow(
        "\{path}.on",
        "unsupported",
        "M1 supports on \"transition\" only",
      )
    }
    let to = req_object(obj, "to", path)
    unknown_keys(to, ["type", "url", "headers", "ca"], "\{path}.to")
    let target_type = req_string(to, "type", "\{path}.to")
    if target_type != "webhook" {
      fail_flow(
        "\{path}.to.type",
        "unsupported",
        "M1 target is webhook (flow/mesa-command arrive in M2)",
      )
    }
    let url = req_string(to, "url", "\{path}.to")
    let ok_url = (url.has_prefix("http://") && url.length() > 7) ||
      (url.has_prefix("https://") && url.length() > 8)
    if !ok_url {
      fail_flow(
        "\{path}.to.url",
        "bad-value",
        "must start with http:// or https://",
      )
    }
    let headers = match to.get("headers") {
      None => Json::object(Map([]))
      Some(Object(h)) => {
        for name, hv in h {
          match hv {
            String(_) =>
              if name.contains("\r") || name.contains("\n") {
                fail_flow(
                  "\{path}.to.headers.\{name}",
                  "bad-value",
                  "header names must not contain CR/LF",
                )
              }
            _ =>
              fail_flow(
                "\{path}.to.headers.\{name}",
                "bad-type",
                "header values must be strings",
              )
          }
        }
        Json::object(clone_map(h))
      }
      Some(_) =>
        fail_flow("\{path}.to.headers", "bad-type", "must be an object")
    }
    let ca = match to.get("ca") {
      None => ""
      Some(String(text)) => text
      Some(_) => fail_flow("\{path}.to.ca", "bad-type", "must be a string")
    }
    if url.has_prefix("https://") && ca.length() == 0 {
      fail_flow(
        "\{path}.to.ca",
        "bad-value",
        "https webhook needs ca: path to the CA bundle",
      )
    }
    subscriptions.push(CompiledSubscription::{ url, headers, ca, })
  }
  // ---- execution / state ----
  let execution = req_object(top, "execution", "$")
  unknown_keys(execution, ["state"], "execution")
  let state_obj = req_object(execution, "state", "execution")
  unknown_keys(state_obj, ["topic"], "execution.state")
  let state_topic = req_string(state_obj, "topic", "execution.state")
  if !@spec.valid_topic_name(state_topic) {
    fail_flow(
      "execution.state.topic", "bad-name", "must be 1..128 of [a-z0-9._-]",
    )
  }
  let data_topic = match primary.connector.value("type") {
    Some(String("topic")) | Some(String("group")) =>
      match primary.connector.value("name") {
        Some(String(n)) => n
        _ => id + "-in"
      }
    _ => id + "-in"
  }
  if state_topic == result_topic || state_topic == data_topic {
    fail_flow(
      "execution.state.topic", "bad-value", "state topic must differ from the data topic and the result topic",
    )
  }
  if result_topic == data_topic {
    fail_flow(
      "results.\{step_id}.store[0].name",
      "bad-value",
      "result topic must differ from the data topic '\{data_topic}'",
    )
  }
  match dead_letter {
    Some(dlq) =>
      if dlq == data_topic || dlq == result_topic || dlq == state_topic {
        fail_flow(
          "dead_letter.topic", "bad-value", "dead-letter topic must differ from the data, result and state topics",
        )
      }
    None => ()
  }
  check_result_bus_ledger(result_bus, data_topic, state_topic, [result_topic])
  // ---- compile transforms ----
  let key_config : Map[String, Json] = {}
  key_config["field"] = Json::string(key_field)
  let key_transform = CompiledTransform::{
    operator_id: "std.keyfield",
    version: "1.0.0",
    config: Json::object(key_config),
  }
  let transforms : Array[CompiledTransform] = if kind == "sequence" {
    let cfg = match sequence_config {
      Some(cfg) => cfg
      None =>
        fail_flow("rules.\{rule_name}", "bad-type", "missing sequence config")
    }
    [
      key_transform,
      CompiledTransform::{
        operator_id: "std.sequence",
        version: "1.0.0",
        config: cfg,
      },
    ]
  } else if kind == "absent" {
    let cfg : Map[String, Json] = {}
    cfg["time_field"] = Json::string(event_time)
    cfg["time_format"] = Json::string(time_format)
    cfg["timeout_ms"] = Json::number(absent_timeout_ms.to_double())
    cfg["key_ttl_ms"] = Json::number(absent_key_ttl_ms.to_double())
    cfg["late"] = Json::string(absent_late)
    [
      key_transform,
      CompiledTransform::{
        operator_id: "std.timeout",
        version: "1.0.0",
        config: Json::object(cfg),
      },
    ]
  } else if kind == "aggregate" {
    let cfg = match aggregate_config {
      Some(cfg) => cfg
      None =>
        fail_flow("rules.\{rule_name}", "bad-type", "missing aggregate config")
    }
    [
      key_transform,
      CompiledTransform::{
        operator_id: "std.aggregate",
        version: "1.0.0",
        config: cfg,
      },
    ]
  } else if kind == "operator" {
    let cfg = match operator_config {
      Some(cfg) => cfg
      None =>
        fail_flow("rules.\{rule_name}", "bad-type", "missing operator config")
    }
    [
      key_transform,
      CompiledTransform::{
        operator_id,
        version: operator_version,
        config: cfg,
      },
    ]
  } else {
    let threshold_config : Map[String, Json] = {}
    threshold_config["value_field"] = Json::string(cond_field)
    threshold_config["time_field"] = Json::string(event_time)
    threshold_config["time_format"] = Json::string(time_format)
    threshold_config["op"] = Json::string(cond_op)
    threshold_config["threshold"] = Json::number(cond_value)
    threshold_config["bucket_ms"] = Json::number(bucket_ms.to_double())
    threshold_config["consecutive"] = Json::number(count.to_double())
    threshold_config["late"] = Json::string(late)
    threshold_config["key_ttl_ms"] = Json::number(
      consecutive_key_ttl_ms.to_double(),
    )
    threshold_config["event_firing"] = Json::string(event_firing)
    threshold_config["event_resolved"] = Json::string(event_resolved)
    threshold_config["firing_status"] = Json::string(firing_status)
    threshold_config["resolved_status"] = Json::string(resolved_status)
    if quality_field.length() > 0 {
      threshold_config["quality_field"] = Json::string(quality_field)
      threshold_config["good_quality"] = good_quality
    }
    [
      key_transform,
      CompiledTransform::{
        operator_id: "std.threshold-run",
        version: "1.0.0",
        config: Json::object(threshold_config),
      },
    ]
  }
  let outputs : Array[CompiledOutput] = [
    CompiledOutput::{ topic: result_topic, key: result_key, subscriptions, },
  ]
  let operator_rules : Array[CompiledOperatorRequirement] = if kind ==
    "operator" {
    [
      CompiledOperatorRequirement::{
        rule_name,
        spec: "\{operator_id}@\{operator_version}",
      },
    ]
  } else {
    []
  }
  CompiledFlow::{
    id,
    task_name: id,
    title,
    source: primary.connector,
    extra_sources: Json::object(extra_sources),
    pre_transforms,
    post_transforms,
    dead_letter,
    watermark,
    outbox,
    data_topic,
    state_topic,
    result_topic,
    result_key,
    transforms,
    subscriptions,
    outputs,
    result_bus,
    rule_name,
    rule_notify,
    result_schema_fields,
    rule_when: when_filter,
    operator_rules,
    dag: None,
  }
}

///|
fn clone_json_map(src : Map[String, Json]) -> Map[String, Json] {
  let out : Map[String, Json] = {}
  for k, v in src {
    out[k] = v
  }
  out
}

///|
/// Multi-rule / multi-result FlowSpec: when `steps` is absent, every result
/// declares `input` naming a rule; each result compiles (through the legacy
/// single-task compiler) into its own compute task with a derived task name,
/// data topic and state topic. Rules are independent; each result has one
/// store (its own result topic) and its own subscriptions.
fn compile_flow_tasks_inner(
  text : String,
) -> Array[CompiledFlow] raise FlowFailure {
  let root = @json.parse(text) catch {
    e => raise FlowFailure::FlowFailure(issue("$", "invalid-json", "\{e}"))
  }
  let top = match root {
    Object(obj) => obj
    _ => fail_flow("$", "bad-type", "document must be a JSON object")
  }
  if top.contains("steps") {
    if top.contains("dag") {
      fail_flow(
        "dag", "unsupported", "dag requires the multi-rule/multi-result shape (omit steps)",
      )
    }
    return [compile_flow_inner(text)]
  }
  let flow_id = req_string(top, "id", "$")
  if !valid_flow_id(flow_id) {
    fail_flow(
      "id", "bad-name", "must be a DNS-1123 label ([a-z0-9]([-a-z0-9]*[a-z0-9])?, max 63)",
    )
  }
  let rules = req_object(top, "rules", "$")
  let results = req_object(top, "results", "$")
  if rules.length() == 0 {
    fail_flow("rules", "missing-field", "at least one rule is required")
  }
  if results.length() == 0 {
    fail_flow("results", "missing-field", "at least one result is required")
  }
  let execution = req_object(top, "execution", "$")
  let state_obj = req_object(execution, "state", "execution")
  let base_state = req_string(state_obj, "topic", "execution.state")
  let base_dead_letter : String? = match top.get("dead_letter") {
    None => None
    Some(Object(o)) =>
      match o.get("topic") {
        Some(String(base)) => Some(base)
        _ => None
      }
    _ => None
  }
  let result_names : Array[String] = []
  for name, _ in results {
    result_names.push(name)
  }
  result_names.sort_by(fn(a, b) { a.compare(b) })
  let used_rules : Map[String, Bool] = {}
  let rule_inputs : Map[String, String] = {}
  let per_result_tasks : Array[CompiledFlow] = []
  let task_rules : Array[String] = []
  for idx, result_name in result_names {
    if !valid_flow_id(result_name) {
      fail_flow(
        "results.\{result_name}",
        "bad-name",
        "multi-result names must be DNS-1123 labels ([a-z0-9]([-a-z0-9]*[a-z0-9])?, max 63)",
      )
    }
    let result_obj = match results.get(result_name) {
      Some(Object(obj)) => obj
      _ => fail_flow("results.\{result_name}", "bad-type", "must be an object")
    }
    let input = req_string(result_obj, "input", "results.\{result_name}")
    let rule_obj = match rules.get(input) {
      Some(Object(obj)) => obj
      None =>
        fail_flow(
          "results.\{result_name}.input",
          "bad-value",
          "input must name a declared rule",
        )
      _ => fail_flow("rules.\{input}", "bad-type", "must be an object")
    }
    used_rules[input] = true
    rule_inputs[input] = req_string(rule_obj, "input", "rules.\{input}")
    let task_name = "\{flow_id}-r\{idx}"
    if !valid_flow_id(task_name) {
      fail_flow(
        "id", "bad-name", "flow id is too long for a multi-result task name (needs room for -rN)",
      )
    }
    let derived_state = "\{base_state}-r\{idx}"
    if !@spec.valid_topic_name(derived_state) {
      fail_flow(
        "execution.state.topic",
        "bad-name",
        "derived state topic '\{derived_state}' is not a valid topic name",
      )
    }
    let res_clean : Map[String, Json] = {}
    for k, v in result_obj {
      if k != "input" {
        res_clean[k] = v
      }
    }
    let exec_clean = clone_json_map(execution)
    let state_clean = clone_json_map(state_obj)
    state_clean["topic"] = Json::string(derived_state)
    exec_clean["state"] = Json::object(state_clean)
    let rule_only : Map[String, Json] = {}
    rule_only[input] = Json::object(rule_obj)
    let step : Map[String, Json] = {}
    step["id"] = Json::string(result_name)
    step["rule"] = Json::string(input)
    let result_only : Map[String, Json] = {}
    result_only[result_name] = Json::object(res_clean)
    // Per-result synthetic validation uses result-index-derived topics; the
    // merged tasks below re-derive by rule index.
    let derived_dead_letter : String? = match base_dead_letter {
      Some(base) => {
        let derived = "\{base}-r\{idx}"
        if !@spec.valid_topic_name(derived) {
          fail_flow(
            "dead_letter.topic",
            "bad-name",
            "derived dead-letter topic '\{derived}' is not a valid topic name",
          )
        }
        Some(derived)
      }
      None => None
    }
    let doc : Map[String, Json] = {}
    for k, v in top {
      match k {
        "id"
        | "rules"
        | "steps"
        | "results"
        | "execution"
        | "dead_letter"
        | "dag" => ()
        _ => doc[k] = v
      }
    }
    match derived_dead_letter {
      Some(topic) => {
        let dead : Map[String, Json] = {}
        dead["topic"] = Json::string(topic)
        doc["dead_letter"] = Json::object(dead)
      }
      None => ()
    }
    doc["id"] = Json::string(task_name)
    doc["rules"] = Json::object(rule_only)
    doc["steps"] = Json::array([Json::object(step)])
    doc["results"] = Json::object(result_only)
    doc["execution"] = Json::object(exec_clean)
    let task = compile_flow_inner(Json::object(doc).stringify())
    per_result_tasks.push(task)
    task_rules.push(input)
  }
  for name, _ in rules {
    if !(used_rules.get(name) == Some(true)) {
      fail_flow(
        "rules.\{name}",
        "bad-value",
        "rule has no result whose input names it",
      )
    }
  }
  // Group results by their input rule: one compute task per rule, one output
  // (topic/key/subscriptions) per result. This is the shared multi-result
  // compute; outputs are flushed by the task's multiple sinks.
  let rule_order : Array[String] = []
  let groups : Map[String, Array[CompiledFlow]] = {}
  for i, task in per_result_tasks {
    let rule_name = task_rules[i]
    if !groups.contains(rule_name) {
      rule_order.push(rule_name)
      groups[rule_name] = []
    }
    groups[rule_name].push(task)
  }
  if top.contains("dag") {
    return [
      compile_flow_dag_task(
        flow_id, top, rules, result_names, per_result_tasks, task_rules, rule_inputs,
        base_state, base_dead_letter,
      ),
    ]
  }
  let tasks : Array[CompiledFlow] = []
  for rule_idx, rule_name in rule_order {
    let members = groups[rule_name]
    let first = members[0]
    let task_name = "\{flow_id}-r\{rule_idx}"
    if !valid_flow_id(task_name) {
      fail_flow(
        "id", "bad-name", "flow id is too long for a multi-result task name (needs room for -rN)",
      )
    }
    let derived_state = "\{base_state}-r\{rule_idx}"
    if !@spec.valid_topic_name(derived_state) {
      fail_flow(
        "execution.state.topic",
        "bad-name",
        "derived state topic '\{derived_state}' is not a valid topic name",
      )
    }
    let data_topic = "\{task_name}-in"
    if !@spec.valid_topic_name(data_topic) {
      fail_flow(
        "id",
        "bad-name",
        "derived data topic '\{data_topic}' is not a valid topic name",
      )
    }
    let outputs : Array[CompiledOutput] = []
    for m in members {
      outputs.push(CompiledOutput::{
        topic: m.result_topic,
        key: m.result_key,
        subscriptions: m.subscriptions,
      })
    }
    let derived_dead_letter : String? = match base_dead_letter {
      Some(base) => {
        let derived = "\{base}-r\{rule_idx}"
        if !@spec.valid_topic_name(derived) {
          fail_flow(
            "dead_letter.topic",
            "bad-name",
            "derived dead-letter topic '\{derived}' is not a valid topic name",
          )
        }
        if derived == data_topic || derived == derived_state {
          fail_flow(
            "dead_letter.topic", "bad-value", "derived dead-letter topic must differ from the task's data and state topics",
          )
        }
        for out in outputs {
          if derived == out.topic {
            fail_flow(
              "dead_letter.topic", "bad-value", "derived dead-letter topic must differ from every result topic",
            )
          }
        }
        Some(derived)
      }
      None => None
    }
    // Result Bus requires exactly one result output per compute task: a
    // rule shared by several results cannot have one projection pipeline
    // (the result_bus declaration is flow-level and each compute task gets
    // one projection task). Refuse it by name at compile time.
    match first.result_bus {
      Some(_) =>
        if outputs.length() > 1 {
          fail_flow(
            "result_bus",
            "unsupported",
            "result_bus supports one result output per rule task; rule '\{rule_name}' has \{outputs.length()} results",
          )
        }
      None => ()
    }
    let result_topics : Array[String] = []
    for out in outputs {
      result_topics.push(out.topic)
    }
    check_result_bus_ledger(
      first.result_bus,
      data_topic,
      derived_state,
      result_topics,
    )
    tasks.push(CompiledFlow::{
      id: flow_id,
      task_name,
      title: first.title,
      source: first.source,
      extra_sources: first.extra_sources,
      pre_transforms: first.pre_transforms,
      post_transforms: first.post_transforms,
      dead_letter: derived_dead_letter,
      watermark: first.watermark,
      outbox: first.outbox,
      data_topic,
      state_topic: derived_state,
      result_topic: outputs[0].topic,
      result_key: outputs[0].key,
      transforms: first.transforms,
      subscriptions: first.subscriptions,
      outputs,
      result_bus: first.result_bus,
      rule_name,
      rule_notify: first.rule_notify,
      result_schema_fields: first.result_schema_fields,
      rule_when: first.rule_when,
      operator_rules: first.operator_rules,
      dag: None,
    })
  }
  // A flow-level explicit ledger_topic would make every projector of a
  // multi-rule flow append to the same local ledger topic — several writers
  // into one append-only log, which violates the one-writer premise. Each
  // projector must use its own default (`<result-topic>.projection`).
  if tasks.length() > 1 {
    match tasks[0].result_bus {
      Some(rb) =>
        match rb.ledger_topic {
          Some(_) =>
            fail_flow(
              "result_bus.ledger_topic", "unsupported", "a multi-rule flow uses one projector per rule; omit ledger_topic so each result gets its own default '<result-topic>.projection' (or split the flow)",
            )
          None => ()
        }
      None => ()
    }
  }
  tasks
}

///|
/// W3: compile a multi-rule/multi-result FlowSpec with a top-level `dag` into
/// ONE task backed by `spec.graph`. The per-result synthetic tasks above have
/// already validated every rule, result, source and transform; this function
/// validates the `dag` edges, builds the deterministic graph nodes/edges and
/// returns the single compiled task.
fn compile_flow_dag_task(
  flow_id : String,
  top : Map[String, Json],
  rules : Map[String, Json],
  result_names : Array[String],
  per_result_tasks : Array[CompiledFlow],
  task_rules : Array[String],
  rule_inputs : Map[String, String],
  base_state : String,
  base_dead_letter : String?,
) -> CompiledFlow raise FlowFailure {
  if top.contains("result_bus") {
    fail_flow(
      "result_bus", "unsupported", "result_bus is not supported with a FlowSpec DAG task; drop result_bus or omit dag",
    )
  }
  let dag_obj = match top.get("dag") {
    Some(Object(obj)) => obj
    Some(_) => fail_flow("dag", "bad-type", "must be an object")
    None => fail_flow("dag", "missing-field", "required object")
  }
  unknown_keys(dag_obj, ["routing", "on_no_match", "edges"], "dag")
  let routing = match dag_obj.get("routing") {
    None => "all"
    Some(String(r)) =>
      if r == "all" || r == "first-match" {
        r
      } else {
        fail_flow(
          "dag.routing", "bad-value", "routing must be all or first-match",
        )
      }
    Some(_) =>
      fail_flow(
        "dag.routing", "bad-type", "must be a string (all or first-match)",
      )
  }
  let on_no_match = match dag_obj.get("on_no_match") {
    None => "drop"
    Some(String(r)) =>
      if r == "drop" || r == "dead_letter" {
        r
      } else {
        fail_flow(
          "dag.on_no_match", "bad-value", "on_no_match must be drop or dead_letter",
        )
      }
    Some(_) =>
      fail_flow(
        "dag.on_no_match", "bad-type", "must be a string (drop or dead_letter)",
      )
  }
  if on_no_match == "dead_letter" && base_dead_letter is None {
    fail_flow(
      "dag.on_no_match", "bad-value", "on_no_match=dead_letter requires dead_letter.topic",
    )
  }
  let edge_items = match dag_obj.get("edges") {
    Some(Array(items)) => items
    Some(_) => fail_flow("dag.edges", "bad-type", "must be an array")
    None =>
      fail_flow("dag.edges", "missing-field", "dag requires at least one edge")
  }
  if edge_items.length() == 0 {
    fail_flow("dag.edges", "bad-value", "dag requires at least one edge")
  }
  let rule_names : Array[String] = []
  for name, _ in rules {
    rule_names.push(name)
  }
  rule_names.sort_by(fn(a, b) { a.compare(b) })
  // A graph task has one primary source ($source) and extra sources are join
  // rights. Every rule's `input` must therefore name the same primary source.
  let primary = match rule_inputs.get(rule_names[0]) {
    Some(src) => src
    None => ""
  }
  for name in rule_names {
    let src = match rule_inputs.get(name) {
      Some(value) => value
      None => ""
    }
    if src != primary {
      fail_flow(
        "rules.\{name}.input",
        "bad-value",
        "a FlowSpec DAG has one primary source; rule input '\{src}' must equal '\{primary}'",
      )
    }
  }
  let groups : Map[String, Array[CompiledFlow]] = {}
  for i, task in per_result_tasks {
    let rn = task_rules[i]
    if !groups.contains(rn) {
      groups[rn] = []
    }
    groups[rn].push(task)
  }
  let parsed_edges : Array[(String, String, String?)] = []
  let incoming : Map[String, Int32] = {}
  let in_deg : Map[String, Int32] = {}
  for i, item in edge_items {
    let path = "dag.edges[\{i}]"
    let obj = match item {
      Object(o) => o
      _ => fail_flow(path, "bad-type", "must be an object")
    }
    unknown_keys(obj, ["from", "to", "when"], path)
    let from = req_string(obj, "from", path)
    let to = req_string(obj, "to", path)
    let when : String? = match obj.get("when") {
      None => None
      Some(String(text)) =>
        if text.length() == 0 {
          fail_flow("\{path}.when", "bad-value", "when must not be empty")
        } else {
          Some(text)
        }
      Some(_) => fail_flow("\{path}.when", "bad-type", "must be a string")
    }
    if !rule_names.contains(to) {
      fail_flow("\{path}.to", "bad-value", "edge to must name a declared rule")
    }
    if from != "$source" && !rule_names.contains(from) {
      fail_flow(
        "\{path}.from",
        "bad-value",
        "edge from must be $source or a declared rule",
      )
    }
    if from == to {
      fail_flow("\{path}", "bad-value", "dag edge cannot target its own source")
    }
    let mut duplicate = false
    for e in parsed_edges {
      let (ef, et, _) = e
      if ef == from && et == to {
        duplicate = true
      }
    }
    if duplicate {
      fail_flow("\{path}", "bad-value", "duplicate dag edge \{from} -> \{to}")
    }
    parsed_edges.push((from, to, when))
    incoming[to] = match incoming.get(to) {
      Some(n) => n + 1
      None => 1
    }
    if from != "$source" {
      in_deg[to] = match in_deg.get(to) {
        Some(n) => n + 1
        None => 1
      }
    }
  }
  for name in rule_names {
    let has_in = match incoming.get(name) {
      Some(n) => n > 0
      None => false
    }
    if !has_in {
      fail_flow(
        "dag.edges",
        "bad-value",
        "rule '\{name}' has no incoming edge in dag",
      )
    }
  }
  // Kahn over rules; $source edges do not contribute indegree.
  let adj : Map[String, Array[String]] = {}
  for e in parsed_edges {
    let (from, to, _) = e
    if from != "$source" {
      if !adj.contains(from) {
        adj[from] = []
      }
      adj[from].push(to)
    }
  }
  let zero : Array[String] = []
  for name in rule_names {
    let is_zero = match in_deg.get(name) {
      Some(n) => n == 0
      None => true
    }
    if is_zero {
      zero.push(name)
    }
  }
  let visited : Array[String] = []
  let mut head = 0
  while head < zero.length() {
    let cur = zero[head]
    head += 1
    visited.push(cur)
    match adj.get(cur) {
      Some(nexts) =>
        for nxt in nexts {
          let d = match in_deg.get(nxt) {
            Some(n) => n - 1
            None => 0
          }
          in_deg[nxt] = d
          if d == 0 {
            zero.push(nxt)
          }
        }
      None => ()
    }
  }
  if visited.length() != rule_names.length() {
    let stuck : Array[String] = []
    for name in rule_names {
      if !visited.contains(name) {
        stuck.push(name)
      }
    }
    fail_flow(
      "dag.edges",
      "bad-value",
      "dag contains a cycle among rules: \{stuck.join(" -> ")}",
    )
  }
  // ---- build graph nodes/edges (deterministic order) ----
  let nodes : Array[CompiledDagNode] = []
  let edges : Array[CompiledDagEdge] = []
  let rule_records : Array[CompiledDagRule] = []
  let pre : Array[Json] = match top.get("transforms") {
    Some(Array(items)) => items
    _ => []
  }
  let mut prefix_tail = "$source"
  for i, t in pre {
    let id = "p\{i}"
    nodes.push(CompiledDagNode::{ id, kind: DagRaw(t), })
    edges.push(CompiledDagEdge::{ from: prefix_tail, to: id, when: None, })
    prefix_tail = id
  }
  let rule_first : Map[String, String] = {}
  let rule_tail : Map[String, String] = {}
  for idx, name in rule_names {
    let first = groups[name][0]
    let chain : Array[String] = []
    match first.rule_when {
      Some(w) => {
        let id = "r\{idx}-when"
        nodes.push(CompiledDagNode::{ id, kind: DagRaw(w), })
        chain.push(id)
      }
      None => ()
    }
    for j, t in first.transforms {
      let id = "r\{idx}-\{j}"
      nodes.push(CompiledDagNode::{ id, kind: DagOperator(t), })
      chain.push(id)
    }
    for j, raw in first.post_transforms {
      let id = "r\{idx}-p\{j}"
      nodes.push(CompiledDagNode::{ id, kind: DagRaw(raw), })
      chain.push(id)
    }
    for j = 1; j < chain.length(); j = j + 1 {
      edges.push(CompiledDagEdge::{
        from: chain[j - 1],
        to: chain[j],
        when: None,
      })
    }
    rule_first[name] = chain[0]
    rule_tail[name] = chain[chain.length() - 1]
    rule_records.push(CompiledDagRule::{
      name,
      first_node: chain[0],
      tail_node: chain[chain.length() - 1],
    })
  }
  for e in parsed_edges {
    let (from, to, when) = e
    let from_node = if from == "$source" {
      prefix_tail
    } else {
      rule_tail[from]
    }
    edges.push(CompiledDagEdge::{ from: from_node, to: rule_first[to], when, })
  }
  let outputs : Array[CompiledOutput] = []
  for idx, result_name in result_names {
    let member = per_result_tasks[idx]
    let sink : Map[String, Json] = {}
    sink["type"] = Json::string("topic")
    sink["name"] = Json::string(member.result_topic)
    let id = "o\{idx}"
    nodes.push(CompiledDagNode::{ id, kind: DagSink(Json::object(sink)), })
    let rn = task_rules[idx]
    edges.push(CompiledDagEdge::{ from: rule_tail[rn], to: id, when: None, })
    outputs.push(CompiledOutput::{
      topic: member.result_topic,
      key: member.result_key,
      subscriptions: member.subscriptions,
    })
  }
  if nodes.length() > 128 {
    fail_flow(
      "dag",
      "bad-value",
      "dag compiles to \{nodes.length()} nodes; the graph limit is 128",
    )
  }
  if edges.length() > 512 {
    fail_flow(
      "dag",
      "bad-value",
      "dag compiles to \{edges.length()} edges; the graph limit is 512",
    )
  }
  let first = groups[rule_names[0]][0]
  // The DAG task is the flow itself, so its data topic follows the original
  // flow id (a topic/group source keeps its declared topic name), not the
  // per-result synthetic task's derived `<flow>-r<i>-in` topic.
  let data_topic = match first.source.value("type") {
    Some(String("topic")) | Some(String("group")) =>
      match first.source.value("name") {
        Some(String(n)) => n
        _ => flow_id + "-in"
      }
    _ => flow_id + "-in"
  }
  let title = match top.get("title") {
    Some(String(text)) => text
    _ => flow_id
  }
  if base_state == data_topic {
    fail_flow(
      "execution.state.topic", "bad-value", "state topic must differ from the data topic and the result topic",
    )
  }
  for out in outputs {
    if base_state == out.topic {
      fail_flow(
        "execution.state.topic", "bad-value", "state topic must differ from the data topic and the result topic",
      )
    }
  }
  match base_dead_letter {
    Some(dlq) => {
      let mut bad = dlq == data_topic || dlq == base_state
      for out in outputs {
        if dlq == out.topic {
          bad = true
        }
      }
      if bad {
        fail_flow(
          "dead_letter.topic", "bad-value", "dead-letter topic must differ from the data, result and state topics",
        )
      }
    }
    None => ()
  }
  let operator_rules : Array[CompiledOperatorRequirement] = []
  for name in rule_names {
    for req in groups[name][0].operator_rules {
      operator_rules.push(req)
    }
  }
  CompiledFlow::{
    id: flow_id,
    task_name: flow_id,
    title,
    source: first.source,
    extra_sources: first.extra_sources,
    pre_transforms: [],
    post_transforms: [],
    dead_letter: base_dead_letter,
    watermark: first.watermark,
    outbox: first.outbox,
    data_topic,
    state_topic: base_state,
    result_topic: outputs[0].topic,
    result_key: outputs[0].key,
    transforms: [],
    subscriptions: outputs[0].subscriptions,
    outputs,
    result_bus: None,
    rule_name: "",
    rule_notify: None,
    result_schema_fields: [],
    rule_when: None,
    operator_rules,
    dag: Some(CompiledDag::{
      routing,
      on_no_match,
      nodes,
      edges,
      rules: rule_records,
    }),
  }
}

///|
/// Compile a FlowSpec into its compute tasks. Legacy `steps` flows produce one
/// task; multi-rule/multi-result flows produce one task per result.
pub fn compile_flow_tasks(
  text : String,
) -> Result[Array[CompiledFlow], Array[FlowIssue]] {
  Ok(compile_flow_tasks_inner(text)) catch {
    FlowFailure::FlowFailure(errors) => Err(errors)
  }
}

///|
/// Legacy single-task entry: returns the only task, or an error explaining
/// that the flow has several tasks. CLI uses `compile_flow_tasks`.
pub fn compile_flow(text : String) -> Result[CompiledFlow, Array[FlowIssue]] {
  match compile_flow_tasks(text) {
    Ok(tasks) =>
      if tasks.length() == 1 {
        Ok(tasks[0])
      } else {
        Err([
          FlowIssue::{
            path: "$",
            code: "multi-task",
            message: "flow has \{tasks.length()} compute tasks; use compile_flow_tasks",
          },
        ])
      }
    Err(e) => Err(e)
  }
}
