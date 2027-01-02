// SPDX-License-Identifier: Apache-2.0
// Record-level mbel transform: filter, project, unnest (one -> many) and key
// rewrite over a decoded JSON object. Expressions are the same mbel engine,
// budget and function-set assets as `expr`; only the context shape differs:
// `payload` (the JSON object), `meta` (key/timestamp/headers_count) and, when
// unnest is configured, `item` (the current array element).
//
// Publish-time validation uses mbel's check-only Compile-mode entry
// (`check_expr_checked`, mbel 0.6.1): syntax, static types, calls and the
// exposed names (payload/meta/item) are checked without evaluating the
// expression. Runtime-only failures stay fail-closed per record.

///|
pub struct RecordTransform {
  filter : Transform?
  unnest : Transform?
  key : Transform?
  project : Array[(String, Transform)]
  on_error : String
  /// Precomputed JSON prefixes for projection fields: `{"name":` for the
  /// first and `,"name":` for later fields. Field names are static per node;
  /// quoting them per row was pure overhead.
  project_prefixes : Array[String]
  /// A constant string key expression (for example `"\"002164\""`) lets a
  /// key-only node skip AST construction and VM evaluation. JSON validation
  /// still runs, so error semantics stay unchanged.
  key_literal : Bytes?
}

///|
fn is_word_char(c : UInt16) -> Bool {
  (c >= 'a' && c <= 'z') ||
  (c >= 'A' && c <= 'Z') ||
  (c >= '0' && c <= '9') ||
  c == '_'
}

///|
fn is_space_char(c : UInt16) -> Bool {
  c == ' ' || c == '\t' || c == '\n' || c == '\r'
}

///|
fn record_context(payload : @ast.Value, item : @ast.Value?) -> @ast.Value {
  let meta = @ast.ObjectVal([
    ("key", @ast.StrVal("k")),
    ("timestamp", @ast.NumVal(1726000000000.0)),
    ("headers_count", @ast.NumVal(0.0)),
  ])
  let pairs : Array[(String, @ast.Value)] = [
    ("payload", payload),
    ("meta", meta),
  ]
  match item {
    Some(value) => pairs.push(("item", value))
    None => ()
  }
  @ast.ObjectVal(pairs)
}

///|
/// Whether `root` appears as a top-level identifier (not a property after a
/// dot and not inside a string literal). mbel's strict-name check catches a
/// bare unknown variable but not the root of a member access, so `item.sku`
/// without an unnest would otherwise evaluate to undefined/null instead of
/// being a publish-time error.
fn references_root(expr : String, root : String) -> Bool {
  let n = expr.length()
  let mut i = 0
  let mut in_string = false
  let mut escaped = false
  let mut prev_sig : UInt16 = 32
  while i < n {
    let c = expr[i]
    if in_string {
      if escaped {
        escaped = false
      } else if c == '\\' {
        escaped = true
      } else if c == '"' {
        in_string = false
      }
      i += 1
    } else if c == '"' {
      in_string = true
      i += 1
    } else if is_word_char(c) {
      let start = i
      while i < n && is_word_char(expr[i]) {
        i += 1
      }
      let word = expr[start:i].to_string()
      if word == root && prev_sig != '.' {
        return true
      }
      prev_sig = expr[i - 1]
    } else {
      if !is_space_char(c) {
        prev_sig = c
      }
      i += 1
    }
  }
  false
}

///|
fn compile_record_expr(
  engine : @mengine.Engine,
  expr : String,
  has_item : Bool,
  functions : Array[RuleFunction],
) -> Result[Transform, String] {
  match check_purity(expr) {
    Ok(_) => ()
    Err(e) => return Err(e)
  }
  if !has_item && references_root(expr, "item") {
    return Err(
      "item is only available when unnest is configured (use a top-level item reference)",
    )
  }
  // Check-only Compile mode: syntax, static types, calls and exposed names
  // (payload/meta/item) are validated without executing the expression, so
  // JSONPath/base64/date runtime errors stay fail-closed per record.
  let item : @ast.Value? = if has_item {
    Some(@ast.ObjectVal([]))
  } else {
    None
  }
  let ctx = record_context(@ast.ObjectVal([]), item)
  let _ = engine.check_expr_checked(expr, ctx) catch {
    e => return Err(bounded("static check: \{error_text(e)}"))
  }
  standard_transform(engine, expr, functions)
}

///|
/// Compiles the expressions of one `mbel-record` node with the same engine,
/// budget and function-set registration as `expr`.
pub fn compile_record(
  filter : String?,
  project : Array[(String, String)],
  unnest : String?,
  key : String?,
  functions : Array[RuleFunction],
) -> Result[RecordTransform, String] {
  compile_record_with_error(filter, project, unnest, key, functions, "fail")
}

///|
/// Compiles a `partition_by` expression for partitioned graph execution.
/// It uses the same mbel record-expression front end as mbel-record
/// projections and edge `when` conditions. The expression is evaluated once
/// per source record; `partition_by_text` returns its JSON text for hashing.
pub fn compile_partition_by(expr : String) -> Result[RecordTransform, String] {
  match compile_record(None, [("partition", expr)], None, None, []) {
    Ok(rt) => Ok(rt)
    Err(e) => {
      let prefix = "project.partition: "
      if e.has_prefix(prefix) {
        Err("partition_by: " + e[prefix.length():e.length()].to_owned())
      } else {
        Err("partition_by: " + e)
      }
    }
  }
}

///|
/// Evaluates one compiled `partition_by` expression against a record and
/// returns the JSON text of its value. Null/undefined is refused: a missing
/// partition key fails the batch instead of silently landing in one lane.
pub fn partition_by_text(
  t : RecordTransform,
  record : @protocol.Record,
) -> Result[String, String] {
  if t.project.length() != 1 {
    return Err(
      "partition_by expression is not compiled as a one-field projection",
    )
  }
  let value = @utf8.decode_lossy(record.value[0:record.value.length()])
  let parsed = match (Ok(@json.parse(value)) catch { e => Err(e) }) {
    Ok(json) => json
    Err(e) => return Err("partition record value is not JSON: \{e}")
  }
  let obj = match parsed {
    Object(obj) => obj
    _ => return Err("partition record value must be a JSON object")
  }
  let payload = @mbel_builtin.json_to_value(Json::object(obj))
  let ctx = record_context(payload, None)
  match eval_record_expr(t.project[0].1, ctx) {
    Ok(@ast.NullVal) | Ok(@ast.UndefVal) =>
      Err("partition_by evaluated to null; every record needs a partition key")
    Ok(v) =>
      match value_to_json_text(v) {
        Ok(text) => Ok(text)
        Err(e) => Err("partition_by: \{e}")
      }
    Err(e) => Err("partition_by: \{e}")
  }
}

///|
/// Extracts a constant string key so a key-only record node can skip the
/// AST/VM path. Anything else returns None and takes the normal path.
fn literal_string_key(t : Transform) -> Bytes? {
  let parsed = @mexpr.compile_expr_limited(t.source, BUDGET_MAX_NODES) catch {
    @evaluator.EvalErr(_) => return None
  }
  match parsed {
    Some(node) =>
      match node.node_type {
        @ast.LiteralNode =>
          match node.value {
            @ast.StrVal(text) => Some(@utf8.encode(text))
            _ => None
          }
        _ => None
      }
    None => None
  }
}

///|
fn project_field_prefixes(
  project : Array[(String, Transform)],
) -> Array[String] {
  let out : Array[String] = []
  let mut i = 0
  for pair in project {
    let (name, _expr) = pair
    let sb = StringBuilder::new()
    if i == 0 {
      sb.write_string("{")
    } else {
      sb.write_string(",")
    }
    sb.write_string(Json::string(name).stringify())
    sb.write_string(":")
    out.push(sb.to_string())
    i += 1
  }
  out
}

///|
pub fn compile_record_with_error(
  filter : String?,
  project : Array[(String, String)],
  unnest : String?,
  key : String?,
  functions : Array[RuleFunction],
  on_error : String,
) -> Result[RecordTransform, String] {
  if on_error != "fail" && on_error != "dead_letter" {
    return Err("on_error must be fail or dead_letter")
  }
  let engine = match engine_with_functions(functions) {
    Ok(engine) => engine
    Err(e) => return Err(e)
  }
  let compiled_filter = match filter {
    None => None
    Some(expr) =>
      match compile_record_expr(engine, expr, false, functions) {
        Ok(t) => Some(t)
        Err(e) => return Err("filter: \{e}")
      }
  }
  let compiled_unnest = match unnest {
    None => None
    Some(expr) =>
      match compile_record_expr(engine, expr, false, functions) {
        Ok(t) => Some(t)
        Err(e) => return Err("unnest: \{e}")
      }
  }
  let has_item = compiled_unnest is Some(_)
  let compiled_key = match key {
    None => None
    Some(expr) =>
      match compile_record_expr(engine, expr, has_item, functions) {
        Ok(t) => Some(t)
        Err(e) => return Err("key: \{e}")
      }
  }
  let compiled_project : Array[(String, Transform)] = []
  for _, pair in project {
    let (name, expr) = pair
    match compile_record_expr(engine, expr, has_item, functions) {
      Ok(t) => compiled_project.push((name, t))
      Err(e) => return Err("project.\{name}: \{e}")
    }
  }
  let key_literal : Bytes? = match compiled_key {
    Some(t) => literal_string_key(t)
    None => None
  }
  Ok(RecordTransform::{
    filter: compiled_filter,
    unnest: compiled_unnest,
    key: compiled_key,
    project: compiled_project,
    on_error,
    project_prefixes: project_field_prefixes(compiled_project),
    key_literal,
  })
}

///|
pub fn record_on_error(rt : RecordTransform) -> String {
  rt.on_error
}

///|
/// Build the dead-letter record for a failed mbel-record row. The original
/// record's bytes are base64-encoded so the DLQ is lossless; the envelope is
/// the DLQ record's value and the original key/timestamp/headers are kept.
pub fn dead_letter_record(
  pipeline : String,
  node_index : Int32,
  error : String,
  record : @protocol.Record,
) -> @protocol.Record {
  let headers : Array[Json] = []
  for pair in record.headers {
    let (k, v) = pair
    headers.push(
      Json::array([
        Json::string(@mbel_builtin.encode64_bytes(k)),
        Json::string(@mbel_builtin.encode64_bytes(v)),
      ]),
    )
  }
  let rec : Map[String, Json] = {}
  rec["key_b64"] = Json::string(@mbel_builtin.encode64_bytes(record.key))
  rec["timestamp"] = Json::number(record.timestamp.to_double())
  rec["headers"] = Json::array(headers)
  rec["value_b64"] = Json::string(@mbel_builtin.encode64_bytes(record.value))
  let m : Map[String, Json] = {}
  m["version"] = Json::number(1.0)
  m["pipeline"] = Json::string(pipeline)
  m["transform"] = Json::string("mbel-record#\{node_index}")
  m["error"] = Json::string(bounded(error))
  m["record"] = Json::object(rec)
  @protocol.Record::{
    timestamp: record.timestamp,
    key: record.key,
    value: @utf8.encode(Json::object(m).stringify()),
    headers: record.headers,
  }
}

///|
/// Builds the dead-letter record for a graph record that matched no outgoing
/// edge (on_no_match=dead_letter). The envelope keeps the DLQ v1 fields and
/// adds task/node/reason so a receiver can tell a routing drop from a
/// transform error without parsing the error string. `pipeline` stays the
/// branch scope (`{task}/dag/{node}`), matching the graph transform DLQ.
pub fn graph_route_dead_letter_record(
  task : String,
  node : String,
  node_scope : String,
  node_index : Int32,
  error : String,
  record : @protocol.Record,
) -> @protocol.Record {
  let headers : Array[Json] = []
  for pair in record.headers {
    let (k, v) = pair
    headers.push(
      Json::array([
        Json::string(@mbel_builtin.encode64_bytes(k)),
        Json::string(@mbel_builtin.encode64_bytes(v)),
      ]),
    )
  }
  let rec : Map[String, Json] = {}
  rec["key_b64"] = Json::string(@mbel_builtin.encode64_bytes(record.key))
  rec["timestamp"] = Json::number(record.timestamp.to_double())
  rec["headers"] = Json::array(headers)
  rec["value_b64"] = Json::string(@mbel_builtin.encode64_bytes(record.value))
  let m : Map[String, Json] = {}
  m["version"] = Json::number(1.0)
  m["pipeline"] = Json::string(node_scope)
  m["task"] = Json::string(task)
  m["node"] = Json::string(node)
  m["transform"] = Json::string("graph-route#\{node_index}")
  m["reason"] = Json::string("no_matching_edge")
  m["error"] = Json::string(bounded(error))
  m["record"] = Json::object(rec)
  @protocol.Record::{
    timestamp: record.timestamp,
    key: record.key,
    value: @utf8.encode(Json::object(m).stringify()),
    headers: record.headers,
  }
}

///|
fn eval_record_expr(
  t : Transform,
  ctx : @ast.Value,
) -> Result[@ast.Value, String] {
  match eval_standard(t, ctx) {
    Ok(v) => Ok(v)
    Err(e) => Err("\{t.source}: \{e}")
  }
}

///|
fn value_to_json_text(v : @ast.Value) -> Result[String, String] {
  match
    (Ok(@mbel_builtin.to_json_string(v)) catch {
      @evaluator.EvalErr(msg) => Err(bounded("cannot encode value: \{msg}"))
    }) {
    Ok(text) => Ok(text)
    Err(e) => Err(e)
  }
}

///|
/// Writes one projection value directly into the output builder. Scalar
/// numbers/bools/null are the common case and use the same text as
/// `@mbel_builtin.to_json_string` without allocating an intermediate String
/// per field; containers and other shapes fall back to that encoder.
fn write_record_value(
  sb : StringBuilder,
  v : @ast.Value,
) -> Result[Unit, String] {
  match v {
    @ast.NumVal(d) =>
      if d != d || d == 1.0 / 0.0 || d == -1.0 / 0.0 {
        sb.write_string("null")
      } else {
        sb.write_string(d.to_string())
      }
    @ast.IntVal(i) => sb.write_string(i.to_string())
    @ast.BoolVal(b) => sb.write_string(if b { "true" } else { "false" })
    @ast.NullVal | @ast.UndefVal => sb.write_string("null")
    _ =>
      match value_to_json_text(v) {
        Ok(text) => sb.write_string(text)
        Err(e) => return Err(e)
      }
  }
  Ok(())
}

///|
fn emit_record_row(
  t : RecordTransform,
  record : @protocol.Record,
  ctx : @ast.Value,
  item : @ast.Value?,
  out : Array[@protocol.Record],
) -> Result[Unit, String] {
  let mut new_value = record.value
  let mut new_key = record.key
  if t.project.length() > 0 {
    let sb = StringBuilder::new()
    let mut idx = 0
    for _, pair in t.project {
      let (name, expr) = pair
      if idx < t.project_prefixes.length() {
        sb.write_string(t.project_prefixes[idx])
      } else {
        if idx == 0 {
          sb.write_string("{")
        } else {
          sb.write_string(",")
        }
        sb.write_string(Json::string(name).stringify())
        sb.write_string(":")
      }
      let v = match eval_record_expr(expr, ctx) {
        Ok(v) => v
        Err(e) => return Err("project.\{name}: \{e}")
      }
      match write_record_value(sb, v) {
        Ok(_) => ()
        Err(e) => return Err("project.\{name}: \{e}")
      }
      idx += 1
    }
    sb.write_string("}")
    new_value = @utf8.encode(sb.to_string())
  } else if item is Some(v) {
    let text = match value_to_json_text(v) {
      Ok(text) => text
      Err(e) => return Err("unnest item: \{e}")
    }
    new_value = @utf8.encode(text)
  }
  match t.key {
    None => ()
    Some(expr) =>
      match eval_record_expr(expr, ctx) {
        Ok(@ast.StrVal(s)) => new_key = @utf8.encode(s)
        Ok(other) =>
          return Err(
            "key must evaluate to a string, got \{value_kind(other)} (\{expr.source})",
          )
        Err(e) => return Err("key: \{e}")
      }
  }
  out.push(@protocol.Record::{
    timestamp: record.timestamp,
    key: new_key,
    value: new_value,
    headers: record.headers,
  })
  Ok(())
}

///|
/// Applies one mbel-record node: filter (drop), unnest (one input -> zero or
/// many), project (new JSON value) and key rewrite. Fail-closed: any parse or
/// evaluation error fails the whole call; a filter that evaluates to false is
/// the one intentional drop, and an empty unnest array emits zero rows.
pub fn apply_record(
  t : RecordTransform,
  record : @protocol.Record,
) -> Result[Array[@protocol.Record], String] {
  // Key-only node with a constant key: keep the same JSON object validation
  // (including its exact error text), then skip AST construction, VM setup
  // and key evaluation. This is the common `mbel-record` key setter shape.
  if t.project.length() == 0 && t.filter is None && t.unnest is None {
    match t.key_literal {
      Some(key) => {
        let value = @utf8.decode_lossy(record.value[0:record.value.length()])
        let parsed = match (Ok(@json.parse(value)) catch { e => Err(e) }) {
          Ok(json) => json
          Err(e) => return Err("record value is not JSON: \{e}")
        }
        match parsed {
          Object(_) => ()
          _ => return Err("record value must be a JSON object")
        }
        return Ok([
          @protocol.Record::{
            timestamp: record.timestamp,
            key,
            value: record.value,
            headers: record.headers,
          },
        ])
      }
      None => ()
    }
  }
  let value = @utf8.decode_lossy(record.value[0:record.value.length()])
  let parsed = match (Ok(@json.parse(value)) catch { e => Err(e) }) {
    Ok(json) => json
    Err(e) => return Err("record value is not JSON: \{e}")
  }
  let obj = match parsed {
    Object(obj) => obj
    _ => return Err("record value must be a JSON object")
  }
  let payload = @mbel_builtin.json_to_value(Json::object(obj))
  let base_ctx = record_context(payload, None)
  match t.filter {
    None => ()
    Some(expr) =>
      match eval_record_expr(expr, base_ctx) {
        Ok(@ast.BoolVal(true)) => ()
        Ok(@ast.BoolVal(false)) => return Ok([])
        Ok(other) =>
          return Err(
            "filter must evaluate to a boolean, got \{value_kind(other)} (\{expr.source})",
          )
        Err(e) => return Err("filter: \{e}")
      }
  }
  let out : Array[@protocol.Record] = []
  match t.unnest {
    None =>
      match emit_record_row(t, record, base_ctx, None, out) {
        Ok(_) => ()
        Err(e) => return Err(e)
      }
    Some(expr) => {
      let items = match eval_record_expr(expr, base_ctx) {
        Ok(@ast.ArrayVal(items)) => items
        Ok(other) =>
          return Err(
            "unnest must evaluate to an array, got \{value_kind(other)} (\{expr.source})",
          )
        Err(e) => return Err("unnest: \{e}")
      }
      for item in items {
        let ctx = record_context(payload, Some(item))
        match emit_record_row(t, record, ctx, Some(item), out) {
          Ok(_) => ()
          Err(e) => return Err(e)
        }
      }
    }
  }
  Ok(out)
}
