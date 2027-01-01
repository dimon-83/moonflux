// SPDX-License-Identifier: Apache-2.0
// core/result: Result Bus (R1) pure kernel — Result Event v1 model, Projection
// Gate policy, canonical JSON / SHA-1 event identity, MQTT URL construction,
// UTC timestamp formatting and W3C traceparent extraction.
//
// Pure computation: no IO, no clock, no randomness. Everything that depends on
// time is passed in by the caller (`record_timestamp_ms`, `emitted_at_ms`,
// `decided_at_ms`), so the same inputs always produce the same bytes.
// Contract: docs/result-bus.md §3–§9.

///|
/// The Result Event envelope version. `schema` is fixed to this value; the
/// business event type travels in `event_type`.
pub fn result_schema() -> String {
  "moonflux.result.v1"
}

///|
/// The projection ledger record version.
pub fn ledger_schema() -> String {
  "moonflux.projection.v1"
}

///|
/// One validation failure: JSON-path-style location, stable machine code and
/// human message. Mirrors core/spec.SpecError so parsers can map 1:1.
#derive(Debug, Eq, Show)
pub(all) struct ResultIssue {
  path : String
  code : String
  message : String
}

///|
/// Event mapping overrides (`result_bus.event` / `result-event` transform
/// fields). `None` means "use the §3.2 default".
#derive(Debug, Eq, Show)
pub(all) struct ResultEventMapping {
  kind : String?
  severity : String?
  event_type : String?
  title : String?
  message : String?
  alert_id_field : String?
  entity_type : String?
  entity_field : String?
  status_field : String?
  /// Result key field name; "" when unset.
  key_field : String
  notify : Bool?
  notify_reason : String?
  /// String labels, sorted by key for deterministic output.
  labels : Array[(String, String)]
  /// Optional record field carrying the business event time; `None` uses the
  /// record's protocol timestamp.
  event_time_field : String?
  /// How `event_time_field` is encoded: "iso8601" (default) or "epoch_ms".
  event_time_format : String?
}

///|
/// Configuration of the `result-event` transform (PipelineSpec) — the mapping
/// plus the identity of the computation that produced the result.
#derive(Debug, Eq, Show)
pub(all) struct ResultEventConfig {
  env : String
  tenant : String
  pipeline : String
  rule_id : String
  rule_version : String
  config_version : String
  mapping : ResultEventMapping
}

///|
/// One Projection Gate rule: a name plus the AND of its match fields; each
/// match field's value array is ORed. Match field keys are `env`, `tenant`,
/// `pipeline`, `kind`, `status`, `severity`, `event_type`, `notify`,
/// `alert_id` or `labels.<key>`.
#derive(Debug, Eq, Show)
pub(all) struct ProjectionRule {
  name : String
  /// The ANDed match fields; the MoonBit field is `match_` because `match`
  /// is a reserved keyword. The JSON key remains `"match"` and the policy
  /// version hashes it under `"match"`.
  match_ : Array[(String, Array[Json])]
}

///|
/// A normalized Projection Policy. `version` is `"sha1:"` + the first 12 hex
/// digits of the canonical JSON of the normalized policy (defaults included),
/// so any semantic change changes the version.
#derive(Debug, Eq, Show)
pub(all) struct ProjectionPolicy {
  include : Array[ProjectionRule]
  exclude : Array[ProjectionRule]
  default : Bool
  on_policy_change : String
  version : String
}

///|
/// Configuration of a `result-projection` sink (PipelineSpec): the MQTT URL
/// (with topic, `qos=1` and `retain=0`) plus the gate inputs it must enforce.
#derive(Debug, Eq, Show)
pub(all) struct ResultProjectionSpec {
  mqtt_url : String
  mqtt_topic : String
  /// None = no ledger topic.
  ledger_topic : String?
  env : String
  tenant : String
  pipeline : String
  policy : ProjectionPolicy
}

///|
/// MQTT target of a FlowSpec `result_bus`: a bare broker address (no topic,
/// no query), the CA bundle path ("" for plain mqtt://) and the topic prefix
/// the host appends `<env>/<tenant>/<pipeline>` to.
#derive(Debug, Eq, Show)
pub(all) struct MqttProjectionTarget {
  base_url : String
  ca : String
  topic_prefix : String
}

///|
/// FlowSpec top-level `result_bus` configuration.
#derive(Debug, Eq, Show)
pub(all) struct ResultBusConfig {
  env : String
  tenant : String
  mqtt : MqttProjectionTarget
  policy : ProjectionPolicy
  event : ResultEventMapping
  ledger_topic : String?
}

///|
/// The Projection Gate's verdict for one event: whether to project and why.
#derive(Debug, Eq, Show)
pub(all) struct ProjectionDecision {
  projected : Bool
  reason : String
}

///|
/// The empty event mapping: every override unset, so §3.2 defaults apply.
pub fn empty_event_mapping() -> ResultEventMapping {
  ResultEventMapping::{
    kind: None,
    severity: None,
    event_type: None,
    title: None,
    message: None,
    alert_id_field: None,
    entity_type: None,
    entity_field: None,
    status_field: None,
    key_field: "",
    notify: None,
    notify_reason: None,
    labels: [],
    event_time_field: None,
    event_time_format: None,
  }
}

///|
/// A valid MQTT topic segment: non-empty, ASCII `[A-Za-z0-9._-]+`.
fn valid_segment(s : String) -> Bool {
  let n = s.length()
  if n == 0 {
    return false
  }
  for i in 0..<n {
    let c = s.unsafe_get(i)
    let ok = (c >= 'A' && c <= 'Z') ||
      (c >= 'a' && c <= 'z') ||
      (c >= '0' && c <= '9') ||
      c == '.' ||
      c == '_' ||
      c == '-'
    if !ok {
      return false
    }
  }
  true
}

///|
/// A slash-separated list of valid segments: no leading/trailing slash and no
/// empty segment (so `""` and `"a//b"` are refused).
fn valid_topic_prefix(s : String) -> Bool {
  if s.length() == 0 {
    return false
  }
  for seg in s.split("/") {
    if !valid_segment(seg.to_owned()) {
      return false
    }
  }
  true
}

///|
/// Splits on a literal separator into owned strings (StringView parts cannot
/// be compared or passed around as strings).
fn split_owned(s : String, sep : String) -> Array[String] {
  let out : Array[String] = []
  for part in s.split(sep) {
    out.push(part.to_owned())
  }
  out
}

///|
/// Parses a bare MQTT broker base URL (`mqtt://host[:port]` or
/// `mqtts://host[:port]`) into (tls, authority). Refuses a missing authority,
/// a trailing slash, and any path or query.
fn mqtt_base_url(url : String) -> (Bool, String)? {
  let (tls, skip) = if url.has_prefix("mqtts://") {
    (true, 8)
  } else if url.has_prefix("mqtt://") {
    (false, 7)
  } else {
    return None
  }
  if url.length() <= skip {
    return None
  }
  let rest = url[skip:url.length()].to_owned()
  if rest.length() == 0 {
    return None
  }
  for i in 0..<rest.length() {
    let c = rest.unsafe_get(i)
    if c == '/' || c == '?' || c == '#' {
      return None
    }
  }
  Some((tls, rest))
}

///|
/// True code-unit lexicographic order for two strings. MoonBit's built-in
/// `String::compare` / `<` order shorter strings first (because they compare
/// lengths first), which is NOT the canonical key order used by JSON
/// canonicalization and by every other language's `sort_keys`. This compares
/// UTF-16 code units left to right, then length.
fn lex_compare(a : String, b : String) -> Int32 {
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
/// Deterministic JSON text: object keys sorted lexicographically (code-unit
/// order), arrays preserved, strings escaped with the standard JSON stringifier,
/// numbers/bools/null via their own stringify. No whitespace. This is the
/// input to `event_id` and `policy_version`, so it must not depend on Map
/// iteration order or platform.
pub fn canonical_json(value : Json) -> String {
  match value {
    Object(obj) => {
      let keys : Array[String] = []
      for key, _ in obj {
        keys.push(key)
      }
      keys.sort_by(fn(a, b) { lex_compare(a, b) })
      let sb = StringBuilder::new()
      sb.write_string("{")
      let mut first = true
      for key in keys {
        if !first {
          sb.write_string(",")
        }
        first = false
        sb.write_string(Json::string(key).stringify())
        sb.write_string(":")
        match obj.get(key) {
          Some(item) => sb.write_string(canonical_json(item))
          None => ()
        }
      }
      sb.write_string("}")
      sb.to_string()
    }
    Array(items) => {
      let sb = StringBuilder::new()
      sb.write_string("[")
      let mut first = true
      for item in items {
        if !first {
          sb.write_string(",")
        }
        first = false
        sb.write_string(canonical_json(item))
      }
      sb.write_string("]")
      sb.to_string()
    }
    String(s) => Json::string(s).stringify()
    other => other.stringify()
  }
}

///|
/// Lowercase hex SHA-1 of the UTF-8 bytes of `text`.
pub fn sha1_hex(text : String) -> String {
  @codec.hex_encode(@codec.sha1(@utf8.encode(text)))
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
/// Epoch milliseconds -> UTC ISO-8601 (`YYYY-MM-DDTHH:MM:SS.mmmZ`). Pure
/// integer arithmetic (the same civil-date algorithm the threshold operator
/// uses); no clock and no timezone database. Negative inputs are clamped to
/// the epoch so the output is always well-formed (callers only pass
/// non-negative timestamps; an `event_time` far before 1970 is not a thing
/// Result Bus produces).
pub fn iso8601_of_ms(ms : Int64) -> String {
  let t = if ms < 0L { 0L } else { ms }
  let secs = t / 1000L
  let millis = t % 1000L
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
fn is_hex_char(c : UInt16) -> Bool {
  (c >= 48 && c <= 57) || (c >= 97 && c <= 102) || (c >= 65 && c <= 70)
}

///|
fn all_hex(s : String, n : Int32) -> Bool {
  if s.length() != n {
    return false
  }
  for i in 0..<n {
    if !is_hex_char(s.unsafe_get(i)) {
      return false
    }
  }
  true
}

///|
fn all_zero_hex(s : String) -> Bool {
  for i in 0..<s.length() {
    if s.unsafe_get(i) != '0' {
      return false
    }
  }
  true
}

///|
/// W3C `traceparent` (`00-<32 hex>-<16 hex>-<2 hex>`): returns the trace-id
/// lowercased when the header is valid (version `00`, all fields hex, trace-id
/// and parent-id not all zero), else `""`. Absent/invalid trace contexts are
/// not errors — the Result Event simply carries an empty `trace_id`.
pub fn extract_trace_id(traceparent : String) -> String {
  let parts = split_owned(traceparent, "-")
  if parts.length() != 4 {
    return ""
  }
  let version = parts[0]
  let trace_id = parts[1]
  let parent_id = parts[2]
  let flags = parts[3]
  if version != "00" {
    return ""
  }
  if !all_hex(trace_id, 32) || all_zero_hex(trace_id) {
    return ""
  }
  if !all_hex(parent_id, 16) || all_zero_hex(parent_id) {
    return ""
  }
  if !all_hex(flags, 2) {
    return ""
  }
  trace_id.to_lower()
}

///|
/// The MQTT topic for one result pipeline:
/// `<topic_prefix>/<env>/<tenant>/<pipeline>`. Every component must be a valid
/// segment (the prefix is a slash-separated list of them).
pub fn mqtt_topic_for(
  topic_prefix : String,
  env : String,
  tenant : String,
  pipeline : String,
) -> Result[String, String] {
  if !valid_topic_prefix(topic_prefix) {
    return Err(
      "topic_prefix must be slash-separated non-empty segments of [A-Za-z0-9._-] (got \"\{topic_prefix}\")",
    )
  }
  if !valid_segment(env) {
    return Err(
      "env must be a non-empty segment of [A-Za-z0-9._-] (got \"\{env}\")",
    )
  }
  if !valid_segment(tenant) {
    return Err(
      "tenant must be a non-empty segment of [A-Za-z0-9._-] (got \"\{tenant}\")",
    )
  }
  if !valid_segment(pipeline) {
    return Err(
      "pipeline must be a non-empty segment of [A-Za-z0-9._-] (got \"\{pipeline}\")",
    )
  }
  Ok(topic_prefix + "/" + env + "/" + tenant + "/" + pipeline)
}

///|
/// Builds the full MQTT URL for a projection task:
/// `<base_url>/<topic>?qos=1&retain=0[&ca=<ca>]`. The base URL must be a bare
/// `mqtt://` or `mqtts://` broker address; `mqtts://` requires a CA path and
/// plain `mqtt://` refuses one. The CA path must not contain `&`, `?` or `=`
/// because it is carried in the query string.
pub fn build_mqtt_url(
  base_url : String,
  topic_prefix : String,
  env : String,
  tenant : String,
  pipeline : String,
  ca : String,
) -> Result[String, String] {
  let (tls, _) = match mqtt_base_url(base_url) {
    Some(parsed) => parsed
    None =>
      return Err(
        "base_url must be a bare mqtt://host[:port] or mqtts://host[:port] broker address (no topic, no query, no trailing slash)",
      )
  }
  for i in 0..<ca.length() {
    let c = ca.unsafe_get(i)
    if c == '&' || c == '?' || c == '=' {
      return Err(
        "ca must not contain '&', '?' or '=': it is passed as the ca query parameter",
      )
    }
  }
  if tls && ca.length() == 0 {
    return Err("mqtts:// requires a non-empty ca (the CA bundle path)")
  }
  if !tls && ca.length() > 0 {
    return Err("ca is only valid with mqtts:// (plain mqtt:// carries no CA)")
  }
  let topic = match mqtt_topic_for(topic_prefix, env, tenant, pipeline) {
    Ok(topic) => topic
    Err(e) => return Err(e)
  }
  Ok(
    base_url +
    "/" +
    topic +
    "?qos=1&retain=0" +
    (if ca.length() > 0 { "&ca=" + ca } else { "" }),
  )
}
