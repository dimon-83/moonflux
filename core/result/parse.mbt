// SPDX-License-Identifier: Apache-2.0
// core/result: strict parsers for Result Bus configuration objects.
//
// Every parser accumulates ALL issues into `Array[ResultIssue]` with precise
// paths (e.g. `result_bus.mqtt.url`) and stable codes:
//   missing-field | bad-type | bad-value | unknown-field | unsupported
// No parser panics on untrusted input; a parse either returns a fully
// validated value or every problem found in one pass.

///|
fn push_issue(
  issues : Array[ResultIssue],
  path : String,
  code : String,
  message : String,
) -> Unit {
  issues.push(ResultIssue::{ path, code, message, })
}

///|
fn reject_unknown(
  obj : Map[String, Json],
  allowed : Array[String],
  path : String,
  issues : Array[ResultIssue],
) -> Unit {
  for key, _ in obj {
    if !allowed.contains(key) {
      push_issue(issues, "\{path}.\{key}", "unknown-field", "not allowed here")
    }
  }
}

///|
/// Reads an optional string field. `non_empty` enforces the non-empty rule.
fn opt_string(
  obj : Map[String, Json],
  key : String,
  path : String,
  issues : Array[ResultIssue],
  non_empty : Bool,
) -> String? {
  match obj.get(key) {
    None => None
    Some(String(s)) =>
      if non_empty && s.length() == 0 {
        push_issue(
          issues,
          "\{path}.\{key}",
          "bad-value",
          "\{key} must not be empty",
        )
        None
      } else {
        Some(s)
      }
    Some(_) => {
      push_issue(
        issues,
        "\{path}.\{key}",
        "bad-type",
        "\{key} must be a string",
      )
      None
    }
  }
}

///|
/// Reads a required segment field (`[A-Za-z0-9._-]+`, non-empty).
fn req_segment(
  obj : Map[String, Json],
  key : String,
  path : String,
  issues : Array[ResultIssue],
) -> String {
  match obj.get(key) {
    None => {
      push_issue(
        issues,
        "\{path}.\{key}",
        "missing-field",
        "\{key} is required",
      )
      ""
    }
    Some(String(s)) =>
      if valid_segment(s) {
        s
      } else {
        push_issue(
          issues,
          "\{path}.\{key}",
          "bad-value",
          "\{key} must be a non-empty segment of [A-Za-z0-9._-] (got \"\{s}\")",
        )
        ""
      }
    Some(_) => {
      push_issue(
        issues,
        "\{path}.\{key}",
        "bad-type",
        "\{key} must be a string",
      )
      ""
    }
  }
}

///|
/// Reads an optional object field, reporting bad-type when present and wrong.
fn opt_object(
  obj : Map[String, Json],
  key : String,
  path : String,
  issues : Array[ResultIssue],
) -> Map[String, Json]? {
  match obj.get(key) {
    None => None
    Some(Object(m)) => Some(m)
    Some(_) => {
      push_issue(
        issues,
        "\{path}.\{key}",
        "bad-type",
        "\{key} must be an object",
      )
      None
    }
  }
}

///|
/// Reads an optional non-empty string field (e.g. `ledger_topic`).
fn opt_nonempty_string(
  obj : Map[String, Json],
  key : String,
  path : String,
  issues : Array[ResultIssue],
) -> String? {
  match obj.get(key) {
    None => None
    Some(String(s)) =>
      if s.length() == 0 {
        push_issue(
          issues,
          "\{path}.\{key}",
          "bad-value",
          "\{key} must not be empty",
        )
        None
      } else {
        Some(s)
      }
    Some(_) => {
      push_issue(
        issues,
        "\{path}.\{key}",
        "bad-type",
        "\{key} must be a string",
      )
      None
    }
  }
}

///|
/// Parses the mapping fields (`kind`, `severity`, ..., `labels`) out of an
/// object. Keys outside the mapping set are ignored here (the caller decides
/// whether they are unknown or belong to the enclosing config object); any
/// mapping key present is validated strictly.
fn parse_mapping_fields(
  obj : Map[String, Json],
  path : String,
  issues : Array[ResultIssue],
) -> ResultEventMapping {
  let kind = opt_string(obj, "kind", path, issues, true)
  let severity = opt_string(obj, "severity", path, issues, true)
  let event_type = opt_string(obj, "event_type", path, issues, true)
  let title = opt_string(obj, "title", path, issues, true)
  let message = opt_string(obj, "message", path, issues, true)
  let alert_id_field = opt_string(obj, "alert_id_field", path, issues, true)
  let entity_type = opt_string(obj, "entity_type", path, issues, true)
  let entity_field = opt_string(obj, "entity_field", path, issues, true)
  let status_field = opt_string(obj, "status_field", path, issues, true)
  let key_field = match opt_string(obj, "key_field", path, issues, true) {
    Some(s) => s
    None => ""
  }
  let notify_reason = opt_string(obj, "notify_reason", path, issues, true)
  let event_time_field = opt_string(obj, "event_time_field", path, issues, true)
  let event_time_format : String? = match obj.get("event_time_format") {
    None => None
    Some(String("iso8601")) => Some("iso8601")
    Some(String("epoch_ms")) => Some("epoch_ms")
    Some(String(other)) => {
      push_issue(
        issues,
        "\{path}.event_time_format",
        "bad-value",
        "event_time_format must be iso8601 or epoch_ms (got \"\{other}\")",
      )
      None
    }
    Some(_) => {
      push_issue(
        issues,
        "\{path}.event_time_format",
        "bad-type",
        "event_time_format must be a string",
      )
      None
    }
  }
  let notify : Bool? = match obj.get("notify") {
    None => None
    Some(True) => Some(true)
    Some(False) => Some(false)
    Some(_) => {
      push_issue(
        issues,
        "\{path}.notify",
        "bad-type",
        "notify must be a boolean",
      )
      None
    }
  }
  let labels : Array[(String, String)] = []
  match obj.get("labels") {
    None => ()
    Some(Object(label_obj)) => {
      let pairs : Array[(String, String)] = []
      for key, value in label_obj {
        if key.length() == 0 {
          push_issue(
            issues,
            "\{path}.labels",
            "bad-value",
            "label keys must not be empty",
          )
        } else {
          match value {
            String(text) => pairs.push((key, text))
            _ =>
              push_issue(
                issues,
                "\{path}.labels.\{key}",
                "bad-type",
                "label values must be strings",
              )
          }
        }
      }
      pairs.sort_by(fn(a, b) { lex_compare(a.0, b.0) })
      for pair in pairs {
        labels.push(pair)
      }
    }
    Some(_) =>
      push_issue(
        issues,
        "\{path}.labels",
        "bad-type",
        "labels must be an object of string values",
      )
  }
  ResultEventMapping::{
    kind,
    severity,
    event_type,
    title,
    message,
    alert_id_field,
    entity_type,
    entity_field,
    status_field,
    key_field,
    notify,
    notify_reason,
    labels,
    event_time_field,
    event_time_format,
  }
}

///|
/// Parses a FlowSpec `result_bus.event` mapping override object. Only mapping
/// keys are accepted: unknown fields are refused here, where a typo is cheap.
pub fn parse_event_mapping(
  obj : Map[String, Json],
  path : String,
) -> Result[ResultEventMapping, Array[ResultIssue]] {
  let issues : Array[ResultIssue] = []
  reject_unknown(
    obj,
    [
      "kind", "severity", "event_type", "title", "message", "alert_id_field", "entity_type",
      "entity_field", "status_field", "key_field", "notify", "notify_reason", "labels",
      "event_time_field", "event_time_format",
    ],
    path,
    issues,
  )
  let mapping = parse_mapping_fields(obj, path, issues)
  if issues.length() > 0 {
    Err(issues)
  } else {
    Ok(mapping)
  }
}

///|
/// Parses the `result-event` transform object (a PipelineSpec transform with
/// `"type": "result-event"`). `env`, `tenant` and `pipeline` are required
/// segments; every mapping override is optional; unknown keys are refused.
pub fn parse_result_event_config(
  obj : Map[String, Json],
  path : String,
) -> Result[ResultEventConfig, Array[ResultIssue]] {
  let issues : Array[ResultIssue] = []
  reject_unknown(
    obj,
    [
      "type", "env", "tenant", "pipeline", "rule_id", "rule_version", "config_version",
      "kind", "severity", "event_type", "title", "message", "alert_id_field", "entity_type",
      "entity_field", "status_field", "key_field", "notify", "notify_reason", "labels",
      "event_time_field", "event_time_format",
    ],
    path,
    issues,
  )
  match obj.get("type") {
    None => ()
    Some(String("result-event")) => ()
    Some(String(other)) =>
      push_issue(
        issues,
        "\{path}.type",
        "bad-value",
        "type must be \"result-event\" (got \"\{other}\")",
      )
    Some(_) =>
      push_issue(issues, "\{path}.type", "bad-type", "type must be a string")
  }
  let env = req_segment(obj, "env", path, issues)
  let tenant = req_segment(obj, "tenant", path, issues)
  let pipeline = req_segment(obj, "pipeline", path, issues)
  let rule_id = match opt_string(obj, "rule_id", path, issues, false) {
    Some(s) => s
    None => ""
  }
  let rule_version = match
    opt_string(obj, "rule_version", path, issues, false) {
    Some(s) => s
    None => ""
  }
  let config_version = match
    opt_string(obj, "config_version", path, issues, false) {
    Some(s) => s
    None => ""
  }
  let mapping = parse_mapping_fields(obj, path, issues)
  if issues.length() > 0 {
    Err(issues)
  } else {
    Ok(ResultEventConfig::{
      env,
      tenant,
      pipeline,
      rule_id,
      rule_version,
      config_version,
      mapping,
    })
  }
}

///|
/// One match field's values into the typed list. Returns the typed values or
/// an empty list when the field/value types are wrong (an issue is recorded).
fn parse_match_values(
  field : String,
  value : Json,
  match_path : String,
  issues : Array[ResultIssue],
) -> Array[Json] {
  let out : Array[Json] = []
  let is_notify = field == "notify"
  match value {
    Array(items) =>
      if items.length() == 0 {
        push_issue(
          issues,
          "\{match_path}.\{field}",
          "bad-value",
          "match values for \{field} must be a non-empty array",
        )
      } else {
        for item in items {
          if is_notify {
            match item {
              True => out.push(Json::boolean(true))
              False => out.push(Json::boolean(false))
              _ =>
                push_issue(
                  issues,
                  "\{match_path}.\{field}",
                  "bad-type",
                  "match values for notify must be booleans",
                )
            }
          } else {
            match item {
              String(s) => out.push(Json::string(s))
              _ =>
                push_issue(
                  issues,
                  "\{match_path}.\{field}",
                  "bad-type",
                  "match values for \{field} must be strings",
                )
            }
          }
        }
      }
    _ =>
      push_issue(
        issues,
        "\{match_path}.\{field}",
        "bad-type",
        "match values for \{field} must be an array",
      )
  }
  out
}

///|
/// Parses one `include`/`exclude` rule array of a policy.
fn parse_policy_rules(
  obj : Map[String, Json],
  key : String,
  path : String,
  issues : Array[ResultIssue],
) -> Array[ProjectionRule] {
  let out : Array[ProjectionRule] = []
  let base = "\{path}.\{key}"
  match obj.get(key) {
    None => ()
    Some(Array(items)) =>
      for i, item in items {
        let rule_path = "\{base}[\{i}]"
        let rule_obj = match item {
          Object(o) => o
          _ => {
            push_issue(
              issues,
              rule_path,
              "bad-type",
              "\{key} rules must be objects",
            )
            continue
          }
        }
        reject_unknown(rule_obj, ["name", "match"], rule_path, issues)
        let default_name = "\{key}[\{i}]"
        let name = match rule_obj.get("name") {
          None => default_name
          Some(String(s)) =>
            if s.length() == 0 {
              push_issue(
                issues,
                "\{rule_path}.name",
                "bad-value",
                "name must not be empty",
              )
              default_name
            } else {
              s
            }
          Some(_) => {
            push_issue(
              issues,
              "\{rule_path}.name",
              "bad-type",
              "name must be a string",
            )
            default_name
          }
        }
        let match_entries : Array[(String, Array[Json])] = []
        let match_path = "\{rule_path}.match"
        match rule_obj.get("match") {
          None =>
            push_issue(
              issues, match_path, "missing-field", "match is required (a non-empty object of field -> allowed values)",
            )
          Some(Object(m)) =>
            if m.length() == 0 {
              push_issue(
                issues, match_path, "bad-value", "match must not be empty",
              )
            } else {
              for mkey, mval in m {
                let known = mkey == "env" ||
                  mkey == "tenant" ||
                  mkey == "pipeline" ||
                  mkey == "kind" ||
                  mkey == "status" ||
                  mkey == "severity" ||
                  mkey == "event_type" ||
                  mkey == "notify" ||
                  mkey == "alert_id" ||
                  (mkey.has_prefix("labels.") && mkey.length() > 7)
                if !known {
                  push_issue(
                    issues,
                    "\{match_path}.\{mkey}",
                    "unsupported",
                    "match field \"\{mkey}\" is not supported (supported: env, tenant, pipeline, kind, status, severity, event_type, notify, alert_id, labels.<key>)",
                  )
                } else {
                  let values = parse_match_values(
                    mkey, mval, match_path, issues,
                  )
                  match_entries.push((mkey, values))
                }
              }
            }
          Some(_) =>
            push_issue(
              issues, match_path, "bad-type", "match must be an object of field -> allowed values",
            )
        }
        out.push(ProjectionRule::{ name, match_: match_entries, })
      }
    Some(_) =>
      push_issue(issues, base, "bad-type", "\{key} must be an array of rules")
  }
  out
}

///|
fn rules_json(rules : Array[ProjectionRule]) -> Json {
  let arr : Array[Json] = []
  for rule in rules {
    let r : Map[String, Json] = Map([])
    r["name"] = Json::string(rule.name)
    let m : Map[String, Json] = Map([])
    for pair in rule.match_ {
      m[pair.0] = Json::array(pair.1)
    }
    r["match"] = Json::object(m)
    arr.push(Json::object(r))
  }
  Json::array(arr)
}

///|
/// The normalized policy document that `policy_version` hashes: defaults are
/// materialized, rule order and match value order are preserved, object keys
/// are sorted by canonical_json.
fn policy_normalized_json(
  include : Array[ProjectionRule],
  exclude : Array[ProjectionRule],
  default : Bool,
  on_policy_change : String,
) -> Json {
  let doc : Map[String, Json] = Map([])
  doc["include"] = rules_json(include)
  doc["exclude"] = rules_json(exclude)
  doc["default"] = Json::boolean(default)
  doc["on_policy_change"] = Json::string(on_policy_change)
  Json::object(doc)
}

///|
fn compute_policy_version(
  include : Array[ProjectionRule],
  exclude : Array[ProjectionRule],
  default : Bool,
  on_policy_change : String,
) -> String {
  let canonical = canonical_json(
    policy_normalized_json(include, exclude, default, on_policy_change),
  )
  let hash = sha1_hex(canonical)
  "sha1:" + hash[0:12].to_owned()
}

///|
/// The empty policy: no include/exclude rules, `default: false` (nothing is
/// projected until a policy says so), `on_policy_change: "new-events-only"`.
fn empty_projection_policy() -> ProjectionPolicy {
  let include : Array[ProjectionRule] = []
  let exclude : Array[ProjectionRule] = []
  let on_policy_change = "new-events-only"
  let version = compute_policy_version(
    include, exclude, false, on_policy_change,
  )
  ProjectionPolicy::{
    include,
    exclude,
    default: false,
    on_policy_change,
    version,
  }
}

///|
/// Parses a Projection Policy object. Allowed keys: `include`, `exclude`,
/// `default`, `on_policy_change`; nothing else (a `version` field is computed,
/// never configured). The computed `version` is `"sha1:"` + 12 hex digits of
/// the canonical normalized policy.
pub fn parse_projection_policy(
  obj : Map[String, Json],
  path : String,
) -> Result[ProjectionPolicy, Array[ResultIssue]] {
  let issues : Array[ResultIssue] = []
  reject_unknown(
    obj,
    ["include", "exclude", "default", "on_policy_change"],
    path,
    issues,
  )
  let include = parse_policy_rules(obj, "include", path, issues)
  let exclude = parse_policy_rules(obj, "exclude", path, issues)
  let default = match obj.get("default") {
    None => false
    Some(True) => true
    Some(False) => false
    Some(_) => {
      push_issue(
        issues,
        "\{path}.default",
        "bad-type",
        "default must be a boolean",
      )
      false
    }
  }
  let on_policy_change = match obj.get("on_policy_change") {
    None => "new-events-only"
    Some(String("new-events-only")) => "new-events-only"
    Some(String(other)) => {
      push_issue(
        issues,
        "\{path}.on_policy_change",
        "unsupported",
        "on_policy_change \"\{other}\" is not supported (only \"new-events-only\")",
      )
      "new-events-only"
    }
    Some(_) => {
      push_issue(
        issues,
        "\{path}.on_policy_change",
        "bad-type",
        "on_policy_change must be a string",
      )
      "new-events-only"
    }
  }
  if issues.length() > 0 {
    Err(issues)
  } else {
    let version = compute_policy_version(
      include, exclude, default, on_policy_change,
    )
    Ok(ProjectionPolicy::{
      include,
      exclude,
      default,
      on_policy_change,
      version,
    })
  }
}

///|
/// Parses a `result-projection` sink URL: `mqtt://` or `mqtts://` broker
/// authority, a non-empty result topic, and a query with `qos=1` (required),
/// `retain` absent or `0`/`false`, and `ca=<path>` for `mqtts://`. Returns the
/// topic path on success; issues are pushed into `issues`.
fn parse_projection_url(
  url : String,
  path : String,
  issues : Array[ResultIssue],
) -> String? {
  let (tls, skip) = if url.has_prefix("mqtts://") {
    (true, 8)
  } else if url.has_prefix("mqtt://") {
    (false, 7)
  } else {
    push_issue(
      issues, path, "bad-value", "url must start with mqtt:// or mqtts://",
    )
    return None
  }
  let rest = url[skip:url.length()].to_owned()
  let (head, query) = match rest.split_once("?") {
    Some((h, q)) => (h.to_owned(), q.to_owned())
    None => (rest, "")
  }
  let (authority, topic) = match head.split_once("/") {
    Some((a, t)) => (a.to_owned(), t.to_owned())
    None => {
      push_issue(
        issues, path, "bad-value", "url must include a result topic (mqtt://host[:port]/<topic>?qos=1&retain=0)",
      )
      return None
    }
  }
  if authority.length() == 0 {
    push_issue(
      issues, path, "bad-value", "url must include a non-empty broker authority",
    )
    return None
  }
  if topic.length() == 0 {
    push_issue(
      issues, path, "bad-value", "url must include a non-empty result topic",
    )
    return None
  }
  if !valid_topic_prefix(topic) {
    push_issue(
      issues, path, "bad-value", "url topic must be slash-separated non-empty segments of [A-Za-z0-9._-]",
    )
  }
  let mut has_qos = false
  let mut has_ca = false
  let seen : Array[String] = []
  if query.length() > 0 {
    for pair in query.split("&") {
      if pair.length() == 0 {
        continue
      }
      let (key, value) = match pair.split_once("=") {
        Some((k, v)) => (k.to_owned(), v.to_owned())
        None => (pair.to_owned(), "")
      }
      if seen.contains(key) {
        push_issue(
          issues,
          path,
          "bad-value",
          "duplicate url query parameter \"\{key}\"",
        )
        continue
      }
      seen.push(key)
      match key {
        "qos" =>
          if value == "1" {
            has_qos = true
          } else {
            push_issue(
              issues, path, "bad-value", "url query qos must be 1 (the result bus publishes at QoS 1)",
            )
          }
        "retain" =>
          if value == "0" || value == "false" {
            ()
          } else {
            push_issue(
              issues, path, "bad-value", "url query retain must be 0 or false (the result bus never uses retained messages)",
            )
          }
        "ca" =>
          if value.length() == 0 {
            push_issue(
              issues, path, "bad-value", "url query ca must not be empty",
            )
          } else {
            has_ca = true
          }
        _ =>
          push_issue(
            issues,
            path,
            "bad-value",
            "unknown url query parameter \"\{key}\" (only qos, retain and ca are allowed)",
          )
      }
    }
  }
  if !has_qos {
    push_issue(issues, path, "bad-value", "url query must include qos=1")
  }
  if tls && !has_ca {
    push_issue(
      issues, path, "missing-field", "mqtts:// urls require a non-empty ca=<path> query parameter",
    )
  }
  if !tls && has_ca {
    push_issue(
      issues, path, "bad-value", "ca is only valid with mqtts:// (plain mqtt:// carries no CA)",
    )
  }
  Some(topic)
}

///|
/// Parses a `result-projection` sink object (PipelineSpec sink). Allowed keys:
/// `type`, `url`, `env`, `tenant`, `pipeline`, `policy`, `ledger_topic`.
/// `url` carries the MQTT topic, `qos=1` and `retain=0`; `env`, `tenant` and
/// `pipeline` identify the tenant boundary the gate must enforce.
pub fn parse_result_projection_sink(
  obj : Map[String, Json],
  path : String,
) -> Result[ResultProjectionSpec, Array[ResultIssue]] {
  let issues : Array[ResultIssue] = []
  reject_unknown(
    obj,
    ["type", "url", "env", "tenant", "pipeline", "policy", "ledger_topic"],
    path,
    issues,
  )
  match obj.get("type") {
    None => ()
    Some(String("result-projection")) => ()
    Some(String(other)) =>
      push_issue(
        issues,
        "\{path}.type",
        "bad-value",
        "type must be \"result-projection\" (got \"\{other}\")",
      )
    Some(_) =>
      push_issue(issues, "\{path}.type", "bad-type", "type must be a string")
  }
  let env = req_segment(obj, "env", path, issues)
  let tenant = req_segment(obj, "tenant", path, issues)
  let pipeline = req_segment(obj, "pipeline", path, issues)
  let mut mqtt_url = ""
  let mut mqtt_topic = ""
  match obj.get("url") {
    None =>
      push_issue(
        issues,
        "\{path}.url",
        "missing-field",
        "url is required (mqtt://host[:port]/<topic>?qos=1&retain=0)",
      )
    Some(String(raw)) => {
      mqtt_url = raw
      match parse_projection_url(raw, "\{path}.url", issues) {
        Some(topic) => mqtt_topic = topic
        None => ()
      }
    }
    Some(_) =>
      push_issue(issues, "\{path}.url", "bad-type", "url must be a string")
  }
  let policy = match opt_object(obj, "policy", path, issues) {
    None => empty_projection_policy()
    Some(p) =>
      match parse_projection_policy(p, "\{path}.policy") {
        Ok(parsed) => parsed
        Err(errs) => {
          for e in errs {
            issues.push(e)
          }
          empty_projection_policy()
        }
      }
  }
  let ledger_topic = opt_nonempty_string(obj, "ledger_topic", path, issues)
  if issues.length() > 0 {
    Err(issues)
  } else {
    Ok(ResultProjectionSpec::{
      mqtt_url,
      mqtt_topic,
      ledger_topic,
      env,
      tenant,
      pipeline,
      policy,
    })
  }
}

///|
/// Parses a FlowSpec top-level `result_bus` object. Allowed keys: `env`,
/// `tenant`, `mqtt`, `policy`, `event`, `ledger_topic`. The MQTT target is a
/// bare broker URL (the host appends the topic); `policy` defaults to the
/// empty policy (project nothing); `event` defaults to the empty mapping
/// (built-in §3.2 defaults).
pub fn parse_result_bus(
  obj : Map[String, Json],
  path : String,
) -> Result[ResultBusConfig, Array[ResultIssue]] {
  let issues : Array[ResultIssue] = []
  reject_unknown(
    obj,
    ["env", "tenant", "mqtt", "policy", "event", "ledger_topic"],
    path,
    issues,
  )
  let env = req_segment(obj, "env", path, issues)
  let tenant = req_segment(obj, "tenant", path, issues)
  let mut base_url = ""
  let mut ca = ""
  let mut topic_prefix = "moonflux/v1/results"
  match obj.get("mqtt") {
    None =>
      push_issue(
        issues,
        "\{path}.mqtt",
        "missing-field",
        "mqtt is required ({\"url\": \"mqtt://host:port\", \"ca\": \"\", \"topic_prefix\": \"moonflux/v1/results\"})",
      )
    Some(Object(m)) => {
      let mpath = "\{path}.mqtt"
      reject_unknown(m, ["url", "ca", "topic_prefix"], mpath, issues)
      let mut tls = false
      let mut url_ok = false
      match m.get("url") {
        None =>
          push_issue(
            issues,
            "\{mpath}.url",
            "missing-field",
            "mqtt.url is required (a bare mqtt:// or mqtts:// broker address)",
          )
        Some(String(raw)) =>
          match mqtt_base_url(raw) {
            Some((is_tls, _)) => {
              tls = is_tls
              base_url = raw
              url_ok = true
            }
            None =>
              push_issue(
                issues,
                "\{mpath}.url",
                "bad-value",
                "mqtt.url must be a bare mqtt://host[:port] or mqtts://host[:port] broker address (no topic, no query, no trailing slash)",
              )
          }
        Some(_) =>
          push_issue(
            issues,
            "\{mpath}.url",
            "bad-type",
            "mqtt.url must be a string",
          )
      }
      let mut ca_ok = true
      match m.get("ca") {
        None => ()
        Some(String(raw)) => ca = raw
        Some(_) => {
          ca_ok = false
          push_issue(
            issues,
            "\{mpath}.ca",
            "bad-type",
            "mqtt.ca must be a string (the CA bundle path, empty for mqtt://)",
          )
        }
      }
      if ca_ok {
        let mut bad_query_char = false
        for i in 0..<ca.length() {
          let c = ca.unsafe_get(i)
          if c == '&' || c == '?' {
            bad_query_char = true
          }
        }
        if bad_query_char {
          push_issue(
            issues,
            "\{mpath}.ca",
            "bad-value",
            "mqtt.ca must not contain '&' or '?' (it is passed as the ca query parameter)",
          )
        }
        if url_ok {
          if tls && ca.length() == 0 {
            push_issue(
              issues,
              "\{mpath}.ca",
              "missing-field",
              "mqtts:// requires a non-empty ca (the CA bundle path)",
            )
          }
          if !tls && ca.length() > 0 {
            push_issue(
              issues,
              "\{mpath}.ca",
              "bad-value",
              "mqtt.ca must be empty for plain mqtt:// (no CA is used)",
            )
          }
        }
      }
      match m.get("topic_prefix") {
        None => ()
        Some(String(raw)) =>
          if valid_topic_prefix(raw) {
            topic_prefix = raw
          } else {
            push_issue(
              issues,
              "\{mpath}.topic_prefix",
              "bad-value",
              "topic_prefix must be slash-separated non-empty segments of [A-Za-z0-9._-] (no leading/trailing slash, no empty segment)",
            )
          }
        Some(_) =>
          push_issue(
            issues,
            "\{mpath}.topic_prefix",
            "bad-type",
            "topic_prefix must be a string",
          )
      }
    }
    Some(_) =>
      push_issue(
        issues,
        "\{path}.mqtt",
        "bad-type",
        "mqtt must be an object ({\"url\": ..., \"ca\": ..., \"topic_prefix\": ...})",
      )
  }
  let policy = match opt_object(obj, "policy", path, issues) {
    None => empty_projection_policy()
    Some(p) =>
      match parse_projection_policy(p, "\{path}.policy") {
        Ok(parsed) => parsed
        Err(errs) => {
          for e in errs {
            issues.push(e)
          }
          empty_projection_policy()
        }
      }
  }
  let event = match opt_object(obj, "event", path, issues) {
    None => empty_event_mapping()
    Some(e) =>
      match parse_event_mapping(e, "\{path}.event") {
        Ok(parsed) => parsed
        Err(errs) => {
          for err in errs {
            issues.push(err)
          }
          empty_event_mapping()
        }
      }
  }
  let ledger_topic = opt_nonempty_string(obj, "ledger_topic", path, issues)
  if issues.length() > 0 {
    Err(issues)
  } else {
    Ok(ResultBusConfig::{
      env,
      tenant,
      mqtt: MqttProjectionTarget::{ base_url, ca, topic_prefix, },
      policy,
      event,
      ledger_topic,
    })
  }
}
