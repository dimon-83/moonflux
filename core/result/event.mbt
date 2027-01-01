// SPDX-License-Identifier: Apache-2.0
// core/result: Result Event v1 construction/validation, the Projection Gate
// evaluator and the projection ledger record. Contract: docs/result-bus.md
// §3, §5.2, §8.

///|
/// A non-empty string field of a record map; `None` for absent, empty or
/// non-string values (the §3.2 defaults only look at usable strings).
fn record_nonempty_string(r : Map[String, Json], key : String) -> String? {
  match r.get(key) {
    Some(String(s)) => if s.length() == 0 { None } else { Some(s) }
    _ => None
  }
}

///|
/// A field of a record map that may be any string (empty allowed).
fn record_any_string(r : Map[String, Json], key : String) -> String? {
  match r.get(key) {
    Some(String(s)) => Some(s)
    _ => None
  }
}

///|
/// Renders a JSON number as a decimal string for `entity.id`: integral values
/// print without a fractional part (and never in exponential notation, so a
/// numeric key like 1798383600000 stays readable); non-integral values use
/// the platform's shortest round-trip decimal form.
fn json_number_to_decimal(n : Double) -> String {
  let i = n.to_int64()
  if i.to_double() == n {
    i.to_string()
  } else {
    n.to_string()
  }
}

///|
fn event_string(event : Json, field : String) -> String {
  match event {
    Object(o) =>
      match o.get(field) {
        Some(String(s)) => s
        _ => ""
      }
    _ => ""
  }
}

///|
fn event_pipeline(event : Json) -> String {
  match event {
    Object(o) =>
      match o.get("source") {
        Some(Object(src)) =>
          match src.get("pipeline") {
            Some(String(s)) => s
            _ => ""
          }
        _ => ""
      }
    _ => ""
  }
}

///|
/// Builds a Result Event v1 envelope from a business result record.
///
/// `event_time = iso8601(record_timestamp_ms)`, `sequence` is the epoch-ms
/// number, `emitted_at = iso8601(emitted_at_ms)`. `event_id` is derived from
/// the canonical JSON of the envelope WITHOUT `event_id` and `emitted_at`, so
/// it is stable across host clock differences and sensitive to every other
/// field (including `data`). All other fields follow §3.2.
pub fn build_result_event(
  cfg : ResultEventConfig,
  record : Json,
  record_timestamp_ms : Int64,
  emitted_at_ms : Int64,
  trace_id : String,
) -> Result[Json, String] {
  let r = match record {
    Object(o) => o
    _ => return Err("result-event: record must be a JSON object")
  }
  let mapping = cfg.mapping
  // event_time / sequence: a configured business timestamp field wins over
  // the record's protocol (ingest) timestamp. `sequence` follows event_time,
  // so both the envelope ordering and event_id reflect the business time.
  let event_time_ms : Int64 = match mapping.event_time_field {
    Some(field) if field.length() > 0 => {
      let format = match mapping.event_time_format {
        Some("epoch_ms") => "epoch_ms"
        _ => "iso8601"
      }
      match r.get(field) {
        None =>
          return Err(
            "result-event: event_time_field \"\{field}\" is missing from the record",
          )
        Some(Number(n, ..)) =>
          if format == "epoch_ms" {
            let i = n.to_int64()
            if i.to_double() != n {
              return Err(
                "result-event: event_time_field \"\{field}\" must be an integral epoch_ms number",
              )
            }
            i
          } else {
            return Err(
              "result-event: event_time_field \"\{field}\" must be an iso8601 string (event_time_format is iso8601)",
            )
          }
        Some(String(text)) =>
          if format == "epoch_ms" {
            return Err(
              "result-event: event_time_field \"\{field}\" must be an epoch_ms number (event_time_format is epoch_ms)",
            )
          } else {
            match parse_iso8601_ms(text) {
              Ok(ms) => ms
              Err(e) =>
                return Err(
                  "result-event: event_time_field \"\{field}\" is not a valid iso8601 timestamp: \{e}",
                )
            }
          }
        Some(_) =>
          return Err(
            "result-event: event_time_field \"\{field}\" must be an iso8601 string or epoch_ms number",
          )
      }
    }
    _ => record_timestamp_ms
  }
  let event_time = iso8601_of_ms(event_time_ms)
  let emitted_at = iso8601_of_ms(emitted_at_ms)
  // event_type: mapping -> R.schema (non-empty) -> R.type (non-empty) -> "result"
  let event_type = match mapping.event_type {
    Some(s) if s.length() > 0 => s
    _ =>
      match record_nonempty_string(r, "schema") {
        Some(s) => s
        None =>
          match record_nonempty_string(r, "type") {
            Some(s) => s
            None => "result"
          }
      }
  }
  // kind: mapping -> "alert" when the record has a string status -> "result"
  let kind = match mapping.kind {
    Some(s) if s.length() > 0 => s
    _ =>
      match r.get("status") {
        Some(String(_)) => "alert"
        _ => "result"
      }
  }
  // status: R[status_field or "status"] when a non-empty string
  let status_field = match mapping.status_field {
    Some(f) if f.length() > 0 => f
    _ => "status"
  }
  let status = record_nonempty_string(r, status_field)
  // severity: mapping -> R.severity (non-empty) -> alert? warning : info
  let severity = match mapping.severity {
    Some(s) if s.length() > 0 => s
    _ =>
      match record_nonempty_string(r, "severity") {
        Some(s) => s
        None => if kind == "alert" { "warning" } else { "info" }
      }
  }
  // alert_id: R[alert_id_field or "alertId"] when a non-empty string
  let alert_id_field = match mapping.alert_id_field {
    Some(f) if f.length() > 0 => f
    _ => "alertId"
  }
  let alert_id = record_nonempty_string(r, alert_id_field)
  // entity: entity_field -> R.point (non-empty string) -> key_field (present)
  let entity_field : String? = match mapping.entity_field {
    Some(f) if f.length() > 0 => Some(f)
    _ =>
      if record_nonempty_string(r, "point") is Some(_) {
        Some("point")
      } else if mapping.key_field.length() > 0 && r.contains(mapping.key_field) {
        Some(mapping.key_field)
      } else {
        None
      }
  }
  let mut entity : Json? = None
  match entity_field {
    Some(field) =>
      match r.get(field) {
        Some(String(s)) =>
          if s.length() > 0 {
            let etype = match mapping.entity_type {
              Some(t) if t.length() > 0 => t
              _ => field
            }
            let e : Map[String, Json] = Map([])
            e["type"] = Json::string(etype)
            e["id"] = Json::string(s)
            entity = Some(Json::object(e))
          }
        Some(Number(n, ..)) => {
          let etype = match mapping.entity_type {
            Some(t) if t.length() > 0 => t
            _ => field
          }
          let e : Map[String, Json] = Map([])
          e["type"] = Json::string(etype)
          e["id"] = Json::string(json_number_to_decimal(n))
          entity = Some(Json::object(e))
        }
        _ => ()
      }
    None => ()
  }
  // title / message
  let title = match mapping.title {
    Some(s) => s
    None =>
      match record_any_string(r, "type") {
        Some(s) => s
        None => ""
      }
  }
  let message = match mapping.message {
    Some(s) => s
    None => ""
  }
  // notify: R.notify (bool) -> mapping.notify -> true
  let notify : Bool = match r.get("notify") {
    Some(True) => true
    Some(False) => false
    _ =>
      match mapping.notify {
        Some(b) => b
        None => true
      }
  }
  // notify_reason: R.notify_reason -> mapping.notify_reason -> "rule-notify"
  // (only when notify is false and no reason was given)
  let notify_reason : String? = match
    record_nonempty_string(r, "notify_reason") {
    Some(s) => Some(s)
    None =>
      match mapping.notify_reason {
        Some(s) if s.length() > 0 => Some(s)
        _ => if !notify { Some("rule-notify") } else { None }
      }
  }
  // labels from the mapping (sorted for determinism)
  let labels : Map[String, Json] = Map([])
  for pair in mapping.labels {
    labels[pair.0] = Json::string(pair.1)
  }
  // source identity
  let source : Map[String, Json] = Map([])
  source["pipeline"] = Json::string(cfg.pipeline)
  source["rule_id"] = Json::string(cfg.rule_id)
  source["rule_version"] = Json::string(cfg.rule_version)
  source["config_version"] = Json::string(cfg.config_version)
  // the hashed body: everything except event_id and emitted_at
  let body : Map[String, Json] = Map([])
  body["schema"] = Json::string(result_schema())
  body["event_type"] = Json::string(event_type)
  body["event_time"] = Json::string(event_time)
  body["env"] = Json::string(cfg.env)
  body["tenant"] = Json::string(cfg.tenant)
  body["source"] = Json::object(source)
  match entity {
    Some(e) => body["entity"] = e
    None => ()
  }
  match alert_id {
    Some(a) => body["alert_id"] = Json::string(a)
    None => ()
  }
  body["kind"] = Json::string(kind)
  match status {
    Some(s) => body["status"] = Json::string(s)
    None => ()
  }
  body["severity"] = Json::string(severity)
  body["sequence"] = Json::number(event_time_ms.to_double())
  body["title"] = Json::string(title)
  body["message"] = Json::string(message)
  body["data"] = Json::object(r)
  body["labels"] = Json::object(labels)
  body["trace_id"] = Json::string(trace_id)
  body["notify"] = Json::boolean(notify)
  match notify_reason {
    Some(s) => body["notify_reason"] = Json::string(s)
    None => ()
  }
  let hash = sha1_hex(canonical_json(Json::object(body)))
  body["event_id"] = Json::string("evt-" + hash[0:32].to_owned())
  body["emitted_at"] = Json::string(emitted_at)
  Ok(Json::object(body))
}

///|
fn check_nonempty(field : String, value : Json?) -> Result[Unit, String] {
  match value {
    Some(String(s)) =>
      if s.length() > 0 {
        Ok(())
      } else {
        Err("\{field} must not be empty")
      }
    Some(_) => Err("\{field} must be a string")
    None => Err("\{field} is required")
  }
}

///|
fn check_string(field : String, value : Json?) -> Result[Unit, String] {
  match value {
    Some(String(_)) => Ok(())
    Some(_) => Err("\{field} must be a string")
    None => Err("\{field} is required")
  }
}

///|
/// Strictly validates one Result Event v1 envelope. Checks `schema`, every
/// required field and its type, `source`/`data`/`entity` shapes, `labels` as
/// an object of strings, numeric `sequence`, and optional fields when present.
/// Unknown **additional top-level** fields are ignored (forward compatible).
/// A `moonflux.result.v1` record with a damaged field is an error naming the
/// field — callers fail the batch (fail-closed) on it.
pub fn validate_result_event(event : Json) -> Result[Unit, String] {
  let obj = match event {
    Object(o) => o
    _ => return Err("result event must be a JSON object")
  }
  match obj.get("schema") {
    Some(String(s)) =>
      if s == result_schema() {
        ()
      } else {
        return Err(
          "result event: schema must be \"moonflux.result.v1\" (got \"\{s}\")",
        )
      }
    Some(_) => return Err("result event: schema must be a string")
    None => return Err("result event: schema is required")
  }
  let required : Array[String] = [
    "event_id", "event_type", "event_time", "emitted_at", "env", "tenant",
  ]
  for field in required {
    match check_nonempty(field, obj.get(field)) {
      Ok(_) => ()
      Err(e) => return Err("result event: " + e)
    }
  }
  match obj.get("source") {
    None => return Err("result event: source is required")
    Some(Object(src)) => {
      match check_nonempty("source.pipeline", src.get("pipeline")) {
        Ok(_) => ()
        Err(e) => return Err("result event: " + e)
      }
      let optional : Array[String] = [
        "rule_id", "rule_version", "config_version",
      ]
      for field in optional {
        match src.get(field) {
          None => ()
          Some(String(_)) => ()
          Some(_) =>
            return Err("result event: source.\{field} must be a string")
        }
      }
    }
    Some(_) => return Err("result event: source must be an object")
  }
  for field in ["kind", "severity"] {
    match check_nonempty(field, obj.get(field)) {
      Ok(_) => ()
      Err(e) => return Err("result event: " + e)
    }
  }
  for field in ["title", "message", "trace_id"] {
    match check_string(field, obj.get(field)) {
      Ok(_) => ()
      Err(e) => return Err("result event: " + e)
    }
  }
  match obj.get("data") {
    None => return Err("result event: data is required")
    Some(Object(_)) => ()
    Some(_) => return Err("result event: data must be an object")
  }
  match obj.get("labels") {
    None => return Err("result event: labels is required")
    Some(Object(labels)) =>
      for key, value in labels {
        match value {
          String(_) => ()
          _ => return Err("result event: labels.\{key} must be a string")
        }
      }
    Some(_) =>
      return Err("result event: labels must be an object of string values")
  }
  match obj.get("sequence") {
    None => return Err("result event: sequence is required")
    Some(Number(_, ..)) => ()
    Some(_) => return Err("result event: sequence must be a number")
  }
  match obj.get("notify") {
    None => ()
    Some(True) | Some(False) => ()
    Some(_) => return Err("result event: notify must be a boolean")
  }
  match obj.get("notify_reason") {
    None => ()
    Some(String(_)) => ()
    Some(_) => return Err("result event: notify_reason must be a string")
  }
  match obj.get("status") {
    None => ()
    Some(String(s)) =>
      if s.length() == 0 {
        return Err("result event: status must not be empty")
      }
    Some(_) => return Err("result event: status must be a string")
  }
  match obj.get("alert_id") {
    None => ()
    Some(String(_)) => ()
    Some(_) => return Err("result event: alert_id must be a string")
  }
  match obj.get("entity") {
    None => ()
    Some(Object(entity)) => {
      match check_nonempty("entity.type", entity.get("type")) {
        Ok(_) => ()
        Err(e) => return Err("result event: " + e)
      }
      match check_nonempty("entity.id", entity.get("id")) {
        Ok(_) => ()
        Err(e) => return Err("result event: " + e)
      }
    }
    Some(_) => return Err("result event: entity must be an object")
  }
  Ok(())
}

///|
/// Reads one event field for Projection Gate matching. `pipeline` comes from
/// `source.pipeline`; `labels.<key>` reads `labels[key]`. A missing field (or
/// a non-object event) yields `None`, which never matches.
fn event_field(event : Json, field : String) -> Json? {
  match event {
    Object(o) =>
      if field == "env" {
        o.get("env")
      } else if field == "tenant" {
        o.get("tenant")
      } else if field == "pipeline" {
        match o.get("source") {
          Some(Object(src)) => src.get("pipeline")
          _ => None
        }
      } else if field == "kind" {
        o.get("kind")
      } else if field == "status" {
        o.get("status")
      } else if field == "severity" {
        o.get("severity")
      } else if field == "event_type" {
        o.get("event_type")
      } else if field == "notify" {
        o.get("notify")
      } else if field == "alert_id" {
        o.get("alert_id")
      } else if field.has_prefix("labels.") && field.length() > 7 {
        let key = field[7:field.length()].to_owned()
        match o.get("labels") {
          Some(Object(labels)) => labels.get(key)
          _ => None
        }
      } else {
        None
      }
    _ => None
  }
}

///|
/// A rule matches when ALL its match fields match. Within one field, the
/// event's value must equal at least one allowed value (OR). A field the
/// event does not carry never matches.
fn rule_matches(rule : ProjectionRule, event : Json) -> Bool {
  for pair in rule.match_ {
    let (field, allowed_values) = pair
    let actual = event_field(event, field)
    match actual {
      None => return false
      Some(value) => {
        let mut hit = false
        for allowed in allowed_values {
          if value == allowed {
            hit = true
            break
          }
        }
        if !hit {
          return false
        }
      }
    }
  }
  true
}

///|
/// Evaluates the Projection Gate for one validated event. Order (§5.2):
/// 1. built-in env guard (`backtest`/`test` never project, unbypassable);
/// 2. `notify == false` veto;
/// 3. first matching `exclude` rule -> no projection;
/// 4. first matching `include` rule -> projection;
/// 5. `default`.
///
/// The caller is responsible for envelope validation and for matching the
/// event's env/tenant/pipeline against the projection task's configuration.
pub fn evaluate_projection(
  policy : ProjectionPolicy,
  event : Json,
) -> ProjectionDecision {
  // 1. built-in environment guard (cannot be overridden by any rule)
  match event_field(event, "env") {
    Some(String(env)) =>
      if env == "backtest" || env == "test" {
        return ProjectionDecision::{ projected: false, reason: "env:" + env, }
      }
    _ => ()
  }
  // 2. event-level veto
  match event_field(event, "notify") {
    Some(False) =>
      return ProjectionDecision::{
        projected: false,
        reason: "event:notify-false",
      }
    _ => ()
  }
  // 3. exclude rules, in declaration order
  for rule in policy.exclude {
    if rule_matches(rule, event) {
      return ProjectionDecision::{
        projected: false,
        reason: "exclude:" + rule.name,
      }
    }
  }
  // 4. include rules, in declaration order (first match wins)
  for rule in policy.include {
    if rule_matches(rule, event) {
      return ProjectionDecision::{
        projected: true,
        reason: "include:" + rule.name,
      }
    }
  }
  // 5. default
  if policy.default {
    ProjectionDecision::{ projected: true, reason: "default", }
  } else {
    ProjectionDecision::{ projected: false, reason: "default-false", }
  }
}

///|
/// Builds a projection ledger record for one valid Result Event. `event` is
/// expected to have passed `validate_result_event`; missing/mistyped fields
/// are rendered as empty strings rather than panicking. `decided_at` is the
/// host wall clock passed in as epoch milliseconds.
pub fn build_ledger_record(
  event : Json,
  decision : ProjectionDecision,
  policy_version : String,
  mqtt_topic : String,
  decided_at_ms : Int64,
) -> Json {
  let doc : Map[String, Json] = Map([])
  doc["schema"] = Json::string(ledger_schema())
  doc["event_id"] = Json::string(event_string(event, "event_id"))
  doc["event_type"] = Json::string(event_string(event, "event_type"))
  doc["event_time"] = Json::string(event_string(event, "event_time"))
  doc["env"] = Json::string(event_string(event, "env"))
  doc["tenant"] = Json::string(event_string(event, "tenant"))
  doc["pipeline"] = Json::string(event_pipeline(event))
  doc["projected"] = Json::boolean(decision.projected)
  doc["reason"] = Json::string(decision.reason)
  doc["policy_version"] = Json::string(policy_version)
  doc["mqtt_topic"] = Json::string(mqtt_topic)
  doc["decided_at"] = Json::string(iso8601_of_ms(decided_at_ms))
  Json::object(doc)
}
