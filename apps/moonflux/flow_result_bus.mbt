// SPDX-License-Identifier: Apache-2.0
// FlowSpec result_bus -> runtime task construction. Contract: docs/result-bus.md
// §4; decision: README 291.
//
// The compiler (core/flow) parses `result_bus` and the per-rule notify hint.
// This file turns that into two ordinary PipelineSpec tasks:
//   * a `result-event` transform appended to the compute task's chain, so the
//     result log stores Result Event v1 envelopes; and
//   * one projection task (`<flow-id>-p<i>`) reading that result log through
//     the `result-projection` sink (gate + MQTT + ledger).

///|
fn flow_projection_name(flow_id : String, index : Int32) -> String {
  "\{flow_id}-p\{index}"
}

///|
/// Deterministic version for the compiled rule: a short SHA-1 over the rule
/// operator's id/version/config. A threshold/bucket/emit change therefore
/// changes `rule_version` and `config_version`; retries and re-applies with
/// the same config keep them stable.
fn flow_rule_version(flow : @flow.CompiledFlow) -> String {
  let parts : Array[Json] = []
  for t in flow.transforms {
    let item : Map[String, Json] = {}
    item["operator_id"] = Json::string(t.operator_id)
    item["version"] = Json::string(t.version)
    item["config"] = t.config
    parts.push(Json::object(item))
  }
  let hash = @result.sha1_hex(@result.canonical_json(Json::array(parts)))
  "sha1:" + hash[0:12].to_owned()
}

///|
/// The JSON config for the compute task's `result-event` transform. The
/// rule-level notify hint overrides `result_bus.event.notify`; the transform
/// itself still lets a record's own `notify` field veto (for generic
/// producers the FlowSpec rule operators do not emit one).
fn flow_event_transform_json(
  flow : @flow.CompiledFlow,
  rb : @result.ResultBusConfig,
  pipeline : String,
) -> Json {
  let m : Map[String, Json] = {}
  m["type"] = Json::string("result-event")
  m["env"] = Json::string(rb.env)
  m["tenant"] = Json::string(rb.tenant)
  m["pipeline"] = Json::string(pipeline)
  m["rule_id"] = Json::string(flow.rule_name)
  let version = flow_rule_version(flow)
  m["rule_version"] = Json::string(version)
  m["config_version"] = Json::string(version)
  m["key_field"] = Json::string(flow.result_key)
  let ev = rb.event
  match ev.kind {
    Some(v) => m["kind"] = Json::string(v)
    None => ()
  }
  match ev.severity {
    Some(v) => m["severity"] = Json::string(v)
    None => ()
  }
  match ev.event_type {
    Some(v) => m["event_type"] = Json::string(v)
    None => ()
  }
  match ev.title {
    Some(v) => m["title"] = Json::string(v)
    None => ()
  }
  match ev.message {
    Some(v) => m["message"] = Json::string(v)
    None => ()
  }
  match ev.alert_id_field {
    Some(v) => m["alert_id_field"] = Json::string(v)
    None => ()
  }
  match ev.entity_type {
    Some(v) => m["entity_type"] = Json::string(v)
    None => ()
  }
  match ev.entity_field {
    Some(v) => m["entity_field"] = Json::string(v)
    None => ()
  }
  match ev.status_field {
    Some(v) => m["status_field"] = Json::string(v)
    None => ()
  }
  // Event time: an explicit mapping wins. Otherwise FlowSpec derives it from
  // the result schema: alerts carry `lastAt` (ISO-8601), window aggregates
  // carry `window_end` (epoch ms). Neither means the result record's protocol
  // timestamp (for file sources that is ingest time, which is why the known
  // FlowSpec result shapes map to a business field).
  let explicit_time = match ev.event_time_field {
    Some(f) if f.length() > 0 => Some(f)
    _ => None
  }
  match explicit_time {
    Some(field) => {
      m["event_time_field"] = Json::string(field)
      match ev.event_time_format {
        Some(format) => m["event_time_format"] = Json::string(format)
        None => ()
      }
    }
    None =>
      if flow.result_schema_fields.contains("lastAt") {
        m["event_time_field"] = Json::string("lastAt")
        m["event_time_format"] = Json::string("iso8601")
      } else if flow.result_schema_fields.contains("window_end") {
        m["event_time_field"] = Json::string("window_end")
        m["event_time_format"] = Json::string("epoch_ms")
      } else {
        match ev.event_time_format {
          Some(format) => m["event_time_format"] = Json::string(format)
          None => ()
        }
      }
  }
  let notify : Bool? = match flow.rule_notify {
    Some(hint) => Some(hint.enabled)
    None => ev.notify
  }
  let reason : String? = match flow.rule_notify {
    Some(hint) =>
      if hint.reason.length() > 0 {
        Some(hint.reason)
      } else {
        ev.notify_reason
      }
    None => ev.notify_reason
  }
  match notify {
    Some(v) => m["notify"] = Json::boolean(v)
    None => ()
  }
  match reason {
    Some(v) => if v.length() > 0 { m["notify_reason"] = Json::string(v) }
    None => ()
  }
  let labels : Map[String, Json] = {}
  for pair in ev.labels {
    labels[pair.0] = Json::string(pair.1)
  }
  m["labels"] = Json::object(labels)
  Json::object(m)
}

///|
fn flow_projection_rule_json(rule : @result.ProjectionRule) -> Json {
  let m : Map[String, Json] = {}
  m["name"] = Json::string(rule.name)
  let match_obj : Map[String, Json] = {}
  for pair in rule.match_ {
    match_obj[pair.0] = Json::array(pair.1)
  }
  m["match"] = Json::object(match_obj)
  Json::object(m)
}

///|
/// Policy -> normalized JSON. The store parses it back at apply time; the
/// parsed policy version is recomputed there and must match what the plan
/// printed (the normalized form includes defaults, so omitted fields do not
/// change the version).
fn flow_projection_policy_json(policy : @result.ProjectionPolicy) -> Json {
  let include : Array[Json] = []
  for r in policy.include {
    include.push(flow_projection_rule_json(r))
  }
  let exclude : Array[Json] = []
  for r in policy.exclude {
    exclude.push(flow_projection_rule_json(r))
  }
  let m : Map[String, Json] = {}
  m["include"] = Json::array(include)
  m["exclude"] = Json::array(exclude)
  m["default"] = Json::boolean(policy.default)
  m["on_policy_change"] = Json::string(policy.on_policy_change)
  Json::object(m)
}

///|
fn flow_projection_ledger_topic(
  rb : @result.ResultBusConfig,
  out_topic : String,
) -> Result[String, String] {
  let ledger = match rb.ledger_topic {
    Some(topic) => topic
    None => "\{out_topic}.projection"
  }
  if !@spec.valid_topic_name(ledger) {
    return Err(
      "result_bus ledger topic '\{ledger}' is not a valid topic name (1..128 of [a-z0-9._-]); set result_bus.ledger_topic",
    )
  }
  if ledger == out_topic {
    return Err(
      "result_bus ledger topic '\{ledger}' must differ from the result topic",
    )
  }
  Ok(ledger)
}

///|
fn flow_projection_topic(
  rb : @result.ResultBusConfig,
  pipeline : String,
) -> Result[String, String] {
  @result.mqtt_topic_for(rb.mqtt.topic_prefix, rb.env, rb.tenant, pipeline)
}

///|
/// (name, mqtt topic, policy version, ledger topic) for plan output.
fn flow_projection_info(
  flow : @flow.CompiledFlow,
  rb : @result.ResultBusConfig,
  name : String,
  out_topic : String,
) -> Result[(String, String, String, String), String] {
  let topic = match flow_projection_topic(rb, flow.task_name) {
    Ok(topic) => topic
    Err(e) => return Err(e)
  }
  let ledger = match flow_projection_ledger_topic(rb, out_topic) {
    Ok(ledger) => ledger
    Err(e) => return Err(e)
  }
  Ok((name, topic, rb.policy.version, ledger))
}

///|
/// Builds the `result-projection` sink object for one result output.
fn flow_projection_sink_json(
  flow : @flow.CompiledFlow,
  rb : @result.ResultBusConfig,
  out_topic : String,
) -> Result[Json, String] {
  let url = match
    @result.build_mqtt_url(
      rb.mqtt.base_url,
      rb.mqtt.topic_prefix,
      rb.env,
      rb.tenant,
      flow.task_name,
      rb.mqtt.ca,
    ) {
    Ok(url) => url
    Err(e) => return Err(e)
  }
  let ledger = match flow_projection_ledger_topic(rb, out_topic) {
    Ok(ledger) => ledger
    Err(e) => return Err(e)
  }
  let sink : Map[String, Json] = {}
  sink["type"] = Json::string("result-projection")
  sink["url"] = Json::string(url)
  sink["env"] = Json::string(rb.env)
  sink["tenant"] = Json::string(rb.tenant)
  sink["pipeline"] = Json::string(flow.task_name)
  sink["policy"] = flow_projection_policy_json(rb.policy)
  sink["ledger_topic"] = Json::string(ledger)
  Ok(Json::object(sink))
}

///|
/// One projector task: a topic source over the result log, the projection
/// sink, and its own state topic for the persistent cursor (`--resume`).
fn flow_build_projection_task(
  flow : @flow.CompiledFlow,
  rb : @result.ResultBusConfig,
  name : String,
  out_topic : String,
) -> Result[(String, String), String] {
  let sink = match flow_projection_sink_json(flow, rb, out_topic) {
    Ok(sink) => sink
    Err(e) => return Err(e)
  }
  let spec : Map[String, Json] = {}
  let source : Map[String, Json] = {}
  source["type"] = Json::string("topic")
  source["name"] = Json::string(out_topic)
  source["from"] = Json::string("beginning")
  spec["source"] = Json::object(source)
  let topic : Map[String, Json] = {}
  topic["name"] = Json::string(out_topic)
  spec["topic"] = Json::object(topic)
  let state : Map[String, Json] = {}
  state["topic"] = Json::string("\{name}-state")
  spec["state"] = Json::object(state)
  spec["sink"] = sink
  let meta : Map[String, Json] = {}
  meta["name"] = Json::string(name)
  let doc : Map[String, Json] = {}
  doc["apiVersion"] = Json::string("moonflux.io/v1alpha1")
  doc["kind"] = Json::string("Pipeline")
  doc["metadata"] = Json::object(meta)
  doc["spec"] = Json::object(spec)
  Ok((name, Json::object(doc).stringify()))
}
