// SPDX-License-Identifier: Apache-2.0
// Result Bus runtime: the `result-event` transform and the
// `result-projection` sink. Contract: docs/result-bus.md; decision: README 291.
//
// The transform replaces each record's value with a Result Event v1 envelope.
// The sink is the projection stage: it validates envelopes, evaluates the
// Projection Gate, publishes only the passing event bytes to MQTT (QoS 1,
// retain=false) and appends one ledger record per valid event. It never
// rewrites the payload: the bytes published are exactly the bytes read from
// the result log.

///|
/// Extract the W3C trace-id from a record's `traceparent` header ("" when
/// absent or malformed). Header names are compared case-insensitively, like
/// the callout's trace propagation.
fn result_trace_id_of(headers : Array[(Bytes, Bytes)]) -> String {
  for pair in headers {
    let (key, raw) = pair
    let name = @utf8.decode_lossy(key[0:key.length()]).to_lower()
    if name == "traceparent" {
      let value = @utf8.decode_lossy(raw[0:raw.length()])
      return @result.extract_trace_id(value)
    }
  }
  ""
}

///|
/// Applies one `result-event` transform to one record: parse the business
/// value, build the envelope, emit it with the same key/timestamp/headers.
/// A value that is not valid JSON (or not a JSON object) is a named failure:
/// the transform cannot invent an envelope for data it did not understand.
fn apply_result_event_transform(
  cfg : @result.ResultEventConfig,
  record : @protocol.Record,
  emitted_at_ms : Int64,
) -> Result[@protocol.Record, String] {
  let text = @utf8.decode_lossy(record.value[0:record.value.length()])
  let parsed = @json.parse(text) catch {
    _ => return Err("record value is not valid JSON")
  }
  let trace_id = result_trace_id_of(record.headers)
  match
    @result.build_result_event(
      cfg,
      parsed,
      record.timestamp,
      emitted_at_ms,
      trace_id,
    ) {
    Ok(event) => {
      let encoded = event.stringify()
      Ok(@protocol.Record::{
        timestamp: record.timestamp,
        key: record.key,
        value: @utf8.encode(encoded[0:encoded.length()]),
        headers: record.headers,
      })
    }
    Err(e) => Err(e)
  }
}

///|
fn result_json_string(obj : Map[String, Json], key : String) -> String {
  match obj.get(key) {
    Some(String(text)) => text
    _ => ""
  }
}

///|
/// The event identity the projector is configured for. A mismatch is a
/// fail-closed error: publishing tenant A's event to tenant B's topic is
/// worse than stopping the batch.
fn result_event_identity(
  event : Json,
) -> Result[(String, String, String), String] {
  match event {
    Object(obj) => {
      let env = result_json_string(obj, "env")
      let tenant = result_json_string(obj, "tenant")
      let pipeline = match obj.get("source") {
        Some(Object(src)) => result_json_string(src, "pipeline")
        _ => ""
      }
      if env.length() == 0 || tenant.length() == 0 || pipeline.length() == 0 {
        return Err("event identity (env/tenant/source.pipeline) is incomplete")
      }
      Ok((env, tenant, pipeline))
    }
    _ => Err("event must be a JSON object")
  }
}

///|
/// Classifies a result-log record: `Some(event)` is a validated
/// `moonflux.result.v1` envelope; `None` is a non-Result-Bus record (legacy
/// flat alert or anything else) that the projector skips; `Err` is a corrupt
/// envelope (schema says result.v1 but validation failed) — fail-closed.
fn result_projection_event_of_value(value : Bytes) -> Result[Json?, String] {
  let text = @utf8.decode_lossy(value[0:value.length()])
  let parsed = @json.parse(text) catch { _ => return Ok(None) }
  let is_envelope = match parsed {
    Object(obj) =>
      match obj.get("schema") {
        Some(String("moonflux.result.v1")) => true
        _ => false
      }
    _ => false
  }
  if !is_envelope {
    return Ok(None)
  }
  match @result.validate_result_event(parsed) {
    Ok(_) => Ok(Some(parsed))
    Err(e) => Err("invalid moonflux.result.v1 envelope: \{e}")
  }
}

///|
/// One batch through the projection stage.
///
/// Order is deliberate: validate + gate every record, publish the projected
/// records (QoS 1 flush waits for PUBACK), then append one ledger batch. A
/// failure at any step returns Err, so the pipeline retries the whole batch
/// and does not advance the projection cursor. That is at-least-once: a
/// retry may republish/relog earlier records, and consumers dedupe by
/// `event_id`.
fn result_projection_flush(
  spec : @result.ResultProjectionSpec,
  mqtt : @connectors.Sink,
  ledger_log : @log.SegmentedLog?,
  records : Array[@protocol.Record],
) -> Result[Unit, String] {
  let now = @env.now().reinterpret_as_int64()
  let projected : Array[@protocol.Record] = []
  let ledger_records : Array[@protocol.Record] = []
  let mut skipped = 0
  for record in records {
    let event = match result_projection_event_of_value(record.value) {
      Ok(None) => {
        skipped = skipped + 1
        continue
      }
      Ok(Some(event)) => event
      Err(e) => return Err("result-projection: \{e}")
    }
    match result_event_identity(event) {
      Ok((env, tenant, pipeline)) =>
        if env != spec.env || tenant != spec.tenant || pipeline != spec.pipeline {
          return Err(
            "result-projection: event identity env=\{env} tenant=\{tenant} pipeline=\{pipeline} does not match this projector (env=\{spec.env} tenant=\{spec.tenant} pipeline=\{spec.pipeline})",
          )
        }
      Err(e) => return Err("result-projection: \{e}")
    }
    let decision = @result.evaluate_projection(spec.policy, event)
    if decision.projected {
      projected.push(record)
    }
    match ledger_log {
      Some(_) => {
        let ledger = @result.build_ledger_record(
          event,
          decision,
          spec.policy.version,
          spec.mqtt_topic,
          now,
        )
        let ledger_text = ledger.stringify()
        let event_id = match event {
          Object(obj) => result_json_string(obj, "event_id")
          _ => ""
        }
        let key = @utf8.encode(event_id[0:event_id.length()])
        ledger_records.push(@protocol.Record::{
          timestamp: now,
          key,
          value: @utf8.encode(ledger_text[0:ledger_text.length()]),
          headers: [],
        })
      }
      None => ()
    }
  }
  if skipped > 0 {
    warn(
      "result-projection: skipped \{skipped} record(s) that are not moonflux.result.v1\n",
    )
  }
  if projected.length() > 0 {
    match (mqtt.flush)(projected) {
      Ok(_) => ()
      Err(e) => return Err("result-projection: mqtt publish: \{e}")
    }
  }
  if ledger_records.length() > 0 {
    match ledger_log {
      Some(log) =>
        match log.append(ledger_records) {
          Ok(_) => ()
          Err(e) => return Err("result-projection: ledger append: \{e}")
        }
      None => ()
    }
  }
  Ok(())
}

///|
/// Builds the `result-projection` host sink. Validation is intentionally
/// duplicated from the spec parser where the runtime owns the fact: the URL
/// must actually parse as MQTT QoS 1 / retain=false, and the ledger requires
/// the local data dir (the R1 boundary; FlowSpec projectors are local).
fn result_projection_sink(
  spec : @result.ResultProjectionSpec,
  data_dir : String,
  cluster_data : Bool,
) -> Result[@connectors.Sink, String] {
  let parsed = match @connectors.parse_mqtt_url(spec.mqtt_url) {
    Ok(url) => url
    Err(e) => return Err("result-projection: mqtt url: \{e}")
  }
  if parsed.qos != 1 {
    return Err(
      "result-projection requires MQTT QoS 1; the url specifies qos=\{parsed.qos}",
    )
  }
  if parsed.retain {
    return Err(
      "result-projection requires retain=false; alert events must not be retained",
    )
  }
  if parsed.topic != spec.mqtt_topic {
    return Err(
      "result-projection: mqtt url topic '\{parsed.topic}' differs from configured topic '\{spec.mqtt_topic}'",
    )
  }
  let ledger_log : @log.SegmentedLog? = match spec.ledger_topic {
    Some(topic) => {
      if cluster_data {
        return Err(
          "result-projection: ledger_topic requires a local --data-dir (the R1 ledger is not available in cluster-data mode)",
        )
      }
      match open_topic_log(data_dir, topic) {
        Ok(log) => Some(log)
        Err(e) => return Err("result-projection: ledger topic \{topic}: \{e}")
      }
    }
    None => None
  }
  let mqtt = @connectors.mqtt_sink(spec.mqtt_url)
  Ok(@connectors.Sink::{
    name: "result-projection:\{spec.mqtt_topic}",
    flush: fn(records) {
      result_projection_flush(spec, mqtt, ledger_log, records)
    },
  })
}
