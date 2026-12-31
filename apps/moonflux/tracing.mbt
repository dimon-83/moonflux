// SPDX-License-Identifier: Apache-2.0
// Pipeline-run trace spans and the OTLP/HTTP JSON exporter (wave 1).
//
// Trace CONTEXT already travels with records (decision 207). This file is the
// host-side producer: a delivered batch becomes one or more spans, each
// correlated with the record's W3C traceparent when it carries one, and the
// batch is exported to an operator-supplied OTLP/HTTP JSON endpoint. It is
// opt-in; without --otlp-endpoint no clock, id or HTTP request is added to the
// data path. Export is best-effort observability: a refused collector is a
// warning, never a sink failure.

///|
priv struct PipelineTraceState {
  mut endpoint : String
  mut sample_percent : Int32
  mut timeout_ms : Int32
  mut run_seed : Int64
  mut warned : Bool
}

///|
let pipeline_trace_state : PipelineTraceState = PipelineTraceState::{
  endpoint: "",
  sample_percent: 0,
  timeout_ms: 0,
  run_seed: 0L,
  warned: false,
}

///|
fn pipeline_trace_enabled() -> Bool {
  pipeline_trace_state.endpoint.length() > 0
}

///|
/// Parses the opt-in flags once per `pipeline run`. The endpoint is the full
/// OTLP/HTTP traces URL (for example http://127.0.0.1:4318/v1/traces).
fn pipeline_trace_init(flags : Flags) -> Unit {
  let endpoint = flags.get("otlp-endpoint") |> unwrap_or("")
  let sample_text = flags.get("trace-sample")
  let timeout_text = flags.get("otlp-timeout-ms")
  if endpoint.length() == 0 {
    match (sample_text, timeout_text) {
      (Some(_), _) | (_, Some(_)) =>
        fail("--trace-sample and --otlp-timeout-ms require --otlp-endpoint")
      _ => ()
    }
    pipeline_trace_state.endpoint = ""
    return
  }
  let sample = match sample_text {
    Some(text) =>
      match (Ok(@string.parse_int(text)) catch { e => Err(e) }) {
        Ok(n) if n >= 0 && n <= 100 => n
        _ =>
          fail(
            "--trace-sample expects an integer percentage 0..100, got \{text}",
          )
      }
    None => 100
  }
  let timeout = match timeout_text {
    Some(text) =>
      match (Ok(@string.parse_int(text)) catch { e => Err(e) }) {
        Ok(n) if n > 0 => n
        _ => fail("--otlp-timeout-ms expects a positive integer, got \{text}")
      }
    None => 1000
  }
  match @connectors.parse_http_url(endpoint) {
    Ok((scheme, _, _, _)) =>
      if scheme != "http" {
        fail(
          "--otlp-endpoint must use http:// (OTLP/HTTP JSON; https is not supported yet)",
        )
      }
    Err(e) => fail("--otlp-endpoint: \{e}")
  }
  pipeline_trace_state.endpoint = endpoint
  pipeline_trace_state.sample_percent = sample
  pipeline_trace_state.timeout_ms = timeout
  pipeline_trace_state.run_seed = now_ms()
  pipeline_trace_state.warned = false
}

///|
/// A trace-aware attribute in OTLP JSON form.
fn pipeline_trace_string_attr(key : String, value : String) -> Json {
  let attr : Map[String, Json] = {}
  attr["key"] = Json::string(key)
  let inner : Map[String, Json] = {}
  inner["stringValue"] = Json::string(value)
  attr["value"] = Json::object(inner)
  Json::object(attr)
}

///|
fn pipeline_trace_int_attr(key : String, value : Int64) -> Json {
  let attr : Map[String, Json] = {}
  attr["key"] = Json::string(key)
  let inner : Map[String, Json] = {}
  // OTLP JSON encodes 64-bit integers as strings.
  inner["intValue"] = Json::string(value.to_string())
  attr["value"] = Json::object(inner)
  Json::object(attr)
}

///|
/// One lowercase hex word of a trace/span id.
fn pipeline_trace_u32_hex(value : UInt32) -> String {
  let buf = Buffer::Buffer()
  buf.write_uint_be(value)
  @codec.hex_encode(buf.to_bytes())
}

///|
/// A 32-hex trace id derived from a seed. Deterministic so the correlation is
/// reproducible; never all zero (W3C refuses that).
fn pipeline_trace_trace_id(seed : String) -> String {
  let sb = StringBuilder::new()
  for i in 0..<4 {
    let value = @codec.crc32c(@utf8.encode("\{seed}:\{i}"))
    sb.write_string(pipeline_trace_u32_hex(value))
  }
  let text = sb.to_string()
  if text == "00000000000000000000000000000000" {
    "00000000000000000000000000000001"
  } else {
    text
  }
}

///|
/// A 16-hex span id derived from a seed, never all zero.
fn pipeline_trace_span_id(seed : String) -> String {
  let hi = @codec.crc32c(@utf8.encode("\{seed}:hi"))
  let lo = @codec.crc32c(@utf8.encode("\{seed}:lo"))
  let sb = StringBuilder::new()
  sb.write_string(pipeline_trace_u32_hex(hi))
  sb.write_string(pipeline_trace_u32_hex(lo))
  let text = sb.to_string()
  if text == "0000000000000000" {
    "0000000000000001"
  } else {
    text
  }
}

///|
/// The first well-formed traceparent header on a record, or None. A malformed
/// value is not used for attribution (the same rule as the egress forwarding).
fn pipeline_trace_parent(record : @protocol.Record) -> String? {
  for pair in record.headers {
    let key = @utf8.decode_lossy(pair.0[0:pair.0.length()]).to_lower()
    if key == "traceparent" {
      let value = @utf8.decode_lossy(pair.1[0:pair.1.length()])
      if @protocol.valid_traceparent(value) {
        return Some(value)
      }
    }
  }
  None
}

///|
/// Deterministic ratio sampling on the trace id, in addition to the W3C
/// sampled bit of a propagated traceparent. Percent 0 and 100 are exact.
fn pipeline_trace_sampled(trace_id : String) -> Bool {
  let percent = pipeline_trace_state.sample_percent
  if percent <= 0 {
    return false
  }
  if percent >= 100 {
    return true
  }
  let value = @codec.crc32c(@utf8.encode(trace_id))
  (value % 100U).to_int() < percent
}

///|
/// One distinct upstream context in this batch. Untraced records share a group
/// with an empty raw value and get a fresh deterministic root trace.
priv struct PipelineTraceGroup {
  raw : String
  trace_id : String
  parent_id : String
  flags : String
}

///|
fn pipeline_trace_warn_once(message : String) -> Unit {
  if !pipeline_trace_state.warned {
    pipeline_trace_state.warned = true
    warn(
      "OTLP span export failed: \{message} (further export failures are suppressed for this run)",
    )
  }
}

///|
/// Emits spans for one delivered batch and exports them to the configured
/// collector. Never returns an error to the data path: observability must not
/// make a committed batch fail.
fn pipeline_trace_batch(
  pipeline : String,
  batch_seq : Int64,
  pulled : Array[@protocol.Record],
  records_out : Int64,
  dead_letters : Int64,
  apply_ms : Int64,
) -> Unit {
  if !pipeline_trace_enabled() || pulled.length() == 0 {
    return
  }
  let groups : Array[PipelineTraceGroup] = []
  for record in pulled {
    let raw = match pipeline_trace_parent(record) {
      Some(value) => value
      None => ""
    }
    let mut found = false
    for group in groups {
      if group.raw == raw {
        found = true
        break
      }
    }
    if !found {
      if raw.length() == 0 {
        groups.push(PipelineTraceGroup::{
          raw,
          trace_id: "",
          parent_id: "",
          flags: "",
        })
      } else {
        groups.push(PipelineTraceGroup::{
          raw,
          trace_id: raw[3:35].to_owned(),
          parent_id: raw[36:52].to_owned(),
          flags: raw[53:55].to_owned(),
        })
      }
    }
  }
  let now = now_ms()
  let end_ns = now * 1_000_000L
  let start_ns = end_ns - apply_ms * 1_000_000L
  let root_trace_id = pipeline_trace_trace_id(
    "\{pipeline}:\{pipeline_trace_state.run_seed}:\{batch_seq}:root",
  )
  let spans : Array[Json] = []
  let mut group_index = 0
  for group in groups {
    let untraced = group.raw.length() == 0
    let trace_id = if untraced { root_trace_id } else { group.trace_id }
    let mut parent_sampled = true
    if !untraced {
      match @codec.hex_decode(group.flags) {
        Ok(bytes) =>
          if bytes.length() > 0 && (bytes[0].to_int() & 1) == 0 {
            parent_sampled = false
          }
        Err(_) => parent_sampled = false
      }
    }
    if parent_sampled && pipeline_trace_sampled(trace_id) {
      let parent_id = if untraced { "" } else { group.parent_id }
      let span_id = pipeline_trace_span_id(
        "\{pipeline}:\{pipeline_trace_state.run_seed}:\{batch_seq}:\{group_index}:\{trace_id}:\{parent_id}",
      )
      let attrs : Array[Json] = [
        pipeline_trace_string_attr("moonflux.pipeline", pipeline),
        pipeline_trace_int_attr("moonflux.batch_seq", batch_seq),
        pipeline_trace_int_attr(
          "moonflux.records_in",
          pulled.length().to_int64(),
        ),
        pipeline_trace_int_attr("moonflux.records_out", records_out),
        pipeline_trace_int_attr("moonflux.dead_letters", dead_letters),
        pipeline_trace_int_attr("moonflux.apply_ms", apply_ms),
      ]
      let span : Map[String, Json] = {}
      span["traceId"] = Json::string(trace_id)
      span["spanId"] = Json::string(span_id)
      if parent_id.length() > 0 {
        span["parentSpanId"] = Json::string(parent_id)
      }
      span["name"] = Json::string("pipeline.batch")
      span["kind"] = Json::number(1.0)
      span["startTimeUnixNano"] = Json::string(start_ns.to_string())
      span["endTimeUnixNano"] = Json::string(end_ns.to_string())
      span["attributes"] = Json::array(attrs)
      spans.push(Json::object(span))
    }
    group_index += 1
  }
  if spans.length() == 0 {
    return
  }
  let resource_attrs : Array[Json] = [
    pipeline_trace_string_attr("service.name", "moonflux"),
  ]
  let resource : Map[String, Json] = {}
  resource["attributes"] = Json::array(resource_attrs)
  let scope : Map[String, Json] = {}
  scope["name"] = Json::string("moonflux.pipeline")
  let scope_span : Map[String, Json] = {}
  scope_span["scope"] = Json::object(scope)
  scope_span["spans"] = Json::array(spans)
  let resource_span : Map[String, Json] = {}
  resource_span["resource"] = Json::object(resource)
  let scope_spans : Array[Json] = [Json::object(scope_span)]
  resource_span["scopeSpans"] = Json::array(scope_spans)
  let resource_spans : Array[Json] = [Json::object(resource_span)]
  let root : Map[String, Json] = {}
  root["resourceSpans"] = Json::array(resource_spans)
  let body = @utf8.encode(Json::object(root).stringify())
  match
    live_exchange(
      "POST",
      pipeline_trace_state.endpoint,
      body,
      [],
      pipeline_trace_state.timeout_ms,
    ) {
    Ok((status, _)) =>
      if status < 200 || status >= 300 {
        pipeline_trace_warn_once("collector returned HTTP \{status}")
      }
    Err(e) => pipeline_trace_warn_once(e)
  }
}
