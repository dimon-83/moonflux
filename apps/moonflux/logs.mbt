// SPDX-License-Identifier: Apache-2.0
// Centralized diagnostics: opt-in OTLP/HTTP JSON log export (wave 1).
//
// Every long-running process (serve / sc / spu / runner / pipeline run) already
// writes diagnostics through warn/note. With --log-otlp-endpoint each line is
// also queued and shipped as an OTLP LogRecord to the collector at /v1/logs.
// Export is best-effort and bounded: the queue drops its oldest line when full,
// a failed batch is dropped and warned about once, and a flush never waits
// longer than the configured timeout (default 200 ms). Off by default — without
// the flag warn/note behave as before and no clock, id or HTTP is added.

///|
priv struct OtlpLogEvent {
  ts_ms : Int64
  level : String
  component : String
  message : String
}

///|
priv struct OtlpLogState {
  mut endpoint : String
  mut timeout_ms : Int32
  mut component : String
  mut events : Array[OtlpLogEvent]
  mut dropped : Int64
  mut warned_export : Bool
  mut warned_full : Bool
  mut flushing : Bool
  mut last_flush_ms : Int64
}

///|
let otlp_log_state : OtlpLogState = OtlpLogState::{
  endpoint: "",
  timeout_ms: 0,
  component: "",
  events: [],
  dropped: 0L,
  warned_export: false,
  warned_full: false,
  flushing: false,
  last_flush_ms: 0L,
}

///|
const OTLP_LOG_QUEUE_CAP : Int32 = 512

///|
const OTLP_LOG_FLUSH_INTERVAL_MS : Int64 = 1000L

///|
fn log_otlp_enabled() -> Bool {
  otlp_log_state.endpoint.length() > 0
}

///|
/// Parses the opt-in log-export flags once per long-running process. A bad
/// endpoint or timeout is refused at startup with a named reason, like the
/// trace exporter's flags. Without --log-otlp-endpoint nothing changes.
fn log_otlp_init(flags : Flags, component : String) -> Unit {
  let endpoint = flags.get("log-otlp-endpoint") |> unwrap_or("")
  let timeout_text = flags.get("log-otlp-timeout-ms")
  if endpoint.length() == 0 {
    if timeout_text is Some(_) {
      fail("--log-otlp-timeout-ms requires --log-otlp-endpoint")
    }
    return
  }
  let timeout = match timeout_text {
    Some(text) =>
      match (Ok(@string.parse_int(text)) catch { e => Err(e) }) {
        Ok(n) if n > 0 => n
        _ =>
          fail("--log-otlp-timeout-ms expects a positive integer, got \{text}")
      }
    None => 200
  }
  match @connectors.parse_http_url(endpoint) {
    Ok((scheme, _, _, _)) =>
      if scheme != "http" {
        fail(
          "--log-otlp-endpoint must use http:// (OTLP/HTTP JSON log export; https is not supported yet)",
        )
      }
    Err(e) => fail("--log-otlp-endpoint: \{e}")
  }
  otlp_log_state.endpoint = endpoint
  otlp_log_state.timeout_ms = timeout
  otlp_log_state.component = component
  otlp_log_state.events = []
  otlp_log_state.dropped = 0L
  otlp_log_state.warned_export = false
  otlp_log_state.warned_full = false
  otlp_log_state.flushing = false
  otlp_log_state.last_flush_ms = 0L
}

///|
fn log_otlp_write_stderr(text : String) -> Unit {
  let bytes = @utf8.encode(text[0:text.length()])
  cli_eprint(bytes, bytes.length())
}

///|
/// Called by warn/note after the line was written to its original stream.
/// Only a process that called `log_otlp_init` with an endpoint queues
/// anything. A full queue drops its oldest event (recent lines explain the
/// present) and says so once.
fn log_otlp_capture(level : String, message : String) -> Unit {
  if !log_otlp_enabled() || otlp_log_state.flushing {
    return
  }
  if otlp_log_state.events.length() >= OTLP_LOG_QUEUE_CAP {
    let kept : Array[OtlpLogEvent] = []
    for i, event in otlp_log_state.events {
      if i > 0 {
        kept.push(event)
      }
    }
    otlp_log_state.events = kept
    otlp_log_state.dropped = otlp_log_state.dropped + 1L
    if !otlp_log_state.warned_full {
      otlp_log_state.warned_full = true
      log_otlp_write_stderr(
        "warning: OTLP log export queue full; the oldest log line(s) are being dropped\n",
      )
    }
  }
  let len = message.length()
  let text = if len > 0 && message.unsafe_get(len - 1) == '\n' {
    message[0:len - 1].to_owned()
  } else {
    message
  }
  otlp_log_state.events.push(OtlpLogEvent::{
    ts_ms: now_ms(),
    level,
    component: otlp_log_state.component,
    message: text,
  })
}

///|
fn log_otlp_string_attr(key : String, value : String) -> Json {
  let attr : Map[String, Json] = {}
  attr["key"] = Json::string(key)
  let inner : Map[String, Json] = {}
  inner["stringValue"] = Json::string(value)
  attr["value"] = Json::object(inner)
  Json::object(attr)
}

///|
fn log_otlp_record(event : OtlpLogEvent) -> Json {
  let record : Map[String, Json] = {}
  record["timeUnixNano"] = Json::string((event.ts_ms * 1000000L).to_string())
  record["severityText"] = Json::string(event.level)
  let body : Map[String, Json] = {}
  body["stringValue"] = Json::string(event.message)
  record["body"] = Json::object(body)
  let attrs : Array[Json] = [
    log_otlp_string_attr("moonflux.component", event.component),
  ]
  record["attributes"] = Json::array(attrs)
  Json::object(record)
}

///|
/// Ships queued diagnostics when at least one second has passed since the last
/// attempt. Called from the servers' poll loop, the runner loop and every
/// pipeline loop via pipeline_metrics_poll. A post that cannot reach the
/// collector is dropped (never retried forever) and reported once; export
/// failures never change the process's own behaviour.
fn log_otlp_maybe_flush() -> Unit {
  if !log_otlp_enabled() ||
    otlp_log_state.flushing ||
    otlp_log_state.events.length() == 0 {
    return
  }
  let now = now_ms()
  if now - otlp_log_state.last_flush_ms < OTLP_LOG_FLUSH_INTERVAL_MS {
    return
  }
  otlp_log_state.last_flush_ms = now
  let events = otlp_log_state.events
  otlp_log_state.events = []
  otlp_log_state.flushing = true
  let records : Array[Json] = []
  for event in events {
    records.push(log_otlp_record(event))
  }
  let resource_attrs : Array[Json] = [
    log_otlp_string_attr("service.name", "moonflux"),
  ]
  let resource : Map[String, Json] = {}
  resource["attributes"] = Json::array(resource_attrs)
  let scope : Map[String, Json] = {}
  scope["name"] = Json::string("moonflux.logs")
  let scope_log : Map[String, Json] = {}
  scope_log["scope"] = Json::object(scope)
  scope_log["logRecords"] = Json::array(records)
  let resource_log : Map[String, Json] = {}
  resource_log["resource"] = Json::object(resource)
  let scope_logs : Array[Json] = [Json::object(scope_log)]
  resource_log["scopeLogs"] = Json::array(scope_logs)
  let resource_logs : Array[Json] = [Json::object(resource_log)]
  let root : Map[String, Json] = {}
  root["resourceLogs"] = Json::array(resource_logs)
  let body = @utf8.encode(Json::object(root).stringify())
  match
    live_exchange(
      "POST",
      otlp_log_state.endpoint,
      body,
      [],
      otlp_log_state.timeout_ms,
    ) {
    Ok((status, _)) =>
      if status < 200 || status >= 300 {
        if !otlp_log_state.warned_export {
          otlp_log_state.warned_export = true
          log_otlp_write_stderr(
            "warning: OTLP log export failed: collector returned HTTP \{status} (the batch was dropped; further export failures are suppressed)\n",
          )
        }
      }
    Err(e) =>
      if !otlp_log_state.warned_export {
        otlp_log_state.warned_export = true
        log_otlp_write_stderr(
          "warning: OTLP log export failed: \{e} (the batch was dropped; further export failures are suppressed)\n",
        )
      }
  }
  otlp_log_state.flushing = false
}
