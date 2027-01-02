// SPDX-License-Identifier: Apache-2.0
// core/pipeline: compiles a validated PipelineSpec into the process
// topology that executes it, and diffs topologies for `plan` output.
// Pure computation (kernel red lines); the CLI owns persistence and
// execution.

///|
/// One executable process in the compiled topology.
#derive(Debug, Eq, Show)
pub(all) struct Process {
  name : String
  role : String
  /// Capability required to run this process: "native" runs today;
  /// "mbel-p1" is compiled but refuses to execute until the P1
  /// dynamic-rule milestone lands.
  capability : String
  /// Human-readable configuration snapshot (plan/apply display).
  detail : String
}

///|
/// The compiled form of one pipeline: the processes that make up its
/// runtime path.
#derive(Debug, Eq, Show)
pub(all) struct Topology {
  pipeline : String
  topic : String
  processes : Array[Process]
}

///|
/// One difference between two topologies.
#derive(Debug, Eq, Show)
pub(all) enum DiffOp {
  /// Process present only in the new topology.
  Add(Process)
  /// Process present in both with a different configuration.
  Update(String, String, String)
  /// Process present only in the old topology (by name).
  Remove(String)
}

///|
fn source_capability_detail(spec : @spec.PipelineSpec) -> (String, String) {
  match spec.source {
    FileSource(path) => ("source-runner", "file source: \{path}")
    HttpSource(url, interval_ms, headers, ca) =>
      (
        "source-runner",
        (if interval_ms > 0L {
          "http poller: \{url} every \{interval_ms}ms"
        } else {
          "http source: \{url}"
        }) +
        (if ca.length() > 0 { " (TLS, CA \{ca})" } else { "" }) +
        (if headers.length() > 0 {
          " (+\{headers.length()} request header(s))"
        } else {
          ""
        }),
      )
    HttpApiSource(api) =>
      (
        "source-runner",
        "http_api source: \{api.url} (\{api.method}" +
        (if api.auth is Some(_) { ", token auth" } else { "" }) +
        (if api.pagination.mode != "none" {
          ", pagination \{api.pagination.mode}"
        } else {
          ""
        }) +
        ")",
      )
    WsSource(ws) =>
      (
        "source-runner",
        "websocket source: \{ws.url}" +
        (if ws.ca.length() > 0 { " (TLS, CA \{ws.ca})" } else { "" }) +
        (if ws.headers.length() > 0 {
          " (+\{ws.headers.length()} handshake header(s))"
        } else {
          ""
        }) +
        (if ws.send is Some(_) { " (initial send)" } else { "" }),
      )
    StdinSource => ("source-runner", "stdin source")
    MqttSource(url) => ("source-runner", "mqtt subscription: \{url}")
    KafkaSource(url) => ("source-runner", "kafka consumer: \{url}")
    TopicSource(name, from) =>
      (
        "source-runner",
        "topic source: \{name} (from \{from}) — reads this node's own log, no connector",
      )
    GroupSource(name, group) =>
      (
        "source-runner",
        "group source: \{name} as a member of \{group} — reads the cluster at the group's committed offsets",
      )
  }
}

///|
fn transform_capability_detail(t : @spec.TransformSpec) -> (String, String) {
  match t {
    ExprTransform(expr, functions) =>
      if functions == "" {
        ("mbel", "expr transform: \{expr}")
      } else {
        ("mbel", "expr transform: \{expr} (functions \{functions})")
      }
    WasmTransform(module_id, config) =>
      ("wasm", "wasm operator: \{module_id} config=\{config}")
    BuiltinTransform(operator_id, config) =>
      ("native", "builtin operator: \{operator_id} config=\{config}")
    ScalarTransform(name) => ("wasm", "scalar fn: \{name} (v2, sandboxed)")
    RegexTransform(pattern, invert) =>
      (
        "kernel",
        if invert {
          "regex filter (inverted): \{pattern}"
        } else {
          "regex filter: \{pattern}"
        },
      )
    CalloutTransform(c) =>
      ("host-io", "http callout: \{c.mode} \{c.method} \{c.url}")
    RecordTransform(spec) =>
      (
        "mbel",
        "mbel-record: filter=\{match spec.filter { Some(e) => e; None => "-" }} project=\{spec.project.length()} unnest=\{match spec.unnest { Some(e) => e; None => "-" }} key=\{match spec.key { Some(e) => e; None => "-" }}",
      )
    JoinTransform(spec) =>
      (
        "mbel",
        "join: how=\{spec.how} right=\{spec.right} window_ms=\{spec.window_ms} on=\{match spec.on { Some(e) => e; None => "-" }}",
      )
    AsOfTransform(spec) =>
      (
        "mbel",
        "as-of: id=\{spec.id} table=\{spec.table} probe_key=\{spec.probe_key} table_key=\{spec.table_key} max_versions=\{spec.max_versions} time_format=\{spec.time_format}",
      )
    ResultEventTransform(cfg) =>
      (
        "native",
        "result-event: env=\{cfg.env} tenant=\{cfg.tenant} pipeline=\{cfg.pipeline} rule=\{cfg.rule_id}",
      )
  }
}

///|
fn sink_process_detail(sink : @spec.SinkSpec) -> String {
  match sink {
    StdoutSink => "stdout sink"
    FileSink(path) => "file sink: \{path} (append, local to this process)"
    HttpSink(url, headers, ca, breaker_failures, breaker_cooldown_ms) =>
      "http sink: \{url}" +
      (if ca.length() > 0 { " (TLS)" } else { "" }) +
      (if headers.length() > 0 {
        " (+\{headers.length()} request header(s))"
      } else {
        ""
      }) +
      (if breaker_failures > 0 {
        " (breaker \{breaker_failures} failures / \{breaker_cooldown_ms} ms)"
      } else {
        ""
      })
    WsSink(ws) =>
      "websocket sink: \{ws.url}" +
      (if ws.ca.length() > 0 { " (TLS)" } else { "" }) +
      (if ws.headers.length() > 0 {
        " (+\{ws.headers.length()} handshake header(s))"
      } else {
        ""
      }) +
      " (frame \{ws.frame})"
    MqttSink(url) => "mqtt publish: \{url}"
    KafkaSink(url) => "kafka publish: \{url}"
    TopicSink(name) => "topic sink: \{name} — appends to this node's own log"
    ResultProjection(projection) => {
      let ledger = match projection.ledger_topic {
        Some(topic) => topic
        None => "none"
      }
      "result projection: mqtt \{projection.mqtt_topic} (policy \{projection.policy.version}, ledger \{ledger})"
    }
  }
}

///|
/// Compiles a validated spec. Deterministic: the same spec always
/// compiles to the same topology (plan diffs stay stable).
pub fn compile(spec : @spec.PipelineSpec) -> Topology {
  let processes : Array[Process] = []
  processes.push(Process::{
    name: "broker",
    role: "broker",
    capability: "native",
    detail: "topic \{spec.topic.name}, single partition",
  })
  let (role, detail) = source_capability_detail(spec)
  processes.push(Process::{
    name: "source-runner",
    role,
    capability: "native",
    detail,
  })
  for i, t in spec.transforms {
    let (capability, detail) = transform_capability_detail(t)
    processes.push(Process::{
      name: "transform-\{i}",
      role: "transform-runner",
      capability,
      detail,
    })
  }
  let sink_detail = sink_process_detail(spec.sink)
  processes.push(Process::{
    name: "sink-runner",
    role: "sink-runner",
    capability: "native",
    detail: sink_detail,
  })
  Topology::{ pipeline: spec.metadata_name, topic: spec.topic.name, processes, }
}

///|
/// The capability set the current runtime can execute.
pub fn capability_runnable(capability : String) -> Bool {
  capability == "native" || capability == "mbel" || capability == "wasm"
}

///|
/// True when every process in the topology can execute on the current
/// runtime (P2: native, mbel expr rules, and wasm operators).
pub fn runnable(topology : Topology) -> Bool {
  for p in topology.processes {
    if !capability_runnable(p.capability) {
      return false
    }
  }
  true
}

///|
/// Diffs two topologies by process name. `old` absent means a full
/// create.
pub fn diff(old : Topology?, new : Topology) -> Array[DiffOp] {
  let ops : Array[DiffOp] = []
  let old_map : Map[String, Process] = {}
  match old {
    Some(t) =>
      for p in t.processes {
        old_map[p.name] = p
      }
    None => ()
  }
  let new_names : Map[String, Bool] = {}
  for p in new.processes {
    new_names[p.name] = true
    match old_map.get(p.name) {
      None => ops.push(Add(p))
      Some(previous) =>
        if previous.detail != p.detail ||
          previous.role != p.role ||
          previous.capability != p.capability {
          ops.push(Update(p.name, previous.detail, p.detail))
        }
    }
  }
  for name, _ in old_map {
    match new_names.get(name) {
      Some(_) => ()
      None => ops.push(Remove(name))
    }
  }
  ops
}

///|
/// Renders diff ops as human-readable lines (plan output).
pub fn render_diff(ops : Array[DiffOp]) -> String {
  let sb = StringBuilder::new()
  let mut adds = 0
  let mut updates = 0
  let mut removes = 0
  for op in ops {
    match op {
      Add(p) => {
        adds += 1
        sb.write_string("  + \{p.name} (\{p.role}): \{p.detail}\n")
      }
      Update(name, old_detail, new_detail) => {
        updates += 1
        sb.write_string("  ~ \{name}: \{old_detail} -> \{new_detail}\n")
      }
      Remove(name) => {
        removes += 1
        sb.write_string("  - \{name}\n")
      }
    }
  }
  if ops.is_empty() {
    sb.write_string("  (no changes)\n")
  }
  sb.write_string(
    "diff: \{adds} to add, \{updates} to update, \{removes} to remove\n",
  )
  sb.to_string()
}
