// SPDX-License-Identifier: Apache-2.0
// pipeline: spec -> topology compilation, plan diff preview, apply
// (persist), run (in-process execution of the compiled topology).
//
// Applied state lives at <data-dir>/topology.json:
//   { "pipeline": "<name>", "spec": { ...the spec document... } }
// Compilation is pure and deterministic, so re-compiling the stored
// spec reproduces the applied topology exactly — nothing else needs
// persisting.

///|
fn cmd_pipeline(argv : Array[String]) -> Unit {
  if argv.length() == 0 {
    usage()
  }
  match argv[0] {
    "plan" => pipeline_plan(argv[1:argv.length()].to_owned())
    "view" => pipeline_view(argv[1:argv.length()].to_owned())
    "apply" => pipeline_apply(argv[1:argv.length()].to_owned())
    "delete" => pipeline_delete(argv[1:argv.length()].to_owned())
    "list" => pipeline_list(argv[1:argv.length()].to_owned())
    "run" => pipeline_run(argv[1:argv.length()].to_owned())
    "batch" => pipeline_batch(argv[1:argv.length()].to_owned())
    "stages" => pipeline_stages(argv[1:argv.length()].to_owned())
    _ => usage()
  }
}

///|
const TOPOLOGY_FILE = "topology.json"

///|
struct Applied {
  pipeline : String
  spec : @spec.PipelineSpec
  /// C1/B2: a graph document's IR. `spec` above carries the parsed base
  /// fields and the graph's transform/sink objects; `graph` is the
  /// topology the new runtime consumes. Legacy applied state has None.
  graph : @pipeline.Graph?
  /// Built once before the run loops start; None for legacy linear specs.
  mut graph_runtime : GraphRuntime?
}

///|
/// The first component of a stateful node's namespace: the spec's explicit
/// scope when it declares one, otherwise the pipeline name. An explicit scope
/// is the opt-in for two pipelines sharing a state topic to share rows.
fn state_scope_of(applied : Applied) -> String {
  match applied.spec.state_scope {
    Some(scope) => scope
    None => applied.pipeline
  }
}

///|
fn topology_path(data_dir : String) -> String {
  "\{data_dir}/\{TOPOLOGY_FILE}"
}

///|
/// Process-wide pipeline metric state. A `pipeline run` is one pipeline per
/// process, so the batch counters and the /metrics gauges share one holder;
/// it is reset when a run starts.
priv struct PipelineMetricState {
  mut batches_total : Int64
  mut records_in_total : Int64
  mut records_out_total : Int64
  mut dead_letters_total : Int64
  mut dropped_total : Int64
  mut last_apply_ms : Int64
  mut last_node_ms : Array[Int64]
  mut node_count : Int32
  mut state_keys : Int32
  mut state_bytes : Int64
  mut last_watermark_ms : Int64
  mut watermark_idle_ms : Int64
  mut batch_seq : Int64
  mut outbox : Bool
  /// Known unread records for the main topic source (leader log end minus the
  /// consumer's next offset). 0 for non-topic sources and for an older leader
  /// that does not send the watermark tail. Report-only; never a delivery rule.
  mut topic_backlog : Int64
  /// End-to-end backpressure visibility. A pipeline has exactly one delivery
  /// slot (credit = 1 batch): the next pull happens only after this batch is
  /// committed. These report that slot while a slow sink holds it.
  mut inflight_batches : Int64
  mut inflight_records : Int64
  mut pulled_records_total : Int64
  mut alerts_fired_total : Int64
  mut alerts_resolved_total : Int64
  mut alerts_active : Int32
}

///|
let pipeline_metric_state : PipelineMetricState = PipelineMetricState::{
  batches_total: 0L,
  records_in_total: 0L,
  records_out_total: 0L,
  dead_letters_total: 0L,
  dropped_total: 0L,
  last_apply_ms: 0L,
  last_node_ms: [],
  node_count: 0,
  state_keys: 0,
  state_bytes: 0L,
  last_watermark_ms: 0L,
  watermark_idle_ms: 0L,
  batch_seq: 0L,
  outbox: false,
  topic_backlog: 0L,
  inflight_batches: 0L,
  inflight_records: 0L,
  pulled_records_total: 0L,
  alerts_fired_total: 0L,
  alerts_resolved_total: 0L,
  alerts_active: 0,
}

///|
priv struct PipelineMetricsSurface {
  mut listener : @net.TcpListener?
  mut metrics : Metrics?
  mut health : (() -> Array[(String, Bool)])?
}

///|
let pipeline_metrics_surface : PipelineMetricsSurface = PipelineMetricsSurface::{
  listener: None,
  metrics: None,
  health: None,
}

///|
/// Per-batch graph routing detail carried to telemetry/metrics. Node and edge
/// labels are indices into the declared graph (a bounded closed set), while
/// node ids stay in stderr/telemetry for humans.
priv struct GraphBatchTelemetry {
  dropped_by_node : Array[(Int32, String, Int64)]
  edge_matches : Array[Int64]
  edge_rejections : Array[Int64]
  edge_drops : Array[Int64]
  barrier_pending : Array[(Int32, String, Int64, Int64)]
}

///|
fn note_sink_retry(sink_index : Int32) -> Unit {
  match pipeline_metrics_surface.metrics {
    Some(metrics) =>
      metrics.inc_by(
        "moonflux_pipeline_sink_retries_total{sink=\"\{sink_index}\"}",
        1L,
      )
    None => ()
  }
}

///|
fn note_sink_retry_success(sink_index : Int32) -> Unit {
  match pipeline_metrics_surface.metrics {
    Some(metrics) =>
      metrics.inc_by(
        "moonflux_pipeline_sink_retry_success_total{sink=\"\{sink_index}\"}",
        1L,
      )
    None => ()
  }
}

///|
fn pipeline_metrics_reset() -> Unit {
  pipeline_metric_state.batches_total = 0L
  pipeline_metric_state.records_in_total = 0L
  pipeline_metric_state.records_out_total = 0L
  pipeline_metric_state.dead_letters_total = 0L
  pipeline_metric_state.dropped_total = 0L
  pipeline_metric_state.last_apply_ms = 0L
  pipeline_metric_state.last_node_ms = []
  pipeline_metric_state.node_count = 0
  pipeline_metric_state.state_keys = 0
  pipeline_metric_state.state_bytes = 0L
  pipeline_metric_state.last_watermark_ms = 0L
  pipeline_metric_state.watermark_idle_ms = 0L
  pipeline_metric_state.batch_seq = 0L
  pipeline_metric_state.outbox = false
  pipeline_metric_state.topic_backlog = 0L
  pipeline_metric_state.inflight_batches = 0L
  pipeline_metric_state.inflight_records = 0L
  pipeline_metric_state.pulled_records_total = 0L
  pipeline_metric_state.alerts_fired_total = 0L
  pipeline_metric_state.alerts_resolved_total = 0L
  pipeline_metric_state.alerts_active = 0
  pipeline_metrics_surface.listener = None
  pipeline_metrics_surface.metrics = None
  pipeline_metrics_surface.health = None
}

///|
fn pipeline_track_topic_backlog(end : Int64, next_offset : Int64) -> Unit {
  pipeline_metric_state.topic_backlog = if end > next_offset {
    end - next_offset
  } else {
    0L
  }
}

///|
/// The runner-style surface for a pipeline: `--metrics-listen` is opt-in and
/// off by default. The announcement goes to stderr because stdout is the data
/// stream for stdout sinks. Gauges read the live process-wide state; counters
/// are incremented per batch by `record_telemetry`.
fn pipeline_metrics_init(
  flags : Flags,
  data_dir : String,
  node_count : Int32,
  sink_count : Int32,
  graph_node_count : Int32,
  graph_edge_count : Int32,
) -> Unit {
  let listener = match
    open_metrics_listener_announced(flags, data_dir, true, fn(msg) {
      warn("\{msg}\n")
    }) {
    Ok(listener) => listener
    Err(e) => fail("pipeline metrics: \{e}")
  }
  let l = match listener {
    Some(listener) => listener
    None => return
  }
  let metrics = Metrics::new(now_ms())
  metrics.inc_by("moonflux_pipeline_batches_total", 0L)
  metrics.inc_by("moonflux_pipeline_records_in_total", 0L)
  metrics.inc_by("moonflux_pipeline_records_out_total", 0L)
  metrics.inc_by("moonflux_pipeline_dead_letters_total", 0L)
  metrics.inc_by("moonflux_pipeline_dropped_total", 0L)
  metrics.inc_by("moonflux_pipeline_pulled_records_total", 0L)
  metrics.inc_by("moonflux_pipeline_alerts_fired_total", 0L)
  metrics.inc_by("moonflux_pipeline_alerts_resolved_total", 0L)
  metrics.gauge("moonflux_pipeline_alerts_active", fn() {
    pipeline_metric_state.alerts_active.to_double()
  })
  metrics.gauge("moonflux_pipeline_last_apply_ms", fn() {
    pipeline_metric_state.last_apply_ms.to_double()
  })
  metrics.gauge("moonflux_pipeline_node_count", fn() {
    pipeline_metric_state.node_count.to_double()
  })
  metrics.gauge("moonflux_pipeline_state_keys", fn() {
    pipeline_metric_state.state_keys.to_double()
  })
  metrics.gauge("moonflux_pipeline_state_bytes", fn() {
    pipeline_metric_state.state_bytes.to_double()
  })
  metrics.gauge("moonflux_pipeline_watermark_ms", fn() {
    pipeline_metric_state.last_watermark_ms.to_double()
  })
  metrics.gauge("moonflux_pipeline_watermark_idle_ms", fn() {
    pipeline_metric_state.watermark_idle_ms.to_double()
  })
  metrics.gauge("moonflux_pipeline_batch_seq", fn() {
    pipeline_metric_state.batch_seq.to_double()
  })
  metrics.gauge("moonflux_pipeline_outbox", fn() {
    if pipeline_metric_state.outbox {
      1.0
    } else {
      0.0
    }
  })
  metrics.gauge("moonflux_pipeline_topic_backlog_records", fn() {
    pipeline_metric_state.topic_backlog.to_double()
  })
  metrics.gauge("moonflux_pipeline_inflight_batches", fn() {
    pipeline_metric_state.inflight_batches.to_double()
  })
  metrics.gauge("moonflux_pipeline_inflight_records", fn() {
    pipeline_metric_state.inflight_records.to_double()
  })
  for i in 0..<node_count {
    register_pipeline_node_gauge(metrics, i)
  }
  for i in 0..<sink_count {
    metrics.inc_by("moonflux_pipeline_sink_retries_total{sink=\"\{i}\"}", 0L)
    metrics.inc_by(
      "moonflux_pipeline_sink_retry_success_total{sink=\"\{i}\"}",
      0L,
    )
  }
  for i in 0..<graph_node_count {
    metrics.inc_by(
      "moonflux_pipeline_graph_node_dropped_total{node=\"\{i}\"}",
      0L,
    )
  }
  for i in 0..<graph_edge_count {
    metrics.inc_by(
      "moonflux_pipeline_graph_edge_matched_total{edge=\"\{i}\"}",
      0L,
    )
    metrics.inc_by(
      "moonflux_pipeline_graph_edge_rejected_total{edge=\"\{i}\"}",
      0L,
    )
    metrics.inc_by(
      "moonflux_pipeline_graph_edge_dropped_total{edge=\"\{i}\"}",
      0L,
    )
  }
  pipeline_metrics_surface.listener = Some(l)
  pipeline_metrics_surface.metrics = Some(metrics)
  pipeline_metrics_surface.health = Some(fn() { pipeline_health_checks() })
}

///|
fn pipeline_node_last_ms(idx : Int32) -> Double {
  if idx >= 0 && idx < pipeline_metric_state.last_node_ms.length() {
    pipeline_metric_state.last_node_ms[idx].to_double()
  } else {
    0.0
  }
}

///|
fn register_pipeline_node_gauge(metrics : Metrics, idx : Int32) -> Unit {
  metrics.gauge("moonflux_pipeline_node_last_ms{node=\"\{idx}\"}", fn() {
    pipeline_node_last_ms(idx)
  })
}

///|
fn pipeline_health_checks() -> Array[(String, Bool)] {
  let checks : Array[(String, Bool)] = []
  checks.push(("not_stopping", cli_term_requested() == 0))
  checks.push(("metrics", true))
  checks
}

///|
/// Serves queued scrapes without waiting: `poll_fds(..., 0, ...)` first, so a
/// pipeline with no scrape pays one non-blocking poll per loop turn, not the
/// listener's accept timeout. The same helper the hub and runner use then
/// reads/writes the HTTP exchange.
fn pipeline_metrics_poll() -> Unit {
  // Also the periodic point for the opt-in log exporter: every pipeline loop
  // already calls this, with or without a metrics listener.
  log_otlp_maybe_flush()
  match
    (
      pipeline_metrics_surface.listener,
      pipeline_metrics_surface.metrics,
      pipeline_metrics_surface.health,
    ) {
    (Some(listener), Some(metrics), Some(health)) => {
      let ready = match @net.poll_fds([listener.raw_fd()], 0, false) {
        Ok(ready) => ready
        Err(_) => return
      }
      if ready.length() == 0 {
        return
      }
      let _ = serve_metrics_connections(
        listener,
        Some(metrics),
        Some(health),
        4,
      )
    }
    (_, _, _) => ()
  }
}

///|
/// Loads the applied topology, if any. Missing file = never applied.
/// Corrupt or invalid applied state = fatal (plan cannot trust it).
fn load_applied(data_dir : String) -> Applied? {
  // P37: the applied state is a SET of tasks now. This compat reader answers
  // "which single pipeline is this data dir about" for the callers that only
  // need one (the plan diff, the node's compat LEO field, self-placement):
  // the FIRST task in name order. Anything that must see every task uses
  // `load_task_set` directly.
  let set = load_task_set(data_dir)
  if set.tasks.length() == 0 {
    return None
  }
  let first = set.tasks[0]
  Some(Applied::{
    pipeline: first.name,
    spec: first.spec,
    graph: first.graph,
    graph_runtime: None,
  })
}

///|
/// Persists ONE task as the whole set. This is the old single-pipeline writer
/// kept for the paths that legitimately replace everything (the cluster
/// adoption path writes the control plane's document; `--set` writes the
/// operator's set). Upsert lives in `pipeline_apply`, which must preserve the
/// sibling tasks' stored JSON.
fn persist_applied(
  data_dir : String,
  name : String,
  spec_json : Json,
  function_sets : Array[(String, Int64)],
  cluster_revision : Int64?,
) -> Result[Unit, String] {
  let task = task_json(
    name,
    spec_json,
    function_sets,
    @env.now().reinterpret_as_int64(),
    "on-failure",
    None,
    true,
    None,
    None,
    None,
    None,
    0,
  )
  write_task_set(data_dir, [task], cluster_revision)
}

///|
/// Reads and parses the spec document referenced by -f.
fn load_spec_doc(path : String) -> (@spec.PipelineSpec, Json) {
  let text = match @fs.read_file(path) {
    Ok(text) => text
    Err(e) => fail("read \{path}: \{e}")
  }
  let decoded = @utf8.decode_lossy(text[0:text.length()])
  let text = decoded[0:decoded.length()].to_owned()
  let json = @json.parse(text[0:text.length()]) catch {
    e => {
      println("error: \{path}: invalid json: \{e}")
      cli_exit(1)
      abort("unreachable")
    }
  }
  match @spec.parse_spec(text) {
    Ok(spec) => (spec, json)
    Err(errors) => {
      // spec rejections are diagnostics, and stdout carries the sink's data:
      // a pipeline whose spec was refused must not mix error text into the
      // stream a consumer is parsing by column (measured while gating the
      // callout's required `mode`: the refusal arrived on stdout)
      warn("error: \{path}: \{errors.length()} spec error(s):")
      for e in errors {
        warn("  \{e.path}: [\{e.code}] \{e.message}")
      }
      cli_exit(1)
      abort("unreachable")
    }
  }
}

///|
/// Reads a spec document that may carry `spec.graph`; `run`, `plan`, `apply`
/// and `view` all use this helper (B4). A document with `spec.graph` is
/// parsed by the graph compiler; everything else keeps the legacy strict
/// parser (and therefore the old linear path/bit-for-bit output). The
/// original document JSON is returned so graph tasks persist it in meaning.
fn load_run_spec_doc(
  path : String,
) -> (@spec.PipelineSpec, @pipeline.Graph?, Json) {
  let text = match @fs.read_file(path) {
    Ok(text) => text
    Err(e) => fail("read \{path}: \{e}")
  }
  let decoded = @utf8.decode_lossy(text[0:text.length()])
  let text = decoded[0:decoded.length()].to_owned()
  let json = @json.parse(text[0:text.length()]) catch {
    e => {
      println("error: \{path}: invalid json: \{e}")
      cli_exit(1)
      abort("unreachable")
    }
  }
  let has_graph = match json {
    Object(root) =>
      match root.get("spec") {
        Some(Object(body)) => body.contains("graph")
        _ => false
      }
    _ => false
  }
  if has_graph {
    match @pipeline.parse_graph_document(text) {
      Ok(document) => (document.pipeline, Some(document.graph), json)
      Err(errors) => {
        warn("error: \{path}: \{errors.length()} graph spec error(s):")
        for e in errors {
          warn("  \{e.path}: [\{e.code}] \{e.message}")
        }
        cli_exit(1)
        abort("unreachable")
      }
    }
  } else {
    match @spec.parse_spec(text) {
      Ok(spec) => (spec, None, json)
      Err(errors) => {
        warn("error: \{path}: \{errors.length()} spec error(s):")
        for e in errors {
          warn("  \{e.path}: [\{e.code}] \{e.message}")
        }
        cli_exit(1)
        abort("unreachable")
      }
    }
  }
}

///|
/// The delivery/topology contract of a compiled pipeline, stated where an
/// operator reads the plan. This is a declaration, not a switch: every field
/// reports what the runtime already does. The gate for these words is
/// scripts/e2e-p172-architecture-semantics.sh.
fn pipeline_semantics_text(spec : @spec.PipelineSpec) -> String {
  let outbox = if spec.outbox { "on" } else { "off" }
  if spec.transactional {
    // C4/C5a: only the parser-accepted narrow closed loop can carry this
    // flag (topic/group source, row transforms, one or more internal topic
    // sinks); the default (flag absent) keeps the at-least-once line above
    // unchanged.
    "semantics: delivery=transactional; exactly_once=supported; transactions=supported; leader_epoch=absent; topology=linear-chain-with-fanout; branching=sink-fanout-only; general_dag=unsupported; extra_sources=0; sinks=\{spec.sinks.length()}; outbox=off"
  } else {
    "semantics: delivery=at-least-once; exactly_once=unsupported; transactions=unsupported; leader_epoch=absent; topology=linear-chain-with-fanout; branching=sink-fanout-only; general_dag=unsupported; extra_sources=\{spec.sources.length()}; sinks=\{spec.sinks.length()}; outbox=\{outbox}"
  }
}

///|
fn graph_routing_text(graph : @pipeline.Graph) -> String {
  match graph.routing {
    FirstMatch => "first-match"
    All => "all"
  }
}

///|
fn graph_no_match_text(policy : @pipeline.GraphNoMatchPolicy) -> String {
  match policy {
    @pipeline.Drop => "drop"
    @pipeline.DeadLetter => "dead_letter"
  }
}

///|
/// The graph contract. Without the flag the graph stays at-least-once and
/// `dag_atomicity=unsupported` (branch/sink outputs are flushed per sink).
/// C5a: the opt-in transactional graph declares delivery=transactional and
/// `dag_atomicity=supported` for its narrow closure (row graph runtime,
/// internal topic sinks, single lane, no DLQ).
fn pipeline_semantics_text_graph(
  spec : @spec.PipelineSpec,
  graph : @pipeline.Graph,
) -> String {
  let outbox = if spec.outbox { "on" } else { "off" }
  if spec.transactional {
    "semantics: delivery=transactional; exactly_once=supported; transactions=supported; leader_epoch=absent; topology=general-dag; branching=edge-routing; edge_routing=\{graph_routing_text(graph)}; general_dag=supported; dag_atomicity=supported; extra_sources=0; sinks=\{spec.sinks.length()}; outbox=off"
  } else {
    "semantics: delivery=at-least-once; exactly_once=unsupported; transactions=unsupported; leader_epoch=absent; topology=general-dag; branching=edge-routing; edge_routing=\{graph_routing_text(graph)}; general_dag=supported; dag_atomicity=unsupported; extra_sources=\{spec.sources.length()}; sinks=\{spec.sinks.length()}; outbox=\{outbox}"
  }
}

///|
/// Source wording shared by the transactional plan detail line (linear and
/// graph forms).
fn transactional_source_text(spec : @spec.PipelineSpec) -> String {
  match spec.source {
    @spec.TopicSource(name, _) =>
      "topic:\{name} (resume progress in the state topic)"
    @spec.GroupSource(name, group) =>
      "group \{group} on topic:\{name} (offsets in the transaction coordinator)"
    _ => "unsupported"
  }
}

///|
fn transactional_state_text(spec : @spec.PipelineSpec) -> String {
  match spec.state {
    Some(topic) => "topic:\{topic} (1 partition)"
    None => "(none)"
  }
}

///|
/// `topic:a,topic:b` in declaration order (the plan keeps the C4 singular
/// `sink=` wording for a one-sink linear spec).
fn transactional_sinks_text(spec : @spec.PipelineSpec) -> String {
  let parts : Array[String] = []
  for s in spec.sinks {
    match s {
      @spec.TopicSink(name) => parts.push("topic:\{name}")
      _ => parts.push("unsupported")
    }
  }
  parts.join(",")
}

///|
/// C4/C5a opt-in detail line for a linear transactional task. The one-sink
/// wording is byte-identical to C4; multiple sinks switch to `sinks=` and say
/// all sinks commit in the one transaction.
fn transactional_detail_line(spec : @spec.PipelineSpec) -> String {
  let source_text = transactional_source_text(spec)
  let state_text = transactional_state_text(spec)
  if spec.sinks.length() == 1 {
    let sink_text = transactional_sinks_text(spec)
    "transactional: opt-in; source=\{source_text}; sink=\{sink_text}; state=\{state_text}; engine=row; outcome visible only at the commit marker (read_committed); progress/state/sink committed in one transaction"
  } else {
    let sinks_text = transactional_sinks_text(spec)
    "transactional: opt-in; source=\{source_text}; sinks=\{sinks_text}; state=\{state_text}; engine=row; outcome visible only at the commit marker (read_committed); progress/state/all sinks committed in one transaction"
  }
}

///|
/// C5a opt-in detail line for a transactional graph task: the row graph
/// runtime routes per branch/merge, and every non-empty sink plus state and
/// progress/offsets commits in the one transaction.
fn transactional_graph_detail_line(
  spec : @spec.PipelineSpec,
  graph : @pipeline.Graph,
) -> String {
  let source_text = transactional_source_text(spec)
  let state_text = transactional_state_text(spec)
  let sinks_text = transactional_sinks_text(spec)
  "transactional: opt-in; topology=general-dag; edge_routing=\{graph_routing_text(graph)}; source=\{source_text}; sinks=\{sinks_text}; state=\{state_text}; engine=row; outcome visible only at the commit marker (read_committed); progress/branches/state/all sinks committed in one transaction"
}

///|
fn graph_node_kind_text(node : @pipeline.GraphNode) -> String {
  match node.kind {
    Source => "source"
    Transform(_) => "transform"
    Merge(mode) => "merge(\{mode})"
    Sink(_) => "sink"
  }
}

///|
fn graph_node_text(node : @pipeline.GraphNode) -> String {
  "  \{node.id} [\{graph_node_kind_text(node)}]"
}

///|
fn graph_edge_text(edge : @pipeline.GraphEdge) -> String {
  let base = "  \{edge.from} -> \{edge.to}"
  match edge.when {
    None => base
    Some(condition) => base + " [when: \{condition}]"
  }
}

///|
fn find_graph_node(
  graph : @pipeline.Graph,
  id : String,
) -> @pipeline.GraphNode? {
  for node in graph.nodes {
    if node.id == id {
      return Some(node)
    }
  }
  None
}

///|
fn find_graph_edge(
  graph : @pipeline.Graph,
  from : String,
  to : String,
) -> @pipeline.GraphEdge? {
  for edge in graph.edges {
    if edge.from == from && edge.to == to {
      return Some(edge)
    }
  }
  None
}

///|
/// Coarse graph diff for `pipeline plan`: added/removed/changed nodes and
/// edges, in declaration order. It compares the same IR `apply` stores, so
/// plan and runtime see one topology.
fn graph_diff_lines(
  old : @pipeline.Graph?,
  new : @pipeline.Graph,
) -> Array[String] {
  let lines : Array[String] = []
  match old {
    None => ()
    Some(old) => {
      for node in new.nodes {
        match find_graph_node(old, node.id) {
          None =>
            lines.push("+ node \{node.id} [\{graph_node_kind_text(node)}]")
          Some(previous) =>
            if previous != node {
              let before = graph_node_kind_text(previous)
              let after = graph_node_kind_text(node)
              if before != after {
                lines.push("~ node \{node.id}: [\{before}] -> [\{after}]")
              } else {
                lines.push("~ node \{node.id} [\{after}]")
              }
            }
        }
      }
      for node in old.nodes {
        match find_graph_node(new, node.id) {
          None =>
            lines.push("- node \{node.id} [\{graph_node_kind_text(node)}]")
          Some(_) => ()
        }
      }
      for edge in new.edges {
        match find_graph_edge(old, edge.from, edge.to) {
          None => lines.push("+ edge \{edge.from} -> \{edge.to}")
          Some(previous) =>
            if previous.when != edge.when {
              lines.push(
                "~ edge \{edge.from} -> \{edge.to}: when \{match previous.when { Some(w) => w; None => "(none)" }} -> \{match edge.when { Some(w) => w; None => "(none)" }}",
              )
            }
        }
      }
      for edge in old.edges {
        match find_graph_edge(new, edge.from, edge.to) {
          None => lines.push("- edge \{edge.from} -> \{edge.to}")
          Some(_) => ()
        }
      }
      if old.on_no_match != new.on_no_match {
        lines.push(
          "~ policy: on_no_match \{graph_no_match_text(old.on_no_match)} -> \{graph_no_match_text(new.on_no_match)}",
        )
      }
      if old.partitions != new.partitions ||
        old.partition_by != new.partition_by {
        lines.push(
          "~ partitioning: \{graph_partitioning_text(old)} -> \{graph_partitioning_text(new)}",
        )
      }
    }
  }
  lines
}

///|
fn pipeline_plan(argv : Array[String]) -> Unit {
  let flags = parse_flags(argv)
  let spec_path = flags.require("file")
  if flags.get("remote") is Some(sc_addr) {
    // Cluster-side plan: the SC computes the same task/graph plan as a local
    // plan against its stored task set, but never writes or bumps the
    // revision. It returns a plan_id that apply --remote --plan-id can pin.
    let text = match @fs.read_file(spec_path) {
      Ok(bytes) => @utf8.decode_lossy(bytes[0:bytes.length()])
      Err(e) => fail("read \{spec_path}: \{e}")
    }
    let mode = if flags.get("set") is Some(_) {
      "set"
    } else if flags.get("replace") is Some(_) {
      "replace"
    } else {
      "upsert"
    }
    let envelope : Map[String, Json] = {}
    envelope["mode"] = Json::string(mode)
    envelope["document"] = Json::string(text)
    let payload = match
      control_call_secure(
        sc_addr,
        @client.CMD_CLUSTER_PIPELINE_PLAN,
        @utf8.encode(Json::object(envelope).stringify()),
        peer_link(flags),
      ) {
      Ok(payload) => payload
      Err(e) => fail("pipeline plan: \{e}")
    }
    let plan = match @client.decode_cluster_plan(payload) {
      Ok(plan) => plan
      Err(e) => fail("pipeline plan: \{e}")
    }
    if plan.text.length() > 0 {
      println(plan.text)
    }
    println("cluster_revision=\{plan.revision}")
    println("plan_id=\{plan.plan_id}")
    cli_exit(0)
  }
  let data_dir = flags.get("data-dir") |> unwrap_or(".moonflux-data")
  let (spec, graph, _) = load_run_spec_doc(spec_path)
  let name = spec.metadata_name
  match graph {
    Some(graph) => {
      match validate_graph_edges_host(graph) {
        Ok(_) => ()
        Err(e) => fail("task \{name}: graph edge rejected: \{e}")
      }
      match validate_graph_partition_host(graph) {
        Ok(_) => ()
        Err(e) => fail("task \{name}: graph partition rejected: \{e}")
      }
    }
    None => ()
  }
  let applied = load_task_set(data_dir).find(name)
  let (_, lines) = task_plan_body(
    name,
    spec,
    graph,
    applied,
    "pipeline \{name} (spec \{spec_path})",
  )
  for line in lines {
    println(line)
  }
  cli_exit(0)
}

///|
/// `pipeline view -f spec.json`: the compiled topology as the console's view
/// model (nodes + edges), printed as JSON.
///
/// It exists so the model has a SECOND reader beside the browser: the gate
/// compares this output with the editor kernel's, which is the P37-3 claim
/// ("the page and the CLI show the same graph") turned into a byte comparison.
fn pipeline_view(argv : Array[String]) -> Unit {
  let flags = parse_flags(argv)
  let spec_path = flags.require("file")
  let (spec, graph, _) = load_run_spec_doc(spec_path)
  match graph {
    Some(graph) => println(@pipeline.graph_view_model_text(spec, graph))
    None => println(@pipeline.view_model_text(spec, @pipeline.compile(spec)))
  }
  cli_exit(0)
}

///|
fn pipeline_apply(argv : Array[String]) -> Unit {
  let flags = parse_flags(argv)
  if flags.get("plan-id") is Some(_) && flags.get("remote") is None {
    fail("pipeline apply: --plan-id requires --remote <sc>")
  }
  // --points FILE: one template plus a fleet, expanded into a task SET before
  // anything else looks at it (P1-1). Both口径 then treat it as a set apply,
  // because that is what it is. The expansion is pure (`@spec.expand_points`), so
  // a bad fleet is refused before a byte moves.
  let points_path = flags.get("points")
  let points = match points_path {
    Some(path) => {
      let text = match @fs.read_file(path) {
        Ok(bytes) => @utf8.decode_lossy(bytes[0:bytes.length()])
        Err(e) => fail("read \{path}: \{e}")
      }
      match @spec.expand_points(text) {
        Ok(set) => Some(set)
        Err(errors) => fail("points \{path}: \{errors}")
      }
    }
    None => None
  }
  let spec_path = match points_path {
    Some(path) => path
    None => flags.require("file")
  }
  // Two口径, deliberately separate: with --remote the pipeline becomes
  // the *cluster's* desired state (the control plane holds it and data
  // nodes pull); without it, this data dir applies to itself, which is
  // what a single-process broker has always done.
  if flags.get("remote") is Some(sc_addr) {
    let text = match points {
      Some(set) => set
      None =>
        match @fs.read_file(spec_path) {
          Ok(bytes) => @utf8.decode_lossy(bytes[0:bytes.length()])
          Err(e) => fail("read \{spec_path}: \{e}")
        }
    }
    // Which of the three shapes the operator meant travels WITH the document
    // (P37): a control plane must never have to guess whether "apply" means
    // "add this task" or "this is now the whole cluster's task list".
    let mode = if points is Some(_) || flags.get("set") is Some(_) {
      "set"
    } else if flags.get("replace") is Some(_) {
      "replace"
    } else {
      "upsert"
    }
    let envelope : Map[String, Json] = {}
    envelope["mode"] = Json::string(mode)
    envelope["document"] = Json::string(text)
    match flags.get("plan-id") {
      Some(plan_id) => envelope["plan_id"] = Json::string(plan_id)
      None => ()
    }
    let body = Json::object(envelope).stringify()
    let payload = match
      control_call_secure(
        sc_addr,
        @client.CMD_CLUSTER_PIPELINE_APPLY,
        @utf8.encode(body),
        peer_link(flags),
      ) {
      Ok(payload) => payload
      Err(e) => fail("pipeline apply: \{e}")
    }
    let pipeline = match @client.decode_cluster_pipeline(payload) {
      Ok(pipeline) => pipeline
      Err(e) => fail("pipeline apply: \{e}")
    }
    println(
      "\{mode} published to the cluster at revision \{pipeline.revision}; data nodes pull the whole task set on their next heartbeat",
    )
    cli_exit(0)
  }
  let data_dir = flags.get("data-dir") |> unwrap_or(".moonflux-data")
  let store = file_metadata_store(data_dir)
  let existing = load_task_set(data_dir)
  let now = @env.now().reinterpret_as_int64()
  // Two shapes of input, deliberately different:
  //   (default) one spec  -> UPSERT by metadata.name, siblings preserved
  //   --set               -> a set document replaces the whole set
  // The distinction matters because the first is what an operator does to a
  // task and the second is what an operator does to a catalog.
  let (tasks, message) = if points is Some(_) || flags.get("set") is Some(_) {
    let incoming = match points {
      Some(set) =>
        match task_docs_from_set_text(set, "the expanded points") {
          Ok(docs) => docs
          Err(e) => fail("points: \{e}")
        }
      None => load_set_doc(spec_path)
    }
    let prepared : Array[TaskDoc] = []
    for doc in incoming {
      prepared.push(prepare_stored_task(store, data_dir, doc, now))
    }
    (prepared, "applied \{prepared.length()} task(s) as the whole set")
  } else {
    let (spec, graph, spec_json) = load_run_spec_doc(spec_path)
    let name = spec.metadata_name
    let size_text = match graph {
      Some(g) => "\{g.nodes.length()} nodes, \{g.edges.length()} edges"
      None => "\{@pipeline.compile(spec).processes.length()} processes"
    }
    let task = prepare_task(store, data_dir, name, spec, graph, spec_json, now)
    // --replace: this one spec IS the whole set. That was the meaning of
    // `apply` before P37, so it stays available — explicitly, because
    // "upsert one task" and "this is the entire set" are different actions
    // and a tool that cannot say which it means will do the wrong one.
    if flags.get("replace") is Some(_) {
      ([task], "replaced the set with task \{name}: \{size_text}")
    } else {
      let merged : Array[TaskDoc] = []
      let mut replaced = false
      for t in existing.tasks {
        if t.name == task.name {
          merged.push(task)
          replaced = true
        } else {
          merged.push(t)
        }
      }
      if !replaced {
        merged.push(task)
      }
      let verb = if replaced { "updated" } else { "added" }
      (
        merged,
        "\{verb} task \{name}: \{size_text}, \{merged.length()} task(s) in the set",
      )
    }
  }
  match validate_tasks(tasks, data_dir) {
    Ok(_) => ()
    Err(e) => fail(e)
  }
  let jsons : Array[Json] = []
  for t in tasks {
    jsons.push(t.json)
  }
  // a LOCAL apply is not the cluster's document, so the cluster revision is
  // dropped: on a cluster-managed node the control plane's set is adopted
  // again on the next heartbeat (use `--remote` to change the cluster's
  // desired state — documented, and the gate shows the behaviour)
  match write_task_set(data_dir, jsons, None) {
    Ok(_) => ()
    Err(e) => fail(e)
  }
  println("\{message} -> \{topology_path(data_dir)}")
  cli_exit(0)
}

///|
/// Host validation for graph edge conditions at apply/plan time. The graph
/// compiler already checked structure; the host owns the mbel front end,
/// exactly like FlowSpec `when` and record filters.
fn validate_graph_edges_host(graph : @pipeline.Graph) -> Result[Unit, String] {
  let errors = @pipeline.validate_graph_conditions(graph, fn(expr) {
    match @transform.compile_record(Some(expr), [], None, None, []) {
      Ok(_) => Ok(())
      Err(e) => Err(e)
    }
  })
  if errors.length() == 0 {
    Ok(())
  } else {
    let sb = StringBuilder::new()
    for e in errors {
      sb.write_string("\{e.path}: \{e.message}; ")
    }
    Err(sb.to_string())
  }
}

///|
/// Host-side validation for a graph's `partition_by` expression, using the
/// same mbel front end as edge conditions. Structure and bounds were already
/// checked by `parse_graph_document`; this catches unknown names / bad syntax
/// before anything is stored or run.
fn validate_graph_partition_host(
  graph : @pipeline.Graph,
) -> Result[Unit, String] {
  match graph.partition_by {
    None => Ok(())
    Some(expr) =>
      match @transform.compile_partition_by(expr) {
        Ok(_) => Ok(())
        Err(e) => Err("$.spec.graph.partition_by: \{e}")
      }
  }
}

///|
/// Publish-time checks for one task (AGENTS §8): every transform must compile
/// against THIS data dir's function sets before anything is stored, and the
/// function-set revisions the spec resolved are recorded with it. Bad rules
/// never apply.
fn prepare_task(
  store : MetadataStore,
  data_dir : String,
  name : String,
  spec : @spec.PipelineSpec,
  graph : @pipeline.Graph?,
  spec_json : Json,
  now : Int64,
) -> TaskDoc {
  // Say the deployment traps where EVERY local apply path passes — one spec,
  // --replace, or a whole --set document. stderr, because stdout is the
  // confirmation an operator may be parsing.
  //
  // A REMOTE apply never reaches this: the client sends the document text
  // verbatim (it does not parse it), so the control plane says it instead, in
  // its own log. That asymmetry is honest and worth knowing: the cluster's
  // warning is in the cluster's log.
  for warning in @spec.replay_warnings(spec) {
    warn("warning: task \{name}: \{warning}\n")
  }
  for t in spec.transforms {
    match compile_node(store, data_dir, t) {
      Ok(_) => ()
      Err(e) => fail("task \{name}: transform rejected: \{e}")
    }
  }
  match graph {
    Some(graph) => {
      match validate_graph_edges_host(graph) {
        Ok(_) => ()
        Err(e) => fail("task \{name}: graph edge rejected: \{e}")
      }
      match validate_graph_partition_host(graph) {
        Ok(_) => ()
        Err(e) => fail("task \{name}: graph partition rejected: \{e}")
      }
    }
    None => ()
  }
  let function_sets = match resolved_function_sets(spec, store) {
    Ok(sets) => sets
    Err(e) => fail("task \{name}: transform rejected: \{e}")
  }
  TaskDoc::{
    name,
    spec,
    graph,
    json: task_json(
      name,
      spec_json,
      function_sets,
      now,
      "on-failure",
      None,
      true,
      None,
      None,
      None,
      None,
      0,
    ),
    restart: "on-failure",
    target: None,
    enabled: true,
    schedule: None,
    timeout_ms: None,
    overlap: None,
    max_concurrent: None,
  }
}

///|
/// Publish-time checks for a task that already has its STORED shape (an import
/// through `--set`): compile every transform against this data dir's function
/// sets, and re-derive the function-set revisions the spec resolves. The spec
/// DOCUMENT lives inside the stored object's `spec` field — handing the object
/// itself to `prepare_task` would store a task object as if it were a spec
/// document, which the reader then refuses (measured: "stored spec for task-a
/// no longer valid: unknown-field at $.pipeline").
fn prepare_stored_task(
  store : MetadataStore,
  data_dir : String,
  doc : TaskDoc,
  now : Int64,
) -> TaskDoc {
  let spec_json = match doc.json.value("spec") {
    Some(spec_json) => spec_json
    None => fail("task \{doc.name}: the set document has no spec for it")
  }
  for t in doc.spec.transforms {
    match compile_node(store, data_dir, t) {
      Ok(_) => ()
      Err(e) => fail("task \{doc.name}: transform rejected: \{e}")
    }
  }
  let function_sets = match resolved_function_sets(doc.spec, store) {
    Ok(sets) => sets
    Err(e) => fail("task \{doc.name}: transform rejected: \{e}")
  }
  match validate_schedule_source(doc.name, doc.spec, doc.schedule) {
    Ok(_) => ()
    Err(e) => fail("task \{doc.name}: \{e}")
  }
  match doc.graph {
    Some(graph) => {
      match validate_graph_edges_host(graph) {
        Ok(_) => ()
        Err(e) => fail("task \{doc.name}: graph edge rejected: \{e}")
      }
      match validate_graph_partition_host(graph) {
        Ok(_) => ()
        Err(e) => fail("task \{doc.name}: graph partition rejected: \{e}")
      }
    }
    None => ()
  }
  TaskDoc::{
    name: doc.name,
    spec: doc.spec,
    graph: doc.graph,
    json: task_json(
      doc.name,
      spec_json,
      function_sets,
      now,
      doc.restart,
      doc.target,
      doc.enabled,
      doc.schedule,
      doc.timeout_ms,
      doc.overlap,
      doc.max_concurrent,
      task_priority(doc),
    ),
    restart: doc.restart,
    target: doc.target,
    enabled: doc.enabled,
    schedule: doc.schedule,
    timeout_ms: doc.timeout_ms,
    overlap: doc.overlap,
    max_concurrent: doc.max_concurrent,
  }
}

///|
/// Reads a `--set` document: `{"pipelines": [...]}` where each element is
/// either a stored task object or a bare spec document (both accepted, so a
/// catalog round-trips). The parsing itself lives with the task-set layer, so
/// the CLI and the control plane cannot drift on what a set document is.
fn load_set_doc(path : String) -> Array[TaskDoc] {
  let bytes = match @fs.read_file(path) {
    Ok(bytes) => bytes
    Err(e) => fail("read \{path}: \{e}")
  }
  let text = @utf8.decode_lossy(bytes[0:bytes.length()])
  match task_docs_from_set_text(text, path) {
    Ok(docs) => docs
    Err(e) => fail(e)
  }
}

///|
/// `pipeline delete --name X [--data-dir D]`: removes one task, refusing a
/// name that is not there (a delete that silently does nothing hides typos).
fn pipeline_delete(argv : Array[String]) -> Unit {
  let flags = parse_flags(argv)
  let name = flags.require("name")
  if flags.get("remote") is Some(sc_addr) {
    let payload = match
      control_call_secure(
        sc_addr,
        @client.CMD_CLUSTER_PIPELINE_DELETE,
        @utf8.encode(name),
        peer_link(flags),
      ) {
      Ok(payload) => payload
      Err(e) => fail("pipeline delete: \{e}")
    }
    let pipeline = match @client.decode_cluster_pipeline(payload) {
      Ok(pipeline) => pipeline
      Err(e) => fail("pipeline delete: \{e}")
    }
    println(
      "deleted task \{name} on the cluster (now revision \{pipeline.revision}); data nodes pull the new set on their next heartbeat",
    )
    cli_exit(0)
  }
  let data_dir = flags.get("data-dir") |> unwrap_or(".moonflux-data")
  let set = load_task_set(data_dir)
  if set.find(name) is None {
    let known = if set.tasks.length() == 0 {
      "none"
    } else {
      task_names(set).join(", ")
    }
    fail("no task named \{name} under \{data_dir} (tasks: \{known})")
  }
  let kept : Array[Json] = []
  for t in set.tasks {
    if t.name != name {
      kept.push(t.json)
    }
  }
  match write_task_set(data_dir, kept, None) {
    Ok(_) => ()
    Err(e) => fail(e)
  }
  println("deleted task \{name} (\{kept.length()} task(s) left)")
  cli_exit(0)
}

///|
/// `pipeline list [--data-dir D | --remote SC]`: the task set, one tab
/// separated line per task (the shape `topic list` uses, so `cut -f1` works).
fn pipeline_list(argv : Array[String]) -> Unit {
  let flags = parse_flags(argv)
  if flags.get("remote") is Some(sc_addr) {
    // a non-empty payload asks the control plane for the DOCUMENT (the empty
    // one asks only for the revision number)
    let payload = match
      control_call_secure(
        sc_addr,
        @client.CMD_CLUSTER_PIPELINE_FETCH,
        @utf8.encode("get"),
        peer_link(flags),
      ) {
      Ok(payload) => payload
      Err(e) => fail("pipeline list: \{e}")
    }
    let pipeline = match @client.decode_cluster_pipeline(payload) {
      Ok(pipeline) => pipeline
      Err(e) => fail("pipeline list: \{e}")
    }
    if pipeline.document.length() == 0 {
      println("no task is applied on this cluster")
      cli_exit(0)
    }
    let set = match
      parse_task_set_text(pipeline.document, "the cluster's task set") {
      Ok(set) => set
      Err(e) => fail(e)
    }
    for line in task_list_lines(set) {
      println(line)
    }
    println("cluster_revision=\{pipeline.revision}")
    cli_exit(0)
  }
  let data_dir = flags.get("data-dir") |> unwrap_or(".moonflux-data")
  let set = load_task_set(data_dir)
  if set.tasks.length() == 0 {
    println("no task applied under \{data_dir}")
    cli_exit(0)
  }
  for line in task_list_lines(set) {
    println(line)
  }
  cli_exit(0)
}

///|

///|
/// How many records one read window of a topic source hands the chain. The
/// chain may split this further (the operator batch cap), and a window that
/// is too large would simply be a longer pause between sinks.
let topic_source_window : Int32 = 256

///|
/// How long a caught-up topic source waits before re-opening the log to look
/// for another process's appends. A follower's idle poll costs one tail scan
/// (recovery), so this is the knob that trades latency for CPU; 100ms is the
/// same order as the connectors' quiet poll.
fn topic_source_poll_ms() -> Int32 {
  match @env.get_env_var("MOONFLUX_TOPIC_POLL_MS") {
    Some(text) =>
      match
        (Ok(@string.parse_int(text[0:text.length()])) catch { e => Err(e) }) {
        Ok(n) => if n > 0 { n } else { DEFAULT_TOPIC_POLL_MS }
        Err(_) => DEFAULT_TOPIC_POLL_MS
      }
    None => DEFAULT_TOPIC_POLL_MS
  }
}

///|
const DEFAULT_TOPIC_POLL_MS : Int32 = 100

///|
/// The leader address of a partition, asked of the control plane. An EMPTY answer
/// means "nobody hosts it yet", which every caller must turn into a named failure
/// rather than read as an empty stream.
fn leader_address(
  sc : String,
  topic : String,
  partition : Int32,
  link : PeerLink,
) -> Result[String, String] {
  let payload = match
    control_call_secure(
      sc,
      @client.CMD_LEADER,
      @client.encode_partition_ref(@client.PartitionRef::{ topic, partition, }),
      link,
    ) {
    Ok(payload) => payload
    Err(e) => return Err("\{e}")
  }
  match @client.decode_partition_view(payload) {
    Ok(view) => Ok(view.leader)
    Err(e) => Err("\{e}")
  }
}

///|
/// A partition's watermarks, asked of the control plane: (hw, leo). `from: end`
/// needs the leo, and asking the same question `cluster offsets` asks keeps one
/// answer to it.
fn watermarks_of(
  sc : String,
  topic : String,
  partition : Int32,
  link : PeerLink,
) -> Result[(Int64, Int64), String] {
  let payload = match
    control_call_secure(
      sc,
      @client.CMD_OFFSET_INFO,
      @client.encode_partition_ref(@client.PartitionRef::{ topic, partition, }),
      link,
    ) {
    Ok(payload) => payload
    Err(e) => return Err("\{e}")
  }
  match @client.decode_offset_info(payload) {
    Ok(pair) => Ok(pair)
    Err(e) => Err("\{e}")
  }
}

///|
/// A membership-only heartbeat, used while a sink retry is sleeping: it keeps
/// this member inside the group (the coordinator sweeps members silent for
/// `NODE_TIMEOUT_MS`, 3s) without carrying a commit or adopting a view. The
/// loop's normal heartbeat still owns the commit and the view; if the
/// generation moved meanwhile, its fenced commit takes the existing re-join
/// path. Liveness during backpressure is not progress.
fn group_member_keepalive(
  sc : String,
  group : String,
  me : @client.WireGroupMember,
  token : String?,
) -> Unit {
  let beat = @client.GroupHeartbeat::{ group, member: me, }
  match
    group_request(
      sc,
      @client.CMD_GROUP_HEARTBEAT,
      @client.encode_group_heartbeat(beat),
      token,
    ) {
    Ok(_) => ()
    Err(_) => ()
  }
}

///|
/// The extra feeds' own keepalives (only a group feed has one).
fn extra_feeds_keepalive(feeds : Array[(String, SourceFeed)]) -> Unit {
  for _, pair in feeds {
    let (_, feed) = pair
    (feed.keepalive)()
  }
}

///|
/// The group-backed source (P1-2c): the durable answer.
///
/// A topic source commits nothing, so `from: end` drops everything that arrived
/// while the task was down and `from: beginning` re-delivers everything. A GROUP
/// keeps the progress: the coordinator hands this member its partitions with the
/// committed offsets, and the member's heartbeat carries the commit back. The
/// semantics stay AT LEAST ONCE — a rebalance can hand the same partition to
/// another member and a window can be delivered twice — and this loop never
/// claims otherwise.
///
/// Two things are reused rather than re-invented: `adopt_view` (assignment →
/// cursors, committed offsets win) and `commit_cursors` (the fenced commit), which
/// the operator's `group commit` and `consume --group` already use. The heartbeat
/// is both the liveness signal and the carrier of the next assignment (P9: an idle
/// member that stops speaking is swept and loses its partitions).
fn group_source_loop(
  applied : Applied,
  sinks : Array[@connectors.Sink],
  chain : Array[CompiledNode],
  state : StateContext?,
  sc : String,
  link : PeerLink,
  group : String,
  start_from : String,
  session : RunSession?,
  data_dir : String,
  cluster_data : Bool,
  drain : Bool,
  engine : String,
) -> Unit {
  let topic = applied.spec.topic.name
  let member = "task-\{applied.pipeline}-\{runner_pid()}"
  let me = @client.WireGroupMember::{
    id: member,
    address: "task:\{runner_pid()}",
  }
  let join = @client.GroupJoin::{ group, member: me, topics: [topic], }
  let view = match
    group_request(
      sc,
      @client.CMD_GROUP_JOIN,
      @client.encode_group_join(join),
      link.token,
    ) {
    Ok(payload) =>
      match @client.decode_group_view(payload) {
        Ok(view) => view
        Err(e) => fail("group source \{group}: join: \{e}")
      }
    Err(e) => fail("group source \{group}: join: \{e}")
  }
  warn(
    "group source: joined \{group} as \{member} at generation \{view.epoch} (\{view.members} member(s)): \{membership_text(member, view.partitions)}\n",
  )
  let cursors : Array[GroupCursor] = []
  let mut epoch = view.epoch
  // `from` is only the FIRST start's position: a committed offset always wins,
  // which is the whole point of a group. `end` is not a group semantic (the group
  // either has committed progress or it starts at the beginning), so it is
  // refused by name rather than quietly treated as one of them.
  let base = match start_from {
    "beginning" => 0L
    "end" =>
      fail(
        "group source \{group}: `from: end` is not a group semantic — a group starts where it committed, or at the beginning if it never has",
      )
    _ => {
      let text = start_from[7:start_from.length()].to_owned()
      match (Ok(@string.parse_int(text)) catch { e => Err(e) }) {
        Ok(n) => n.to_int64()
        Err(_) => fail("group source: from=\"\{start_from}\" is not a position")
      }
    }
  }
  adopt_view(cursors, view, base)
  let plane = RuntimePlane::{ data_dir, control: Some(sc), link, cluster_data, }
  let extra_sources = match build_extra_feeds(applied, state, plane) {
    Ok(feeds) => feeds
    Err(e) => fail(e)
  }
  let delivery = BatchDelivery::new(chain, state, applied, sinks, plane, engine)
  // A sink that retries for more than the 3s liveness window must not reap a
  // live run or its group membership: keep saying "still here" in the backoff
  // slices, commit nothing, and let the normal heartbeat own progress.
  delivery.liveness = Some(fn() {
    pipeline_metrics_poll()
    match session {
      Some(run) => run.touch(now_ms())
      None => ()
    }
    group_member_keepalive(sc, group, me, link.token)
    extra_feeds_keepalive(extra_sources)
  })
  let extra_done : Map[String, Bool] = {}
  let commit_ms = 1000L
  let mut last_beat = now_ms()
  let mut idle = false
  // drain mode (a scheduled batch): each assigned partition has an upper bound
  // captured at the start of this run; once every cursor has reached it the
  // member commits, leaves the group and exits. Without --drain the bound map
  // is unused and the loop stays subscribed.
  let drain_bounds : Map[String, Int64] = {}
  while cli_term_requested() == 0 {
    pipeline_metrics_poll()
    let mut read_any = false
    let rights = pull_extra_rights(extra_sources, extra_done)
    let mut rights_used = false
    for i = 0; i < cursors.length(); i = i + 1 {
      let cursor = cursors[i]
      let leader = match
        leader_address(sc, cursor.topic, cursor.partition, link) {
        Ok(leader) => leader
        Err(_) => continue
      }
      if leader.length() == 0 {
        continue
      }
      let mut drain_bound : Int64? = None
      if drain {
        let key = "\{cursor.topic}#\{cursor.partition}"
        let bound = match drain_bounds.get(key) {
          Some(b) => b
          None => {
            let bound = match
              watermarks_of(leader, cursor.topic, cursor.partition, link) {
              Ok((hw, _)) => hw
              Err(e) =>
                fail(
                  "group drain: watermark for \{cursor.topic}[\{cursor.partition}]: \{e}",
                )
            }
            drain_bounds[key] = bound
            bound
          }
        }
        if cursor.next >= bound {
          continue
        }
        drain_bound = Some(bound)
      }
      let (host, port) = parse_listen_addr(leader)
      let consumer = match
        connect_consumer_transport(host, port, link.token, link.tls) {
        Ok(consumer) => consumer
        Err(e) => {
          warn("group source: connect \{leader}: \{e}\n")
          continue
        }
      }
      let window = match
        consumer.fetch_partition_window(
          cursor.topic,
          cursor.partition,
          cursor.next,
          topic_source_window,
        ) {
        Ok(window) => window
        Err(e) => {
          warn(
            "group source: fetch \{cursor.topic}[\{cursor.partition}]: \{e}\n",
          )
          consumer.close()
          continue
        }
      }
      let mut entries = window.entries
      let mut effective_end = window.scan_end
      if drain_bound is Some(bound) {
        if effective_end > bound {
          effective_end = bound
        }
        let kept : Array[@log.LogEntry] = []
        for entry in entries {
          if entry.offset < bound {
            kept.push(entry)
          }
        }
        entries = kept
      }
      if entries.length() == 0 || effective_end <= cursor.next {
        consumer.close()
        if drain_bound is Some(_) && effective_end > cursor.next {
          // no records in the drained prefix (gaps/deleted records), but the
          // scan genuinely advanced: commit the position so the batch ends
          cursor.next = effective_end
        }
        continue
      }
      let pulled : Array[@protocol.Record] = []
      for entry in entries {
        pulled.push(entry.record)
      }
      let batch_rights = if !rights_used {
        rights_used = true
        rights
      } else {
        let empty : Map[String, Array[@protocol.Record]] = {}
        empty
      }
      consumer.close()
      let delivered = match
        delivery.deliver(pulled, batch_rights, extra_sources, None, false) {
        Ok(ok) => ok
        Err(e) => fail(e)
      }
      if !delivered {
        // stopping: do NOT advance past work that was not delivered. State and
        // the group cursor are committed only after the sink flush succeeded.
        break
      }
      cursor.committed = cursor.next
      cursor.next = effective_end
      read_any = true
      match session {
        Some(run) => run.batch(cursor.next, now_ms())
        None => ()
      }
    }
    // Right-side records with no primary record in this round (and no primary
    // batch above that consumed them) still go through the chain; an inner
    // join has nothing to pair them with, a right/full join keeps the row.
    if !rights_used && rights.length() > 0 {
      let delivered = match
        delivery.deliver([], rights, extra_sources, None, false) {
        Ok(ok) => ok
        Err(e) => fail(e)
      }
      if delivered {
        read_any = true
      }
    }
    let now = now_ms()
    if now - last_beat >= commit_ms {
      last_beat = now
      let beat = @client.GroupHeartbeat::{ group, member: me, }
      match
        group_request(
          sc,
          @client.CMD_GROUP_HEARTBEAT,
          @client.encode_group_heartbeat(beat),
          link.token,
        ) {
        Ok(payload) =>
          match @client.decode_group_view(payload) {
            Ok(fresh) =>
              if fresh.epoch != epoch {
                epoch = fresh.epoch
                adopt_view(cursors, fresh, base)
                warn(
                  "group source: generation moved to \{epoch} for \{group}: \{membership_text(member, fresh.partitions)}\n",
                )
              }
            Err(_) => ()
          }
        Err(e) => warn("group source: heartbeat \{group}: \{e}\n")
      }
      let stale = commit_cursors(sc, group, member, epoch, cursors, link.token)
      if stale {
        // the fence moved between the heartbeat and the commit: re-join rather
        // than push against it (a re-join is idempotent for a member already in)
        match
          group_request(
            sc,
            @client.CMD_GROUP_JOIN,
            @client.encode_group_join(join),
            link.token,
          ) {
          Ok(payload) =>
            match @client.decode_group_view(payload) {
              Ok(fresh) => {
                epoch = fresh.epoch
                adopt_view(cursors, fresh, base)
              }
              Err(_) => ()
            }
          Err(_) => ()
        }
      }
    }
    // Idle is not death (decision 105): the RUN's liveness is the session
    // heartbeat, and the MEMBER's is the group heartbeat above.
    match session {
      Some(run) => run.idle(now_ms(), -1L)
      None => ()
    }
    if !read_any {
      match delivery.maybe_idle_watermark() {
        Ok(_) => ()
        Err(e) => fail(e)
      }
      if idle {
        cli_sleep_ms(200)
      }
      idle = true
    } else {
      idle = false
    }
    if drain {
      let mut all_done = true
      for i = 0; i < cursors.length(); i = i + 1 {
        let cursor = cursors[i]
        let key = "\{cursor.topic}#\{cursor.partition}"
        let bound = match drain_bounds.get(key) {
          Some(b) => b
          None => {
            let leader = match
              leader_address(sc, cursor.topic, cursor.partition, link) {
              Ok(leader) => leader
              Err(e) =>
                fail(
                  "group drain: leader for \{cursor.topic}[\{cursor.partition}]: \{e}",
                )
            }
            let bound = match
              watermarks_of(leader, cursor.topic, cursor.partition, link) {
              Ok((hw, _)) => hw
              Err(e) =>
                fail(
                  "group drain: watermark for \{cursor.topic}[\{cursor.partition}]: \{e}",
                )
            }
            drain_bounds[key] = bound
            bound
          }
        }
        if cursor.next < bound {
          all_done = false
        }
      }
      if all_done {
        break
      }
    }
  }
  close_extra_feeds(extra_sources)
  // A stop commits what was delivered and leaves the group, so the next start
  // resumes exactly there (a killed run does not get here — its last heartbeat's
  // commit is the progress, which is why the commit above happens every second).
  let _ = commit_cursors(sc, group, member, epoch, cursors, link.token)
  leave_group(sc, group, member, link.token)
  let reason = if cli_term_requested() != 0 { "signal" } else { "exhausted" }
  match session {
    Some(run) => run.stop(reason, -1L)
    None => ()
  }
}

///|
/// The cluster topic source (P1-2b-ii): a task reading a topic the DATA PLANE
/// hosts. It mirrors the local loop, with three differences that matter:
///
///   * the leader is looked up once and a consumer connects to it; a topic with no
///     host is refused BY NAME rather than read as an empty stream;
///   * the cursor advances by the server's `scan_end`, never by a record count — a
///     window is byte-truncated and a rule can filter a whole window away, so only
///     the server knows where the scan stopped (P18);
///   * waiting is a sleep plus the idle heartbeat (decision 105). The node-side
///     pump discipline does not apply: a task is a CLIENT, with no other
///     connection to serve.
fn cluster_topic_source_loop(
  applied : Applied,
  sinks : Array[@connectors.Sink],
  chain : Array[CompiledNode],
  state : StateContext?,
  sc : String,
  link : PeerLink,
  from : String,
  session : RunSession?,
  data_dir : String,
  resume : Bool,
  engine : String,
) -> Unit {
  let name = applied.spec.topic.name
  let leader = match leader_address(sc, name, 0, link) {
    Ok(addr) => addr
    Err(e) => fail("topic source \{name}: \{e}")
  }
  if leader.length() == 0 {
    fail(
      "topic source \{name}: no data node hosts it yet — declare it (topic create --name \{name} --partitions 1 --replication-factor 1 --remote \{sc}) and give the cluster a data node",
    )
  }
  let (host, port) = parse_listen_addr(leader)
  let consumer = match
    connect_consumer_transport(host, port, link.token, link.tls) {
    Ok(consumer) => consumer
    Err(e) => fail("topic source \{name}: connect \{leader}: \{e}")
  }
  let from_cursor = match from {
    "beginning" => 0L
    "end" =>
      // Asked of the LEADER, not of the control plane: the leader owns the
      // progress ledger, and a control plane serves no data-node command at all
      // (measured: asking it for watermarks answered "unknown command"). The
      // docstring on `cluster offsets` says exactly this — "asked of the node that
      // holds it".
      match watermarks_of(leader, name, 0, link) {
        Ok((_, leo)) => leo
        Err(e) => fail("topic source \{name}: \{e}")
      }
    _ => {
      let text = from[7:from.length()].to_owned()
      match (Ok(@string.parse_int(text)) catch { e => Err(e) }) {
        Ok(n) => n.to_int64()
        Err(_) => fail("topic source: from=\"\{from}\" is not a position")
      }
    }
  }
  let mut cursor = if resume {
    match state {
      Some(ctx) =>
        match ctx.progress() {
          Some(next) => {
            warn(
              "resuming at the offset the state recorded: \{next} (the spec says from=\{from})\n",
            )
            next
          }
          None => {
            warn(
              "the state topic holds no progress marker yet; starting at the declared from=\{from}\n",
            )
            from_cursor
          }
        }
      None => from_cursor
    }
  } else {
    from_cursor
  }
  let plane = RuntimePlane::{
    data_dir,
    control: Some(sc),
    link,
    cluster_data: true,
  }
  let extra_sources = match build_extra_feeds(applied, state, plane) {
    Ok(feeds) => feeds
    Err(e) => fail(e)
  }
  let delivery = BatchDelivery::new(chain, state, applied, sinks, plane, engine)
  delivery.liveness = Some(fn() {
    pipeline_metrics_poll()
    match session {
      Some(run) => run.touch(now_ms())
      None => ()
    }
    extra_feeds_keepalive(extra_sources)
  })
  let extra_done : Map[String, Bool] = {}
  while cli_term_requested() == 0 {
    pipeline_metrics_poll()
    let rights = pull_extra_rights(extra_sources, extra_done)
    let window = match
      consumer.fetch_partition_window(name, 0, cursor, topic_source_window) {
      Ok(window) => window
      Err(e) => fail("topic source \{name}: fetch: \{e}")
    }
    pipeline_track_topic_backlog(window.high_watermark, cursor)
    let has_window = window.entries.length() > 0 && window.scan_end > cursor
    if !has_window && rights.length() == 0 {
      match delivery.maybe_idle_watermark() {
        Ok(_) => ()
        Err(e) => fail(e)
      }
      match session {
        Some(run) => run.idle(now_ms(), cursor)
        None => ()
      }
      cli_sleep_ms(topic_source_poll_ms())
      continue
    }
    let pulled : Array[@protocol.Record] = []
    if has_window {
      for entry in window.entries {
        pulled.push(entry.record)
      }
    }
    let progress = if resume && has_window {
      Some(window.scan_end)
    } else {
      None
    }
    let delivered = match
      delivery.deliver(pulled, rights, extra_sources, progress, false) {
      Ok(ok) => ok
      Err(e) => fail(e)
    }
    if !delivered {
      break
    }
    if has_window {
      cursor = window.scan_end
    }
    pipeline_track_topic_backlog(window.high_watermark, cursor)
    match session {
      Some(run) => run.batch(cursor, now_ms())
      None => ()
    }
  }
  close_extra_feeds(extra_sources)
  consumer.close()
  let reason = if cli_term_requested() != 0 { "signal" } else { "exhausted" }
  match session {
    Some(run) => run.stop(reason, cursor)
    None => ()
  }
}

///|
/// Runs the consumption loop for a topic source: read from the pipeline's own
/// log at a cursor, apply the chain, deliver, advance by the last offset + 1
/// (P18's rule: records can be missing from a window, so counting records
/// would re-read).
///
/// It never reports Exhausted: catching up on a topic means "nothing new
/// right now", which is `Quiet` — the same three-state contract the
/// subscription sources follow (P19). A run therefore streams until it is
/// stopped, which is what a relay's second half has to do.
fn topic_source_loop(
  applied : Applied,
  sinks : Array[@connectors.Sink],
  chain : Array[CompiledNode],
  state : StateContext?,
  data_dir : String,
  from : String,
  resume : Bool,
  session : RunSession?,
  control : String?,
  link : PeerLink,
  engine : String,
) -> Unit {
  let name = applied.spec.topic.name
  let mut log = match open_topic_log_shared(data_dir, name) {
    Ok(log) => log
    Err(e) => fail("topic source \{name}: \{e}")
  }
  let mut cursor = match from {
    "beginning" => log.first_offset()
    "end" => log.high_watermark()
    _ => {
      // "offset:<n>" — normalized by the spec parser
      let text = from[7:from.length()].to_owned()
      match (Ok(@string.parse_int(text)) catch { e => Err(e) }) {
        Ok(n) => n.to_int64()
        Err(_) => fail("topic source: from=\"\{from}\" is not a position")
      }
    }
  }
  if resume {
    // The state topic is the truth about the state, and the marker is part of
    // it: "this state already reflects input up to offset N". A state replica
    // that LAGS its leader would carry an older marker and re-apply records
    // the state already absorbed — the boundary is written down in
    // docs/state-migration.md rather than hidden here.
    match state {
      Some(ctx) =>
        match ctx.progress() {
          Some(next) => {
            // stderr, not stdout: `pipeline run`'s stdout IS the sink's data
            // stream, so a diagnostic there is indistinguishable from a record
            // (measured: this line showed up in the middle of the output the
            // gate compares, and the gate could not find it where the rules
            // say diagnostics live)
            warn(
              "resuming at the offset the state recorded: \{next} (the spec says from=\{from})\n",
            )
            cursor = next
          }
          None =>
            warn(
              "the state topic holds no progress marker yet; starting at the declared from=\{from}\n",
            )
        }
      None => fail("--resume without a state context")
    }
  }
  let plane = RuntimePlane::{ data_dir, control, link, cluster_data: false, }
  let extra_sources = match build_extra_feeds(applied, state, plane) {
    Ok(feeds) => feeds
    Err(e) => fail(e)
  }
  let delivery = BatchDelivery::new(chain, state, applied, sinks, plane, engine)
  delivery.liveness = Some(fn() {
    pipeline_metrics_poll()
    match session {
      Some(run) => run.touch(now_ms())
      None => ()
    }
    extra_feeds_keepalive(extra_sources)
  })
  let extra_done : Map[String, Bool] = {}
  while true {
    pipeline_metrics_poll()
    if cli_term_requested() != 0 {
      break
    }
    let rights = pull_extra_rights(extra_sources, extra_done)
    let any_rights = rights.length() > 0
    let end = log.high_watermark()
    pipeline_track_topic_backlog(end, cursor)
    let entries : Array[@log.LogEntry] = if cursor < end {
      match log.read(cursor, topic_source_window) {
        Ok(entries) => entries
        Err(e) => fail("topic source \{name}: \{e}")
      }
    } else {
      []
    }
    let has_main = entries.length() > 0
    if !has_main && !any_rights {
      // Caught up and no right-side input either. The writer is another
      // process, so drop and re-open the follower handle before sleeping.
      match delivery.maybe_idle_watermark() {
        Ok(_) => ()
        Err(e) => fail(e)
      }
      match session {
        Some(run) => run.idle(now_ms(), cursor)
        None => ()
      }
      cli_sleep_ms(topic_source_poll_ms())
      if cursor >= end {
        log = match open_topic_log_shared(data_dir, name) {
          Ok(log) => log
          Err(e) => fail("topic source \{name}: \{e}")
        }
      }
      continue
    }
    let pulled : Array[@protocol.Record] = []
    for entry in entries {
      pulled.push(entry.record)
    }
    let next_cursor = if has_main {
      entries[entries.length() - 1].offset + 1
    } else {
      cursor
    }
    // The progress marker is the RESUME feature's bookkeeping, so it exists
    // exactly when resume is in use and only when the main topic advanced.
    let progress = if resume && has_main { Some(next_cursor) } else { None }
    let delivered = match
      delivery.deliver(pulled, rights, extra_sources, progress, false) {
      Ok(ok) => ok
      Err(e) => fail(e)
    }
    if !delivered {
      break
    }
    if has_main {
      cursor = next_cursor
      pipeline_track_topic_backlog(end, cursor)
      match session {
        Some(run) => run.batch(next_cursor, now_ms())
        None => ()
      }
    }
  }
  close_extra_feeds(extra_sources)
  match session {
    Some(run) => run.stop("signal", -1L)
    None => ()
  }
}

///|
/// How an outside-world failure is handled by a long-running pipeline: retry
/// with exponential backoff, report every attempt, report the recovery.
///
/// Why the RUN does this instead of a supervisor: a poller that dies on one
/// failed fetch makes "keep it running" somebody else's problem. The plant
/// deployment needed `systemd Restart=always` purely to retry, and a crash-loop
/// restart is not a retry — it is the same failure with a process boundary in
/// the middle. P19's rule ("a broken connection is a structured error; retrying
/// is the caller's next round") is exactly this: the run loop is the caller.
///
/// Deterministic, no jitter: this platform's gates assert behaviour, and a random
/// sleep would make them flaky. A deployment that wants jitter can run more than
/// one node.
priv struct RetryState {
  mut failures : Int32
  mut next_delay_ms : Int64
}

///|
const RETRY_BASE_MS : Int64 = 1000

///|
const RETRY_MAX_MS : Int64 = 60000

///|
fn RetryState::new() -> RetryState {
  RetryState::{ failures: 0, next_delay_ms: RETRY_BASE_MS, }
}

///|
/// Reports a failure and waits before the next attempt. Loud on purpose: a
/// silent retry loop is how a night of data goes missing without anyone noticing.
fn RetryState::wait(
  self : RetryState,
  what : String,
  detail : String,
  pump : (() -> Unit)?,
) -> Unit {
  self.failures = self.failures + 1
  let delay = self.next_delay_ms
  warn(
    "warning: \{what}: \{detail}; retrying in \{delay / 1000L}s (attempt \{self.failures})\n",
  )
  // Sleep in slices and pump the run's liveness between them. The retry states
  // (a sink that is down, a source that will not answer) are exactly when the
  // process is alive but makes no progress; the three-second run/group liveness
  // window must not reap it. Pending batches are NOT committed here: the pump
  // only says "still here", never "this batch happened".
  let mut remaining = delay
  while remaining > 0L {
    let slice = if remaining > 500L { 500L } else { remaining }
    cli_sleep_ms(slice.to_int())
    remaining = remaining - slice
    match pump {
      Some(f) => f()
      None => ()
    }
  }
  self.next_delay_ms = if delay * 2L > RETRY_MAX_MS {
    RETRY_MAX_MS
  } else {
    delay * 2L
  }
}

///|
fn RetryState::recovered(self : RetryState, what : String) -> Unit {
  if self.failures > 0 {
    warn("\{what}: recovered after \{self.failures} attempt(s)\n")
  }
  self.failures = 0
  self.next_delay_ms = RETRY_BASE_MS
}

///|

///|
/// The connector source for an extra join input. Topic/group sources are the
/// primary pipeline input only (their run loops own those offsets), so a
/// spec.sources entry naming one is refused here with a reason.
fn configured_sink(
  spec_sink : @spec.SinkSpec,
  data_dir : String,
  cluster_data : Bool,
  control : String?,
  sink_link : PeerLink,
) -> Result[@connectors.Sink, String] {
  match spec_sink {
    StdoutSink => Ok(@connectors.stdout_sink())
    FileSink(path) => Ok(@connectors.file_sink(path))
    HttpSink(url, headers, ca, breaker_failures, breaker_cooldown_ms) =>
      Ok(
        @connectors.http_sink(
          url, headers, ca, breaker_failures, breaker_cooldown_ms,
        ),
      )
    WsSink(ws) => Ok(@connectors.ws_sink(ws.url, ws.headers, ws.ca, ws.frame))
    MqttSink(url) => Ok(@connectors.mqtt_sink(url))
    KafkaSink(url) => Ok(@connectors.kafka_sink(url))
    ResultProjection(spec) =>
      result_projection_sink(spec, data_dir, cluster_data)
    TopicSink(name) if cluster_data =>
      match control {
        Some(sc) =>
          Ok(@connectors.Sink::{
            name: "topic(cluster):\{name}",
            flush: fn(records) {
              if records.length() == 0 {
                return Ok(())
              }
              match append_to_cluster(sc, name, records, sink_link) {
                Ok(_) => Ok(())
                Err(e) => Err(e)
              }
            },
          })
        None => Err("sink topic \{name}: cluster mode without a control plane")
      }
    TopicSink(name) => {
      let sink_log = match open_topic_log(data_dir, name) {
        Ok(log) => log
        Err(e) => return Err("sink topic \{name}: \{e}")
      }
      Ok(@connectors.Sink::{
        name: "topic:\{name}",
        flush: fn(records) {
          if records.length() == 0 {
            return Ok(())
          }
          match sink_log.append(records) {
            Ok(_) => Ok(())
            Err(e) => Err("\{e}")
          }
        },
      })
    }
  }
}

///|
fn load_join_states(
  chain : Array[CompiledNode],
  state : StateContext?,
  pipeline : String,
) -> Result[Unit, String] {
  match state {
    None => {
      for node in chain {
        if node is Join(_, _, _) {
          return Err(
            "join transforms require a state topic so their buffers survive a run boundary",
          )
        }
      }
      Ok(())
    }
    Some(ctx) => {
      for idx, node in chain {
        if node is Join(_, jt, js) {
          let prefix = @transform.join_state_prefix(pipeline, idx)
          let entries = ctx.entries_with_prefix(prefix)
          match @transform.join_restore(jt, js, pipeline, idx, entries) {
            Ok(_) => ()
            Err(e) => return Err("join state: \{e}")
          }
        }
      }
      Ok(())
    }
  }
}

///|
fn load_asof_states(
  chain : Array[CompiledNode],
  state : StateContext?,
  pipeline : String,
) -> Result[Unit, String] {
  match state {
    None => {
      for node in chain {
        if node is AsOf(_, _) {
          return Err(
            "as-of transforms require a state topic so retained table versions survive a run boundary",
          )
        }
      }
      Ok(())
    }
    Some(ctx) => {
      for node in chain {
        if node is AsOf(at, ast) {
          let prefix = @transform.asof_state_prefix(pipeline, at.id)
          let entries = ctx.entries_with_prefix(prefix)
          match @transform.asof_restore(at, ast, pipeline, entries) {
            Ok(_) => ()
            Err(e) => return Err("as-of state: \{e}")
          }
        }
      }
      Ok(())
    }
  }
}

///|
fn write_dead_letters(
  data_dir : String,
  topic : String,
  records : Array[@protocol.Record],
) -> Result[Unit, String] {
  if records.length() == 0 {
    return Ok(())
  }
  let log = match open_topic_log(data_dir, topic) {
    Ok(log) => log
    Err(e) => return Err("dead-letter topic \{topic}: \{e}")
  }
  match log.append(records) {
    Ok(_) => Ok(())
    Err(e) => Err("dead-letter topic \{topic}: \{e}")
  }
}

///|
fn commit_state(
  state : StateContext?,
  staged : Array[@operator.StateEntry],
  progress : Int64?,
) -> Result[Unit, String] {
  match state {
    Some(ctx) => ctx.commit(staged, progress)
    None =>
      if staged.length() > 0 {
        Err(
          "state was staged without a state topic; this is a host bug, not a spec error",
        )
      } else {
        Ok(())
      }
  }
}

///|
fn extra_source_of(
  spec : @spec.SourceSpec,
  now : Int64,
) -> Result[@connectors.Source, String] {
  match spec {
    FileSource(path) => Ok(@connectors.file_source(path, now))
    HttpSource(url, interval_ms, headers, ca) =>
      Ok(@connectors.http_source(url, now, interval_ms, headers, ca))
    HttpApiSource(api) => Ok(http_api_source(api))
    StdinSource => Ok(@connectors.stdin_source(now))
    WsSource(ws) =>
      Ok(@connectors.ws_source(ws.url, ws.headers, ws.ca, ws.send))
    MqttSource(url) => Ok(@connectors.mqtt_source(url))
    KafkaSource(url) => Ok(@connectors.kafka_source(url))
    TopicSource(_, _) | GroupSource(_, _) =>
      Err(
        "topic/group sources are only supported as the primary source; use file/http/http_api/ws/stdin/mqtt/kafka for a join input",
      )
  }
}

///|
/// The runtime data plane a pipeline runs on: local data dir or cluster
/// data plane. Source feeds and batch delivery take this instead of asking
/// every loop to branch on the mode again.
priv struct RuntimePlane {
  data_dir : String
  control : String?
  link : PeerLink
  cluster_data : Bool
}

///|
priv struct TopicExtraCell {
  mut log : @log.SegmentedLog
  mut cursor : Int64
  mut pending : Int64?
  topic : String
  data_dir : String
}

///|
/// Cursor/pending state of one cluster-topic extra feed. Reads go straight to
/// the leader (partition 0) — no local copy; the cursor is staged into the
/// state topic like the local topic extra feed.
priv struct ClusterTopicExtraCell {
  sc : String
  link : PeerLink
  topic : String
  mut cursor : Int64
  mut pending : Int64?
}

///|
/// State of one group extra source: a group member whose committed offsets
/// live in the coordinator. The batch cursor only advances in memory; the
/// coordinator commit happens after the sink flush and state commit.
priv struct GroupExtraCell {
  sc : String
  link : PeerLink
  group : String
  member : String
  join : @client.GroupJoin
  cursors : Array[GroupCursor]
  mut epoch : Int64
  base : Int64
  mut last_beat : Int64
  mut rr : Int32
  mut has_pending : Bool
  mut pending_cursor : GroupCursor?
  mut pending_next : Int64
}

///|
/// One source feed of a pipeline run: a connector, a (local or cluster) topic,
/// or a group member, behind one pull contract. A feed stages the state
/// entries (cursor / progress) that belong to the batch and only confirms them
/// after the sink flush + state commit succeeded.
priv struct SourceFeed {
  name : String
  retryable : Bool
  pull : () -> Result[@connectors.SourcePull, String]
  /// Keeps this feed's own liveness up during a sink retry backoff (a group
  /// feed's member heartbeat). No progress is committed here; for non-group
  /// feeds this is a no-op.
  keepalive : () -> Unit
  staged : () -> Array[@operator.StateEntry]
  confirm : () -> Unit
  close : () -> Unit
}

///|
fn extra_cursor_key(pipeline : String, name : String) -> String {
  "__moonflux_host__/source/\{pipeline}/\{name}"
}

///|
fn connector_feed(name : String, src : @connectors.Source) -> SourceFeed {
  SourceFeed::{
    name,
    retryable: src.retryable,
    pull: fn() { (src.pull)() },
    keepalive: fn() { () },
    staged: fn() { [] },
    confirm: fn() { () },
    close: fn() { () },
  }
}

///|
fn parse_topic_extra_cursor(
  from : String,
  log : @log.SegmentedLog,
) -> Result[Int64, String] {
  match from {
    "beginning" => Ok(log.first_offset())
    "end" => Ok(log.high_watermark())
    _ =>
      if from.has_prefix("offset:") {
        let text = from[7:from.length()].to_owned()
        match (Ok(@string.parse_int(text)) catch { e => Err(e) }) {
          Ok(n) => Ok(n.to_int64())
          Err(_) => Err("from=\"\{from}\" is not a position")
        }
      } else {
        Err("from=\"\{from}\" is not a position")
      }
  }
}

///|
fn group_extra_rejoin(cell : GroupExtraCell) -> Result[Unit, String] {
  match
    group_request(
      cell.sc,
      @client.CMD_GROUP_JOIN,
      @client.encode_group_join(cell.join),
      cell.link.token,
    ) {
    Ok(payload) =>
      match @client.decode_group_view(payload) {
        Ok(fresh) => {
          cell.epoch = fresh.epoch
          adopt_view(cell.cursors, fresh, cell.base)
          warn(
            "group extra source: generation moved to \{cell.epoch} for \{cell.group}\n",
          )
          Ok(())
        }
        Err(e) => Err("group extra source \{cell.group}: decode: \{e}")
      }
    Err(e) => Err("group extra source \{cell.group}: join: \{e}")
  }
}

///|
fn group_extra_heartbeat(cell : GroupExtraCell) -> Result[Unit, String] {
  let beat = @client.GroupHeartbeat::{
    group: cell.group,
    member: cell.join.member,
  }
  match
    group_request(
      cell.sc,
      @client.CMD_GROUP_HEARTBEAT,
      @client.encode_group_heartbeat(beat),
      cell.link.token,
    ) {
    Ok(payload) =>
      match @client.decode_group_view(payload) {
        Ok(fresh) => {
          if fresh.epoch != cell.epoch {
            cell.epoch = fresh.epoch
            adopt_view(cell.cursors, fresh, cell.base)
            warn(
              "group extra source: generation moved to \{cell.epoch} for \{cell.group}: \{membership_text(cell.member, fresh.partitions)}\n",
            )
          }
          let stale = commit_cursors(
            cell.sc,
            cell.group,
            cell.member,
            cell.epoch,
            cell.cursors,
            cell.link.token,
          )
          if stale {
            match group_extra_rejoin(cell) {
              Ok(_) => ()
              Err(e) => return Err(e)
            }
          }
          Ok(())
        }
        Err(e) => Err("group extra source \{cell.group}: decode: \{e}")
      }
    Err(e) => Err("group extra source \{cell.group}: heartbeat: \{e}")
  }
}

///|
fn group_extra_pull(
  cell : GroupExtraCell,
) -> Result[@connectors.SourcePull, String] {
  if cell.has_pending {
    return Ok(@connectors.Quiet)
  }
  let now = now_ms()
  if now - cell.last_beat >= 1000L {
    cell.last_beat = now
    match group_extra_heartbeat(cell) {
      Ok(_) => ()
      Err(e) => return Err(e)
    }
  }
  let n = cell.cursors.length()
  let mut tried = 0
  while tried < n {
    let idx = (cell.rr.to_int() + tried) % n
    cell.rr = (idx + 1) % n
    tried = tried + 1
    let cursor = cell.cursors[idx]
    let leader = match
      leader_address(cell.sc, cursor.topic, cursor.partition, cell.link) {
      Ok(addr) => addr
      Err(e) => return Err("group extra source \{cell.group}: \{e}")
    }
    if leader.length() == 0 {
      continue
    }
    let (host, port) = parse_listen_addr(leader)
    let consumer = match
      connect_consumer_transport(host, port, cell.link.token, cell.link.tls) {
      Ok(c) => c
      Err(e) =>
        return Err("group extra source \{cell.group}: connect \{leader}: \{e}")
    }
    match
      consumer.fetch_partition_window(
        cursor.topic,
        cursor.partition,
        cursor.next,
        topic_source_window,
      ) {
      Ok(window) => {
        if window.entries.length() == 0 || window.scan_end <= cursor.next {
          consumer.close()
          continue
        }
        let pulled : Array[@protocol.Record] = []
        for entry in window.entries {
          pulled.push(entry.record)
        }
        consumer.close()
        cell.pending_cursor = Some(cursor)
        cell.pending_next = window.scan_end
        cell.has_pending = true
        return Ok(@connectors.Records(pulled))
      }
      Err(e) => {
        consumer.close()
        return Err(
          "group extra source \{cell.group}: fetch \{cursor.topic}[\{cursor.partition}]: \{e}",
        )
      }
    }
  }
  Ok(@connectors.Quiet)
}

///|
fn confirm_group_extra(cell : GroupExtraCell) -> Unit {
  if !cell.has_pending {
    return
  }
  match cell.pending_cursor {
    Some(cursor) => cursor.next = cell.pending_next
    None => ()
  }
  cell.has_pending = false
  cell.pending_cursor = None
  let stale = commit_cursors(
    cell.sc,
    cell.group,
    cell.member,
    cell.epoch,
    cell.cursors,
    cell.link.token,
  )
  if stale {
    match group_extra_rejoin(cell) {
      Ok(_) => ()
      Err(e) => warn("\{e}\n")
    }
  }
}

///|
fn close_group_extra(cell : GroupExtraCell) -> Unit {
  if cell.has_pending {
    confirm_group_extra(cell)
  }
  let _ = commit_cursors(
    cell.sc,
    cell.group,
    cell.member,
    cell.epoch,
    cell.cursors,
    cell.link.token,
  )
  leave_group(cell.sc, cell.group, cell.member, cell.link.token)
}

///|
fn build_group_extra_feed(
  name : String,
  topic : String,
  group : String,
  pipeline : String,
  plane : RuntimePlane,
) -> Result[SourceFeed, String] {
  let link = plane.link
  let sc = match plane.control {
    Some(sc) => sc
    None =>
      return Err(
        "group extra source \{name} needs a coordinator: pass --control (a group lives on the control plane)",
      )
  }
  let member = "task-\{pipeline}-\{name}-\{runner_pid()}"
  let me = @client.WireGroupMember::{
    id: member,
    address: "task:\{runner_pid()}",
  }
  let join = @client.GroupJoin::{ group, member: me, topics: [topic], }
  let view = match
    group_request(
      sc,
      @client.CMD_GROUP_JOIN,
      @client.encode_group_join(join),
      link.token,
    ) {
    Ok(payload) =>
      match @client.decode_group_view(payload) {
        Ok(view) => view
        Err(e) => return Err("group extra source \{name}: join: \{e}")
      }
    Err(e) => return Err("group extra source \{name}: join: \{e}")
  }
  warn(
    "group extra source: joined \{group} as \{member} at generation \{view.epoch}: \{membership_text(member, view.partitions)}\n",
  )
  let cursors : Array[GroupCursor] = []
  adopt_view(cursors, view, 0L)
  let cell = GroupExtraCell::{
    sc,
    link,
    group,
    member,
    join,
    cursors,
    epoch: view.epoch,
    base: 0L,
    last_beat: now_ms(),
    rr: 0,
    has_pending: false,
    pending_cursor: None,
    pending_next: 0L,
  }
  Ok(SourceFeed::{
    name,
    retryable: true,
    pull: fn() { group_extra_pull(cell) },
    keepalive: fn() { let _ = group_extra_heartbeat(cell) },
    staged: fn() { [] },
    confirm: fn() { confirm_group_extra(cell) },
    close: fn() { close_group_extra(cell) },
  })
}

///|
fn build_cluster_topic_extra_feed(
  name : String,
  topic : String,
  from : String,
  state : StateContext?,
  pipeline : String,
  plane : RuntimePlane,
) -> Result[SourceFeed, String] {
  let sc = match plane.control {
    Some(sc) => sc
    None =>
      return Err(
        "cluster topic extra source \{name} needs a control plane (--control)",
      )
  }
  let link = plane.link
  let leader = match leader_address(sc, topic, 0, link) {
    Ok(addr) => addr
    Err(e) => return Err("topic extra source \{name}: \{e}")
  }
  if leader.length() == 0 {
    return Err(
      "topic extra source \{name}: no data node hosts \{topic} yet — declare the topic and start a data node",
    )
  }
  let from_cursor = match from {
    "beginning" => 0L
    "end" =>
      match watermarks_of(leader, topic, 0, link) {
        Ok((_, leo)) => leo
        Err(e) => return Err("topic extra source \{name}: \{e}")
      }
    _ =>
      if from.has_prefix("offset:") {
        let text = from[7:from.length()].to_owned()
        match (Ok(@string.parse_int(text)) catch { e => Err(e) }) {
          Ok(n) => n.to_int64()
          Err(_) =>
            return Err(
              "topic extra source \{name}: from=\"\{from}\" is not a position",
            )
        }
      } else {
        return Err(
          "topic extra source \{name}: from=\"\{from}\" is not a position",
        )
      }
  }
  let key = extra_cursor_key(pipeline, name)
  let initial = match state {
    Some(ctx) =>
      match ctx.value(key) {
        Some(value) => {
          let text = @utf8.decode_lossy(value[0:value.length()])
          match (Ok(@string.parse_int(text)) catch { e => Err(e) }) {
            Ok(n) => n.to_int64()
            Err(_) =>
              return Err(
                "extra topic source \{name}: saved cursor is not a number",
              )
          }
        }
        None => from_cursor
      }
    None => from_cursor
  }
  let cell = ClusterTopicExtraCell::{
    sc,
    link,
    topic,
    cursor: initial,
    pending: None,
  }
  let pull = fn() {
    if cell.pending is Some(_) {
      return Ok(@connectors.Quiet)
    }
    let leader = match leader_address(cell.sc, cell.topic, 0, cell.link) {
      Ok(addr) => addr
      Err(e) => return Err("topic extra source \{cell.topic}: \{e}")
    }
    if leader.length() == 0 {
      return Err("topic extra source \{cell.topic}: no data node hosts it yet")
    }
    let (host, port) = parse_listen_addr(leader)
    let consumer = match
      connect_consumer_transport_timeout(
        host,
        port,
        cell.link.token,
        cell.link.tls,
        2000,
      ) {
      Ok(c) => c
      Err(e) =>
        return Err("topic extra source \{cell.topic}: connect \{leader}: \{e}")
    }
    let window = match
      consumer.fetch_partition_window(
        cell.topic,
        0,
        cell.cursor,
        topic_source_window,
      ) {
      Ok(window) => window
      Err(e) => {
        consumer.close()
        return Err("topic extra source \{cell.topic}: fetch: \{e}")
      }
    }
    consumer.close()
    if window.entries.length() == 0 || window.scan_end <= cell.cursor {
      return Ok(@connectors.Quiet)
    }
    let pulled : Array[@protocol.Record] = []
    for entry in window.entries {
      pulled.push(entry.record)
    }
    cell.pending = Some(window.scan_end)
    Ok(@connectors.Records(pulled))
  }
  Ok(SourceFeed::{
    name,
    retryable: true,
    pull,
    keepalive: fn() { () },
    staged: fn() {
      let out : Array[@operator.StateEntry] = []
      match cell.pending {
        Some(next) =>
          out.push(@operator.StateEntry::{
            key: @utf8.encode(extra_cursor_key(pipeline, name)),
            value: @utf8.encode(next.to_string()),
          })
        None => ()
      }
      out
    },
    confirm: fn() {
      match cell.pending {
        Some(next) => {
          cell.cursor = next
          cell.pending = None
        }
        None => ()
      }
    },
    close: fn() { () },
  })
}

///|
fn build_extra_feed(
  name : String,
  spec : @spec.SourceSpec,
  state : StateContext?,
  pipeline : String,
  now : Int64,
  plane : RuntimePlane,
) -> Result[SourceFeed, String] {
  match spec {
    TopicSource(topic, from) => {
      if plane.cluster_data {
        return build_cluster_topic_extra_feed(
          name, topic, from, state, pipeline, plane,
        )
      }
      let log = match open_topic_log_shared(plane.data_dir, topic) {
        Ok(log) => log
        Err(e) => return Err("topic source \{topic}: \{e}")
      }
      let key = extra_cursor_key(pipeline, name)
      let initial = match state {
        Some(ctx) =>
          match ctx.value(key) {
            Some(value) => {
              let text = @utf8.decode_lossy(value[0:value.length()])
              match (Ok(@string.parse_int(text)) catch { e => Err(e) }) {
                Ok(n) => n.to_int64()
                Err(_) =>
                  return Err(
                    "extra topic source \{name}: saved cursor is not a number",
                  )
              }
            }
            None =>
              match parse_topic_extra_cursor(from, log) {
                Ok(c) => c
                Err(e) => return Err("extra topic source \{name}: \{e}")
              }
          }
        None =>
          match parse_topic_extra_cursor(from, log) {
            Ok(c) => c
            Err(e) => return Err("extra topic source \{name}: \{e}")
          }
      }
      let cell = TopicExtraCell::{
        log,
        cursor: initial,
        pending: None,
        topic,
        data_dir: plane.data_dir,
      }
      let pull = fn() {
        if cell.pending is Some(_) {
          // one batch at a time: the previous batch has not been committed yet
          return Ok(@connectors.Quiet)
        }
        if cell.cursor >= cell.log.high_watermark() {
          match open_topic_log_shared(cell.data_dir, cell.topic) {
            Ok(log) => cell.log = log
            Err(e) => return Err("topic source \{cell.topic}: \{e}")
          }
        }
        if cell.cursor >= cell.log.high_watermark() {
          return Ok(@connectors.Quiet)
        }
        let entries = match cell.log.read(cell.cursor, topic_source_window) {
          Ok(entries) => entries
          Err(e) => return Err("topic source \{cell.topic}: \{e}")
        }
        if entries.length() == 0 {
          return Ok(@connectors.Quiet)
        }
        let pulled : Array[@protocol.Record] = []
        for entry in entries {
          pulled.push(entry.record)
        }
        cell.pending = Some(entries[entries.length() - 1].offset + 1L)
        Ok(@connectors.Records(pulled))
      }
      Ok(SourceFeed::{
        name,
        retryable: false,
        pull,
        keepalive: fn() { () },
        staged: fn() {
          let out : Array[@operator.StateEntry] = []
          match cell.pending {
            Some(next) =>
              out.push(@operator.StateEntry::{
                key: @utf8.encode(extra_cursor_key(pipeline, name)),
                value: @utf8.encode(next.to_string()),
              })
            None => ()
          }
          out
        },
        confirm: fn() {
          match cell.pending {
            Some(next) => {
              cell.cursor = next
              cell.pending = None
            }
            None => ()
          }
        },
        close: fn() { () },
      })
    }
    GroupSource(topic, group) =>
      build_group_extra_feed(name, topic, group, pipeline, plane)
    _ => {
      let src = match extra_source_of(spec, now) {
        Ok(src) => src
        Err(e) => return Err(e)
      }
      Ok(connector_feed(name, src))
    }
  }
}

///|
fn build_extra_feeds(
  applied : Applied,
  state : StateContext?,
  plane : RuntimePlane,
) -> Result[Array[(String, SourceFeed)], String] {
  let now = @env.now().reinterpret_as_int64()
  let out : Array[(String, SourceFeed)] = []
  for _, pair in applied.spec.sources {
    let (name, spec) = pair
    match build_extra_feed(name, spec, state, applied.pipeline, now, plane) {
      Ok(feed) => out.push((name, feed))
      Err(e) => return Err("source \{name}: \{e}")
    }
  }
  Ok(out)
}

///|
fn stage_extra_entries(
  feeds : Array[(String, SourceFeed)],
) -> Array[@operator.StateEntry] {
  let out : Array[@operator.StateEntry] = []
  for _, pair in feeds {
    let (_, feed) = pair
    for e in (feed.staged)() {
      out.push(e)
    }
  }
  out
}

///|
fn confirm_extra_feeds(feeds : Array[(String, SourceFeed)]) -> Unit {
  for _, pair in feeds {
    let (_, feed) = pair
    (feed.confirm)()
  }
}

///|
fn close_extra_feeds(feeds : Array[(String, SourceFeed)]) -> Unit {
  for _, pair in feeds {
    let (_, feed) = pair
    (feed.close)()
  }
}

///|
/// Pulls every not-yet-exhausted extra feed once and returns this round's
/// right-side records. A retryable failure warns; a non-retryable one fails
/// the run by name (same policy as the connector loop's source errors).
fn pull_extra_rights(
  feeds : Array[(String, SourceFeed)],
  done : Map[String, Bool],
) -> Map[String, Array[@protocol.Record]] {
  let rights : Map[String, Array[@protocol.Record]] = {}
  for _, pair in feeds {
    let (name, feed) = pair
    if !(done.get(name) is Some(true)) {
      match (feed.pull)() {
        Ok(Records(rs)) => if rs.length() > 0 { rights[name] = rs }
        Ok(Quiet) => ()
        Ok(Exhausted) => done[name] = true
        Err(e) =>
          if feed.retryable {
            warn("warning: source \{name}: \{e}; will retry\n")
          } else {
            fail("source \{name}: \{e}")
          }
      }
    }
  }
  rights
}

///|
fn outbox_seq_key(pipeline : String) -> String {
  "__moonflux_host__/outbox/\{pipeline}/seq"
}

///|
fn outbox_sink_key(pipeline : String, seq : Int64, idx : Int32) -> String {
  "__moonflux_host__/outbox/\{pipeline}/batch/\{seq}/\{idx}"
}

///|
fn outbox_idempotency_key(pipeline : String, seq : Int64) -> String {
  "\{pipeline}:\{seq}"
}

///|
/// A graph sink node gets its own idempotency key: two sink nodes may write
/// different branches with the same batch sequence to the same receiver,
/// and a receiver that deduplicates by key must not collapse them.
fn outbox_graph_idempotency_key(
  pipeline : String,
  seq : Int64,
  sink_index : Int32,
) -> String {
  "\{pipeline}:\{seq}:sink-\{sink_index}"
}

///|
/// Flushes one batch to every sink. Progress is per sink for this batch: a
/// sink that already succeeded is never called again while retrying the ones
/// that failed. The returned false only means the run was asked to stop while
/// a sink was still retrying, so the caller must not commit state/progress.
fn BatchDelivery::flush_sinks(
  self : BatchDelivery,
  records : Array[@protocol.Record],
  seq : Int64,
) -> Result[Bool, String] {
  if records.length() == 0 {
    return Ok(true)
  }
  let done : Array[Bool] = []
  if self.outbox_enabled {
    let ctx = match self.state {
      Some(ctx) => ctx
      None => return Err("outbox requires a state topic")
    }
    for i = 0; i < self.sinks.length(); i = i + 1 {
      let key = outbox_sink_key(self.applied.pipeline, seq, i)
      done.push(ctx.value(key) is Some(_))
    }
  } else {
    for _ in self.sinks {
      done.push(false)
    }
  }
  let mut remaining = 0
  for d in done {
    if !d {
      remaining = remaining + 1
    }
  }
  if remaining == 0 {
    return Ok(true)
  }
  let payload : Array[@protocol.Record] = if self.outbox_enabled {
    let key = outbox_idempotency_key(self.applied.pipeline, seq)
    let out : Array[@protocol.Record] = []
    for r in records {
      let hs : Array[(Bytes, Bytes)] = []
      for h in r.headers {
        hs.push(h)
      }
      hs.push((@utf8.encode("moonflux-idempotency-key"), @utf8.encode(key)))
      out.push(@protocol.Record::{
        timestamp: r.timestamp,
        key: r.key,
        value: r.value,
        headers: hs,
      })
    }
    out
  } else {
    records
  }
  while remaining > 0 {
    if cli_term_requested() != 0 {
      return Ok(false)
    }
    for i, sink in self.sinks {
      if done[i] {
        continue
      }
      match (sink.flush)(payload) {
        Ok(_) => {
          if self.sink_retries[i].failures > 0 {
            note_sink_retry_success(i)
          }
          self.sink_retries[i].recovered("sink \{sink.name}")
          if self.outbox_enabled {
            let entry = @operator.StateEntry::{
              key: @utf8.encode(outbox_sink_key(self.applied.pipeline, seq, i)),
              value: b"1",
            }
            match commit_state(self.state, [entry], None) {
              Ok(_) => ()
              Err(e) => return Err("outbox: \{e}")
            }
          }
          done[i] = true
          remaining = remaining - 1
        }
        Err(e) => {
          note_sink_retry(i)
          self.sink_retries[i].wait("sink \{sink.name}", e, self.liveness)
        }
      }
    }
  }
  Ok(true)
}

///|
/// Flushes one graph batch: each sink node gets its own records (the union
/// of records routed to it), so a graph sink is not forced to share one
/// payload with every other sink. Outbox progress is per sink node, with a
/// per-sink idempotency key; a sink that already succeeded is not called
/// again while retrying the others. At-least-once, per-branch, non-atomic.
/// One end-of-batch drop report for graph routing. Drops are expected for
/// first-match/all edges whose conditions did not select a record; the report
/// names the routing node(s) so an operator can tell which edge set is wrong.

///|
/// Builds the graph DLQ payloads for one batch: transform dead letters plus
/// (when on_no_match=dead_letter) records that matched no outgoing edge. Both
/// go to spec.dead_letter.topic in deterministic order.
fn graph_dlq_records(
  applied : Applied,
  batch : GraphAppliedBatch,
) -> Array[@protocol.Record] {
  let out : Array[@protocol.Record] = []
  for r in batch.dead_letters {
    out.push(r)
  }
  for d in batch.dropped_records {
    out.push(
      @transform.graph_route_dead_letter_record(
        applied.pipeline,
        d.node_id,
        d.node_scope,
        d.node_index,
        "record matched no outgoing edge",
        d.record,
      ),
    )
  }
  out
}

///|
fn warn_graph_dropped(batch : GraphAppliedBatch) -> Unit {
  if batch.dropped > 0L {
    let detail : Array[String] = []
    for item in batch.dropped_by_node {
      let (_, node, count) = item
      detail.push("\{node}=\{count}")
    }
    if detail.length() > 0 {
      warn(
        "graph: dropped \{batch.dropped} record(s) with no matching edge (nodes: \{detail.join(", ")})\n",
      )
    } else {
      warn("graph: dropped \{batch.dropped} record(s) with no matching edge\n")
    }
  }
}

///|
/// Reports barrier merge buffers still held when the input is exhausted.
/// Pending records were not emitted and stay in the state topic for a later
/// run; the warning makes that visible instead of looking like a clean end.
fn warn_graph_barrier_pending(batch : GraphAppliedBatch, finish : Bool) -> Unit {
  if !finish || batch.barrier_pending.length() == 0 {
    return
  }
  let mut total_keys = 0L
  let mut total_records = 0L
  let detail : Array[String] = []
  for item in batch.barrier_pending {
    let (_, node, keys, records) = item
    total_keys += keys
    total_records += records
    detail.push("\{node}=\{records}/\{keys}")
  }
  warn(
    "graph: barrier merge pending \{total_records} record(s) in \{total_keys} key(s) at finish (nodes: \{detail.join(", ")})\n",
  )
}

///|
fn BatchDelivery::flush_graph_sinks(
  self : BatchDelivery,
  sink_records : Array[Array[@protocol.Record]],
  seq : Int64,
) -> Result[Bool, String] {
  if sink_records.length() != self.sinks.length() {
    return Err(
      "graph sink count \{sink_records.length()} does not match the run's \{self.sinks.length()} sink(s)",
    )
  }
  let done : Array[Bool] = []
  let mut remaining = 0
  for i, records in sink_records {
    let mut finished = records.length() == 0
    if !finished && self.outbox_enabled {
      match self.state {
        None => return Err("outbox requires a state topic")
        Some(ctx) =>
          if ctx.value(outbox_sink_key(self.applied.pipeline, seq, i))
            is Some(_) {
            finished = true
          }
      }
    }
    done.push(finished)
    if !finished {
      remaining = remaining + 1
    }
  }
  if remaining == 0 {
    return Ok(true)
  }
  let payloads : Array[Array[@protocol.Record]] = []
  for i, records in sink_records {
    if self.outbox_enabled {
      let key = outbox_graph_idempotency_key(self.applied.pipeline, seq, i)
      let out : Array[@protocol.Record] = []
      for r in records {
        let headers : Array[(Bytes, Bytes)] = []
        for header in r.headers {
          headers.push(header)
        }
        headers.push(
          (@utf8.encode("moonflux-idempotency-key"), @utf8.encode(key)),
        )
        out.push(@protocol.Record::{
          timestamp: r.timestamp,
          key: r.key,
          value: r.value,
          headers,
        })
      }
      payloads.push(out)
    } else {
      payloads.push(records)
    }
  }
  while remaining > 0 {
    if cli_term_requested() != 0 {
      return Ok(false)
    }
    for i, sink in self.sinks {
      if done[i] {
        continue
      }
      match (sink.flush)(payloads[i]) {
        Ok(_) => {
          if self.sink_retries[i].failures > 0 {
            note_sink_retry_success(i)
          }
          self.sink_retries[i].recovered("sink \{sink.name}")
          if self.outbox_enabled {
            let entry = @operator.StateEntry::{
              key: @utf8.encode(outbox_sink_key(self.applied.pipeline, seq, i)),
              value: b"1",
            }
            match commit_state(self.state, [entry], None) {
              Ok(_) => ()
              Err(e) => return Err("outbox: \{e}")
            }
          }
          done[i] = true
          remaining = remaining - 1
        }
        Err(e) => {
          note_sink_retry(i)
          self.sink_retries[i].wait("sink \{sink.name}", e, self.liveness)
        }
      }
    }
  }
  Ok(true)
}

///|
/// Batch delivery is one place for the whole order that used to be copied into
/// every source loop: apply the chain, write dead letters, flush the sink (stop
/// aware), stage feed cursors, commit state, then confirm the feeds.
priv struct BatchDelivery {
  chain : Array[CompiledNode]
  state : StateContext?
  applied : Applied
  sinks : Array[@connectors.Sink]
  plane : RuntimePlane
  /// Execution engine for the transform chain: "auto" (columnar when the
  /// chain and data fit the documented subset, row otherwise), "row" (force
  /// the row engine), or "columnar" (require the columnar engine). Parsed
  /// once from `pipeline run --engine`.
  engine : String
  mut stream_planned : Bool
  mut stream_plan : @columnar_batch.StreamPlan?
  mut graph_stream_planned : Bool
  mut graph_stream_plan : @columnar_batch.GraphStreamPlan?
  sink_retries : Array[RetryState]
  mut last_activity_ms : Int64
  outbox_enabled : Bool
  mut batch_seq : Int64
  /// Structured per-batch telemetry (stderr, JSON lines) when
  /// MOONFLUX_TELEMETRY is set: counters for records in/out, dead letters
  /// and batches. Off by default so data-flow logs stay quiet; stdout is
  /// never touched because it carries records for stdout sinks.
  telemetry : Bool
  mut batches_total : Int64
  mut records_in_total : Int64
  mut records_out_total : Int64
  mut dead_letters_total : Int64
  mut dropped_total : Int64
  /// The last host idle watermark (epoch ms) this delivery injected, 0 when
  /// none. Report-only telemetry; the kernel and guests still never read a
  /// clock (the host does, as the watermark policy allows).
  mut last_watermark_ms : Int64
  /// Running maximum event time seen on the primary source (A0). None until
  /// the first record; the host watermark is this value minus the configured
  /// out-of-orderness, never a clock reading.
  mut event_time_max_ms : Int64?
  /// Highest watermark (event-time or idle) actually committed. None until the
  /// first watermark. Keeping both channels under one high-water mark makes
  /// their interleaving monotonic without reading a clock on the event path.
  mut last_emitted_watermark_ms : Int64?
  /// For a file-offset source: where the last complete line ended in this
  /// pull. Written by the source closure and committed with the cursor after
  /// the sinks flush. None for other sources.
  mut source_cursor_end : Ref[Int64]?
  /// What keeps this run's liveness up while an exterior call is retrying:
  /// the run-table heartbeat, the source group's member heartbeat, and the
  /// extra group feeds' heartbeats. Set by the loop that owns those identities;
  /// None for a local one-shot run with nobody watching.
  mut liveness : (() -> Unit)?
}

///|
fn BatchDelivery::new(
  chain : Array[CompiledNode],
  state : StateContext?,
  applied : Applied,
  sinks : Array[@connectors.Sink],
  plane : RuntimePlane,
  engine : String,
) -> BatchDelivery {
  let retries : Array[RetryState] = []
  for _ in sinks {
    retries.push(RetryState::new())
  }
  let mut seq = 0L
  if applied.spec.outbox {
    match state {
      Some(ctx) =>
        match ctx.value(outbox_seq_key(applied.pipeline)) {
          Some(value) => {
            let text = @utf8.decode_lossy(value[0:value.length()])
            match (Ok(@string.parse_int(text)) catch { e => Err(e) }) {
              Ok(n) => seq = n.to_int64()
              Err(_) => fail("outbox: saved batch sequence is not a number")
            }
          }
          None => ()
        }
      None => ()
    }
  }
  BatchDelivery::{
    chain,
    state,
    applied,
    sinks,
    plane,
    engine,
    stream_planned: false,
    stream_plan: None,
    graph_stream_planned: false,
    graph_stream_plan: None,
    sink_retries: retries,
    last_activity_ms: now_ms(),
    outbox_enabled: applied.spec.outbox,
    batch_seq: seq,
    telemetry: @env.get_env_var("MOONFLUX_TELEMETRY") is Some(_),
    batches_total: 0L,
    records_in_total: 0L,
    records_out_total: 0L,
    dead_letters_total: 0L,
    dropped_total: 0L,
    last_watermark_ms: 0L,
    event_time_max_ms: None,
    last_emitted_watermark_ms: None,
    liveness: None,
    source_cursor_end: None,
  }
}

///|
/// Wall-clock timing is report-only, but alerts on `apply_ms` and the metrics
/// endpoint both need a real value. Read the clock only when one of those
/// consumers (or the telemetry line itself) is on.
fn BatchDelivery::timed(self : BatchDelivery) -> Bool {
  self.telemetry ||
  pipeline_metrics_surface.metrics is Some(_) ||
  pipeline_alerts_active() ||
  pipeline_trace_enabled()
}

///|
/// Emits one structured `pipeline_batch` line on stderr (never stdout: stdout
/// is the data stream for stdout sinks) and advances the process-lifetime
/// counters. One line per delivered batch is intentional for pipelines that
/// retry forever — it makes the stalled batch visible while it is stalled.
fn BatchDelivery::record_telemetry(
  self : BatchDelivery,
  records_in : Int64,
  records_out : Int64,
  dead_letters : Int64,
  dropped : Int64,
  apply_ms : Int64,
  node_ms : Array[Int64],
  graph : GraphBatchTelemetry?,
) -> Unit {
  self.batches_total += 1L
  self.records_in_total += records_in
  self.records_out_total += records_out
  self.dead_letters_total += dead_letters
  self.dropped_total += dropped
  let metrics_on = pipeline_metrics_surface.metrics is Some(_)
  let need_state = self.telemetry || metrics_on || pipeline_alerts_active()
  let (state_keys, state_bytes) = if need_state {
    match self.state {
      Some(ctx) => (ctx.key_count(), ctx.byte_size())
      None => (0, 0L)
    }
  } else {
    (0, 0L)
  }
  let watermark_idle = match self.applied.spec.watermark_idle_ms {
    Some(ms) => ms
    None => 0L
  }
  pipeline_metric_state.batches_total = pipeline_metric_state.batches_total + 1L
  pipeline_metric_state.records_in_total += records_in
  pipeline_metric_state.records_out_total += records_out
  pipeline_metric_state.dead_letters_total += dead_letters
  pipeline_metric_state.dropped_total = pipeline_metric_state.dropped_total +
    dropped
  pipeline_metric_state.last_apply_ms = apply_ms
  pipeline_metric_state.last_node_ms = node_ms.copy()
  pipeline_metric_state.node_count = self.chain.length()
  pipeline_metric_state.state_keys = state_keys
  pipeline_metric_state.state_bytes = state_bytes
  pipeline_metric_state.last_watermark_ms = self.last_watermark_ms
  pipeline_metric_state.watermark_idle_ms = watermark_idle
  pipeline_metric_state.batch_seq = self.batch_seq
  pipeline_metric_state.outbox = self.outbox_enabled
  if metrics_on {
    match pipeline_metrics_surface.metrics {
      Some(metrics) => {
        metrics.inc_by("moonflux_pipeline_batches_total", 1L)
        metrics.inc_by("moonflux_pipeline_records_in_total", records_in)
        metrics.inc_by("moonflux_pipeline_records_out_total", records_out)
        metrics.inc_by("moonflux_pipeline_dead_letters_total", dead_letters)
        metrics.inc_by("moonflux_pipeline_dropped_total", dropped)
        match graph {
          Some(g) => {
            for item in g.dropped_by_node {
              let (idx, _, count) = item
              metrics.inc_by(
                "moonflux_pipeline_graph_node_dropped_total{node=\"\{idx}\"}",
                count,
              )
            }
            for i, count in g.edge_matches {
              metrics.inc_by(
                "moonflux_pipeline_graph_edge_matched_total{edge=\"\{i}\"}",
                count,
              )
            }
            for i, count in g.edge_rejections {
              metrics.inc_by(
                "moonflux_pipeline_graph_edge_rejected_total{edge=\"\{i}\"}",
                count,
              )
            }
            for i, count in g.edge_drops {
              metrics.inc_by(
                "moonflux_pipeline_graph_edge_dropped_total{edge=\"\{i}\"}",
                count,
              )
            }
          }
          None => ()
        }
      }
      None => ()
    }
  }
  if self.telemetry {
    let node_json = StringBuilder::new()
    node_json.write_string("[")
    for i, ms in node_ms {
      if i > 0 {
        node_json.write_string(",")
      }
      node_json.write_string(ms.to_string())
    }
    node_json.write_string("]")
    let graph_json = match graph {
      Some(g) => {
        let sb = StringBuilder::new()
        sb.write_string(",\"dropped_by_node\":[")
        for i, item in g.dropped_by_node {
          let (idx, node, count) = item
          if i > 0 {
            sb.write_string(",")
          }
          sb.write_string("{\"node\":")
          sb.write_string(Json::string(node).stringify())
          sb.write_string(",\"index\":\{idx},\"count\":\{count}}")
        }
        sb.write_string("],\"edge_matches\":[")
        for i, count in g.edge_matches {
          if i > 0 {
            sb.write_string(",")
          }
          sb.write_string(count.to_string())
        }
        sb.write_string("],\"edge_rejections\":[")
        for i, count in g.edge_rejections {
          if i > 0 {
            sb.write_string(",")
          }
          sb.write_string(count.to_string())
        }
        sb.write_string("],\"edge_drops\":[")
        for i, count in g.edge_drops {
          if i > 0 {
            sb.write_string(",")
          }
          sb.write_string(count.to_string())
        }
        sb.write_string("],\"barrier_pending\":[")
        for i, item in g.barrier_pending {
          let (idx, node, keys, records) = item
          if i > 0 {
            sb.write_string(",")
          }
          sb.write_string("{\"node\":")
          sb.write_string(Json::string(node).stringify())
          sb.write_string(
            ",\"index\":\{idx},\"keys\":\{keys},\"records\":\{records}}",
          )
        }
        sb.write_string("]")
        sb.to_string()
      }
      None => ""
    }
    warn(
      "{\"event\":\"pipeline_batch\",\"pipeline\":\"\{self.applied.pipeline}\",\"batch_seq\":\{self.batch_seq},\"records_in\":\{records_in},\"records_out\":\{records_out},\"dead_letters\":\{dead_letters},\"dropped\":\{dropped},\"batches_total\":\{self.batches_total},\"records_in_total\":\{self.records_in_total},\"records_out_total\":\{self.records_out_total},\"dead_letters_total\":\{self.dead_letters_total},\"dropped_total\":\{self.dropped_total},\"outbox\":\{if self.outbox_enabled { "true" } else { "false" }},\"apply_ms\":\{apply_ms},\"node_ms\":\{node_json.to_string()},\"node_count\":\{self.chain.length()},\"state_keys\":\{state_keys},\"state_bytes\":\{state_bytes},\"watermark_ms\":\{self.last_watermark_ms},\"watermark_idle_ms\":\{watermark_idle}\{graph_json}}\n",
    )
  }
  pipeline_alerts_observe(self.applied.pipeline, AlertValues::{
    records_in,
    records_out,
    dead_letters,
    batches_total: self.batches_total,
    records_in_total: self.records_in_total,
    records_out_total: self.records_out_total,
    dead_letters_total: self.dead_letters_total,
    apply_ms,
    node_count: self.chain.length().to_int64(),
    state_keys: state_keys.to_int64(),
    state_bytes,
    watermark_ms: self.last_watermark_ms,
    watermark_idle_ms: watermark_idle,
    batch_seq: self.batch_seq,
  })
}

///|
/// Adds the end-of-batch outbox cleanup and sequence advance to the state
/// batch that is committed with the operator state/progress.
fn BatchDelivery::stage_outbox_end(
  self : BatchDelivery,
  staged : Array[@operator.StateEntry],
  seq : Int64,
) -> Unit {
  if !self.outbox_enabled {
    return
  }
  for i = 0; i < self.sinks.length(); i = i + 1 {
    staged.push(@operator.StateEntry::{
      key: @utf8.encode(outbox_sink_key(self.applied.pipeline, seq, i)),
      value: b"",
    })
  }
  staged.push(@operator.StateEntry::{
    key: @utf8.encode(outbox_seq_key(self.applied.pipeline)),
    value: @utf8.encode((seq + 1L).to_string()),
  })
}

///|
/// Writes a batch's dead-letter records using the plane's topic writer. Phase 0
/// keeps the local writer; cluster writing lands with the RuntimePlane writer
/// abstraction.
fn RuntimePlane::write_dead_letters(
  self : RuntimePlane,
  topic : String,
  records : Array[@protocol.Record],
) -> Result[Unit, String] {
  if self.cluster_data {
    let sc = match self.control {
      Some(sc) => sc
      None =>
        return Err(
          "dead-letter writing in cluster-data mode needs a control plane",
        )
    }
    match append_to_cluster(sc, topic, records, self.link) {
      Ok(_) => Ok(())
      Err(e) => Err("dead-letter topic \{topic}: \{e}")
    }
  } else {
    write_dead_letters(self.data_dir, topic, records)
  }
}

///|
/// Advances the task-scoped cursor after a successful sink flush and state
/// commit. The new value is the maximum of the declared field over this
/// batch's SOURCE records (not the sink output), and it never moves backwards.
/// A missing field or mixed types is refused by name: the batch has been
/// delivered, so the next run repeats it (at-least-once) rather than losing
/// progress silently.
fn BatchDelivery::advance_cursors(
  self : BatchDelivery,
  pulled : Array[@protocol.Record],
) -> Result[Unit, String] {
  match cursor_spec_of(self.applied.spec, "source") {
    None => Ok(())
    Some(cfg) =>
      if cfg.mode == "offset" {
        match self.source_cursor_end {
          None => Ok(())
          Some(end_ref) => {
            let new_value = end_ref.val.to_string()
            let current = match
              load_cursor(
                self.plane.data_dir,
                self.applied.pipeline,
                "source",
                "0",
              ) {
              Ok(v) if v.length() == 0 => "0"
              Ok(v) => v
              Err(e) => return Err(e)
            }
            if new_value != current && cursor_is_greater(new_value, current) {
              save_cursor(
                self.plane.data_dir,
                self.applied.pipeline,
                "source",
                new_value,
              )
            } else {
              Ok(())
            }
          }
        }
      } else if cfg.mode != "field" {
        // unknown mode was already refused at spec parse time
        Ok(())
      } else {
        match cursor_max_field(pulled, cfg.field) {
          Err(e) => Err(e)
          Ok(None) => Ok(())
          Ok(Some(new_value)) => {
            let current = match
              load_cursor(
                self.plane.data_dir,
                self.applied.pipeline,
                "source",
                cfg.initial,
              ) {
              Ok(v) => v
              Err(e) => return Err(e)
            }
            if cursor_is_greater(new_value, current) {
              save_cursor(
                self.plane.data_dir,
                self.applied.pipeline,
                "source",
                new_value,
              )
            } else {
              Ok(())
            }
          }
        }
      }
  }
}

///|
/// Plans the columnar streaming path lazily: once per run, not once per
/// batch. `Ok(None)` means the chain is outside the columnar subset and the
/// row engine should run it (auto mode); an explicit `--engine columnar` run
/// turns the refusal into the run's error.
fn BatchDelivery::columnar_plan(
  self : BatchDelivery,
) -> Result[@columnar_batch.StreamPlan?, String] {
  if self.engine == "row" {
    return Ok(None)
  }
  if self.stream_planned {
    return Ok(self.stream_plan)
  }
  match @columnar_batch.plan_stream(self.applied.spec) {
    Ok(plan) => {
      self.stream_plan = Some(plan)
      self.stream_planned = true
      Ok(Some(plan))
    }
    Err(e) =>
      if self.engine == "columnar" {
        Err("engine columnar: \{e}")
      } else {
        self.stream_plan = None
        self.stream_planned = true
        Ok(None)
      }
  }
}

///|
/// Tries the columnar streaming chain for one batch. Before state staging this
/// function is side-effect free: any plan or runtime refusal returns `Ok(None)`
/// in auto mode, and the caller re-runs the batch on the row engine (the
/// semantic authority). Once the columnar chain succeeds, the returned state
/// updates are staged in the row engine's order; a staging failure is returned
/// (never silently fallen back) because the host view may already have changed.
fn BatchDelivery::try_columnar_batch(
  self : BatchDelivery,
  pulled : Array[@protocol.Record],
  timed : Bool,
) -> Result[AppliedBatch?, String] {
  let plan = match self.columnar_plan() {
    Ok(Some(plan)) => plan
    Ok(None) => return Ok(None)
    Err(e) => return Err(e)
  }
  let ctx = match self.state {
    Some(ctx) => ctx
    None =>
      if self.engine == "columnar" {
        return Err(
          "engine columnar: columnar streaming stateful chain needs a state topic",
        )
      } else {
        return Ok(None)
      }
  }
  let scope = state_scope_of(self.applied)
  let env = @columnar_batch.StreamEnv::{
    load_state: fn(node_idx, keys) {
      Ok(ctx.entries_for_scoped(keys, op_state_prefix(scope, node_idx)))
    },
    op_batch_records: op_batch_records(),
  }
  let sb = match @columnar_batch.run_stream(plan, pulled, env, timed) {
    Ok(sb) => sb
    Err(e) =>
      if self.engine == "columnar" {
        return Err("engine columnar: \{e}")
      } else {
        return Ok(None)
      }
  }
  let staged : Array[@operator.StateEntry] = []
  for u in sb.state_updates {
    match ctx.stage_scoped(u.entries, op_state_prefix(scope, u.node_index)) {
      Ok(entries) =>
        for e in entries {
          staged.push(e)
        }
      Err(e) => return Err(e)
    }
  }
  Ok(
    Some(AppliedBatch::{
      records: sb.records,
      staged,
      dead_letters: [],
      node_ms: sb.node_ms,
    }),
  )
}

///|
/// Plans the columnar graph path lazily (once per run). `Ok(None)` means the
/// graph is outside the columnar subset and the row graph runtime should run
/// it (auto mode); an explicit `--engine columnar` run reports the refusal.
fn BatchDelivery::columnar_graph_plan(
  self : BatchDelivery,
) -> Result[@columnar_batch.GraphStreamPlan?, String] {
  if self.engine == "row" {
    return Ok(None)
  }
  if self.graph_stream_planned {
    return Ok(self.graph_stream_plan)
  }
  let graph = match self.applied.graph {
    Some(graph) => graph
    None => {
      self.graph_stream_planned = true
      return Ok(None)
    }
  }
  match @columnar_batch.plan_graph_stream(self.applied.spec, graph) {
    Ok(plan) => {
      self.graph_stream_plan = Some(plan)
      self.graph_stream_planned = true
      Ok(Some(plan))
    }
    Err(e) =>
      if self.engine == "columnar" {
        Err("engine columnar: \{e}")
      } else {
        self.graph_stream_plan = None
        self.graph_stream_planned = true
        Ok(None)
      }
  }
}

///|
/// Reads one stateful graph node's rows under its per-node namespace. The
/// row graph runtime uses `{base_scope}/dag/{node_id}` as the state scope and
/// chain index 0, so the columnar plan's node index maps to the same rows.
fn graph_columnar_load_state(
  state : StateContext?,
  scopes : Array[String],
  node_idx : Int32,
  keys : Array[String],
) -> Result[Array[@operator.StateEntry], String] {
  match state {
    None => Err("columnar graph stateful node needs a state topic")
    Some(ctx) =>
      if node_idx < 0 || node_idx >= scopes.length() {
        Err("columnar graph state lookup for an unknown graph node")
      } else if scopes[node_idx].length() == 0 {
        Err("columnar graph state lookup for a non-transform graph node")
      } else {
        Ok(ctx.entries_for_scoped(keys, op_state_prefix(scopes[node_idx], 0)))
      }
  }
}

///|
/// Tries the columnar graph executor for one data batch. Auto mode runs the
/// whole graph on the columnar path only when it succeeds; any refusal or
/// runtime error returns `Ok(None)` before any state is staged, so the caller
/// re-runs the same batch on the row graph runtime (the semantic authority).
/// The EOF/finish control batch and empty watermark ticks stay on the row
/// engine; stateful staging happens only after a successful columnar run and
/// a staging error is returned rather than silently falling back.
fn BatchDelivery::try_columnar_graph_batch(
  self : BatchDelivery,
  pulled : Array[@protocol.Record],
  finish : Bool,
  timed : Bool,
) -> Result[GraphAppliedBatch?, String] {
  if finish || pulled.length() == 0 {
    return Ok(None)
  }
  let plan = match self.columnar_graph_plan() {
    Ok(Some(plan)) => plan
    Ok(None) => return Ok(None)
    Err(e) => return Err(e)
  }
  let scopes : Array[String] = match self.applied.graph_runtime {
    Some(runtime) => runtime.lanes[0].scopes
    None => []
  }
  let state_for_env = self.state
  let scopes_for_env = scopes
  let env = @columnar_batch.StreamEnv::{
    load_state: fn(node_idx, keys) {
      graph_columnar_load_state(state_for_env, scopes_for_env, node_idx, keys)
    },
    op_batch_records: op_batch_records(),
  }
  let gb = match @columnar_batch.run_graph_stream(plan, pulled, env, timed) {
    Ok(gb) => gb
    Err(e) =>
      if self.engine == "columnar" {
        return Err("engine columnar: \{e}")
      } else {
        return Ok(None)
      }
  }
  let staged : Array[@operator.StateEntry] = []
  if gb.state_updates.length() > 0 {
    let ctx = match self.state {
      Some(ctx) => ctx
      None =>
        if self.engine == "columnar" {
          return Err(
            "engine columnar: columnar graph stateful node needs a state topic",
          )
        } else {
          return Ok(None)
        }
    }
    for update in gb.state_updates {
      if update.node_index < 0 ||
        update.node_index >= scopes.length() ||
        scopes[update.node_index].length() == 0 {
        return Err("columnar graph state update for an unknown graph node")
      }
      match
        ctx.stage_scoped(
          update.entries,
          op_state_prefix(scopes[update.node_index], 0),
        ) {
        Ok(entries) =>
          for entry in entries {
            staged.push(entry)
          }
        Err(e) => return Err(e)
      }
    }
  }
  Ok(
    Some(GraphAppliedBatch::{
      sink_records: gb.sink_records,
      staged,
      dead_letters: [],
      node_ms: gb.node_ms,
      dropped: gb.dropped,
      dropped_by_node: gb.dropped_by_node,
      dropped_records: [],
      edge_matches: gb.edge_matches,
      edge_rejections: gb.edge_rejections,
      edge_drops: gb.edge_drops,
      barrier_pending: [],
    }),
  )
}

///|
/// Computes the next event-time watermark without committing it. The returned
/// `(new_max, watermark)` is applied only after the batch's sinks flush and
/// its state commits; a failed delivery must not advance the host's event-time
/// progress (otherwise a retry would lose the watermark that expires state).
fn BatchDelivery::event_time_progress(
  self : BatchDelivery,
  pulled : Array[@protocol.Record],
) -> Result[(Int64?, Int64?), String] {
  let cfg = match self.applied.spec.watermark_event_time {
    Some(cfg) => cfg
    None => return Ok((None, None))
  }
  let batch_max = match batch_max_event_time(pulled, cfg.field, cfg.format) {
    Ok(max) => max
    Err(e) => return Err(e)
  }
  let new_max : Int64? = match (self.event_time_max_ms, batch_max) {
    (None, None) => None
    (Some(seen), None) => Some(seen)
    (None, Some(batch)) => Some(batch)
    (Some(seen), Some(batch)) => Some(if batch > seen { batch } else { seen })
  }
  let watermark : Int64? = match new_max {
    None => None
    Some(max) => {
      let candidate = max - cfg.max_out_of_orderness_ms
      match self.last_emitted_watermark_ms {
        None => Some(candidate)
        Some(last) => if candidate > last { Some(candidate) } else { None }
      }
    }
  }
  Ok((new_max, watermark))
}

///|
/// Applies one batch with the run's selected engine. Columnar refusal in auto
/// mode falls back to the row engine; an explicit columnar run reports the
/// refusal instead of silently changing the execution path.
fn BatchDelivery::apply_batch(
  self : BatchDelivery,
  pulled : Array[@protocol.Record],
  rights : Map[String, Array[@protocol.Record]],
  finish : Bool,
  timed : Bool,
  watermark : Int64?,
) -> Result[AppliedBatch, String] {
  match self.try_columnar_batch(pulled, timed) {
    Ok(Some(batch)) => Ok(batch)
    Ok(None) =>
      apply_nodes_watermark(
        self.chain,
        pulled,
        self.state,
        Some(rights),
        finish,
        self.applied.pipeline,
        state_scope_of(self.applied),
        watermark,
        finish && self.applied.spec.watermark_eof_flush,
        timed,
      )
    Err(e) => Err(e)
  }
}

///|
/// Applies one batch through the graph runtime. Columnar is refused for
/// graphs at startup (and auto never selects it here), so this is always
/// the row path; branch state is scoped inside GraphRuntime.
fn BatchDelivery::apply_graph_batch(
  self : BatchDelivery,
  pulled : Array[@protocol.Record],
  rights : Map[String, Array[@protocol.Record]],
  finish : Bool,
  timed : Bool,
  watermark : Int64?,
) -> Result[GraphAppliedBatch, String] {
  match self.applied.graph_runtime {
    None => Err("internal: graph batch without a graph runtime")
    Some(runtime) =>
      match self.try_columnar_graph_batch(pulled, finish, timed) {
        Ok(Some(batch)) => Ok(batch)
        Ok(None) =>
          runtime.apply(pulled, rights, finish, timed, watermark, self.state)
        Err(e) => Err(e)
      }
  }
}

///|
/// Delivers one graph batch: route/apply every branch, flush each sink node
/// with its own records, then commit all staged branch state and progress.
/// At-least-once and non-atomic across branches; a terminal stop while a
/// sink is retrying returns Ok(false) and commits nothing.
fn BatchDelivery::deliver_graph(
  self : BatchDelivery,
  pulled : Array[@protocol.Record],
  rights : Map[String, Array[@protocol.Record]],
  feeds : Array[(String, SourceFeed)],
  progress : Int64?,
  finish : Bool,
) -> Result[Bool, String] {
  pipeline_metric_state.inflight_batches = 1L
  pipeline_metric_state.inflight_records = pulled.length().to_int64()
  pipeline_metric_state.pulled_records_total += pulled.length().to_int64()
  match pipeline_metrics_surface.metrics {
    Some(metrics) =>
      metrics.inc_by(
        "moonflux_pipeline_pulled_records_total",
        pulled.length().to_int64(),
      )
    None => ()
  }
  let (event_time_max, event_watermark) = match
    self.event_time_progress(pulled) {
    Ok(progress) => progress
    Err(e) => return Err("watermark: \{e}")
  }
  let timed = self.timed()
  let apply_started = if timed { now_ms() } else { 0L }
  let batch = match
    self.apply_graph_batch(pulled, rights, finish, timed, event_watermark) {
    Ok(batch) => batch
    Err(e) => return Err("transform: \{e}")
  }
  let apply_ms = if timed { now_ms() - apply_started } else { 0L }
  let dlq_records = graph_dlq_records(self.applied, batch)
  let dead_letter_count = dlq_records.length().to_int64()
  if dlq_records.length() > 0 {
    let dlq = match self.applied.spec.dead_letter {
      Some(topic) => topic
      None =>
        return Err("internal: dead-letter records without spec.dead_letter")
    }
    match self.plane.write_dead_letters(dlq, dlq_records) {
      Ok(_) => ()
      Err(e) => return Err("dead_letter: \{e}")
    }
  }
  let mut total_out = 0L
  let mut has_records = false
  for records in batch.sink_records {
    total_out += records.length().to_int64()
    if records.length() > 0 {
      has_records = true
    }
  }
  let seq = self.batch_seq
  if has_records {
    match self.flush_graph_sinks(batch.sink_records, seq) {
      Ok(true) => ()
      Ok(false) => return Ok(false)
      Err(e) => return Err(e)
    }
  }
  for e in stage_extra_entries(feeds) {
    batch.staged.push(e)
  }
  self.stage_outbox_end(batch.staged, seq)
  match commit_state(self.state, batch.staged, progress) {
    Ok(_) => ()
    Err(e) => return Err("state: \{e}")
  }
  match self.advance_cursors(pulled) {
    Ok(_) => ()
    Err(e) => return Err(e)
  }
  self.batch_seq = seq + 1L
  pipeline_metric_state.inflight_batches = 0L
  pipeline_metric_state.inflight_records = 0L
  self.event_time_max_ms = event_time_max
  match event_watermark {
    Some(wm) => {
      self.last_emitted_watermark_ms = Some(wm)
      self.last_watermark_ms = wm
    }
    None => ()
  }
  warn_graph_dropped(batch)
  warn_graph_barrier_pending(batch, finish)
  self.record_telemetry(
    pulled.length().to_int64(),
    total_out,
    dead_letter_count,
    batch.dropped,
    apply_ms,
    batch.node_ms,
    Some(GraphBatchTelemetry::{
      dropped_by_node: batch.dropped_by_node,
      edge_matches: batch.edge_matches,
      edge_rejections: batch.edge_rejections,
      edge_drops: batch.edge_drops,
      barrier_pending: batch.barrier_pending,
    }),
  )
  Ok(true)
}

///|
/// Delivers one batch and commits its progress. `Ok(true)` means the batch was
/// applied and committed; `Ok(false)` means the run was stopped while retrying
/// the sink, so the caller must not advance any cursor.
fn BatchDelivery::deliver(
  self : BatchDelivery,
  pulled : Array[@protocol.Record],
  rights : Map[String, Array[@protocol.Record]],
  feeds : Array[(String, SourceFeed)],
  progress : Int64?,
  finish : Bool,
) -> Result[Bool, String] {
  if self.applied.graph_runtime is Some(_) {
    return self.deliver_graph(pulled, rights, feeds, progress, finish)
  }
  // The single delivery slot is now occupied. Nothing else is pulled from any
  // source until this batch's sink flush and commit finish (or the run stops),
  // so a blocked sink propagates back to the source with no queue in between.
  pipeline_metric_state.inflight_batches = 1L
  pipeline_metric_state.inflight_records = pulled.length().to_int64()
  pipeline_metric_state.pulled_records_total += pulled.length().to_int64()
  match pipeline_metrics_surface.metrics {
    Some(metrics) =>
      metrics.inc_by(
        "moonflux_pipeline_pulled_records_total",
        pulled.length().to_int64(),
      )
    None => ()
  }
  let (event_time_max, event_watermark) = match
    self.event_time_progress(pulled) {
    Ok(progress) => progress
    Err(e) => return Err("watermark: \{e}")
  }
  let timed = self.timed()
  let apply_started = if timed { now_ms() } else { 0L }
  let batch = match
    self.apply_batch(pulled, rights, finish, timed, event_watermark) {
    Ok(batch) => batch
    Err(e) => return Err("transform: \{e}")
  }
  let apply_ms = if timed { now_ms() - apply_started } else { 0L }
  if batch.dead_letters.length() > 0 {
    let dlq = match self.applied.spec.dead_letter {
      Some(topic) => topic
      None =>
        return Err("internal: dead-letter records without spec.dead_letter")
    }
    match self.plane.write_dead_letters(dlq, batch.dead_letters) {
      Ok(_) => ()
      Err(e) => return Err("dead_letter: \{e}")
    }
  }
  let seq = self.batch_seq
  if batch.records.length() > 0 {
    match self.flush_sinks(batch.records, seq) {
      Ok(true) => ()
      Ok(false) => return Ok(false)
      Err(e) => return Err(e)
    }
  }
  for e in stage_extra_entries(feeds) {
    batch.staged.push(e)
  }
  self.stage_outbox_end(batch.staged, seq)
  match commit_state(self.state, batch.staged, progress) {
    Ok(_) => ()
    Err(e) => return Err("state: \{e}")
  }
  match self.advance_cursors(pulled) {
    Ok(_) => ()
    Err(e) => return Err(e)
  }
  self.batch_seq = seq + 1L
  pipeline_metric_state.inflight_batches = 0L
  pipeline_metric_state.inflight_records = 0L
  self.event_time_max_ms = event_time_max
  match event_watermark {
    Some(wm) => {
      self.last_emitted_watermark_ms = Some(wm)
      self.last_watermark_ms = wm
    }
    None => ()
  }
  self.record_telemetry(
    pulled.length().to_int64(),
    batch.records.length().to_int64(),
    batch.dead_letters.length().to_int64(),
    0L,
    apply_ms,
    batch.node_ms,
    None,
  )
  pipeline_trace_batch(
    self.applied.pipeline,
    self.batch_seq,
    pulled,
    batch.records.length().to_int64(),
    batch.dead_letters.length().to_int64(),
    apply_ms,
  )
  confirm_extra_feeds(feeds)
  self.last_activity_ms = now_ms()
  Ok(true)
}

///|
/// Host idle watermark policy. When the spec declares `watermark.idle_ms` and
/// no batch has been delivered for that long, emit an explicit watermark at
/// the host's wall clock and deliver whatever the chain produces. Only
/// watermark-capable stateful guests see the control record; the kernel and
/// operators still never read a clock.
fn BatchDelivery::maybe_idle_watermark(
  self : BatchDelivery,
) -> Result[Bool, String] {
  if self.applied.graph_runtime is Some(_) {
    return self.maybe_idle_watermark_graph()
  }
  let idle_ms = match self.applied.spec.watermark_idle_ms {
    Some(ms) => ms
    None => return Ok(false)
  }
  let now = now_ms()
  if now - self.last_activity_ms < idle_ms {
    return Ok(false)
  }
  self.last_activity_ms = now
  // Idle and event-time watermarks share one monotonic high-water mark: an
  // idle tick must never move the host watermark backwards when an event-time
  // watermark (possibly a future timestamp) was already committed.
  let watermark = match self.last_emitted_watermark_ms {
    Some(last) => if now > last { Some(now) } else { None }
    None => Some(now)
  }
  let watermark = match watermark {
    Some(w) => w
    None => return Ok(false)
  }
  let timed = self.timed()
  let apply_started = if timed { now_ms() } else { 0L }
  let batch = match
    apply_nodes_watermark(
      self.chain,
      [],
      self.state,
      Some(Map([])),
      false,
      self.applied.pipeline,
      state_scope_of(self.applied),
      Some(watermark),
      false,
      timed,
    ) {
    Ok(batch) => batch
    Err(e) => return Err("transform: \{e}")
  }
  let apply_ms = if timed { now_ms() - apply_started } else { 0L }
  if batch.dead_letters.length() > 0 {
    let dlq = match self.applied.spec.dead_letter {
      Some(topic) => topic
      None =>
        return Err("internal: dead-letter records without spec.dead_letter")
    }
    match self.plane.write_dead_letters(dlq, batch.dead_letters) {
      Ok(_) => ()
      Err(e) => return Err("dead_letter: \{e}")
    }
  }
  let seq = self.batch_seq
  if batch.records.length() > 0 {
    match self.flush_sinks(batch.records, seq) {
      Ok(true) => ()
      Ok(false) => return Ok(false)
      Err(e) => return Err(e)
    }
  }
  self.stage_outbox_end(batch.staged, seq)
  match commit_state(self.state, batch.staged, None) {
    Ok(_) => ()
    Err(e) => return Err("state: \{e}")
  }
  self.batch_seq = seq + 1L
  self.last_emitted_watermark_ms = Some(watermark)
  self.last_watermark_ms = watermark
  self.record_telemetry(
    0L,
    batch.records.length().to_int64(),
    batch.dead_letters.length().to_int64(),
    0L,
    apply_ms,
    batch.node_ms,
    None,
  )
  Ok(true)
}

///|
/// Graph counterpart of the idle watermark tick: every branch gets the same
/// monotonic watermark even with no records, and branch-generated timeout
/// records are flushed to their sinks before state commits.
fn BatchDelivery::maybe_idle_watermark_graph(
  self : BatchDelivery,
) -> Result[Bool, String] {
  let idle_ms = match self.applied.spec.watermark_idle_ms {
    Some(ms) => ms
    None => return Ok(false)
  }
  let now = now_ms()
  if now - self.last_activity_ms < idle_ms {
    return Ok(false)
  }
  self.last_activity_ms = now
  let watermark = match self.last_emitted_watermark_ms {
    Some(last) => if now > last { Some(now) } else { None }
    None => Some(now)
  }
  let watermark = match watermark {
    Some(w) => w
    None => return Ok(false)
  }
  let timed = self.timed()
  let apply_started = if timed { now_ms() } else { 0L }
  let batch = match
    self.apply_graph_batch([], Map([]), false, timed, Some(watermark)) {
    Ok(batch) => batch
    Err(e) => return Err("transform: \{e}")
  }
  let apply_ms = if timed { now_ms() - apply_started } else { 0L }
  let dlq_records = graph_dlq_records(self.applied, batch)
  let dead_letter_count = dlq_records.length().to_int64()
  if dlq_records.length() > 0 {
    let dlq = match self.applied.spec.dead_letter {
      Some(topic) => topic
      None =>
        return Err("internal: dead-letter records without spec.dead_letter")
    }
    match self.plane.write_dead_letters(dlq, dlq_records) {
      Ok(_) => ()
      Err(e) => return Err("dead_letter: \{e}")
    }
  }
  let mut total_out = 0L
  let mut has_records = false
  for records in batch.sink_records {
    total_out += records.length().to_int64()
    if records.length() > 0 {
      has_records = true
    }
  }
  let seq = self.batch_seq
  if has_records {
    match self.flush_graph_sinks(batch.sink_records, seq) {
      Ok(true) => ()
      Ok(false) => return Ok(false)
      Err(e) => return Err(e)
    }
  }
  self.stage_outbox_end(batch.staged, seq)
  match commit_state(self.state, batch.staged, None) {
    Ok(_) => ()
    Err(e) => return Err("state: \{e}")
  }
  self.batch_seq = seq + 1L
  self.last_emitted_watermark_ms = Some(watermark)
  self.last_watermark_ms = watermark
  warn_graph_dropped(batch)
  self.record_telemetry(
    0L,
    total_out,
    dead_letter_count,
    batch.dropped,
    apply_ms,
    batch.node_ms,
    Some(GraphBatchTelemetry::{
      dropped_by_node: batch.dropped_by_node,
      edge_matches: batch.edge_matches,
      edge_rejections: batch.edge_rejections,
      edge_drops: batch.edge_drops,
      barrier_pending: batch.barrier_pending,
    }),
  )
  Ok(true)
}

///|
fn pipeline_run(argv : Array[String]) -> Unit {
  let flags = parse_flags(argv)
  let engine = match flags.get("engine") {
    None => "auto"
    Some(v) =>
      if v == "auto" || v == "row" || v == "columnar" {
        v
      } else {
        fail(
          "pipeline run: --engine must be auto, row or columnar (got '\{v}')",
        )
      }
  }
  log_otlp_init(flags, "pipeline")
  pipeline_metrics_reset()
  pipeline_alerts_init(flags)
  pipeline_trace_init(flags)
  // SIGTERM/SIGINT is a GRACEFUL stop, not a kill: both loops below notice the
  // flag, fall out, and write run-stop + the stopped report — so a supervisor's
  // `task stop` ends the run as "stopped", while a SIGKILL leaves it to be
  // reaped as "offline" (the difference P37-2 exists to keep visible).
  cli_install_term_handler()
  let data_dir = flags.get("data-dir") |> unwrap_or(".moonflux-data")
  // --spec runs a document directly (no applied state needed);
  // otherwise the applied topology supplies it
  let applied = match flags.get("spec") {
    Some(path) => {
      let (spec, graph, _) = load_run_spec_doc(path)
      Applied::{
        pipeline: spec.metadata_name,
        spec,
        graph,
        graph_runtime: None,
      }
    }
    None => {
      let set = load_task_set(data_dir)
      let known = if set.tasks.length() == 0 {
        "none"
      } else {
        task_names(set).join(", ")
      }
      if set.tasks.length() == 0 {
        fail(
          "no applied pipeline under \{data_dir}; run: moonflux pipeline apply -f <spec> or pass --spec",
        )
      }
      match flags.get("name") {
        Some(want) =>
          match set.find(want) {
            Some(task) =>
              Applied::{
                pipeline: task.name,
                spec: task.spec,
                graph: task.graph,
                graph_runtime: None,
              }
            None =>
              fail("no task named \{want} under \{data_dir} (tasks: \{known})")
          }
        None =>
          if set.tasks.length() == 1 {
            let task = set.tasks[0]
            Applied::{
              pipeline: task.name,
              spec: task.spec,
              graph: task.graph,
              graph_runtime: None,
            }
          } else {
            fail(
              "the applied set has \{set.tasks.length()} tasks (\{known}); pass --name <task>",
            )
          }
      }
    }
  }
  if flags.get("name") is Some(want) {
    if want != applied.pipeline {
      fail("applied pipeline is '\{applied.pipeline}', not '\{want}'")
    }
  }
  // dynamic rule chain: compiled once for this run (P1 capability),
  // with this data dir's function sets resolved for the referenced ones
  let store = file_metadata_store(data_dir)
  let chain : Array[CompiledNode] = []
  for t in applied.spec.transforms {
    match compile_node(store, data_dir, t) {
      Ok(node) => chain.push(node)
      Err(e) => fail("transform rejected: \{e}")
    }
  }
  let (graph_node_count, graph_edge_count) = match applied.graph {
    Some(graph) => (graph.nodes.length(), graph.edges.length())
    None => (0, 0)
  }
  pipeline_metrics_init(
    flags,
    data_dir,
    chain.length(),
    applied.spec.sinks.length(),
    graph_node_count,
    graph_edge_count,
  )
  // 1. source: pull until it is exhausted (P19). A one-shot source
  //    yields its records once and then says so; a subscription source
  //    says `Quiet` while it waits, and this loop keeps serving it —
  //    which is what makes `pipeline run` a connector process rather
  //    than a one-shot pass, without changing what one-shot sources do.
  let resume = flags.get("resume") is Some(_)
  if resume {
    // --resume means "continue where the state says it stopped", and only a
    // topic has offsets for the state to have recorded
    match applied.spec.source {
      TopicSource(_, _) => ()
      _ =>
        fail(
          "--resume needs a topic source: a file/http/stdin source has no offsets, so a restart cannot tell what the state already absorbed (declare \"type\": \"topic\")",
        )
    }
    match applied.spec.state {
      Some(_) => ()
      None =>
        fail(
          "--resume needs a state topic: the progress marker lives in the state, and this pipeline declares none",
        )
    }
  }
  // ---------------------------------------------------------------
  // The run's own record (P37-2). A run registers only when it was TOLD where
  // to report (`--control`, or the cluster its state already goes through):
  // adding a run-log topic to someone's data dir unasked is the mistake the
  // state progress marker made in P36, and the example gate caught it then.
  let control : String? = match flags.get("control") {
    Some(addr) => Some(addr)
    None => flags.get("state-remote")
  }

  // Cluster-data mode: a control plane AND no --data-dir flag at all. The two
  // 口径 stay separate (decision 34): WITH --data-dir the data path belongs to
  // this node (and --control only routes the run log and the state topic, which
  // is what a supervised task does today); WITHOUT it the data path IS the
  // cluster. Absence of the flag is the signal, because its default
  // (".moonflux-data") would otherwise silently mean "somewhere on disk".
  //
  // `--cluster-data` is the explicit opt-in for the worker shape: keep the
  // local data dir for the adopted task set/logs, but read/write topics and
  // state on the cluster. It always needs a control plane.
  let cluster_data_flag = flags.get("cluster-data") is Some(_)
  if cluster_data_flag && control is None {
    fail(
      "pipeline run: --cluster-data needs --control <sc> (the cluster data plane is addressed through the control plane)",
    )
  }
  let cluster_data = cluster_data_flag ||
    (flags.get("data-dir") is None && control is Some(_))
  let revision = match load_task_set(data_dir).revision {
    Some(revision) => revision
    None => 0L
  }
  let mut session : RunSession? = None
  match control {
    None => ()
    Some(addr) => {
      let sc_addr = flags.get("state-remote")
      let link = peer_link(flags)
      let run_log = RunLog::open(applied.pipeline, fn(topic, records) {
        match sc_addr {
          // with a cluster, writes go through it (see append_to_cluster)
          Some(sc) => append_to_cluster(sc, topic, records, link)
          None => append_local(data_dir, topic, records)
        }
      })
      let detail : Map[String, Json] = {}
      detail["revision"] = Json::number(revision.to_double())
      detail["source"] = Json::string(source_kind_text(applied.spec.source))
      // the run-start record's OFFSET is the run's id: derived from the log,
      // never from a clock (two runs in the same millisecond stay distinct,
      // and the id can be recomputed from the record of the run).
      //
      // A run log that cannot be written means NO registration (rather than a
      // failed run): the data plane does not depend on being watched, and an id
      // invented without a log would be a number with nothing behind it. On a
      // cluster this is the ordinary case until the operator declares
      // `<task>.run-log` — a run-log topic is a topic, and declarations are
      // operator actions here (P3/P18), not something a runner does to a
      // cluster behind the operator's back.
      let started : Int64? = match run_log.event("run-start", detail) {
        Ok(base) => Some(base)
        Err(e) => {
          warn(
            "warning: cannot write the run log (\{e}); this run will not register. On a cluster, declare \{run_log_topic(applied.pipeline)} first.\n",
          )
          None
        }
      }
      match started {
        None => ()
        Some(base) => {
          let record = @client.RunRecord::{
            id: run_id_of(applied.pipeline, revision, base),
            task: applied.pipeline,
            revision,
            address: runner_host(),
            pid: runner_pid(),
            data_dir,
            progress: -1L,
            stopped: false,
            state: "",
          }
          let reporter = RunReporter::new(record, control, link)
          let run = RunSession::{ log: run_log, reporter, }
          run.reporter.report_now(-1L, false)
          warn(
            "run \{record.id} registered with \{addr}; the run log is \{run_log_topic(applied.pipeline)}\n",
          )
          session = Some(run)
        }
      }
    }
  }
  // C4 opt-in transactional mode: one batch = one transaction over the
  // narrow closed loop. It has its own runner (separate from the
  // at-least-once BatchDelivery path) and never falls back to it.
  if applied.spec.transactional {
    txn_pipeline_run(
      applied, chain, data_dir, control, cluster_data, resume, flags, session,
    )
  }
  let now = @env.now().reinterpret_as_int64()
  // A topic source is not a connector: the records already live in this
  // node's log, so there is nothing to pull from the outside world and
  // nothing to append (the parser requires the source to name this
  // pipeline's own topic, which is the topic the log below opens).
  let group_source : String? = match applied.spec.source {
    GroupSource(_, group) => Some(group)
    _ => None
  }
  let topic_source : String? = match applied.spec.source {
    TopicSource(_, from) => Some(from)
    _ => None
  }
  let mut file_cursor_end : Ref[Int64]? = None
  let source : @connectors.Source? = match applied.spec.source {
    // A group source reads the CLUSTER at the group's committed offsets; there is
    // no connector to pull from (same shape as a topic source).
    GroupSource(_, _) => None
    TopicSource(_, _) => None
    FileSource(path) =>
      match cursor_spec_of(applied.spec, "source") {
        Some(cfg) if cfg.mode == "offset" => {
          let start = match
            load_cursor(data_dir, applied.pipeline, "source", "") {
            Ok(text) if text.length() == 0 => 0L
            Ok(text) =>
              match
                (Ok(@string.parse_int64(text[0:text.length()])) catch {
                  e => Err(e)
                }) {
                Ok(n) if n >= 0L => n
                _ =>
                  fail(
                    "cursor for file source: stored offset \"\{text}\" is not a non-negative integer",
                  )
              }
            Err(e) => fail(e)
          }
          let length = match file_byte_length(path) {
            Ok(n) => n
            Err(e) => fail(e)
          }
          let mut offset = start
          if length < offset {
            if cfg.on_rotate == "restart" {
              warn(
                "cursor: file \{path} is shorter than stored offset \{offset}; on_rotate=restart, re-reading from 0\n",
              )
              offset = 0L
            } else {
              fail(
                "cursor: file \{path} is shorter than stored offset \{offset} (on_rotate=refuse; set on_rotate=restart to re-read from 0)",
              )
            }
          }
          let end_ref = Ref::new(offset)
          file_cursor_end = Some(end_ref)
          Some(file_offset_source(path, now, offset, end_ref))
        }
        Some(_) =>
          fail(
            "cursor: file source supports mode \"offset\" only; fix the spec",
          )
        None => Some(@connectors.file_source(path, now))
      }
    HttpSource(url, interval_ms, headers, ca) =>
      match cursor_spec_of(applied.spec, "source") {
        Some(cfg) =>
          match load_cursor(data_dir, applied.pipeline, "source", cfg.initial) {
            Ok(value) => {
              let (u, h) = http_apply_cursor(url, headers, value)
              Some(@connectors.http_source(u, now, interval_ms, h, ca))
            }
            Err(e) => fail(e)
          }
        None =>
          Some(@connectors.http_source(url, now, interval_ms, headers, ca))
      }
    HttpApiSource(api) => Some(http_api_source(api))
    WsSource(ws) =>
      Some(@connectors.ws_source(ws.url, ws.headers, ws.ca, ws.send))
    StdinSource => Some(@connectors.stdin_source(now))
    MqttSource(url) => Some(@connectors.mqtt_source(url))
    KafkaSource(url) => Some(@connectors.kafka_source(url))
  }
  // 2. broker: append to the topic log.
  //
  // NOT in cluster-data mode. A topic source reads the CLUSTER in its own loop
  // below, so a local broker log here is unnecessary — and it FAILS: measured, it
  // opened a topic in a data dir this mode does not have and then asked a control
  // plane a data-node question, which answered "unknown command". For a source
  // that is not a topic, the broker itself would have to live on the cluster, and
  // that path is not implemented: say so rather than half-work.
  if cluster_data &&
    !(applied.spec.source is TopicSource(_, _)) &&
    !(applied.spec.source is GroupSource(_, _)) {
    // A topic source reads the CLUSTER in its own loop below and needs no local
    // broker. Any other source DOES need one — the broker is the topic its records
    // are appended to — and in this mode that topic would have to live on the
    // cluster, which is not implemented. Say so rather than half-work.
    fail(
      "pipeline run: a cluster-data run with a \{source_kind_text(applied.spec.source)} source would need its BROKER topic on the cluster, which is not implemented yet. Pass --data-dir, or use a topic source.",
    )
  }
  // 3. the sinks (constructed once: a streaming run flushes many batches).
  // `spec.sinks` always has at least one item (legacy `sink` is one item).
  // Multiple sinks are a fanout: the same batch is flushed to each in order;
  // a failure retries the whole batch (at-least-once, duplicates possible).
  let sink_link = peer_link(flags)
  let sink_items : Array[@connectors.Sink] = []
  for s in applied.spec.sinks {
    match configured_sink(s, data_dir, cluster_data, control, sink_link) {
      Ok(item) => sink_items.push(item)
      Err(e) => fail(e)
    }
  }
  let sinks = sink_items
  // 4. state (P30/T114): a pipeline that declares a state topic gets a
  // view of it, rebuilt by replay before the first batch. The topic is the
  // truth; the view is a cache (docs/operator-abi-v3-state.md).
  // --state-remote <sc>: state writes go to the cluster (the leader of the
  // state topic), so this node's data dir keeps its one-writer-per-partition
  // rule and the state topic replicates like any other topic (P36)
  let state_writer : ((Array[@protocol.Record]) -> Result[Unit, String])? = match
    flags.get("state-remote") {
    None => None
    Some(sc) => {
      let link = peer_link(flags)
      Some(fn(records) {
        let ref = @client.PartitionRef::{ topic: "", partition: 0, }
        let _ = ref
        match write_state_to_cluster(sc, topic_of(applied), records, link, 1) {
          Ok(_) => Ok(())
          Err(e) => Err(e)
        }
      })
    }
  }
  let state = match applied.spec.state {
    None => None
    Some(topic) if cluster_data =>
      match control {
        Some(sc) =>
          match StateContext::open_remote(sc, topic, sink_link) {
            Ok(ctx) => Some(ctx)
            Err(e) => fail("state \{topic}: \{e}")
          }
        None => fail("state \{topic}: cluster-data state needs a control plane")
      }
    Some(topic) =>
      match StateContext::open(data_dir, topic, state_writer) {
        Ok(ctx) => Some(ctx)
        Err(e) => fail("state \{topic}: \{e}")
      }
  }
  match applied.graph {
    Some(graph) => {
      // A partitioned graph runs one independent full graph instance per lane.
      // Lane 0 reuses the already compiled chain; every extra lane gets its
      // own compiled chain so stateful nodes (join/as-of, guest/builtin
      // instances) are lane-exclusive instances rather than shared mutable
      // state. This is startup work only; per-batch state lives in each
      // lane's own scope in the state topic.
      let chains : Array[Array[CompiledNode]] = [chain]
      if graph.partitions > 1 {
        for lane in 1..<graph.partitions {
          let lane_chain : Array[CompiledNode] = []
          for t in applied.spec.transforms {
            match compile_node(store, data_dir, t) {
              Ok(node) => lane_chain.push(node)
              Err(e) =>
                fail("transform rejected (partition lane \{lane}): \{e}")
            }
          }
          chains.push(lane_chain)
        }
      }
      let runtime = match
        GraphRuntime::build(
          graph,
          chains,
          state,
          state_scope_of(applied),
          applied.spec.watermark_eof_flush,
        ) {
        Ok(runtime) => runtime
        Err(e) => fail("graph runtime: \{e}")
      }
      applied.graph_runtime = Some(runtime)
    }
    None => {
      match load_join_states(chain, state, applied.pipeline) {
        Ok(_) => ()
        Err(e) => fail(e)
      }
      match load_asof_states(chain, state, applied.pipeline) {
        Ok(_) => ()
        Err(e) => fail(e)
      }
    }
  }
  let drain = flags.get("drain") is Some(_)
  match group_source {
    Some(group) =>
      match control {
        Some(sc) =>
          // A fresh group starts at the beginning: the spec's `from` is a TOPIC
          // source's notion, and a group either has committed progress (which
          // wins) or it has none. An operator who wants a different first start
          // commits it once with `group commit`. A group reads the cluster, but
          // its sink/state may still be the local data dir (data plane and source
          // transport are independent).
          group_source_loop(
            applied, sinks, chain, state, sc, sink_link, group, "beginning", session,
            data_dir, cluster_data, drain, engine,
          )
        None =>
          // A group needs a coordinator. Locally there is none, so this is
          // refused by name rather than run as something else.
          fail(
            "pipeline run: a group source needs a coordinator, which lives on a control plane. Pass --control.",
          )
      }
    None => ()
  }
  match topic_source {
    Some(from) if cluster_data =>
      match control {
        Some(sc) =>
          cluster_topic_source_loop(
            applied, sinks, chain, state, sc, sink_link, from, session, data_dir,
            resume, engine,
          )
        None => fail("topic source: cluster mode without a control plane")
      }
    Some(from) =>
      topic_source_loop(
        applied, sinks, chain, state, data_dir, from, resume, session, control, sink_link,
        engine,
      )
    None => ()
  }
  // A topic/group source loop owns the process until it is stopped or (for
  // group) fails; the connector loop below is only for connector primaries.
  if group_source is Some(_) || topic_source is Some(_) {
    cli_exit(0)
  }
  let source = match source {
    Some(source) => source
    None => fail("a topic or group source has no connector to pull from")
  }
  // The broker: the topic this path appends the source's records to. It lives HERE
  // rather than above the dispatch because a cluster-data topic source never
  // reaches this point (it has its own loop), and opening a local log for it was
  // both unnecessary and a failure (measured).
  let log = match open_topic_log(data_dir, applied.spec.topic.name) {
    Ok(log) => log
    Err(e) => fail(e)
  }
  let plane = RuntimePlane::{
    data_dir,
    control,
    link: sink_link,
    cluster_data: false,
  }
  let extra_sources = match build_extra_feeds(applied, state, plane) {
    Ok(feeds) => feeds
    Err(e) => fail(e)
  }
  let delivery = BatchDelivery::new(chain, state, applied, sinks, plane, engine)
  delivery.liveness = Some(fn() {
    pipeline_metrics_poll()
    match session {
      Some(run) => run.touch(now_ms())
      None => ()
    }
    extra_feeds_keepalive(extra_sources)
  })
  delivery.source_cursor_end = file_cursor_end
  let extra_done : Map[String, Bool] = {}
  let source_retry = RetryState::new()
  let mut main_done = false
  while true {
    pipeline_metrics_poll()
    if cli_term_requested() != 0 {
      break
    }
    let rights = pull_extra_rights(extra_sources, extra_done)
    let any_rights = rights.length() > 0
    let mut main_records : Array[@protocol.Record] = []
    if !main_done {
      match (source.pull)() {
        Ok(Records(rs)) => {
          source_retry.recovered("source \{source.name}")
          main_records = rs
        }
        Ok(Quiet) => ()
        Ok(Exhausted) => main_done = true
        Err(e) =>
          if source.retryable {
            source_retry.wait("source \{source.name}", e, delivery.liveness)
          } else {
            fail("source \{source.name}: \{e}")
          }
      }
    }
    let mut all_extra_done = true
    for _, pair in extra_sources {
      let (name, _) = pair
      if !(extra_done.get(name) is Some(true)) {
        all_extra_done = false
      }
    }
    if main_done && all_extra_done {
      break
    }
    if main_records.length() == 0 && !any_rights {
      match delivery.maybe_idle_watermark() {
        Ok(_) => ()
        Err(e) => fail(e)
      }
      match session {
        Some(run) => run.idle(now_ms(), -1L)
        None => ()
      }
      cli_sleep_ms(50)
      continue
    }
    let pulled : Array[@protocol.Record] = []
    if main_records.length() > 0 {
      let base = match log.append(main_records) {
        Ok(base) => base
        Err(e) => fail("append: \{e}")
      }
      let entries = match log.read(base, main_records.length()) {
        Ok(entries) => entries
        Err(e) => fail("read: \{e}")
      }
      for entry in entries {
        pulled.push(entry.record)
      }
    }
    let delivered = match
      delivery.deliver(pulled, rights, extra_sources, None, false) {
      Ok(ok) => ok
      Err(e) => fail(e)
    }
    if !delivered {
      break
    }
    match session {
      Some(run) => run.batch(-1L, now_ms())
      None => ()
    }
  }
  // End-of-input: close join buffers and watermark-capable time windows.
  // Not on a signal: a stopped run must not invent rows for a window that did
  // not end.
  if cli_term_requested() == 0 {
    let empty_rights : Map[String, Array[@protocol.Record]] = {}
    let _ = match delivery.deliver([], empty_rights, [], None, true) {
      Ok(_) => ()
      Err(e) => fail(e)
    }
  }
  close_extra_feeds(extra_sources)
  // the graceful ending. Two reasons reach here, and the run log records which:
  // a one-shot source ran out of records, or a signal asked the run to stop.
  // A SIGKILL never gets here — that is what makes "offline" distinct (P37-2).
  let reason = if cli_term_requested() != 0 { "signal" } else { "exhausted" }
  match session {
    Some(run) => run.stop(reason, -1L)
    None => ()
  }
  cli_exit(0)
}

///|
/// The source kind, for the run log's `run-start` record (a run's record
/// should say what it was pulling from without anyone parsing the spec).
fn source_kind_text(source : @spec.SourceSpec) -> String {
  match source {
    TopicSource(_, _) => "topic"
    GroupSource(_, _) => "group"
    FileSource(_) => "file"
    HttpSource(_, _, _, _) => "http"
    HttpApiSource(_) => "http_api"
    WsSource(_) => "ws"
    StdinSource => "stdin"
    MqttSource(_) => "mqtt"
    KafkaSource(_) => "kafka"
  }
}

///|
/// The state topic's name, or "" when the spec declares none. Split out so the
/// remote-state closure does not capture the whole spec.
fn topic_of(applied : Applied) -> String {
  match applied.spec.state {
    Some(topic) => topic
    None => ""
  }
}

///|
/// Appends a state batch to the CLUSTER: resolve the state topic's leader
/// through the control plane, then produce the batch there (one frame, one
/// append — the node owns the log and its cache stays honest).
///
/// A leader that moves between the resolve and the send is an ordinary race:
/// the produce is refused with the new leader's address, the batch is not
/// written, and the run fails loudly rather than writing to a follower.
fn write_state_to_cluster(
  sc : String,
  topic : String,
  records : Array[@protocol.Record],
  link : PeerLink,
  partitions : Int32,
) -> Result[Unit, String] {
  // A keyed state topic may be partitioned: ordinary records go to the shard
  // chosen by their key, and the caller's view (StateContext::open_remote)
  // replays all partitions. Single-partition/local state passes 1 and keeps
  // the old append-to-partition-0 behaviour. Host-reserved records (progress
  // marker and __moonflux_host__/*: source cursors, join state, outbox) share
  // one metadata shard appended LAST, so no commit coordinate lands before the
  // regular state shards it describes. A multi-partition batch is still several
  // per-shard appends, not one atomic append across shards: a failure can leave
  // earlier regular shards durable, and a retry may re-apply them; but the
  // metadata (and every cursor in it) stays in the one last frame.
  if partitions <= 1 {
    match append_to_cluster(sc, topic, records, link) {
      Ok(_) => Ok(())
      Err(e) => Err(e)
    }
  } else {
    let groups : Map[Int32, Array[@protocol.Record]] = {}
    for record in records {
      let shard = state_record_shard(record.key, partitions)
      let group = match groups.get(shard) {
        Some(group) => group
        None => {
          let group : Array[@protocol.Record] = []
          groups[shard] = group
          group
        }
      }
      group.push(record)
    }
    // The progress marker advances the source cursor, so its shard is appended
    // LAST: only after every other shard's state update is durable. This does
    // not make the append atomic across shards (see the comment above), but it
    // keeps a failure from advancing progress past state that was never written.
    for shard in state_shard_append_order(partitions) {
      match groups.get(shard) {
        Some(group) =>
          if group.length() > 0 {
            match append_to_cluster_partition(sc, topic, shard, group, link) {
              Ok(_) => ()
              Err(e) => return Err(e)
            }
          }
        None => ()
      }
    }
    Ok(())
  }
}

///|
/// The order in which a sharded state batch appends its shards. Every shard is
/// visited once; the metadata shard holding the progress marker and all
/// `__moonflux_host__/*` records goes last, after every operator-state shard.
fn state_shard_append_order(partitions : Int32) -> Array[Int32] {
  let metadata_shard = state_shard_of(
    @utf8.encode(STATE_PROGRESS_KEY),
    partitions,
  )
  let order : Array[Int32] = []
  for shard in 0..<partitions {
    if shard != metadata_shard {
      order.push(shard)
    }
  }
  order.push(metadata_shard)
  order
}

///|
/// Appends records to a topic of the CLUSTER: resolve the topic's leader
/// through the control plane, then produce there, returning the offset the
/// batch landed at.
///
/// Shared by the two writes a runner must not make into a node's data dir —
/// state (P36) and the run log (P37-2) — because a node's data dir has one
/// writer per partition, and a runner writing the same log the node
/// replicates leaves that node's cached end stale (measured in P36: five
/// entries on the leader, the follower reporting "caught up to 0").
fn append_to_cluster(
  sc : String,
  topic : String,
  records : Array[@protocol.Record],
  link : PeerLink,
) -> Result[Int64, String] {
  append_to_cluster_partition(sc, topic, 0, records, link)
}

///|
/// Appends records to one partition of a topic in the cluster: resolve that
/// partition's leader through the control plane, then produce there.
fn append_to_cluster_partition(
  sc : String,
  topic : String,
  partition : Int32,
  records : Array[@protocol.Record],
  link : PeerLink,
) -> Result[Int64, String] {
  if topic.length() == 0 {
    return Err("a cluster append needs a topic name")
  }
  let payload = match
    control_call_secure(
      sc,
      @client.CMD_LEADER,
      @client.encode_partition_ref(@client.PartitionRef::{ topic, partition, }),
      link,
    ) {
    Ok(payload) => payload
    Err(e) => return Err("leader lookup for \{topic}: \{e}")
  }
  let view = match @client.decode_partition_view(payload) {
    Ok(view) => view
    Err(e) => return Err("leader lookup for \{topic}: \{e}")
  }
  if view.leader.length() == 0 {
    return Err(
      "\{topic}[\{partition}] has no leader yet; refusing to write nowhere",
    )
  }
  let (host, port) = parse_listen_addr(view.leader)
  let producer = match
    connect_producer_transport(host, port, link.token, link.tls) {
    Ok(producer) => producer
    Err(e) => return Err("produce connect \{view.leader}: \{e}")
  }
  let sent = producer.send_partition(topic, partition, records)
  producer.close()
  match sent {
    Ok((base, _count)) => Ok(base)
    Err(e) => Err("produce to \{topic}: \{e}")
  }
}

///|
/// Appends records to a topic in this process's own data dir, returning the
/// offset the batch landed at. Safe when this process is the only writer of
/// that log (a standalone run); a cluster-attached run uses
/// `append_to_cluster` instead, for the reason written there.
fn append_local(
  data_dir : String,
  topic : String,
  records : Array[@protocol.Record],
) -> Result[Int64, String] {
  let log = match open_topic_log(data_dir, topic) {
    Ok(log) => log
    Err(e) => return Err(e)
  }
  match log.append(records) {
    Ok(base) => Ok(base)
    Err(e) => Err("append \{topic}: \{e}")
  }
}
