// SPDX-License-Identifier: Apache-2.0
// Alert rules for `pipeline run` (Wave 1 observability, README decision 204).
//
// A rule names one of the batch metrics the pipeline already reports and a
// threshold. Evaluation is driven by batches, never by a wall clock:
// `for_batches` is the consecutive-breach requirement and `cooldown_batches`
// is how many batches must pass after a resolution before the rule may fire
// again. That keeps an alert's state deterministic for a given batch stream.
//
// Alerts are emitted as JSON lines on stderr, the same stream the telemetry
// already uses; stdout stays the data stream for stdout sinks.

///|
/// One of the numeric fields of the per-batch telemetry record. The set is
/// closed so a typo in an operator's rule is rejected at load time instead of
/// silently never firing.
#derive(Debug, Eq, Show)
priv enum AlertOp {
  Gt
  Ge
  Lt
  Le
  Eq
  Ne
}

///|
fn parse_alert_op(text : String) -> AlertOp? {
  match text {
    ">" => Some(Gt)
    ">=" => Some(Ge)
    "<" => Some(Lt)
    "<=" => Some(Le)
    "==" => Some(Eq)
    "!=" => Some(Ne)
    _ => None
  }
}

///|
fn alert_op_name(op : AlertOp) -> String {
  match op {
    Gt => ">"
    Ge => ">="
    Lt => "<"
    Le => "<="
    Eq => "=="
    Ne => "!="
  }
}

///|
fn alert_op_matches(op : AlertOp, value : Int64, threshold : Int64) -> Bool {
  match op {
    Gt => value > threshold
    Ge => value >= threshold
    Lt => value < threshold
    Le => value <= threshold
    Eq => value == threshold
    Ne => value != threshold
  }
}

///|
/// The values visible to one rule evaluation. They are the same values the
/// telemetry line carries, including the process-lifetime totals, so an
/// operator can alert on either one batch or the running total.
#derive(Debug, Eq, Show)
priv struct AlertValues {
  records_in : Int64
  records_out : Int64
  dead_letters : Int64
  batches_total : Int64
  records_in_total : Int64
  records_out_total : Int64
  dead_letters_total : Int64
  apply_ms : Int64
  node_count : Int64
  state_keys : Int64
  state_bytes : Int64
  watermark_ms : Int64
  watermark_idle_ms : Int64
  batch_seq : Int64
}

///|
fn alert_zero_values() -> AlertValues {
  AlertValues::{
    records_in: 0L,
    records_out: 0L,
    dead_letters: 0L,
    batches_total: 0L,
    records_in_total: 0L,
    records_out_total: 0L,
    dead_letters_total: 0L,
    apply_ms: 0L,
    node_count: 0L,
    state_keys: 0L,
    state_bytes: 0L,
    watermark_ms: 0L,
    watermark_idle_ms: 0L,
    batch_seq: 0L,
  }
}

///|
fn alert_metric_value(name : String, values : AlertValues) -> Int64? {
  match name {
    "records_in" => Some(values.records_in)
    "records_out" => Some(values.records_out)
    "dead_letters" => Some(values.dead_letters)
    "batches_total" => Some(values.batches_total)
    "records_in_total" => Some(values.records_in_total)
    "records_out_total" => Some(values.records_out_total)
    "dead_letters_total" => Some(values.dead_letters_total)
    "apply_ms" => Some(values.apply_ms)
    "node_count" => Some(values.node_count)
    "state_keys" => Some(values.state_keys)
    "state_bytes" => Some(values.state_bytes)
    "watermark_ms" => Some(values.watermark_ms)
    "watermark_idle_ms" => Some(values.watermark_idle_ms)
    "batch_seq" => Some(values.batch_seq)
    _ => None
  }
}

///|
fn is_alert_metric(name : String) -> Bool {
  alert_metric_value(name, alert_zero_values()) is Some(_)
}

///|
priv struct AlertRule {
  name : String
  metric : String
  op : AlertOp
  threshold : Int64
  for_batches : Int32
  cooldown_batches : Int32
  mut pending : Int32
  mut firing : Bool
  mut cooldown_left : Int32
}

///|
priv struct AlertEngine {
  rules : Array[AlertRule]
}

///|
fn alert_metric_inc(name : String) -> Unit {
  match pipeline_metrics_surface.metrics {
    Some(metrics) => metrics.inc_by(name, 1L)
    None => ()
  }
}

///|
/// A structured alert line. `Json::object(...).stringify()` is used for the
/// rule name and the pipeline name so a quote or backslash in either cannot
/// produce a malformed NDJSON line.
fn alert_emit(
  pipeline : String,
  rule : AlertRule,
  value : Int64,
  state : String,
  values : AlertValues,
) -> Unit {
  let doc : Map[String, Json] = {}
  doc["event"] = Json::string("alert")
  doc["pipeline"] = Json::string(pipeline)
  doc["rule"] = Json::string(rule.name)
  doc["metric"] = Json::string(rule.metric)
  doc["op"] = Json::string(alert_op_name(rule.op))
  doc["threshold"] = Json::number(rule.threshold.to_double())
  doc["value"] = Json::number(value.to_double())
  doc["state"] = Json::string(state)
  doc["for_batches"] = Json::number(rule.for_batches.to_double())
  doc["batch_seq"] = Json::number(values.batch_seq.to_double())
  doc["batches_total"] = Json::number(values.batches_total.to_double())
  warn(Json::object(doc).stringify() + "\n")
}

///|
/// Applies one batch to every rule. A rule that is already firing stays silent
/// until its condition clears; resolving emits one `resolved` line and starts
/// the batch-based cooldown.
fn AlertEngine::observe(
  self : AlertEngine,
  pipeline : String,
  values : AlertValues,
) -> Unit {
  for rule in self.rules {
    if !rule.firing && rule.cooldown_left > 0 {
      rule.cooldown_left -= 1
    }
    let value = match alert_metric_value(rule.metric, values) {
      Some(value) => value
      None => continue
    }
    if alert_op_matches(rule.op, value, rule.threshold) {
      rule.pending += 1
      if !rule.firing &&
        rule.pending >= rule.for_batches &&
        rule.cooldown_left == 0 {
        rule.firing = true
        pipeline_metric_state.alerts_fired_total += 1L
        pipeline_metric_state.alerts_active += 1
        alert_metric_inc("moonflux_pipeline_alerts_fired_total")
        alert_emit(pipeline, rule, value, "firing", values)
      }
    } else {
      rule.pending = 0
      if rule.firing {
        rule.firing = false
        rule.cooldown_left = rule.cooldown_batches
        pipeline_metric_state.alerts_resolved_total += 1L
        pipeline_metric_state.alerts_active -= 1
        alert_metric_inc("moonflux_pipeline_alerts_resolved_total")
        alert_emit(pipeline, rule, value, "resolved", values)
      }
    }
  }
}

///|
/// Parses the alert document. Unknown fields, unknown metrics and invalid
/// operator/count values are startup errors: a rule that can never fire is a
/// configuration bug, not a quiet success.
fn AlertEngine::parse(text : String) -> Result[AlertEngine, String] {
  let json = @json.parse(text[0:text.length()]) catch {
    e => return Err("parse: \{e}")
  }
  let obj = match json {
    Object(obj) => obj
    _ => return Err("alert rules: expected a JSON object")
  }
  for key in obj.keys() {
    if key != "rules" {
      return Err("alert rules: unknown field \"\{key}\"")
    }
  }
  let items = match obj.get("rules") {
    Some(Array(items)) => items
    Some(_) => return Err("alert rules: rules must be an array")
    None => return Err("alert rules: missing rules array")
  }
  let rules : Array[AlertRule] = []
  let seen : Map[String, Bool] = {}
  for item in items {
    let rule_obj = match item {
      Object(obj) => obj
      _ => return Err("alert rules: every rule must be an object")
    }
    for key in rule_obj.keys() {
      if key != "name" &&
        key != "metric" &&
        key != "op" &&
        key != "threshold" &&
        key != "for_batches" &&
        key != "cooldown_batches" {
        return Err(
          "alert rules: unknown field \"\{key}\" in a rule (name, metric, op, threshold, for_batches, cooldown_batches)",
        )
      }
    }
    let name = match rule_obj.get("name") {
      Some(String(name)) => name
      _ => return Err("alert rules: a rule has no name")
    }
    if name.length() == 0 {
      return Err("alert rules: rule name must not be empty")
    }
    if seen.get(name) is Some(_) {
      return Err("alert rules: duplicate rule name \{name}")
    }
    seen[name] = true
    let metric = match rule_obj.get("metric") {
      Some(String(metric)) => metric
      _ => return Err("alert rules: \{name} has no metric")
    }
    if !is_alert_metric(metric) {
      return Err(
        "alert rules: \{name} has unknown metric \"\{metric}\" (one of records_in, records_out, dead_letters, batches_total, records_in_total, records_out_total, dead_letters_total, apply_ms, node_count, state_keys, state_bytes, watermark_ms, watermark_idle_ms, batch_seq)",
      )
    }
    let op = match rule_obj.get("op") {
      Some(String(text)) =>
        match parse_alert_op(text) {
          Some(op) => op
          None =>
            return Err(
              "alert rules: \{name} op must be one of >, >=, <, <=, ==, !=",
            )
        }
      _ => return Err("alert rules: \{name} has no op")
    }
    let threshold = match rule_obj.get("threshold") {
      Some(Number(n)) =>
        if n != n.to_int64().to_double() {
          return Err("alert rules: \{name} threshold must be an integer")
        } else {
          n.to_int64()
        }
      Some(_) => return Err("alert rules: \{name} threshold must be a number")
      None => return Err("alert rules: \{name} has no threshold")
    }
    let for_batches = match rule_obj.get("for_batches") {
      None => 1
      Some(Number(n)) =>
        if n < 1.0 || n != n.to_int64().to_double() {
          return Err(
            "alert rules: \{name} for_batches must be a positive integer",
          )
        } else {
          n.to_int()
        }
      Some(_) => return Err("alert rules: \{name} for_batches must be a number")
    }
    let cooldown_batches = match rule_obj.get("cooldown_batches") {
      None => 0
      Some(Number(n)) =>
        if n < 0.0 || n != n.to_int64().to_double() {
          return Err(
            "alert rules: \{name} cooldown_batches must be a non-negative integer",
          )
        } else {
          n.to_int()
        }
      Some(_) =>
        return Err("alert rules: \{name} cooldown_batches must be a number")
    }
    rules.push(AlertRule::{
      name,
      metric,
      op,
      threshold,
      for_batches,
      cooldown_batches,
      pending: 0,
      firing: false,
      cooldown_left: 0,
    })
  }
  Ok(AlertEngine::{ rules, })
}

///|
fn AlertEngine::load(path : String) -> Result[AlertEngine, String] {
  let bytes = match @fs.read_file(path) {
    Ok(bytes) => bytes
    Err(e) => return Err("read \{path}: \{e}")
  }
  AlertEngine::parse(@utf8.decode_lossy(bytes[0:bytes.length()]))
}

///|
/// The process-wide alert state for one `pipeline run` (a run is one pipeline
/// per process, the same invariant the metric holders rely on).
priv struct PipelineAlertSurface {
  mut engine : AlertEngine?
}

///|
let pipeline_alert_surface : PipelineAlertSurface = PipelineAlertSurface::{
  engine: None,
}

///|
fn pipeline_alerts_active() -> Bool {
  pipeline_alert_surface.engine is Some(_)
}

///|
fn pipeline_alerts_init(flags : Flags) -> Unit {
  let engine = match flags.get("alert-rules") {
    None => None
    Some(path) =>
      Some(
        match AlertEngine::load(path) {
          Ok(engine) => {
            warn(
              "pipeline alerts: \{engine.rules.length()} rule(s) from \{path}\n",
            )
            engine
          }
          Err(e) => fail("alert rules \{path}: \{e}")
        },
      )
  }
  pipeline_alert_surface.engine = engine
}

///|
fn pipeline_alerts_observe(pipeline : String, values : AlertValues) -> Unit {
  match pipeline_alert_surface.engine {
    Some(engine) => engine.observe(pipeline, values)
    None => ()
  }
}
