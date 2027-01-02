// SPDX-License-Identifier: Apache-2.0
// Offline columnar batch execution for a validated PipelineSpec subset.
//
// This is an explicit, opt-in execution mode (`moonflux pipeline batch`). It
// is not a second streaming runtime: it has no broker, state topic, watermark,
// dead-letter, wasm or outbox path. It accepts a spec only when every node is
// in the documented native columnar subset and refuses the rest by name.
// The first mbel-record (the unnest prelude) still uses the row engine once;
// every later node runs on typed columns and the result is written once.

///|
pub(all) struct BatchOptions {
  trace : Bool
  /// Durable by default (the same F_FULLFSYNC barrier as @fs.write_file).
  /// The CLI's explicit `--no-fsync` skips only the barrier, never the write.
  fsync : Bool
}

///|
pub(all) struct BatchReport {
  rows : Int32
  total_ms : Int64
  spec_ms : Int64
  prelude_ms : Int64
  transforms_ms : Int64
  write_ms : Int64
  trace : Array[String]
}

///|
fn batch_now_ms() -> Int64 {
  @env.now().reinterpret_as_int64()
}

///|
fn validate_record_exprs(
  i : Int32,
  rs : @spec.RecordSpec,
  prelude : Bool,
) -> Result[Unit, String] {
  let at = "transforms[\{i}] (mbel-record)"
  if rs.functions != "" {
    return Err(
      "\{at} uses function set '\{rs.functions}'; columnar batch mode has no function-set store",
    )
  }
  if rs.on_error != "fail" {
    return Err(
      "\{at} uses on_error='\{rs.on_error}'; columnar batch mode supports only on_error='fail'",
    )
  }
  if prelude {
    match rs.unnest {
      Some(_) => ()
      None =>
        return Err(
          "transforms[0]: columnar batch mode expects the initial mbel-record to contain unnest",
        )
    }
  } else if rs.unnest is Some(_) {
    return Err(
      "\{at}: unnest is only supported in the initial mbel-record prelude",
    )
  }
  match rs.filter {
    Some(expr) =>
      match parse_ast(expr) {
        Ok(node) =>
          if !expr_is_boolean(node) {
            return Err(
              "\{at}.filter: columnar batch mode requires a boolean comparison/ternary expression",
            )
          }
        Err(e) => return Err("\{at}.filter: \{e}")
      }
    None => ()
  }
  for pair in rs.project {
    let (name, expr) = pair
    match parse_ast(expr) {
      Ok(node) =>
        if !prelude && expr_is_boolean(node) {
          return Err(
            "\{at}.project.\{name}: boolean values are not supported in columnar batch mode",
          )
        }
      Err(e) => return Err("\{at}.project.\{name}: \{e}")
    }
  }
  match rs.key {
    Some(expr) =>
      match parse_ast(expr) {
        Ok(_) => ()
        Err(e) => return Err("\{at}.key: \{e}")
      }
    None => ()
  }
  Ok(())
}

///|
fn validate_batch_spec(
  spec : @spec.PipelineSpec,
) -> Result[(String, String), String] {
  validate_batch_spec_impl(spec, false, true)
}

///|
/// Shared validation for one offline stage. `allow_state` is used only by
/// `run_stages`: a stage spec written for streaming may declare a state topic,
/// while the merged offline run keeps state in memory for its single pass and
/// never persists it. Single-spec `pipeline batch --spec` still refuses state.
fn validate_batch_spec_impl(
  spec : @spec.PipelineSpec,
  allow_state : Bool,
  first_stage : Bool,
) -> Result[(String, String), String] {
  let input_path = match spec.source {
    @spec.FileSource(path) => path
    _ =>
      return Err(
        "columnar batch mode supports only a file source; use pipeline run for other sources",
      )
  }
  if spec.sources.length() > 0 {
    return Err(
      "columnar batch mode supports one primary source only (spec.sources must be empty)",
    )
  }
  if spec.cursors.length() > 0 {
    return Err(
      "columnar batch mode has no incremental cursors (remove spec.cursors)",
    )
  }
  if !allow_state && (spec.state is Some(_) || spec.state_scope is Some(_)) {
    return Err(
      "columnar batch mode is offline and has no state topic; remove spec.state/state_scope (stateful operators run within this single batch only)",
    )
  }
  if spec.dead_letter is Some(_) {
    return Err(
      "columnar batch mode has no dead-letter topic (remove spec.dead_letter; mbel-record on_error must be fail)",
    )
  }
  if spec.outbox {
    return Err(
      "columnar batch mode has no outbox/delivery state (remove spec.outbox)",
    )
  }
  if spec.watermark_idle_ms is Some(_) ||
    spec.watermark_eof_flush ||
    spec.watermark_event_time is Some(_) {
    return Err(
      "columnar batch mode has no watermark/EOF/event-time watermark control channel; remove spec.watermark",
    )
  }
  if spec.sinks.length() != 1 {
    return Err(
      "columnar batch mode supports exactly one file sink (spec.sinks has \{spec.sinks.length()})",
    )
  }
  let output_path = match spec.sink {
    @spec.FileSink(path) => path
    _ =>
      return Err(
        "columnar batch mode supports only a file sink; use pipeline run for other sinks",
      )
  }
  if spec.transforms.length() == 0 {
    return Err("columnar batch mode needs at least one transform")
  }
  for i, tr in spec.transforms {
    match tr {
      @spec.RecordTransform(rs) =>
        match validate_record_exprs(i, rs, first_stage && i == 0) {
          Ok(_) => ()
          Err(e) => return Err(e)
        }
      @spec.BuiltinTransform(op, config) =>
        match validate_builtin(op, config) {
          Ok(_) => ()
          Err(e) => return Err("transforms[\{i}] (builtin): \{e}")
        }
      _ =>
        return Err(
          "transforms[\{i}]: this transform type is not supported in columnar batch mode (only mbel-record and std.aggregate/std.analytic/std.timeseries builtins)",
        )
    }
  }
  Ok((input_path, output_path))
}

///|
/// Runs one offline pipeline over typed columns. The spec must already have
/// passed `core/spec.parse_spec`; this function validates the batch subset,
/// executes it, writes the file sink once, and returns timings/counts. On any
/// error no output file is written (the table is serialized only at the end).
pub fn run_batch(
  spec : @spec.PipelineSpec,
  options : BatchOptions,
) -> Result[BatchReport, String] {
  let t_all = batch_now_ms()
  let (input_path, output_path) = match validate_batch_spec(spec) {
    Ok(pair) => pair
    Err(e) => return Err(e)
  }
  let t_spec = batch_now_ms()
  let first = match spec.transforms[0] {
    @spec.RecordTransform(rs) => rs
    _ =>
      return Err("transforms[0]: columnar batch mode expects mbel-record first")
  }
  let mut table = match run_prelude(first, input_path) {
    Ok(t) => t
    Err(e) => return Err(e)
  }
  let t_prelude = batch_now_ms()
  let trace : Array[String] = []
  if options.trace {
    trace.push("prelude rows=\{table.n} ms=\{(t_prelude - t_spec)}")
  }
  if table.n > 0 {
    for i in 1..<spec.transforms.length() {
      let ts = batch_now_ms()
      let next = match spec.transforms[i] {
        @spec.RecordTransform(rs) => apply_record_transform(table, rs)
        @spec.BuiltinTransform(op, config) => apply_builtin(table, op, config)
        _ => Err("this transform type is not supported in columnar batch mode")
      }
      table = match next {
        Ok(t) => t
        Err(e) => return Err("transforms[\{i}]: \{e}")
      }
      let te = batch_now_ms()
      if options.trace {
        trace.push("transform[\{i}] rows=\{table.n} ms=\{(te - ts)}")
      }
    }
  } else if options.trace {
    trace.push("empty input: transforms skipped")
  }
  let t_transforms = batch_now_ms()
  let mut rows = 0
  if table.n > 0 {
    rows = match write_jsonl_table(table, output_path, options.fsync) {
      Ok(n) => n
      Err(e) => return Err(e)
    }
  } else if options.trace {
    trace.push("empty output: file sink not written")
  }
  let t_end = batch_now_ms()
  Ok(BatchReport::{
    rows,
    total_ms: t_end - t_all,
    spec_ms: t_spec - t_all,
    prelude_ms: t_prelude - t_spec,
    transforms_ms: t_transforms - t_prelude,
    write_ms: t_end - t_transforms,
    trace,
  })
}

///|
/// Merges several single-pass pipeline specs into one chain and runs it in one
/// process. This is the explicit way to collapse the old multi-process stage
/// topology (for example `parse -> obv -> ts -> factors`) into tens of
/// milliseconds: process startup, per-stage state replay and an fsync per
/// stage disappear, while every stage's transforms keep their own configs and
/// node indices (so per-node state namespaces never collide). Each stage must
/// be a valid offline batch stage; its source must be the previous stage's
/// sink. A stage's declared state topic is ignored because the merged run is
/// one pass and never persists state.
pub fn run_stages(
  specs : Array[@spec.PipelineSpec],
  options : BatchOptions,
) -> Result[BatchReport, String] {
  if specs.length() == 0 {
    return Err("--stages needs at least one stage spec")
  }
  let mut prev_out : String? = None
  for i, stage in specs {
    let (inp, outp) = match validate_batch_spec_impl(stage, true, i == 0) {
      Ok(pair) => pair
      Err(e) => return Err("stages[\{i}]: \{e}")
    }
    match prev_out {
      Some(prev) =>
        if prev != inp {
          return Err(
            "stages[\{i}]: source path '\{inp}' must equal stages[\{i - 1}] sink path '\{prev}'",
          )
        }
      None => ()
    }
    prev_out = Some(outp)
  }
  let first = specs[0]
  let last = specs[specs.length() - 1]
  let transforms : Array[@spec.TransformSpec] = []
  for stage in specs {
    for t in stage.transforms {
      transforms.push(t)
    }
  }
  let merged = @spec.PipelineSpec::{
    metadata_name: first.metadata_name,
    source: first.source,
    sources: [],
    cursors: [],
    transforms,
    topic: first.topic,
    sink: last.sink,
    sinks: last.sinks,
    dead_letter: None,
    state: None,
    state_scope: None,
    watermark_idle_ms: None,
    watermark_eof_flush: false,
    watermark_event_time: None,
    outbox: false,
    transactional: false,
  }
  match run_batch(merged, options) {
    Ok(report) => Ok(report)
    Err(e) => Err("stages: \{e}")
  }
}
