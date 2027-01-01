// SPDX-License-Identifier: Apache-2.0
// `moonflux pipeline batch --spec spec.json [--trace] [--no-fsync]`
// `moonflux pipeline batch --stages s1.json,s2.json,... [--trace] [--no-fsync]`
//
// The explicit offline columnar batch mode. It is separate from `pipeline
// run`: no data-dir, broker, state topic, watermark, dead-letter, wasm or
// outbox. The spec is still validated by core/spec; the columnar-batch package
// validates the supported subset and refuses everything else by name. The
// only supported source/sink are a file and a file, and the sink is written
// once after the whole chain succeeds. `--stages` collapses several old
// single-pass stage specs into one chain and one process (each stage's source
// must be the previous stage's sink; declared state topics are ignored by this
// offline single pass).

///|
fn batch_eprint_line(line : String) -> Unit {
  let bytes = @utf8.encode(line)
  cli_eprint(bytes, bytes.length())
}

///|
fn pipeline_batch(argv : Array[String]) -> Unit {
  let flags = parse_flags(argv)
  for
    name in [
      "data-dir", "control", "remote", "state-remote", "resume", "name", "metrics-listen",
      "alert-rules", "otlp-endpoint", "trace-sample", "otlp-timeout-ms",
    ] {
    if flags.get(name) is Some(_) {
      fail(
        "--\{name} is not accepted by pipeline batch: it is the offline columnar mode (only --spec/-f, --stages, --trace and --no-fsync)",
      )
    }
  }
  let spec_path : String? = match flags.get("spec") {
    Some(path) => Some(path)
    None => flags.get("file")
  }
  let stages_text = flags.get("stages")
  let trace = flags.get("trace") is Some(_)
  let fsync = !(flags.get("no-fsync") is Some(_))
  let options = @columnar_batch.BatchOptions::{ trace, fsync, }
  let result = match (stages_text, spec_path) {
    (Some(_), Some(_)) =>
      fail(
        "--stages and --spec/-f are mutually exclusive: pass one or the other",
      )
    (None, None) =>
      fail("pipeline batch needs --spec FILE or --stages s1.json,s2.json,...")
    (Some(text), None) => {
      let specs : Array[@spec.PipelineSpec] = []
      for raw in text.split(",") {
        let path = raw.trim().to_owned()
        if path.length() == 0 {
          fail("--stages contains an empty stage path")
        }
        let (spec, _) = load_spec_doc(path)
        specs.push(spec)
      }
      @columnar_batch.run_stages(specs, options)
    }
    (None, Some(path)) => {
      let (spec, _) = load_spec_doc(path)
      @columnar_batch.run_batch(spec, options)
    }
  }
  match result {
    Ok(report) => {
      if trace {
        for line in report.trace {
          batch_eprint_line("batch trace: \{line}")
        }
      }
      batch_eprint_line(
        "batch: rows=\{report.rows} total_ms=\{report.total_ms} spec_ms=\{report.spec_ms} prelude_ms=\{report.prelude_ms} transforms_ms=\{report.transforms_ms} write_ms=\{report.write_ms} fsync=\{fsync}",
      )
      cli_exit(0)
    }
    Err(e) => fail("batch: \{e}")
  }
}
