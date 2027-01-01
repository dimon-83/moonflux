// SPDX-License-Identifier: Apache-2.0
// `moonflux pipeline batch --spec spec.json [--trace] [--no-fsync]`
//
// The explicit offline columnar batch mode. It is separate from `pipeline
// run`: no data-dir, broker, state topic, watermark, dead-letter, wasm or
// outbox. The spec is still validated by core/spec; the columnar-batch package
// validates the supported subset and refuses everything else by name. The
// only supported source/sink are a file and a file, and the sink is written
// once after the whole chain succeeds.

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
        "--\{name} is not accepted by pipeline batch: it is the offline columnar mode (only --spec/-f, --trace and --no-fsync)",
      )
    }
  }
  let spec_path = match flags.get("spec") {
    Some(path) => path
    None => flags.require("file")
  }
  let (spec, _) = load_spec_doc(spec_path)
  let trace = flags.get("trace") is Some(_)
  let fsync = !(flags.get("no-fsync") is Some(_))
  match
    @columnar_batch.run_batch(spec, @columnar_batch.BatchOptions::{
      trace,
      fsync,
    }) {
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
