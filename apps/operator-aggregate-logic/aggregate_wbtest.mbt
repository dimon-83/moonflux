// SPDX-License-Identifier: Apache-2.0
// Whitebox tests for the aggregate operator: extended config parsing,
// config-signature compatibility, and the var/stddevs/percentile/last_value
// value semantics.

///|
fn parse_text(text : String) -> Result[AggConfig, String] {
  parse_config(@utf8.encode(text))
}

///|
fn config_error(text : String) -> String {
  match parse_text(text) {
    Ok(_) => abort("config should have been rejected: \{text}")
    Err(e) => e
  }
}

///|
fn config_with_aggregates(aggregates : String) -> String {
  let sb = StringBuilder()
  sb.write_string(
    "{\"time_field\":\"ts\",\"time_format\":\"epoch_ms\",\"window_ms\":5000,\"aggregates\":",
  )
  sb.write_string(aggregates)
  sb.write_string("}")
  sb.to_string()
}

///|
fn parsed_config(aggregates : String) -> AggConfig {
  match parse_text(config_with_aggregates(aggregates)) {
    Ok(cfg) => cfg
    Err(e) => abort("config rejected: \{e}")
  }
}

///|
fn win_of(values : Array[Double]) -> Win {
  let w = new_win(1)
  for v in values {
    add_value_to_stats(w.stats[0], v, true)
  }
  w
}

///|
fn agg_of(op : String, p : Int64) -> AggSpec {
  AggSpec::{ op, field: "x", alias: "out", field_idx: 0, p, }
}

///|
test "extended aggregate config parses and percentile requires integer p" {
  let cfg = parsed_config(
    "[{\"op\":\"var\",\"field\":\"x\",\"as\":\"v\"},{\"op\":\"stddevs\",\"field\":\"x\",\"as\":\"s\"},{\"op\":\"last_value\",\"field\":\"x\",\"as\":\"l\"},{\"op\":\"percentile\",\"field\":\"x\",\"p\":95,\"as\":\"p95\"}]",
  )
  assert_eq(cfg.aggregates.length(), 4)
  assert_eq(cfg.aggregates[0].op, "var")
  assert_eq(cfg.aggregates[1].op, "stddevs")
  assert_eq(cfg.aggregates[2].op, "last_value")
  let p = cfg.aggregates[3]
  assert_eq(p.op, "percentile")
  assert_eq(p.p, 95L)
  assert_eq(p.field_idx, 0)
  // percentile keeps its input in arrival order for collect and sorts a
  // copy at emit time, so its field is marked collectable.
  assert_eq(cfg.collect_mask[0], true)
}

///|
test "invalid percentile/op configs are refused with named reasons" {
  let out_of_range = config_error(
    config_with_aggregates(
      "[{\"op\":\"percentile\",\"field\":\"x\",\"p\":101,\"as\":\"p\"}]",
    ),
  )
  assert_true(out_of_range.contains("p must be an integer between 0 and 100"))
  let negative = config_error(
    config_with_aggregates(
      "[{\"op\":\"percentile\",\"field\":\"x\",\"p\":-1,\"as\":\"p\"}]",
    ),
  )
  assert_true(negative.contains("p must be an integer between 0 and 100"))
  let fractional = config_error(
    config_with_aggregates(
      "[{\"op\":\"percentile\",\"field\":\"x\",\"p\":50.5,\"as\":\"p\"}]",
    ),
  )
  assert_true(fractional.contains("p must be an integer between 0 and 100"))
  let missing = config_error(
    config_with_aggregates(
      "[{\"op\":\"percentile\",\"field\":\"x\",\"as\":\"p\"}]",
    ),
  )
  assert_true(missing.contains("p is required for percentile"))
  let misplaced = config_error(
    config_with_aggregates(
      "[{\"op\":\"avg\",\"field\":\"x\",\"p\":50,\"as\":\"a\"}]",
    ),
  )
  assert_true(misplaced.contains("p is only allowed for percentile"))
  let unknown = config_error(
    config_with_aggregates("[{\"op\":\"median\",\"field\":\"x\",\"as\":\"m\"}]"),
  )
  assert_true(
    unknown.contains(
      "op must be count, sum, avg, min, max, collect, stddev, var, stddevs, percentile or last_value",
    ),
  )
}

///|
test "old configs keep their signature; new ops extend it; percentile carries p" {
  let old_plain = parsed_config(
    "[{\"op\":\"count\",\"as\":\"cnt\"},{\"op\":\"avg\",\"field\":\"x\",\"as\":\"avg\"}]",
  )
  assert_eq(config_sig(old_plain), "tumbling|5000|5000|0|0|0|0|ts|epoch_ms|x")
  let old_ext = parsed_config(
    "[{\"op\":\"collect\",\"field\":\"x\",\"as\":\"c\"},{\"op\":\"stddev\",\"field\":\"x\",\"as\":\"s\"}]",
  )
  assert_eq(
    config_sig(old_ext),
    "tumbling|5000|5000|0|0|0|0|ts|epoch_ms|x|ext|collect:x:c|stddev:x:s",
  )
  let extended = parsed_config(
    "[{\"op\":\"var\",\"field\":\"x\",\"as\":\"v\"},{\"op\":\"stddevs\",\"field\":\"x\",\"as\":\"s\"},{\"op\":\"percentile\",\"field\":\"x\",\"p\":95,\"as\":\"p\"},{\"op\":\"last_value\",\"field\":\"x\",\"as\":\"l\"}]",
  )
  assert_eq(
    config_sig(extended),
    "tumbling|5000|5000|0|0|0|0|ts|epoch_ms|x|ext|var:x:v|stddevs:x:s|percentile:x:p:95|last_value:x:l",
  )
}

///|
test "var is population variance and stddevs is sample stddev" {
  let w = win_of([1.0, 4.0, 7.0])
  // mean 4, population variance 6, sample variance 6*3/2 = 9, sqrt = 3
  assert_eq(aggregate_value(agg_of("var", 0L), w), "6")
  assert_eq(aggregate_value(agg_of("stddevs", 0L), w), "3")
  let empty = new_win(1)
  assert_eq(aggregate_value(agg_of("var", 0L), empty), "null")
  assert_eq(aggregate_value(agg_of("stddevs", 0L), empty), "null")
  let single = win_of([7.0])
  assert_eq(aggregate_value(agg_of("var", 0L), single), "0")
  assert_eq(aggregate_value(agg_of("stddevs", 0L), single), "null")
}

///|
test "var and stddevs clamp negative floating error to zero" {
  let w = win_of([0.0, 0.0])
  let fs = w.stats[0]
  // Craft a state whose sumsq is too small for its sum: the naive variance
  // formula goes negative and must clamp to 0 instead of returning NaN.
  fs.nv = 2L
  fs.sum = 1.0e16
  fs.sumsq = 1.0
  assert_eq(aggregate_value(agg_of("var", 0L), w), "0")
  assert_eq(aggregate_value(agg_of("stddevs", 0L), w), "0")
}

///|
test "percentile is nearest-rank over sorted values including p 0 and 100" {
  let w = win_of([5.0, 1.0, 9.0, 3.0, 7.0])
  // sorted: [1, 3, 5, 7, 9]
  assert_eq(aggregate_value(agg_of("percentile", 0L), w), "1")
  assert_eq(aggregate_value(agg_of("percentile", 20L), w), "1")
  assert_eq(aggregate_value(agg_of("percentile", 40L), w), "3")
  assert_eq(aggregate_value(agg_of("percentile", 50L), w), "5")
  assert_eq(aggregate_value(agg_of("percentile", 60L), w), "5")
  assert_eq(aggregate_value(agg_of("percentile", 80L), w), "7")
  assert_eq(aggregate_value(agg_of("percentile", 95L), w), "9")
  assert_eq(aggregate_value(agg_of("percentile", 100L), w), "9")
  // collect stays in arrival order: percentile must sort a copy.
  assert_eq(aggregate_value(agg_of("collect", 0L), w), "[5,1,9,3,7]")
  let empty = new_win(1)
  assert_eq(aggregate_value(agg_of("percentile", 50L), empty), "null")
}

///|
test "last_value is the last numeric value and null when there is none" {
  let w = win_of([5.0, 1.0, 9.0])
  assert_eq(aggregate_value(agg_of("last_value", 0L), w), "9")
  let empty = new_win(1)
  assert_eq(aggregate_value(agg_of("last_value", 0L), empty), "null")
}
