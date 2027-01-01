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
  AggSpec::{
    op,
    field: "x",
    alias: "out",
    field_idx: 0,
    p,
    span: 0L,
    offset: 0L,
  }
}

///|
fn rolling_agg(
  op : String,
  field_idx : Int32,
  span : Int64,
  offset : Int64,
  p : Int64,
) -> AggSpec {
  AggSpec::{ op, field: "x", alias: "out", field_idx, p, span, offset, }
}

///|
fn count_config(aggregates : String, count_size : Int64) -> String {
  let sb = StringBuilder()
  sb.write_string("{\"window\":\"count\",\"count_size\":")
  sb.write_string(count_size.to_string())
  sb.write_string(",\"count_interval\":1,\"aggregates\":")
  sb.write_string(aggregates)
  sb.write_string("}")
  sb.to_string()
}

///|
fn sliding_config(aggregates : String, window_ms : Int64) -> String {
  let sb = StringBuilder()
  sb.write_string(
    "{\"window\":\"sliding\",\"time_field\":\"ts\",\"time_format\":\"epoch_ms\",\"window_ms\":",
  )
  sb.write_string(window_ms.to_string())
  sb.write_string(",\"aggregates\":")
  sb.write_string(aggregates)
  sb.write_string("}")
  sb.to_string()
}

///|
fn dense_events(values : Array[Double]) -> Array[Array[Json]] {
  let rows : Array[Array[Json]] = []
  for v in values {
    rows.push([Json::number(v)])
  }
  rows
}

///|
fn sparse_events(values : Array[Double?]) -> Array[Array[Json]] {
  let rows : Array[Array[Json]] = []
  for v in values {
    match v {
      Some(x) => rows.push([Json::number(x)])
      None => rows.push([Json::null()])
    }
  }
  rows
}

///|
fn keyed(value : String) -> @protocol.Record {
  @protocol.Record::{
    timestamp: 0L,
    key: @utf8.encode("a"),
    value: @utf8.encode(value),
    headers: [],
  }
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
      "op must be count, sum, avg, min, max, collect, stddev, var, stddevs, percentile, last_value, mad, mse, slope, argmax, argmin or lag",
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

///|
test "rolling configs parse span/offset and reject unsupported shapes" {
  let cfg = match
    parse_text(
      count_config(
        "[{\"op\":\"avg\",\"field\":\"x\",\"as\":\"a5\",\"span\":5},{\"op\":\"lag\",\"field\":\"x\",\"as\":\"l6\",\"offset\":6},{\"op\":\"mad\",\"field\":\"x\",\"as\":\"m10\",\"span\":10},{\"op\":\"argmax\",\"field\":\"x\",\"as\":\"mx\",\"span\":26},{\"op\":\"argmin\",\"field\":\"x\",\"as\":\"mn\",\"span\":26},{\"op\":\"mse\",\"field\":\"x\",\"as\":\"q\",\"span\":20},{\"op\":\"slope\",\"field\":\"x\",\"as\":\"s\",\"span\":6},{\"op\":\"lag\",\"field\":\"x\",\"as\":\"l1\"}]",
        60L,
      ),
    ) {
    Ok(c) => c
    Err(e) => abort("rolling count config rejected: \{e}")
  }
  assert_eq(cfg.aggregates.length(), 8)
  assert_eq(cfg.aggregates[0].span, 5L)
  assert_eq(cfg.aggregates[1].offset, 6L)
  assert_eq(cfg.aggregates[2].span, 10L)
  assert_eq(cfg.aggregates[7].offset, 1L)
  let sliding = match
    parse_text(
      sliding_config(
        "[{\"op\":\"mad\",\"field\":\"x\",\"as\":\"m\",\"span\":3},{\"op\":\"lag\",\"field\":\"x\",\"as\":\"l\",\"offset\":2}]",
        1000L,
      ),
    ) {
    Ok(c) => c
    Err(e) => abort("rolling sliding config rejected: \{e}")
  }
  assert_eq(sliding.aggregates[0].span, 3L)

  let bad_span0 = config_error(
    count_config(
      "[{\"op\":\"avg\",\"field\":\"x\",\"as\":\"a\",\"span\":0}]", 60L,
    ),
  )
  assert_true(bad_span0.contains("span must be an integer between 1 and 1024"))
  let bad_span_frac = config_error(
    count_config(
      "[{\"op\":\"avg\",\"field\":\"x\",\"as\":\"a\",\"span\":2.5}]", 60L,
    ),
  )
  assert_true(
    bad_span_frac.contains("span must be an integer between 1 and 1024"),
  )
  let bad_span_big = config_error(
    count_config(
      "[{\"op\":\"avg\",\"field\":\"x\",\"as\":\"a\",\"span\":61}]", 60L,
    ),
  )
  assert_true(bad_span_big.contains("span must be at most count_size (60)"))
  let bad_time_mad = config_error(
    config_with_aggregates("[{\"op\":\"mad\",\"field\":\"x\",\"as\":\"m\"}]"),
  )
  assert_true(bad_time_mad.contains("require window count or sliding"))
  let bad_time_span = config_error(
    config_with_aggregates(
      "[{\"op\":\"avg\",\"field\":\"x\",\"as\":\"a\",\"span\":2}]",
    ),
  )
  assert_true(bad_time_span.contains("require window count or sliding"))
  let bad_offset = config_error(
    count_config(
      "[{\"op\":\"avg\",\"field\":\"x\",\"as\":\"a\",\"offset\":2}]", 60L,
    ),
  )
  assert_true(bad_offset.contains("offset is only allowed for lag"))
  let bad_offset_neg = config_error(
    count_config(
      "[{\"op\":\"lag\",\"field\":\"x\",\"as\":\"l\",\"offset\":-1}]", 60L,
    ),
  )
  assert_true(
    bad_offset_neg.contains("offset must be an integer between 0 and 1024"),
  )
}

///|
test "rolling operators produce mbel-equivalent dense-window values" {
  let events = dense_events([1.0, 2.0, 3.0, 4.0, 5.0])
  assert_eq(
    rolling_aggregate_value(rolling_agg("avg", 0, 0L, 0L, 0L), events),
    "3",
  )
  assert_eq(
    rolling_aggregate_value(rolling_agg("sum", 0, 0L, 0L, 0L), events),
    "15",
  )
  assert_eq(
    rolling_aggregate_value(rolling_agg("min", 0, 0L, 0L, 0L), events),
    "1",
  )
  assert_eq(
    rolling_aggregate_value(rolling_agg("max", 0, 0L, 0L, 0L), events),
    "5",
  )
  assert_eq(
    rolling_aggregate_value(rolling_agg("count", 0, 0L, 0L, 0L), events),
    "5",
  )
  assert_eq(
    rolling_aggregate_value(rolling_agg("count", -1, 0L, 0L, 0L), events),
    "5",
  )
  assert_eq(
    rolling_aggregate_value(rolling_agg("last_value", 0, 0L, 0L, 0L), events),
    "5",
  )
  assert_eq(
    rolling_aggregate_value(rolling_agg("collect", 0, 0L, 0L, 0L), events),
    "[1,2,3,4,5]",
  )
  assert_eq(
    rolling_aggregate_value(rolling_agg("mad", 0, 0L, 0L, 0L), events),
    "1.2",
  )
  assert_eq(
    rolling_aggregate_value(rolling_agg("mse", 0, 0L, 0L, 0L), events),
    "2",
  )
  assert_eq(
    rolling_aggregate_value(rolling_agg("slope", 0, 0L, 0L, 0L), events),
    "1",
  )
  assert_eq(
    rolling_aggregate_value(rolling_agg("argmax", 0, 0L, 0L, 0L), events),
    "4",
  )
  assert_eq(
    rolling_aggregate_value(rolling_agg("argmin", 0, 0L, 0L, 0L), events),
    "0",
  )
  assert_eq(
    rolling_aggregate_value(rolling_agg("lag", 0, 0L, 0L, 0L), events),
    "5",
  )
  assert_eq(
    rolling_aggregate_value(rolling_agg("lag", 0, 0L, 1L, 0L), events),
    "4",
  )
  assert_eq(
    rolling_aggregate_value(rolling_agg("lag", 0, 0L, 4L, 0L), events),
    "1",
  )
  assert_eq(
    rolling_aggregate_value(rolling_agg("lag", 0, 0L, 5L, 0L), events),
    "null",
  )
  assert_eq(
    rolling_aggregate_value(rolling_agg("var", 0, 0L, 0L, 0L), events),
    "2",
  )
  assert_eq(
    rolling_aggregate_value(rolling_agg("stddev", 0, 0L, 0L, 0L), events),
    sqrt_double(2.0).to_string(),
  )
  assert_eq(
    rolling_aggregate_value(rolling_agg("stddevs", 0, 0L, 0L, 0L), events),
    sqrt_double(2.5).to_string(),
  )
  assert_eq(
    rolling_aggregate_value(rolling_agg("percentile", 0, 0L, 0L, 50L), events),
    "3",
  )
  // span=3: only [3,4,5] participates
  assert_eq(
    rolling_aggregate_value(rolling_agg("avg", 0, 3L, 0L, 0L), events),
    "4",
  )
  assert_eq(
    rolling_aggregate_value(rolling_agg("sum", 0, 3L, 0L, 0L), events),
    "12",
  )
  assert_eq(
    rolling_aggregate_value(rolling_agg("count", -1, 3L, 0L, 0L), events),
    "3",
  )
  assert_eq(
    rolling_aggregate_value(rolling_agg("mad", 0, 3L, 0L, 0L), events),
    (2.0 / 3.0).to_string(),
  )
  assert_eq(
    rolling_aggregate_value(rolling_agg("mse", 0, 3L, 0L, 0L), events),
    (2.0 / 3.0).to_string(),
  )
  assert_eq(
    rolling_aggregate_value(rolling_agg("slope", 0, 3L, 0L, 0L), events),
    "1",
  )
  assert_eq(
    rolling_aggregate_value(rolling_agg("argmax", 0, 3L, 0L, 0L), events),
    "2",
  )
  assert_eq(
    rolling_aggregate_value(rolling_agg("lag", 0, 3L, 2L, 0L), events),
    "3",
  )
  assert_eq(
    rolling_aggregate_value(rolling_agg("lag", 0, 3L, 3L, 0L), events),
    "null",
  )
}

///|
test "rolling operators skip nulls but span still bounds recent rows" {
  let events = sparse_events([Some(1.0), None, Some(3.0), Some(5.0)])
  assert_eq(
    rolling_aggregate_value(rolling_agg("count", 0, 0L, 0L, 0L), events),
    "3",
  )
  assert_eq(
    rolling_aggregate_value(rolling_agg("count", -1, 0L, 0L, 0L), events),
    "4",
  )
  assert_eq(
    rolling_aggregate_value(rolling_agg("collect", 0, 0L, 0L, 0L), events),
    "[1,3,5]",
  )
  assert_eq(
    rolling_aggregate_value(rolling_agg("avg", 0, 0L, 0L, 0L), events),
    "3",
  )
  assert_eq(
    rolling_aggregate_value(rolling_agg("last_value", 0, 0L, 0L, 0L), events),
    "5",
  )
  assert_eq(
    rolling_aggregate_value(rolling_agg("argmax", 0, 0L, 0L, 0L), events),
    "2",
  )
  assert_eq(
    rolling_aggregate_value(rolling_agg("argmin", 0, 0L, 0L, 0L), events),
    "0",
  )
  assert_eq(
    rolling_aggregate_value(rolling_agg("lag", 0, 0L, 0L, 0L), events),
    "5",
  )
  assert_eq(
    rolling_aggregate_value(rolling_agg("lag", 0, 0L, 1L, 0L), events),
    "3",
  )
  assert_eq(
    rolling_aggregate_value(rolling_agg("lag", 0, 0L, 2L, 0L), events),
    "1",
  )
  assert_eq(
    rolling_aggregate_value(rolling_agg("lag", 0, 0L, 3L, 0L), events),
    "null",
  )
  assert_eq(
    rolling_aggregate_value(rolling_agg("slope", 0, 0L, 0L, 0L), events),
    "2",
  )
  assert_eq(
    rolling_aggregate_value(rolling_agg("mad", 0, 0L, 0L, 0L), events),
    (4.0 / 3.0).to_string(),
  )
  assert_eq(
    rolling_aggregate_value(rolling_agg("mse", 0, 0L, 0L, 0L), events),
    (8.0 / 3.0).to_string(),
  )
  // span=3 selects [null, 3, 5]; count(no field) counts rows, others skip
  // null and see [3, 5].
  assert_eq(
    rolling_aggregate_value(rolling_agg("count", -1, 3L, 0L, 0L), events),
    "3",
  )
  assert_eq(
    rolling_aggregate_value(rolling_agg("count", 0, 3L, 0L, 0L), events),
    "2",
  )
  assert_eq(
    rolling_aggregate_value(rolling_agg("avg", 0, 3L, 0L, 0L), events),
    "4",
  )
  assert_eq(
    rolling_aggregate_value(rolling_agg("collect", 0, 3L, 0L, 0L), events),
    "[3,5]",
  )
  assert_eq(
    rolling_aggregate_value(rolling_agg("lag", 0, 3L, 1L, 0L), events),
    "3",
  )
  assert_eq(
    rolling_aggregate_value(rolling_agg("lag", 0, 3L, 2L, 0L), events),
    "null",
  )
}

///|
test "rolling direct values agree with the existing Stats path for full windows" {
  let w = win_of([1.0, 4.0, 7.0])
  let events = dense_events([1.0, 4.0, 7.0])
  let ops : Array[String] = [
    "sum", "avg", "min", "max", "collect", "stddev", "var", "stddevs", "last_value",
  ]
  for op in ops {
    let agg = agg_of(op, 0L)
    assert_eq(rolling_aggregate_value(agg, events), aggregate_value(agg, w))
  }
  let p50 = agg_of("percentile", 50L)
  assert_eq(rolling_aggregate_value(p50, events), aggregate_value(p50, w))
  let p100 = agg_of("percentile", 100L)
  assert_eq(rolling_aggregate_value(p100, events), aggregate_value(p100, w))
  let cnt = rolling_agg("count", -1, 0L, 0L, 0L)
  assert_eq(rolling_aggregate_value(cnt, events), "3")
}

///|
test "rolling count window works across batch state recovery" {
  let cfg = match
    parse_text(
      count_config(
        "[{\"op\":\"count\",\"as\":\"rows\"},{\"op\":\"avg\",\"field\":\"x\",\"as\":\"a2\",\"span\":2},{\"op\":\"lag\",\"field\":\"x\",\"as\":\"prev\",\"offset\":1},{\"op\":\"mad\",\"field\":\"x\",\"as\":\"m2\",\"span\":2}]",
        3L,
      ),
    ) {
    Ok(c) => c
    Err(e) => abort("resume config rejected: \{e}")
  }
  let all5 = [
    keyed("{\"x\":1}"),
    keyed("{\"x\":2}"),
    keyed("{\"x\":3}"),
    keyed("{\"x\":4}"),
    keyed("{\"x\":5}"),
  ]
  let fresh_out = match aggregate_process(cfg, [], all5) {
    Ok((_u, out)) => out
    Err(e) => abort("fresh rolling count run failed: \{e}")
  }
  assert_eq(fresh_out.length(), 3)
  assert_true(@utf8.decode_lossy(fresh_out[0].value).contains("\"rows\":3"))
  assert_true(@utf8.decode_lossy(fresh_out[0].value).contains("\"a2\":2.5"))
  assert_true(@utf8.decode_lossy(fresh_out[0].value).contains("\"prev\":2"))
  assert_true(@utf8.decode_lossy(fresh_out[0].value).contains("\"m2\":0.5"))
  let first4 = [all5[0], all5[1], all5[2], all5[3]]
  let (updates, _out4) = match aggregate_process(cfg, [], first4) {
    Ok(pair) => pair
    Err(e) => abort("first rolling count run failed: \{e}")
  }
  assert_eq(updates.length(), 1)
  let out5 = match aggregate_process(cfg, updates, [all5[4]]) {
    Ok((_u, out)) => out
    Err(e) => abort("resumed rolling count run failed: \{e}")
  }
  assert_eq(out5.length(), 1)
  assert_eq(
    @utf8.decode_lossy(out5[0].value),
    @utf8.decode_lossy(fresh_out[2].value),
  )
}

///|
test "rolling sliding window emits per-row spans over retained rows" {
  let cfg = match
    parse_text(
      sliding_config(
        "[{\"op\":\"avg\",\"field\":\"x\",\"as\":\"a2\",\"span\":2},{\"op\":\"lag\",\"field\":\"x\",\"as\":\"prev\",\"offset\":1}]",
        1000L,
      ),
    ) {
    Ok(c) => c
    Err(e) => abort("sliding rolling config rejected: \{e}")
  }
  let recs = [
    keyed("{\"ts\":0,\"x\":1}"),
    keyed("{\"ts\":100,\"x\":2}"),
    keyed("{\"ts\":200,\"x\":3}"),
    keyed("{\"ts\":1500,\"x\":4}"),
  ]
  let out = match aggregate_process(cfg, [], recs) {
    Ok((_u, out)) => out
    Err(e) => abort("sliding rolling run failed: \{e}")
  }
  assert_eq(out.length(), 4)
  let row2 = @utf8.decode_lossy(out[2].value)
  assert_true(row2.contains("\"a2\":2.5"))
  assert_true(row2.contains("\"prev\":2"))
  let row3 = @utf8.decode_lossy(out[3].value)
  assert_true(row3.contains("\"a2\":4"))
  assert_true(row3.contains("\"prev\":null"))
}

///|
fn ttl_agg_cfg() -> AggConfig {
  match
    parse_text(
      "{\"window\":\"tumbling\",\"time_field\":\"ts\",\"time_format\":\"epoch_ms\",\"window_ms\":1000,\"aggregates\":[{\"op\":\"count\",\"as\":\"cnt\"}],\"key_ttl_ms\":1000}",
    ) {
    Ok(c) => c
    Err(e) => abort("aggregate TTL config rejected: \{e}")
  }
}

///|
fn ttunwrap(
  r : Result[(Array[@operator.StateEntry], Array[@protocol.Record]), String],
) -> (Array[@operator.StateEntry], Array[@protocol.Record]) {
  match r {
    Ok(v) => v
    Err(e) => abort("unexpected: \{e}")
  }
}

///|
test "aggregate TTL tombstones a group at last_ts + key_ttl_ms" {
  let c = ttl_agg_cfg()
  let rec = @protocol.Record::{
    timestamp: 0L,
    key: @utf8.encode("g"),
    value: @utf8.encode("{\"ts\":1000,\"v\":1}"),
    headers: [],
  }
  let wm = @protocol.Record::{
    timestamp: 0L,
    key: @utf8.encode(@operator.WATERMARK_KEY),
    value: @utf8.encode("{\"watermark\":2000}"),
    headers: [],
  }
  let (s1, _o1) = ttunwrap(aggregate_process(c, [], [rec]))
  let (s2, o2) = ttunwrap(aggregate_process(c, s1, [wm]))
  assert_eq(o2.length(), 1) // window 0..1000 closes at wm 2000
  assert_true(s2.length() == 1 && s2[0].value.length() == 0)
}

///|
test "aggregate count windows reject key_ttl_ms" {
  assert_true(
    parse_text(
      "{\"window\":\"count\",\"count_size\":2,\"aggregates\":[{\"op\":\"count\",\"as\":\"cnt\"}],\"key_ttl_ms\":1000}",
    )
    is Err(_),
  )
}
