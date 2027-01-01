// SPDX-License-Identifier: Apache-2.0
// Whitebox tests for std.analytic event-time key TTL.

///|
fn acfg() -> AnalyticConfig {
  match
    analytic_parse_config(
      b"{\"columns\":[{\"op\":\"acc_count\",\"field\":\"v\",\"as\":\"c\"}],\"key_ttl_ms\":1000,\"time_field\":\"ts\",\"time_format\":\"epoch_ms\"}",
    ) {
    Ok(c) => c
    Err(e) => abort("analytic TTL config rejected: \{e}")
  }
}

///|
fn arec(ts : Int64, v : Int64) -> @protocol.Record {
  @protocol.Record::{
    timestamp: 0L,
    key: @utf8.encode("g"),
    value: @utf8.encode("{\"ts\":\{ts},\"v\":\{v}}"),
    headers: [],
  }
}

///|
fn awm(ts : Int64) -> @protocol.Record {
  @protocol.Record::{
    timestamp: 0L,
    key: @utf8.encode(@operator.WATERMARK_KEY),
    value: @utf8.encode("{\"watermark\":\{ts}}"),
    headers: [],
  }
}

///|
fn aunwrap(
  r : Result[(Array[@operator.StateEntry], Array[@protocol.Record]), String],
) -> (Array[@operator.StateEntry], Array[@protocol.Record]) {
  match r {
    Ok(v) => v
    Err(e) => abort("unexpected: \{e}")
  }
}

///|
test "analytic TTL tombstones after last_ts + ttl and restarts counting" {
  let c = acfg()
  let (s1, o1) = aunwrap(analytic_process(c, [], [arec(1000L, 5L)]))
  assert_eq(o1.length(), 1)
  let st1 = @utf8.decode_lossy(s1[0].value[0:s1[0].value.length()])
  assert_true(st1.contains("\"v\":2"))
  assert_true(st1.contains("\"last_ts\":1000"))
  let (s2, o2) = aunwrap(analytic_process(c, s1, [awm(1999L)]))
  assert_eq(o2.length(), 0)
  let (s3, o3) = aunwrap(analytic_process(c, s2, [awm(2000L)]))
  assert_eq(o3.length(), 0)
  assert_true(s3.length() == 1 && s3[0].value.length() == 0)
  let (_, o4) = aunwrap(analytic_process(c, [], [arec(3000L, 7L)]))
  assert_eq(o4.length(), 1)
  assert_true(
    @utf8.decode_lossy(o4[0].value[0:o4[0].value.length()]).contains("\"c\":1"),
  )
}

///|
test "analytic without TTL ignores watermark and config validation" {
  let c = match
    analytic_parse_config(
      b"{\"columns\":[{\"op\":\"acc_count\",\"field\":\"v\",\"as\":\"c\"}]}",
    ) {
    Ok(c) => c
    Err(e) => abort("analytic config rejected: \{e}")
  }
  let (s1, _) = aunwrap(analytic_process(c, [], [arec(1000L, 5L)]))
  let (s2, o2) = aunwrap(analytic_process(c, s1, [awm(9999L)]))
  assert_eq(o2.length(), 0)
  assert_eq(s2.length(), 0)
  assert_true(
    analytic_parse_config(
      b"{\"columns\":[{\"op\":\"acc_count\",\"field\":\"v\",\"as\":\"c\"}],\"key_ttl_ms\":1000}",
    )
    is Err(_),
  )
}
