// SPDX-License-Identifier: Apache-2.0
// Whitebox test for threshold-run event-time key TTL.

///|
fn thcfg(ttl : Int64) -> ThresholdConfig {
  match
    threshold_parse_config(
      @utf8.encode(
        "{\"value_field\":\"v\",\"time_field\":\"ts\",\"time_format\":\"epoch_ms\",\"op\":\"gt\",\"threshold\":10,\"bucket_ms\":1000,\"consecutive\":2,\"late\":\"reject\",\"event_firing\":\"F\",\"event_resolved\":\"R\",\"firing_status\":\"FIRING\",\"resolved_status\":\"RESOLVED\",\"key_ttl_ms\":\{ttl}}",
      ),
    ) {
    Ok(c) => c
    Err(e) => abort("threshold config rejected: \{e}")
  }
}

///|
fn threc(ts : Int64) -> @protocol.Record {
  @protocol.Record::{
    timestamp: 0L,
    key: @utf8.encode("point1"),
    value: @utf8.encode("{\"ts\":\{ts},\"v\":20}"),
    headers: [],
  }
}

///|
fn thwm(ts : Int64) -> @protocol.Record {
  @protocol.Record::{
    timestamp: 0L,
    key: @utf8.encode(@operator.WATERMARK_KEY),
    value: @utf8.encode("{\"watermark\":\{ts}}"),
    headers: [],
  }
}

///|
fn thunwrap(
  r : Result[(Array[@operator.StateEntry], Array[@protocol.Record]), String],
) -> (Array[@operator.StateEntry], Array[@protocol.Record]) {
  match r {
    Ok(v) => v
    Err(e) => abort("unexpected: \{e}")
  }
}

///|
test "threshold-run TTL expires state after last_ms + ttl and resets the run" {
  let c = thcfg(1000L)
  let (s1, o1) = thunwrap(threshold_process(c, [], [threc(1000L)]))
  assert_eq(o1.length(), 0)
  let (s2, o2) = thunwrap(threshold_process(c, s1, [thwm(1999L)]))
  assert_eq(o2.length(), 0)
  let (s3, o3) = thunwrap(threshold_process(c, s2, [threc(2000L)]))
  assert_eq(o3.length(), 1) // second in the run -> FIRING
  let (s4, o4) = thunwrap(threshold_process(c, s3, [thwm(2999L)]))
  assert_eq(o4.length(), 0)
  let (s5, o5) = thunwrap(threshold_process(c, s4, [thwm(3000L)]))
  assert_eq(o5.length(), 0)
  assert_true(s5.length() == 1 && s5[0].value.length() == 0)
  // After expiry the run restarts: one hit is not enough for consecutive=2.
  let (_, o6) = thunwrap(threshold_process(c, [], [threc(4000L)]))
  assert_eq(o6.length(), 0)
}

///|
test "threshold-run without TTL ignores watermark control records" {
  let c = thcfg(0L)
  let (s1, _) = thunwrap(threshold_process(c, [], [threc(1000L)]))
  let (s2, o2) = thunwrap(threshold_process(c, s1, [thwm(9999L)]))
  assert_eq(o2.length(), 0)
  assert_eq(s2.length(), 0)
}
