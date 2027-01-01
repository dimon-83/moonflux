// SPDX-License-Identifier: Apache-2.0
// Whitebox tests of the pure timeout detector.

///|
fn cfg(timeout_ms : Int64, late : String) -> TimeoutConfig {
  TimeoutConfig::{
    time_field: "ts",
    time_format: "epoch_ms",
    timeout_ms,
    late,
  }
}

///|
fn rec(key : String, ts : Int64) -> @protocol.Record {
  @protocol.Record::{
    timestamp: 0L,
    key: @utf8.encode(key),
    value: @utf8.encode("{\"ts\":\{ts}}"),
    headers: [],
  }
}

///|
fn wm(ts : Int64) -> @protocol.Record {
  @protocol.Record::{
    timestamp: 0L,
    key: @utf8.encode(@operator.WATERMARK_KEY),
    value: @utf8.encode("{\"watermark\":\{ts}}"),
    headers: [],
  }
}

///|
fn fin() -> @protocol.Record {
  @protocol.Record::{
    timestamp: 0L,
    key: @utf8.encode(@operator.WATERMARK_KEY),
    value: @utf8.encode("{\"finish\":true}"),
    headers: [],
  }
}

///|
fn text_of(r : @protocol.Record) -> String {
  @utf8.decode_lossy(r.value[0:r.value.length()])
}

///|
fn unwrap(
  r : Result[(Array[@operator.StateEntry], Array[@protocol.Record]), String],
) -> (Array[@operator.StateEntry], Array[@protocol.Record]) {
  match r {
    Ok(v) => v
    Err(e) => abort("unexpected: \{e}")
  }
}

///|
test "config rejects missing/unknown/non-positive timeouts" {
  assert_true(timeout_parse_config(b"{}") is Err(_))
  assert_true(
    timeout_parse_config(b"{\"time_field\":\"ts\",\"timeout_ms\":0}") is Err(_),
  )
  assert_true(
    timeout_parse_config(
      b"{\"time_field\":\"ts\",\"timeout_ms\":10,\"nope\":1}",
    )
    is Err(_),
  )
  assert_true(
    timeout_parse_config(
      b"{\"time_field\":\"ts\",\"timeout_ms\":10,\"late\":\"skip\"}",
    )
    is Err(_),
  )
}

///|
test "one timeout per silent period, then recovery" {
  let c = cfg(1000L, "reject")
  let (s1, o1) = unwrap(
    timeout_process(c, [], [rec("a", 1000L), rec("b", 1500L)]),
  )
  assert_eq(o1.length(), 0)
  let (s2, o2) = unwrap(timeout_process(c, s1, [wm(2000L)]))
  // a's deadline (2000) is reached; b's (2500) is not.
  assert_eq(o2.length(), 1)
  assert_true(text_of(o2[0]).contains("\"status\":\"TIMEOUT\""))
  assert_true(text_of(o2[0]).contains("\"group\":\"a\""))
  let (s3, o3) = unwrap(timeout_process(c, s2, [wm(2500L)]))
  assert_eq(o3.length(), 1)
  assert_true(text_of(o3[0]).contains("\"group\":\"b\""))
  // A second watermark with no new event must not emit again.
  let (s4, o4) = unwrap(timeout_process(c, s3, [wm(9000L)]))
  assert_eq(o4.length(), 0)
  // Recovery when the key reports again after the timeout.
  let (s5, o5) = unwrap(timeout_process(c, s4, [rec("a", 9500L)]))
  assert_eq(o5.length(), 1)
  assert_true(text_of(o5[0]).contains("\"status\":\"RECOVERED\""))
  let (_, o6) = unwrap(timeout_process(c, s5, [wm(10499L)]))
  assert_eq(o6.length(), 0)
  let (_, o7) = unwrap(timeout_process(c, s5, [wm(10500L)]))
  assert_eq(o7.length(), 1)
  assert_true(text_of(o7[0]).contains("\"status\":\"TIMEOUT\""))
  let _ = s4
}

///|
test "late reject and drop policies" {
  let reject = cfg(100L, "reject")
  let (s1, _) = unwrap(timeout_process(reject, [], [rec("a", 1000L)]))
  let (s2, _) = unwrap(timeout_process(reject, s1, [wm(1500L)]))
  assert_true(timeout_process(reject, s2, [rec("a", 1499L)]) is Err(_))
  let drop = cfg(100L, "drop")
  let (d1, o1) = unwrap(timeout_process(drop, [], [rec("a", 1000L)]))
  assert_eq(o1.length(), 0)
  let (d2, _) = unwrap(timeout_process(drop, d1, [wm(1500L)]))
  let (d3, o3) = unwrap(timeout_process(drop, d2, [rec("a", 1499L)]))
  assert_eq(o3.length(), 0)
  assert_true(
    @utf8.decode_lossy(d3[0].value[0:d3[0].value.length()]).contains(
      "\"late_dropped\":1",
    ),
  )
}

///|
test "finish flushes pending silence once" {
  let c = cfg(1000L, "reject")
  let (s1, _) = unwrap(timeout_process(c, [], [rec("a", 1000L)]))
  let (s2, o2) = unwrap(timeout_process(c, s1, [fin()]))
  assert_eq(o2.length(), 1)
  assert_true(text_of(o2[0]).contains("\"trigger\":\"finish\""))
  assert_true(text_of(o2[0]).contains("\"deadline\":2000"))
  let (_, o3) = unwrap(timeout_process(c, s2, [fin()]))
  assert_eq(o3.length(), 0)
}
