// SPDX-License-Identifier: Apache-2.0
// Whitebox tests for std.timeseries event-time key TTL.

///|
fn tcfg(ttl : Int64) -> TsConfig {
  match
    timeseries_parse_config(
      @utf8.encode(
        "{\"time_field\":\"ts\",\"time_format\":\"epoch_ms\",\"key_ttl_ms\":\{ttl},\"columns\":[{\"op\":\"rate\",\"field\":\"v\",\"as\":\"r\"}]}",
      ),
    ) {
    Ok(c) => c
    Err(e) => abort("timeseries config rejected: \{e}")
  }
}

///|
fn trec(key : String, ts : Int64, v : Int64) -> @protocol.Record {
  @protocol.Record::{
    timestamp: 0L,
    key: @utf8.encode(key),
    value: @utf8.encode("{\"ts\":\{ts},\"v\":\{v}}"),
    headers: [],
  }
}

///|
fn twm(ts : Int64) -> @protocol.Record {
  @protocol.Record::{
    timestamp: 0L,
    key: @utf8.encode(@operator.WATERMARK_KEY),
    value: @utf8.encode("{\"watermark\":\{ts}}"),
    headers: [],
  }
}

///|
fn tunwrap(
  r : Result[(Array[@operator.StateEntry], Array[@protocol.Record]), String],
) -> (Array[@operator.StateEntry], Array[@protocol.Record]) {
  match r {
    Ok(v) => v
    Err(e) => abort("unexpected: \{e}")
  }
}

///|
test "timeseries TTL tombstones a key at last_ts + ttl and starts a new series" {
  let c = tcfg(1000L)
  let (s1, o1) = tunwrap(timeseries_process(c, [], [trec("a", 1000L, 10L)]))
  assert_eq(o1.length(), 1)
  let (s2, o2) = tunwrap(timeseries_process(c, s1, [trec("a", 2000L, 20L)]))
  assert_eq(o2.length(), 1)
  let (s3, o3) = tunwrap(timeseries_process(c, s2, [twm(2999L)]))
  assert_eq(o3.length(), 0)
  let (s4, o4) = tunwrap(timeseries_process(c, s3, [twm(3000L)]))
  assert_eq(o4.length(), 0)
  assert_true(s4.length() == 1 && s4[0].value.length() == 0)
  let (_, o5) = tunwrap(timeseries_process(c, [], [trec("a", 4000L, 30L)]))
  assert_eq(o5.length(), 1)
  assert_eq(
    @utf8.decode_lossy(o5[0].value[0:o5[0].value.length()]),
    "{\"ts\":4000,\"v\":30,\"r\":null}",
  )
}

///|
test "timeseries without TTL ignores watermark control records" {
  let c = tcfg(0L)
  let (s1, o1) = tunwrap(timeseries_process(c, [], [trec("a", 1000L, 10L)]))
  assert_eq(o1.length(), 1)
  let (s2, o2) = tunwrap(timeseries_process(c, s1, [twm(9999L)]))
  assert_eq(o2.length(), 0)
  // TTL disabled: the control record is ignored and no state is rewritten.
  assert_eq(s2.length(), 0)
}

///|
test "timeseries TTL config validation" {
  assert_true(
    timeseries_parse_config(
      @utf8.encode(
        "{\"time_field\":\"ts\",\"key_ttl_ms\":-1,\"columns\":[{\"op\":\"rate\",\"field\":\"v\",\"as\":\"r\"}]}",
      ),
    )
    is Err(_),
  )
}
