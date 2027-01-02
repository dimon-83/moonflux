// SPDX-License-Identifier: Apache-2.0
// Whitebox tests for counter event-time key TTL.

///|
fn ccfg(json : String) -> CounterConfig {
  match counter_config_from_bytes(@utf8.encode(json)) {
    Ok(c) => c
    Err(e) => abort("counter config rejected: \{e}")
  }
}

///|
fn crec(key : String, ts : Int64) -> @protocol.Record {
  @protocol.Record::{
    timestamp: 0L,
    key: @utf8.encode(key),
    value: @utf8.encode("{\"ts\":\{ts}}"),
    headers: [],
  }
}

///|
fn cwm(ts : Int64) -> @protocol.Record {
  @protocol.Record::{
    timestamp: 0L,
    key: @utf8.encode(@operator.WATERMARK_KEY),
    value: @utf8.encode("{\"watermark\":\{ts}}"),
    headers: [],
  }
}

///|
fn cunwrap(
  r : Result[(Array[@operator.StateEntry], Array[@protocol.Record]), String],
) -> (Array[@operator.StateEntry], Array[@protocol.Record]) {
  match r {
    Ok(v) => v
    Err(e) => abort("unexpected error: \{e}")
  }
}

///|
fn cvalue(r : @protocol.Record) -> String {
  @utf8.decode_lossy(r.value[0:r.value.length()])
}

///|
test "empty counter config keeps legacy decimal counts and ignores control" {
  let c = ccfg("{}")
  let (s, o) = cunwrap(
    counter_process_with_config(c, [], [crec("a", 1), crec("a", 2), cwm(9)]),
  )
  assert_eq(o.length(), 2)
  assert_eq(cvalue(o[0]), "1")
  assert_eq(cvalue(o[1]), "2")
  assert_eq(s.length(), 1)
  assert_eq(@utf8.decode_lossy(s[0].value[0:s[0].value.length()]), "2")
}

///|
test "counter key_ttl_ms 0 is accepted as TTL-disabled and keeps legacy decimal state" {
  let c = ccfg("{\"time_field\":\"ts\",\"key_ttl_ms\":0}")
  assert_false(c.enabled)
  let (s, o) = cunwrap(
    counter_process_with_config(c, [], [crec("a", 1), crec("a", 2), cwm(9)]),
  )
  assert_eq(o.length(), 2)
  assert_eq([cvalue(o[0]), cvalue(o[1])], ["1", "2"])
  assert_eq(s.length(), 1)
  assert_eq(@utf8.decode_lossy(s[0].value[0:s[0].value.length()]), "2")
  // The watermark control record is ignored: the state stays decimal (not
  // TTL JSON) and the count keeps incrementing rather than expiring.
  let (s2, o2) = cunwrap(
    counter_process_with_config(c, s, [cwm(9999), crec("a", 10000)]),
  )
  assert_eq([cvalue(o2[0])], ["3"])
  assert_eq(@utf8.decode_lossy(s2[0].value[0:s2[0].value.length()]), "3")
}

///|
test "counter TTL resets the count after expiry and continues before it" {
  let c = ccfg("{\"time_field\":\"ts\",\"key_ttl_ms\":1000}")
  let (s1, o1) = cunwrap(
    counter_process_with_config(c, [], [crec("a", 1000), crec("a", 1500)]),
  )
  assert_eq([cvalue(o1[0]), cvalue(o1[1])], ["1", "2"])
  let (s2, _) = cunwrap(counter_process_with_config(c, s1, [cwm(2499)]))
  let (s3, o3) = cunwrap(counter_process_with_config(c, s2, [crec("a", 2600)]))
  assert_eq(cvalue(o3[0]), "3")
  let (s4, _) = cunwrap(counter_process_with_config(c, s3, [cwm(3600)]))
  assert_true(s4.length() == 1 && s4[0].value.length() == 0)
  // Fresh state after the tombstone starts from 0 and emits 1.
  let (_, o5) = cunwrap(counter_process_with_config(c, [], [crec("a", 4000)]))
  assert_eq(cvalue(o5[0]), "1")
}

///|
test "counter TTL late reject and drop" {
  let reject = ccfg("{\"time_field\":\"ts\",\"key_ttl_ms\":10000}")
  let (s1, _) = cunwrap(
    counter_process_with_config(reject, [], [crec("a", 1000)]),
  )
  let (s2, _) = cunwrap(counter_process_with_config(reject, s1, [cwm(5000)]))
  assert_true(
    counter_process_with_config(reject, s2, [crec("a", 4000)]) is Err(_),
  )
  let drop = ccfg(
    "{\"time_field\":\"ts\",\"key_ttl_ms\":10000,\"late\":\"drop\"}",
  )
  let (_, o) = cunwrap(
    counter_process_with_config(drop, s2, [crec("a", 4000), crec("a", 6000)]),
  )
  assert_eq(o.length(), 1)
  assert_eq(cvalue(o[0]), "2")
}

///|
test "counter config rejects unknown keys and missing time_field" {
  assert_true(counter_config_from_bytes(b"{\"x\":1}") is Err(_))
  assert_true(counter_config_from_bytes(b"{\"key_ttl_ms\":1000}") is Err(_))
  assert_true(counter_config_from_bytes(b"{\"key_ttl_ms\":0}") is Err(_))
  assert_true(counter_config_from_bytes(b"{\"time_field\":\"ts\"}") is Err(_))
  assert_true(
    counter_config_from_bytes(b"{\"time_field\":\"ts\",\"key_ttl_ms\":-1}")
    is Err(_),
  )
  assert_true(
    counter_config_from_bytes(b"{\"time_field\":\"ts\",\"key_ttl_ms\":1000}")
    is Ok(_),
  )
}
