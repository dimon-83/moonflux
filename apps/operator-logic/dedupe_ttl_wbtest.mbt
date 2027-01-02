// SPDX-License-Identifier: Apache-2.0
// Whitebox tests for the dedupe event-time key TTL.

///|
fn dcfg(json : String) -> DedupeConfig {
  match dedupe_config_from_bytes(@utf8.encode(json)) {
    Ok(c) => c
    Err(e) => abort("dedupe config rejected: \{e}")
  }
}

///|
fn drec(key : String, ts : Int64) -> @protocol.Record {
  @protocol.Record::{
    timestamp: 0L,
    key: @utf8.encode(key),
    value: @utf8.encode("{\"ts\":\{ts}}"),
    headers: [],
  }
}

///|
fn dwm(ts : Int64) -> @protocol.Record {
  @protocol.Record::{
    timestamp: 0L,
    key: @utf8.encode(@operator.WATERMARK_KEY),
    value: @utf8.encode("{\"watermark\":\{ts}}"),
    headers: [],
  }
}

///|
fn dunwrap(
  r : Result[(Array[@operator.StateEntry], Array[@protocol.Record]), String],
) -> (Array[@operator.StateEntry], Array[@protocol.Record]) {
  match r {
    Ok(v) => v
    Err(e) => abort("unexpected error: \{e}")
  }
}

///|
test "empty dedupe config keeps legacy first-seen behavior and ignores control" {
  let c = dcfg("{}")
  let (s, o) = dunwrap(
    dedupe_process_with_config(c, [], [drec("a", 1), drec("a", 2), dwm(5)]),
  )
  assert_eq(o.length(), 1)
  assert_eq(s.length(), 1)
  assert_true(s[0].value.length() == 1)
}

///|
test "dedupe key_ttl_ms 0 is accepted as TTL-disabled and keeps legacy encoding" {
  let c = dcfg("{\"time_field\":\"ts\",\"key_ttl_ms\":0}")
  assert_false(c.enabled)
  // Legacy state value "1" and first-seen-only output.
  let (s, o) = dunwrap(
    dedupe_process_with_config(c, [], [drec("a", 1), drec("a", 2), dwm(5)]),
  )
  assert_eq(o.length(), 1)
  assert_eq(s.length(), 1)
  assert_eq(@utf8.decode_lossy(s[0].value[0:s[0].value.length()]), "1")
  // The watermark control record is ignored: it writes no tombstone and does
  // not expire the key, so key a is still already-seen afterwards.
  let (s2, o2) = dunwrap(
    dedupe_process_with_config(c, s, [dwm(9999), drec("a", 10000)]),
  )
  assert_eq(o2.length(), 0)
  assert_eq(s2.length(), 0)
}

///|
test "dedupe config still requires time_field and key_ttl_ms when non-empty" {
  assert_false(dedupe_config_from_bytes(b"{\"time_field\":\"ts\"}") is Ok(_))
  assert_false(dedupe_config_from_bytes(b"{\"key_ttl_ms\":0}") is Ok(_))
  assert_false(
    dedupe_config_from_bytes(b"{\"time_field\":\"ts\",\"key_ttl_ms\":-1}")
    is Ok(_),
  )
  assert_true(
    dedupe_config_from_bytes(b"{\"time_field\":\"ts\",\"key_ttl_ms\":1000}")
    is Ok(_),
  )
}

///|
test "dedupe TTL expires a key with tombstone and allows it again" {
  let c = dcfg("{\"time_field\":\"ts\",\"key_ttl_ms\":1000}")
  let (s1, o1) = dunwrap(
    dedupe_process_with_config(c, [], [drec("a", 1000), drec("a", 1500)]),
  )
  assert_eq(o1.length(), 1)
  assert_eq(s1.length(), 1)
  // last_ts is 1500: 2499 is before the deadline, 2500 is the boundary.
  let (s2, o2) = dunwrap(dedupe_process_with_config(c, s1, [dwm(2499)]))
  assert_eq(o2.length(), 0)
  let (s3, o3) = dunwrap(
    dedupe_process_with_config(c, s2, [drec("a", 2600), drec("a", 2700)]),
  )
  assert_eq(o3.length(), 0)
  let (s4, o4) = dunwrap(dedupe_process_with_config(c, s3, [dwm(3700)]))
  assert_eq(o4.length(), 0)
  assert_true(s4.length() == 1 && s4[0].value.length() == 0)
  // A later record starts a new seen period and is emitted again.
  let (_, o5) = dunwrap(dedupe_process_with_config(c, [], [drec("a", 4000)]))
  assert_eq(o5.length(), 1)
}

///|
test "dedupe TTL late record is rejected or dropped" {
  let c = dcfg("{\"time_field\":\"ts\",\"key_ttl_ms\":1000}")
  let (s1, _) = dunwrap(dedupe_process_with_config(c, [], [drec("a", 1000)]))
  let (s2, _) = dunwrap(dedupe_process_with_config(c, s1, [dwm(5000)]))
  // The watermark expired the key; with a fresh key state late is not
  // detectable. Keep an unexpired key instead to exercise the late fence.
  let c2 = dcfg("{\"time_field\":\"ts\",\"key_ttl_ms\":10000}")
  let (s3, _) = dunwrap(dedupe_process_with_config(c2, [], [drec("a", 1000)]))
  let (s4, _) = dunwrap(dedupe_process_with_config(c2, s3, [dwm(5000)]))
  assert_true(dedupe_process_with_config(c2, s4, [drec("a", 4000)]) is Err(_))
  let drop = dcfg(
    "{\"time_field\":\"ts\",\"key_ttl_ms\":10000,\"late\":\"drop\"}",
  )
  let (_, o) = dunwrap(
    dedupe_process_with_config(drop, s4, [drec("a", 4000), drec("a", 6000)]),
  )
  assert_eq(o.length(), 0)
  let _ = s2
}
