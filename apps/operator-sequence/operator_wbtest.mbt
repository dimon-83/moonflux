// SPDX-License-Identifier: Apache-2.0
// Whitebox tests for the sequence operator's state v2 / key-TTL helpers.

///|
fn ttl_cfg(within_ms : Int64, key_ttl_ms : Int64) -> SeqConfig {
  let c = default_config()
  c.time_field = "ts"
  c.within_ms = within_ms
  c.key_ttl_ms = key_ttl_ms
  c.steps = [
    StepSpec::{
      predicates: [
        Predicate::{
          field: "e",
          op: "any",
          value: Json::null(),
          has_value: false,
        },
      ],
      captures: [],
      absent: false,
      repeat_min: 1,
      repeat_max: 1,
    },
  ]
  c
}

///|
test "sequence state v2 round-trips last_ts and still accepts v1" {
  let c = ttl_cfg(100L, 1000L)
  let ks = new_key_state()
  ks.wm = 9000L
  ks.last_ts = 2000L
  let text = match state_text(c, ks) {
    Ok(t) => t
    Err(e) => abort("state_text failed: \{e}")
  }
  assert_true(text.contains("\"v\":3"))
  assert_true(text.contains("\"last_ts\":2000"))
  let back = match parse_state(c, text) {
    Ok(s) => s
    Err(e) => abort("parse_state v2 failed: \{e}")
  }
  assert_eq(back.last_ts, 2000L)
  assert_eq(back.wm, 9000L)
  let v1 = "{\"v\":1,\"sig\":" +
    signature_of(c).stringify() +
    ",\"wm\":5000,\"seq\":0,\"late_dropped\":0,\"expired\":0,\"attempts\":[]}"
  let old = match parse_state(c, v1) {
    Ok(s) => s
    Err(e) => abort("parse_state v1 failed: \{e}")
  }
  assert_eq(old.last_ts, 5000L)
}

///|
test "control_ttl_expired fires only after last_ts + ttl at a watermark" {
  let c = ttl_cfg(100L, 1000L)
  let ks = new_key_state()
  ks.last_ts = 2000L
  ks.wm = 2500L
  assert_true(!control_ttl_expired(c, ks, false, 2999L))
  // 3000 is the boundary: last_ts + key_ttl_ms <= watermark.
  assert_true(control_ttl_expired(c, ks, false, 3000L))
  // finish never expires by TTL.
  assert_true(!control_ttl_expired(c, ks, true, 9000L))
  // disabled TTL never expires.
  let off = ttl_cfg(100L, 0L)
  assert_true(!control_ttl_expired(off, ks, false, 9000L))
}

///|
test "config rejects key_ttl_ms below within_ms" {
  assert_true(
    parse_config(
      b"{\"time_field\":\"ts\",\"within_ms\":1000,\"key_ttl_ms\":500,\"steps\":[{\"where\":[{\"op\":\"any\"}]}]}",
    )
    is Err(_),
  )
}

///|
fn absent_cfg() -> SeqConfig {
  match
    parse_config(
      b"{\"time_field\":\"ts\",\"time_format\":\"epoch_ms\",\"within_ms\":1000,\"steps\":[{\"where\":[{\"field\":\"event\",\"op\":\"eq\",\"value\":\"A\"}],\"capture\":[\"v\"]},{\"where\":[{\"field\":\"event\",\"op\":\"eq\",\"value\":\"B\"}],\"absent\":true}]}",
    ) {
    Ok(c) => c
    Err(e) => abort("absent pattern rejected: \{e}")
  }
}

///|
fn event_obj(event : String, ts : Int64) -> Map[String, Json] {
  let text = "{\"event\":\"" + event + "\",\"ts\":" + ts.to_string() + "}"
  let json = @json.parse(text) catch { e => abort("bad test JSON: \{e}") }
  match json {
    Object(o) => o
    _ => abort("event object expected")
  }
}

///|
fn event_rec(event : String, ts : Int64) -> @protocol.Record {
  @protocol.Record::{
    timestamp: 0L,
    key: @utf8.encode("g"),
    value: @utf8.encode(
      "{\"event\":\"" + event + "\",\"ts\":" + ts.to_string() + "}",
    ),
    headers: [],
  }
}

///|
fn feed_event(
  c : SeqConfig,
  ks : KeyState,
  event : String,
  ts : Int64,
  out : Array[@protocol.Record],
) -> Unit {
  match
    process_event(
      c,
      "g",
      ks,
      event_obj(event, ts),
      ts,
      event_rec(event, ts),
      out,
    ) {
    Ok(_) => ()
    Err(e) => abort("unexpected: \{e}")
  }
}

///|
fn feed_control(
  c : SeqConfig,
  ks : KeyState,
  finish : Bool,
  wm : Int64,
  out : Array[@protocol.Record],
) -> Unit {
  match apply_control(c, "g", ks, finish, wm, out) {
    Ok(_) => ()
    Err(e) => abort("unexpected: \{e}")
  }
}

///|
test "terminal absent step emits only when no forbidden event arrives" {
  let c = absent_cfg()
  let ks = new_key_state()
  let out : Array[@protocol.Record] = []
  feed_event(c, ks, "A", 1000L, out)
  assert_eq(ks.attempts.length(), 1)
  feed_event(c, ks, "B", 1200L, out)
  assert_eq(ks.attempts.length(), 0)
  assert_eq(out.length(), 0)
  feed_event(c, ks, "A", 3000L, out)
  feed_control(c, ks, false, 4000L, out)
  assert_eq(out.length(), 1)
  assert_true(
    @utf8.decode_lossy(out[0].value[0:out[0].value.length()]).contains(
      "\"absent\":{\"step\":1",
    ),
  )
  assert_eq(ks.attempts.length(), 0)
}

///|
test "absent step also emits at finish and invalid placements are rejected" {
  let c = absent_cfg()
  let ks = new_key_state()
  let out : Array[@protocol.Record] = []
  feed_event(c, ks, "A", 5000L, out)
  feed_control(c, ks, true, 0L, out)
  assert_eq(out.length(), 1)
  let text = @utf8.decode_lossy(out[0].value[0:out[0].value.length()])
  assert_true(text.contains("\"absent\":{\"step\":1"))
  assert_true(text.contains("\"deadline\":6000"))
  assert_true(
    parse_config(
      b"{\"time_field\":\"ts\",\"time_format\":\"epoch_ms\",\"within_ms\":100,\"steps\":[{\"where\":[{\"op\":\"any\"}],\"absent\":true},{\"where\":[{\"op\":\"any\"}]}]}",
    )
    is Err(_),
  )
}

///|
test "multiple ordered patterns share a group and tag matches with pattern" {
  let c = match
    parse_config(
      b"{\"time_field\":\"ts\",\"time_format\":\"epoch_ms\",\"within_ms\":1000,\"patterns\":[{\"steps\":[{\"where\":[{\"field\":\"event\",\"op\":\"eq\",\"value\":\"A\"}]},{\"where\":[{\"field\":\"event\",\"op\":\"eq\",\"value\":\"B\"}]}]},{\"steps\":[{\"where\":[{\"field\":\"event\",\"op\":\"eq\",\"value\":\"C\"}]}]}]}",
    ) {
    Ok(c) => c
    Err(e) => abort("multi-pattern config rejected: \{e}")
  }
  let ks = new_key_state()
  let out : Array[@protocol.Record] = []
  feed_event(c, ks, "A", 1000L, out)
  feed_event(c, ks, "B", 1100L, out)
  feed_event(c, ks, "C", 2000L, out)
  assert_eq(out.length(), 2)
  let text0 = @utf8.decode_lossy(out[0].value[0:out[0].value.length()])
  let text1 = @utf8.decode_lossy(out[1].value[0:out[1].value.length()])
  assert_true(text0.contains("\"pattern\":0"))
  assert_true(text0.contains("\"seq\":1"))
  assert_true(text1.contains("\"pattern\":1"))
  assert_true(text1.contains("\"seq\":2"))
  // A stored attempt records its pattern in state v3 and round-trips.
  feed_event(c, ks, "A", 3000L, out)
  ks.wm = 3000L
  let state = match state_text(c, ks) {
    Ok(t) => t
    Err(e) => abort("state_text failed: \{e}")
  }
  assert_true(state.contains("\"v\":3"))
  let back = match parse_state(c, state) {
    Ok(s) => s
    Err(e) => abort("parse_state failed: \{e}")
  }
  assert_eq(back.attempts.length(), 1)
  assert_eq(back.attempts[0].pattern, 0)
  assert_true(
    parse_config(
      b"{\"time_field\":\"ts\",\"within_ms\":100,\"steps\":[{\"where\":[{\"op\":\"any\"}]}],\"patterns\":[{\"steps\":[{\"where\":[{\"op\":\"any\"}]}]}]}",
    )
    is Err(_),
  )
}

///|
test "repeat quantifier expands to fixed-length pattern alternatives" {
  let c = match
    parse_config(
      b"{\"time_field\":\"ts\",\"time_format\":\"epoch_ms\",\"within_ms\":5000,\"steps\":[{\"where\":[{\"field\":\"event\",\"op\":\"eq\",\"value\":\"A\"}],\"repeat\":{\"min\":1,\"max\":2}},{\"where\":[{\"field\":\"event\",\"op\":\"eq\",\"value\":\"B\"}]}]}",
    ) {
    Ok(c) => c
    Err(e) => abort("repeat config rejected: \{e}")
  }
  assert_eq(pattern_count(c), 2)
  let ks = new_key_state()
  let out : Array[@protocol.Record] = []
  feed_event(c, ks, "A", 1000L, out)
  feed_event(c, ks, "A", 1100L, out)
  feed_event(c, ks, "B", 1200L, out)
  // Overlapping starts are eager: the two A events start attempts of both
  // alternatives. B completes [A,B] from A@1000, [A,B] from A@1100 and the
  // expanded [A,A,B] alternative, in attempt-creation order.
  assert_eq(out.length(), 3)
  let t0 = @utf8.decode_lossy(out[0].value[0:out[0].value.length()])
  let t1 = @utf8.decode_lossy(out[1].value[0:out[1].value.length()])
  let t2 = @utf8.decode_lossy(out[2].value[0:out[2].value.length()])
  assert_true(t0.contains("\"pattern\":0"))
  assert_true(t0.contains("\"seq\":1"))
  assert_true(t1.contains("\"pattern\":1"))
  assert_true(t1.contains("\"seq\":2"))
  assert_true(t2.contains("\"pattern\":0"))
  assert_true(t2.contains("\"seq\":3"))
  assert_true(
    parse_config(
      b"{\"time_field\":\"ts\",\"time_format\":\"epoch_ms\",\"within_ms\":100,\"steps\":[{\"where\":[{\"op\":\"any\"}],\"repeat\":{\"min\":0,\"max\":1}}]}",
    )
    is Err(_),
  )
}
