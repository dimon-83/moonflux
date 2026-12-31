// SPDX-License-Identifier: Apache-2.0
// Whitebox tests for the two-input as-of stream-table lookup.

///|
fn asof_rec(value : String) -> @protocol.Record {
  @protocol.Record::{
    timestamp: 0L,
    key: b"probe",
    value: @utf8.encode(value),
    headers: [],
  }
}

///|
fn asof_records(values : Array[String]) -> Array[@protocol.Record] {
  let out : Array[@protocol.Record] = []
  for value in values {
    out.push(asof_rec(value))
  }
  out
}

///|
fn asof_text(r : @protocol.Record) -> String {
  @utf8.decode_lossy(r.value[0:r.value.length()])
}

///|
fn asof_make(max_versions : Int32) -> AsofTransform {
  match
    compile_asof(
      "price_at_event",
      "prices",
      "payload.k",
      "payload.k",
      Some("t"),
      Some("t"),
      "epoch_ms",
      max_versions,
      [],
      "",
    ) {
    Ok(t) => t
    Err(e) => abort("compile_asof: \{e}")
  }
}

///|
fn asof_outer(r : @protocol.Record) -> Map[String, Json] {
  match (Ok(@json.parse(asof_text(r))) catch { e => Err(e) }) {
    Ok(Object(m)) => m
    Ok(_) => abort("as-of output is not a JSON object")
    Err(e) => abort("as-of output is not JSON: \{e}")
  }
}

///|
fn asof_meta(r : @protocol.Record) -> Map[String, Json] {
  match asof_outer(r).get("as_of") {
    Some(Object(m)) => m
    _ => abort("as-of output has no as_of object")
  }
}

///|
fn asof_str(r : @protocol.Record, key : String) -> String {
  match asof_meta(r).get(key) {
    Some(String(s)) => s
    _ => abort("as_of.\{key} is not a string")
  }
}

///|
fn asof_num(r : @protocol.Record, key : String) -> Int64 {
  match asof_meta(r).get(key) {
    Some(Number(n, ..)) => n.to_int64()
    _ => abort("as_of.\{key} is not a number")
  }
}

///|
fn asof_bool(r : @protocol.Record, key : String) -> Bool {
  match asof_meta(r).get(key) {
    Some(True) => true
    Some(False) => false
    _ => abort("as_of.\{key} is not a boolean")
  }
}

///|
fn asof_table_num(r : @protocol.Record, key : String) -> Int64 {
  let outer = asof_outer(r)
  match outer.get("table") {
    Some(Object(t)) =>
      match t.get(key) {
        Some(Number(n, ..)) => n.to_int64()
        _ => abort("table.\{key} is not a number")
      }
    _ => abort("table is not an object")
  }
}

///|
fn asof_table_is_null(r : @protocol.Record) -> Bool {
  match asof_outer(r).get("table") {
    Some(Null) => true
    _ => false
  }
}

///|
fn asof_round(
  t : AsofTransform,
  st : AsofState,
  probes : Array[String],
  tables : Array[String],
) -> Array[@protocol.Record] {
  match asof_ingest_table(t, st, asof_records(tables)) {
    Ok(_) => ()
    Err(e) => abort("asof_ingest_table: \{e}")
  }
  match asof_lookup_probes(t, st, asof_records(probes)) {
    Ok(rows) => rows
    Err(e) => abort("asof_lookup_probes: \{e}")
  }
}

///|
test "as-of boundaries and multiple versions select the latest <= probe time" {
  let t = asof_make(8)
  let st = new_asof_state()
  let rows = asof_round(
    t,
    st,
    [
      "{\"k\":\"a\",\"t\":99}", "{\"k\":\"a\",\"t\":100}", "{\"k\":\"a\",\"t\":199}",
      "{\"k\":\"a\",\"t\":200}", "{\"k\":\"a\",\"t\":250}", "{\"k\":\"a\",\"t\":300}",
      "{\"k\":\"a\",\"t\":301}",
    ],
    [
      "{\"k\":\"a\",\"t\":100,\"price\":10}", "{\"k\":\"a\",\"t\":200,\"price\":20}",
      "{\"k\":\"a\",\"t\":300,\"price\":30}",
    ],
  )
  let statuses = [
    "future_only", "matched", "matched", "matched", "matched", "matched", "matched",
  ]
  let probe_times = [99L, 100L, 199L, 200L, 250L, 300L, 301L]
  let prices = [0L, 10L, 10L, 20L, 20L, 30L, 30L]
  let versions = [0L, 100L, 100L, 200L, 200L, 300L, 300L]
  assert_eq(rows.length(), 7)
  for i in 0..<rows.length() {
    let r = rows[i]
    assert_eq(asof_str(r, "status"), statuses[i])
    assert_eq(asof_num(r, "probe_time"), probe_times[i])
    if statuses[i] == "matched" {
      assert_true(asof_bool(r, "matched"))
      assert_eq(asof_num(r, "version_time"), versions[i])
      assert_eq(asof_table_num(r, "price"), prices[i])
    } else {
      assert_true(!asof_bool(r, "matched"))
      assert_true(asof_table_is_null(r))
    }
  }
  assert_eq(asof_num(rows[2], "probe_time"), 199L)
  assert_eq(asof_table_num(rows[2], "price"), 10L)
}

///|
test "as-of: standard let, slice and if expressions work in keys" {
  let t = match
    compile_asof(
      "sliced",
      "prices",
      "let k = payload.k; k[0:2]",
      "let k = payload.k; if k != \"\" { k[0:2] } else { k }",
      Some("t"),
      Some("t"),
      "epoch_ms",
      8,
      [],
      "",
    ) {
    Ok(t) => t
    Err(e) => abort("compile_asof: \{e}")
  }
  let rows = asof_round(
    t,
    new_asof_state(),
    ["{\"k\":\"aa-2\",\"t\":200}", "{\"k\":\"bb-2\",\"t\":200}"],
    ["{\"k\":\"aa-1\",\"t\":100,\"price\":10}"],
  )
  assert_eq(rows.length(), 2)
  assert_eq(asof_str(rows[0], "status"), "matched")
  assert_eq(asof_str(rows[0], "key"), "aa")
  assert_eq(asof_table_num(rows[0], "price"), 10L)
  assert_eq(asof_str(rows[1], "status"), "no_version")
  assert_eq(asof_str(rows[1], "key"), "bb")
}

///|
test "as-of no match and future-only are distinct and emit null" {
  let t = asof_make(8)
  let st = new_asof_state()
  let rows = asof_round(
    t,
    st,
    [
      "{\"k\":\"z\",\"t\":10}", "{\"k\":\"b\",\"t\":400}", "{\"k\":\"a\",\"t\":50}",
      "{\"k\":\"a\",\"t\":100}",
    ],
    [
      "{\"k\":\"a\",\"t\":100,\"price\":10}", "{\"k\":\"b\",\"t\":500,\"price\":50}",
    ],
  )
  assert_eq(asof_str(rows[0], "status"), "no_version")
  assert_eq(asof_num(rows[0], "probe_time"), 10L)
  assert_true(asof_table_is_null(rows[0]))
  assert_eq(asof_str(rows[1], "status"), "future_only")
  assert_eq(asof_num(rows[1], "probe_time"), 400L)
  assert_true(asof_table_is_null(rows[1]))
  assert_eq(asof_str(rows[2], "status"), "future_only")
  assert_eq(asof_str(rows[3], "status"), "matched")
  assert_eq(asof_num(rows[3], "version_time"), 100L)
}

///|
test "as-of equal effective time: last ingest replaces the slot" {
  let t = asof_make(1)
  let st = new_asof_state()
  let rows = asof_round(
    t,
    st,
    ["{\"k\":\"a\",\"t\":200}", "{\"k\":\"a\",\"t\":201}"],
    [
      "{\"k\":\"a\",\"t\":200,\"price\":1}", "{\"k\":\"a\",\"t\":200,\"price\":2}",
    ],
  )
  match st.rows.get("a") {
    Some(ks) => {
      assert_eq(ks.versions.length(), 1)
      assert_eq(ks.evicted_min, None)
    }
    None => abort("state row missing")
  }
  assert_eq(asof_str(rows[0], "status"), "matched")
  assert_eq(asof_table_num(rows[0], "price"), 2L)
  assert_eq(asof_table_num(rows[1], "price"), 2L)
}

///|
test "as-of accepts out-of-order table updates and non-monotonic probe times" {
  let t = asof_make(8)
  let st = new_asof_state()
  let rows = asof_round(
    t,
    st,
    [
      "{\"k\":\"a\",\"t\":350}", "{\"k\":\"a\",\"t\":150}", "{\"k\":\"a\",\"t\":250}",
    ],
    [
      "{\"k\":\"a\",\"t\":300,\"price\":30}", "{\"k\":\"a\",\"t\":100,\"price\":10}",
      "{\"k\":\"a\",\"t\":200,\"price\":20}",
    ],
  )
  assert_eq(asof_table_num(rows[0], "price"), 30L)
  assert_eq(asof_table_num(rows[1], "price"), 10L)
  assert_eq(asof_table_num(rows[2], "price"), 20L)
  match st.rows.get("a") {
    Some(ks) => {
      assert_eq(ks.versions.length(), 3)
      assert_eq(ks.versions[0].t, 100L)
      assert_eq(ks.versions[1].t, 200L)
      assert_eq(ks.versions[2].t, 300L)
    }
    None => abort("state row missing")
  }
}

///|
test "as-of visibility is processing-time and round-sensitive" {
  let t = asof_make(8)
  let st = new_asof_state()
  let first = asof_round(t, st, ["{\"k\":\"a\",\"t\":150}"], [])
  assert_eq(asof_str(first[0], "status"), "no_version")
  let first_text = asof_text(first[0])

  let second = asof_round(t, st, ["{\"k\":\"a\",\"t\":150}"], [
    "{\"k\":\"a\",\"t\":100,\"price\":10}",
  ])
  assert_eq(asof_str(second[0], "status"), "matched")
  assert_eq(asof_table_num(second[0], "price"), 10L)

  let third = asof_round(t, st, ["{\"k\":\"a\",\"t\":150}"], [
    "{\"k\":\"a\",\"t\":100,\"price\":11}",
  ])
  assert_eq(asof_table_num(third[0], "price"), 11L)
  assert_eq(asof_text(first[0]), first_text)
  assert_eq(asof_str(first[0], "status"), "no_version")
}

///|
test "as-of retention evicts the smallest time and reports too_old exactly" {
  let t = asof_make(2)
  let st = new_asof_state()
  let rows = asof_round(
    t,
    st,
    [
      "{\"k\":\"a\",\"t\":50}", "{\"k\":\"a\",\"t\":100}", "{\"k\":\"a\",\"t\":199}",
      "{\"k\":\"a\",\"t\":200}", "{\"k\":\"a\",\"t\":300}", "{\"k\":\"a\",\"t\":1000}",
    ],
    [
      "{\"k\":\"a\",\"t\":100,\"price\":10}", "{\"k\":\"a\",\"t\":200,\"price\":20}",
      "{\"k\":\"a\",\"t\":300,\"price\":30}",
    ],
  )
  match st.rows.get("a") {
    Some(ks) => {
      assert_eq(ks.versions.length(), 2)
      assert_eq(ks.evicted_min, Some(100L))
      assert_eq(ks.versions[0].t, 200L)
      assert_eq(ks.versions[1].t, 300L)
    }
    None => abort("state row missing")
  }
  assert_eq(asof_str(rows[0], "status"), "future_only")
  assert_eq(asof_str(rows[1], "status"), "too_old")
  assert_eq(asof_str(rows[2], "status"), "too_old")
  assert_eq(asof_str(rows[3], "status"), "matched")
  assert_eq(asof_table_num(rows[3], "price"), 20L)
  assert_eq(asof_str(rows[4], "status"), "matched")
  assert_eq(asof_table_num(rows[4], "price"), 30L)
  assert_eq(asof_str(rows[5], "status"), "matched")

  // A late table update older than every retained version is accepted as an
  // update but immediately evicted; it cannot make an old probe answerable.
  let late = asof_round(t, st, ["{\"k\":\"a\",\"t\":150}"], [
    "{\"k\":\"a\",\"t\":150,\"price\":15}",
  ])
  assert_eq(asof_str(late[0], "status"), "too_old")
  match st.rows.get("a") {
    Some(ks) => {
      assert_eq(ks.versions.length(), 2)
      assert_eq(ks.versions[0].t, 200L)
      assert_eq(ks.evicted_min, Some(100L))
    }
    None => abort("state row missing")
  }
}

///|
test "as-of state round-trips, is committed by key, and checks its signature" {
  let t = asof_make(8)
  let st = new_asof_state()
  let rows = asof_round(
    t,
    st,
    ["{\"k\":\"a\",\"t\":150}", "{\"k\":\"b\",\"t\":250}"],
    [
      "{\"k\":\"a\",\"t\":100,\"price\":10}", "{\"k\":\"b\",\"t\":200,\"price\":20}",
    ],
  )
  assert_eq(asof_table_num(rows[0], "price"), 10L)
  let updates = match asof_collect_updates(t, st, "p1") {
    Ok(u) => u
    Err(e) => abort("collect: \{e}")
  }
  assert_eq(updates.length(), 2)
  assert_true(
    updates[0].0.has_prefix("__moonflux_host__/as-of/p1/price_at_event/v/"),
  )
  assert_eq(st.dirty_keys.length(), 0)

  let restored = new_asof_state()
  match asof_restore(t, restored, "p1", updates) {
    Ok(_) => ()
    Err(e) => abort("restore: \{e}")
  }
  let rows2 = asof_round(t, restored, ["{\"k\":\"a\",\"t\":150}"], [])
  assert_eq(asof_str(rows2[0], "status"), "matched")
  assert_eq(asof_table_num(rows2[0], "price"), 10L)

  let other = match
    compile_asof(
      "price_at_event",
      "prices",
      "payload.k",
      "payload.k",
      Some("t"),
      Some("t"),
      "epoch_ms",
      4,
      [],
      "",
    ) {
    Ok(t) => t
    Err(e) => abort("compile_asof: \{e}")
  }
  let mismatch = new_asof_state()
  match asof_restore(other, mismatch, "p1", updates) {
    Err(e) =>
      assert_true(
        e.contains("written for a different configuration") ||
        e.contains("different configuration"),
      )
    Ok(_) => abort("state with a different signature accepted")
  }
}

///|
test "as-of preserves the probe envelope and emits one wrapper per probe" {
  let t = asof_make(8)
  let st = new_asof_state()
  match
    asof_ingest_table(t, st, [
      @protocol.Record::{
        timestamp: 9L,
        key: b"table",
        value: @utf8.encode("{\"k\":\"a\",\"t\":100,\"price\":10}"),
        headers: [(b"h", b"v")],
      },
    ]) {
    Ok(_) => ()
    Err(e) => abort("ingest: \{e}")
  }
  let probe = @protocol.Record::{
    timestamp: 777L,
    key: b"probe-key",
    value: @utf8.encode("{\"k\":\"a\",\"t\":200,\"marker\":\"m\"}"),
    headers: [(b"x-trace", b"abc")],
  }
  let out = match asof_lookup_probes(t, st, [probe]) {
    Ok(rows) => rows
    Err(e) => abort("lookup: \{e}")
  }
  assert_eq(out.length(), 1)
  let r = out[0]
  assert_eq(r.timestamp, 777L)
  assert_eq(r.key, b"probe-key")
  assert_eq(r.headers.length(), 1)
  assert_eq(r.headers[0].0, b"x-trace")
  let outer = asof_outer(r)
  assert_true(outer.get("probe") is Some(Object(_)))
  assert_true(outer.get("table") is Some(Object(_)))
  assert_true(outer.get("as_of") is Some(Object(_)))
  assert_eq(asof_str(r, "status"), "matched")
  assert_eq(asof_num(r, "version_time"), 100L)
}

///|
test "as-of uses protocol timestamps when time fields are omitted" {
  let t = match
    compile_asof(
      "ts_only",
      "prices",
      "payload.k",
      "payload.k",
      None,
      None,
      "epoch_ms",
      8,
      [],
      "",
    ) {
    Ok(t) => t
    Err(e) => abort("compile_asof: \{e}")
  }
  let st = new_asof_state()
  let table = @protocol.Record::{
    timestamp: 100L,
    key: b"t",
    value: @utf8.encode("{\"k\":\"a\",\"price\":10}"),
    headers: [],
  }
  let probe = @protocol.Record::{
    timestamp: 200L,
    key: b"p",
    value: @utf8.encode("{\"k\":\"a\"}"),
    headers: [],
  }
  match asof_ingest_table(t, st, [table]) {
    Ok(_) => ()
    Err(e) => abort("ingest: \{e}")
  }
  let out = match asof_lookup_probes(t, st, [probe]) {
    Ok(rows) => rows
    Err(e) => abort("lookup: \{e}")
  }
  assert_eq(asof_str(out[0], "status"), "matched")
  assert_eq(asof_num(out[0], "version_time"), 100L)
  assert_eq(asof_num(out[0], "probe_time"), 200L)
}

///|
test "as-of parses ISO-8601 UTC time fields with whole milliseconds" {
  let t = match
    compile_asof(
      "iso",
      "prices",
      "payload.k",
      "payload.k",
      Some("t"),
      Some("t"),
      "iso8601",
      8,
      [],
      "",
    ) {
    Ok(t) => t
    Err(e) => abort("compile_asof: \{e}")
  }
  let st = new_asof_state()
  let rows = asof_round(
    t,
    st,
    ["{\"k\":\"a\",\"t\":\"1970-01-01T00:00:02.000Z\"}"],
    ["{\"k\":\"a\",\"t\":\"1970-01-01T00:00:01.000Z\",\"price\":10}"],
  )
  assert_eq(asof_str(rows[0], "status"), "matched")
  assert_eq(asof_num(rows[0], "probe_time"), 2000L)
  assert_eq(asof_num(rows[0], "version_time"), 1000L)
  match
    asof_ingest_table(t, new_asof_state(), [
      asof_rec("{\"k\":\"a\",\"t\":\"1970-01-01T00:00:01.000\",\"price\":10}"),
    ]) {
    Ok(_) => abort("an ISO-8601 time without Z was accepted")
    Err(_) => ()
  }
}

///|
test "as-of rejects malformed keys, values and times" {
  let t = asof_make(8)
  let st = new_asof_state()
  let bad_tables = [
    "not json", "[]", "{\"k\":1,\"t\":100}", "{\"k\":\"a\"}", "{\"k\":\"a\",\"t\":1.5}",
    "{\"k\":\"a\",\"t\":-1}",
  ]
  for bad in bad_tables {
    match asof_ingest_table(t, new_asof_state(), [asof_rec(bad)]) {
      Ok(_) => abort("bad table record accepted: \{bad}")
      Err(_) => ()
    }
  }
  let bad_probes = [
    "not json", "[]", "{\"t\":100}", "{\"k\":1,\"t\":100}", "{\"k\":\"a\"}", "{\"k\":\"a\",\"t\":1.5}",
  ]
  for bad in bad_probes {
    match asof_lookup_probes(t, st, [asof_rec(bad)]) {
      Ok(_) => abort("bad probe record accepted: \{bad}")
      Err(_) => ()
    }
  }
  let st2 = new_asof_state()
  let bad_state = [
    "not json", "{}", "{\"v\":2,\"sig\":\"x\",\"evicted_min\":null,\"versions\":[]}",
  ]
  for bad in bad_state {
    match
      asof_restore(t, st2, "p1", [
        ("__moonflux_host__/as-of/p1/price_at_event/v/aa", @utf8.encode(bad)),
      ]) {
      Ok(_) => abort("bad state accepted")
      Err(_) => ()
    }
  }
}

///|
test "as-of key expressions can use a function set and the binding is signed" {
  let fns = [RuleFunction::{ name: "K", params: ["x"], body: "upper(x)", }]
  let t = match
    compile_asof(
      "fn_key",
      "prices",
      "K(payload.k)",
      "K(payload.k)",
      Some("t"),
      Some("t"),
      "epoch_ms",
      8,
      fns,
      "fx@1",
    ) {
    Ok(t) => t
    Err(e) => abort("compile_asof: \{e}")
  }
  let st = new_asof_state()
  let rows = asof_round(t, st, ["{\"k\":\"a\",\"t\":150}"], [
    "{\"k\":\"A\",\"t\":100,\"price\":10}",
  ])
  assert_eq(asof_str(rows[0], "status"), "matched")
  assert_eq(asof_str(rows[0], "key"), "A")
  let updates = match asof_collect_updates(t, st, "p1") {
    Ok(updates) => updates
    Err(e) => abort("collect: \{e}")
  }
  let other = match
    compile_asof(
      "fn_key",
      "prices",
      "K(payload.k)",
      "K(payload.k)",
      Some("t"),
      Some("t"),
      "epoch_ms",
      8,
      fns,
      "fx@2",
    ) {
    Ok(t) => t
    Err(e) => abort("compile_asof: \{e}")
  }
  match asof_restore(other, new_asof_state(), "p1", updates) {
    Err(e) => assert_true(e.contains("different configuration"))
    Ok(_) => abort("a different function-set revision accepted old state")
  }
}
