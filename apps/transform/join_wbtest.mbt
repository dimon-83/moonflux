// SPDX-License-Identifier: Apache-2.0
// Whitebox tests for the windowed two-input join.

///|
fn join_rec(value : String) -> @protocol.Record {
  @protocol.Record::{
    timestamp: 0L,
    key: b"k",
    value: @utf8.encode(value),
    headers: [],
  }
}

///|
fn join_values(rows : Array[@protocol.Record]) -> Array[String] {
  let out : Array[String] = []
  for r in rows {
    out.push(@utf8.decode_lossy(r.value[0:r.value.length()]))
  }
  out
}

///|
fn make_join(how : String, on : String?, window_ms : Int64) -> JoinTransform {
  match
    compile_join(
      "rights",
      how,
      on,
      window_ms,
      Some("ts"),
      Some("ts"),
      "epoch_ms",
      [],
    ) {
    Ok(jt) => jt
    Err(e) => abort("compile_join: \{e}")
  }
}

///|
fn club_rows() -> (Array[@protocol.Record], Array[@protocol.Record]) {
  let left = [
    join_rec("{\"id\":\"a\",\"ts\":1000}"),
    join_rec("{\"id\":\"b\",\"ts\":2000}"),
    join_rec("{\"id\":\"a\",\"ts\":3000}"),
  ]
  let right = [
    join_rec("{\"id\":\"a\",\"ts\":1500}"),
    join_rec("{\"id\":\"c\",\"ts\":2500}"),
  ]
  (left, right)
}

///|
fn join_all(how : String) -> Array[String] {
  let (left, right) = club_rows()
  let jt = make_join(how, Some("left.payload.id == right.payload.id"), 1000L)
  let st = new_join_state()
  let mid = match join_ingest_both(jt, st, left, right) {
    Ok(rows) => rows
    Err(e) => abort("join_ingest_both: \{e}")
  }
  let tail = match join_finish(jt, st) {
    Ok(rows) => rows
    Err(e) => abort("join_finish: \{e}")
  }
  join_values(mid + tail)
}

///|
test "join: inner, left, right and full emit the expected pairs" {
  let inner = join_all("inner")
  assert_eq(inner.length(), 1)
  assert_true(inner[0].contains("\"id\":\"a\"") && inner[0].contains("1000"))
  assert_eq(join_all("left").length(), 3)
  assert_eq(join_all("right").length(), 2)
  assert_eq(join_all("full").length(), 4)
  // inner never emits an unmatched side
  for v in inner {
    assert_true(!v.contains("null"))
  }
  // full emits the unmatched left and right rows with explicit nulls
  let full = join_all("full")
  assert_true(
    full
    .iter()
    .any(fn(v) {
      v.contains("\"left\":{\"id\":\"b\"") && v.contains("\"right\":null")
    }),
  )
  assert_true(
    full
    .iter()
    .any(fn(v) {
      v.contains("\"left\":null") && v.contains("\"right\":{\"id\":\"c\"")
    }),
  )
}

///|
test "join: cross matches every pair inside the window" {
  let (left, right) = club_rows()
  let jt = make_join("cross", None, 1000L)
  let st = new_join_state()
  let rows = match join_ingest_both(jt, st, left, right) {
    Ok(rows) => rows
    Err(e) => abort("join_ingest_both: \{e}")
  }
  // pairs within 1000ms: a1000-a1500, b2000-a1500, b2000-c2500, a3000-c2500
  assert_eq(rows.length(), 4)
  // a1000-c2500 is 1500ms apart and must not pair
  for v in join_values(rows) {
    assert_true(!(v.contains("1000") && v.contains("2500")))
  }
}

///|
test "join: on=false produces no match, non-boolean on is refused" {
  let (left, right) = club_rows()
  let jt = make_join(
    "inner",
    Some("left.payload.id != right.payload.id"),
    1000L,
  )
  let st = new_join_state()
  let rows = match join_ingest_both(jt, st, left, right) {
    Ok(rows) => rows
    Err(e) => abort("join_ingest_both: \{e}")
  }
  // b2000 pairs with a1500/c2500; a3000 pairs with c2500; a1000 has no
  // unequal-id partner inside its window
  assert_eq(rows.length(), 3)
  let bad = make_join("inner", Some("left.payload.id"), 1000L)
  assert_true(join_ingest_both(bad, new_join_state(), left, right) is Err(_))
}

///|
test "join: late events older than the window behind the watermark are refused" {
  let jt = make_join("inner", Some("true"), 1000L)
  let st = new_join_state()
  let first = match join_ingest_both(jt, st, [], [join_rec("{\"ts\":5000}")]) {
    Ok(rows) => rows
    Err(e) => abort("first right: \{e}")
  }
  assert_eq(first.length(), 0)
  match join_ingest_both(jt, st, [join_rec("{\"ts\":1000}")], []) {
    Ok(_) => abort("late left event should be refused")
    Err(e) => assert_true(e.contains("late record for join"))
  }
}

///|
test "join: ISO-8601 time fields are parsed" {
  let jt = match
    compile_join(
      "rights",
      "inner",
      Some("true"),
      1000L,
      Some("ts"),
      Some("ts"),
      "iso8601",
      [],
    ) {
    Ok(jt) => jt
    Err(e) => abort("compile_join: \{e}")
  }
  let st = new_join_state()
  let rows = match
    join_ingest_both(jt, st, [join_rec("{\"ts\":\"2024-01-02T00:00:00Z\"}")], [
      join_rec("{\"ts\":\"2024-01-02T00:00:01Z\"}"),
    ]) {
    Ok(rows) => rows
    Err(e) => abort("join_ingest_both: \{e}")
  }
  assert_eq(rows.length(), 1)
}

///|
test "join: malformed record and missing time field fail closed" {
  let jt = make_join("inner", Some("true"), 1000L)
  let st = new_join_state()
  assert_true(join_ingest_both(jt, st, [join_rec("not json")], []) is Err(_))
  assert_true(
    join_ingest_both(jt, st, [join_rec("{\"id\":\"a\"}")], []) is Err(_),
  )
}
