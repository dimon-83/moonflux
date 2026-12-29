// SPDX-License-Identifier: Apache-2.0
// Whitebox tests for the cursor helpers: placeholder substitution, field
// extraction and the monotonic guard. The file I/O paths are covered by the
// cron-batch gate against real runs; these pin the pure rules.

///|
fn cursor_test_record(json : String) -> @protocol.Record {
  @protocol.Record::{
    timestamp: 0L,
    key: b"",
    value: @utf8.encode(json),
    headers: [],
  }
}

///|
test "cursor: only the literal {cursor} placeholder is substituted" {
  assert_eq(
    substitute_cursor("http://api/rows?since={cursor}&x={other}", "2026-01-03"),
    "http://api/rows?since=2026-01-03&x={other}",
  )
  assert_eq(substitute_cursor("no placeholder", "v"), "no placeholder")
  assert_eq(substitute_cursor("{cursor}{cursor}", "x"), "xx")
}

///|
test "cursor: string field takes the lexicographic maximum" {
  let records = [
    cursor_test_record("{\"updated_at\":\"2026-01-02\",\"id\":1}"),
    cursor_test_record("{\"updated_at\":\"2026-01-04\",\"id\":2}"),
    cursor_test_record("{\"updated_at\":\"2026-01-03\",\"id\":3}"),
  ]
  match cursor_max_field(records, "updated_at") {
    Ok(Some(v)) => assert_eq(v, "2026-01-04")
    Ok(None) => abort("unexpected empty cursor")
    Err(e) => abort("unexpected error: \{e}")
  }
}

///|
test "cursor: numeric field compares numerically, not as text" {
  let records = [
    cursor_test_record("{\"seq\":9}"),
    cursor_test_record("{\"seq\":10}"),
  ]
  match cursor_max_field(records, "seq") {
    Ok(Some(v)) => assert_eq(v, "10")
    Ok(None) => abort("unexpected empty cursor")
    Err(e) => abort("unexpected error: \{e}")
  }
}

///|
test "cursor: missing field and mixed types are refused by name" {
  let missing = [cursor_test_record("{\"id\":1}")]
  match cursor_max_field(missing, "updated_at") {
    Ok(_) => abort("missing field was accepted")
    Err(e) => assert_true(e.contains("no such field"))
  }
  let mixed = [
    cursor_test_record("{\"v\":\"a\"}"),
    cursor_test_record("{\"v\":3}"),
  ]
  match cursor_max_field(mixed, "v") {
    Ok(_) => abort("mixed types were accepted")
    Err(e) => assert_true(e.contains("mixed string and numeric"))
  }
}

///|
test "cursor: empty batch leaves the cursor alone; monotonic guard compares numbers" {
  let empty : Array[@protocol.Record] = []
  match cursor_max_field(empty, "x") {
    Ok(None) => ()
    _ => abort("empty batch should not produce a cursor")
  }
  assert_true(cursor_is_greater("10", "9"))
  assert_false(cursor_is_greater("9", "10"))
  assert_true(cursor_is_greater("2026-01-04", "2026-01-03"))
}
