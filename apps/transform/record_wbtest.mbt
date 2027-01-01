// SPDX-License-Identifier: Apache-2.0
// Whitebox tests for the record-level mbel transform.

///|
fn record_of(value : String, key : String) -> @protocol.Record {
  @protocol.Record::{
    timestamp: 1726000000000L,
    key: @utf8.encode(key),
    value: @utf8.encode(value),
    headers: [],
  }
}

///|
fn values_of(rows : Array[@protocol.Record]) -> Array[String] {
  let out : Array[String] = []
  for r in rows {
    out.push(@utf8.decode_lossy(r.value[0:r.value.length()]))
  }
  out
}

///|
test "record: filter, project and key rewrite" {
  let rt = match
    compile_record(
      Some("payload.status == \"paid\""),
      [
        ("id", "payload.id"),
        ("day", "string(day(date(payload.ts)))"),
        ("missing", "payload.nope"),
      ],
      None,
      Some("payload.id + \":key\""),
      [],
    ) {
    Ok(rt) => rt
    Err(e) => abort("compile_record: \{e}")
  }
  let rows = match
    apply_record(
      rt,
      record_of(
        "{\"status\":\"paid\",\"id\":\"o1\",\"ts\":\"2024-01-02\"}", "orig",
      ),
    ) {
    Ok(rows) => rows
    Err(e) => abort("apply_record: \{e}")
  }
  assert_eq(rows.length(), 1)
  assert_eq(values_of(rows), ["{\"id\":\"o1\",\"day\":\"2\",\"missing\":null}"])
  assert_eq(@utf8.decode_lossy(rows[0].key[0:rows[0].key.length()]), "o1:key")
  let dropped = match
    apply_record(
      rt,
      record_of(
        "{\"status\":\"void\",\"id\":\"o2\",\"ts\":\"2024-01-02\"}", "orig",
      ),
    ) {
    Ok(rows) => rows
    Err(e) => abort("apply_record drop: \{e}")
  }
  assert_eq(dropped.length(), 0)
}

///|
test "record: standard let, slice and if expressions evaluate at runtime" {
  // The publish-time check and runtime evaluation now share the standard
  // dialect, so these forms publish and execute instead of failing with
  // a classic-front-end parse error after the static check accepted them.
  let rt = match
    compile_record(
      Some("let p = payload.price; p > 0"),
      [
        ("doubled", "let x = payload.price; x * 2"),
        ("arr", "payload.arr[1:3]"),
        ("name", "payload.name[0:2]"),
        ("pos", "if payload.price > 0 { \"yes\" } else { \"no\" }"),
      ],
      None,
      Some("let k = payload.id; k + \":std\""),
      [],
    ) {
    Ok(rt) => rt
    Err(e) => abort("compile_record: \{e}")
  }
  let rows = match
    apply_record(
      rt,
      record_of(
        "{\"id\":\"o1\",\"price\":5,\"arr\":[10,20,30,40],\"name\":\"héllo\"}",
        "orig",
      ),
    ) {
    Ok(rows) => rows
    Err(e) => abort("apply_record: \{e}")
  }
  assert_eq(rows.length(), 1)
  assert_eq(values_of(rows), [
    "{\"doubled\":10,\"arr\":[20,30],\"name\":\"hé\",\"pos\":\"yes\"}",
  ])
  assert_eq(@utf8.decode_lossy(rows[0].key[0:rows[0].key.length()]), "o1:std")
}

///|
test "record: unnest expands one record and projects item fields" {
  let rt = match
    compile_record(
      None,
      [("order", "payload.id"), ("sku", "item.sku"), ("qty", "item.qty")],
      Some("payload.items"),
      Some("payload.id + \":\" + item.sku"),
      [],
    ) {
    Ok(rt) => rt
    Err(e) => abort("compile_record: \{e}")
  }
  let rows = match
    apply_record(
      rt,
      record_of(
        "{\"id\":\"o1\",\"items\":[{\"sku\":\"A\",\"qty\":1},{\"sku\":\"B\",\"qty\":2}]}",
        "orig",
      ),
    ) {
    Ok(rows) => rows
    Err(e) => abort("apply_record: \{e}")
  }
  assert_eq(rows.length(), 2)
  assert_eq(values_of(rows), [
    "{\"order\":\"o1\",\"sku\":\"A\",\"qty\":1}", "{\"order\":\"o1\",\"sku\":\"B\",\"qty\":2}",
  ])
  assert_eq(@utf8.decode_lossy(rows[0].key[0:rows[0].key.length()]), "o1:A")
  assert_eq(@utf8.decode_lossy(rows[1].key[0:rows[1].key.length()]), "o1:B")
}

///|
test "record: unnest without project emits each item, empty array emits none" {
  let rt = match compile_record(None, [], Some("payload.items"), None, []) {
    Ok(rt) => rt
    Err(e) => abort("compile_record: \{e}")
  }
  let rows = match
    apply_record(rt, record_of("{\"items\":[1,{\"a\":2}]}", "k")) {
    Ok(rows) => rows
    Err(e) => abort("apply_record: \{e}")
  }
  assert_eq(values_of(rows), ["1", "{\"a\":2}"])
  let empty = match apply_record(rt, record_of("{\"items\":[]}", "k")) {
    Ok(rows) => rows
    Err(e) => abort("apply_record empty: \{e}")
  }
  assert_eq(empty.length(), 0)
}

///|
test "record: failures are named and fail closed" {
  // non-boolean filter
  let bad_filter = match
    compile_record(Some("payload.amount"), [], None, None, []) {
    Ok(rt) => rt
    Err(e) => abort("compile_record: \{e}")
  }
  assert_true(
    apply_record(bad_filter, record_of("{\"amount\":1}", "k")) is Err(_),
  )
  // non-array unnest
  let bad_unnest = match
    compile_record(None, [], Some("payload.items"), None, []) {
    Ok(rt) => rt
    Err(e) => abort("compile_record: \{e}")
  }
  assert_true(
    apply_record(bad_unnest, record_of("{\"items\":1}", "k")) is Err(_),
  )
  // non-JSON or non-object record value
  let rt = match compile_record(Some("true"), [], None, None, []) {
    Ok(rt) => rt
    Err(e) => abort("compile_record: \{e}")
  }
  assert_true(apply_record(rt, record_of("not json", "k")) is Err(_))
  assert_true(apply_record(rt, record_of("[1,2]", "k")) is Err(_))
  // unknown variable: the record context is payload/meta(/item), not value
  assert_true(compile_record(Some("value > 1"), [], None, None, []) is Err(_))
  // item is only in scope when unnest is configured
  assert_true(
    compile_record(None, [("x", "item.sku")], None, None, []) is Err(_),
  )
  // clock builtin rejected
  assert_true(
    compile_record(Some("timestamp > 0"), [], None, None, []) is Err(_),
  )
  assert_true(compile_record(None, [], None, Some("now"), []) is Err(_))
}

///|
test "record: a function set resolves in static check and at runtime" {
  let fns = [RuleFunction::{ name: "label", params: ["x"], body: "upper(x)", }]
  let rt = match
    compile_record(None, [("label", "label(payload.id)")], None, None, fns) {
    Ok(rt) => rt
    Err(e) => abort("compile_record: \{e}")
  }
  let rows = match apply_record(rt, record_of("{\"id\":\"o1\"}", "k")) {
    Ok(rows) => rows
    Err(e) => abort("apply_record: \{e}")
  }
  assert_eq(values_of(rows), ["{\"label\":\"O1\"}"])
  // an unknown function is still rejected at publish time
  assert_true(
    compile_record(None, [("x", "missing(payload.id)")], None, None, [])
    is Err(_),
  )
}

///|
test "record: JSONPath over a payload field publishes under check-only" {
  // with mbel 0.6.1 check_expr_checked no probe value has to satisfy the
  // JSONPath; publish succeeds and the runtime value decides the lookup
  let rt = match
    compile_record(
      None,
      [("v", "json_path_query(payload.raw, \"$.a.b[*]\")")],
      None,
      None,
      [],
    ) {
    Ok(rt) => rt
    Err(e) => abort("compile_record: \{e}")
  }
  let rows = match
    apply_record(
      rt,
      record_of("{\"raw\":\"{\\\"a\\\":{\\\"b\\\":[1,2]}}\"}", "k"),
    ) {
    Ok(rows) => rows
    Err(e) => abort("apply_record: \{e}")
  }
  assert_eq(values_of(rows), ["{\"v\":[1,2]}"])
}

///|
test "record: key-only literal fast path keeps bytes and JSON validation" {
  let rt = match compile_record(None, [], None, Some("\"002164\""), []) {
    Ok(rt) => rt
    Err(e) => abort("compile key-only record: \{e}")
  }
  // Valid JSON object: original bytes retained verbatim, key replaced.
  let rows = match
    apply_record(rt, record_of("{\"z\": 1, \"a\": [2, 3]}", "old")) {
    Ok(rows) => rows
    Err(e) => abort("key-only apply: \{e}")
  }
  assert_eq(rows.length(), 1)
  assert_eq(values_of(rows), ["{\"z\": 1, \"a\": [2, 3]}"])
  assert_eq(@utf8.decode_lossy(rows[0].key[0:rows[0].key.length()]), "002164")
  // Error semantics are unchanged: malformed JSON and non-objects still fail
  // with the same messages as the general parse path.
  let bad = match apply_record(rt, record_of("not json", "old")) {
    Ok(_) => abort("malformed JSON accepted by key-only fast path")
    Err(e) => e
  }
  assert_true(bad.contains("record value is not JSON"))
  let non_obj = match apply_record(rt, record_of("[1,2]", "old")) {
    Ok(_) => abort("non-object accepted by key-only fast path")
    Err(e) => e
  }
  assert_true(non_obj.contains("record value must be a JSON object"))
}
