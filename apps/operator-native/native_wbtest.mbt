// SPDX-License-Identifier: Apache-2.0
// Whitebox tests for the compiled-in native operators: construction
// refuses unknown ids/versions/config keys, and the pure processing
// functions do what the wasm operators do (the CLI parity gate is the
// byte-level proof against the real wasm guests).

///|
fn test_record(value : String) -> @protocol.Record {
  @protocol.Record::{
    timestamp: 0L,
    key: b"",
    value: @utf8.encode(value),
    headers: [],
  }
}

///|
fn run_native(
  id : String,
  config : String,
  records : Array[@protocol.Record],
) -> Result[Array[@protocol.Record], String] {
  match native_operator_create(id, "1.0.0", config) {
    Ok(op) =>
      match (op.process)([], records) {
        Ok((_state, out)) => Ok(out)
        Err(e) => Err(e)
      }
    Err(e) => Err(e)
  }
}

///|
test "native registry rejects unknown ids and versions" {
  assert_true(native_operator_supported("std.upper", "1.0.0"))
  assert_false(native_operator_supported("std.upper", "9.9.9"))
  assert_false(native_operator_supported("std.aggregate", "1.0.0"))
  match native_operator_create("std.nope", "1.0.0", "{}") {
    Err(e) => assert_true(e.contains("not compiled into this binary"))
    Ok(_) => abort("unknown native operator accepted")
  }
  match native_operator_create("std.upper", "9.9.9", "{}") {
    Err(e) => assert_true(e.contains("9.9.9"))
    Ok(_) => abort("wrong native operator version accepted")
  }
}

///|
test "native upper and identity match their sdk reference behavior" {
  let records = [test_record("mixed Case 42"), test_record("already UPPER")]
  match run_native("std.upper", "{}", records) {
    Ok(out) => {
      assert_eq(out.length(), 2)
      assert_eq(@utf8.decode_lossy(out[0].value), "MIXED CASE 42")
      assert_eq(@utf8.decode_lossy(out[1].value), "ALREADY UPPER")
    }
    Err(e) => abort("upper failed: \{e}")
  }
  match run_native("std.identity", "{}", records) {
    Ok(out) => assert_eq(out[0].value, records[0].value)
    Err(e) => abort("identity failed: \{e}")
  }
}

///|
test "native config validation refuses unknown keys at construction" {
  // every native operator that declares a config contract refuses a key
  // it does not implement; an unread config would be a lie to the author
  let cases : Array[(String, String)] = [
    ("std.keyconst", "{\"key\":\"k\",\"nope\":1}"),
    ("std.filter", "{\"min_len\":1,\"nope\":1}"),
    ("std.predicate", "{\"field\":\"a\",\"op\":\"eq\",\"value\":1,\"nope\":1}"),
    ("std.keyfield", "{\"field\":\"a\",\"nope\":1}"),
  ]
  for c in cases {
    match native_operator_create(c.0, "1.0.0", c.1) {
      Err(e) => assert_true(e.contains("unknown config key"))
      Ok(_) => abort("unknown config key accepted for \{c.0}")
    }
  }
}

///|
test "native filter, predicate and keyfield apply their declared config" {
  let records = [
    test_record("{\"event_name\":\"Rust\",\"mph\":61}"),
    test_record("{\"event_name\":\"jump\",\"mph\":30}"),
    test_record("not json"),
  ]
  match run_native("std.filter", "{\"contains\":\"event_name\"}", records) {
    Ok(out) => assert_eq(out.length(), 2)
    Err(e) => abort("filter failed: \{e}")
  }
  match
    run_native(
      "std.predicate", "{\"field\":\"mph\",\"op\":\"gt\",\"value\":60}", records,
    ) {
    Ok(out) => {
      assert_eq(out.length(), 1)
      assert_eq(
        @utf8.decode_lossy(out[0].value),
        records[0].value |> @utf8.decode_lossy,
      )
    }
    Err(e) => abort("predicate failed: \{e}")
  }
  match
    run_native(
      "std.keyfield", "{\"field\":\"event_name\",\"map\":{\"Rust\":\"rust-lang\"},\"default\":\"other\",\"lowercase\":true}",
      records,
    ) {
    Ok(out) => {
      assert_eq(@utf8.decode_lossy(out[0].key), "rust-lang")
      assert_eq(@utf8.decode_lossy(out[1].key), "other")
      // a record without the field uses the configured default, too
      assert_eq(@utf8.decode_lossy(out[2].key), "other")
    }
    Err(e) => abort("keyfield failed: \{e}")
  }
}

///|
fn keyed_record(key : String, value : String) -> @protocol.Record {
  @protocol.Record::{
    timestamp: 0L,
    key: @utf8.encode(key),
    value: @utf8.encode(value),
    headers: [],
  }
}

///|
fn state_of(entries : Array[@operator.StateEntry], key : String) -> String? {
  for entry in entries {
    if @utf8.decode_lossy(entry.key) == key {
      return Some(@utf8.decode_lossy(entry.value))
    }
  }
  None
}

///|
test "native dedupe is stateful and sees prior state" {
  let op = match native_operator_create("std.dedupe", "1.0.0", "{}") {
    Ok(op) => op
    Err(e) => abort("dedupe create: \{e}")
  }
  assert_true(op.has_state)
  let records = [
    keyed_record("a", "one"),
    keyed_record("b", "two"),
    keyed_record("a", "three"),
  ]
  // fresh state: first a and first b pass, the second a is dropped
  match (op.process)([], records) {
    Ok((updates, out)) => {
      assert_eq(out.length(), 2)
      assert_eq(updates.length(), 2)
      assert_eq(state_of(updates, "a"), Some("1"))
    }
    Err(e) => abort("dedupe fresh state: \{e}")
  }
  // prior state for a drops even the first a of the next batch
  let prior = [
    @operator.StateEntry::{ key: @utf8.encode("a"), value: @utf8.encode("1"), },
  ]
  match (op.process)(prior, records) {
    Ok((updates, out)) => {
      assert_eq(out.length(), 1)
      assert_eq(@utf8.decode_lossy(out[0].key), "b")
      assert_eq(updates.length(), 1)
      assert_eq(@utf8.decode_lossy(updates[0].key), "b")
    }
    Err(e) => abort("dedupe prior state: \{e}")
  }
  // a keyless record is refused by name
  match (op.process)([], [test_record("no key")]) {
    Err(e) => assert_true(e.contains("needs a key on every record"))
    Ok(_) => abort("dedupe accepted a keyless record")
  }
}

///|
test "native counter continues from state and writes one entry per key" {
  let op = match native_operator_create("std.counter", "1.0.0", "{}") {
    Ok(op) => op
    Err(e) => abort("counter create: \{e}")
  }
  assert_true(op.has_state)
  let records = [
    keyed_record("a", ""),
    keyed_record("a", ""),
    keyed_record("b", ""),
  ]
  match (op.process)([], records) {
    Ok((updates, out)) => {
      assert_eq(out.length(), 3)
      assert_eq(@utf8.decode_lossy(out[0].value), "1")
      assert_eq(@utf8.decode_lossy(out[1].value), "2")
      assert_eq(@utf8.decode_lossy(out[2].value), "1")
      // one write per key, not per record
      assert_eq(updates.length(), 2)
      assert_eq(state_of(updates, "a"), Some("2"))
      assert_eq(state_of(updates, "b"), Some("1"))
    }
    Err(e) => abort("counter fresh state: \{e}")
  }
  let prior = [
    @operator.StateEntry::{ key: @utf8.encode("a"), value: @utf8.encode("5"), },
  ]
  match (op.process)(prior, [keyed_record("a", "")]) {
    Ok((_updates, out)) => assert_eq(@utf8.decode_lossy(out[0].value), "6")
    Err(e) => abort("counter prior state: \{e}")
  }
}

///|
test "stateful native operators refuse a non-empty config" {
  match native_operator_create("std.dedupe", "1.0.0", "{\"x\":1}") {
    Err(e) => assert_true(e.contains("takes no config keys"))
    Ok(_) => abort("dedupe accepted a config key")
  }
  match native_operator_create("std.counter", "1.0.0", "{\"x\":1}") {
    Err(e) => assert_true(e.contains("takes no config keys"))
    Ok(_) => abort("counter accepted a config key")
  }
}
