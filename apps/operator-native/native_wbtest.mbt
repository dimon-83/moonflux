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
