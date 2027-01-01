// SPDX-License-Identifier: Apache-2.0
// White-box tests for the columnar batch package: operator-id version guard,
// spec validation boundaries, and the scalar expression evaluator.

///|
fn parse_batch_spec(text : String) -> @spec.PipelineSpec {
  match @spec.parse_spec(text) {
    Ok(s) => s
    Err(errors) =>
      abort("test spec rejected: \{errors[0].path}: \{errors[0].message}")
  }
}

///|
fn minimal_spec(extra : String) -> String {
  "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"cb-test\"},\"spec\":{\"source\":{\"type\":\"file\",\"path\":\"in.jsonl\"},\"topic\":{\"name\":\"cb-test-in\"},\"transforms\":[{\"type\":\"mbel-record\",\"unnest\":\"payload.data.sz002164.qfqday\",\"key\":\"\\\"002164\\\"\",\"project\":{\"x\":\"float(item[1])\"}},{\"type\":\"builtin\",\"operator\":\"std.aggregate@1.0.0\",\"config\":{\"window\":\"count\",\"count_size\":5,\"count_interval\":1,\"aggregates\":[{\"op\":\"avg\",\"field\":\"x\",\"as\":\"avg_x\",\"span\":3}]}}],\"sink\":{\"type\":\"file\",\"path\":\"out.jsonl\"}\{extra}}}"
}

///|
fn spec_validation_error(text : String) -> String {
  let spec = parse_batch_spec(text)
  match validate_batch_spec(spec) {
    Ok(_) => abort("batch spec should have been rejected")
    Err(e) => e
  }
}

///|
test "batch operator ids accept only the supported 1.0.0 versions" {
  assert_true(base_operator("std.aggregate") is Ok("std.aggregate"))
  assert_true(base_operator("std.aggregate@1.0.0") is Ok("std.aggregate"))
  match base_operator("std.aggregate@2.0.0") {
    Ok(_) => abort("unsupported version accepted")
    Err(e) => assert_true(e.contains("only version 1.0.0"))
  }
}

///|
test "batch spec validation accepts the supported shape and names refusals" {
  match validate_batch_spec(parse_batch_spec(minimal_spec(""))) {
    Ok((input_path, output_path)) => {
      assert_eq(input_path, "in.jsonl")
      assert_eq(output_path, "out.jsonl")
    }
    Err(e) => abort("valid batch spec rejected: \{e}")
  }
  let with_state = spec_validation_error(
    minimal_spec(",\"state\":{\"topic\":\"s\"}"),
  )
  assert_true(with_state.contains("no state topic"))
  let with_sources = spec_validation_error(
    minimal_spec(
      ",\"sources\":{\"extra\":{\"type\":\"file\",\"path\":\"e.jsonl\"}}",
    ),
  )
  assert_true(with_sources.contains("one primary source only"))
  let with_watermark = spec_validation_error(
    minimal_spec(",\"watermark\":{\"eof_flush\":true}"),
  )
  assert_true(with_watermark.contains("no watermark/EOF"))
  let with_stdout = spec_validation_error(
    "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"cb-test\"},\"spec\":{\"source\":{\"type\":\"file\",\"path\":\"in.jsonl\"},\"topic\":{\"name\":\"cb-test-in\"},\"transforms\":[{\"type\":\"mbel-record\",\"unnest\":\"payload.items\",\"project\":{\"x\":\"float(item[0])\"}}],\"sink\":{\"type\":\"stdout\"}}}",
  )
  assert_true(with_stdout.contains("only a file sink"))
}

///|
test "batch aggregate validation rejects collect and non-count windows" {
  let collect = spec_validation_error(
    "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"cb-test\"},\"spec\":{\"source\":{\"type\":\"file\",\"path\":\"in.jsonl\"},\"topic\":{\"name\":\"cb-test-in\"},\"transforms\":[{\"type\":\"mbel-record\",\"unnest\":\"payload.items\",\"key\":\"\\\"k\\\"\",\"project\":{\"x\":\"float(item[1])\"}},{\"type\":\"builtin\",\"operator\":\"std.aggregate@1.0.0\",\"config\":{\"window\":\"count\",\"count_size\":5,\"count_interval\":1,\"aggregates\":[{\"op\":\"collect\",\"field\":\"x\",\"as\":\"xs\"}]}}],\"sink\":{\"type\":\"file\",\"path\":\"out.jsonl\"}}}",
  )
  assert_true(collect.contains("op 'collect'"))
  let tumbling = spec_validation_error(
    "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"cb-test\"},\"spec\":{\"source\":{\"type\":\"file\",\"path\":\"in.jsonl\"},\"topic\":{\"name\":\"cb-test-in\"},\"transforms\":[{\"type\":\"mbel-record\",\"unnest\":\"payload.items\",\"key\":\"\\\"k\\\"\",\"project\":{\"x\":\"float(item[1])\"}},{\"type\":\"builtin\",\"operator\":\"std.aggregate@1.0.0\",\"config\":{\"window\":\"tumbling\",\"time_field\":\"t\",\"time_format\":\"epoch_ms\",\"window_ms\":5000,\"aggregates\":[{\"op\":\"avg\",\"field\":\"x\",\"as\":\"a\"}]}}],\"sink\":{\"type\":\"file\",\"path\":\"out.jsonl\"}}}",
  )
  assert_true(tumbling.contains("window 'tumbling' is not supported"))
  let bad_filter = spec_validation_error(
    "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"cb-test\"},\"spec\":{\"source\":{\"type\":\"file\",\"path\":\"in.jsonl\"},\"topic\":{\"name\":\"cb-test-in\"},\"transforms\":[{\"type\":\"mbel-record\",\"unnest\":\"payload.items\",\"project\":{\"x\":\"float(item[1])\"}},{\"type\":\"mbel-record\",\"filter\":\"payload.x\"}],\"sink\":{\"type\":\"file\",\"path\":\"out.jsonl\"}}}",
  )
  assert_true(bad_filter.contains("boolean comparison/ternary"))
}

///|
test "scalar expression evaluator handles arithmetic, ternary, null and sqrt" {
  let t = Table::{
    n: 2,
    names: ["a", "b"],
    cols: [
      Col::Num([2.0, 9.0], [true, true]),
      Col::Num([4.0, 16.0], [true, true]),
    ],
    keys: ["k", "k"],
    key_bytes: [b"k", b"k"],
    ts: [0L, 0L],
    headers: [[], []],
  }
  let expr = "(payload.a + payload.b) / 2.0 > 2.0 ? sqrt(payload.b) : 0.0"
  let prog = match compile_numeric(t, expr) {
    Ok(p) => p
    Err(e) => abort("compile failed: \{e}")
  }
  let (v, ok) = match eval_program_all(prog, t) {
    Ok(x) => x
    Err(e) => abort("eval failed: \{e}")
  }
  assert_eq(ok[0], true)
  assert_eq(v[0], 2.0)
  assert_eq(v[1], 4.0)
  match parse_ast("payload.a > 1.0") {
    Ok(n) => assert_true(expr_is_boolean(n))
    Err(e) => abort("parse comparison failed: \{e}")
  }
  match parse_ast("payload.a") {
    Ok(n) => assert_false(expr_is_boolean(n))
    Err(e) => abort("parse field failed: \{e}")
  }
  // A null input propagates through arithmetic; a ternary condition sees it as false.
  let n = Table::{
    n: 1,
    names: ["a"],
    cols: [Col::Num([0.0], [false])],
    keys: ["k"],
    key_bytes: [b"k"],
    ts: [0L],
    headers: [[]],
  }
  let p2 = match compile_numeric(n, "payload.a > 0.0 ? 1.0 : 2.0") {
    Ok(p) => p
    Err(e) => abort("compile failed: \{e}")
  }
  let (v2, ok2) = match eval_program_all(p2, n) {
    Ok(x) => x
    Err(e) => abort("eval failed: \{e}")
  }
  assert_eq(ok2[0], true)
  assert_eq(v2[0], 2.0)
}

///|
test "prelude string replace matches the benchmark date conversion" {
  assert_eq(prelude_replace_all("2021-11-09", "-", ""), "20211109")
  assert_eq(prelude_replace_all("a-b-c", "b", "X"), "a-X-c")
  assert_eq(prelude_replace_all("abc", "", "x"), "abc")
}
