// SPDX-License-Identifier: Apache-2.0
// Whitebox tests for std.topn's pure parts: config validation messages, the
// deterministic ranking order, and the versioned/config-signed state codec.

///|
fn test_cfg(extra : String) -> Result[TopnConfig, String] {
  let base = "\"label_field\":\"customer\",\"score_field\":\"total\","
  let tail = "\"time_field\":\"ts\",\"window_ms\":10000"
  let text = if extra.length() == 0 {
    "\{base}\"n\":3,\{tail}"
  } else {
    "\{base}\"n\":3,\{tail},\{extra}"
  }
  parse_config(@utf8.encode("{" + text + "}"))
}

///|
fn must_cfg(extra : String) -> TopnConfig {
  match test_cfg(extra) {
    Ok(cfg) => cfg
    Err(e) => abort("expected a valid config, got: \{e}")
  }
}

///|
fn expect_cfg_error(text : String, want : String) -> Unit {
  match parse_config(@utf8.encode(text)) {
    Ok(_) => abort("config was accepted: \{text}")
    Err(e) =>
      if !e.contains(want) {
        abort(
          "config error for [\{text}] is [\{e}], expected it to contain [\{want}]",
        )
      }
  }
}

///|
test "config defaults: order desc, time_format iso8601, late reject" {
  let cfg = must_cfg("")
  assert_eq(cfg.order, "desc")
  assert_eq(cfg.time_format, "iso8601")
  assert_eq(cfg.late, "reject")
  assert_eq(cfg.n, 3)
  assert_eq(cfg.window_ms, 10000L)
  assert_eq(cfg.label_field, "customer")
  assert_eq(cfg.score_field, "total")
  assert_eq(cfg.time_field, "ts")
}

///|
test "n is capped at 1..1000 with a clear error" {
  let top = must_cfg("\"n\":1000")
  assert_eq(top.n, 1000)
  let one = must_cfg("\"n\":1")
  assert_eq(one.n, 1)
  expect_cfg_error(
    "{\"label_field\":\"c\",\"score_field\":\"t\",\"n\":0,\"time_field\":\"ts\",\"window_ms\":1000}",
    "n must be an integer between 1 and 1000",
  )
  expect_cfg_error(
    "{\"label_field\":\"c\",\"score_field\":\"t\",\"n\":1001,\"time_field\":\"ts\",\"window_ms\":1000}",
    "n must be an integer between 1 and 1000",
  )
  expect_cfg_error(
    "{\"label_field\":\"c\",\"score_field\":\"t\",\"n\":2.5,\"time_field\":\"ts\",\"window_ms\":1000}",
    "n must be an integer between 1 and 1000",
  )
  expect_cfg_error(
    "{\"label_field\":\"c\",\"score_field\":\"t\",\"n\":\"3\",\"time_field\":\"ts\",\"window_ms\":1000}",
    "n must be an integer between 1 and 1000",
  )
  expect_cfg_error(
    "{\"label_field\":\"c\",\"score_field\":\"t\",\"time_field\":\"ts\",\"window_ms\":1000}",
    "n is required",
  )
}

///|
test "other config errors are named" {
  expect_cfg_error(
    "{\"label_field\":\"c\",\"score_field\":\"t\",\"n\":3,\"time_field\":\"ts\",\"window_ms\":1000,\"bogus\":1}",
    "unknown config key bogus",
  )
  expect_cfg_error(
    "{\"label_field\":\"c\",\"score_field\":\"t\",\"n\":3,\"time_field\":\"ts\",\"window_ms\":1000,\"order\":\"sideways\"}",
    "order must be desc or asc",
  )
  expect_cfg_error(
    "{\"label_field\":\"c\",\"score_field\":\"t\",\"n\":3,\"time_field\":\"ts\",\"window_ms\":0}",
    "window_ms must be a positive integer",
  )
  expect_cfg_error(
    "{\"label_field\":\"c\",\"score_field\":\"t\",\"n\":3,\"time_field\":\"ts\",\"window_ms\":1000,\"late\":\"ignore\"}",
    "late must be reject or drop",
  )
  expect_cfg_error(
    "{\"label_field\":\"c\",\"score_field\":\"t\",\"n\":3,\"time_field\":\"ts\",\"window_ms\":1000,\"time_format\":\"unix\"}",
    "time_format must be iso8601 or epoch_ms",
  )
  expect_cfg_error(
    "{\"score_field\":\"t\",\"n\":3,\"time_field\":\"ts\",\"window_ms\":1000}", "label_field is required",
  )
  expect_cfg_error(
    "{\"label_field\":\"c\",\"n\":3,\"time_field\":\"ts\",\"window_ms\":1000}", "score_field is required",
  )
  expect_cfg_error(
    "{\"label_field\":\"c\",\"score_field\":\"t\",\"n\":3,\"window_ms\":1000}", "time_field is required",
  )
}

///|
fn label_of_json(v : Json) -> String {
  match canonical_label(v) {
    Ok(text) => text
    Err(e) => abort("canonical_label failed: \{e}")
  }
}

///|
fn cand(label : Json, score : Double) -> Candidate {
  Candidate::{ label_json: label_of_json(label), score, }
}

///|
test "label types are preserved and the tie-break is lexicographic" {
  assert_eq(label_of_json(Json::string("a\"b")), "\"a\\\"b\"")
  assert_eq(label_of_json(Json::number(10)), "10")
  // lexicographic JSON text: "10" < "2" (shortlex would also say "2" first
  // because it is shorter; lexical says "10" first because '1' < '2')
  assert_eq(label_of_json(Json::number(10)), "10")
  let ten = cand(Json::number(10), 5.0)
  let two = cand(Json::number(2), 5.0)
  assert_true(candidate_before("desc", ten, two))
  assert_true(!candidate_before("desc", two, ten))
  // "aa" < "b" lexicographically; shortlex would put the shorter "b" first
  let aa = cand(Json::string("aa"), 5.0)
  let b = cand(Json::string("b"), 5.0)
  assert_true(candidate_before("desc", aa, b))
  assert_true(!candidate_before("desc", b, aa))
  // equal score AND equal label: neither precedes the other (stable ties)
  let a2 = cand(Json::string("aa"), 5.0)
  assert_true(!candidate_before("desc", aa, a2))
  assert_true(!candidate_before("desc", a2, aa))
}

///|
test "add_candidate ranks desc/asc, breaks ties by label, and keeps top n" {
  let desc : Array[Candidate] = []
  add_candidate(desc, cand(Json::string("bob"), 80.0), "desc", 3)
  add_candidate(desc, cand(Json::string("alice"), 90.0), "desc", 3)
  add_candidate(desc, cand(Json::string("carol"), 80.0), "desc", 3)
  add_candidate(desc, cand(Json::string("dave"), 70.0), "desc", 3)
  assert_eq(desc.map(fn(c) { c.label_json }), [
    "\"alice\"", "\"bob\"", "\"carol\"",
  ])
  add_candidate(desc, cand(Json::string("carol"), 80.0), "desc", 3)
  assert_eq(desc.map(fn(c) { c.label_json }), [
    "\"alice\"", "\"bob\"", "\"carol\"",
  ])
  let asc : Array[Candidate] = []
  add_candidate(asc, cand(Json::number(10), 5.0), "asc", 2)
  add_candidate(asc, cand(Json::number(2), 5.0), "asc", 2)
  add_candidate(asc, cand(Json::number(7), 3.0), "asc", 2)
  add_candidate(asc, cand(Json::number(9), 8.0), "asc", 2)
  assert_eq(asc.map(fn(c) { c.label_json }), ["7", "10"])
}

///|
test "state is versioned and config-signed, and round-trips candidates" {
  let cfg = must_cfg("")
  let other = must_cfg("\"order\":\"asc\"")
  let gs = GroupState::{
    started: true,
    window_start: 10000L,
    candidates: [
      Candidate::{ label_json: "\"alice\"", score: 90.0, },
      Candidate::{ label_json: "10", score: 80.5, },
    ],
    late_dropped: 2L,
  }
  let text = state_text(cfg, gs)
  let back = match parse_state(cfg, text) {
    Ok(back) => back
    Err(e) => abort("state round-trip failed: \{e}")
  }
  assert_eq(back.window_start, 10000L)
  assert_eq(back.late_dropped, 2L)
  assert_eq(back.candidates.map(fn(c) { c.label_json }), ["\"alice\"", "10"])
  assert_eq(back.candidates.map(fn(c) { c.score }), [90.0, 80.5])
  match parse_state(other, text) {
    Ok(_) => abort("state written for another config was accepted")
    Err(e) => assert_true(e.contains("different configuration"))
  }
  match parse_state(cfg, "{\"v\":2,\"sig\":\"x\"}") {
    Ok(_) => abort("unknown state version was accepted")
    Err(e) => assert_true(e.contains("unknown topn state version"))
  }
  match parse_state(cfg, "not json") {
    Ok(_) => abort("non-JSON state was accepted")
    Err(e) => assert_true(e.contains("not JSON"))
  }
}
