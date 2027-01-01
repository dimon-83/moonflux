// SPDX-License-Identifier: Apache-2.0
// White-box contracts for the pure MCP package: JSON-RPC framing, modern
// per-request metadata and version errors, JSON Schema validation, canonical
// JSON / plan ids, Skill template rendering and the tool result envelope.

///|
fn obj(entries : Array[(String, Json)]) -> Json {
  let map : Map[String, Json] = Map([])
  for pair in entries {
    map[pair.0] = pair.1
  }
  Json::object(map)
}

///|
fn str(text : String) -> Json {
  Json::string(text)
}

///|
fn parse_ok(text : String) -> Json {
  try! @json.parse(text)
}

///|
test "canonical json sorts keys and plan ids are content hashes" {
  let a = obj([("b", Json::number(1.0)), ("a", str("x"))])
  let b = obj([("a", str("x")), ("b", Json::number(1.0))])
  assert_eq(canonical_json(a), "{\"a\":\"x\",\"b\":1}")
  assert_eq(canonical_json(a), canonical_json(b))
  let plan_a = plan_id("pipeline", a, Json::null(), ".moonflux-data")
  let plan_b = plan_id("pipeline", b, Json::null(), ".moonflux-data")
  assert_eq(plan_a, plan_b)
  assert_true(plan_a.has_prefix("sha256:"))
  assert_true(plan_id("pipeline", a, Json::null(), "other") != plan_a)
  assert_true(plan_id("pipeline", a, str("state"), ".moonflux-data") != plan_a)
  let changed = obj([("a", str("y")), ("b", Json::number(1.0))])
  assert_true(
    plan_id("pipeline", changed, Json::null(), ".moonflux-data") != plan_a,
  )
  assert_eq(sha256_hex("abc").length(), 64)
}

///|
test "jsonrpc parses requests, notifications and refuses bad envelopes" {
  let req = parse_incoming(
    obj([
      ("jsonrpc", str("2.0")),
      ("id", Json::number(1.0)),
      ("method", str("tools/list")),
      ("params", obj([("_meta", obj([("x", Json::boolean(true))]))])),
    ]),
  )
  match req {
    Ok(Incoming::Request(r)) => {
      assert_eq(r.method, "tools/list")
      assert_eq(r.id, Json::number(1.0))
    }
    _ => fail("expected a request")
  }
  let note = parse_incoming(
    obj([("jsonrpc", str("2.0")), ("method", str("notifications/initialized"))]),
  )
  match note {
    Ok(Incoming::Notification(n)) => {
      assert_eq(n.method, "notifications/initialized")
      assert_eq(canonical_json(n.params), "{}")
    }
    _ => fail("expected a notification")
  }
  // null id is not a valid request (MCP 2026-07-28)
  match
    parse_incoming(
      obj([("jsonrpc", str("2.0")), ("id", Json::null()), ("method", str("x"))]),
    ) {
    Err(e) => assert_eq(e.code, INVALID_REQUEST)
    Ok(_) => fail("null id must be rejected")
  }
  // batch arrays are not a single JSON-RPC message
  match
    parse_incoming(
      Json::array([obj([("jsonrpc", str("2.0")), ("method", str("x"))])]),
    ) {
    Err(e) => assert_eq(e.code, INVALID_REQUEST)
    Ok(_) => fail("batch arrays must be rejected")
  }
  // parse error code
  match parse_incoming_text("{not json") {
    Err(e) => assert_eq(e.code, PARSE_ERROR)
    Ok(_) => fail("bad JSON must be a parse error")
  }
  // success and error envelopes
  let ok = encode_result(
    Json::number(7.0),
    obj([("resultType", str("complete"))]),
  )
  assert_eq(
    canonical_json(ok),
    "{\"id\":7,\"jsonrpc\":\"2.0\",\"result\":{\"resultType\":\"complete\"}}",
  )
  let err = encode_error(
    None,
    RpcError::new(METHOD_NOT_FOUND, "Method not found"),
  )
  assert_eq(
    canonical_json(err),
    "{\"error\":{\"code\":-32601,\"message\":\"Method not found\"},\"id\":null,\"jsonrpc\":\"2.0\"}",
  )
}

///|
test "modern metadata is required and version negotiation is specific" {
  let params = obj([
    (
      "_meta",
      obj([
        (META_PROTOCOL_VERSION, str("2026-07-28")),
        (META_CLIENT_CAPABILITIES, obj([])),
      ]),
    ),
  ])
  let meta = match parse_request_meta(params) {
    Ok(meta) => meta
    Err(_) => fail("valid metadata must parse")
  }
  assert_eq(meta.protocol_version, "2026-07-28")
  assert_eq(canonical_json(meta.client_capabilities), "{}")
  assert_true(meta.client_info is None)
  // missing both required keys names them
  match parse_request_meta(obj([("_meta", obj([]))])) {
    Err(e) => {
      assert_eq(e.code, INVALID_PARAMS)
      assert_true(e.message.contains(META_PROTOCOL_VERSION))
      assert_true(e.message.contains(META_CLIENT_CAPABILITIES))
    }
    Ok(_) => fail("missing _meta envelope must be rejected")
  }
  // version check: supported passes; unknown is -32022 with data
  assert_true(check_modern_version("2026-07-28") is Ok(_))
  match check_modern_version("1900-01-01") {
    Err(e) => {
      assert_eq(e.code, UNSUPPORTED_PROTOCOL_VERSION)
      match e.data {
        Some(Object(data)) => {
          assert_eq(data.get("requested"), Some(str("1900-01-01")))
          assert_true(data.get("supported") is Some(Array(_)))
        }
        _ => fail("UnsupportedProtocolVersionError must carry data")
      }
    }
    Ok(_) => fail("unknown version must be rejected")
  }
  // legacy negotiation returns the requested supported version, else latest legacy
  assert_eq(negotiate_legacy_version("2025-06-18"), "2025-06-18")
  assert_eq(negotiate_legacy_version("2099-01-01"), LATEST_LEGACY_VERSION)
  // server/discover advertises every supported version + cache hints
  let discover = discover_result(server_info_json("0.1.7"), 3600000, Some("hi"))
  match discover {
    Object(map) => {
      assert_eq(map.get("resultType"), Some(str("complete")))
      assert_true(map.get("ttlMs") is Some(Number(_, ..)))
      assert_eq(map.get("cacheScope"), Some(str("public")))
      assert_eq(map.get("instructions"), Some(str("hi")))
      match map.get("supportedVersions") {
        Some(Array(versions)) => {
          assert_true(versions.contains(str("2026-07-28")))
          assert_true(versions.contains(str("2025-11-25")))
        }
        _ => fail("supportedVersions missing")
      }
    }
    _ => fail("discover result must be an object")
  }
}

///|
test "json schema subset validates types and collects paths deterministically" {
  let schema = parse_ok(
    "{\"type\":\"object\",\"additionalProperties\":false,\"required\":[\"name\",\"count\"],\"properties\":{\"name\":{\"type\":\"string\",\"minLength\":2,\"maxLength\":5},\"count\":{\"type\":\"integer\",\"minimum\":1,\"maximum\":3},\"mode\":{\"type\":\"string\",\"enum\":[\"a\",\"b\"]},\"tags\":{\"type\":\"array\",\"maxItems\":2,\"items\":{\"type\":\"string\"}}}}",
  )
  let good = parse_ok(
    "{\"name\":\"abc\",\"count\":2,\"mode\":\"a\",\"tags\":[\"x\",\"y\"]}",
  )
  assert_eq(validate_schema(schema, good).length(), 0)
  let bad = parse_ok(
    "{\"name\":\"a\",\"count\":9,\"mode\":\"c\",\"tags\":[\"x\",\"y\",\"z\"],\"extra\":true}",
  )
  let issues = validate_schema(schema, bad)
  let codes : Array[String] = []
  for issue in issues {
    codes.push("\{issue.path}:\{issue.code}")
  }
  assert_eq(codes, [
    "$.count:bad_value", "$.extra:unknown_field", "$.mode:bad_value", "$.name:bad_value",
    "$.tags:limit_exceeded",
  ])
  // required fields are reported by path
  let missing = validate_schema(schema, obj([("name", str("abc"))]))
  assert_true(
    missing.contains(SchemaIssue::{
      path: "$.count",
      code: "missing_field",
      message: "missing required field 'count'",
    }),
  )
  // integer vs number: 1.5 is not an integer; 1.0 is
  let int_schema = parse_ok("{\"type\":\"integer\"}")
  assert_eq(validate_schema(int_schema, Json::number(1.5)).length(), 1)
  assert_eq(validate_schema(int_schema, Json::number(1.0)).length(), 0)
  // arrays validate items with indexed paths
  let array_schema = parse_ok(
    "{\"type\":\"array\",\"items\":{\"type\":\"string\",\"maxLength\":2}}",
  )
  let array_issues = validate_schema(
    array_schema,
    parse_ok("[\"ok\",\"long\"]"),
  )
  assert_eq(array_issues.length(), 1)
  assert_eq(array_issues[0].path, "$[1]")
  assert_eq(array_issues[0].code, "limit_exceeded")
}

///|
test "template rendering replaces whole values only" {
  let template = parse_ok(
    "{\"id\":\"{{flow_id}}\",\"threshold\":\"{{threshold}}\",\"nested\":{\"count\":\"{{count}}\"},\"literal\":\"prefix {{flow_id}} suffix\",\"list\":[\"{{flow_id}}\",\"keep\"]}",
  )
  let params = obj([
    ("flow_id", str("cod-alert")),
    ("threshold", Json::number(300.0)),
    ("count", Json::number(8.0)),
  ])
  let rendered = match render_template(template, params) {
    Ok(rendered) => rendered
    Err(_) => fail("valid template must render")
  }
  assert_eq(
    canonical_json(rendered),
    "{\"id\":\"cod-alert\",\"list\":[\"cod-alert\",\"keep\"],\"literal\":\"prefix {{flow_id}} suffix\",\"nested\":{\"count\":8},\"threshold\":300}",
  )
  // missing parameter names the path and the placeholder
  match render_template(template, obj([("flow_id", str("x"))])) {
    Err(issues) => {
      assert_true(issues.length() >= 2)
      assert_eq(issues[0].code, "missing_field")
    }
    Ok(_) => fail("missing parameters must be rejected")
  }
  // malformed placeholder (not an identifier) is rejected rather than left behind
  match render_template(obj([("x", str("{{bad-name}}"))]), obj([])) {
    Err(issues) => assert_eq(issues[0].code, "bad_value")
    Ok(_) => fail("malformed placeholder must be rejected")
  }
  // placeholder discovery is sorted and de-duplicated
  assert_eq(template_placeholder_names(template), [
    "count", "flow_id", "threshold",
  ])
}

///|
test "tool specs and the canonical result envelope" {
  let schema = parse_ok(
    "{\"type\":\"object\",\"additionalProperties\":false,\"properties\":{}}",
  )
  let good = read_only_tool(
    "moonflux_doctor",
    Some("Doctor"),
    "Platform facts",
    schema,
  )
  assert_eq(validate_tool_spec(good).length(), 0)
  let bad = read_only_tool(
    "bad name",
    None,
    "",
    parse_ok("{\"type\":\"object\"}"),
  )
  let problems = validate_tool_spec(bad)
  assert_true(problems.length() >= 3)
  assert_true(
    problems.contains(
      "tool name 'bad name' contains a character outside [A-Za-z0-9_.-]",
    ),
  )

  let ok = ok_tool_result(obj([("x", Json::number(1.0))]), ["warn"], false)
  match ok {
    Object(map) => {
      assert_eq(map.get("isError"), Some(Json::boolean(false)))
      let text = match map.get("content") {
        Some(Array(items)) =>
          match items[0] {
            Object(content) =>
              match content.get("text") {
                Some(String(text)) => text
                _ => fail("text missing")
              }
            _ => fail("content[0] missing")
          }
        _ => fail("content missing")
      }
      assert_true(text.contains("\"ok\":true"))
      assert_true(text.contains("\"warnings\":[\"warn\"]"))
      assert_true(text.contains("\"truncated\":false"))
      assert_true(map.contains("structuredContent"))
    }
    _ => fail("result must be an object")
  }
  let err = schema_error_tool_result([
    SchemaIssue::{
      path: "$.count",
      code: "bad_type",
      message: "expected integer",
    },
  ])
  match err {
    Object(map) => {
      assert_eq(map.get("isError"), Some(Json::boolean(true)))
      match map.get("structuredContent") {
        Some(Object(envelope)) => {
          assert_eq(envelope.get("ok"), Some(Json::boolean(false)))
          match envelope.get("error") {
            Some(Object(error)) =>
              assert_eq(error.get("code"), Some(str("bad_type")))
            _ => fail("error object missing")
          }
        }
        _ => fail("structuredContent missing")
      }
    }
    _ => fail("error result must be an object")
  }
}

///|
test "complete results are era-aware" {
  let body = obj([("tools", Json::array([]))])
  let modern = complete_result(body, true, server_info_json("0.1.7"))
  match modern {
    Object(map) => {
      assert_eq(map.get("resultType"), Some(str("complete")))
      assert_true(map.contains("_meta"))
    }
    _ => fail("result must be an object")
  }
  let legacy_body = obj([("tools", Json::array([]))])
  let legacy = complete_result(legacy_body, false, server_info_json("0.1.7"))
  match legacy {
    Object(map) => {
      assert_true(!map.contains("resultType"))
      assert_true(!map.contains("_meta"))
    }
    _ => fail("result must be an object")
  }
  let cached = with_cache_hints(obj([("x", Json::boolean(true))]), -5, "weird")
  match cached {
    Object(map) => {
      assert_eq(map.get("ttlMs"), Some(Json::number(0.0)))
      assert_eq(map.get("cacheScope"), Some(str("private")))
    }
    _ => fail("cacheable result must be an object")
  }
}
