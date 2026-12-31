// SPDX-License-Identifier: Apache-2.0
// Whitebox tests for http_api response shaping (array_fields /
// array_number_fields) — the direct-Tencent path needs positional rows
// mapped to the JSON objects mbel-record operates on.

///|
fn api_from_response(response : String) -> @spec.HttpApiSpec {
  let body = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"api-fields-test\"},\"spec\":{\"source\":{\"type\":\"http_api\",\"url\":\"http://127.0.0.1:1/api\",\"response\":" +
    response +
    "},\"topic\":{\"name\":\"api-fields-test-in\"},\"transforms\":[],\"sink\":{\"type\":\"stdout\"}}}"
  match @spec.parse_spec(body) {
    Ok(spec) =>
      match spec.source {
        @spec.HttpApiSource(api) => api
        _ => abort("expected an http_api source")
      }
    Err(errors) => abort("spec parse failed: \{errors}")
  }
}

///|
fn parse_json(text : String) -> Json {
  match (Ok(@json.parse(text)) catch { e => Err(e) }) {
    Ok(doc) => doc
    Err(e) => abort("fixture JSON does not parse: \{e}")
  }
}

///|
fn value_json(record : @protocol.Record) -> Json {
  let text = @utf8.decode_lossy(record.value[0:record.value.length()])
  parse_json(text)
}

///|
fn key_text(record : @protocol.Record) -> String {
  @utf8.decode_lossy(record.key[0:record.key.length()])
}

///|
test "http_api array_fields shape rows and array_number_fields coerce numeric strings" {
  let api = api_from_response(
    "{\"items\":\"data.sz002164.qfqday\",\"key\":\"date\",\"array_fields\":[\"date\",\"open\",\"close\",\"high\",\"low\",\"volume\"],\"array_number_fields\":[\"open\",\"close\",\"high\",\"low\",\"volume\"]}",
  )
  let doc = parse_json(
    "{\"data\":{\"sz002164\":{\"qfqday\":[[\"2026-12-29\",\"28.10\",\"28.58\",\"28.70\",\"28.00\",\"12345.000\"],[\"2026-12-30\",\"28.20\",\"28.40\",\"28.60\",\"28.05\",\"23456.000\"]]}}}",
  )
  let (records, count) = match http_api_records_from_json(api, doc, 7L) {
    Ok(parts) => parts
    Err(e) => abort("array shaping failed: \{e}")
  }
  assert_eq(count, 2L)
  assert_eq(records.length(), 2)
  assert_eq(key_text(records[0]), "2026-12-29")
  assert_eq(key_text(records[1]), "2026-12-30")
  assert_eq(
    value_json(records[0]),
    parse_json(
      "{\"date\":\"2026-12-29\",\"open\":28.1,\"close\":28.58,\"high\":28.7,\"low\":28.0,\"volume\":12345}",
    ),
  )
  assert_eq(
    value_json(records[1]),
    parse_json(
      "{\"date\":\"2026-12-30\",\"open\":28.2,\"close\":28.4,\"high\":28.6,\"low\":28.05,\"volume\":23456}",
    ),
  )
}

///|
test "http_api array_fields without number coercion preserve raw JSON values" {
  let api = api_from_response(
    "{\"items\":\"data.sz002164.qfqday\",\"array_fields\":[\"date\",\"open\",\"raw_num\"]}",
  )
  let doc = parse_json(
    "{\"data\":{\"sz002164\":{\"qfqday\":[[\"2026-12-29\",\"28.10\",3.5]]}}}",
  )
  let (records, _) = match http_api_records_from_json(api, doc, 7L) {
    Ok(parts) => parts
    Err(e) => abort("array shaping failed: \{e}")
  }
  // Without array_number_fields the first value stays the API's string;
  // numeric JSON values pass through unchanged.
  assert_eq(
    value_json(records[0]),
    parse_json("{\"date\":\"2026-12-29\",\"open\":\"28.10\",\"raw_num\":3.5}"),
  )
}

///|
test "http_api array_fields fail closed on wrong shape or non-numeric fields" {
  let api = api_from_response(
    "{\"items\":\"items\",\"array_fields\":[\"date\",\"open\"],\"array_number_fields\":[\"open\"]}",
  )
  // fewer elements than declared fields
  match
    http_api_records_from_json(
      api,
      parse_json("{\"items\":[[\"2026-12-29\"]]}"),
      7L,
    ) {
    Ok(_) => abort("short array item was accepted")
    Err(e) => assert_true(e.contains("1 elements") && e.contains("declares 2"))
  }
  // an object item cannot be positionally mapped
  match
    http_api_records_from_json(
      api,
      parse_json("{\"items\":[{\"date\":\"2026-12-29\",\"open\":1}]}"),
      7L,
    ) {
    Ok(_) => abort("object item was accepted with array_fields")
    Err(e) => assert_true(e.contains("is not an array"))
  }
  // a declared numeric field that is not a number must not pass silently
  match
    http_api_records_from_json(
      api,
      parse_json("{\"items\":[[\"2026-12-29\",\"not-a-number\"]]}"),
      7L,
    ) {
    Ok(_) => abort("non-numeric field was accepted")
    Err(e) =>
      assert_true(e.contains("field \"open\"") && e.contains("numeric string"))
  }
}

///|
test "http_api object items remain untouched when array_fields is absent" {
  let api = api_from_response("{\"items\":\"items\",\"key\":\"id\"}")
  let (records, _) = match
    http_api_records_from_json(
      api,
      parse_json("{\"items\":[{\"id\":\"a\",\"value\":1}]}"),
      7L,
    ) {
    Ok(parts) => parts
    Err(e) => abort("object items failed: \{e}")
  }
  assert_eq(key_text(records[0]), "a")
  assert_eq(value_json(records[0]), parse_json("{\"id\":\"a\",\"value\":1}"))
}
