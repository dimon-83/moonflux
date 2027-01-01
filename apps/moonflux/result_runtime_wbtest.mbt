// SPDX-License-Identifier: Apache-2.0
// White-box tests for the Result Bus runtime helpers: the result-event
// transform and the projection record classifier. The end-to-end path (gate,
// MQTT QoS/retain, ledger, cursor) is covered by scripts/e2e-p189-result-bus.sh.

///|
fn result_bus_test_config(extra : String) -> @result.ResultEventConfig {
  let body = "{\"type\":\"result-event\",\"env\":\"prod\",\"tenant\":\"stock\",\"pipeline\":\"demo\",\"rule_id\":\"r1\",\"rule_version\":\"sha1:aaaaaaaaaaaa\",\"config_version\":\"sha1:bbbbbbbbbbbb\",\"key_field\":\"alertId\"" +
    extra +
    "}"
  let parsed = @json.parse(body) catch { _ => abort("test config is not JSON") }
  let obj = match parsed {
    Object(m) => m
    _ => abort("test config is not an object")
  }
  match @result.parse_result_event_config(obj, "cfg") {
    Ok(cfg) => cfg
    Err(issues) => abort("test config rejected: \{issues}")
  }
}

///|
fn result_bus_test_record(value : String) -> @protocol.Record {
  @protocol.Record::{
    timestamp: 1798383600000L,
    key: @utf8.encode("k"),
    value: @utf8.encode(value),
    headers: [],
  }
}

///|
fn result_bus_test_obj(text : String) -> Map[String, Json] {
  let parsed = @json.parse(text) catch { _ => abort("not JSON: \{text}") }
  match parsed {
    Object(m) => m
    _ => abort("not an object: \{text}")
  }
}

///|
test "result-event transform emits Result Event v1 with stable event_id" {
  let cfg = result_bus_test_config(
    ",\"event_type\":\"moonflux.alert.v1\",\"notify\":true,\"notify_reason\":\"unit\"",
  )
  let value = "{\"schema\":\"moonflux.alert.v1\",\"alertId\":\"p:1\",\"type\":\"COD_CONSECUTIVE_EXCEED\",\"status\":\"FIRING\",\"point\":\"p\",\"value\":342,\"count\":8,\"firstAt\":\"2026-12-27T08:00:00.000Z\",\"lastAt\":\"2026-12-27T15:00:00.000Z\"}"
  let first = match
    apply_result_event_transform(
      cfg,
      result_bus_test_record(value),
      1798383601000L,
    ) {
    Ok(record) => record
    Err(e) => abort("transform failed: \{e}")
  }
  let second = match
    apply_result_event_transform(
      cfg,
      result_bus_test_record(value),
      1798383699000L,
    ) {
    Ok(record) => record
    Err(e) => abort("transform failed: \{e}")
  }
  let a = result_bus_test_obj(
    @utf8.decode_lossy(first.value[0:first.value.length()]),
  )
  let b = result_bus_test_obj(
    @utf8.decode_lossy(second.value[0:second.value.length()]),
  )
  assert_eq(a.get("schema"), Some(Json::string("moonflux.result.v1")))
  assert_eq(a.get("event_type"), Some(Json::string("moonflux.alert.v1")))
  assert_eq(a.get("kind"), Some(Json::string("alert")))
  assert_eq(a.get("status"), Some(Json::string("FIRING")))
  assert_eq(a.get("severity"), Some(Json::string("warning")))
  assert_eq(a.get("alert_id"), Some(Json::string("p:1")))
  assert_eq(a.get("notify"), Some(Json::boolean(true)))
  assert_eq(a.get("notify_reason"), Some(Json::string("unit")))
  assert_eq(
    a.get("entity"),
    Some(
      Json::object({ "type": Json::string("point"), "id": Json::string("p") }),
    ),
  )
  // event_time/sequence come from the protocol timestamp; emitted_at is the
  // host clock and does not participate in event_id.
  assert_eq(a.get("event_time"), Some(Json::string("2026-12-27T15:00:00.000Z")))
  assert_eq(a.get("sequence"), Some(Json::number(1798383600000.0)))
  assert_eq(a.get("emitted_at"), Some(Json::string("2026-12-27T15:00:01.000Z")))
  assert_eq(b.get("emitted_at"), Some(Json::string("2026-12-27T15:01:39.000Z")))
  assert_eq(a.get("event_id"), b.get("event_id"))
  // the result log keeps the complete business record under data
  assert_eq(
    a.get("data"),
    Some(@json.parse(value) catch { _ => abort("value is not JSON") }),
  )
  // key/timestamp/headers are preserved for the result topic sink
  assert_eq(first.timestamp, 1798383600000L)
  assert_eq(first.key, @utf8.encode("k"))
}

///|
test "result-event transform derives defaults and rule notify veto" {
  let cfg = result_bus_test_config(
    ",\"notify\":false,\"notify_reason\":\"rule-off\"",
  )
  let value = "{\"group\":\"a\",\"window_start\":1000,\"window_end\":2000,\"cnt\":2,\"avgValue\":40}"
  let record = match
    apply_result_event_transform(
      cfg,
      result_bus_test_record(value),
      1798383601000L,
    ) {
    Ok(record) => record
    Err(e) => abort("transform failed: \{e}")
  }
  let a = result_bus_test_obj(
    @utf8.decode_lossy(record.value[0:record.value.length()]),
  )
  // no status -> kind=result, severity=info; group is the result key
  assert_eq(a.get("kind"), Some(Json::string("result")))
  assert_eq(a.get("severity"), Some(Json::string("info")))
  assert_eq(a.get("event_type"), Some(Json::string("result")))
  assert_eq(a.get("notify"), Some(Json::boolean(false)))
  assert_eq(a.get("notify_reason"), Some(Json::string("rule-off")))
  // this config's key_field is alertId, which the record does not carry, and
  // there is no point field: no entity is invented.
  assert_eq(a.get("entity"), None)
}

///|
test "projector classification skips non-result records and rejects corrupt envelopes" {
  let good = "{\"schema\":\"moonflux.result.v1\",\"event_id\":\"evt-1\",\"event_type\":\"t\",\"event_time\":\"2026-12-27T15:00:00.000Z\",\"emitted_at\":\"2026-12-27T15:00:01.000Z\",\"env\":\"prod\",\"tenant\":\"stock\",\"source\":{\"pipeline\":\"demo\",\"rule_id\":\"r1\",\"rule_version\":\"v\",\"config_version\":\"c\"},\"kind\":\"alert\",\"severity\":\"warning\",\"sequence\":1798383600000,\"title\":\"\",\"message\":\"\",\"data\":{},\"labels\":{},\"trace_id\":\"\"}"
  let legacy = "{\"schema\":\"moonflux.alert.v1\",\"alertId\":\"p:1\",\"status\":\"FIRING\"}"
  let bad = "{\"schema\":\"moonflux.result.v1\",\"event_id\":\"\"}"
  match result_projection_event_of_value(@utf8.encode(good)) {
    Ok(Some(_)) => ()
    _ => abort("valid envelope was not accepted")
  }
  match result_projection_event_of_value(@utf8.encode(legacy)) {
    Ok(None) => ()
    _ => abort("legacy flat alert must be skipped, not projected")
  }
  match result_projection_event_of_value(@utf8.encode(bad)) {
    Err(_) => ()
    _ => abort("corrupt result.v1 envelope must fail closed")
  }
  match result_projection_event_of_value(@utf8.encode("not json")) {
    Ok(None) => ()
    _ => abort("non-JSON record is not a Result Event")
  }
}
