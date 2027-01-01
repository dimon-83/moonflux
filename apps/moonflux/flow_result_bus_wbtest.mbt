// SPDX-License-Identifier: Apache-2.0
// White-box tests for the FlowSpec result_bus -> result-event mapping defaults.
// The end-to-end path is scripts/e2e-p189-result-bus.sh.

///|
fn flow_rb_compiled(text : String) -> @flow.CompiledFlow {
  match @flow.compile_flow(text) {
    Ok(flow) => flow
    Err(issues) => abort("flow rejected: \{issues.length()} issue(s)")
  }
}

///|
const FLOW_RB_ALERT : String = "{\"version\":1,\"id\":\"rb-alert\",\"mode\":\"stream\",\"schemas\":{\"Sample\":{\"fields\":{\"point\":{\"type\":\"string\"},\"cod\":{\"type\":\"float\"},\"ts\":{\"type\":\"datetime\"}}},\"Alert\":{\"key\":\"alertId\",\"fields\":{\"alertId\":{\"type\":\"string\"},\"type\":{\"type\":\"string\"},\"point\":{\"type\":\"string\"},\"status\":{\"type\":\"enum\",\"values\":[\"FIRING\",\"RESOLVED\"]},\"value\":{\"type\":\"float\"},\"threshold\":{\"type\":\"float\"},\"count\":{\"type\":\"int\"},\"firstAt\":{\"type\":\"datetime\"},\"lastAt\":{\"type\":\"datetime\"}}}},\"sources\":{\"s\":{\"connector\":{\"type\":\"file\",\"path\":\"in.jsonl\"},\"schema\":\"Sample\",\"key\":[\"point\"],\"eventTime\":\"ts\",\"timeFormat\":\"iso8601\"}},\"rules\":{\"r\":{\"kind\":\"consecutive\",\"input\":\"s\",\"condition\":{\"field\":\"cod\",\"op\":\"gt\",\"value\":300},\"by\":[\"point\"],\"bucket\":\"1h\",\"count\":8,\"gap\":\"break\",\"late\":\"reject\",\"emits\":{\"firing\":{\"event\":\"COD_CONSECUTIVE_EXCEED\",\"status\":\"FIRING\",\"schema\":\"Alert\"},\"resolved\":{\"event\":\"COD_RECOVERED\",\"status\":\"RESOLVED\",\"schema\":\"Alert\"}}}},\"steps\":[{\"id\":\"out\",\"rule\":\"r\"}],\"results\":{\"out\":{\"schema\":\"Alert\",\"key\":\"alertId\",\"store\":[{\"type\":\"topic\",\"name\":\"rb-alert.alerts\"}]}},\"execution\":{\"state\":{\"topic\":\"rb-alert-state\"}},\"result_bus\":{\"env\":\"prod\",\"tenant\":\"stock\",\"mqtt\":{\"url\":\"mqtt://127.0.0.1:1884\"},\"policy\":{\"include\":[{\"name\":\"alerts\",\"match\":{\"kind\":[\"alert\"]}}],\"default\":false},\"event\":{\"title\":\"t\"}}}"

///|
const FLOW_RB_AGGREGATE : String = "{\"version\":1,\"id\":\"rb-agg\",\"mode\":\"stream\",\"schemas\":{\"Sample\":{\"fields\":{\"point\":{\"type\":\"string\"},\"value\":{\"type\":\"float\"},\"ts\":{\"type\":\"datetime\"}}},\"WindowStats\":{\"key\":\"group\",\"fields\":{\"window_start\":{\"type\":\"datetime\"},\"window_end\":{\"type\":\"datetime\"},\"group\":{\"type\":\"string\"},\"cnt\":{\"type\":\"int\"},\"avgValue\":{\"type\":\"float\"}}}},\"sources\":{\"s\":{\"connector\":{\"type\":\"file\",\"path\":\"in.jsonl\"},\"schema\":\"Sample\",\"key\":[\"point\"],\"eventTime\":\"ts\",\"timeFormat\":\"epoch_ms\"}},\"rules\":{\"stats\":{\"kind\":\"aggregate\",\"input\":\"s\",\"window\":{\"type\":\"tumbling\",\"ms\":1000},\"aggregates\":[{\"op\":\"count\",\"as\":\"cnt\"},{\"op\":\"avg\",\"field\":\"value\",\"as\":\"avgValue\"}],\"having\":\"payload.avgValue > 20\",\"emits\":{\"schema\":\"WindowStats\"}}},\"steps\":[{\"id\":\"out\",\"rule\":\"stats\"}],\"results\":{\"out\":{\"schema\":\"WindowStats\",\"key\":\"group\",\"store\":[{\"type\":\"topic\",\"name\":\"rb-agg.stats\"}]}},\"execution\":{\"state\":{\"topic\":\"rb-agg-state\"}},\"result_bus\":{\"env\":\"prod\",\"tenant\":\"stock\",\"mqtt\":{\"url\":\"mqtt://127.0.0.1:1884\"},\"policy\":{\"include\":[{\"name\":\"windows\",\"match\":{\"kind\":[\"result\"]}}],\"default\":false}}}"

///|
test "alert result_bus defaults event_time to lastAt (iso8601) and keeps rule identity" {
  let flow = flow_rb_compiled(FLOW_RB_ALERT)
  let rb = match flow.result_bus {
    Some(rb) => rb
    None => abort("result_bus missing")
  }
  assert_eq(flow.result_schema_fields.contains("lastAt"), true)
  let cfg = result_bus_test_obj(
    flow_event_transform_json(flow, rb, flow.task_name).stringify(),
  )
  assert_eq(cfg.get("type"), Some(Json::string("result-event")))
  assert_eq(cfg.get("pipeline"), Some(Json::string("rb-alert")))
  assert_eq(cfg.get("rule_id"), Some(Json::string("r")))
  assert_eq(cfg.get("key_field"), Some(Json::string("alertId")))
  assert_eq(cfg.get("event_time_field"), Some(Json::string("lastAt")))
  assert_eq(cfg.get("event_time_format"), Some(Json::string("iso8601")))
  // rule_version/config_version are deterministic content hashes of the rule
  let version = match cfg.get("rule_version") {
    Some(String(v)) => v
    _ => abort("rule_version missing")
  }
  assert_true(version.has_prefix("sha1:"))
  assert_eq(version.length(), 17)
}

///|
test "aggregate result_bus defaults event_time to window_end (epoch_ms)" {
  let flow = flow_rb_compiled(FLOW_RB_AGGREGATE)
  let rb = match flow.result_bus {
    Some(rb) => rb
    None => abort("result_bus missing")
  }
  assert_eq(flow.result_schema_fields.contains("window_end"), true)
  let cfg = result_bus_test_obj(
    flow_event_transform_json(flow, rb, flow.task_name).stringify(),
  )
  assert_eq(cfg.get("event_time_field"), Some(Json::string("window_end")))
  assert_eq(cfg.get("event_time_format"), Some(Json::string("epoch_ms")))
  assert_eq(cfg.get("key_field"), Some(Json::string("group")))
}

///|
test "rule notify hint overrides the result_bus event default" {
  let text = FLOW_RB_ALERT.replace(
    old="\"late\":\"reject\",",
    new="\"late\":\"reject\",\"notify\":{\"enabled\":false,\"reason\":\"informational\"},",
  )
  let flow = flow_rb_compiled(text)
  let rb = match flow.result_bus {
    Some(rb) => rb
    None => abort("result_bus missing")
  }
  let hint = match flow.rule_notify {
    Some(h) => h
    None => abort("rule notify hint missing")
  }
  assert_eq(hint.enabled, false)
  assert_eq(hint.reason, "informational")
  let cfg = result_bus_test_obj(
    flow_event_transform_json(flow, rb, flow.task_name).stringify(),
  )
  assert_eq(cfg.get("notify"), Some(Json::boolean(false)))
  assert_eq(cfg.get("notify_reason"), Some(Json::string("informational")))
}
