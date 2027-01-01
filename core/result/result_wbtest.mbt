// SPDX-License-Identifier: Apache-2.0
// Whitebox tests for core/result: the Result Event v1 contract, Projection
// Gate ordering/matching, policy normalization/versioning, MQTT URL building,
// traceparent extraction and ledger records. Contract: docs/result-bus.md.

///|
fn parse_json(text : String) -> Json {
  @json.parse(text) catch {
    _ => abort("test fixture is not JSON: \{text}")
  }
}

///|
fn parse_obj(text : String) -> Map[String, Json] {
  match parse_json(text) {
    Object(m) => m
    _ => abort("test fixture is not a JSON object: \{text}")
  }
}

///|
fn as_obj(json : Json) -> Map[String, Json] {
  match json {
    Object(m) => m
    _ => abort("expected a JSON object")
  }
}

///|
fn str_field(obj : Map[String, Json], key : String) -> String {
  match obj.get(key) {
    Some(String(s)) => s
    _ => abort("missing string field \"\{key}\"")
  }
}

///|
fn cfg_of(text : String) -> ResultEventConfig {
  match parse_result_event_config(parse_obj(text), "cfg") {
    Ok(cfg) => cfg
    Err(issues) => abort("test config rejected: \{issues}")
  }
}

///|
fn policy_of(text : String) -> ProjectionPolicy {
  match parse_projection_policy(parse_obj(text), "policy") {
    Ok(policy) => policy
    Err(issues) => abort("test policy rejected: \{issues}")
  }
}

///|
fn build_event(
  cfg : ResultEventConfig,
  record : String,
  ts : Int64,
  emitted : Int64,
  trace : String,
) -> Json {
  match build_result_event(cfg, parse_json(record), ts, emitted, trace) {
    Ok(event) => event
    Err(e) => abort("build_result_event failed: \{e}")
  }
}

///|
fn with_field(event : Json, key : String, value : Json) -> Json {
  let src = as_obj(event)
  let out : Map[String, Json] = Map([])
  for k, v in src {
    out[k] = v
  }
  out[key] = value
  Json::object(out)
}

///|
fn without_field(event : Json, key : String) -> Json {
  let src = as_obj(event)
  let out : Map[String, Json] = Map([])
  for k, v in src {
    if k != key {
      out[k] = v
    }
  }
  Json::object(out)
}

///|
fn[T] expect_issue(
  res : Result[T, Array[ResultIssue]],
  path : String,
  code : String,
) -> Unit {
  match res {
    Ok(_) => abort("expected issue \{path} (\{code}), got Ok")
    Err(issues) => {
      let found = issues.iter().any(fn(i) { i.path == path && i.code == code })
      if !found {
        let sb = StringBuilder::new()
        sb.write_string("expected issue path=\{path} code=\{code}; got:")
        for i in issues {
          sb.write_string("\n  \{i.path} [\{i.code}] \{i.message}")
        }
        abort(sb.to_string())
      }
    }
  }
}

///|
fn expect_build_err(cfg : ResultEventConfig, record : Json) -> String {
  match build_result_event(cfg, record, 1798383600000L, 1798383600000L, "") {
    Ok(_) => abort("expected build_result_event to fail")
    Err(e) => e
  }
}

///|
fn expect_invalid_event(event : Json, needle : String) -> Unit {
  match validate_result_event(event) {
    Ok(_) => abort("expected validation error naming \"\{needle}\"")
    Err(msg) =>
      if !msg.contains(needle) {
        abort("validation error \"\{msg}\" does not name \"\{needle}\"")
      }
  }
}

///|
const DEFAULT_ALERT_CFG : String = "{\"type\":\"result-event\",\"env\":\"prod\",\"tenant\":\"stock\",\"pipeline\":\"cod-alert\",\"rule_id\":\"cod_run\",\"rule_version\":\"sha1:1a2b3c4d5e6f\",\"config_version\":\"sha1:1a2b3c4d5e6f\"}"

///|
const ALERT_RECORD : String = "{\"schema\":\"moonflux.alert.v1\",\"alertId\":\"CN_in_COD:1798383600000\",\"type\":\"COD_CONSECUTIVE_EXCEED\",\"status\":\"FIRING\",\"point\":\"CN_in_COD\",\"metric\":\"COD\",\"value\":342,\"threshold\":300,\"count\":8,\"firstAt\":\"2026-12-27T08:00:00.000Z\",\"lastAt\":\"2026-12-27T15:00:00.000Z\"}"

///|
test "default alert mapping builds the §3 example envelope" {
  let cfg = cfg_of(DEFAULT_ALERT_CFG)
  let event = build_event(
    cfg,
    ALERT_RECORD,
    1798383600000L,
    1798383601234L,
    "0af7651916cd43dd8448eb211c80319c",
  )
  let o = as_obj(event)
  assert_eq(o.get("schema"), Some(Json::string("moonflux.result.v1")))
  assert_eq(
    o.get("event_id"),
    Some(Json::string("evt-3fa00e915cc1b96c959896cd87cee693")),
  )
  assert_eq(o.get("event_type"), Some(Json::string("moonflux.alert.v1")))
  assert_eq(o.get("event_time"), Some(Json::string("2026-12-27T15:00:00.000Z")))
  assert_eq(o.get("emitted_at"), Some(Json::string("2026-12-27T15:00:01.234Z")))
  assert_eq(o.get("env"), Some(Json::string("prod")))
  assert_eq(o.get("tenant"), Some(Json::string("stock")))
  assert_eq(
    o.get("source"),
    Some(
      Json::object({
        "pipeline": Json::string("cod-alert"),
        "rule_id": Json::string("cod_run"),
        "rule_version": Json::string("sha1:1a2b3c4d5e6f"),
        "config_version": Json::string("sha1:1a2b3c4d5e6f"),
      }),
    ),
  )
  assert_eq(
    o.get("entity"),
    Some(
      Json::object({
        "type": Json::string("point"),
        "id": Json::string("CN_in_COD"),
      }),
    ),
  )
  assert_eq(o.get("alert_id"), Some(Json::string("CN_in_COD:1798383600000")))
  assert_eq(o.get("kind"), Some(Json::string("alert")))
  assert_eq(o.get("status"), Some(Json::string("FIRING")))
  assert_eq(o.get("severity"), Some(Json::string("warning")))
  assert_eq(o.get("sequence"), Some(Json::number(1798383600000.0)))
  assert_eq(o.get("title"), Some(Json::string("COD_CONSECUTIVE_EXCEED")))
  assert_eq(o.get("message"), Some(Json::string("")))
  assert_eq(o.get("data"), Some(parse_json(ALERT_RECORD)))
  assert_eq(o.get("labels"), Some(Json::object(Map([]))))
  assert_eq(
    o.get("trace_id"),
    Some(Json::string("0af7651916cd43dd8448eb211c80319c")),
  )
  assert_eq(o.get("notify"), Some(Json::boolean(true)))
  assert_eq(o.get("notify_reason"), None)
  // the envelope validates and has exactly the required + optional fields
  assert_true(validate_result_event(event) is Ok(_))
  // event_id is "evt-" + 32 lowercase hex of the canonical hashed body
  let evt = str_field(o, "event_id")
  assert_eq(evt.length(), 36)
  assert_true(evt.has_prefix("evt-"))
}

///|
test "aggregate-like record defaults: kind=result, severity=info, key_field entity" {
  let cfg = cfg_of(
    "{\"type\":\"result-event\",\"env\":\"prod\",\"tenant\":\"stock\",\"pipeline\":\"agg-flow\",\"rule_id\":\"stats\",\"rule_version\":\"v1\",\"config_version\":\"c1\",\"key_field\":\"group\"}",
  )
  let record = "{\"window_start\":\"2026-12-27T15:00:00.000Z\",\"window_end\":\"2026-12-27T15:01:00.000Z\",\"group\":\"a\",\"cnt\":2,\"avgValue\":40}"
  let event = build_event(cfg, record, 1798383600000L, 1798383600000L, "")
  let o = as_obj(event)
  assert_eq(
    o.get("event_id"),
    Some(Json::string("evt-6351c64072115ccbf6da9d38330bc486")),
  )
  assert_eq(o.get("event_type"), Some(Json::string("result")))
  assert_eq(o.get("kind"), Some(Json::string("result")))
  assert_eq(o.get("severity"), Some(Json::string("info")))
  assert_eq(o.get("status"), None)
  assert_eq(o.get("alert_id"), None)
  assert_eq(o.get("title"), Some(Json::string("")))
  assert_eq(o.get("message"), Some(Json::string("")))
  assert_eq(
    o.get("entity"),
    Some(
      Json::object({ "type": Json::string("group"), "id": Json::string("a") }),
    ),
  )
  assert_eq(o.get("data"), Some(parse_json(record)))
  assert_eq(o.get("notify"), Some(Json::boolean(true)))
  assert_eq(o.get("notify_reason"), None)
  assert_true(validate_result_event(event) is Ok(_))
  // numeric key values render as decimal text
  let numeric = build_event(
    cfg, "{\"group\":42,\"cnt\":1}", 1798383600000L, 1798383600000L, "",
  )
  assert_eq(
    as_obj(numeric).get("entity"),
    Some(
      Json::object({ "type": Json::string("group"), "id": Json::string("42") }),
    ),
  )
  // no point and no usable key field -> no entity is invented
  let no_entity_cfg = cfg_of(
    "{\"type\":\"result-event\",\"env\":\"prod\",\"tenant\":\"stock\",\"pipeline\":\"agg-flow\"}",
  )
  let plain = build_event(
    no_entity_cfg, "{\"cnt\":1}", 1798383600000L, 1798383600000L, "",
  )
  assert_eq(as_obj(plain).get("entity"), None)
}

///|
test "event_time follows event_time_field, not the ingest timestamp" {
  // iso8601 field: the alert's lastAt is the event time even though the
  // protocol timestamp (ingest) is 2027-01-01.
  let cfg = cfg_of(
    "{\"type\":\"result-event\",\"env\":\"prod\",\"tenant\":\"stock\",\"pipeline\":\"cod-alert\",\"rule_id\":\"cod_run\",\"rule_version\":\"sha1:1a2b3c4d5e6f\",\"config_version\":\"sha1:1a2b3c4d5e6f\",\"event_time_field\":\"lastAt\"}",
  )
  let event = build_event(
    cfg,
    ALERT_RECORD,
    1798844400000L,
    1798761600000L,
    "0af7651916cd43dd8448eb211c80319c",
  )
  let o = as_obj(event)
  assert_eq(o.get("event_time"), Some(Json::string("2026-12-27T15:00:00.000Z")))
  assert_eq(o.get("sequence"), Some(Json::number(1798383600000.0)))
  assert_eq(o.get("emitted_at"), Some(Json::string("2027-01-01T00:00:00.000Z")))
  // identical envelope body to the default-mapping example: same event_id
  assert_eq(
    o.get("event_id"),
    Some(Json::string("evt-3fa00e915cc1b96c959896cd87cee693")),
  )
  // event_time/sequence are independent of the ingest timestamp
  let other_ingest = build_event(
    cfg,
    ALERT_RECORD,
    1798383600000L,
    1798383600000L,
    "0af7651916cd43dd8448eb211c80319c",
  )
  assert_eq(as_obj(other_ingest).get("event_id"), o.get("event_id"))
  assert_eq(
    as_obj(other_ingest).get("event_time"),
    Some(Json::string("2026-12-27T15:00:00.000Z")),
  )
  // epoch_ms field: a numeric business timestamp becomes sequence directly
  let epoch_cfg = cfg_of(
    "{\"type\":\"result-event\",\"env\":\"prod\",\"tenant\":\"stock\",\"pipeline\":\"agg-flow\",\"rule_id\":\"stats\",\"rule_version\":\"v1\",\"config_version\":\"c1\",\"key_field\":\"group\",\"event_time_field\":\"window_end\",\"event_time_format\":\"epoch_ms\"}",
  )
  let epoch_record = "{\"window_start\":\"2026-12-27T14:59:00.000Z\",\"window_end\":1798383600000,\"group\":\"a\",\"cnt\":2}"
  let epoch_event = build_event(
    epoch_cfg, epoch_record, 1798844400000L, 1798844400000L, "",
  )
  let eo = as_obj(epoch_event)
  assert_eq(
    eo.get("event_time"),
    Some(Json::string("2026-12-27T15:00:00.000Z")),
  )
  assert_eq(eo.get("sequence"), Some(Json::number(1798383600000.0)))
  assert_eq(
    eo.get("entity"),
    Some(
      Json::object({ "type": Json::string("group"), "id": Json::string("a") }),
    ),
  )
  // different ingest timestamp -> same event id; different window_end -> new id
  let epoch_same = build_event(
    epoch_cfg, epoch_record, 1798383600000L, 1798383600000L, "",
  )
  assert_eq(as_obj(epoch_same).get("event_id"), eo.get("event_id"))
  let epoch_moved = build_event(
    epoch_cfg,
    epoch_record.replace(old="1798383600000", new="1798383660000"),
    1798844400000L,
    1798844400000L,
    "",
  )
  assert_eq(
    as_obj(epoch_moved).get("event_time"),
    Some(Json::string("2026-12-27T15:01:00.000Z")),
  )
  assert_true(
    str_field(as_obj(epoch_moved), "event_id") != str_field(eo, "event_id"),
  )
  // an unset event_time_field never looks at the record fields (inline
  // lastAt / window_end are just data)
  let plain_cfg = cfg_of(DEFAULT_ALERT_CFG)
  let plain = as_obj(
    build_event(plain_cfg, ALERT_RECORD, 1798844400000L, 1798844400000L, ""),
  )
  assert_eq(
    plain.get("event_time"),
    Some(Json::string("2027-01-01T23:00:00.000Z")),
  )
  assert_eq(plain.get("sequence"), Some(Json::number(1798844400000.0)))
}

///|
test "event_time_field failures name the field and never fall back" {
  let iso_cfg = cfg_of(
    "{\"type\":\"result-event\",\"env\":\"prod\",\"tenant\":\"stock\",\"pipeline\":\"pf\",\"event_time_field\":\"ts\"}",
  )
  // missing field
  let missing = expect_build_err(iso_cfg, parse_json("{\"type\":\"X\"}"))
  assert_true(missing.contains("event_time_field"))
  assert_true(missing.contains("ts"))
  // wrong type for iso8601 (number)
  let wrong_num = expect_build_err(
    iso_cfg,
    parse_json("{\"ts\":1798383600000}"),
  )
  assert_true(wrong_num.contains("event_time_field"))
  assert_true(wrong_num.contains("ts"))
  // not a timestamp
  let bad_text = expect_build_err(iso_cfg, parse_json("{\"ts\":\"yesterday\"}"))
  assert_true(bad_text.contains("event_time_field"))
  assert_true(bad_text.contains("ts"))
  // wrong type for epoch_ms (string)
  let epoch_cfg = cfg_of(
    "{\"type\":\"result-event\",\"env\":\"prod\",\"tenant\":\"stock\",\"pipeline\":\"pf\",\"event_time_field\":\"ts\",\"event_time_format\":\"epoch_ms\"}",
  )
  let wrong_str = expect_build_err(
    epoch_cfg,
    parse_json("{\"ts\":\"2026-12-27T15:00:00.000Z\"}"),
  )
  assert_true(wrong_str.contains("event_time_field"))
  assert_true(wrong_str.contains("ts"))
  // fraction is not an integral epoch_ms
  let frac = expect_build_err(epoch_cfg, parse_json("{\"ts\":1.5}"))
  assert_true(frac.contains("event_time_field"))
  assert_true(frac.contains("epoch_ms"))
  // absurdly large numbers are out of range
  let huge = expect_build_err(
    epoch_cfg,
    parse_json("{\"ts\":10000000000000000000000000000000}"),
  )
  assert_true(huge.contains("event_time_field"))
  // a string exactly like the default format still fails if format=epoch_ms
  let iso_text_for_epoch = expect_build_err(
    epoch_cfg,
    parse_json("{\"ts\":\"not-a-number\"}"),
  )
  assert_true(iso_text_for_epoch.contains("event_time_field"))
  // wrong container type
  let obj_val = expect_build_err(iso_cfg, parse_json("{\"ts\":{\"a\":1}}"))
  assert_true(obj_val.contains("event_time_field"))
}

///|
test "mapping overrides: fields, entity, notify and reasons" {
  let cfg = cfg_of(
    "{\"type\":\"result-event\",\"env\":\"prod\",\"tenant\":\"stock\",\"pipeline\":\"nf-factors-std\",\"rule_id\":\"bias5\",\"rule_version\":\"sha1:1a2b3c4d5e6f\",\"config_version\":\"sha1:1a2b3c4d5e6f\",\"kind\":\"alert\",\"severity\":\"warning\",\"event_type\":\"bias5.threshold\",\"title\":\"bias5 触发阈值\",\"message\":\"bias5 crossed\",\"alert_id_field\":\"myAlert\",\"entity_field\":\"symbol\",\"entity_type\":\"stock\",\"status_field\":\"state\",\"key_field\":\"symbol\",\"notify\":true,\"notify_reason\":\"bias5-alert\",\"labels\":{\"market\":\"cn\"}}",
  )
  let record = "{\"symbol\":\"600519.SH\",\"myAlert\":\"bias5:600519.SH:1\",\"state\":\"FIRING\",\"status\":\"IGNORED\",\"type\":\"raw-type\",\"schema\":\"raw.schema\",\"severity\":\"critical\",\"point\":\"ignored-point\",\"value\":1.5}"
  let event = build_event(cfg, record, 1798383600000L, 1798383600000L, "")
  let o = as_obj(event)
  assert_eq(o.get("event_type"), Some(Json::string("bias5.threshold")))
  assert_eq(o.get("kind"), Some(Json::string("alert")))
  assert_eq(o.get("status"), Some(Json::string("FIRING")))
  assert_eq(o.get("severity"), Some(Json::string("warning")))
  assert_eq(o.get("alert_id"), Some(Json::string("bias5:600519.SH:1")))
  assert_eq(
    o.get("entity"),
    Some(
      Json::object({
        "type": Json::string("stock"),
        "id": Json::string("600519.SH"),
      }),
    ),
  )
  assert_eq(o.get("title"), Some(Json::string("bias5 触发阈值")))
  assert_eq(o.get("message"), Some(Json::string("bias5 crossed")))
  assert_eq(
    o.get("labels"),
    Some(Json::object({ "market": Json::string("cn") })),
  )
  assert_eq(o.get("notify"), Some(Json::boolean(true)))
  assert_eq(o.get("notify_reason"), Some(Json::string("bias5-alert")))
  assert_true(validate_result_event(event) is Ok(_))
  // event_type fallback chain: mapping -> R.schema -> R.type -> "result"
  let base = cfg_of(
    "{\"type\":\"result-event\",\"env\":\"prod\",\"tenant\":\"stock\",\"pipeline\":\"pf\"}",
  )
  let schema_wins = build_event(
    base, "{\"schema\":\"s.1\",\"type\":\"t.1\"}", 1L, 1L, "",
  )
  assert_eq(as_obj(schema_wins).get("event_type"), Some(Json::string("s.1")))
  let type_wins = build_event(
    base, "{\"schema\":\"\",\"type\":\"t.1\"}", 1L, 1L, "",
  )
  assert_eq(as_obj(type_wins).get("event_type"), Some(Json::string("t.1")))
  // R.severity is used when the mapping does not set one
  let sev = build_event(
    base, "{\"severity\":\"critical\",\"type\":\"x\"}", 1L, 1L, "",
  )
  assert_eq(as_obj(sev).get("severity"), Some(Json::string("critical")))
}

///|
test "record notify and notify_reason take precedence; rule-notify fallback" {
  // record veto + record reason wins over the mapping reason
  let cfg = cfg_of(
    "{\"type\":\"result-event\",\"env\":\"prod\",\"tenant\":\"stock\",\"pipeline\":\"pf\",\"notify\":true,\"notify_reason\":\"cfg-reason\"}",
  )
  let a = as_obj(
    build_event(
      cfg, "{\"notify\":false,\"notify_reason\":\"record-reason\",\"type\":\"X\"}",
      1L, 1L, "",
    ),
  )
  assert_eq(a.get("notify"), Some(Json::boolean(false)))
  assert_eq(a.get("notify_reason"), Some(Json::string("record-reason")))
  // record veto with no reason falls back to the mapping reason
  let b = as_obj(
    build_event(cfg, "{\"notify\":false,\"type\":\"X\"}", 1L, 1L, ""),
  )
  assert_eq(b.get("notify"), Some(Json::boolean(false)))
  assert_eq(b.get("notify_reason"), Some(Json::string("cfg-reason")))
  // no mapping reason: notify=false writes the synthetic "rule-notify"
  let plain = cfg_of(
    "{\"type\":\"result-event\",\"env\":\"prod\",\"tenant\":\"stock\",\"pipeline\":\"pf\"}",
  )
  let c = as_obj(
    build_event(plain, "{\"notify\":false,\"type\":\"X\"}", 1L, 1L, ""),
  )
  assert_eq(c.get("notify"), Some(Json::boolean(false)))
  assert_eq(c.get("notify_reason"), Some(Json::string("rule-notify")))
  // mapping notify=false, non-bool record notify is ignored
  let veto = cfg_of(
    "{\"type\":\"result-event\",\"env\":\"prod\",\"tenant\":\"stock\",\"pipeline\":\"pf\",\"notify\":false}",
  )
  let d = as_obj(
    build_event(veto, "{\"notify\":\"no\",\"type\":\"X\"}", 1L, 1L, ""),
  )
  assert_eq(d.get("notify"), Some(Json::boolean(false)))
  assert_eq(d.get("notify_reason"), Some(Json::string("rule-notify")))
  // notify_reason alone is carried when notify stays true; empty is ignored
  let e = as_obj(
    build_event(
      plain, "{\"notify_reason\":\"only-reason\",\"type\":\"X\"}", 1L, 1L, "",
    ),
  )
  assert_eq(e.get("notify"), Some(Json::boolean(true)))
  assert_eq(e.get("notify_reason"), Some(Json::string("only-reason")))
  let f = as_obj(
    build_event(
      plain, "{\"notify\":true,\"notify_reason\":\"\",\"type\":\"X\"}", 1L, 1L, "",
    ),
  )
  assert_eq(f.get("notify_reason"), None)
}

///|
test "event_id is stable across emitted_at and sensitive to any other change" {
  let cfg = cfg_of(DEFAULT_ALERT_CFG)
  let a = build_event(cfg, ALERT_RECORD, 1798383600000L, 1000L, "")
  let b = build_event(cfg, ALERT_RECORD, 1798383600000L, 9999L, "")
  let a_id = str_field(as_obj(a), "event_id")
  let b_id = str_field(as_obj(b), "event_id")
  assert_eq(a_id, b_id)
  assert_true(
    str_field(as_obj(a), "emitted_at") != str_field(as_obj(b), "emitted_at"),
  )
  // emitted_at is not part of the hashed body at all: the golden event_id is
  // the same value the default-mapping test pins for the same body
  let golden = build_event(
    cfg,
    ALERT_RECORD,
    1798383600000L,
    1000L,
    "0af7651916cd43dd8448eb211c80319c",
  )
  assert_eq(
    str_field(as_obj(golden), "event_id"),
    "evt-3fa00e915cc1b96c959896cd87cee693",
  )
  // every other change moves the id
  let data_changed = build_event(
    cfg,
    ALERT_RECORD.replace(old="\"value\":342", new="\"value\":343"),
    1798383600000L,
    1000L,
    "",
  )
  let trace_changed = build_event(
    cfg,
    ALERT_RECORD,
    1798383600000L,
    1000L,
    "0af7651916cd43dd8448eb211c80319c",
  )
  let ts_changed = build_event(cfg, ALERT_RECORD, 1798383600001L, 1000L, "")
  let env_cfg = cfg_of(
    "{\"type\":\"result-event\",\"env\":\"staging\",\"tenant\":\"stock\",\"pipeline\":\"cod-alert\",\"rule_id\":\"cod_run\",\"rule_version\":\"sha1:1a2b3c4d5e6f\",\"config_version\":\"sha1:1a2b3c4d5e6f\"}",
  )
  let env_changed = build_event(
    env_cfg,
    ALERT_RECORD,
    1798383600000L,
    1000L,
    "",
  )
  let title_cfg = cfg_of(
    "{\"type\":\"result-event\",\"env\":\"prod\",\"tenant\":\"stock\",\"pipeline\":\"cod-alert\",\"rule_id\":\"cod_run\",\"rule_version\":\"sha1:1a2b3c4d5e6f\",\"config_version\":\"sha1:1a2b3c4d5e6f\",\"title\":\"other\"}",
  )
  let title_changed = build_event(
    title_cfg,
    ALERT_RECORD,
    1798383600000L,
    1000L,
    "",
  )
  let notify_cfg = cfg_of(
    "{\"type\":\"result-event\",\"env\":\"prod\",\"tenant\":\"stock\",\"pipeline\":\"cod-alert\",\"rule_id\":\"cod_run\",\"rule_version\":\"sha1:1a2b3c4d5e6f\",\"config_version\":\"sha1:1a2b3c4d5e6f\",\"notify\":false}",
  )
  let notify_changed = build_event(
    notify_cfg,
    ALERT_RECORD,
    1798383600000L,
    1000L,
    "",
  )
  for
    other in [
      data_changed, trace_changed, ts_changed, env_changed, title_changed, notify_changed,
    ] {
    assert_true(str_field(as_obj(other), "event_id") != a_id)
  }
  // event ids are evt- + 32 lowercase hex
  for ch in a_id[4:a_id.length()].to_owned() {
    assert_true((ch >= '0' && ch <= '9') || (ch >= 'a' && ch <= 'f'))
  }
}

///|
test "build_result_event refuses a non-object record" {
  let cfg = cfg_of(DEFAULT_ALERT_CFG)
  let arr_err = expect_build_err(cfg, parse_json("[1,2]"))
  assert_true(arr_err.contains("record"))
  let str_err = expect_build_err(cfg, parse_json("\"just a string\""))
  assert_true(str_err.contains("record"))
  let null_err = expect_build_err(cfg, Json::null())
  assert_true(null_err.contains("record"))
}

///|
test "canonical_json sorts keys, preserves array order, escapes strings" {
  let value = parse_json(
    "{\"b\":1,\"a\":{\"z\":true,\"y\":[3,2,1]},\"c\":\"x\\\"y\\n\\u4e2d\"}",
  )
  let expected = "{\"a\":{\"y\":[3,2,1],\"z\":true},\"b\":1,\"c\":\"x\\\"y\\n\u{4e2d}\"}"
  assert_eq(canonical_json(value), expected)
  // no whitespace between tokens
  assert_true(!canonical_json(value).contains(", "))
  // arrays keep their order exactly as given
  assert_eq(
    canonical_json(parse_json("[3,1,2,\"b\",\"a\"]")),
    "[3,1,2,\"b\",\"a\"]",
  )
  // scalar stringification: numbers/bools/null keep their JSON forms
  assert_eq(
    canonical_json(
      parse_json("{\"n\":1,\"f\":2.5,\"t\":true,\"z\":false,\"x\":null}"),
    ),
    "{\"f\":2.5,\"n\":1,\"t\":true,\"x\":null,\"z\":false}",
  )
  // the text is independent of the JSON key insertion order
  let same_a = canonical_json(
    parse_json("{\"z\":1,\"a\":2,\"m\":{\"q\":3,\"b\":4}}"),
  )
  let same_b = canonical_json(
    parse_json("{\"m\":{\"b\":4,\"q\":3},\"a\":2,\"z\":1}"),
  )
  assert_eq(same_a, same_b)
  // empty containers
  assert_eq(canonical_json(Json::object(Map([]))), "{}")
  let empty_arr : Array[Json] = []
  assert_eq(canonical_json(Json::array(empty_arr)), "[]")
  // nested arrays of objects keep array order while sorting each object's keys
  assert_eq(
    canonical_json(parse_json("[{\"b\":1,\"a\":2},{\"d\":3,\"c\":4}]")),
    "[{\"a\":2,\"b\":1},{\"c\":4,\"d\":3}]",
  )
  // key order is true lexicographic (code-unit) order, not MoonBit's
  // length-first String::compare order
  assert_eq(
    canonical_json(parse_json("{\"zz\":1,\"aaa\":2,\"b\":3,\"a\":4}")),
    "{\"a\":4,\"aaa\":2,\"b\":3,\"zz\":1}",
  )
}

///|
test "sha1_hex matches standard vectors" {
  assert_eq(sha1_hex(""), "da39a3ee5e6b4b0d3255bfef95601890afd80709")
  assert_eq(sha1_hex("abc"), "a9993e364706816aba3e25717850c26c9cd0d89d")
  assert_eq(
    sha1_hex("The quick brown fox jumps over the lazy dog"),
    "2fd4e1c67a2d28fced849ee1bb76e7391b93eb12",
  )
  assert_eq(sha1_hex("中文").length(), 40)
}

///|
test "iso8601_of_ms formats UTC milliseconds and clamps negatives" {
  assert_eq(iso8601_of_ms(0L), "1970-01-01T00:00:00.000Z")
  assert_eq(iso8601_of_ms(1001L), "1970-01-01T00:00:01.001Z")
  assert_eq(iso8601_of_ms(951782400000L), "2000-02-29T00:00:00.000Z")
  assert_eq(iso8601_of_ms(1798383600000L), "2026-12-27T15:00:00.000Z")
  assert_eq(iso8601_of_ms(1798383601234L), "2026-12-27T15:00:01.234Z")
  assert_eq(iso8601_of_ms(253402300799999L), "9999-12-31T23:59:59.999Z")
  assert_eq(iso8601_of_ms(-1L), "1970-01-01T00:00:00.000Z")
}

///|
test "parse_iso8601_ms parses Z and fixed offsets purely" {
  assert_eq(parse_iso8601_ms("1970-01-01T00:00:00.000Z"), Ok(0L))
  assert_eq(parse_iso8601_ms("2026-12-27T15:00:00.000Z"), Ok(1798383600000L))
  // fractional seconds are optional; a bare second with Z is complete
  assert_eq(parse_iso8601_ms("2026-12-27T15:00:00Z"), Ok(1798383600000L))
  assert_eq(parse_iso8601_ms("2026-12-27T15:00:00.1Z"), Ok(1798383600100L))
  assert_eq(parse_iso8601_ms("2026-12-27T15:00:00.12Z"), Ok(1798383600120L))
  // a fixed offset is pure arithmetic (+08:00 is 8h earlier in UTC)
  assert_eq(parse_iso8601_ms("2026-12-27T23:00:00+08:00"), Ok(1798383600000L))
  assert_eq(parse_iso8601_ms("2026-12-27T10:00:00-05:00"), Ok(1798383600000L))
  // beyond milliseconds is truncated after validating digits
  assert_eq(parse_iso8601_ms("2026-12-27T15:00:00.123456Z"), Ok(1798383600123L))
  // leap day and pre-epoch values
  assert_eq(parse_iso8601_ms("2000-02-29T00:00:00.000Z"), Ok(951782400000L))
  assert_eq(parse_iso8601_ms("1969-12-31T23:59:59.000Z"), Ok(-1000L))
  // lower-case t and space separators are accepted
  assert_eq(parse_iso8601_ms("2026-12-27t15:00:00.000Z"), Ok(1798383600000L))
  assert_eq(parse_iso8601_ms("2026-12-27 15:00:00.000Z"), Ok(1798383600000L))
  // errors: shape, ranges, missing offset, trailing junk
  for
    bad in [
      "", "2026-12-27T15:00:00.000", "2026-12-27T15:00:00", "2026-13-27T15:00:00.000Z",
      "2026-02-30T00:00:00.000Z", "2026-12-27T24:00:00.000Z", "2026-12-27T15:60:00.000Z",
      "2026-12-27T15:00:60.000Z", "2026-12-27T15:00:00.Z", "2026-12-27T15:00:00.000Zjunk",
      "2026-12-27T15:00:00.000+99:00", "2026-12-27T15:00:00.000+08:6",
    ] {
    assert_true(parse_iso8601_ms(bad) is Err(_))
  }
  match parse_iso8601_ms("2026-12-27T15:00:00") {
    Err(e) => assert_true(e.contains("Z") || e.contains("offset"))
    Ok(_) => abort("timestamp without an offset accepted")
  }
}

///|
test "extract_trace_id validates W3C traceparent" {
  let good = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
  assert_eq(extract_trace_id(good), "0af7651916cd43dd8448eb211c80319c")
  // uppercase hex is lowercased in the output
  assert_eq(
    extract_trace_id("00-0AF7651916CD43DD8448EB211C80319C-B7AD6B7169203331-01"),
    "0af7651916cd43dd8448eb211c80319c",
  )
  // unsupported versions are rejected (only version 00 is understood)
  assert_eq(
    extract_trace_id("01-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"),
    "",
  )
  // all-zero trace-id is invalid
  assert_eq(
    extract_trace_id("00-00000000000000000000000000000000-b7ad6b7169203331-01"),
    "",
  )
  // all-zero parent-id is invalid
  assert_eq(
    extract_trace_id("00-0af7651916cd43dd8448eb211c80319c-0000000000000000-01"),
    "",
  )
  // malformed shapes
  assert_eq(extract_trace_id(""), "")
  assert_eq(extract_trace_id("not-a-traceparent"), "")
  assert_eq(
    extract_trace_id("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331"),
    "",
  )
  assert_eq(
    extract_trace_id(
      "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01-extra",
    ),
    "",
  )
  assert_eq(
    extract_trace_id("00-0af7651916cd43dd8448eb211c80319-b7ad6b7169203331-01"),
    "",
  )
  assert_eq(
    extract_trace_id("00-0af7651916cd43dd8448eb211c80319g-b7ad6b7169203331-01"),
    "",
  )
  assert_eq(
    extract_trace_id("00-0af7651916cd43dd8448eb211c80319c-b7ad6b716920333-01"),
    "",
  )
  assert_eq(
    extract_trace_id("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-zz"),
    "",
  )
}

///|
test "validate_result_event accepts a built envelope and ignores unknown fields" {
  let cfg = cfg_of(DEFAULT_ALERT_CFG)
  let event = build_event(cfg, ALERT_RECORD, 1798383600000L, 1798383600000L, "")
  match validate_result_event(event) {
    Ok(_) => ()
    Err(e) => abort("built envelope rejected: \{e}")
  }
  // unknown additional top-level fields are ignored (forward compatible)
  let with_future = with_field(event, "future_field", parse_json("{\"x\":1}"))
  assert_true(validate_result_event(with_future) is Ok(_))
  // unknown fields inside data are the producer's business
  let data_odd = build_event(
    cfg, "{\"type\":\"X\",\"data\":{\"who\":\"knows\",\"n\":[1,2]}}", 1L, 1L, "",
  )
  assert_true(validate_result_event(data_odd) is Ok(_))
}

///|
test "validate_result_event rejects damaged fields by name" {
  let cfg = cfg_of(DEFAULT_ALERT_CFG)
  let event = build_event(cfg, ALERT_RECORD, 1798383600000L, 1798383600000L, "")
  // non-object envelope
  expect_invalid_event(parse_json("[1,2]"), "object")
  // schema
  expect_invalid_event(
    with_field(event, "schema", Json::string("moonflux.result.v2")),
    "schema",
  )
  expect_invalid_event(with_field(event, "schema", Json::number(1.0)), "schema")
  expect_invalid_event(without_field(event, "schema"), "schema")
  // required non-empty strings
  expect_invalid_event(without_field(event, "event_id"), "event_id")
  expect_invalid_event(
    with_field(event, "event_id", Json::string("")),
    "event_id",
  )
  expect_invalid_event(
    with_field(event, "event_id", Json::number(1.0)),
    "event_id",
  )
  expect_invalid_event(without_field(event, "event_type"), "event_type")
  expect_invalid_event(
    with_field(event, "event_time", Json::string("")),
    "event_time",
  )
  expect_invalid_event(without_field(event, "emitted_at"), "emitted_at")
  expect_invalid_event(with_field(event, "env", Json::string("")), "env")
  expect_invalid_event(with_field(event, "tenant", Json::number(5.0)), "tenant")
  // source
  expect_invalid_event(with_field(event, "source", Json::string("x")), "source")
  expect_invalid_event(without_field(event, "source"), "source")
  expect_invalid_event(
    with_field(event, "source", parse_json("{}")),
    "source.pipeline",
  )
  expect_invalid_event(
    with_field(event, "source", parse_json("{\"pipeline\":\"\"}")),
    "source.pipeline",
  )
  expect_invalid_event(
    with_field(
      event,
      "source",
      parse_json("{\"pipeline\":\"pf\",\"rule_id\":7}"),
    ),
    "source.rule_id",
  )
  // kind / severity
  expect_invalid_event(with_field(event, "kind", Json::string("")), "kind")
  expect_invalid_event(without_field(event, "severity"), "severity")
  // title / message / trace_id
  expect_invalid_event(without_field(event, "title"), "title")
  expect_invalid_event(
    with_field(event, "message", Json::number(1.0)),
    "message",
  )
  expect_invalid_event(without_field(event, "trace_id"), "trace_id")
  // data
  expect_invalid_event(with_field(event, "data", Json::string("x")), "data")
  expect_invalid_event(without_field(event, "data"), "data")
  // labels
  expect_invalid_event(with_field(event, "labels", parse_json("[]")), "labels")
  expect_invalid_event(
    with_field(event, "labels", parse_json("{\"k\":1}")),
    "labels.k",
  )
  expect_invalid_event(without_field(event, "labels"), "labels")
  // sequence
  expect_invalid_event(
    with_field(event, "sequence", Json::string("1")),
    "sequence",
  )
  expect_invalid_event(without_field(event, "sequence"), "sequence")
  // notify / notify_reason
  expect_invalid_event(
    with_field(event, "notify", Json::string("yes")),
    "notify",
  )
  expect_invalid_event(
    with_field(event, "notify_reason", Json::number(1.0)),
    "notify_reason",
  )
  // status / alert_id optional, but strictly typed when present
  expect_invalid_event(with_field(event, "status", Json::string("")), "status")
  expect_invalid_event(with_field(event, "status", Json::number(1.0)), "status")
  expect_invalid_event(
    with_field(event, "alert_id", Json::number(1.0)),
    "alert_id",
  )
  // entity
  expect_invalid_event(with_field(event, "entity", Json::string("x")), "entity")
  expect_invalid_event(
    with_field(event, "entity", parse_json("{\"type\":\"point\"}")),
    "entity.id",
  )
  expect_invalid_event(
    with_field(event, "entity", parse_json("{\"type\":\"\",\"id\":\"x\"}")),
    "entity.type",
  )
  expect_invalid_event(
    with_field(event, "entity", parse_json("{\"type\":\"point\",\"id\":\"\"}")),
    "entity.id",
  )
  // optional fields may be absent entirely
  let minimal = without_field(
    without_field(without_field(event, "notify_reason"), "status"),
    "entity",
  )
  assert_true(validate_result_event(minimal) is Ok(_))
}

///|
test "parse_projection_policy defaults, normalization and version determinism" {
  let empty = policy_of("{}")
  assert_eq(empty.include.length(), 0)
  assert_eq(empty.exclude.length(), 0)
  assert_false(empty.default)
  assert_eq(empty.on_policy_change, "new-events-only")
  assert_eq(empty.version, "sha1:37ebf19b76b7")
  let normalized = sha1_hex(
    canonical_json(
      parse_json(
        "{\"include\":[],\"exclude\":[],\"default\":false,\"on_policy_change\":\"new-events-only\"}",
      ),
    ),
  )
  assert_eq(empty.version, "sha1:" + normalized[0:12].to_owned())
  // explicit defaults are the same normalized policy -> same version
  let explicit = policy_of(
    "{\"include\":[],\"exclude\":[],\"default\":false,\"on_policy_change\":\"new-events-only\"}",
  )
  assert_eq(explicit.version, empty.version)
  // the §5.1 example policy
  let doc = policy_of(
    "{\"include\":[{\"name\":\"alerts\",\"match\":{\"kind\":[\"alert\"],\"status\":[\"FIRING\",\"RESOLVED\"],\"severity\":[\"critical\",\"warning\"]}},{\"name\":\"explicit-signals\",\"match\":{\"kind\":[\"signal\"],\"notify\":[true]}}],\"exclude\":[{\"name\":\"no-backtest\",\"match\":{\"env\":[\"backtest\",\"test\"]}},{\"name\":\"quiet-label\",\"match\":{\"labels.channel\":[\"digest-only\"]}}],\"default\":false,\"on_policy_change\":\"new-events-only\"}",
  )
  assert_eq(doc.include.length(), 2)
  assert_eq(doc.exclude.length(), 2)
  assert_eq(doc.include[0].name, "alerts")
  assert_eq(doc.include[1].name, "explicit-signals")
  assert_eq(doc.exclude[0].name, "no-backtest")
  assert_eq(doc.exclude[1].name, "quiet-label")
  assert_false(doc.default)
  // version is deterministic and matches the canonical normalized form
  let doc_again = policy_of(
    "{\"on_policy_change\":\"new-events-only\",\"default\":false,\"exclude\":[{\"match\":{\"env\":[\"backtest\",\"test\"]},\"name\":\"no-backtest\"},{\"name\":\"quiet-label\",\"match\":{\"labels.channel\":[\"digest-only\"]}}],\"include\":[{\"match\":{\"severity\":[\"critical\",\"warning\"],\"status\":[\"FIRING\",\"RESOLVED\"],\"kind\":[\"alert\"]},\"name\":\"alerts\"},{\"name\":\"explicit-signals\",\"match\":{\"notify\":[true],\"kind\":[\"signal\"]}}]}",
  )
  assert_eq(doc.version, doc_again.version)
  assert_true(doc.version.has_prefix("sha1:"))
  assert_eq(doc.version.length(), 17)
  // default rule names: include[i] / exclude[i]
  let unnamed = policy_of(
    "{\"include\":[{\"match\":{\"kind\":[\"alert\"]}}],\"exclude\":[{\"match\":{\"env\":[\"test\"]}}]}",
  )
  assert_eq(unnamed.include[0].name, "include[0]")
  assert_eq(unnamed.exclude[0].name, "exclude[0]")
  // values order and rule order are semantic: changing them changes the version
  let kinds = policy_of(
    "{\"include\":[{\"name\":\"a\",\"match\":{\"kind\":[\"alert\",\"signal\"]}}]}",
  )
  let kinds_swapped = policy_of(
    "{\"include\":[{\"name\":\"a\",\"match\":{\"kind\":[\"signal\",\"alert\"]}}]}",
  )
  assert_true(kinds.version != kinds_swapped.version)
  let two_rules = policy_of(
    "{\"include\":[{\"name\":\"a\",\"match\":{\"kind\":[\"alert\"]}},{\"name\":\"b\",\"match\":{\"kind\":[\"result\"]}}]}",
  )
  let two_rules_swapped = policy_of(
    "{\"include\":[{\"name\":\"b\",\"match\":{\"kind\":[\"result\"]}},{\"name\":\"a\",\"match\":{\"kind\":[\"alert\"]}}]}",
  )
  assert_true(two_rules.version != two_rules_swapped.version)
}

///|
test "parse_projection_policy version changes with every semantic change" {
  let base = policy_of(
    "{\"include\":[{\"name\":\"alerts\",\"match\":{\"kind\":[\"alert\"],\"status\":[\"FIRING\"]}}],\"exclude\":[{\"name\":\"no-test\",\"match\":{\"env\":[\"test\"]}}],\"default\":false}",
  )
  let variants : Array[String] = [
    // default flipped
    "{\"include\":[{\"name\":\"alerts\",\"match\":{\"kind\":[\"alert\"],\"status\":[\"FIRING\"]}}],\"exclude\":[{\"name\":\"no-test\",\"match\":{\"env\":[\"test\"]}}],\"default\":true}",
    // rule renamed
     "{\"include\":[{\"name\":\"renamed\",\"match\":{\"kind\":[\"alert\"],\"status\":[\"FIRING\"]}}],\"exclude\":[{\"name\":\"no-test\",\"match\":{\"env\":[\"test\"]}}],\"default\":false}",
    // match value added
     "{\"include\":[{\"name\":\"alerts\",\"match\":{\"kind\":[\"alert\"],\"status\":[\"FIRING\",\"RESOLVED\"]}}],\"exclude\":[{\"name\":\"no-test\",\"match\":{\"env\":[\"test\"]}}],\"default\":false}",
    // exclude changed
     "{\"include\":[{\"name\":\"alerts\",\"match\":{\"kind\":[\"alert\"],\"status\":[\"FIRING\"]}}],\"exclude\":[],\"default\":false}",
    // a rule added
     "{\"include\":[{\"name\":\"alerts\",\"match\":{\"kind\":[\"alert\"],\"status\":[\"FIRING\"]}},{\"name\":\"extra\",\"match\":{\"notify\":[true]}}],\"exclude\":[{\"name\":\"no-test\",\"match\":{\"env\":[\"test\"]}}],\"default\":false}",
  ]
  for text in variants {
    let other = policy_of(text)
    assert_true(other.version != base.version)
  }
  // re-parsing the same policy text gives the same version
  let same = policy_of(
    "{\"default\":false,\"exclude\":[{\"match\":{\"env\":[\"test\"]},\"name\":\"no-test\"}],\"include\":[{\"match\":{\"status\":[\"FIRING\"],\"kind\":[\"alert\"]},\"name\":\"alerts\"}]}",
  )
  assert_eq(same.version, base.version)
}

///|
test "parse_projection_policy rejects unknown/bad fields" {
  let p = "policy"
  expect_issue(
    parse_projection_policy(parse_obj("{\"version\":\"sha1:x\"}"), p),
    "policy.version",
    "unknown-field",
  )
  expect_issue(
    parse_projection_policy(parse_obj("{\"mystery\":true}"), p),
    "policy.mystery",
    "unknown-field",
  )
  expect_issue(
    parse_projection_policy(parse_obj("{\"default\":\"no\"}"), p),
    "policy.default",
    "bad-type",
  )
  expect_issue(
    parse_projection_policy(
      parse_obj("{\"on_policy_change\":\"recompute-all\"}"),
      p,
    ),
    "policy.on_policy_change",
    "unsupported",
  )
  expect_issue(
    parse_projection_policy(parse_obj("{\"on_policy_change\":1}"), p),
    "policy.on_policy_change",
    "bad-type",
  )
  expect_issue(
    parse_projection_policy(parse_obj("{\"include\":\"x\"}"), p),
    "policy.include",
    "bad-type",
  )
  expect_issue(
    parse_projection_policy(parse_obj("{\"exclude\":[1]}"), p),
    "policy.exclude[0]",
    "bad-type",
  )
  expect_issue(
    parse_projection_policy(parse_obj("{\"include\":[{\"name\":\"a\"}]}"), p),
    "policy.include[0].match",
    "missing-field",
  )
  expect_issue(
    parse_projection_policy(
      parse_obj("{\"include\":[{\"name\":\"a\",\"match\":{}}]}"),
      p,
    ),
    "policy.include[0].match",
    "bad-value",
  )
  expect_issue(
    parse_projection_policy(
      parse_obj("{\"include\":[{\"name\":\"a\",\"match\":[]}]}"),
      p,
    ),
    "policy.include[0].match",
    "bad-type",
  )
  expect_issue(
    parse_projection_policy(
      parse_obj(
        "{\"include\":[{\"name\":\"\",\"match\":{\"kind\":[\"alert\"]}}]}",
      ),
      p,
    ),
    "policy.include[0].name",
    "bad-value",
  )
  expect_issue(
    parse_projection_policy(
      parse_obj("{\"include\":[{\"name\":7,\"match\":{\"kind\":[\"alert\"]}}]}"),
      p,
    ),
    "policy.include[0].name",
    "bad-type",
  )
  expect_issue(
    parse_projection_policy(
      parse_obj(
        "{\"include\":[{\"match\":{\"kind\":[\"alert\"]},\"extra\":1}]}",
      ),
      p,
    ),
    "policy.include[0].extra",
    "unknown-field",
  )
  expect_issue(
    parse_projection_policy(
      parse_obj("{\"include\":[{\"match\":{\"bogus\":[\"x\"]}}]}"),
      p,
    ),
    "policy.include[0].match.bogus",
    "unsupported",
  )
  expect_issue(
    parse_projection_policy(
      parse_obj("{\"include\":[{\"match\":{\"labels.\":[\"x\"]}}]}"),
      p,
    ),
    "policy.include[0].match.labels.",
    "unsupported",
  )
  expect_issue(
    parse_projection_policy(
      parse_obj("{\"include\":[{\"match\":{\"kind\":[]}}]}"),
      p,
    ),
    "policy.include[0].match.kind",
    "bad-value",
  )
  expect_issue(
    parse_projection_policy(
      parse_obj("{\"include\":[{\"match\":{\"kind\":\"alert\"}}]}"),
      p,
    ),
    "policy.include[0].match.kind",
    "bad-type",
  )
  expect_issue(
    parse_projection_policy(
      parse_obj("{\"include\":[{\"match\":{\"kind\":[1]}}]}"),
      p,
    ),
    "policy.include[0].match.kind",
    "bad-type",
  )
  expect_issue(
    parse_projection_policy(
      parse_obj("{\"include\":[{\"match\":{\"notify\":[\"true\"]}}]}"),
      p,
    ),
    "policy.include[0].match.notify",
    "bad-type",
  )
  // labels.<key> and bool notify are the supported shapes
  assert_true(
    parse_projection_policy(
      parse_obj(
        "{\"include\":[{\"match\":{\"labels.channel\":[\"sms\"],\"notify\":[true,false]}}]}",
      ),
      p,
    )
    is Ok(_),
  )
}

///|
test "evaluate_projection: env guard is first and unbypassable" {
  let policy = policy_of(
    "{\"include\":[{\"name\":\"alerts\",\"match\":{\"kind\":[\"alert\"]}}],\"default\":false}",
  )
  let backtest = parse_json(
    "{\"env\":\"backtest\",\"kind\":\"alert\",\"notify\":true}",
  )
  assert_eq(evaluate_projection(policy, backtest), ProjectionDecision::{
    projected: false,
    reason: "env:backtest",
  })
  let test_env = parse_json(
    "{\"env\":\"test\",\"kind\":\"alert\",\"notify\":true}",
  )
  assert_eq(evaluate_projection(policy, test_env), ProjectionDecision::{
    projected: false,
    reason: "env:test",
  })
  // no policy can force a projection in backtest/test
  let force = policy_of(
    "{\"include\":[{\"name\":\"force\",\"match\":{\"env\":[\"backtest\",\"test\"]}}],\"default\":true}",
  )
  assert_eq(evaluate_projection(force, backtest), ProjectionDecision::{
    projected: false,
    reason: "env:backtest",
  })
  assert_eq(evaluate_projection(force, test_env), ProjectionDecision::{
    projected: false,
    reason: "env:test",
  })
  // other environments are unaffected by the guard
  let staging = parse_json(
    "{\"env\":\"staging\",\"kind\":\"alert\",\"notify\":true}",
  )
  assert_eq(evaluate_projection(policy, staging), ProjectionDecision::{
    projected: true,
    reason: "include:alerts",
  })
}

///|
test "evaluate_projection: notify=false veto precedes include/exclude/default" {
  let policy = policy_of(
    "{\"include\":[{\"name\":\"alerts\",\"match\":{\"kind\":[\"alert\"]}}],\"exclude\":[{\"name\":\"quiet\",\"match\":{\"kind\":[\"alert\"]}}],\"default\":true}",
  )
  let vetoed = parse_json(
    "{\"env\":\"prod\",\"kind\":\"alert\",\"notify\":false}",
  )
  assert_eq(evaluate_projection(policy, vetoed), ProjectionDecision::{
    projected: false,
    reason: "event:notify-false",
  })
  // a missing notify field is not a veto
  let absent = parse_json("{\"env\":\"prod\",\"kind\":\"alert\"}")
  assert_eq(evaluate_projection(policy, absent), ProjectionDecision::{
    projected: false,
    reason: "exclude:quiet",
  })
  // notify=true passes the veto
  let allowed = parse_json(
    "{\"env\":\"prod\",\"kind\":\"alert\",\"notify\":true}",
  )
  assert_eq(evaluate_projection(policy, allowed), ProjectionDecision::{
    projected: false,
    reason: "exclude:quiet",
  })
}

///|
test "evaluate_projection: exclude before include, first include wins" {
  let policy = policy_of(
    "{\"include\":[{\"name\":\"first\",\"match\":{\"kind\":[\"alert\"]}},{\"name\":\"second\",\"match\":{\"status\":[\"FIRING\"]}}],\"exclude\":[{\"name\":\"quiet-label\",\"match\":{\"labels.channel\":[\"digest-only\"]}},{\"name\":\"no-alert\",\"match\":{\"kind\":[\"alert\"]}}],\"default\":false}",
  )
  let alert = parse_json(
    "{\"env\":\"prod\",\"kind\":\"alert\",\"notify\":true}",
  )
  assert_eq(evaluate_projection(policy, alert), ProjectionDecision::{
    projected: false,
    reason: "exclude:no-alert",
  })
  let labeled = parse_json(
    "{\"env\":\"prod\",\"kind\":\"result\",\"notify\":true,\"labels\":{\"channel\":\"digest-only\"}}",
  )
  assert_eq(evaluate_projection(policy, labeled), ProjectionDecision::{
    projected: false,
    reason: "exclude:quiet-label",
  })
  // include order: first matching include rule names the reason
  let no_exclude = policy_of(
    "{\"include\":[{\"name\":\"first\",\"match\":{\"kind\":[\"alert\"]}},{\"name\":\"second\",\"match\":{\"status\":[\"FIRING\"]}}]}",
  )
  let firing = parse_json(
    "{\"env\":\"prod\",\"kind\":\"alert\",\"status\":\"FIRING\",\"notify\":true}",
  )
  assert_eq(evaluate_projection(no_exclude, firing), ProjectionDecision::{
    projected: true,
    reason: "include:first",
  })
  let only_second = parse_json(
    "{\"env\":\"prod\",\"kind\":\"result\",\"status\":\"FIRING\",\"notify\":true}",
  )
  assert_eq(evaluate_projection(no_exclude, only_second), ProjectionDecision::{
    projected: true,
    reason: "include:second",
  })
}

///|
test "evaluate_projection: AND fields, OR values, labels, notify, missing fields" {
  let policy = policy_of(
    "{\"include\":[{\"name\":\"alerts\",\"match\":{\"kind\":[\"alert\"],\"status\":[\"FIRING\",\"RESOLVED\"]}}],\"default\":false}",
  )
  let firing = parse_json(
    "{\"env\":\"prod\",\"kind\":\"alert\",\"status\":\"FIRING\",\"notify\":true}",
  )
  let resolved = parse_json(
    "{\"env\":\"prod\",\"kind\":\"alert\",\"status\":\"RESOLVED\",\"notify\":true}",
  )
  let ok_status = parse_json(
    "{\"env\":\"prod\",\"kind\":\"alert\",\"status\":\"OK\",\"notify\":true}",
  )
  let no_status = parse_json(
    "{\"env\":\"prod\",\"kind\":\"alert\",\"notify\":true}",
  )
  assert_eq(evaluate_projection(policy, firing).reason, "include:alerts")
  assert_eq(evaluate_projection(policy, resolved).reason, "include:alerts")
  assert_eq(evaluate_projection(policy, ok_status).reason, "default-false")
  assert_eq(evaluate_projection(policy, no_status).reason, "default-false")
  // every supported event field can be matched
  let rich = policy_of(
    "{\"include\":[{\"name\":\"rich\",\"match\":{\"env\":[\"prod\"],\"tenant\":[\"stock\"],\"pipeline\":[\"cod-alert\"],\"kind\":[\"alert\"],\"status\":[\"FIRING\"],\"severity\":[\"critical\",\"warning\"],\"event_type\":[\"moonflux.alert.v1\"],\"notify\":[true],\"alert_id\":[\"a1\"],\"labels.market\":[\"cn\"]}}]}",
  )
  let full = parse_json(
    "{\"env\":\"prod\",\"tenant\":\"stock\",\"source\":{\"pipeline\":\"cod-alert\"},\"kind\":\"alert\",\"status\":\"FIRING\",\"severity\":\"warning\",\"event_type\":\"moonflux.alert.v1\",\"notify\":true,\"alert_id\":\"a1\",\"labels\":{\"market\":\"cn\"}}",
  )
  assert_eq(evaluate_projection(rich, full).reason, "include:rich")
  // each single field mismatch breaks the AND
  let missing_label = parse_json(
    "{\"env\":\"prod\",\"tenant\":\"stock\",\"source\":{\"pipeline\":\"cod-alert\"},\"kind\":\"alert\",\"status\":\"FIRING\",\"severity\":\"warning\",\"event_type\":\"moonflux.alert.v1\",\"notify\":true,\"alert_id\":\"a1\",\"labels\":{}}",
  )
  assert_eq(evaluate_projection(rich, missing_label).reason, "default-false")
  let wrong_pipeline = parse_json(
    "{\"env\":\"prod\",\"tenant\":\"stock\",\"source\":{\"pipeline\":\"other\"},\"kind\":\"alert\",\"status\":\"FIRING\",\"severity\":\"warning\",\"event_type\":\"moonflux.alert.v1\",\"notify\":true,\"alert_id\":\"a1\",\"labels\":{\"market\":\"cn\"}}",
  )
  assert_eq(evaluate_projection(rich, wrong_pipeline).reason, "default-false")
  // a rule with only a labels field never matches an event without labels
  let label_only = policy_of(
    "{\"include\":[{\"name\":\"sms\",\"match\":{\"labels.channel\":[\"sms\"]}}]}",
  )
  assert_eq(
    evaluate_projection(label_only, parse_json("{\"env\":\"prod\"}")).reason,
    "default-false",
  )
  assert_eq(
    evaluate_projection(
      label_only,
      parse_json("{\"env\":\"prod\",\"labels\":{\"channel\":\"sms\"}}"),
    ).reason,
    "include:sms",
  )
  // non-object events never match and never panic
  assert_eq(evaluate_projection(rich, parse_json("[]")).reason, "default-false")
}

///|
test "evaluate_projection: default true/false" {
  let default_true = policy_of("{\"default\":true}")
  let default_false = policy_of("{\"default\":false}")
  let empty_policy = policy_of("{}")
  let event = parse_json("{\"env\":\"prod\",\"kind\":\"result\"}")
  assert_eq(evaluate_projection(default_true, event), ProjectionDecision::{
    projected: true,
    reason: "default",
  })
  assert_eq(evaluate_projection(default_false, event), ProjectionDecision::{
    projected: false,
    reason: "default-false",
  })
  assert_eq(evaluate_projection(empty_policy, event), ProjectionDecision::{
    projected: false,
    reason: "default-false",
  })
  // an include hit wins over the default
  let with_include = policy_of(
    "{\"include\":[{\"name\":\"r\",\"match\":{\"kind\":[\"result\"]}}],\"default\":true}",
  )
  assert_eq(evaluate_projection(with_include, event), ProjectionDecision::{
    projected: true,
    reason: "include:r",
  })
}

///|
const SINK_URL : String = "mqtt://127.0.0.1:1884/moonflux/v1/results/prod/stock/nf-factors-std?qos=1&retain=0"

///|
test "parse_result_projection_sink accepts the §9 example and mqtts" {
  let text = "{\"type\":\"result-projection\",\"url\":\"" +
    SINK_URL +
    "\",\"env\":\"prod\",\"tenant\":\"stock\",\"pipeline\":\"nf-factors-std\",\"policy\":{\"include\":[{\"name\":\"alerts\",\"match\":{\"kind\":[\"alert\"],\"status\":[\"FIRING\",\"RESOLVED\"]}}],\"default\":false},\"ledger_topic\":\"nf-factors.results.projection\"}"
  match parse_result_projection_sink(parse_obj(text), "sink") {
    Ok(spec) => {
      assert_eq(spec.mqtt_url, SINK_URL)
      assert_eq(
        spec.mqtt_topic,
        "moonflux/v1/results/prod/stock/nf-factors-std",
      )
      assert_eq(spec.env, "prod")
      assert_eq(spec.tenant, "stock")
      assert_eq(spec.pipeline, "nf-factors-std")
      assert_eq(spec.ledger_topic, Some("nf-factors.results.projection"))
      assert_eq(spec.policy.include.length(), 1)
      assert_eq(spec.policy.include[0].name, "alerts")
      assert_false(spec.policy.default)
      // the same policy parsed standalone has the same version
      let standalone = policy_of(
        "{\"include\":[{\"name\":\"alerts\",\"match\":{\"kind\":[\"alert\"],\"status\":[\"FIRING\",\"RESOLVED\"]}}],\"default\":false}",
      )
      assert_eq(spec.policy.version, standalone.version)
    }
    Err(issues) => abort("valid projection sink rejected: \{issues}")
  }
  // policy and ledger are optional; defaults are the empty policy / no ledger
  match
    parse_result_projection_sink(
      parse_obj(
        "{\"type\":\"result-projection\",\"url\":\"" +
        SINK_URL +
        "\",\"env\":\"prod\",\"tenant\":\"stock\",\"pipeline\":\"nf-factors-std\"}",
      ),
      "sink",
    ) {
    Ok(spec) => {
      assert_eq(spec.ledger_topic, None)
      assert_eq(spec.policy.version, "sha1:37ebf19b76b7")
      assert_false(spec.policy.default)
    }
    Err(issues) => abort("minimal projection sink rejected: \{issues}")
  }
  // retain may be omitted; retain=false is accepted too
  let no_retain = SINK_URL.replace(old="&retain=0", new="")
  assert_true(
    parse_result_projection_sink(
      parse_obj(
        "{\"type\":\"result-projection\",\"url\":\"" +
        no_retain +
        "\",\"env\":\"prod\",\"tenant\":\"stock\",\"pipeline\":\"pf\"}",
      ),
      "sink",
    )
    is Ok(_),
  )
  let retain_false = SINK_URL.replace(old="retain=0", new="retain=false")
  assert_true(
    parse_result_projection_sink(
      parse_obj(
        "{\"type\":\"result-projection\",\"url\":\"" +
        retain_false +
        "\",\"env\":\"prod\",\"tenant\":\"stock\",\"pipeline\":\"pf\"}",
      ),
      "sink",
    )
    is Ok(_),
  )
  // mqtts requires a non-empty ca query parameter
  let tls = "mqtts://broker:8883/moonflux/v1/results/prod/stock/pf?qos=1&retain=0&ca=/etc/ssl/ca.pem"
  match
    parse_result_projection_sink(
      parse_obj(
        "{\"type\":\"result-projection\",\"url\":\"" +
        tls +
        "\",\"env\":\"prod\",\"tenant\":\"stock\",\"pipeline\":\"pf\"}",
      ),
      "sink",
    ) {
    Ok(spec) => assert_eq(spec.mqtt_topic, "moonflux/v1/results/prod/stock/pf")
    Err(issues) => abort("valid mqtts projection sink rejected: \{issues}")
  }
  // a sink object without an explicit type is accepted when called directly
  assert_true(
    parse_result_projection_sink(
      parse_obj(
        "{\"url\":\"" +
        SINK_URL +
        "\",\"env\":\"prod\",\"tenant\":\"stock\",\"pipeline\":\"pf\"}",
      ),
      "sink",
    )
    is Ok(_),
  )
}

///|
test "parse_result_projection_sink rejects bad URLs, queries and fields" {
  let base = "{\"type\":\"result-projection\",\"env\":\"prod\",\"tenant\":\"stock\",\"pipeline\":\"pf\"}"
  let with_url = fn(url : String) -> String {
    "{\"type\":\"result-projection\",\"url\":\"" +
    url +
    "\",\"env\":\"prod\",\"tenant\":\"stock\",\"pipeline\":\"pf\"}"
  }
  let p = "sink"
  // missing url is a clear error
  expect_issue(
    parse_result_projection_sink(parse_obj(base), p),
    "sink.url",
    "missing-field",
  )
  expect_issue(
    parse_result_projection_sink(
      parse_obj(
        "{\"type\":\"result-projection\",\"url\":5,\"env\":\"prod\",\"tenant\":\"stock\",\"pipeline\":\"pf\"}",
      ),
      p,
    ),
    "sink.url",
    "bad-type",
  )
  // bad schemes/shapes
  for
    bad in [
      "http://host:1884/moonflux/v1/results/prod/stock/pf?qos=1", "mqtt://host:1884?qos=1",
      "mqtt://host:1884/?qos=1", "mqtt://host:1884/moonflux/v1/results//pf?qos=1",
      "mqtt://host:1884/moonflux/v1/results/prod/stock/pf/", "mqtt://host:1884/moonflux/v1/results/prod/stock/bad name?qos=1",
    ] {
    expect_issue(
      parse_result_projection_sink(parse_obj(with_url(bad)), p),
      "sink.url",
      "bad-value",
    )
  }
  // qos / retain contract
  for
    bad in [
      "mqtt://host:1884/moonflux/v1/results/prod/stock/pf?qos=0&retain=0", "mqtt://host:1884/moonflux/v1/results/prod/stock/pf?qos=2&retain=0",
      "mqtt://host:1884/moonflux/v1/results/prod/stock/pf?qos=1&retain=1", "mqtt://host:1884/moonflux/v1/results/prod/stock/pf?qos=1&retain=true",
      "mqtt://host:1884/moonflux/v1/results/prod/stock/pf?retain=0", "mqtt://host:1884/moonflux/v1/results/prod/stock/pf?qos=1&retain=0&foo=1",
      "mqtt://host:1884/moonflux/v1/results/prod/stock/pf?qos=1&qos=1", "mqtt://host:1884/moonflux/v1/results/prod/stock/pf?qos=1&ca=",
      "mqtt://host:1884/moonflux/v1/results/prod/stock/pf?qos=1&ca=/x", "mqtts://host:8883/moonflux/v1/results/prod/stock/pf?qos=1&retain=0&ca=",
    ] {
    expect_issue(
      parse_result_projection_sink(parse_obj(with_url(bad)), p),
      "sink.url",
      "bad-value",
    )
  }
  // mqtts without ca reports a missing-field at the same path
  expect_issue(
    parse_result_projection_sink(
      parse_obj(
        with_url(
          "mqtts://host:8883/moonflux/v1/results/prod/stock/pf?qos=1&retain=0",
        ),
      ),
      p,
    ),
    "sink.url",
    "missing-field",
  )
  // env / tenant / pipeline are required segments
  expect_issue(
    parse_result_projection_sink(
      parse_obj(
        "{\"type\":\"result-projection\",\"url\":\"" +
        SINK_URL +
        "\",\"tenant\":\"stock\",\"pipeline\":\"pf\"}",
      ),
      p,
    ),
    "sink.env",
    "missing-field",
  )
  expect_issue(
    parse_result_projection_sink(
      parse_obj(
        "{\"type\":\"result-projection\",\"url\":\"" +
        SINK_URL +
        "\",\"env\":\"prod/x\",\"tenant\":\"stock\",\"pipeline\":\"pf\"}",
      ),
      p,
    ),
    "sink.env",
    "bad-value",
  )
  expect_issue(
    parse_result_projection_sink(
      parse_obj(
        "{\"type\":\"result-projection\",\"url\":\"" +
        SINK_URL +
        "\",\"env\":\"prod\",\"tenant\":\"\",\"pipeline\":\"pf\"}",
      ),
      p,
    ),
    "sink.tenant",
    "bad-value",
  )
  expect_issue(
    parse_result_projection_sink(
      parse_obj(
        "{\"type\":\"result-projection\",\"url\":\"" +
        SINK_URL +
        "\",\"env\":\"prod\",\"tenant\":\"stock\"}",
      ),
      p,
    ),
    "sink.pipeline",
    "missing-field",
  )
  expect_issue(
    parse_result_projection_sink(
      parse_obj(
        "{\"type\":\"result-projection\",\"url\":\"" +
        SINK_URL +
        "\",\"env\":\"prod\",\"tenant\":\"stock\",\"pipeline\":\"bad/pipeline\"}",
      ),
      p,
    ),
    "sink.pipeline",
    "bad-value",
  )
  // unknown / bad fields
  expect_issue(
    parse_result_projection_sink(
      parse_obj(
        "{\"type\":\"result-projection\",\"url\":\"" +
        SINK_URL +
        "\",\"env\":\"prod\",\"tenant\":\"stock\",\"pipeline\":\"pf\",\"mystery\":1}",
      ),
      p,
    ),
    "sink.mystery",
    "unknown-field",
  )
  expect_issue(
    parse_result_projection_sink(
      parse_obj(
        "{\"type\":\"result-projection\",\"url\":\"" +
        SINK_URL +
        "\",\"env\":\"prod\",\"tenant\":\"stock\",\"pipeline\":\"pf\",\"policy\":[]}",
      ),
      p,
    ),
    "sink.policy",
    "bad-type",
  )
  expect_issue(
    parse_result_projection_sink(
      parse_obj(
        "{\"type\":\"result-projection\",\"url\":\"" +
        SINK_URL +
        "\",\"env\":\"prod\",\"tenant\":\"stock\",\"pipeline\":\"pf\",\"policy\":{\"include\":[{\"match\":{\"kind\":[\"alert\"]}}],\"default\":\"no\"}}",
      ),
      p,
    ),
    "sink.policy.default",
    "bad-type",
  )
  expect_issue(
    parse_result_projection_sink(
      parse_obj(
        "{\"type\":\"result-projection\",\"url\":\"" +
        SINK_URL +
        "\",\"env\":\"prod\",\"tenant\":\"stock\",\"pipeline\":\"pf\",\"ledger_topic\":\"\"}",
      ),
      p,
    ),
    "sink.ledger_topic",
    "bad-value",
  )
  expect_issue(
    parse_result_projection_sink(
      parse_obj(
        "{\"type\":\"result-projection\",\"url\":\"" +
        SINK_URL +
        "\",\"env\":\"prod\",\"tenant\":\"stock\",\"pipeline\":\"pf\",\"ledger_topic\":5}",
      ),
      p,
    ),
    "sink.ledger_topic",
    "bad-type",
  )
  expect_issue(
    parse_result_projection_sink(
      parse_obj(
        "{\"type\":\"result-projection\",\"url\":\"" +
        SINK_URL +
        "\",\"env\":\"prod\",\"tenant\":\"stock\",\"pipeline\":\"pf\",\"ca\":\"/x\"}",
      ),
      p,
    ),
    "sink.ca",
    "unknown-field",
  )
  expect_issue(
    parse_result_projection_sink(
      parse_obj(
        "{\"type\":\"sink\",\"url\":\"" +
        SINK_URL +
        "\",\"env\":\"prod\",\"tenant\":\"stock\",\"pipeline\":\"pf\"}",
      ),
      p,
    ),
    "sink.type",
    "bad-value",
  )
}

///|
test "parse_result_bus: minimal defaults and full configuration" {
  match
    parse_result_bus(
      parse_obj(
        "{\"env\":\"prod\",\"tenant\":\"stock\",\"mqtt\":{\"url\":\"mqtt://127.0.0.1:1884\"}}",
      ),
      "result_bus",
    ) {
    Ok(bus) => {
      assert_eq(bus.env, "prod")
      assert_eq(bus.tenant, "stock")
      assert_eq(bus.mqtt.base_url, "mqtt://127.0.0.1:1884")
      assert_eq(bus.mqtt.ca, "")
      assert_eq(bus.mqtt.topic_prefix, "moonflux/v1/results")
      assert_eq(bus.policy.version, "sha1:37ebf19b76b7")
      assert_false(bus.policy.default)
      assert_eq(bus.policy.include.length(), 0)
      assert_eq(bus.policy.exclude.length(), 0)
      assert_eq(bus.policy.on_policy_change, "new-events-only")
      assert_eq(bus.event, empty_event_mapping())
      assert_eq(bus.ledger_topic, None)
    }
    Err(issues) => abort("minimal result_bus rejected: \{issues}")
  }
  // the §4 example (full)
  let text = "{\"env\":\"prod\",\"tenant\":\"stock\",\"mqtt\":{\"url\":\"mqtt://127.0.0.1:1884\",\"ca\":\"\",\"topic_prefix\":\"moonflux/v1/results\"},\"policy\":{\"include\":[{\"name\":\"alerts\",\"match\":{\"kind\":[\"alert\"],\"status\":[\"FIRING\",\"RESOLVED\"]}}],\"exclude\":[{\"name\":\"no-backtest\",\"match\":{\"env\":[\"backtest\",\"test\"]}}],\"default\":false,\"on_policy_change\":\"new-events-only\"},\"event\":{\"kind\":\"alert\",\"severity\":\"warning\",\"title\":\"COD 连续超标预警\",\"labels\":{\"market\":\"cn\"}},\"ledger_topic\":\"cod-alert.alerts.projection\"}"
  match parse_result_bus(parse_obj(text), "result_bus") {
    Ok(bus) => {
      assert_eq(bus.policy.include.length(), 1)
      assert_eq(bus.policy.include[0].name, "alerts")
      assert_eq(bus.policy.exclude.length(), 1)
      assert_eq(bus.policy.exclude[0].name, "no-backtest")
      assert_eq(bus.event.kind, Some("alert"))
      assert_eq(bus.event.severity, Some("warning"))
      assert_eq(bus.event.title, Some("COD 连续超标预警"))
      assert_eq(bus.event.event_type, None)
      assert_eq(bus.event.alert_id_field, None)
      assert_eq(bus.event.key_field, "")
      assert_eq(bus.event.notify, None)
      assert_eq(bus.event.labels, [("market", "cn")])
      assert_eq(bus.ledger_topic, Some("cod-alert.alerts.projection"))
    }
    Err(issues) => abort("full result_bus rejected: \{issues}")
  }
  // mqtts + ca + custom prefix + labels sorted by key
  let tls = "{\"env\":\"prod\",\"tenant\":\"stock\",\"mqtt\":{\"url\":\"mqtts://broker:8883\",\"ca\":\"/etc/ssl/ca.pem\",\"topic_prefix\":\"custom/results/x\"},\"event\":{\"notify\":false,\"labels\":{\"z\":\"1\",\"a\":\"2\"}}}"
  match parse_result_bus(parse_obj(tls), "result_bus") {
    Ok(bus) => {
      assert_eq(bus.mqtt.base_url, "mqtts://broker:8883")
      assert_eq(bus.mqtt.ca, "/etc/ssl/ca.pem")
      assert_eq(bus.mqtt.topic_prefix, "custom/results/x")
      assert_eq(bus.event.notify, Some(false))
      assert_eq(bus.event.labels, [("a", "2"), ("z", "1")])
    }
    Err(issues) => abort("tls result_bus rejected: \{issues}")
  }
}

///|
test "parse_result_bus rejects bad mqtt/ca/topic_prefix/policy/event/unknown" {
  let p = "result_bus"
  let good_mqtt = "{\"url\":\"mqtt://127.0.0.1:1884\"}"
  let with_mqtt = fn(mqtt : String) -> String {
    "{\"env\":\"prod\",\"tenant\":\"stock\",\"mqtt\":" + mqtt + "}"
  }
  // env / tenant
  expect_issue(
    parse_result_bus(
      parse_obj("{\"tenant\":\"stock\",\"mqtt\":" + good_mqtt + "}"),
      p,
    ),
    "result_bus.env",
    "missing-field",
  )
  expect_issue(
    parse_result_bus(
      parse_obj(
        "{\"env\":\"bad env\",\"tenant\":\"stock\",\"mqtt\":" + good_mqtt + "}",
      ),
      p,
    ),
    "result_bus.env",
    "bad-value",
  )
  expect_issue(
    parse_result_bus(
      parse_obj("{\"env\":\"prod\",\"mqtt\":" + good_mqtt + "}"),
      p,
    ),
    "result_bus.tenant",
    "missing-field",
  )
  expect_issue(
    parse_result_bus(
      parse_obj("{\"env\":\"prod\",\"tenant\":\"stock\",\"mqtt\":5}"),
      p,
    ),
    "result_bus.mqtt",
    "bad-type",
  )
  expect_issue(
    parse_result_bus(parse_obj("{\"env\":\"prod\",\"tenant\":\"stock\"}"), p),
    "result_bus.mqtt",
    "missing-field",
  )
  // mqtt object shape + url
  expect_issue(
    parse_result_bus(
      parse_obj(with_mqtt("{\"url\":\"mqtt://127.0.0.1:1884\",\"mystery\":1}")),
      p,
    ),
    "result_bus.mqtt.mystery",
    "unknown-field",
  )
  expect_issue(
    parse_result_bus(parse_obj(with_mqtt("{}")), p),
    "result_bus.mqtt.url",
    "missing-field",
  )
  expect_issue(
    parse_result_bus(parse_obj(with_mqtt("{\"url\":5}")), p),
    "result_bus.mqtt.url",
    "bad-type",
  )
  for
    bad in [
      "mqtt://127.0.0.1:1884/topic", "mqtt://127.0.0.1:1884?x=1", "mqtt://127.0.0.1:1884/",
      "mqtt://", "http://127.0.0.1:1884", "127.0.0.1:1884",
    ] {
    expect_issue(
      parse_result_bus(parse_obj(with_mqtt("{\"url\":\"" + bad + "\"}")), p),
      "result_bus.mqtt.url",
      "bad-value",
    )
  }
  // ca rules
  expect_issue(
    parse_result_bus(
      parse_obj(with_mqtt("{\"url\":\"mqtts://broker:8883\"}")),
      p,
    ),
    "result_bus.mqtt.ca",
    "missing-field",
  )
  expect_issue(
    parse_result_bus(
      parse_obj(
        with_mqtt(
          "{\"url\":\"mqtt://127.0.0.1:1884\",\"ca\":\"/etc/ssl/ca.pem\"}",
        ),
      ),
      p,
    ),
    "result_bus.mqtt.ca",
    "bad-value",
  )
  expect_issue(
    parse_result_bus(
      parse_obj(with_mqtt("{\"url\":\"mqtts://broker:8883\",\"ca\":\"/x&y\"}")),
      p,
    ),
    "result_bus.mqtt.ca",
    "bad-value",
  )
  expect_issue(
    parse_result_bus(
      parse_obj(with_mqtt("{\"url\":\"mqtts://broker:8883\",\"ca\":\"/x?y\"}")),
      p,
    ),
    "result_bus.mqtt.ca",
    "bad-value",
  )
  expect_issue(
    parse_result_bus(
      parse_obj(with_mqtt("{\"url\":\"mqtts://broker:8883\",\"ca\":5}")),
      p,
    ),
    "result_bus.mqtt.ca",
    "bad-type",
  )
  // topic_prefix segments
  for bad in ["/moonflux", "moonflux/", "a//b", "", "a b/c", "a/b?c"] {
    expect_issue(
      parse_result_bus(
        parse_obj(
          with_mqtt(
            "{\"url\":\"mqtt://127.0.0.1:1884\",\"topic_prefix\":\"" +
            bad +
            "\"}",
          ),
        ),
        p,
      ),
      "result_bus.mqtt.topic_prefix",
      "bad-value",
    )
  }
  expect_issue(
    parse_result_bus(
      parse_obj(
        with_mqtt("{\"url\":\"mqtt://127.0.0.1:1884\",\"topic_prefix\":5}"),
      ),
      p,
    ),
    "result_bus.mqtt.topic_prefix",
    "bad-type",
  )
  // policy / event / ledger_topic / unknown top-level
  expect_issue(
    parse_result_bus(
      parse_obj(
        "{\"env\":\"prod\",\"tenant\":\"stock\",\"mqtt\":" +
        good_mqtt +
        ",\"policy\":{\"mystery\":1}}",
      ),
      p,
    ),
    "result_bus.policy.mystery",
    "unknown-field",
  )
  expect_issue(
    parse_result_bus(
      parse_obj(
        "{\"env\":\"prod\",\"tenant\":\"stock\",\"mqtt\":" +
        good_mqtt +
        ",\"policy\":{\"default\":\"no\"}}",
      ),
      p,
    ),
    "result_bus.policy.default",
    "bad-type",
  )
  expect_issue(
    parse_result_bus(
      parse_obj(
        "{\"env\":\"prod\",\"tenant\":\"stock\",\"mqtt\":" +
        good_mqtt +
        ",\"event\":{\"mystery\":\"x\"}}",
      ),
      p,
    ),
    "result_bus.event.mystery",
    "unknown-field",
  )
  expect_issue(
    parse_result_bus(
      parse_obj(
        "{\"env\":\"prod\",\"tenant\":\"stock\",\"mqtt\":" +
        good_mqtt +
        ",\"event\":{\"notify\":\"yes\"}}",
      ),
      p,
    ),
    "result_bus.event.notify",
    "bad-type",
  )
  expect_issue(
    parse_result_bus(
      parse_obj(
        "{\"env\":\"prod\",\"tenant\":\"stock\",\"mqtt\":" +
        good_mqtt +
        ",\"event\":{\"labels\":{\"k\":1}}}",
      ),
      p,
    ),
    "result_bus.event.labels.k",
    "bad-type",
  )
}

///|
test "parse_result_bus event{} is valid and ledger_topic/unknown checks" {
  let good_mqtt = "{\"url\":\"mqtt://127.0.0.1:1884\"}"
  assert_true(
    parse_result_bus(
      parse_obj(
        "{\"env\":\"prod\",\"tenant\":\"stock\",\"mqtt\":" +
        good_mqtt +
        ",\"event\":{}}",
      ),
      "result_bus",
    )
    is Ok(_),
  )
  let p = "result_bus"
  expect_issue(
    parse_result_bus(
      parse_obj(
        "{\"env\":\"prod\",\"tenant\":\"stock\",\"mqtt\":" +
        good_mqtt +
        ",\"ledger_topic\":\"\"}",
      ),
      p,
    ),
    "result_bus.ledger_topic",
    "bad-value",
  )
  expect_issue(
    parse_result_bus(
      parse_obj(
        "{\"env\":\"prod\",\"tenant\":\"stock\",\"mqtt\":" +
        good_mqtt +
        ",\"ledger_topic\":5}",
      ),
      p,
    ),
    "result_bus.ledger_topic",
    "bad-type",
  )
  expect_issue(
    parse_result_bus(
      parse_obj(
        "{\"env\":\"prod\",\"tenant\":\"stock\",\"mqtt\":" +
        good_mqtt +
        ",\"mystery\":1}",
      ),
      p,
    ),
    "result_bus.mystery",
    "unknown-field",
  )
}

///|
test "parse_event_mapping validates mapping keys strictly" {
  let full = "{\"kind\":\"alert\",\"severity\":\"warning\",\"event_type\":\"t.1\",\"title\":\"T\",\"message\":\"M\",\"alert_id_field\":\"myAlert\",\"entity_type\":\"stock\",\"entity_field\":\"symbol\",\"status_field\":\"state\",\"key_field\":\"symbol\",\"notify\":true,\"notify_reason\":\"because\",\"labels\":{\"market\":\"cn\"},\"event_time_field\":\"lastAt\",\"event_time_format\":\"epoch_ms\"}"
  match parse_event_mapping(parse_obj(full), "event") {
    Ok(m) => {
      assert_eq(m.kind, Some("alert"))
      assert_eq(m.severity, Some("warning"))
      assert_eq(m.event_type, Some("t.1"))
      assert_eq(m.title, Some("T"))
      assert_eq(m.message, Some("M"))
      assert_eq(m.alert_id_field, Some("myAlert"))
      assert_eq(m.entity_type, Some("stock"))
      assert_eq(m.entity_field, Some("symbol"))
      assert_eq(m.status_field, Some("state"))
      assert_eq(m.key_field, "symbol")
      assert_eq(m.notify, Some(true))
      assert_eq(m.notify_reason, Some("because"))
      assert_eq(m.labels, [("market", "cn")])
      assert_eq(m.event_time_field, Some("lastAt"))
      assert_eq(m.event_time_format, Some("epoch_ms"))
    }
    Err(issues) => abort("valid event mapping rejected: \{issues}")
  }
  // empty object yields the empty mapping
  match parse_event_mapping(parse_obj("{}"), "event") {
    Ok(m) => assert_eq(m, empty_event_mapping())
    Err(issues) => abort("empty event mapping rejected: \{issues}")
  }
  // unknown field
  expect_issue(
    parse_event_mapping(parse_obj("{\"kindd\":\"alert\"}"), "event"),
    "event.kindd",
    "unknown-field",
  )
  // strings must be non-empty strings
  for
    key in [
      "kind", "severity", "event_type", "title", "message", "alert_id_field", "entity_type",
      "entity_field", "status_field", "key_field", "notify_reason", "event_time_field",
    ] {
    expect_issue(
      parse_event_mapping(parse_obj("{\"" + key + "\":\"\"}"), "event"),
      "event." + key,
      "bad-value",
    )
    expect_issue(
      parse_event_mapping(parse_obj("{\"" + key + "\":5}"), "event"),
      "event." + key,
      "bad-type",
    )
  }
  // notify must be a boolean
  expect_issue(
    parse_event_mapping(parse_obj("{\"notify\":\"yes\"}"), "event"),
    "event.notify",
    "bad-type",
  )
  // event_time_format is a closed enum; absent means iso8601 at build time
  assert_true(
    parse_event_mapping(
      parse_obj(
        "{\"event_time_field\":\"ts\",\"event_time_format\":\"iso8601\"}",
      ),
      "event",
    )
    is Ok(_),
  )
  assert_true(
    parse_event_mapping(
      parse_obj(
        "{\"event_time_field\":\"ts\",\"event_time_format\":\"epoch_ms\"}",
      ),
      "event",
    )
    is Ok(_),
  )
  expect_issue(
    parse_event_mapping(parse_obj("{\"event_time_format\":\"unix\"}"), "event"),
    "event.event_time_format",
    "bad-value",
  )
  expect_issue(
    parse_event_mapping(parse_obj("{\"event_time_format\":\"\"}"), "event"),
    "event.event_time_format",
    "bad-value",
  )
  expect_issue(
    parse_event_mapping(parse_obj("{\"event_time_format\":5}"), "event"),
    "event.event_time_format",
    "bad-type",
  )
  // labels must be an object of strings
  expect_issue(
    parse_event_mapping(parse_obj("{\"labels\":[]}"), "event"),
    "event.labels",
    "bad-type",
  )
  expect_issue(
    parse_event_mapping(parse_obj("{\"labels\":{\"k\":1}}"), "event"),
    "event.labels.k",
    "bad-type",
  )
  expect_issue(
    parse_event_mapping(parse_obj("{\"labels\":{\"\":\"v\"}}"), "event"),
    "event.labels",
    "bad-value",
  )
  // labels with empty string values are fine (string -> string)
  assert_true(
    parse_event_mapping(parse_obj("{\"labels\":{\"k\":\"\"}}"), "event")
    is Ok(_),
  )
}

///|
test "parse_result_event_config parses the §9 example and rejects bad fields" {
  let full = "{\"type\":\"result-event\",\"env\":\"prod\",\"tenant\":\"stock\",\"pipeline\":\"nf-factors-std\",\"rule_id\":\"bias5\",\"rule_version\":\"sha1:1a2b3c4d5e6f\",\"config_version\":\"sha1:1a2b3c4d5e6f\",\"kind\":\"alert\",\"severity\":\"warning\",\"event_type\":\"bias5.threshold\",\"title\":\"bias5 触发阈值\",\"alert_id_field\":\"alertId\",\"entity_field\":\"symbol\",\"entity_type\":\"stock\",\"status_field\":\"status\",\"key_field\":\"symbol\",\"notify\":true,\"notify_reason\":\"bias5-alert\",\"labels\":{\"market\":\"cn\"},\"event_time_field\":\"lastAt\",\"event_time_format\":\"iso8601\"}"
  match parse_result_event_config(parse_obj(full), "t") {
    Ok(cfg) => {
      assert_eq(cfg.env, "prod")
      assert_eq(cfg.tenant, "stock")
      assert_eq(cfg.pipeline, "nf-factors-std")
      assert_eq(cfg.rule_id, "bias5")
      assert_eq(cfg.rule_version, "sha1:1a2b3c4d5e6f")
      assert_eq(cfg.config_version, "sha1:1a2b3c4d5e6f")
      assert_eq(cfg.mapping.kind, Some("alert"))
      assert_eq(cfg.mapping.severity, Some("warning"))
      assert_eq(cfg.mapping.event_type, Some("bias5.threshold"))
      assert_eq(cfg.mapping.title, Some("bias5 触发阈值"))
      assert_eq(cfg.mapping.message, None)
      assert_eq(cfg.mapping.alert_id_field, Some("alertId"))
      assert_eq(cfg.mapping.entity_field, Some("symbol"))
      assert_eq(cfg.mapping.entity_type, Some("stock"))
      assert_eq(cfg.mapping.status_field, Some("status"))
      assert_eq(cfg.mapping.key_field, "symbol")
      assert_eq(cfg.mapping.notify, Some(true))
      assert_eq(cfg.mapping.notify_reason, Some("bias5-alert"))
      assert_eq(cfg.mapping.labels, [("market", "cn")])
      assert_eq(cfg.mapping.event_time_field, Some("lastAt"))
      assert_eq(cfg.mapping.event_time_format, Some("iso8601"))
    }
    Err(issues) => abort("valid result-event config rejected: \{issues}")
  }
  // optional fields default to "" / empty mapping; type is optional here
  match
    parse_result_event_config(
      parse_obj("{\"env\":\"prod\",\"tenant\":\"stock\",\"pipeline\":\"pf\"}"),
      "t",
    ) {
    Ok(cfg) => {
      assert_eq(cfg.rule_id, "")
      assert_eq(cfg.rule_version, "")
      assert_eq(cfg.config_version, "")
      assert_eq(cfg.mapping, empty_event_mapping())
    }
    Err(issues) => abort("minimal result-event config rejected: \{issues}")
  }
  // empty rule_id/rule_version/config_version strings are accepted
  assert_true(
    parse_result_event_config(
      parse_obj(
        "{\"env\":\"prod\",\"tenant\":\"stock\",\"pipeline\":\"pf\",\"rule_id\":\"\",\"rule_version\":\"\",\"config_version\":\"\"}",
      ),
      "t",
    )
    is Ok(_),
  )
  // unknown key
  expect_issue(
    parse_result_event_config(
      parse_obj(
        "{\"env\":\"prod\",\"tenant\":\"stock\",\"pipeline\":\"pf\",\"mystery\":1}",
      ),
      "t",
    ),
    "t.mystery",
    "unknown-field",
  )
  // required identity segments
  expect_issue(
    parse_result_event_config(
      parse_obj("{\"tenant\":\"stock\",\"pipeline\":\"pf\"}"),
      "t",
    ),
    "t.env",
    "missing-field",
  )
  expect_issue(
    parse_result_event_config(
      parse_obj(
        "{\"env\":\"bad env\",\"tenant\":\"stock\",\"pipeline\":\"pf\"}",
      ),
      "t",
    ),
    "t.env",
    "bad-value",
  )
  expect_issue(
    parse_result_event_config(
      parse_obj("{\"env\":\"prod\",\"tenant\":5,\"pipeline\":\"pf\"}"),
      "t",
    ),
    "t.tenant",
    "bad-type",
  )
  expect_issue(
    parse_result_event_config(
      parse_obj("{\"env\":\"prod\",\"tenant\":\"stock\",\"pipeline\":\"a/b\"}"),
      "t",
    ),
    "t.pipeline",
    "bad-value",
  )
  // type validation when present
  expect_issue(
    parse_result_event_config(
      parse_obj(
        "{\"type\":\"expr\",\"env\":\"prod\",\"tenant\":\"stock\",\"pipeline\":\"pf\"}",
      ),
      "t",
    ),
    "t.type",
    "bad-value",
  )
  expect_issue(
    parse_result_event_config(
      parse_obj(
        "{\"type\":5,\"env\":\"prod\",\"tenant\":\"stock\",\"pipeline\":\"pf\"}",
      ),
      "t",
    ),
    "t.type",
    "bad-type",
  )
  // rule/version fields are strings when present
  expect_issue(
    parse_result_event_config(
      parse_obj(
        "{\"env\":\"prod\",\"tenant\":\"stock\",\"pipeline\":\"pf\",\"rule_id\":5}",
      ),
      "t",
    ),
    "t.rule_id",
    "bad-type",
  )
  // mapping fields inherit the strict rules
  expect_issue(
    parse_result_event_config(
      parse_obj(
        "{\"env\":\"prod\",\"tenant\":\"stock\",\"pipeline\":\"pf\",\"notify\":\"yes\"}",
      ),
      "t",
    ),
    "t.notify",
    "bad-type",
  )
  expect_issue(
    parse_result_event_config(
      parse_obj(
        "{\"env\":\"prod\",\"tenant\":\"stock\",\"pipeline\":\"pf\",\"labels\":{\"k\":1}}",
      ),
      "t",
    ),
    "t.labels.k",
    "bad-type",
  )
  expect_issue(
    parse_result_event_config(
      parse_obj(
        "{\"env\":\"prod\",\"tenant\":\"stock\",\"pipeline\":\"pf\",\"kind\":\"\"}",
      ),
      "t",
    ),
    "t.kind",
    "bad-value",
  )
  // event_time_field / event_time_format are part of the transform config
  expect_issue(
    parse_result_event_config(
      parse_obj(
        "{\"env\":\"prod\",\"tenant\":\"stock\",\"pipeline\":\"pf\",\"event_time_format\":\"unix\"}",
      ),
      "t",
    ),
    "t.event_time_format",
    "bad-value",
  )
  expect_issue(
    parse_result_event_config(
      parse_obj(
        "{\"env\":\"prod\",\"tenant\":\"stock\",\"pipeline\":\"pf\",\"event_time_field\":\"\"}",
      ),
      "t",
    ),
    "t.event_time_field",
    "bad-value",
  )
  assert_true(
    parse_result_event_config(
      parse_obj(
        "{\"env\":\"prod\",\"tenant\":\"stock\",\"pipeline\":\"pf\",\"event_time_field\":\"window_end\",\"event_time_format\":\"epoch_ms\"}",
      ),
      "t",
    )
    is Ok(_),
  )
}

///|
test "mqtt_topic_for builds topics and rejects bad segments" {
  assert_eq(
    mqtt_topic_for("moonflux/v1/results", "prod", "stock", "cod-alert"),
    Ok("moonflux/v1/results/prod/stock/cod-alert"),
  )
  // uppercase and ._- are allowed in segments
  assert_eq(
    mqtt_topic_for("x.y-z_1", "Prod-1", "Tenant_A", "task.1"),
    Ok("x.y-z_1/Prod-1/Tenant_A/task.1"),
  )
  assert_true(mqtt_topic_for("", "prod", "stock", "pf") is Err(_))
  for bad in ["/a", "a/", "a//b", "a b", "a/b?c"] {
    assert_true(mqtt_topic_for(bad, "prod", "stock", "pf") is Err(_))
  }
  assert_true(mqtt_topic_for("p", "", "stock", "pf") is Err(_))
  assert_true(mqtt_topic_for("p", "a/b", "stock", "pf") is Err(_))
  assert_true(mqtt_topic_for("p", "prod", "", "pf") is Err(_))
  assert_true(mqtt_topic_for("p", "prod", "stock", "") is Err(_))
  assert_true(mqtt_topic_for("p", "prod", "stock", "pf/x") is Err(_))
  match mqtt_topic_for("p", "bad env", "stock", "pf") {
    Err(e) => assert_true(e.contains("env"))
    Ok(_) => abort("bad env accepted")
  }
  match mqtt_topic_for("bad prefix", "prod", "stock", "pf") {
    Err(e) => assert_true(e.contains("topic_prefix"))
    Ok(_) => abort("bad prefix accepted")
  }
}

///|
test "build_mqtt_url builds QoS1 retain=false URLs and validates base/ca" {
  assert_eq(
    build_mqtt_url(
      "mqtt://127.0.0.1:1884", "moonflux/v1/results", "prod", "stock", "cod-alert",
      "",
    ),
    Ok(
      "mqtt://127.0.0.1:1884/moonflux/v1/results/prod/stock/cod-alert?qos=1&retain=0",
    ),
  )
  assert_eq(
    build_mqtt_url(
      "mqtts://broker:8883", "custom/results", "prod", "stock", "pf", "/etc/ssl/ca.pem",
    ),
    Ok(
      "mqtts://broker:8883/custom/results/prod/stock/pf?qos=1&retain=0&ca=/etc/ssl/ca.pem",
    ),
  )
  // bad base URLs
  for
    bad in [
      "mqtt://127.0.0.1:1884/", "mqtt://127.0.0.1:1884/topic", "mqtt://127.0.0.1:1884?x=1",
      "mqtt://", "http://127.0.0.1:1884", "127.0.0.1:1884", "",
    ] {
    assert_true(build_mqtt_url(bad, "p", "prod", "stock", "pf", "") is Err(_))
  }
  // TLS requires ca; plain mqtt refuses it
  assert_true(
    build_mqtt_url("mqtts://broker:8883", "p", "prod", "stock", "pf", "")
    is Err(_),
  )
  assert_true(
    build_mqtt_url("mqtt://broker:1884", "p", "prod", "stock", "pf", "/ca.pem")
    is Err(_),
  )
  // ca is carried in the query: & ? = are refused
  for bad_ca in ["/a&b", "/a?b", "/a=b"] {
    assert_true(
      build_mqtt_url("mqtts://broker:8883", "p", "prod", "stock", "pf", bad_ca)
      is Err(_),
    )
  }
  // invalid topic components propagate as errors
  assert_true(
    build_mqtt_url("mqtt://broker:1884", "p", "bad env", "stock", "pf", "")
    is Err(_),
  )
  assert_true(
    build_mqtt_url("mqtt://broker:1884", "", "prod", "stock", "pf", "")
    is Err(_),
  )
  // URL error names the field it came from
  match build_mqtt_url("mqtt://broker:1884/", "p", "prod", "stock", "pf", "") {
    Err(e) => assert_true(e.contains("base_url"))
    Ok(_) => abort("bad base url accepted")
  }
}

///|
test "build_ledger_record emits the §8 ledger shape for projected and non-projected events" {
  let cfg = cfg_of(DEFAULT_ALERT_CFG)
  let event = build_event(
    cfg,
    ALERT_RECORD,
    1798383600000L,
    1798383600000L,
    "0af7651916cd43dd8448eb211c80319c",
  )
  let policy = policy_of(
    "{\"include\":[{\"name\":\"alerts\",\"match\":{\"kind\":[\"alert\"],\"status\":[\"FIRING\",\"RESOLVED\"]}}],\"default\":false}",
  )
  let decision = evaluate_projection(policy, event)
  assert_eq(decision, ProjectionDecision::{
    projected: true,
    reason: "include:alerts",
  })
  let mqtt_topic = "moonflux/v1/results/prod/stock/cod-alert"
  let ledger = build_ledger_record(
    event,
    decision,
    policy.version,
    mqtt_topic,
    1798383600123L,
  )
  let o = as_obj(ledger)
  assert_eq(o.length(), 12)
  assert_eq(o.get("schema"), Some(Json::string("moonflux.projection.v1")))
  assert_eq(
    o.get("event_id"),
    Some(Json::string("evt-3fa00e915cc1b96c959896cd87cee693")),
  )
  assert_eq(o.get("event_type"), Some(Json::string("moonflux.alert.v1")))
  assert_eq(o.get("event_time"), Some(Json::string("2026-12-27T15:00:00.000Z")))
  assert_eq(o.get("env"), Some(Json::string("prod")))
  assert_eq(o.get("tenant"), Some(Json::string("stock")))
  assert_eq(o.get("pipeline"), Some(Json::string("cod-alert")))
  assert_eq(o.get("projected"), Some(Json::boolean(true)))
  assert_eq(o.get("reason"), Some(Json::string("include:alerts")))
  assert_eq(o.get("policy_version"), Some(Json::string(policy.version)))
  assert_eq(o.get("mqtt_topic"), Some(Json::string(mqtt_topic)))
  assert_eq(o.get("decided_at"), Some(Json::string("2026-12-27T15:00:00.123Z")))
  // the ledger record never embeds the event payload
  assert_eq(o.get("data"), None)
  // rejected events are recorded too, with projected=false and the reason
  let empty_policy = policy_of("{}")
  let rejected = evaluate_projection(empty_policy, event)
  assert_eq(rejected, ProjectionDecision::{
    projected: false,
    reason: "default-false",
  })
  let ledger2 = build_ledger_record(
    event,
    rejected,
    empty_policy.version,
    mqtt_topic,
    0L,
  )
  let o2 = as_obj(ledger2)
  assert_eq(o2.get("projected"), Some(Json::boolean(false)))
  assert_eq(o2.get("reason"), Some(Json::string("default-false")))
  assert_eq(o2.get("policy_version"), Some(Json::string(empty_policy.version)))
  assert_eq(
    o2.get("decided_at"),
    Some(Json::string("1970-01-01T00:00:00.000Z")),
  )
  // a malformed event passed defensively yields empty strings, not a panic
  let odd = build_ledger_record(
    parse_json("[]"),
    decision,
    "sha1:x",
    mqtt_topic,
    0L,
  )
  assert_eq(as_obj(odd).get("event_id"), Some(Json::string("")))
  assert_eq(as_obj(odd).get("pipeline"), Some(Json::string("")))
}

///|
test "result_schema and ledger_schema constants" {
  assert_eq(result_schema(), "moonflux.result.v1")
  assert_eq(ledger_schema(), "moonflux.projection.v1")
}
