// SPDX-License-Identifier: Apache-2.0
// Blackbox tests for FlowSpec `result_bus`, rule-level `notify` hints and the
// result-event / result-projection plan fields of CompiledFlow.
// Contract: docs/result-bus.md §4.

///|
fn bus_cod_fixture(rule_extra : String, bus : String) -> String {
  "{\"version\":1,\"id\":\"cod-alert\",\"mode\":\"stream\",\"schemas\":{\"CodSample\":{\"fields\":{\"point\":{\"type\":\"string\"},\"cod\":{\"type\":\"float\"},\"ts\":{\"type\":\"datetime\"}}},\"CodAlert\":{\"key\":\"alertId\",\"fields\":{\"alertId\":{\"type\":\"string\"},\"type\":{\"type\":\"string\"},\"point\":{\"type\":\"string\"},\"status\":{\"type\":\"string\"},\"value\":{\"type\":\"float\"},\"threshold\":{\"type\":\"float\"},\"count\":{\"type\":\"int\"},\"firstAt\":{\"type\":\"datetime\"},\"lastAt\":{\"type\":\"datetime\"}}}},\"sources\":{\"cod_samples\":{\"connector\":{\"type\":\"file\",\"path\":\"in.jsonl\"},\"schema\":\"CodSample\",\"key\":[\"point\"],\"eventTime\":\"ts\"}},\"rules\":{\"cod_run\":{\"kind\":\"consecutive\",\"input\":\"cod_samples\",\"condition\":{\"field\":\"cod\",\"op\":\"gt\",\"value\":300},\"by\":[\"point\"],\"bucket\":\"1h\",\"count\":8,\"gap\":\"break\",\"late\":\"reject\"" +
  rule_extra +
  ",\"emits\":{\"firing\":{\"event\":\"COD_CONSECUTIVE_EXCEED\",\"status\":\"FIRING\",\"schema\":\"CodAlert\"},\"resolved\":{\"event\":\"COD_RECOVERED\",\"status\":\"RESOLVED\",\"schema\":\"CodAlert\"}}}},\"steps\":[{\"id\":\"cod-alerts\",\"rule\":\"cod_run\"}],\"results\":{\"cod-alerts\":{\"schema\":\"CodAlert\",\"key\":\"alertId\",\"store\":[{\"type\":\"topic\",\"name\":\"cod.alerts\"}]}},\"execution\":{\"state\":{\"topic\":\"cod-run-state\"}}" +
  (if bus.length() > 0 { ",\"result_bus\":" + bus } else { "" }) +
  "}"
}

///|
fn[T] flow_issue(
  result : Result[T, Array[@flow.FlowIssue]],
  path : String,
  code : String,
) -> @flow.FlowIssue {
  match result {
    Ok(_) => abort("expected flow error at \{path} (\{code})")
    Err(issues) => {
      for issue in issues {
        if issue.path == path && issue.code == code {
          return issue
        }
      }
      let sb = StringBuilder::new()
      sb.write_string("expected issue \{path} (\{code}); got:")
      for issue in issues {
        sb.write_string("\n  \{issue.path} [\{issue.code}] \{issue.message}")
      }
      abort(sb.to_string())
    }
  }
}

///|
fn[T] expect_flow_issue(
  result : Result[T, Array[@flow.FlowIssue]],
  path : String,
  code : String,
) -> Unit {
  let _ = flow_issue(result, path, code)
}

///|
fn issues_text(issues : Array[@flow.FlowIssue]) -> String {
  let sb = StringBuilder::new()
  for issue in issues {
    sb.write_string(
      "\n  " + issue.path + " [" + issue.code + "] " + issue.message,
    )
  }
  sb.to_string()
}

///|
fn compile_bus_ok(text : String) -> @flow.CompiledFlow {
  match @flow.compile_flow(text) {
    Ok(flow) => flow
    Err(issues) => {
      let sb = StringBuilder::new()
      for issue in issues {
        sb.write_string("\n  \{issue.path} [\{issue.code}] \{issue.message}")
      }
      abort("flow rejected:" + sb.to_string())
    }
  }
}

///|
const BUS_MINIMAL : String = "{\"env\":\"prod\",\"tenant\":\"stock\",\"mqtt\":{\"url\":\"mqtt://127.0.0.1:1884\"}}"

///|
test "result_bus parses with defaults and CompiledFlow carries rule metadata" {
  let flow = compile_bus_ok(bus_cod_fixture("", BUS_MINIMAL))
  assert_eq(flow.id, "cod-alert")
  assert_eq(flow.task_name, "cod-alert")
  assert_eq(flow.rule_name, "cod_run")
  assert_eq(flow.rule_notify, None)
  // sorted field names of the emitted result schema (CodAlert)
  assert_eq(flow.result_schema_fields, [
    "alertId", "count", "firstAt", "lastAt", "point", "status", "threshold", "type",
    "value",
  ])
  match flow.result_bus {
    Some(rb) => {
      assert_eq(rb.env, "prod")
      assert_eq(rb.tenant, "stock")
      assert_eq(rb.mqtt.base_url, "mqtt://127.0.0.1:1884")
      assert_eq(rb.mqtt.ca, "")
      assert_eq(rb.mqtt.topic_prefix, "moonflux/v1/results")
      // empty policy: default false, nothing projects until a rule says so
      assert_eq(rb.policy.version, "sha1:37ebf19b76b7")
      assert_eq(rb.policy.include.length(), 0)
      assert_eq(rb.policy.exclude.length(), 0)
      assert_false(rb.policy.default)
      assert_eq(rb.policy.on_policy_change, "new-events-only")
      // empty event mapping: §3.2 defaults apply
      assert_eq(rb.event, @result.empty_event_mapping())
      assert_eq(rb.ledger_topic, None)
    }
    None => abort("expected result_bus on the compiled flow")
  }
  // a flow without result_bus still compiles, with metadata present
  let plain = compile_bus_ok(bus_cod_fixture("", ""))
  assert_eq(plain.result_bus, None)
  assert_eq(plain.rule_name, "cod_run")
  assert_eq(plain.result_schema_fields.length(), 9)
}

///|
test "result_bus parses policy, event mapping, TLS target and ledger topic" {
  let bus = "{\"env\":\"prod\",\"tenant\":\"stock\",\"mqtt\":{\"url\":\"mqtts://broker:8883\",\"ca\":\"/etc/ssl/ca.pem\",\"topic_prefix\":\"custom/results\"},\"policy\":{\"include\":[{\"name\":\"alerts\",\"match\":{\"kind\":[\"alert\"],\"status\":[\"FIRING\",\"RESOLVED\"]}}],\"exclude\":[{\"name\":\"no-backtest\",\"match\":{\"env\":[\"backtest\",\"test\"]}}],\"default\":false,\"on_policy_change\":\"new-events-only\"},\"event\":{\"kind\":\"alert\",\"severity\":\"warning\",\"title\":\"COD 连续超标预警\",\"event_time_field\":\"lastAt\",\"event_time_format\":\"iso8601\",\"labels\":{\"market\":\"cn\"}},\"ledger_topic\":\"cod.alerts.projection\"}"
  let flow = compile_bus_ok(bus_cod_fixture("", bus))
  match flow.result_bus {
    Some(rb) => {
      assert_eq(rb.mqtt.base_url, "mqtts://broker:8883")
      assert_eq(rb.mqtt.ca, "/etc/ssl/ca.pem")
      assert_eq(rb.mqtt.topic_prefix, "custom/results")
      assert_eq(rb.policy.include.length(), 1)
      assert_eq(rb.policy.include[0].name, "alerts")
      assert_eq(rb.policy.exclude.length(), 1)
      assert_eq(rb.policy.exclude[0].name, "no-backtest")
      assert_false(rb.policy.default)
      // policy version is the canonical normalized policy hash
      assert_eq(rb.policy.version, "sha1:3149c3414e76")
      assert_eq(rb.policy.version.length(), 17)
      assert_eq(rb.event.kind, Some("alert"))
      assert_eq(rb.event.severity, Some("warning"))
      assert_eq(rb.event.title, Some("COD 连续超标预警"))
      assert_eq(rb.event.event_time_field, Some("lastAt"))
      assert_eq(rb.event.event_time_format, Some("iso8601"))
      assert_eq(rb.event.labels, [("market", "cn")])
      assert_eq(rb.event.notify, None)
      assert_eq(rb.ledger_topic, Some("cod.alerts.projection"))
    }
    None => abort("expected result_bus on the compiled flow")
  }
  assert_true(flow.result_schema_fields.contains("lastAt"))
}

///|
test "bad result_bus is rejected with precise paths" {
  // non-object result_bus
  expect_flow_issue(
    @flow.compile_flow(bus_cod_fixture("", "[]")),
    "result_bus",
    "bad-type",
  )
  expect_flow_issue(
    @flow.compile_flow(bus_cod_fixture("", "\"x\"")),
    "result_bus",
    "bad-type",
  )
  // missing identity / mqtt
  expect_flow_issue(
    @flow.compile_flow(
      bus_cod_fixture(
        "", "{\"tenant\":\"stock\",\"mqtt\":{\"url\":\"mqtt://127.0.0.1:1884\"}}",
      ),
    ),
    "result_bus.env",
    "missing-field",
  )
  expect_flow_issue(
    @flow.compile_flow(
      bus_cod_fixture("", "{\"env\":\"prod\",\"tenant\":\"stock\"}"),
    ),
    "result_bus.mqtt",
    "missing-field",
  )
  // mqtt target issues
  expect_flow_issue(
    @flow.compile_flow(
      bus_cod_fixture(
        "", "{\"env\":\"prod\",\"tenant\":\"stock\",\"mqtt\":{\"url\":\"mqtt://host:1884/topic\"}}",
      ),
    ),
    "result_bus.mqtt.url",
    "bad-value",
  )
  expect_flow_issue(
    @flow.compile_flow(
      bus_cod_fixture(
        "", "{\"env\":\"prod\",\"tenant\":\"stock\",\"mqtt\":{\"url\":\"mqtts://broker:8883\"}}",
      ),
    ),
    "result_bus.mqtt.ca",
    "missing-field",
  )
  expect_flow_issue(
    @flow.compile_flow(
      bus_cod_fixture(
        "", "{\"env\":\"prod\",\"tenant\":\"stock\",\"mqtt\":{\"url\":\"mqtt://127.0.0.1:1884\",\"topic_prefix\":\"/bad\"}}",
      ),
    ),
    "result_bus.mqtt.topic_prefix",
    "bad-value",
  )
  // bad policy / bad event / unknown key
  expect_flow_issue(
    @flow.compile_flow(
      bus_cod_fixture(
        "", "{\"env\":\"prod\",\"tenant\":\"stock\",\"mqtt\":{\"url\":\"mqtt://127.0.0.1:1884\"},\"policy\":{\"default\":\"no\"}}",
      ),
    ),
    "result_bus.policy.default",
    "bad-type",
  )
  expect_flow_issue(
    @flow.compile_flow(
      bus_cod_fixture(
        "", "{\"env\":\"prod\",\"tenant\":\"stock\",\"mqtt\":{\"url\":\"mqtt://127.0.0.1:1884\"},\"policy\":{\"include\":[{\"match\":{\"bogus\":[\"x\"]}}]}}",
      ),
    ),
    "result_bus.policy.include[0].match.bogus",
    "unsupported",
  )
  expect_flow_issue(
    @flow.compile_flow(
      bus_cod_fixture(
        "", "{\"env\":\"prod\",\"tenant\":\"stock\",\"mqtt\":{\"url\":\"mqtt://127.0.0.1:1884\"},\"event\":{\"mystery\":1}}",
      ),
    ),
    "result_bus.event.mystery",
    "unknown-field",
  )
  expect_flow_issue(
    @flow.compile_flow(
      bus_cod_fixture(
        "", "{\"env\":\"prod\",\"tenant\":\"stock\",\"mqtt\":{\"url\":\"mqtt://127.0.0.1:1884\"},\"mystery\":1}",
      ),
    ),
    "result_bus.mystery",
    "unknown-field",
  )
  // ledger topic name and collisions
  expect_flow_issue(
    @flow.compile_flow(
      bus_cod_fixture(
        "", "{\"env\":\"prod\",\"tenant\":\"stock\",\"mqtt\":{\"url\":\"mqtt://127.0.0.1:1884\"},\"ledger_topic\":\"Bad Name\"}",
      ),
    ),
    "result_bus.ledger_topic",
    "bad-name",
  )
  let result_collision = flow_issue(
    @flow.compile_flow(
      bus_cod_fixture(
        "", "{\"env\":\"prod\",\"tenant\":\"stock\",\"mqtt\":{\"url\":\"mqtt://127.0.0.1:1884\"},\"ledger_topic\":\"cod.alerts\"}",
      ),
    ),
    "result_bus.ledger_topic",
    "bad-value",
  )
  assert_true(result_collision.message.contains("result topic"))
  let state_collision = flow_issue(
    @flow.compile_flow(
      bus_cod_fixture(
        "", "{\"env\":\"prod\",\"tenant\":\"stock\",\"mqtt\":{\"url\":\"mqtt://127.0.0.1:1884\"},\"ledger_topic\":\"cod-run-state\"}",
      ),
    ),
    "result_bus.ledger_topic",
    "bad-value",
  )
  assert_true(state_collision.message.contains("state topic"))
  let data_collision = flow_issue(
    @flow.compile_flow(
      bus_cod_fixture(
        "", "{\"env\":\"prod\",\"tenant\":\"stock\",\"mqtt\":{\"url\":\"mqtt://127.0.0.1:1884\"},\"ledger_topic\":\"cod-alert-in\"}",
      ),
    ),
    "result_bus.ledger_topic",
    "bad-value",
  )
  assert_true(data_collision.message.contains("data topic"))
  // event_time_field must be a field of the emitted result schema
  let bad_time = flow_issue(
    @flow.compile_flow(
      bus_cod_fixture(
        "", "{\"env\":\"prod\",\"tenant\":\"stock\",\"mqtt\":{\"url\":\"mqtt://127.0.0.1:1884\"},\"event\":{\"event_time_field\":\"window_end\"}}",
      ),
    ),
    "result_bus.event.event_time_field",
    "bad-value",
  )
  assert_true(
    bad_time.message.contains(
      "'window_end' is not a field of the result schema 'CodAlert'",
    ),
  )
  assert_true(bad_time.message.contains("lastAt"))
  // the real business timestamp field is accepted (with either format)
  for fmt in ["iso8601", "epoch_ms"] {
    let bus = "{\"env\":\"prod\",\"tenant\":\"stock\",\"mqtt\":{\"url\":\"mqtt://127.0.0.1:1884\"},\"event\":{\"event_time_field\":\"lastAt\",\"event_time_format\":\"" +
      fmt +
      "\"}}"
    let ok_flow = compile_bus_ok(bus_cod_fixture("", bus))
    match ok_flow.result_bus {
      Some(rb) => assert_eq(rb.event.event_time_format, Some(fmt))
      None => abort("expected result_bus")
    }
  }
  // run-rule level notify is still validated without result_bus (below);
  // a stale result_bus event_time_field also fails the plain flow
  expect_flow_issue(
    @flow.compile_flow(
      bus_cod_fixture(
        "", "{\"env\":\"prod\",\"tenant\":\"stock\",\"mqtt\":{\"url\":\"mqtt://127.0.0.1:1884\"},\"event\":{\"event_time_field\":\"state\"}}",
      ),
    ),
    "result_bus.event.event_time_field",
    "bad-value",
  )
}

///|
test "rule notify hint: bool, object and validation" {
  // boolean shorthand, without result_bus: still validated and stored
  let on = compile_bus_ok(bus_cod_fixture(",\"notify\":true", ""))
  assert_eq(
    on.rule_notify,
    Some(@flow.NotifyHint::{ enabled: true, reason: "", }),
  )
  assert_eq(on.result_bus, None)
  let off = compile_bus_ok(bus_cod_fixture(",\"notify\":false", ""))
  assert_eq(
    off.rule_notify,
    Some(@flow.NotifyHint::{ enabled: false, reason: "", }),
  )
  // object form with and without a reason
  let obj = compile_bus_ok(
    bus_cod_fixture(
      ",\"notify\":{\"enabled\":false,\"reason\":\"informational\"}", "",
    ),
  )
  assert_eq(
    obj.rule_notify,
    Some(@flow.NotifyHint::{ enabled: false, reason: "informational", }),
  )
  let no_reason = compile_bus_ok(
    bus_cod_fixture(",\"notify\":{\"enabled\":true}", ""),
  )
  assert_eq(
    no_reason.rule_notify,
    Some(@flow.NotifyHint::{ enabled: true, reason: "", }),
  )
  // the hint coexists with result_bus and is carried on the compiled flow
  let with_bus = compile_bus_ok(
    bus_cod_fixture(
      ",\"notify\":{\"enabled\":true,\"reason\":\"critical-cod\"}",
      BUS_MINIMAL,
    ),
  )
  assert_eq(
    with_bus.rule_notify,
    Some(@flow.NotifyHint::{ enabled: true, reason: "critical-cod", }),
  )
  assert_true(with_bus.result_bus is Some(_))
  // malformed hints are rejected with precise paths
  expect_flow_issue(
    @flow.compile_flow(bus_cod_fixture(",\"notify\":\"yes\"", "")),
    "rules.cod_run.notify",
    "bad-type",
  )
  expect_flow_issue(
    @flow.compile_flow(bus_cod_fixture(",\"notify\":5", "")),
    "rules.cod_run.notify",
    "bad-type",
  )
  expect_flow_issue(
    @flow.compile_flow(bus_cod_fixture(",\"notify\":{\"reason\":\"x\"}", "")),
    "rules.cod_run.notify.enabled",
    "missing-field",
  )
  expect_flow_issue(
    @flow.compile_flow(bus_cod_fixture(",\"notify\":{\"enabled\":\"yes\"}", "")),
    "rules.cod_run.notify.enabled",
    "bad-type",
  )
  expect_flow_issue(
    @flow.compile_flow(
      bus_cod_fixture(",\"notify\":{\"enabled\":true,\"reason\":5}", ""),
    ),
    "rules.cod_run.notify.reason",
    "bad-type",
  )
  let extra_key = flow_issue(
    @flow.compile_flow(
      bus_cod_fixture(",\"notify\":{\"enabled\":true,\"mystery\":1}", ""),
    ),
    "rules.cod_run.notify",
    "unknown-field",
  )
  assert_true(extra_key.message.contains("mystery"))
  // aggregate rules also accept notify
  let agg_text = aggregate_fixture().replace(
    old="\"emits\": {\"schema\": \"WindowStats\"}",
    new="\"notify\": {\"enabled\": false, \"reason\": \"warmup\"},\n      \"emits\": {\"schema\": \"WindowStats\"}",
  )
  match @flow.compile_flow(agg_text) {
    Ok(flow) => {
      assert_eq(
        flow.rule_notify,
        Some(@flow.NotifyHint::{ enabled: false, reason: "warmup", }),
      )
      assert_eq(flow.rule_name, "stats")
      assert_true(flow.result_schema_fields.contains("window_end"))
    }
    Err(issues) =>
      abort("aggregate flow with notify rejected:" + issues_text(issues))
  }
  // unknown keys next to notify are still rejected (closed rule key set)
  expect_flow_issue(
    @flow.compile_flow(bus_cod_fixture(",\"notify\":false,\"bogus\":1", "")),
    "rules.cod_run",
    "unknown-field",
  )
}

///|
test "result_bus rejects a rule task with several result outputs" {
  let with_bus = multi_fixture().replace(
    old="  \"execution\": {\"state\": {\"topic\": \"multi.state\"}}",
    new="  \"result_bus\": " +
      BUS_MINIMAL +
      ",\n  \"execution\": {\"state\": {\"topic\": \"multi.state\"}}",
  )
  let issue = flow_issue(
    @flow.compile_flow_tasks(with_bus),
    "result_bus",
    "unsupported",
  )
  assert_true(issue.message.contains("one result output per rule task"))
  assert_true(issue.message.contains("rule 'hot'"))
  assert_true(issue.message.contains("2 results"))
  // the same flow without result_bus still compiles (existing multi-result shape)
  match @flow.compile_flow_tasks(multi_fixture()) {
    Ok(tasks) => assert_eq(tasks[0].outputs.length(), 2)
    Err(issues) =>
      abort(
        "multi-result flow without result_bus rejected:" + issues_text(issues),
      )
  }
}

///|
test "multi-rule flow with result_bus gives each task result_bus, rule_name and rule_notify" {
  let one_each = multi_fixture()
    .replace(
      old="    \"hot-b\": {\"input\": \"hot\", \"schema\": \"Alert\", \"key\": \"alertId\", \"store\": [{\"type\": \"topic\", \"name\": \"multi.hot.b\"}]},\n",
      new="",
    )
    .replace(
      old="\"hot\": {\"kind\": \"consecutive\", \"input\": \"samples\"",
      new="\"hot\": {\"kind\": \"consecutive\", \"input\": \"samples\", \"notify\": {\"enabled\": false, \"reason\": \"quiet\"}",
    )
    .replace(
      old="  \"execution\": {\"state\": {\"topic\": \"multi.state\"}}",
      new="  \"result_bus\": {\"env\":\"prod\",\"tenant\":\"stock\",\"mqtt\":{\"url\":\"mqtt://127.0.0.1:1884\"},\"event\":{\"event_time_field\":\"lastAt\"}},\n  \"execution\": {\"state\": {\"topic\": \"multi.state\"}}",
    )
  match @flow.compile_flow_tasks(one_each) {
    Ok(tasks) => {
      assert_eq(tasks.length(), 2)
      assert_eq(tasks[0].task_name, "multi-r0")
      assert_eq(tasks[1].task_name, "multi-r1")
      assert_eq(tasks[0].rule_name, "hot")
      assert_eq(tasks[1].rule_name, "hotter")
      assert_eq(tasks[0].outputs.length(), 1)
      assert_eq(tasks[1].outputs.length(), 1)
      assert_eq(tasks[0].outputs[0].topic, "multi.hot.a")
      assert_eq(tasks[1].outputs[0].topic, "multi.hotter.a")
      assert_eq(
        tasks[0].rule_notify,
        Some(@flow.NotifyHint::{ enabled: false, reason: "quiet", }),
      )
      assert_eq(tasks[1].rule_notify, None)
      for task in tasks {
        match task.result_bus {
          Some(rb) => {
            assert_eq(rb.env, "prod")
            assert_eq(rb.tenant, "stock")
            assert_eq(rb.mqtt.base_url, "mqtt://127.0.0.1:1884")
            assert_eq(rb.event.event_time_field, Some("lastAt"))
            // no explicit ledger_topic: each projector computes its own
            // default `<result-topic>.projection`
            assert_eq(rb.ledger_topic, None)
          }
          None => abort("expected result_bus on every merged task")
        }
        assert_true(task.result_schema_fields.contains("lastAt"))
      }
      // an explicit flow-level ledger_topic is refused for multi-rule flows:
      // one projector per rule, one writer per ledger topic
      let explicit_ledger = one_each.replace(
        old="\"event\":{\"event_time_field\":\"lastAt\"}",
        new="\"event\":{\"event_time_field\":\"lastAt\"},\"ledger_topic\":\"multi.ledger\"",
      )
      let issue = flow_issue(
        @flow.compile_flow_tasks(explicit_ledger),
        "result_bus.ledger_topic",
        "unsupported",
      )
      assert_true(issue.message.contains("one projector per rule"))
      assert_true(issue.message.contains("omit ledger_topic"))
      // per-task event_time_field validation still applies to each rule task
      let bad_time = one_each.replace(
        old="\"event_time_field\":\"lastAt\"",
        new="\"event_time_field\":\"window_end\"",
      )
      expect_flow_issue(
        @flow.compile_flow_tasks(bad_time),
        "result_bus.event.event_time_field",
        "bad-value",
      )
    }
    Err(issues) =>
      abort("multi-rule flow with result_bus rejected:" + issues_text(issues))
  }
}
