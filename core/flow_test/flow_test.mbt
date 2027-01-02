///|
fn cod_fixture() -> String {
  (
    #|{
    #|  "version": 1,
    #|  "id": "cod-alert",
    #|  "title": "COD alert",
    #|  "mode": "stream",
    #|  "schemas": {
    #|    "CodSample": {
    #|      "fields": {
    #|        "point": {"type": "string"},
    #|        "cod": {"type": "float"},
    #|        "ts": {"type": "datetime"},
    #|        "quality": {"type": "enum", "values": ["good", "bad"], "optional": true}
    #|      }
    #|    },
    #|    "CodAlert": {
    #|      "key": "alertId",
    #|      "fields": {
    #|        "alertId": {"type": "string"},
    #|        "type": {"type": "string"},
    #|        "point": {"type": "string"},
    #|        "status": {"type": "enum", "values": ["FIRING", "RESOLVED"]},
    #|        "value": {"type": "float"},
    #|        "threshold": {"type": "float"},
    #|        "count": {"type": "int"},
    #|        "firstAt": {"type": "datetime"},
    #|        "lastAt": {"type": "datetime"}
    #|      }
    #|    }
    #|  },
    #|  "sources": {
    #|    "cod_samples": {
    #|      "connector": {"type": "file", "path": "testdata.jsonl"},
    #|      "schema": "CodSample",
    #|      "key": ["point"],
    #|      "eventTime": "ts"
    #|    }
    #|  },
    #|  "rules": {
    #|    "cod_run": {
    #|      "kind": "consecutive",
    #|      "input": "cod_samples",
    #|      "condition": {"field": "cod", "op": "gt", "value": 300},
    #|      "by": ["point"],
    #|      "bucket": "1h",
    #|      "count": 8,
    #|      "gap": "break",
    #|      "late": "reject",
    #|      "quality": {"field": "quality", "good": ["good"], "optional": true},
    #|      "emits": {
    #|        "firing": {"event": "COD_CONSECUTIVE_EXCEED", "status": "FIRING", "schema": "CodAlert"},
    #|        "resolved": {"event": "COD_RECOVERED", "status": "RESOLVED", "schema": "CodAlert"}
    #|      }
    #|    }
    #|  },
    #|  "steps": [{"id": "cod-alerts", "rule": "cod_run"}],
    #|  "results": {
    #|    "cod-alerts": {
    #|      "schema": "CodAlert",
    #|      "key": "alertId",
    #|      "store": [{"type": "topic", "name": "cod.alerts"}],
    #|      "subscriptions": [
    #|        {"on": "transition", "to": {"type": "webhook", "url": "http://127.0.0.1:18080/hook", "headers": {"Authorization": "Bearer test"}}}
    #|      ]
    #|    }
    #|  },
    #|  "execution": {"state": {"topic": "cod-run-state"}}
    #|}
  )
}

///|
test "compile COD flow: rule compiles to keyfield + threshold-run" {
  match @flow.compile_flow(cod_fixture()) {
    Ok(flow) => {
      assert_eq(flow.id, "cod-alert")
      assert_eq(flow.data_topic, "cod-alert-in")
      assert_eq(flow.state_topic, "cod-run-state")
      assert_eq(flow.result_topic, "cod.alerts")
      assert_eq(flow.result_key, "alertId")
      assert_eq(flow.transforms.length(), 2)
      assert_eq(flow.transforms[0].operator_id, "std.keyfield")
      assert_eq(flow.transforms[0].version, "1.0.0")
      assert_eq(flow.transforms[1].operator_id, "std.threshold-run")
      assert_eq(flow.subscriptions.length(), 1)
      assert_eq(flow.subscriptions[0].url, "http://127.0.0.1:18080/hook")
    }
    Err(issues) => {
      let sb = StringBuilder::new()
      for issue in issues {
        sb.write_string("\{issue.path}: \{issue.message}\n")
      }
      fail(sb.to_string())
    }
  }
}

///|
test "reject unknown top-level field" {
  let text = cod_fixture().replace(
    old="\"version\": 1,",
    new="\"version\": 1, \"mystery\": true,",
  )
  match @flow.compile_flow(text) {
    Ok(_) => fail("unknown top-level field must be rejected")
    Err(issues) => assert_true(issues.length() > 0)
  }
}

///|
test "reject state topic equal to result topic" {
  let text = cod_fixture().replace(
    old="\"topic\": \"cod-run-state\"",
    new="\"topic\": \"cod.alerts\"",
  )
  match @flow.compile_flow(text) {
    Ok(_) => fail("state topic == result topic must be rejected")
    Err(_) => ()
  }
}

///|
test "reject non-consecutive rule and non-webhook target" {
  let text = cod_fixture().replace(
    old="\"kind\": \"consecutive\"",
    new="\"kind\": \"aggregate\"",
  )
  match @flow.compile_flow(text) {
    Ok(_) => fail("unsupported rule kind must be rejected")
    Err(_) => ()
  }
  let text2 = cod_fixture().replace(
    old="\"type\": \"webhook\"",
    new="\"type\": \"mesa-command\"",
  )
  match @flow.compile_flow(text2) {
    Ok(_) => fail("M1 must reject non-webhook targets")
    Err(_) => ()
  }
}

///|
fn join_fixture() -> String {
  (
    #|{
    #|  "version": 1,
    #|  "id": "join-alert",
    #|  "mode": "stream",
    #|  "schemas": {
    #|    "Left": {"fields": {"id": {"type": "string"}, "ts": {"type": "datetime"}, "value": {"type": "float"}}},
    #|    "Right": {"fields": {"id": {"type": "string"}, "ts": {"type": "datetime"}, "label": {"type": "string"}}},
    #|    "Alert": {"key": "alertId", "fields": {
    #|      "alertId": {"type": "string"}, "type": {"type": "string"}, "point": {"type": "string"},
    #|      "status": {"type": "string"}, "value": {"type": "float"}, "threshold": {"type": "float"},
    #|      "count": {"type": "int"}, "firstAt": {"type": "datetime"}, "lastAt": {"type": "datetime"}
    #|    }}
    #|  },
    #|  "sources": {
    #|    "left": {"connector": {"type": "file", "path": "left.jsonl"}, "schema": "Left", "key": ["id"], "eventTime": "ts", "timeFormat": "epoch_ms"},
    #|    "rights": {"connector": {"type": "file", "path": "right.jsonl"}, "schema": "Right", "key": ["id"], "eventTime": "ts", "timeFormat": "epoch_ms"}
    #|  },
    #|  "transforms": [
    #|    {"type": "join", "right": "rights", "how": "inner", "on": "left.payload.id == right.payload.id", "window_ms": 1000, "left_time_field": "ts", "right_time_field": "ts", "time_format": "epoch_ms"},
    #|    {"type": "mbel-record", "project": {"id": "payload.left.id", "ts": "payload.left.ts", "value": "payload.left.value", "label": "payload.right.label"}}
    #|  ],
    #|  "rules": {
    #|    "r": {"kind": "consecutive", "input": "left", "condition": {"field": "value", "op": "gt", "value": 20},
    #|      "by": ["id"], "bucket": 1000, "count": 2, "gap": "break", "late": "reject",
    #|      "emits": {"firing": {"event": "F", "status": "FIRING", "schema": "Alert"}, "resolved": {"event": "R", "status": "RESOLVED", "schema": "Alert"}}}
    #|  },
    #|  "steps": [{"id": "alerts", "rule": "r"}],
    #|  "results": {"alerts": {"schema": "Alert", "key": "alertId", "store": [{"type": "topic", "name": "join.alerts"}]}},
    #|  "execution": {"state": {"topic": "join.state"}}
    #|}
  )
}

///|
test "compile join flow: extra source and pre-transforms, then rule operators" {
  match @flow.compile_flow(join_fixture()) {
    Ok(flow) => {
      assert_eq(flow.data_topic, "join-alert-in")
      assert_eq(flow.pre_transforms.length(), 2)
      match flow.extra_sources {
        Object(m) => {
          assert_eq(m.length(), 1)
          assert_true(m.contains("rights"))
        }
        _ => abort("extra_sources must be an object")
      }
      assert_eq(flow.transforms.length(), 2)
      assert_eq(flow.transforms[0].operator_id, "std.keyfield")
      assert_eq(flow.transforms[1].operator_id, "std.threshold-run")
    }
    Err(_) => abort("join flow rejected")
  }
}

///|
test "join flow rejects an undeclared right source and non-flow transforms" {
  let bad_right = join_fixture().replace(
    old="\"right\": \"rights\"",
    new="\"right\": \"missing\"",
  )
  match @flow.compile_flow(bad_right) {
    Err(issues) =>
      assert_true(
        issues
        .iter()
        .any(fn(i) { i.message.contains("not declared in spec.sources") }),
      )
    Ok(_) => abort("undeclared join right source accepted")
  }
  let bad_type = join_fixture().replace(
    old="\"type\": \"mbel-record\"",
    new="\"type\": \"wasm\"",
  )
  match @flow.compile_flow(bad_type) {
    Err(issues) =>
      assert_true(
        issues
        .iter()
        .any(fn(i) {
          i.message.contains(
            "FlowSpec transforms support mbel-record and join only",
          )
        }),
      )
    Ok(_) => abort("wasm pre-transform accepted in FlowSpec")
  }
}

///|
test "multiple sources require the rule input to name a declared source" {
  let bad_input = join_fixture().replace(
    old="\"input\": \"left\"",
    new="\"input\": \"nope\"",
  )
  match @flow.compile_flow(bad_input) {
    Err(issues) =>
      assert_true(
        issues
        .iter()
        .any(fn(i) {
          i.message.contains("rule input must name one of the declared sources")
        }),
      )
    Ok(_) => abort("rule input naming no source accepted")
  }
}

///|
fn multi_fixture() -> String {
  (
    #|{
    #|  "version": 1,
    #|  "id": "multi",
    #|  "mode": "stream",
    #|  "schemas": {
    #|    "Sample": {"fields": {"point": {"type": "string"}, "value": {"type": "float"}, "ts": {"type": "datetime"}}},
    #|    "Alert": {"key": "alertId", "fields": {
    #|      "alertId": {"type": "string"}, "type": {"type": "string"}, "point": {"type": "string"},
    #|      "status": {"type": "string"}, "value": {"type": "float"}, "threshold": {"type": "float"},
    #|      "count": {"type": "int"}, "firstAt": {"type": "datetime"}, "lastAt": {"type": "datetime"}
    #|    }}
    #|  },
    #|  "sources": {
    #|    "samples": {"connector": {"type": "file", "path": "in.jsonl"}, "schema": "Sample", "key": ["point"], "eventTime": "ts", "timeFormat": "epoch_ms"}
    #|  },
    #|  "rules": {
    #|    "hot": {"kind": "consecutive", "input": "samples", "condition": {"field": "value", "op": "gt", "value": 10},
    #|      "by": ["point"], "bucket": 1000, "count": 2, "gap": "break", "late": "reject",
    #|      "emits": {"firing": {"event": "HOT", "status": "FIRING", "schema": "Alert"}, "resolved": {"event": "COOL", "status": "RESOLVED", "schema": "Alert"}}},
    #|    "hotter": {"kind": "consecutive", "input": "samples", "condition": {"field": "value", "op": "gt", "value": 20},
    #|      "by": ["point"], "bucket": 1000, "count": 2, "gap": "break", "late": "reject",
    #|      "emits": {"firing": {"event": "HOTTER", "status": "FIRING", "schema": "Alert"}, "resolved": {"event": "COOLER", "status": "RESOLVED", "schema": "Alert"}}}
    #|  },
    #|  "results": {
    #|    "hot-a": {"input": "hot", "schema": "Alert", "key": "alertId", "store": [{"type": "topic", "name": "multi.hot.a"}]},
    #|    "hot-b": {"input": "hot", "schema": "Alert", "key": "alertId", "store": [{"type": "topic", "name": "multi.hot.b"}]},
    #|    "hotter-a": {"input": "hotter", "schema": "Alert", "key": "alertId", "store": [{"type": "topic", "name": "multi.hotter.a"}]}
    #|  },
    #|  "execution": {"state": {"topic": "multi.state"}}
    #|}
  )
}

///|
test "multi-rule/multi-result flow compiles one task per result with derived topics" {
  match @flow.compile_flow_tasks(multi_fixture()) {
    Ok(tasks) => {
      // one task per rule: hot (two results share it) and hotter (one result)
      assert_eq(tasks.length(), 2)
      let names : Array[String] = []
      for t in tasks {
        assert_eq(t.id, "multi")
        names.push(t.task_name)
        assert_true(t.state_topic.has_prefix("multi.state-r"))
      }
      assert_eq(names, ["multi-r0", "multi-r1"])
      assert_eq(tasks[0].outputs.length(), 2)
      assert_eq(tasks[0].outputs[0].topic, "multi.hot.a")
      assert_eq(tasks[0].outputs[1].topic, "multi.hot.b")
      assert_eq(tasks[1].outputs.length(), 1)
      assert_eq(tasks[1].outputs[0].topic, "multi.hotter.a")
      assert_eq(tasks[0].data_topic, "multi-r0-in")
      assert_true(tasks[0].state_topic != tasks[1].state_topic)
      // legacy single-task entry refuses a multi-task flow
      assert_true(@flow.compile_flow(multi_fixture()) is Err(_))
    }
    Err(_) => abort("multi flow rejected")
  }
}

///|
test "multi-result flow rejects missing/unknown input and unused rules" {
  let missing_input = multi_fixture().replace(
    old="\"input\": \"hot\", ",
    new="",
  )
  match @flow.compile_flow_tasks(missing_input) {
    Err(issues) =>
      assert_true(
        issues
        .iter()
        .any(fn(i) {
          i.path.contains("results.hot-a.input") && i.code == "missing-field"
        }),
      )
    Ok(_) => abort("result without input accepted")
  }
  let unknown = multi_fixture().replace(
    old="\"input\": \"hotter\"",
    new="\"input\": \"missing\"",
  )
  match @flow.compile_flow_tasks(unknown) {
    Err(issues) =>
      assert_true(
        issues
        .iter()
        .any(fn(i) {
          i.path.contains("results.hotter-a.input") &&
          i.message.contains("declared rule")
        }),
      )
    Ok(_) => abort("result with unknown input accepted")
  }
  let unused = multi_fixture().replace(
    old="\"input\": \"hotter\"",
    new="\"input\": \"hot\"",
  )
  match @flow.compile_flow_tasks(unused) {
    Err(issues) =>
      assert_true(
        issues
        .iter()
        .any(fn(i) {
          i.path == "rules.hotter" && i.message.contains("no result")
        }),
      )
    Ok(_) => abort("unused rule accepted")
  }
}

///|
fn topic_source_fixture(topic_name : String) -> String {
  "{\"version\":1,\"id\":\"topic-src\",\"mode\":\"stream\",\"schemas\":{\"Src\":{\"fields\":{\"id\":{\"type\":\"string\"},\"ts\":{\"type\":\"datetime\"},\"value\":{\"type\":\"float\"}}},\"Alert\":{\"key\":\"alertId\",\"fields\":{\"alertId\":{\"type\":\"string\"},\"type\":{\"type\":\"string\"},\"point\":{\"type\":\"string\"},\"status\":{\"type\":\"string\"},\"value\":{\"type\":\"float\"},\"threshold\":{\"type\":\"float\"},\"count\":{\"type\":\"int\"},\"firstAt\":{\"type\":\"datetime\"},\"lastAt\":{\"type\":\"datetime\"}}}},\"sources\":{\"up\":{\"connector\":{\"type\":\"topic\",\"name\":\"" +
  topic_name +
  "\",\"from\":\"beginning\"},\"schema\":\"Src\",\"key\":[\"id\"],\"eventTime\":\"ts\",\"timeFormat\":\"epoch_ms\"}},\"rules\":{\"r\":{\"kind\":\"consecutive\",\"input\":\"up\",\"condition\":{\"field\":\"value\",\"op\":\"gt\",\"value\":1},\"by\":[\"id\"],\"bucket\":1000,\"count\":1,\"gap\":\"break\",\"late\":\"reject\",\"emits\":{\"firing\":{\"event\":\"F\",\"status\":\"FIRING\",\"schema\":\"Alert\"},\"resolved\":{\"event\":\"R\",\"status\":\"RESOLVED\",\"schema\":\"Alert\"}}}},\"steps\":[{\"id\":\"alerts\",\"rule\":\"r\"}],\"results\":{\"alerts\":{\"schema\":\"Alert\",\"key\":\"alertId\",\"store\":[{\"type\":\"topic\",\"name\":\"topic-src.out\"}]}},\"execution\":{\"state\":{\"topic\":\"topic-src.state\"}}}"
}

///|
test "topic source becomes the flow data topic and invalid names are rejected" {
  match @flow.compile_flow(topic_source_fixture("up.topic")) {
    Ok(flow) => assert_eq(flow.data_topic, "up.topic")
    Err(_) => abort("valid topic source rejected")
  }
  match @flow.compile_flow(topic_source_fixture("Bad Name")) {
    Err(issues) =>
      assert_true(
        issues.iter().any(fn(i) { i.message.contains("topic name must be") }),
      )
    Ok(_) => abort("invalid topic source name accepted")
  }
}

///|
test "multi-result tasks derive one dead-letter topic per task" {
  let with_dlq = multi_fixture().replace(
    old="\"execution\": {\"state\": {\"topic\": \"multi.state\"}}",
    new="\"dead_letter\": {\"topic\": \"multi.dlq\"}, \"execution\": {\"state\": {\"topic\": \"multi.state\"}}",
  )
  match @flow.compile_flow_tasks(with_dlq) {
    Ok(tasks) => {
      assert_eq(tasks.length(), 2)
      assert_eq(tasks[0].dead_letter, Some("multi.dlq-r0"))
      assert_eq(tasks[1].dead_letter, Some("multi.dlq-r1"))
    }
    Err(_) => abort("multi flow with dead_letter rejected")
  }
}

///|
fn aggregate_fixture() -> String {
  (
    #|{
    #|  "version": 1,
    #|  "id": "agg-flow",
    #|  "mode": "stream",
    #|  "schemas": {
    #|    "Sample": {"fields": {
    #|      "point": {"type": "string"},
    #|      "value": {"type": "float"},
    #|      "ts": {"type": "datetime"}
    #|    }},
    #|    "WindowStats": {"key": "group", "fields": {
    #|      "window_start": {"type": "datetime"},
    #|      "window_end": {"type": "datetime"},
    #|      "group": {"type": "string"},
    #|      "cnt": {"type": "int"},
    #|      "avgValue": {"type": "float"}
    #|    }}
    #|  },
    #|  "sources": {
    #|    "samples": {
    #|      "connector": {"type": "file", "path": "in.jsonl"},
    #|      "schema": "Sample",
    #|      "key": ["point"],
    #|      "eventTime": "ts"
    #|    }
    #|  },
    #|  "rules": {
    #|    "stats": {
    #|      "kind": "aggregate",
    #|      "input": "samples",
    #|      "window": {"type": "tumbling", "ms": 1000},
    #|      "aggregates": [
    #|        {"op": "count", "as": "cnt"},
    #|        {"op": "avg", "field": "value", "as": "avgValue"}
    #|      ],
    #|      "having": "payload.avgValue > 20",
    #|      "emits": {"schema": "WindowStats"}
    #|    }
    #|  },
    #|  "steps": [{"id": "stats-out", "rule": "stats"}],
    #|  "results": {
    #|    "stats-out": {
    #|      "schema": "WindowStats",
    #|      "key": "group",
    #|      "store": [{"type": "topic", "name": "agg.stats"}]
    #|    }
    #|  },
    #|  "execution": {"state": {"topic": "agg.state"}}
    #|}
  )
}

///|
test "compile aggregate flow: window operators and HAVING post filter" {
  match @flow.compile_flow(aggregate_fixture()) {
    Ok(flow) => {
      assert_eq(flow.transforms.length(), 2)
      assert_eq(flow.transforms[0].operator_id, "std.keyfield")
      assert_eq(flow.transforms[1].operator_id, "std.aggregate")
      assert_true(
        flow.transforms[1].config
        .stringify()
        .contains("\"window\":\"tumbling\""),
      )
      assert_true(
        flow.transforms[1].config.stringify().contains("\"window_ms\":1000"),
      )
      assert_true(
        flow.transforms[1].config.stringify().contains("\"time_field\":\"ts\""),
      )
      assert_true(
        flow.transforms[1].config.stringify().contains("\"late\":\"reject\""),
      )
      assert_eq(flow.post_transforms.length(), 1)
      assert_true(
        flow.post_transforms[0].stringify().contains("\"type\":\"mbel-record\""),
      )
      assert_true(
        flow.post_transforms[0]
        .stringify()
        .contains("\"filter\":\"payload.avgValue > 20\""),
      )
    }
    Err(_) => abort("aggregate flow rejected")
  }
}

///|
test "aggregate flow rejects unknown window and non-numeric aggregate field" {
  let bad_window = aggregate_fixture().replace(
    old="\"window\": {\"type\": \"tumbling\", \"ms\": 1000}",
    new="\"window\": {\"type\": \"bogus\", \"ms\": 1000}",
  )
  match @flow.compile_flow(bad_window) {
    Err(issues) =>
      assert_true(
        issues
        .iter()
        .any(fn(i) {
          i.message.contains("tumbling, hopping, session, count or sliding")
        }),
      )
    Ok(_) => abort("unknown window accepted")
  }
  let text_field = aggregate_fixture().replace(
    old="\"field\": \"value\", \"as\": \"avgValue\"",
    new="\"field\": \"point\", \"as\": \"avgValue\"",
  )
  match @flow.compile_flow(text_field) {
    Err(issues) =>
      assert_true(
        issues.iter().any(fn(i) { i.message.contains("must be numeric") }),
      )
    Ok(_) => abort("non-numeric average accepted")
  }
}

///|
fn group_fixture() -> String {
  (
    #|{
    #|  "version": 1, "id": "grp-flow", "mode": "stream",
    #|  "schemas": {
    #|    "Sample": {"fields": {"id": {"type": "string"}, "value": {"type": "float"}, "ts": {"type": "datetime"}}},
    #|    "Stats": {"key": "group", "fields": {
    #|      "window_start": {"type": "datetime"}, "window_end": {"type": "datetime"},
    #|      "group": {"type": "string"}, "cnt": {"type": "int"}, "avg": {"type": "float"}}}
    #|  },
    #|  "sources": {
    #|    "s": {"connector": {"type": "group", "name": "grp-topic", "group": "grp"},
    #|          "schema": "Sample", "key": ["id"], "eventTime": "ts"}
    #|  },
    #|  "rules": {
    #|    "agg": {"kind": "aggregate", "input": "s",
    #|            "window": {"type": "tumbling", "ms": 1000},
    #|            "aggregates": [{"op": "count", "as": "cnt"}],
    #|            "emits": {"schema": "Stats"}}
    #|  },
    #|  "steps": [{"id": "stats", "rule": "agg"}],
    #|  "results": {"stats": {"schema": "Stats", "key": "group",
    #|                          "store": [{"type": "topic", "name": "grp.stats"}]}},
    #|  "execution": {"state": {"topic": "grp.state"}}
    #|}
  )
}

///|
test "group connector compiles and uses the group topic as the data topic" {
  match @flow.compile_flow(group_fixture()) {
    Ok(flow) => {
      let src = flow.source.stringify()
      assert_true(src.contains("\"type\":\"group\""))
      assert_true(src.contains("\"name\":\"grp-topic\""))
      assert_true(src.contains("\"group\":\"grp\""))
      assert_eq(flow.data_topic, "grp-topic")
    }
    Err(_) => abort("FlowSpec group connector rejected")
  }
  let missing = group_fixture().replace(old=", \"group\": \"grp\"", new="")
  match @flow.compile_flow(missing) {
    Err(issues) =>
      assert_true(
        issues
        .iter()
        .any(fn(i) { i.message.contains("group sources require a group") }),
      )
    Ok(_) => abort("group connector without group accepted")
  }
}

///|
test "aggregate flow maps sliding window and collect/stddev ops" {
  let text = aggregate_fixture()
    .replace(
      old="\"window\": {\"type\": \"tumbling\", \"ms\": 1000}",
      new="\"window\": {\"type\": \"sliding\", \"ms\": 1000}",
    )
    .replace(
      old="{\"op\": \"avg\", \"field\": \"value\", \"as\": \"avgValue\"}",
      new="{\"op\": \"avg\", \"field\": \"value\", \"as\": \"avgValue\"},\n        {\"op\": \"collect\", \"field\": \"value\", \"as\": \"vals\"},\n        {\"op\": \"stddev\", \"field\": \"value\", \"as\": \"sd\"}",
    )
  match @flow.compile_flow(text) {
    Ok(flow) => {
      let cfg = flow.transforms[1].config.stringify()
      assert_true(cfg.contains("\"window\":\"sliding\""))
      assert_true(cfg.contains("\"op\":\"collect\""))
      assert_true(cfg.contains("\"op\":\"stddev\""))
    }
    Err(_) => abort("sliding/collect/stddev flow rejected")
  }
}

///|
test "FlowSpec exposes watermark and passes it through compile" {
  let with_wm = cod_fixture().replace(
    old="\"mode\": \"stream\",",
    new="\"mode\": \"stream\",\n  \"watermark\": {\"idle_ms\": 1000, \"eof_flush\": true},",
  )
  match @flow.compile_flow(with_wm) {
    Ok(flow) =>
      match flow.watermark {
        Some(Object(w)) => {
          assert_true(w["idle_ms"] is Number(1000.0, ..))
          assert_true(w["eof_flush"] is True)
        }
        _ => abort("watermark must survive FlowSpec compilation")
      }
    Err(errors) =>
      abort("valid flow with watermark rejected: \{errors.length()} issue(s)")
  }
}

///|
test "FlowSpec watermark is validated by PipelineSpec" {
  let bad = cod_fixture().replace(
    old="\"mode\": \"stream\",",
    new="\"mode\": \"stream\",\n  \"watermark\": {\"idle_ms\": 0},",
  )
  match @flow.compile_flow(bad) {
    Ok(_) => abort("zero idle_ms must be rejected")
    Err(errors) =>
      assert_true(errors.any(fn(e) { e.path == "watermark.idle_ms" }))
  }
  let both_bad = cod_fixture().replace(
    old="\"mode\": \"stream\",",
    new="\"mode\": \"stream\",\n  \"watermark\": {\"nope\": 1},",
  )
  match @flow.compile_flow(both_bad) {
    Ok(_) => abort("unknown watermark key must be rejected")
    Err(_) => ()
  }
}

///|
test "FlowSpec accepts event-time watermark and validates it through PipelineSpec" {
  let with_event_time = cod_fixture().replace(
    old="\"mode\": \"stream\",",
    new="\"mode\": \"stream\",\n  \"watermark\": {\"event_time\": {\"field\": \"ts\", \"format\": \"epoch_ms\", \"max_out_of_orderness_ms\": 1000}},",
  )
  match @flow.compile_flow(with_event_time) {
    Ok(flow) =>
      match flow.watermark {
        Some(Object(w)) =>
          match w["event_time"] {
            Object(et) => {
              assert_true(et["field"] is String("ts"))
              assert_true(et["format"] is String("epoch_ms"))
              assert_true(et["max_out_of_orderness_ms"] is Number(1000.0, ..))
            }
            _ => abort("event_time must survive FlowSpec compilation")
          }
        _ => abort("watermark must survive FlowSpec compilation")
      }
    Err(errors) =>
      abort("valid flow with event_time rejected: \{errors.length()} issue(s)")
  }
  let bad_format = cod_fixture().replace(
    old="\"mode\": \"stream\",",
    new="\"mode\": \"stream\",\n  \"watermark\": {\"event_time\": {\"field\": \"ts\", \"format\": \"seconds\", \"max_out_of_orderness_ms\": 1}},",
  )
  match @flow.compile_flow(bad_format) {
    Ok(_) => abort("bad event_time format must be rejected")
    Err(errors) =>
      assert_true(errors.any(fn(e) { e.path == "watermark.event_time.format" }))
  }
}

///|
fn absent_fixture() -> String {
  (
    #|{
    #|  "version": 1,
    #|  "id": "device-timeout",
    #|  "mode": "stream",
    #|  "schemas": {
    #|    "Telemetry": {"fields": {"device": {"type": "string"}, "ts": {"type": "datetime"}}},
    #|    "TimeoutEvent": {"fields": {"group": {"type": "string"}, "status": {"type": "string"}}}
    #|  },
    #|  "sources": {
    #|    "devices": {
    #|      "connector": {"type": "file", "path": "telemetry.jsonl"},
    #|      "schema": "Telemetry",
    #|      "key": ["device"],
    #|      "eventTime": "ts",
    #|      "timeFormat": "epoch_ms"
    #|    }
    #|  },
    #|  "rules": {
    #|    "silent": {
    #|      "kind": "absent",
    #|      "input": "devices",
    #|      "timeout": "30s",
    #|      "key_ttl": "2m",
    #|      "late": "drop",
    #|      "emits": {"schema": "TimeoutEvent"}
    #|    }
    #|  },
    #|  "steps": [{"id": "timeouts", "rule": "silent"}],
    #|  "results": {
    #|    "timeouts": {
    #|      "schema": "TimeoutEvent",
    #|      "key": "group",
    #|      "store": [{"type": "topic", "name": "device-timeouts"}]
    #|    }
    #|  },
    #|  "execution": {"state": {"topic": "device-timeout-state"}},
    #|  "watermark": {"idle_ms": 1000, "eof_flush": true}
    #|}
  )
}

///|
test "absent rule compiles to keyfield plus native timeout builtin" {
  match @flow.compile_flow(absent_fixture()) {
    Ok(flow) => {
      assert_eq(flow.transforms.length(), 2)
      assert_eq(flow.transforms[0].operator_id, "std.keyfield")
      assert_eq(flow.transforms[1].operator_id, "std.timeout")
      let cfg = match flow.transforms[1].config {
        Object(m) => m
        _ => abort("timeout config must be an object")
      }
      assert_true(cfg.get("timeout_ms") is Some(Number(30000.0, ..)))
      assert_true(cfg.get("key_ttl_ms") is Some(Number(120000.0, ..)))
      assert_true(cfg.get("late") is Some(String("drop")))
      assert_true(cfg.get("time_field") is Some(String("ts")))
      assert_true(flow.watermark is Some(_))
    }
    Err(errors) => {
      debug_inspect(errors)
      abort("absent flow rejected: \{errors.length()} issue(s)")
    }
  }
}

///|
test "absent rule rejects bad timeout and unknown field" {
  let bad_timeout = absent_fixture().replace(
    old="\"timeout\": \"30s\",",
    new="\"timeout\": \"0s\",",
  )
  match @flow.compile_flow(bad_timeout) {
    Ok(_) => abort("zero timeout must be rejected")
    Err(_) => ()
  }
  let bad_field = absent_fixture().replace(
    old="\"timeout\": \"30s\",",
    new="\"timeout\": \"30s\", \"window\": {},",
  )
  let bad_ttl = absent_fixture().replace(
    old="\"key_ttl\": \"2m\",",
    new="\"key_ttl\": \"10s\",",
  )
  match @flow.compile_flow(bad_ttl) {
    Ok(_) => abort("key_ttl below timeout must be rejected")
    Err(_) => ()
  }
  match @flow.compile_flow(bad_field) {
    Ok(_) => abort("unknown absent rule field must be rejected")
    Err(_) => ()
  }
}

///|
test "rule-level when compiles into a pre-rule mbel-record filter" {
  let text = cod_fixture().replace(
    old="\"kind\": \"consecutive\",",
    new="\"kind\": \"consecutive\", \"when\": \"payload.cod > 0\",",
  )
  match @flow.compile_flow(text) {
    Ok(flow) => {
      assert_true(flow.pre_transforms.length() >= 1)
      let last = match flow.pre_transforms[flow.pre_transforms.length() - 1] {
        Object(m) => m
        _ => abort("when filter must be an object")
      }
      assert_true(last.get("type") is Some(String("mbel-record")))
      assert_true(last.get("filter") is Some(String("payload.cod > 0")))
    }
    Err(errors) =>
      abort("valid when filter rejected: \{errors.length()} issue(s)")
  }
}

///|
test "rule-level when rejects an empty expression" {
  let text = cod_fixture().replace(
    old="\"kind\": \"consecutive\",",
    new="\"kind\": \"consecutive\", \"when\": \"\",",
  )
  match @flow.compile_flow(text) {
    Ok(_) => abort("empty when expression must be rejected")
    Err(_) => ()
  }
}

///|
fn sequence_fixture() -> String {
  (
    #|{
    #|  "version": 1,
    #|  "id": "seq-flow",
    #|  "mode": "stream",
    #|  "schemas": {
    #|    "Event": {"fields": {"g": {"type": "string"}, "ts": {"type": "datetime"}, "event": {"type": "string"}, "v": {"type": "int"}}},
    #|    "SeqMatch": {"key": "group", "fields": {"group": {"type": "string"}, "seq": {"type": "int"}, "first_ts": {"type": "datetime"}, "last_ts": {"type": "datetime"}}}
    #|  },
    #|  "sources": {
    #|    "events": {
    #|      "connector": {"type": "file", "path": "events.jsonl"},
    #|      "schema": "Event", "key": ["g"], "eventTime": "ts", "timeFormat": "epoch_ms"
    #|    }
    #|  },
    #|  "rules": {
    #|    "seq": {
    #|      "kind": "sequence", "input": "events", "within": "5s", "key_ttl": "2m", "late": "drop",
    #|      "maxActive": 2,
    #|      "steps": [
    #|        {"where": [{"field": "event", "op": "eq", "value": "A"}], "capture": ["v"]},
    #|        {"where": [{"field": "event", "op": "eq", "value": "B"}], "capture": ["v"]}
    #|      ],
    #|      "emits": {"schema": "SeqMatch"}
    #|    }
    #|  },
    #|  "steps": [{"id": "matches", "rule": "seq"}],
    #|  "results": {"matches": {"schema": "SeqMatch", "key": "group", "store": [{"type": "topic", "name": "seq-flow.matches"}]}},
    #|  "execution": {"state": {"topic": "seq-flow.state"}}
    #|}
  )
}

///|
test "sequence rule compiles to keyfield plus std.sequence config" {
  match @flow.compile_flow(sequence_fixture()) {
    Ok(flow) => {
      assert_eq(flow.transforms.length(), 2)
      assert_eq(flow.transforms[1].operator_id, "std.sequence")
      let cfg = match flow.transforms[1].config {
        Object(m) => m
        _ => abort("sequence config must be an object")
      }
      assert_true(cfg.get("within_ms") is Some(Number(5000.0, ..)))
      assert_true(cfg.get("key_ttl_ms") is Some(Number(120000.0, ..)))
      assert_true(cfg.get("late") is Some(String("drop")))
      assert_true(cfg.get("max_active") is Some(Number(2.0, ..)))
      match cfg.get("steps") {
        Some(Array(steps)) => assert_eq(steps.length(), 2)
        _ => abort("sequence steps must be an array")
      }
    }
    Err(errors) => abort("sequence flow rejected: \{errors.length()} issue(s)")
  }
}

///|
test "sequence rule rejects empty steps and invalid predicate op" {
  let empty = sequence_fixture().replace(
    old="\"steps\": [\n        {\"where\": [{\"field\": \"event\", \"op\": \"eq\", \"value\": \"A\"}], \"capture\": [\"v\"]},\n        {\"where\": [{\"field\": \"event\", \"op\": \"eq\", \"value\": \"B\"}], \"capture\": [\"v\"]}\n      ],",
    new="\"steps\": [],",
  )
  match @flow.compile_flow(empty) {
    Ok(_) => abort("empty sequence steps must be rejected")
    Err(_) => ()
  }
  let bad_op = sequence_fixture().replace(
    old="\"op\": \"eq\", \"value\": \"A\"",
    new="\"op\": \"bogus\", \"value\": \"A\"",
  )
  match @flow.compile_flow(bad_op) {
    Ok(_) => abort("invalid sequence predicate op must be rejected")
    Err(_) => ()
  }
  let bad_ttl = sequence_fixture().replace(
    old="\"key_ttl\": \"2m\",",
    new="\"key_ttl\": \"1s\",",
  )
  match @flow.compile_flow(bad_ttl) {
    Ok(_) => abort("sequence key_ttl below within must be rejected")
    Err(_) => ()
  }
}

///|
test "consecutive rule exposes key_ttl as threshold key_ttl_ms" {
  let text = cod_fixture().replace(
    old="\"count\": 8,",
    new="\"count\": 8, \"key_ttl\": \"1h\",",
  )
  match @flow.compile_flow(text) {
    Ok(flow) => {
      assert_eq(flow.transforms.length(), 2)
      let cfg = match flow.transforms[1].config {
        Object(m) => m
        _ => abort("threshold config must be an object")
      }
      assert_true(cfg.get("key_ttl_ms") is Some(Number(3600000.0, ..)))
    }
    Err(errors) =>
      abort(
        "consecutive flow with key_ttl rejected: \{errors.length()} issue(s)",
      )
  }
  let bad = cod_fixture().replace(
    old="\"count\": 8,",
    new="\"count\": 8, \"key_ttl\": \"0s\",",
  )
  match @flow.compile_flow(bad) {
    Ok(_) => abort("zero consecutive key_ttl must be rejected")
    Err(_) => ()
  }
}

///|
test "aggregate rule exposes key_ttl and rejects it on count windows" {
  let text = aggregate_fixture().replace(
    old="\"window\": {\"type\": \"tumbling\", \"ms\": 1000},",
    new="\"window\": {\"type\": \"tumbling\", \"ms\": 1000}, \"key_ttl\": \"1h\",",
  )
  match @flow.compile_flow(text) {
    Ok(flow) => {
      assert_eq(flow.transforms.length(), 2)
      let cfg = match flow.transforms[1].config {
        Object(m) => m
        _ => abort("aggregate config must be an object")
      }
      assert_true(cfg.get("key_ttl_ms") is Some(Number(3600000.0, ..)))
    }
    Err(errors) =>
      abort("aggregate flow with key_ttl rejected: \{errors.length()} issue(s)")
  }
  let count = aggregate_fixture().replace(
    old="\"window\": {\"type\": \"tumbling\", \"ms\": 1000},",
    new="\"window\": {\"type\": \"count\", \"size\": 2}, \"key_ttl\": \"1h\",",
  )
  match @flow.compile_flow(count) {
    Ok(_) => abort("count window with key_ttl must be rejected")
    Err(_) => ()
  }
}

///|
test "FlowSpec sequence compiles patterns alternatives with validation" {
  let text = sequence_fixture().replace(
    old="\"steps\": [\n        {\"where\": [{\"field\": \"event\", \"op\": \"eq\", \"value\": \"A\"}], \"capture\": [\"v\"]},\n        {\"where\": [{\"field\": \"event\", \"op\": \"eq\", \"value\": \"B\"}], \"capture\": [\"v\"]}\n      ],",
    new="\"patterns\": [{\"steps\": [{\"where\": [{\"field\": \"event\", \"op\": \"eq\", \"value\": \"A\"}], \"capture\": [\"v\"]}, {\"where\": [{\"field\": \"event\", \"op\": \"eq\", \"value\": \"B\"}], \"capture\": [\"v\"]}]}, {\"steps\": [{\"where\": [{\"field\": \"event\", \"op\": \"eq\", \"value\": \"C\"}], \"capture\": [\"v\"]}]}],",
  )
  match @flow.compile_flow(text) {
    Ok(flow) => {
      let cfg = match flow.transforms[1].config {
        Object(m) => m
        _ => abort("sequence config must be an object")
      }
      match cfg.get("patterns") {
        Some(Array(patterns)) => assert_eq(patterns.length(), 2)
        _ => abort("patterns must be compiled into the config")
      }
      assert_true(!cfg.contains("steps"))
    }
    Err(errors) => abort("pattern flow rejected: \{errors.length()} issue(s)")
  }
  let bad = text.replace(
    old="\"patterns\": [",
    new="\"steps\": [{\"where\": [{\"op\": \"any\"}]}], \"patterns\": [",
  )
  match @flow.compile_flow(bad) {
    Ok(_) => abort("steps+patterns together must be rejected")
    Err(_) => ()
  }
}

///|
test "FlowSpec exposes delivery outbox and rejects unknown delivery fields" {
  let text = cod_fixture().replace(
    old="\"mode\": \"stream\",",
    new="\"mode\": \"stream\", \"delivery\": {\"outbox\": true},",
  )
  match @flow.compile_flow(text) {
    Ok(flow) => assert_true(flow.outbox)
    Err(errors) => abort("outbox flow rejected: \{errors.length()} issue(s)")
  }
  let bad = cod_fixture().replace(
    old="\"mode\": \"stream\",",
    new="\"mode\": \"stream\", \"delivery\": {\"exactly_once\": true},",
  )
  match @flow.compile_flow(bad) {
    Ok(_) => abort("unknown delivery field must be rejected")
    Err(_) => ()
  }
  let false_text = cod_fixture().replace(
    old="\"mode\": \"stream\",",
    new="\"mode\": \"stream\", \"delivery\": {\"outbox\": false},",
  )
  match @flow.compile_flow(false_text) {
    Ok(flow) => assert_true(!flow.outbox)
    Err(_) => abort("explicitly false outbox must compile")
  }
}

// ---------------------------------------------------------------------------
// W3: E2 operator rules + FlowSpec DAG (README 338)
// ---------------------------------------------------------------------------

///|
fn operator_fixture() -> String {
  (
    #|{
    #|  "version": 1,
    #|  "id": "op-flow",
    #|  "mode": "stream",
    #|  "schemas": {
    #|    "Sample": {"fields": {"dev": {"type": "string"}, "ts": {"type": "datetime"}, "value": {"type": "float"}}},
    #|    "Counted": {"key": "dev", "fields": {"dev": {"type": "string"}, "count": {"type": "int"}}}
    #|  },
    #|  "sources": {"samples": {"connector": {"type": "file", "path": "in.jsonl"}, "schema": "Sample", "key": ["dev"], "eventTime": "ts", "timeFormat": "epoch_ms"}},
    #|  "rules": {
    #|    "counted": {
    #|      "kind": "operator",
    #|      "input": "samples",
    #|      "operator": "std.counter@1.0.0",
    #|      "config": {"late": "drop"},
    #|      "key_ttl": "5m",
    #|      "when": "payload.value > 0",
    #|      "emits": {"schema": "Counted"}
    #|    }
    #|  },
    #|  "steps": [{"id": "counted-out", "rule": "counted"}],
    #|  "results": {"counted-out": {"schema": "Counted", "key": "dev", "store": [{"type": "topic", "name": "op.out"}]}},
    #|  "execution": {"state": {"topic": "op.state"}}
    #|}
  )
}

///|
fn tasks_error_text(text : String) -> String {
  match @flow.compile_flow_tasks(text) {
    Ok(_) => ""
    Err(issues) => {
      let sb = StringBuilder::new()
      for issue in issues {
        sb.write_string("\{issue.path}: [\{issue.code}] \{issue.message}\n")
      }
      sb.to_string()
    }
  }
}

///|
test "operator rule compiles keyfield + catalog operator with injected time and TTL" {
  match @flow.compile_flow(operator_fixture()) {
    Ok(flow) => {
      assert_eq(flow.transforms.length(), 2)
      assert_eq(flow.transforms[0].operator_id, "std.keyfield")
      assert_eq(flow.transforms[1].operator_id, "std.counter")
      assert_eq(flow.transforms[1].version, "1.0.0")
      let cfg = flow.transforms[1].config.stringify()
      assert_true(cfg.contains("\"time_field\":\"ts\""))
      assert_true(cfg.contains("\"time_format\":\"epoch_ms\""))
      assert_true(cfg.contains("\"key_ttl_ms\":300000"))
      assert_true(cfg.contains("\"late\":\"drop\""))
      assert_eq(flow.operator_rules.length(), 1)
      assert_eq(flow.operator_rules[0].rule_name, "counted")
      assert_eq(flow.operator_rules[0].spec, "std.counter@1.0.0")
      assert_true(flow.dag is None)
      // `when` is still a pre-rule mbel-record filter.
      let when = flow.rule_when
      assert_true(when is Some(_))
      assert_eq(flow.pre_transforms.length(), 1)
      assert_true(
        flow.pre_transforms[0]
        .stringify()
        .contains("\"filter\":\"payload.value > 0\""),
      )
    }
    Err(errors) => abort("operator rule rejected: \{errors.length()} issue(s)")
  }
}

///|
test "operator rule rejects owned config keys, bad operator and bad shapes" {
  let owned = operator_fixture().replace(
    old="\"config\": {\"late\": \"drop\"}",
    new="\"config\": {\"late\": \"drop\", \"key_ttl_ms\": 1000}",
  )
  let owned_err = tasks_error_text(owned)
  assert_true(owned_err.contains("config must not set 'key_ttl_ms'"))
  let time_owned = operator_fixture().replace(
    old="\"config\": {\"late\": \"drop\"}",
    new="\"config\": {\"time_field\": \"ts\"}",
  )
  assert_true(
    tasks_error_text(time_owned).contains("config must not set 'time_field'"),
  )
  let bad_op = operator_fixture().replace(
    old="\"operator\": \"std.counter@1.0.0\"",
    new="\"operator\": \"std.counter\"",
  )
  assert_true(
    tasks_error_text(bad_op).contains("operator must be a catalog id@version"),
  )
  let bad_cfg = operator_fixture().replace(
    old="\"config\": {\"late\": \"drop\"}",
    new="\"config\": []",
  )
  assert_true(tasks_error_text(bad_cfg).contains("config must be an object"))
  let bad_field = operator_fixture().replace(
    old="\"kind\": \"operator\",",
    new="\"kind\": \"operator\", \"late\": \"drop\",",
  )
  assert_true(tasks_error_text(bad_field).contains("unknown field late"))
  let bad_ttl = operator_fixture().replace(
    old="\"key_ttl\": \"5m\"",
    new="\"key_ttl\": \"bogus\"",
  )
  assert_true(tasks_error_text(bad_ttl).contains("duration must be"))
  let no_emits = operator_fixture().replace(
    old="\"emits\": {\"schema\": \"Counted\"}",
    new="\"emits\": {}",
  )
  assert_true(tasks_error_text(no_emits).contains("emits"))
}

///|
test "multi-rule flow without dag keeps one task per rule and propagates operator metadata" {
  let multi =
    #|{
    #|  "version": 1, "id": "multi-op", "mode": "stream",
    #|  "schemas": {
    #|    "Sample": {"fields": {"dev": {"type": "string"}, "ts": {"type": "datetime"}, "value": {"type": "float"}}},
    #|    "Counted": {"key": "dev", "fields": {"dev": {"type": "string"}, "count": {"type": "int"}}}
    #|  },
    #|  "sources": {"samples": {"connector": {"type": "file", "path": "in.jsonl"}, "schema": "Sample", "key": ["dev"], "eventTime": "ts", "timeFormat": "epoch_ms"}},
    #|  "rules": {
    #|    "counted": {"kind": "operator", "input": "samples", "operator": "std.counter@1.0.0", "config": {}, "emits": {"schema": "Counted"}},
    #|    "seen": {"kind": "operator", "input": "samples", "operator": "std.dedupe@1.0.0", "config": {}, "emits": {"schema": "Counted"}}
    #|  },
    #|  "results": {
    #|    "count-out": {"input": "counted", "schema": "Counted", "key": "dev", "store": [{"type": "topic", "name": "multi-op.count"}]},
    #|    "seen-out": {"input": "seen", "schema": "Counted", "key": "dev", "store": [{"type": "topic", "name": "multi-op.seen"}]}
    #|  },
    #|  "execution": {"state": {"topic": "multi-op.state"}}
    #|}
  match @flow.compile_flow_tasks(multi) {
    Ok(tasks) => {
      assert_eq(tasks.length(), 2)
      assert_eq(tasks[0].task_name, "multi-op-r0")
      assert_eq(tasks[0].operator_rules.length(), 1)
      // Result names are ordered by String.compare: "seen-out" precedes
      // "count-out" (shorter first), so the "seen" rule is task r0.
      assert_eq(tasks[0].operator_rules[0].spec, "std.dedupe@1.0.0")
      assert_true(tasks[0].dag is None)
      assert_eq(tasks[1].operator_rules[0].spec, "std.counter@1.0.0")
    }
    Err(_) => abort("multi-rule operator flow rejected")
  }
}

///|
fn dag_fixture() -> String {
  (
    #|{
    #|  "version": 1, "id": "dagflow", "mode": "stream",
    #|  "schemas": {
    #|    "Sample": {"fields": {"dev": {"type": "string"}, "ts": {"type": "datetime"}, "value": {"type": "float"}}},
    #|    "Out": {"key": "dev", "fields": {"dev": {"type": "string"}, "ts": {"type": "datetime"}, "value": {"type": "float"}, "prev": {"type": "float"}, "count": {"type": "int"}}}
    #|  },
    #|  "sources": {"samples": {"connector": {"type": "file", "path": "in.jsonl"}, "schema": "Sample", "key": ["dev"], "eventTime": "ts", "timeFormat": "epoch_ms"}},
    #|  "rules": {
    #|    "first": {"kind": "operator", "input": "samples", "operator": "std.dedupe@1.0.0", "config": {}, "emits": {"schema": "Out"}},
    #|    "lagged": {"kind": "operator", "input": "samples", "operator": "std.analytic@1.0.0", "config": {"columns": [{"op": "lag", "field": "value", "offset": 1, "default": 0, "as": "prev"}]}, "emits": {"schema": "Out"}},
    #|    "merged": {"kind": "operator", "input": "samples", "operator": "std.counter@1.0.0", "config": {}, "emits": {"schema": "Out"}},
    #|    "big": {"kind": "operator", "input": "samples", "operator": "std.counter@1.0.0", "config": {}, "emits": {"schema": "Out"}}
    #|  },
    #|  "results": {
    #|    "first-out": {"input": "first", "schema": "Out", "key": "dev", "store": [{"type": "topic", "name": "dag.first"}]},
    #|    "lagged-out": {"input": "lagged", "schema": "Out", "key": "dev", "store": [{"type": "topic", "name": "dag.lagged"}]},
    #|    "merged-out": {"input": "merged", "schema": "Out", "key": "dev", "store": [{"type": "topic", "name": "dag.merged"}]},
    #|    "big-out": {"input": "big", "schema": "Out", "key": "dev", "store": [{"type": "topic", "name": "dag.big"}]}
    #|  },
    #|  "dag": {"routing": "all", "edges": [
    #|    {"from": "$source", "to": "first"},
    #|    {"from": "$source", "to": "lagged"},
    #|    {"from": "$source", "to": "big", "when": "payload.value > 10"},
    #|    {"from": "first", "to": "merged"},
    #|    {"from": "lagged", "to": "merged"}
    #|  ]},
    #|  "execution": {"state": {"topic": "dagflow.state"}}
    #|}
  )
}

///|
test "dag compiles one graph task with sorted rule chains, edge conditions and result sinks" {
  match @flow.compile_flow_tasks(dag_fixture()) {
    Ok(tasks) => {
      assert_eq(tasks.length(), 1)
      let flow = tasks[0]
      assert_eq(flow.task_name, "dagflow")
      assert_eq(flow.data_topic, "dagflow-in")
      assert_eq(flow.state_topic, "dagflow.state")
      assert_eq(flow.transforms.length(), 0)
      let dag = match flow.dag {
        Some(dag) => dag
        None => abort("dag missing on compiled task")
      }
      assert_eq(dag.routing, "all")
      assert_eq(dag.on_no_match, "drop")
      assert_eq(dag.nodes.length(), 12)
      assert_eq(dag.edges.length(), 13)
      let names : Array[String] = []
      for rule in dag.rules {
        names.push(rule.name)
      }
      assert_eq(names, ["big", "first", "lagged", "merged"])
      assert_eq(dag.rules[0].first_node, "r0-0")
      assert_eq(dag.rules[1].first_node, "r1-0")
      let output_topics : Array[String] = []
      for out in flow.outputs {
        output_topics.push(out.topic)
      }
      assert_eq(output_topics, [
        "dag.big", "dag.first", "dag.lagged", "dag.merged",
      ])
      // the one conditional edge survives to the graph IR
      let mut conditioned = 0
      for edge in dag.edges {
        match edge.when {
          Some(when) => {
            conditioned += 1
            assert_eq(when, "payload.value > 10")
            assert_eq(edge.from, "$source")
            assert_eq(edge.to, "r0-0")
          }
          None => ()
        }
      }
      assert_eq(conditioned, 1)
      // no when on any rule -> no raw filter nodes
      let mut raw = 0
      for node in dag.nodes {
        match node.kind {
          DagRaw(_) => raw += 1
          _ => ()
        }
      }
      assert_eq(raw, 0)
    }
    Err(_) => abort("valid dag flow rejected")
  }
}

///|
test "dag places prefix transforms and rule when filters in the graph chain" {
  let text = dag_fixture()
    .replace(
      old="\"rules\": {",
      new="\"transforms\": [{\"type\": \"mbel-record\", \"filter\": \"payload.value >= 0\"}], \"rules\": {",
    )
    .replace(
      old="\"big\": {\"kind\": \"operator\", \"input\": \"samples\"",
      new="\"big\": {\"kind\": \"operator\", \"when\": \"payload.value > 0\", \"input\": \"samples\"",
    )
  match @flow.compile_flow_tasks(text) {
    Ok(tasks) => {
      let dag = match tasks[0].dag {
        Some(dag) => dag
        None => abort("dag missing")
      }
      assert_eq(dag.rules[0].first_node, "r0-when")
      assert_eq(dag.rules[0].tail_node, "r0-1")
      let mut has_prefix = false
      let mut prefix_to_rule = false
      let mut source_to_prefix = false
      for edge in dag.edges {
        if edge.from == "$source" && edge.to == "p0" {
          source_to_prefix = true
        }
        if edge.from == "p0" && edge.to == "r1-0" {
          prefix_to_rule = true
        }
      }
      for node in dag.nodes {
        if node.id == "p0" {
          has_prefix = true
        }
      }
      assert_true(has_prefix)
      assert_true(source_to_prefix)
      assert_true(prefix_to_rule)
    }
    Err(errors) => abort("dag with prefix/when rejected: \{errors.length()}")
  }
}

///|
test "dag refuses cycles, unknown edges, missing incoming edges and shape conflicts" {
  let cycle = dag_fixture().replace(
    old="{\"from\": \"first\", \"to\": \"merged\"}",
    new="{\"from\": \"first\", \"to\": \"merged\"}, {\"from\": \"merged\", \"to\": \"first\"}",
  )
  assert_true(tasks_error_text(cycle).contains("cycle among rules"))
  let bad_from = dag_fixture().replace(
    old="{\"from\": \"first\", \"to\": \"merged\"}",
    new="{\"from\": \"nope\", \"to\": \"merged\"}",
  )
  assert_true(
    tasks_error_text(bad_from).contains(
      "edge from must be $source or a declared rule",
    ),
  )
  let bad_to = dag_fixture().replace(
    old="{\"from\": \"first\", \"to\": \"merged\"}",
    new="{\"from\": \"first\", \"to\": \"nope\"}",
  )
  assert_true(
    tasks_error_text(bad_to).contains("edge to must name a declared rule"),
  )
  let dup = dag_fixture().replace(
    old="{\"from\": \"first\", \"to\": \"merged\"}",
    new="{\"from\": \"first\", \"to\": \"merged\"}, {\"from\": \"first\", \"to\": \"merged\"}",
  )
  assert_true(tasks_error_text(dup).contains("duplicate dag edge"))
  let orphan = dag_fixture().replace(
    old="{\"from\": \"$source\", \"to\": \"big\", \"when\": \"payload.value > 10\"},",
    new="",
  )
  assert_true(tasks_error_text(orphan).contains("has no incoming edge in dag"))
  let bad_routing = dag_fixture().replace(
    old="\"routing\": \"all\"",
    new="\"routing\": \"first\"",
  )
  assert_true(
    tasks_error_text(bad_routing).contains("routing must be all or first-match"),
  )
  let bad_key = dag_fixture().replace(
    old="\"routing\": \"all\"",
    new="\"routing\": \"all\", \"partitions\": 2",
  )
  assert_true(tasks_error_text(bad_key).contains("unknown field partitions"))
  let dl = dag_fixture().replace(
    old="\"routing\": \"all\"",
    new="\"routing\": \"all\", \"on_no_match\": \"dead_letter\"",
  )
  assert_true(
    tasks_error_text(dl).contains(
      "on_no_match=dead_letter requires dead_letter.topic",
    ),
  )
  let with_steps = dag_fixture().replace(
    old="\"dag\": {",
    new="\"steps\": [{\"id\": \"first-out\", \"rule\": \"first\"}], \"dag\": {",
  )
  assert_true(
    tasks_error_text(with_steps).contains(
      "dag requires the multi-rule/multi-result shape",
    ),
  )
  let with_bus = dag_fixture().replace(
    old="\"execution\": {",
    new="\"result_bus\": {\"env\": \"prod\", \"tenant\": \"stock\", \"mqtt\": {\"url\": \"mqtt://127.0.0.1:1884\"}}, \"execution\": {",
  )
  assert_true(
    tasks_error_text(with_bus).contains(
      "result_bus is not supported with a FlowSpec DAG task",
    ),
  )
}

///|
test "dag refuses rules that disagree on the primary source" {
  let text = dag_fixture()
    .replace(
      old="\"sources\": {\"samples\": {\"connector\": {\"type\": \"file\", \"path\": \"in.jsonl\"}, \"schema\": \"Sample\", \"key\": [\"dev\"], \"eventTime\": \"ts\", \"timeFormat\": \"epoch_ms\"}}",
      new="\"sources\": {\"samples\": {\"connector\": {\"type\": \"file\", \"path\": \"in.jsonl\"}, \"schema\": \"Sample\", \"key\": [\"dev\"], \"eventTime\": \"ts\", \"timeFormat\": \"epoch_ms\"}, \"other\": {\"connector\": {\"type\": \"file\", \"path\": \"other.jsonl\"}, \"schema\": \"Sample\", \"key\": [\"dev\"], \"eventTime\": \"ts\", \"timeFormat\": \"epoch_ms\"}}",
    )
    .replace(
      old="\"big\": {\"kind\": \"operator\", \"input\": \"samples\"",
      new="\"big\": {\"kind\": \"operator\", \"input\": \"other\"",
    )
  assert_true(
    tasks_error_text(text).contains("a FlowSpec DAG has one primary source"),
  )
}
