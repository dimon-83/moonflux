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
