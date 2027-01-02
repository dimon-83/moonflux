// SPDX-License-Identifier: Apache-2.0
// Whitebox tests for core/spec — validation rules pinned one by one.

///|
const VALID_MINIMAL : String = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"file-to-stdout\"},\"spec\":{\"source\":{\"type\":\"file\",\"path\":\"events.txt\"},\"transforms\":[],\"topic\":{\"name\":\"events\"},\"sink\":{\"type\":\"stdout\"}}}"

///|
test "valid minimal spec parses with all fields" {
  match parse_spec(VALID_MINIMAL) {
    Ok(spec) => {
      assert_eq(spec.metadata_name, "file-to-stdout")
      assert_true(spec.source is FileSource("events.txt"))
      assert_true(spec.transforms.is_empty())
      assert_eq(spec.topic.name, "events")
      assert_true(spec.sink is StdoutSink)
    }
    Err(errors) => abort("valid spec rejected: \{errors}")
  }
}

///|
test "spec with one expr transform validates (execution is P1)" {
  let text = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"x\"},\"spec\":{\"source\":{\"type\":\"file\",\"path\":\"in.txt\"},\"transforms\":[{\"type\":\"expr\",\"expr\":\".value | upper()\"}],\"topic\":{\"name\":\"t\"},\"sink\":{\"type\":\"stdout\"}}}"
  match parse_spec(text) {
    Ok(spec) => {
      assert_eq(spec.transforms.length(), 1)
      assert_true(spec.transforms[0] is ExprTransform(".value | upper()", ""))
    }
    Err(errors) => abort("transform spec rejected: \{errors}")
  }
}

///|
test "an expr transform may reference a function set" {
  let text = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"x\"},\"spec\":{\"source\":{\"type\":\"file\",\"path\":\"in.txt\"},\"transforms\":[{\"type\":\"expr\",\"expr\":\"shout(value)\",\"functions\":\"pricing\"}],\"topic\":{\"name\":\"t\"},\"sink\":{\"type\":\"stdout\"}}}"
  match parse_spec(text) {
    Ok(spec) =>
      assert_true(
        spec.transforms[0] is ExprTransform("shout(value)", "pricing"),
      )
    Err(errors) => abort("transform spec rejected: \{errors}")
  }
  // an empty name is a mistake, not a shorthand: the reference must
  // resolve, and resolution is what apply checks
  let empty = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"x\"},\"spec\":{\"source\":{\"type\":\"file\",\"path\":\"in.txt\"},\"transforms\":[{\"type\":\"expr\",\"expr\":\"value\",\"functions\":\"\"}],\"topic\":{\"name\":\"t\"},\"sink\":{\"type\":\"stdout\"}}}"
  match parse_spec(empty) {
    Err(errors) => assert_eq(errors[0].code, "bad-value")
    Ok(_) => abort("empty functions name accepted")
  }
  // a non-string is a type error, reported at its own path
  let wrong_type = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"x\"},\"spec\":{\"source\":{\"type\":\"file\",\"path\":\"in.txt\"},\"transforms\":[{\"type\":\"expr\",\"expr\":\"value\",\"functions\":42}],\"topic\":{\"name\":\"t\"},\"sink\":{\"type\":\"stdout\"}}}"
  match parse_spec(wrong_type) {
    Err(errors) => assert_eq(errors[0].code, "bad-type")
    Ok(_) => abort("non-string functions accepted")
  }
}

///|
test "wrong apiVersion and kind reported together" {
  let text = "{\"apiVersion\":\"moonflux.io/v1\",\"kind\":\"Thing\",\"metadata\":{\"name\":\"x\"},\"spec\":{\"source\":{\"type\":\"file\",\"path\":\"p\"},\"topic\":{\"name\":\"t\"},\"sink\":{\"type\":\"stdout\"}}}"
  match parse_spec(text) {
    Err(errors) => {
      assert_eq(errors.length(), 2)
      assert_eq(errors[0].code, "bad-api-version")
      assert_eq(errors[1].code, "bad-kind")
    }
    Ok(_) => abort("expected errors")
  }
}

///|
test "invalid metadata name rejected with rule message" {
  let text = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"Bad_Name\"},\"spec\":{\"source\":{\"type\":\"file\",\"path\":\"p\"},\"topic\":{\"name\":\"t\"},\"sink\":{\"type\":\"stdout\"}}}"
  match parse_spec(text) {
    Err(errors) => assert_eq(errors[0].code, "bad-name")
    Ok(_) => abort("expected errors")
  }
}

///|
test "unknown source type and unknown sink type collected together" {
  let text = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"x\"},\"spec\":{\"source\":{\"type\":\"amqp\",\"path\":\"p\"},\"topic\":{\"name\":\"t\"},\"sink\":{\"type\":\"kinesis\"}}}"
  match parse_spec(text) {
    Err(errors) => {
      assert_eq(errors.length(), 2)
      assert_eq(errors[0].path, "$.spec.source.type")
      assert_eq(errors[1].path, "$.spec.sink.type")
    }
    Ok(_) => abort("expected errors")
  }
}

///|
test "mqtt sources and sinks parse, and their urls are validated at apply time" {
  // a valid pair round-trips into the spec
  let good = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"x\"},\"spec\":{\"source\":{\"type\":\"mqtt\",\"url\":\"mqtt://127.0.0.1:1884/sensors\"},\"topic\":{\"name\":\"t\"},\"sink\":{\"type\":\"mqtt\",\"url\":\"mqtt://127.0.0.1:1884/out\"}}}"
  match parse_spec(good) {
    Ok(spec) => {
      assert_true(spec.source is MqttSource(_))
      assert_true(spec.sink is MqttSink(_))
    }
    Err(errors) => abort("valid mqtt spec rejected: \{errors}")
  }
  // hardened MQTT options are shape-checked at apply time too: TLS needs an
  // explicit CA, and a will payload/QoS/retain needs a will topic.
  let tls = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"x\"},\"spec\":{\"source\":{\"type\":\"mqtt\",\"url\":\"mqtts://broker/sensors?ca=/tmp/ca.pem&qos=1&will_topic=down&will_payload=gone&will_qos=1&will_retain=1\"},\"topic\":{\"name\":\"t\"},\"sink\":{\"type\":\"stdout\"}}}"
  assert_true(parse_spec(tls) is Ok(_))
  assert_true(
    parse_spec(tls.replace(old="?ca=/tmp/ca.pem&qos=1", new="?qos=1")) is Err(_),
  )
  assert_true(parse_spec(tls.replace(old="will_topic=down&", new="")) is Err(_))
  assert_true(
    parse_spec(tls.replace(old="&will_qos=1&will_retain=1", new="&qos=2"))
    is Err(_),
  )
  // a url the connector would refuse to open is refused here, where the
  // failure is cheap
  let no_topic = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"x\"},\"spec\":{\"source\":{\"type\":\"mqtt\",\"url\":\"mqtt://127.0.0.1:1884\"},\"topic\":{\"name\":\"t\"},\"sink\":{\"type\":\"stdout\"}}}"
  match parse_spec(no_topic) {
    Err(errors) => assert_eq(errors[0].path, "$.spec.source.url")
    Ok(_) => abort("topicless mqtt url accepted")
  }
  let no_url = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"x\"},\"spec\":{\"source\":{\"type\":\"mqtt\"},\"topic\":{\"name\":\"t\"},\"sink\":{\"type\":\"stdout\"}}}"
  match parse_spec(no_url) {
    Err(errors) => assert_eq(errors[0].path, "$.spec.source.url")
    Ok(_) => abort("mqtt source without a url accepted")
  }
}

///|
test "kafka URLs validate TLS, SASL and acks at apply time" {
  let template = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"x\"},\"spec\":{\"source\":{\"type\":\"file\",\"path\":\"in\"},\"topic\":{\"name\":\"t\"},\"sink\":{\"type\":\"kafka\",\"url\":\"URL\"}}}"
  let good = template.replace(
    old="URL",
    new="kafkas://alice:secret@broker:9094/events?ca=/tmp/ca.pem&sasl=plain&acks=all",
  )
  match parse_spec(good) {
    Ok(_) => ()
    Err(errors) => abort("good kafka spec rejected: \{errors}")
  }
  assert_true(
    parse_spec(
      template.replace(
        old="URL",
        new="kafkas://broker/events?sasl=plain&acks=all",
      ),
    )
    is Err(_),
  )
  assert_true(
    parse_spec(
      template.replace(
        old="URL",
        new="kafka://alice:secret@broker/events?sasl=plain&acks=all",
      ),
    )
    is Err(_),
  )
  assert_true(
    parse_spec(
      template.replace(
        old="URL",
        new="kafkas://broker/events?ca=/tmp/ca.pem&sasl=plain",
      ),
    )
    is Err(_),
  )
  assert_true(
    parse_spec(
      template.replace(old="URL", new="kafka://broker/events?acks=sometimes"),
    )
    is Err(_),
  )
  assert_true(
    parse_spec(
      template.replace(old="URL", new="kafka://alice:secret@broker/events"),
    )
    is Err(_),
  )
  assert_true(
    parse_spec(
      template.replace(
        old="URL",
        new="kafka://broker/events?group=g1&session_timeout_ms=4000&rebalance_timeout_ms=6000&heartbeat_ms=1000",
      ),
    )
    is Ok(_),
  )
  assert_true(
    parse_spec(
      template.replace(old="URL", new="kafka://broker/events?heartbeat_ms=1000"),
    )
    is Err(_),
  )
  assert_true(
    parse_spec(
      template.replace(
        old="URL",
        new="kafka://broker/events?group=g&session_timeout_ms=4000&heartbeat_ms=2000",
      ),
    )
    is Err(_),
  )
}

///|
test "ws source/sink parse and validate TLS, headers, send and frame" {
  let template = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"x\"},\"spec\":{\"source\":SRC,\"topic\":{\"name\":\"t\"},\"sink\":SNK}}"
  let good = template
    .replace(
      old="SRC",
      new="{\"type\":\"ws\",\"url\":\"wss://broker/feed\",\"ca\":\"/tmp/ca.pem\",\"headers\":{\"Accept-Profile\":\"public\"},\"send\":\"subscribe\"}",
    )
    .replace(
      old="SNK",
      new="{\"type\":\"ws\",\"url\":\"ws://broker/commands\",\"frame\":\"text\"}",
    )
  match parse_spec(good) {
    Ok(spec) => {
      match spec.source {
        WsSource(ws) => {
          assert_eq(ws.url, "wss://broker/feed")
          assert_eq(ws.send, Some("subscribe"))
          assert_eq(ws.headers.length(), 1)
        }
        _ => abort("expected a ws source")
      }
      match spec.sink {
        WsSink(ws) => assert_eq(ws.frame, "text")
        _ => abort("expected a ws sink")
      }
    }
    Err(errors) => abort("valid ws spec rejected: \{errors}")
  }
  let bad_wss = template
    .replace(old="SRC", new="{\"type\":\"ws\",\"url\":\"wss://broker/feed\"}")
    .replace(old="SNK", new="{\"type\":\"stdout\"}")
  assert_true(parse_spec(bad_wss) is Err(_))
  let ws_ca = template
    .replace(
      old="SRC",
      new="{\"type\":\"ws\",\"url\":\"ws://broker/feed\",\"ca\":\"/tmp/ca.pem\"}",
    )
    .replace(old="SNK", new="{\"type\":\"stdout\"}")
  assert_true(parse_spec(ws_ca) is Err(_))
  let reserved = template
    .replace(
      old="SRC",
      new="{\"type\":\"ws\",\"url\":\"ws://broker/feed\",\"headers\":{\"Upgrade\":\"websocket\"}}",
    )
    .replace(old="SNK", new="{\"type\":\"stdout\"}")
  assert_true(parse_spec(reserved) is Err(_))
  let bad_frame = template
    .replace(old="SRC", new="{\"type\":\"file\",\"path\":\"in\"}")
    .replace(
      old="SNK",
      new="{\"type\":\"ws\",\"url\":\"ws://broker/commands\",\"frame\":\"json\"}",
    )
  assert_true(parse_spec(bad_frame) is Err(_))
  let send_on_file = template
    .replace(
      old="SRC",
      new="{\"type\":\"file\",\"path\":\"in\",\"send\":\"x\"}",
    )
    .replace(old="SNK", new="{\"type\":\"stdout\"}")
  assert_true(parse_spec(send_on_file) is Err(_))
  let frame_on_stdout = template
    .replace(old="SRC", new="{\"type\":\"file\",\"path\":\"in\"}")
    .replace(old="SNK", new="{\"type\":\"stdout\",\"frame\":\"text\"}")
  assert_true(parse_spec(frame_on_stdout) is Err(_))
}

///|
test "mbel-record transform parses filter/project/unnest/key/functions" {
  let text = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"x\"},\"spec\":{\"source\":{\"type\":\"file\",\"path\":\"in.txt\"},\"transforms\":[{\"type\":\"mbel-record\",\"filter\":\"payload.ok == true\",\"project\":{\"id\":\"payload.id\"},\"unnest\":\"payload.items\",\"key\":\"payload.id\",\"functions\":\"fns\"}],\"topic\":{\"name\":\"t\"},\"sink\":{\"type\":\"stdout\"}}}"
  match parse_spec(text) {
    Ok(spec) => {
      assert_eq(spec.transforms.length(), 1)
      match spec.transforms[0] {
        RecordTransform(r) => {
          assert_eq(r.filter, Some("payload.ok == true"))
          assert_eq(r.project, [("id", "payload.id")])
          assert_eq(r.unnest, Some("payload.items"))
          assert_eq(r.key, Some("payload.id"))
          assert_eq(r.functions, "fns")
        }
        _ => abort("expected RecordTransform")
      }
    }
    Err(errors) => abort("mbel-record spec rejected: \{errors}")
  }
}

///|
test "mbel-record rejects an empty node and bad field shapes" {
  let base = "\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"x\"},\"spec\":{\"source\":{\"type\":\"file\",\"path\":\"in.txt\"},\"transforms\":[%s],\"topic\":{\"name\":\"t\"},\"sink\":{\"type\":\"stdout\"}}"
  let empty = "{" +
    "\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"x\"},\"spec\":{\"source\":{\"type\":\"file\",\"path\":\"in.txt\"},\"transforms\":[{\"type\":\"mbel-record\"}],\"topic\":{\"name\":\"t\"},\"sink\":{\"type\":\"stdout\"}}}"
  match parse_spec(empty) {
    Err(errors) => assert_eq(errors[0].code, "missing-field")
    Ok(_) => abort("empty mbel-record accepted")
  }
  let bad_project = "{" +
    "\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"x\"},\"spec\":{\"source\":{\"type\":\"file\",\"path\":\"in.txt\"},\"transforms\":[{\"type\":\"mbel-record\",\"project\":{\"a\":1}}],\"topic\":{\"name\":\"t\"},\"sink\":{\"type\":\"stdout\"}}}"
  match parse_spec(bad_project) {
    Err(errors) => assert_eq(errors[0].code, "bad-type")
    Ok(_) => abort("non-string project accepted")
  }
  let unknown = "{" +
    "\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"x\"},\"spec\":{\"source\":{\"type\":\"file\",\"path\":\"in.txt\"},\"transforms\":[{\"type\":\"mbel-record\",\"filter\":\"true\",\"bogus\":1}],\"topic\":{\"name\":\"t\"},\"sink\":{\"type\":\"stdout\"}}}"
  match parse_spec(unknown) {
    Err(errors) => assert_eq(errors[0].code, "unknown-field")
    Ok(_) => abort("unknown mbel-record key accepted")
  }
}

///|
test "join transform parses with a declared extra source" {
  let text = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"x\"},\"spec\":{\"source\":{\"type\":\"file\",\"path\":\"left.jsonl\"},\"sources\":{\"rights\":{\"type\":\"file\",\"path\":\"right.jsonl\"}},\"transforms\":[{\"type\":\"join\",\"right\":\"rights\",\"how\":\"left\",\"on\":\"left.payload.id == right.payload.id\",\"window_ms\":1000,\"left_time_field\":\"ts\",\"right_time_field\":\"ts\"}],\"topic\":{\"name\":\"t\"},\"state\":{\"topic\":\"join-state\"},\"sink\":{\"type\":\"stdout\"}}}"
  match parse_spec(text) {
    Ok(spec) => {
      assert_eq(spec.sources.length(), 1)
      assert_true(
        spec.sources[0].0 == "rights" &&
        spec.sources[0].1 is FileSource("right.jsonl"),
      )
      match spec.transforms[0] {
        JoinTransform(j) => {
          assert_eq(j.right, "rights")
          assert_eq(j.how, "left")
          assert_eq(j.window_ms, 1000L)
          assert_eq(j.left_time_field, Some("ts"))
          assert_eq(j.right_time_field, Some("ts"))
          assert_eq(j.time_format, "epoch_ms")
        }
        _ => abort("expected JoinTransform")
      }
    }
    Err(errors) => abort("join spec rejected: \{errors}")
  }
}

///|
test "join rejects a missing right source, bad how and missing on" {
  let base = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"x\"},\"spec\":{\"source\":{\"type\":\"file\",\"path\":\"left.jsonl\"},\"sources\":{\"rights\":{\"type\":\"file\",\"path\":\"right.jsonl\"}},\"transforms\":[%s],\"topic\":{\"name\":\"t\"},\"state\":{\"topic\":\"join-state\"},\"sink\":{\"type\":\"stdout\"}}}"
  let bad_right = base.replace(
    old="%s",
    new="{\"type\":\"join\",\"right\":\"nope\",\"how\":\"inner\",\"on\":\"true\",\"window_ms\":1000}",
  )
  match parse_spec(bad_right) {
    Err(errors) =>
      assert_true(
        errors
        .iter()
        .any(fn(e) { e.message.contains("not declared in spec.sources") }),
      )
    Ok(_) => abort("undeclared right source accepted")
  }
  let bad_how = base.replace(
    old="%s",
    new="{\"type\":\"join\",\"right\":\"rights\",\"how\":\"outer\",\"on\":\"true\",\"window_ms\":1000}",
  )
  match parse_spec(bad_how) {
    Err(errors) => assert_eq(errors[0].code, "bad-value")
    Ok(_) => abort("bad how accepted")
  }
  let missing_on = base.replace(
    old="%s",
    new="{\"type\":\"join\",\"right\":\"rights\",\"how\":\"left\",\"window_ms\":1000}",
  )
  match parse_spec(missing_on) {
    Err(errors) =>
      assert_true(errors.iter().any(fn(e) { e.code == "missing-field" }))
    Ok(_) => abort("non-cross join without on accepted")
  }
  let cross = base.replace(
    old="%s",
    new="{\"type\":\"join\",\"right\":\"rights\",\"how\":\"cross\",\"window_ms\":1000}",
  )
  match parse_spec(cross) {
    Ok(_) => ()
    Err(errors) => abort("cross join without on rejected: \{errors}")
  }
}

///|
test "as-of parses with defaults and a declared table source" {
  let text = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"x\"},\"spec\":{\"source\":{\"type\":\"file\",\"path\":\"probes.jsonl\"},\"sources\":{\"prices\":{\"type\":\"file\",\"path\":\"prices.jsonl\"}},\"transforms\":[{\"type\":\"as-of\",\"id\":\"price_at_event\",\"table\":\"prices\",\"probe_key\":\"payload.symbol\",\"table_key\":\"payload.symbol\"}],\"topic\":{\"name\":\"t\"},\"state\":{\"topic\":\"asof-state\"},\"sink\":{\"type\":\"stdout\"}}}"
  match parse_spec(text) {
    Ok(spec) => {
      assert_eq(spec.sources.length(), 1)
      match spec.transforms[0] {
        AsOfTransform(a) => {
          assert_eq(a.id, "price_at_event")
          assert_eq(a.table, "prices")
          assert_eq(a.probe_key, "payload.symbol")
          assert_eq(a.table_key, "payload.symbol")
          assert_eq(a.probe_time_field, None)
          assert_eq(a.table_time_field, None)
          assert_eq(a.time_format, "epoch_ms")
          assert_eq(a.max_versions, 8)
          assert_eq(a.functions, "")
        }
        _ => abort("expected AsOfTransform")
      }
    }
    Err(errors) => abort("as-of spec rejected: \{errors}")
  }
}

///|
test "as-of parses explicit time fields, format, retention and functions" {
  let text = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"x\"},\"spec\":{\"source\":{\"type\":\"file\",\"path\":\"probes.jsonl\"},\"sources\":{\"prices\":{\"type\":\"file\",\"path\":\"prices.jsonl\"}},\"transforms\":[{\"type\":\"as-of\",\"id\":\"price_at_event\",\"table\":\"prices\",\"probe_key\":\"payload.symbol\",\"table_key\":\"payload.symbol\",\"probe_time_field\":\"event_ms\",\"table_time_field\":\"effective_ms\",\"time_format\":\"iso8601\",\"max_versions\":3,\"functions\":\"fx\"}],\"topic\":{\"name\":\"t\"},\"state\":{\"topic\":\"asof-state\"},\"sink\":{\"type\":\"stdout\"}}}"
  match parse_spec(text) {
    Ok(spec) =>
      match spec.transforms[0] {
        AsOfTransform(a) => {
          assert_eq(a.probe_time_field, Some("event_ms"))
          assert_eq(a.table_time_field, Some("effective_ms"))
          assert_eq(a.time_format, "iso8601")
          assert_eq(a.max_versions, 3)
          assert_eq(a.functions, "fx")
        }
        _ => abort("expected AsOfTransform")
      }
    Err(errors) => abort("as-of spec rejected: \{errors}")
  }
}

///|
test "as-of rejects bad ids, duplicate ids, undeclared tables and bad values" {
  let base = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"x\"},\"spec\":{\"source\":{\"type\":\"file\",\"path\":\"probes.jsonl\"},\"sources\":{\"prices\":{\"type\":\"file\",\"path\":\"prices.jsonl\"}},\"transforms\":[%s],\"topic\":{\"name\":\"t\"},\"state\":{\"topic\":\"asof-state\"},\"sink\":{\"type\":\"stdout\"}}}"
  let good = "{\"type\":\"as-of\",\"id\":\"p1\",\"table\":\"prices\",\"probe_key\":\"payload.symbol\",\"table_key\":\"payload.symbol\"}"
  let bad_id = "{\"type\":\"as-of\",\"id\":\"bad/id\",\"table\":\"prices\",\"probe_key\":\"payload.symbol\",\"table_key\":\"payload.symbol\"}"
  let bad_table = "{\"type\":\"as-of\",\"id\":\"p1\",\"table\":\"nope\",\"probe_key\":\"payload.symbol\",\"table_key\":\"payload.symbol\"}"
  let bad_versions = "{\"type\":\"as-of\",\"id\":\"p1\",\"table\":\"prices\",\"probe_key\":\"payload.symbol\",\"table_key\":\"payload.symbol\",\"max_versions\":0}"
  let bad_format = "{\"type\":\"as-of\",\"id\":\"p1\",\"table\":\"prices\",\"probe_key\":\"payload.symbol\",\"table_key\":\"payload.symbol\",\"time_format\":\"seconds\"}"
  let bad_field = "{\"type\":\"as-of\",\"id\":\"p1\",\"table\":\"prices\",\"probe_key\":\"payload.symbol\",\"table_key\":\"payload.symbol\",\"bogus\":1}"
  let foreign_field = "{\"type\":\"as-of\",\"id\":\"p1\",\"table\":\"prices\",\"probe_key\":\"payload.symbol\",\"table_key\":\"payload.symbol\",\"how\":\"inner\"}"
  match parse_spec(base.replace(old="%s", new=bad_id)) {
    Err(errors) =>
      assert_true(errors.iter().any(fn(e) { e.message.contains("1..64") }))
    Ok(_) => abort("bad as-of id accepted")
  }
  match parse_spec(base.replace(old="%s", new=bad_table)) {
    Err(errors) =>
      assert_true(
        errors
        .iter()
        .any(fn(e) { e.message.contains("not declared in spec.sources") }),
      )
    Ok(_) => abort("undeclared as-of table accepted")
  }
  match parse_spec(base.replace(old="%s", new=bad_versions)) {
    Err(errors) =>
      assert_true(errors.iter().any(fn(e) { e.message.contains("1 and 1024") }))
    Ok(_) => abort("bad max_versions accepted")
  }
  match parse_spec(base.replace(old="%s", new=bad_format)) {
    Err(errors) =>
      assert_true(
        errors.iter().any(fn(e) { e.message.contains("epoch_ms or iso8601") }),
      )
    Ok(_) => abort("bad as-of time_format accepted")
  }
  match parse_spec(base.replace(old="%s", new=bad_field)) {
    Err(errors) => assert_eq(errors[0].code, "unknown-field")
    Ok(_) => abort("unknown as-of field accepted")
  }
  match parse_spec(base.replace(old="%s", new=foreign_field)) {
    Err(errors) => assert_eq(errors[0].code, "unknown-field")
    Ok(_) => abort("a join field on an as-of node was accepted")
  }
  let two = good + "," + good
  match parse_spec(base.replace(old="%s", new=two)) {
    Err(errors) =>
      assert_true(
        errors.iter().any(fn(e) { e.message.contains("duplicate as-of id") }),
      )
    Ok(_) => abort("duplicate as-of id accepted")
  }
}

///|
test "as-of requires a state topic" {
  let text = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"x\"},\"spec\":{\"source\":{\"type\":\"file\",\"path\":\"probes.jsonl\"},\"sources\":{\"prices\":{\"type\":\"file\",\"path\":\"prices.jsonl\"}},\"transforms\":[{\"type\":\"as-of\",\"id\":\"p1\",\"table\":\"prices\",\"probe_key\":\"payload.symbol\",\"table_key\":\"payload.symbol\"}],\"topic\":{\"name\":\"t\"},\"sink\":{\"type\":\"stdout\"}}}"
  match parse_spec(text) {
    Err(errors) =>
      assert_true(
        errors
        .iter()
        .any(fn(e) {
          e.message.contains("as-of transforms require a state topic")
        }),
      )
    Ok(_) => abort("as-of without state topic accepted")
  }
}

///|
test "extra topic and group sources are allowed as join inputs" {
  let topic_text = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"x\"},\"spec\":{\"source\":{\"type\":\"file\",\"path\":\"left.jsonl\"},\"sources\":{\"rights\":{\"type\":\"topic\",\"name\":\"t2\"}},\"transforms\":[{\"type\":\"join\",\"right\":\"rights\",\"how\":\"inner\",\"on\":\"true\",\"window_ms\":1000}],\"topic\":{\"name\":\"t\"},\"state\":{\"topic\":\"join-state\"},\"sink\":{\"type\":\"stdout\"}}}"
  match parse_spec(topic_text) {
    Ok(_) => ()
    Err(errors) => abort("topic extra source rejected: \{errors}")
  }
  let group_text = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"x\"},\"spec\":{\"source\":{\"type\":\"file\",\"path\":\"left.jsonl\"},\"sources\":{\"rights\":{\"type\":\"group\",\"name\":\"t2\",\"group\":\"g\"}},\"transforms\":[{\"type\":\"join\",\"right\":\"rights\",\"how\":\"inner\",\"on\":\"true\",\"window_ms\":1000}],\"topic\":{\"name\":\"t\"},\"state\":{\"topic\":\"join-state\"},\"sink\":{\"type\":\"stdout\"}}}"
  match parse_spec(group_text) {
    Ok(spec) =>
      assert_true(
        spec.sources
        .iter()
        .any(fn(pair) {
          let (name, source) = pair
          match source {
            GroupSource(topic, group) =>
              name == "rights" && topic == "t2" && group == "g"
            _ => false
          }
        }),
      )
    Err(errors) => abort("group extra source rejected: \{errors}")
  }
}

///|
test "unknown fields rejected at every level" {
  let text = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"x\",\"bogus\":1},\"spec\":{\"source\":{\"type\":\"file\",\"path\":\"p\",\"extra\":true},\"topic\":{\"name\":\"t\"},\"sink\":{\"type\":\"stdout\"},\"wat\":1},\"top\":2}"
  match parse_spec(text) {
    Err(errors) => {
      let mut saw_meta = false
      let mut saw_source = false
      let mut saw_spec = false
      for e in errors {
        if e.path == "$.metadata.bogus" {
          saw_meta = true
        }
        if e.path == "$.spec.source.extra" {
          saw_source = true
        }
        if e.path == "$.spec.wat" {
          saw_spec = true
        }
      }
      assert_true(saw_meta && saw_source && saw_spec)
    }
    Ok(_) => abort("expected errors")
  }
}

///|
test "missing required sections each produce one error" {
  let text = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\"}"
  match parse_spec(text) {
    Err(errors) => {
      // metadata + spec both missing
      assert_eq(errors.length(), 2)
      assert_eq(errors[0].path, "$.metadata")
      assert_eq(errors[1].path, "$.spec")
    }
    Ok(_) => abort("expected errors")
  }
}

///|
test "non-object document rejected" {
  match parse_spec("[]") {
    Err(errors) => assert_eq(errors[0].code, "bad-type")
    Ok(_) => abort("expected errors")
  }
  match parse_spec("not json") {
    Err(errors) => assert_eq(errors[0].code, "invalid-json")
    Ok(_) => abort("expected errors")
  }
}

///|
test "dns label boundary cases" {
  assert_true(is_dns_label("a"))
  assert_true(is_dns_label("abc-123"))
  assert_false(is_dns_label("-abc"))
  assert_false(is_dns_label("abc-"))
  assert_false(is_dns_label("Abc"))
  assert_false(is_dns_label(""))
  assert_false(
    is_dns_label(
      "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
    ),
  )
}

///|
test "topic name charset pinned" {
  assert_true(valid_topic_name("events.prod_1"))
  assert_false(valid_topic_name("../escape"))
  assert_false(valid_topic_name("Ümlaut"))
  assert_false(valid_topic_name(""))
}

///|
test "an http source takes an optional poll interval" {
  // absent or 0 keeps the one-shot P1 behavior; positive makes a poller
  let one_shot = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"x\"},\"spec\":{\"source\":{\"type\":\"http\",\"url\":\"http://h/p\"},\"transforms\":[],\"topic\":{\"name\":\"t\"},\"sink\":{\"type\":\"stdout\"}}}"
  match parse_spec(one_shot) {
    Ok(spec) => assert_true(spec.source is HttpSource("http://h/p", 0L, [], ""))
    Err(errors) => abort("one-shot http source rejected: \{errors}")
  }
  let polled = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"x\"},\"spec\":{\"source\":{\"type\":\"http\",\"url\":\"http://h/p\",\"interval_ms\":250},\"transforms\":[],\"topic\":{\"name\":\"t\"},\"sink\":{\"type\":\"stdout\"}}}"
  match parse_spec(polled) {
    Ok(spec) =>
      assert_true(spec.source is HttpSource("http://h/p", 250L, [], ""))
    Err(errors) => abort("polled http source rejected: \{errors}")
  }
  // a negative or non-numeric interval is a named rejection, not a clamp
  let negative = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"x\"},\"spec\":{\"source\":{\"type\":\"http\",\"url\":\"http://h/p\",\"interval_ms\":-1},\"transforms\":[],\"topic\":{\"name\":\"t\"},\"sink\":{\"type\":\"stdout\"}}}"
  match parse_spec(negative) {
    Ok(_) => abort("a negative interval should be rejected")
    Err(errors) =>
      assert_true(errors.any(fn(e) { e.path == "$.spec.source.interval_ms" }))
  }
  let textual = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"x\"},\"spec\":{\"source\":{\"type\":\"http\",\"url\":\"http://h/p\",\"interval_ms\":\"soon\"},\"transforms\":[],\"topic\":{\"name\":\"t\"},\"sink\":{\"type\":\"stdout\"}}}"
  match parse_spec(textual) {
    Ok(_) => abort("a non-numeric interval should be rejected")
    Err(errors) =>
      assert_true(errors.any(fn(e) { e.path == "$.spec.source.interval_ms" }))
  }
}

///|
test "a pipeline may declare where its state lives, and only sanely" {
  let base = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"x\"},\"spec\":{\"source\":{\"type\":\"file\",\"path\":\"in.txt\"},\"transforms\":[],\"topic\":{\"name\":\"events\"},\"sink\":{\"type\":\"stdout\"}STATE}}"
  let with_state = ",\"state\":{\"topic\":\"counters\"}"
  // absent: no state, and a stateless spec stays exactly as it was
  match parse_spec(base.replace(old="STATE", new="")) {
    Ok(spec) => assert_true(spec.state is None)
    Err(errors) => abort("a stateless spec was rejected: \{errors}")
  }
  // present: the topic is parsed as written
  match parse_spec(base.replace(old="STATE", new=with_state)) {
    Ok(spec) => {
      assert_true(spec.state is Some("counters"))
      assert_true(spec.state_scope is None)
    }
    Err(errors) => abort("a state topic was rejected: \{errors}")
  }
  // explicit scope: the opt-in for two pipelines sharing state rows
  match
    parse_spec(
      base.replace(
        old="STATE",
        new=",\"state\":{\"topic\":\"counters\",\"scope\":\"shared\"}",
      ),
    ) {
    Ok(spec) => assert_true(spec.state_scope is Some("shared"))
    Err(errors) => abort("a state scope was rejected: \{errors}")
  }
  // a scope must be a valid single token, and must be a string
  match
    parse_spec(
      base.replace(
        old="STATE",
        new=",\"state\":{\"topic\":\"counters\",\"scope\":\"Bad Name\"}",
      ),
    ) {
    Ok(_) => abort("an invalid state scope was accepted")
    Err(errors) =>
      assert_true(errors.any(fn(e) { e.path == "$.spec.state.scope" }))
  }
  match
    parse_spec(
      base.replace(
        old="STATE",
        new=",\"state\":{\"topic\":\"counters\",\"scope\":1}",
      ),
    ) {
    Ok(_) => abort("a non-string state scope was accepted")
    Err(errors) =>
      assert_true(errors.any(fn(e) { e.path == "$.spec.state.scope" }))
  }
  // a state topic equal to the data topic is a ring, not a configuration
  match
    parse_spec(
      base.replace(old="STATE", new=",\"state\":{\"topic\":\"events\"}"),
    ) {
    Ok(_) => abort("the data topic was accepted as the state topic")
    Err(errors) =>
      assert_true(
        errors.any(fn(e) {
          e.path == "$.spec.state.topic" && e.code == "bad-value"
        }),
      )
  }
  // an invalid name, an unknown key and a non-object are each rejected
  match
    parse_spec(
      base.replace(old="STATE", new=",\"state\":{\"topic\":\"Bad Name\"}"),
    ) {
    Ok(_) => abort("an invalid state topic name was accepted")
    Err(errors) =>
      assert_true(errors.any(fn(e) { e.path == "$.spec.state.topic" }))
  }
  match
    parse_spec(
      base.replace(
        old="STATE",
        new=",\"state\":{\"topic\":\"c\",\"retention\":1}",
      ),
    ) {
    Ok(_) => abort("an unknown state key was accepted")
    Err(errors) =>
      assert_true(errors.any(fn(e) { e.path == "$.spec.state.retention" }))
  }
  match parse_spec(base.replace(old="STATE", new=",\"state\":\"counters\"")) {
    Ok(_) => abort("a bare string was accepted as state")
    Err(errors) => assert_true(errors.any(fn(e) { e.path == "$.spec.state" }))
  }
}

///|
/// Request headers are part of the source, and the injection guard is the point
/// of validating them at all: a value with CR or LF would end the header block
/// and let the rest be read as a request of the caller's choosing.
test "http source headers parse, and injection is refused" {
  let doc = fn(headers : String) {
    "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\"," +
    "\"metadata\":{\"name\":\"h\"},\"spec\":{\"source\":{\"type\":\"http\"," +
    "\"url\":\"http://h/p\",\"headers\":" +
    headers +
    "}," +
    "\"topic\":{\"name\":\"t\"},\"transforms\":[],\"sink\":{\"type\":\"stdout\"}}}"
  }
  match parse_spec(doc("{\"Accept-Profile\":\"ia_csc\",\"X-Trace\":\"abc\"}")) {
    Ok(spec) =>
      match spec.source {
        HttpSource(_, _, headers, _) => {
          assert_eq(headers.length(), 2)
          // sorted by name: an object's iteration order must not reach the wire
          assert_eq(headers[0], ("Accept-Profile", "ia_csc"))
          assert_eq(headers[1], ("X-Trace", "abc"))
        }
        _ => abort("expected an http source")
      }
    Err(errors) => abort("headers should have parsed: \{errors}")
  }
  for
    bad in [
      "{\"Accept-Profile\":\"a\\r\\nX-Evil: 1\"}", "{\"Accept-Profile\":\"a\\nb\"}",
      "{\"Bad Name\":\"x\"}", "{\"\":\"x\"}", "{\"X\":1}",
    ] {
    match parse_spec(doc(bad)) {
      Ok(_) => abort("headers \{bad} should have been refused")
      Err(_) => ()
    }
  }
}

///|
/// https needs an explicit trust anchor, refused at VALIDATION time with a
/// message that names the key — measured need: the real feed is https, and the
/// http source's TLS verifies with whatever CA the spec names (no implicit
/// system store, so an empty one can only fail later with an OpenSSL sentence).
test "https source needs a ca, and carries it" {
  let doc = fn(source : String) {
    "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\"," +
    "\"metadata\":{\"name\":\"h\"},\"spec\":{\"source\":" +
    source +
    "," +
    "\"topic\":{\"name\":\"t\"},\"transforms\":[],\"sink\":{\"type\":\"stdout\"}}}"
  }
  match
    parse_spec(
      doc("{\"type\":\"http\",\"url\":\"https://h/p\",\"ca\":\"/tmp/ca.pem\"}"),
    ) {
    Ok(spec) =>
      match spec.source {
        HttpSource(url, _, _, ca) => {
          assert_eq(url, "https://h/p")
          assert_eq(ca, "/tmp/ca.pem")
        }
        _ => abort("expected an http source")
      }
    Err(errors) => abort("https with a ca should have parsed: \{errors}")
  }
  match parse_spec(doc("{\"type\":\"http\",\"url\":\"https://h/p\"}")) {
    Ok(_) => abort("https without a ca must be refused")
    Err(errors) => {
      let text = "\{errors}"
      assert_true(text.contains("https sources need ca"))
    }
  }
  // a plain-http source still parses with no ca at all
  match parse_spec(doc("{\"type\":\"http\",\"url\":\"http://h/p\"}")) {
    Ok(_) => ()
    Err(errors) => abort("http without ca should parse: \{errors}")
  }
}

///|
/// The http SINK is the alert path: a real webhook is https and authenticates
/// with a header, so the sink gets the same headers/ca treatment as the source —
/// and the same refusal when https has no trust anchor.
test "https sink needs a ca, and carries headers" {
  let doc = fn(sink : String) {
    "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\"," +
    "\"metadata\":{\"name\":\"s\"},\"spec\":{\"source\":{\"type\":\"stdin\"}," +
    "\"topic\":{\"name\":\"t\"},\"transforms\":[],\"sink\":" +
    sink +
    "}}"
  }
  match
    parse_spec(
      doc(
        "{\"type\":\"http\",\"url\":\"https://hook.example/x\"," +
        "\"headers\":{\"Authorization\":\"Bearer t\"},\"ca\":\"/etc/ca.pem\"}",
      ),
    ) {
    Ok(spec) =>
      match spec.sink {
        HttpSink(url, headers, ca, _, _) => {
          assert_eq(url, "https://hook.example/x")
          assert_eq(ca, "/etc/ca.pem")
          assert_eq(headers.length(), 1)
          assert_eq(headers[0], ("Authorization", "Bearer t"))
        }
        _ => abort("expected an http sink")
      }
    Err(errors) => abort("https sink with a ca should have parsed: \{errors}")
  }
  match
    parse_spec(doc("{\"type\":\"http\",\"url\":\"https://hook.example/x\"}")) {
    Ok(_) => abort("an https sink without a ca must be refused")
    Err(errors) => assert_true("\{errors}".contains("https sinks need ca"))
  }
  // http sinks are unchanged: no ca required
  match
    parse_spec(doc("{\"type\":\"http\",\"url\":\"http://hook.example/x\"}")) {
    Ok(_) => ()
    Err(errors) => abort("a plain http sink should parse: \{errors}")
  }
  // a sink header carrying a newline is refused like a source header
  match
    parse_spec(
      doc(
        "{\"type\":\"http\",\"url\":\"http://h/x\"," +
        "\"headers\":{\"X\":\"a\\r\\nb\"}}",
      ),
    ) {
    Ok(_) => abort("a CR/LF sink header must be refused")
    Err(_) => ()
  }
}

///|
test "http sink breaker settings travel together and must be positive" {
  let doc = fn(sink : String) {
    "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\"," +
    "\"metadata\":{\"name\":\"s\"},\"spec\":{\"source\":{\"type\":\"stdin\"}," +
    "\"topic\":{\"name\":\"t\"},\"transforms\":[],\"sink\":" +
    sink +
    "}}"
  }
  match
    parse_spec(
      doc(
        "{\"type\":\"http\",\"url\":\"http://h/x\"," +
        "\"breaker_failures\":2,\"breaker_cooldown_ms\":3000}",
      ),
    ) {
    Ok(spec) =>
      match spec.sink {
        HttpSink(_, _, _, failures, cooldown) => {
          assert_eq(failures, 2)
          assert_eq(cooldown, 3000)
        }
        _ => abort("expected an http sink with a breaker")
      }
    Err(errors) => abort("a complete breaker should parse: \{errors}")
  }
  match
    parse_spec(
      doc("{\"type\":\"http\",\"url\":\"http://h/x\",\"breaker_failures\":2}"),
    ) {
    Ok(_) => abort("half a breaker configuration must be refused")
    Err(errors) =>
      assert_true(
        "\{errors}".contains(
          "breaker_failures and breaker_cooldown_ms must be set together",
        ),
      )
  }
  match
    parse_spec(
      doc(
        "{\"type\":\"http\",\"url\":\"http://h/x\"," +
        "\"breaker_failures\":0,\"breaker_cooldown_ms\":1000}",
      ),
    ) {
    Ok(_) => abort("a zero failure threshold must be refused")
    Err(errors) =>
      assert_true(
        "\{errors}".contains("breaker_failures must be a positive integer"),
      )
  }
}

///|
/// A topic source that starts from the beginning, feeding a sink with an
/// EXTERNAL side effect, re-delivers everything on every restart — a run commits
/// no progress (see TopicSource). The platform can see it, so it says it.
test "replay_warnings: a replay into an external side effect is named" {
  let spec = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"alerts\"},\"spec\":{\"source\":{\"type\":\"topic\",\"name\":\"decisions\",\"from\":\"beginning\"},\"transforms\":[],\"topic\":{\"name\":\"decisions\"},\"sink\":{\"type\":\"http\",\"url\":\"http://example.invalid/hook\"}}}"
  match parse_spec(spec) {
    Ok(parsed) => {
      let warnings = replay_warnings(parsed)
      assert_eq(warnings.length(), 1)
      assert_true(warnings[0].contains("EVERY restart"))
      assert_true(warnings[0].contains("HTTP sink"))
    }
    Err(errors) => abort("spec rejected: \{errors}")
  }
}

///|
/// The two ways to NOT have that trap: start at the end, or keep the effect
/// inside the platform. Both must be silent, or the warning becomes noise and
/// operators learn to ignore it.
test "replay_warnings: from the end, or a non-external sink, says nothing" {
  let at_end = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"alerts\"},\"spec\":{\"source\":{\"type\":\"topic\",\"name\":\"decisions\",\"from\":\"end\"},\"transforms\":[],\"topic\":{\"name\":\"decisions\"},\"sink\":{\"type\":\"http\",\"url\":\"http://example.invalid/hook\"}}}"
  match parse_spec(at_end) {
    Ok(parsed) => assert_eq(replay_warnings(parsed).length(), 0)
    Err(errors) => abort("spec rejected: \{errors}")
  }
  let internal = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"relay\"},\"spec\":{\"source\":{\"type\":\"topic\",\"name\":\"decisions\",\"from\":\"beginning\"},\"transforms\":[],\"topic\":{\"name\":\"decisions\"},\"sink\":{\"type\":\"stdout\"}}}"
  match parse_spec(internal) {
    Ok(parsed) => assert_eq(replay_warnings(parsed).length(), 0)
    Err(errors) => abort("spec rejected: \{errors}")
  }
  // an explicit offset replays too, and it is the same trap for the same reason
  let from_offset = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"alerts\"},\"spec\":{\"source\":{\"type\":\"topic\",\"name\":\"decisions\",\"from\":5},\"transforms\":[],\"topic\":{\"name\":\"decisions\"},\"sink\":{\"type\":\"mqtt\",\"url\":\"mqtt://broker/t\"}}}"
  match parse_spec(from_offset) {
    Ok(parsed) => assert_eq(replay_warnings(parsed).length(), 1)
    Err(errors) => abort("spec rejected: \{errors}")
  }
}

///|
/// One template plus a list of points becomes a task set (P1-1). The JSON body's
/// own braces stay literal — decision 66's rule, reused: only `{identifier}` is a
/// placeholder.
test "expand_points: a template and a fleet become a task set" {
  let text = "{\"template\":{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"{name}\"},\"spec\":{\"source\":{\"type\":\"http\",\"url\":\"https://x/pgrest?node_name=eq.{point}\",\"interval_ms\":20000,\"headers\":{\"Accept-Profile\":\"ia_csc\"}},\"topic\":{\"name\":\"{name}-polls\"},\"transforms\":[],\"sink\":{\"type\":\"callout\",\"mode\":\"live\",\"method\":\"POST\",\"url\":\"https://hook/{point}\",\"body\":\"{\\\"point\\\":\\\"{point}\\\"}\"}}},\"points\":[{ \"name\":\"inlet-cod\",\"point\":\"CN_进水COD\",\"target\":\"worker-a\",\"restart\":\"on-failure\"},{\"name\":\"outlet-nh3\",\"point\":\"CN_出水氨氮\"}]}"
  match expand_points(text) {
    Ok(set) => {
      let json = @json.parse(set[0:set.length()]) catch {
        e => abort("expanded set is not JSON: \{e}")
      }
      let root = match json {
        Object(o) => o
        _ => abort("expanded set is not an object")
      }
      let pipelines = match root.get("pipelines") {
        Some(Array(items)) => items
        _ => abort("no pipelines array")
      }
      assert_eq(pipelines.length(), 2)
      // Read the CONTENT back out of the TREE, not out of the serialized text:
      // JSON escapes non-ASCII, so a `contains` on the document would be testing
      // the serializer's escaping rather than the substitution (measured: exactly
      // how this assertion first failed).
      let first = match pipelines[0] {
        Object(p) => p
        _ => abort("a pipeline is not an object")
      }
      // a task is {pipeline, spec, target, restart} and that `spec` is the whole
      // Pipeline document, so the content lives one level deeper than it looks
      let doc = match first.get("spec") {
        Some(Object(x)) => x
        _ => abort("no spec document")
      }
      let spec = match doc.get("spec") {
        Some(Object(x)) => x
        _ => abort("no spec body")
      }
      let source = match spec.get("source") {
        Some(Object(x)) => x
        _ => abort("no source")
      }
      assert_eq(
        match source.get("url") {
          Some(String(u)) => u
          _ => ""
        },
        "https://x/pgrest?node_name=eq.CN_\u8fdb\u6c34COD",
      )
      // the JSON body's own braces survived as LITERALS, and only `{point}` was
      // replaced inside it
      let sink = match spec.get("sink") {
        Some(Object(x)) => x
        _ => abort("no sink")
      }
      assert_eq(
        match sink.get("body") {
          Some(String(b)) => b
          _ => ""
        },
        "{" + "\"point\":\"CN_\u8fdb\u6c34COD\"}",
      )
      assert_eq(
        match spec.get("topic") {
          Some(Object(t)) =>
            match t.get("name") {
              Some(String(n)) => n
              _ => ""
            }
          _ => ""
        },
        "inlet-cod-polls",
      )
      // the task-level fields ride along, and only where they were given
      assert_true(set.contains("\"pipeline\":\"inlet-cod\""))
      assert_true(set.contains("\"target\":\"worker-a\""))
      assert_true(set.contains("\"restart\":\"on-failure\""))
      assert_true(set.contains("\"topic\":{\"name\":\"outlet-nh3-polls\"}"))
    }
    Err(errors) => abort("a valid fleet was refused: \{errors}")
  }
}

///|
/// Three refusals, each one a mistake that would otherwise reach the cluster:
/// two points wanting one task name (names identify runs), a placeholder nothing
/// supplies (a typo), and a point with no name at all.
test "expand_points: duplicate names, unknown placeholders and nameless points are refused" {
  let base = "\"template\":{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"{name}\"},\"spec\":{\"source\":{\"type\":\"stdout\"}}}"
  match
    expand_points(
      "{" +
      base +
      ",\"points\":[{ \"name\":\"a\",\"point\":\"p\"},{\"name\":\"a\",\"point\":\"q\"}]}",
    ) {
    Ok(_) => abort("a duplicate task name was accepted")
    Err(errors) => assert_eq(errors[0].code, "duplicate")
  }
  match
    expand_points(
      "{\"template\":{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"{name}\",\"x\":\"{ponit}\"},\"spec\":{\"source\":{\"type\":\"stdout\"}}},\"points\":[{ \"name\":\"a\",\"point\":\"p\"}]}",
    ) {
    Ok(_) => abort("an unknown placeholder was accepted")
    Err(errors) => assert_eq(errors[0].code, "unknown-placeholder")
  }
  match expand_points("{" + base + ",\"points\":[{ \"point\":\"p\"}]}") {
    Ok(_) => abort("a point with no task name was accepted")
    Err(errors) => assert_eq(errors[0].code, "missing")
  }
}

///|
test "join requires a state topic" {
  let text = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"x\"},\"spec\":{\"source\":{\"type\":\"file\",\"path\":\"left.jsonl\"},\"sources\":{\"rights\":{\"type\":\"file\",\"path\":\"right.jsonl\"}},\"transforms\":[{\"type\":\"join\",\"right\":\"rights\",\"how\":\"inner\",\"on\":\"true\",\"window_ms\":1000}],\"topic\":{\"name\":\"t\"},\"sink\":{\"type\":\"stdout\"}}}"
  match parse_spec(text) {
    Err(errors) =>
      assert_true(
        errors
        .iter()
        .any(fn(e) {
          e.path == "$.spec.state" &&
          e.message.contains("join transforms require a state topic")
        }),
      )
    Ok(_) => abort("join without state topic accepted")
  }
}

///|
test "mbel-record on_error=dead_letter requires and validates dead_letter.topic" {
  let base = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"x\"},\"spec\":{\"source\":{\"type\":\"file\",\"path\":\"in.jsonl\"},\"topic\":{\"name\":\"t\"},\"state\":{\"topic\":\"st\"},\"transforms\":[{\"type\":\"mbel-record\",\"filter\":\"payload.ok\",\"on_error\":\"dead_letter\"}],\"dead_letter\":{\"topic\":\"t.dlq\"},\"sink\":{\"type\":\"stdout\"}}}"
  match parse_spec(base) {
    Ok(spec) => {
      assert_eq(spec.dead_letter, Some("t.dlq"))
      match spec.transforms[0] {
        RecordTransform(r) => assert_eq(r.on_error, "dead_letter")
        _ => abort("expected RecordTransform")
      }
    }
    Err(errors) => abort("dead-letter spec rejected: \{errors}")
  }
  let missing = base.replace(
    old=",\"dead_letter\":{\"topic\":\"t.dlq\"}",
    new="",
  )
  match parse_spec(missing) {
    Err(errors) =>
      assert_true(
        errors
        .iter()
        .any(fn(e) { e.message.contains("requires spec.dead_letter.topic") }),
      )
    Ok(_) => abort("dead_letter without a topic accepted")
  }
  let same_state = base.replace(old="t.dlq", new="st")
  match parse_spec(same_state) {
    Err(errors) =>
      assert_true(
        errors
        .iter()
        .any(fn(e) { e.message.contains("must differ from the state topic") }),
      )
    Ok(_) => abort("dead-letter topic equal to state topic accepted")
  }
  let bad_on_error = base.replace(old="dead_letter", new="drop")
  match parse_spec(bad_on_error) {
    Err(errors) =>
      assert_true(errors.iter().any(fn(e) { e.code == "bad-value" }))
    Ok(_) => abort("unknown on_error value accepted")
  }
  let expr_on_error = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"x\"},\"spec\":{\"source\":{\"type\":\"file\",\"path\":\"in.jsonl\"},\"topic\":{\"name\":\"t\"},\"transforms\":[{\"type\":\"expr\",\"expr\":\"upper(value)\",\"on_error\":\"dead_letter\"}],\"sink\":{\"type\":\"stdout\"}}}"
  match parse_spec(expr_on_error) {
    Err(errors) =>
      assert_true(
        errors
        .iter()
        .any(fn(e) {
          e.message.contains("on_error is only supported on mbel-record")
        }),
      )
    Ok(_) => abort("on_error accepted on expr")
  }
}

///|
test "multiple sinks parse and fanout, both sink and sinks are rejected" {
  let text = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"x\"},\"spec\":{\"source\":{\"type\":\"file\",\"path\":\"in.jsonl\"},\"topic\":{\"name\":\"t\"},\"transforms\":[],\"sinks\":[{\"type\":\"stdout\"},{\"type\":\"topic\",\"name\":\"t.out\"}]}}"
  match parse_spec(text) {
    Ok(spec) => {
      assert_eq(spec.sinks.length(), 2)
      assert_true(spec.sink is StdoutSink)
      match spec.sinks[1] {
        TopicSink(name) => assert_eq(name, "t.out")
        _ => abort("second sink is not topic")
      }
    }
    Err(errors) => abort("multi-sink spec rejected: \{errors}")
  }
  let both = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"x\"},\"spec\":{\"source\":{\"type\":\"file\",\"path\":\"in.jsonl\"},\"topic\":{\"name\":\"t\"},\"transforms\":[],\"sink\":{\"type\":\"stdout\"},\"sinks\":[{\"type\":\"stdout\"}]}}"
  match parse_spec(both) {
    Err(errors) =>
      assert_true(
        errors.iter().any(fn(e) { e.message.contains("either sink or sinks") }),
      )
    Ok(_) => abort("both sink and sinks accepted")
  }
}

///|
test "cursor: http source parses field mode with placeholder" {
  let text = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"cursor-http\"},\"spec\":{\"source\":{\"type\":\"http\",\"url\":\"http://127.0.0.1/rows?since={cursor}\",\"cursor\":{\"field\":\"updated_at\",\"initial\":\"2026-01-01\"}},\"topic\":{\"name\":\"events\"},\"transforms\":[],\"sink\":{\"type\":\"stdout\"}}}"
  match parse_spec(text) {
    Ok(spec) => {
      assert_eq(spec.cursors.length(), 1)
      let (name, cursor) = spec.cursors[0]
      assert_eq(name, "source")
      assert_eq(cursor.mode, "field")
      assert_eq(cursor.field, "updated_at")
      assert_eq(cursor.initial, "2026-01-01")
    }
    Err(errors) => abort("valid http cursor spec rejected: \{errors}")
  }
}

///|
test "cursor: http placeholder without cursor rule is refused" {
  let text = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"cursor-http-bad\"},\"spec\":{\"source\":{\"type\":\"http\",\"url\":\"http://127.0.0.1/rows?since={cursor}\"},\"topic\":{\"name\":\"events\"},\"transforms\":[],\"sink\":{\"type\":\"stdout\"}}}"
  match parse_spec(text) {
    Ok(_) => abort("placeholder without cursor rule was accepted")
    Err(errors) => {
      let mut found = false
      for e in errors {
        if e.code == "missing-field" && e.path.has_suffix(".cursor") {
          found = true
        }
      }
      assert_true(found)
    }
  }
}

///|
test "cursor: http cursor needs a placeholder and a known mode" {
  let no_placeholder = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"cursor-http-np\"},\"spec\":{\"source\":{\"type\":\"http\",\"url\":\"http://127.0.0.1/rows\",\"cursor\":{\"field\":\"updated_at\"}},\"topic\":{\"name\":\"events\"},\"transforms\":[],\"sink\":{\"type\":\"stdout\"}}}"
  match parse_spec(no_placeholder) {
    Ok(_) => abort("cursor config without placeholder was accepted")
    Err(_) => ()
  }
  let bad_mode = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"cursor-http-mode\"},\"spec\":{\"source\":{\"type\":\"http\",\"url\":\"http://127.0.0.1/rows?since={cursor}\",\"cursor\":{\"mode\":\"offset\",\"field\":\"updated_at\"}},\"topic\":{\"name\":\"events\"},\"transforms\":[],\"sink\":{\"type\":\"stdout\"}}}"
  match parse_spec(bad_mode) {
    Ok(_) => abort("bad http cursor mode was accepted")
    Err(_) => ()
  }
}

///|
test "cursor: file offset cursor parses and defaults to refuse on rotation" {
  let text = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"cursor-file\"},\"spec\":{\"source\":{\"type\":\"file\",\"path\":\"events.jsonl\",\"cursor\":{\"mode\":\"offset\"}},\"topic\":{\"name\":\"events\"},\"transforms\":[],\"sink\":{\"type\":\"stdout\"}}}"
  match parse_spec(text) {
    Ok(spec) => {
      let (_, cursor) = spec.cursors[0]
      assert_eq(cursor.mode, "offset")
      assert_eq(cursor.on_rotate, "refuse")
    }
    Err(errors) => abort("valid file cursor spec rejected: \{errors}")
  }
  let bad_rotate = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"cursor-file-bad\"},\"spec\":{\"source\":{\"type\":\"file\",\"path\":\"events.jsonl\",\"cursor\":{\"mode\":\"offset\",\"on_rotate\":\"skip\"}},\"topic\":{\"name\":\"events\"},\"transforms\":[],\"sink\":{\"type\":\"stdout\"}}}"
  match parse_spec(bad_rotate) {
    Ok(_) => abort("bad on_rotate was accepted")
    Err(_) => ()
  }
}

///|
test "cursor: unsupported source types are refused by name" {
  let text = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"cursor-stdin\"},\"spec\":{\"source\":{\"type\":\"stdin\",\"cursor\":{\"mode\":\"offset\"}},\"topic\":{\"name\":\"events\"},\"transforms\":[],\"sink\":{\"type\":\"stdout\"}}}"
  match parse_spec(text) {
    Ok(_) => abort("cursor on stdin was accepted")
    Err(_) => ()
  }
}

///|
test "http_api source parses POST, token auth, JSON items and pagination" {
  let body = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"api\"},\"spec\":{\"source\":{\"type\":\"http_api\",\"url\":\"http://127.0.0.1:1/api\",\"method\":\"POST\",\"headers\":{\"Accept\":\"application/json\"},\"body\":\"{\\\"page\\\":{page}}\",\"auth\":{\"token_url\":\"http://127.0.0.1:1/token\",\"method\":\"POST\",\"body\":\"grant_type=client_credentials\",\"token_field\":\"access_token\",\"expires_in_field\":\"expires_in\",\"refresh_before_ms\":1000},\"response\":{\"format\":\"json\",\"items\":\"data.items\",\"key\":\"id\"},\"pagination\":{\"mode\":\"page\",\"start\":1,\"size\":2,\"max_pages\":9},\"min_request_interval_ms\":100},\"topic\":{\"name\":\"api-in\"},\"transforms\":[],\"sink\":{\"type\":\"stdout\"}}}"
  match parse_spec(body) {
    Ok(spec) =>
      match spec.source {
        HttpApiSource(api) => {
          assert_eq(api.url, "http://127.0.0.1:1/api")
          assert_eq(api.method, "POST")
          assert_eq(api.body, "{\"page\":{page}}")
          assert_eq(api.response.format, "json")
          assert_eq(api.response.items_path, "data.items")
          assert_eq(api.response.key_path, "id")
          assert_eq(api.response.array_fields, [])
          assert_eq(api.response.array_number_fields, [])
          assert_eq(api.pagination.mode, "page")
          assert_eq(api.pagination.start, 1L)
          assert_eq(api.pagination.size, 2L)
          assert_eq(api.pagination.max_pages, 9L)
          assert_eq(api.min_request_interval_ms, 100L)
          match api.auth {
            Some(auth) => {
              assert_eq(auth.token_url, "http://127.0.0.1:1/token")
              assert_eq(auth.token_field, "access_token")
              assert_eq(auth.header, "Authorization")
              assert_eq(auth.prefix, "Bearer ")
              assert_eq(auth.refresh_before_ms, 1000L)
            }
            None => abort("http_api auth did not parse")
          }
        }
        _ => abort("expected an http_api source")
      }
    Err(errors) => abort("valid http_api source rejected: \{errors}")
  }
}

///|
test "http_api response array_fields declare positional fields and numeric coercion" {
  let body = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"api-fields\"},\"spec\":{\"source\":{\"type\":\"http_api\",\"url\":\"http://127.0.0.1:1/api\",\"response\":{\"items\":\"data.sz002164.qfqday\",\"key\":\"date\",\"array_fields\":[\"date\",\"open\",\"close\",\"high\",\"low\",\"volume\"],\"array_number_fields\":[\"open\",\"close\",\"high\",\"low\",\"volume\"]}},\"topic\":{\"name\":\"api-fields-in\"},\"transforms\":[],\"sink\":{\"type\":\"stdout\"}}}"
  match parse_spec(body) {
    Ok(spec) =>
      match spec.source {
        HttpApiSource(api) => {
          assert_eq(api.response.items_path, "data.sz002164.qfqday")
          assert_eq(api.response.key_path, "date")
          assert_eq(api.response.array_fields, [
            "date", "open", "close", "high", "low", "volume",
          ])
          assert_eq(api.response.array_number_fields, [
            "open", "close", "high", "low", "volume",
          ])
        }
        _ => abort("expected an http_api source")
      }
    Err(errors) => abort("valid array_fields response rejected: \{errors}")
  }
}

///|
test "http_api response array_fields reject ambiguous or malformed mappings" {
  let template = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"api-bad-fields\"},\"spec\":{\"source\":{\"type\":\"http_api\",\"url\":\"http://127.0.0.1:1/api\",\"response\":RESP},\"topic\":{\"name\":\"api-bad-fields-in\"},\"transforms\":[],\"sink\":{\"type\":\"stdout\"}}}"
  let bad : Array[String] = [
    "{\"array_fields\":[]}", "{\"array_fields\":\"date\"}", "{\"array_fields\":[\"date\",\"date\"]}",
    "{\"array_fields\":[\"\"]}", "{\"array_fields\":[1]}", "{\"array_number_fields\":[\"open\"]}",
    "{\"array_number_fields\":\"open\"}", "{\"array_number_fields\":[\"\"]}", "{\"array_fields\":[\"open\"],\"array_number_fields\":[\"close\"]}",
    "{\"array_fields\":[\"open\"],\"array_number_fields\":[\"open\",\"open\"]}",
    "{\"array_fields\":[\"open\"],\"array_number_fields\":\"open\"}", "{\"format\":\"lines\",\"array_fields\":[\"open\"]}",
    "{\"format\":\"lines\",\"array_fields\":[\"open\"],\"array_number_fields\":[\"open\"]}",
    "{\"unknown_field\":[\"open\"]}",
  ]
  for response in bad {
    let spec = template.replace(old="RESP", new=response)
    match parse_spec(spec) {
      Ok(_) => abort("invalid response mapping was accepted: \{response}")
      Err(_) => ()
    }
  }
}

///|
test "http_api refuses invalid methods, unbounded page traversal and old http-only fields" {
  let template = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"api\"},\"spec\":{\"source\":SOURCE,\"topic\":{\"name\":\"api-in\"},\"transforms\":[],\"sink\":{\"type\":\"stdout\"}}}"
  let bad_method = template.replace(
    old="SOURCE",
    new="{\"type\":\"http_api\",\"url\":\"http://127.0.0.1:1/api\",\"method\":\"PUT\"}",
  )
  assert_true(parse_spec(bad_method) is Err(_))
  let cursor_without_next = template.replace(
    old="SOURCE",
    new="{\"type\":\"http_api\",\"url\":\"http://127.0.0.1:1/api\",\"pagination\":{\"mode\":\"cursor\"}}",
  )
  assert_true(parse_spec(cursor_without_next) is Err(_))
  let page_without_size = template.replace(
    old="SOURCE",
    new="{\"type\":\"http_api\",\"url\":\"http://127.0.0.1:1/api\",\"pagination\":{\"mode\":\"page\"}}",
  )
  assert_true(parse_spec(page_without_size) is Err(_))
  let api_field_on_http = template.replace(
    old="SOURCE",
    new="{\"type\":\"http\",\"url\":\"http://127.0.0.1:1/api\",\"method\":\"POST\"}",
  )
  assert_true(parse_spec(api_field_on_http) is Err(_))
}

///|
test "file sink parses a path and other sinks reject path" {
  let template = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"fs\"},\"spec\":{\"source\":{\"type\":\"file\",\"path\":\"/tmp/in\"},\"topic\":{\"name\":\"t\"},\"transforms\":[],\"sink\":SINK}}"
  let good = template.replace(
    old="SINK",
    new="{\"type\":\"file\",\"path\":\"/tmp/out/result.jsonl\"}",
  )
  match parse_spec(good) {
    Ok(spec) =>
      match spec.sink {
        FileSink(path) => assert_eq(path, "/tmp/out/result.jsonl")
        _ => abort("expected a file sink")
      }
    Err(errors) => abort("file sink should have parsed: \{errors}")
  }
  assert_true(
    parse_spec(template.replace(old="SINK", new="{\"type\":\"file\"}"))
    is Err(_),
  )
  assert_true(
    parse_spec(
      template.replace(old="SINK", new="{\"type\":\"file\",\"path\":\"\"}"),
    )
    is Err(_),
  )
  assert_true(
    parse_spec(
      template.replace(
        old="SINK",
        new="{\"type\":\"stdout\",\"path\":\"/tmp/out\"}",
      ),
    )
    is Err(_),
  )
}

///|
test "builtin transform parses operator id and config" {
  let text = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"x\"},\"spec\":{\"source\":{\"type\":\"file\",\"path\":\"in.txt\"},\"transforms\":[{\"type\":\"builtin\",\"operator\":\"std.upper@1.0.0\",\"config\":{\"mode\":\"x\"}}],\"topic\":{\"name\":\"t\"},\"sink\":{\"type\":\"stdout\"}}}"
  match parse_spec(text) {
    Ok(spec) => {
      assert_eq(spec.transforms.length(), 1)
      assert_true(
        spec.transforms[0]
        is BuiltinTransform("std.upper@1.0.0", "{\"mode\":\"x\"}"),
      )
    }
    Err(errors) => abort("builtin transform rejected: \{errors}")
  }
  // config is optional and defaults to an empty object
  let no_config = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"x\"},\"spec\":{\"source\":{\"type\":\"file\",\"path\":\"in.txt\"},\"transforms\":[{\"type\":\"builtin\",\"operator\":\"std.upper\"}],\"topic\":{\"name\":\"t\"},\"sink\":{\"type\":\"stdout\"}}}"
  match parse_spec(no_config) {
    Ok(spec) =>
      assert_true(spec.transforms[0] is BuiltinTransform("std.upper", "{}"))
    Err(errors) => abort("builtin without config rejected: \{errors}")
  }
}

///|
test "builtin transform refuses a missing id, a non-string id and a non-object config" {
  let head = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"x\"},\"spec\":{\"source\":{\"type\":\"file\",\"path\":\"in.txt\"},\"transforms\":["
  let tail = "],\"topic\":{\"name\":\"t\"},\"sink\":{\"type\":\"stdout\"}}}"
  let cases : Array[(String, String, String)] = [
    ("{\"type\":\"builtin\"}", "missing-field", "$.spec.transforms[0].operator"),
    (
      "{\"type\":\"builtin\",\"operator\":\"\"}", "bad-value", "$.spec.transforms[0].operator",
    ),
    (
      "{\"type\":\"builtin\",\"operator\":42}", "missing-field", "$.spec.transforms[0].operator",
    ),
    (
      "{\"type\":\"builtin\",\"operator\":\"std.upper\",\"config\":[]}", "bad-type",
      "$.spec.transforms[0].config",
    ),
    (
      "{\"type\":\"builtin\",\"operator\":\"std.upper\",\"mystery\":1}", "unknown-field",
      "$.spec.transforms[0].mystery",
    ),
  ]
  for c in cases {
    let text = head + c.0 + tail
    match parse_spec(text) {
      Err(errors) => {
        assert_eq(errors[0].code, c.1)
        assert_eq(errors[0].path, c.2)
      }
      Ok(_) => abort("invalid builtin transform accepted: \{c.0}")
    }
  }
}

// ---- Result Bus (R1): result-event transform and result-projection sink ----

///|
fn result_pipeline_doc(
  transforms : String,
  sink : String,
  topic : String,
  state : String,
) -> String {
  let st = if state.length() > 0 {
    ",\"state\":{\"topic\":\"" + state + "\"}"
  } else {
    ""
  }
  "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"nf-factors\"},\"spec\":{\"source\":{\"type\":\"file\",\"path\":\"in.jsonl\"},\"transforms\":" +
  transforms +
  ",\"topic\":{\"name\":\"" +
  topic +
  "\"},\"sink\":" +
  sink +
  st +
  "}}"
}

///|
const RESULT_EVENT_TRANSFORM : String = "{\"type\":\"result-event\",\"env\":\"prod\",\"tenant\":\"stock\",\"pipeline\":\"nf-factors-std\",\"rule_id\":\"bias5\",\"rule_version\":\"sha1:1a2b3c4d5e6f\",\"config_version\":\"sha1:1a2b3c4d5e6f\",\"kind\":\"alert\",\"severity\":\"warning\",\"event_type\":\"bias5.threshold\",\"title\":\"bias5 触发阈值\",\"alert_id_field\":\"alertId\",\"entity_field\":\"symbol\",\"entity_type\":\"stock\",\"status_field\":\"status\",\"key_field\":\"symbol\",\"notify\":true,\"notify_reason\":\"bias5-alert\",\"labels\":{\"market\":\"cn\"},\"event_time_field\":\"lastAt\",\"event_time_format\":\"iso8601\"}"

///|
const RESULT_PROJECTION_SINK : String = "{\"type\":\"result-projection\",\"url\":\"mqtt://127.0.0.1:1884/moonflux/v1/results/prod/stock/nf-factors-std?qos=1&retain=0\",\"env\":\"prod\",\"tenant\":\"stock\",\"pipeline\":\"nf-factors-std\",\"policy\":{\"include\":[{\"name\":\"alerts\",\"match\":{\"kind\":[\"alert\"],\"status\":[\"FIRING\",\"RESOLVED\"]}}],\"default\":false},\"ledger_topic\":\"nf.results.projection\"}"

///|
test "result-event transform parses into ResultEventTransform" {
  let text = result_pipeline_doc(
    "[" + RESULT_EVENT_TRANSFORM + "]",
    "{\"type\":\"stdout\"}",
    "nf.results",
    "",
  )
  match parse_spec(text) {
    Ok(spec) => {
      assert_eq(spec.transforms.length(), 1)
      match spec.transforms[0] {
        ResultEventTransform(cfg) => {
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
        _ => abort("expected ResultEventTransform")
      }
    }
    Err(errors) => abort("valid result-event transform rejected: \{errors}")
  }
}

///|
test "result-event transform rejects unknown mapping keys and bad values" {
  let sink = "{\"type\":\"stdout\"}"
  // unknown key in the transform (strict key set)
  let unknown = RESULT_EVENT_TRANSFORM.replace(
    old=",\"notify\":true",
    new=",\"notify\":true,\"mystery\":1",
  )
  match
    parse_spec(result_pipeline_doc("[" + unknown + "]", sink, "nf.results", "")) {
    Err(errors) => {
      assert_eq(errors[0].path, "$.spec.transforms[0].mystery")
      assert_eq(errors[0].code, "unknown-field")
    }
    Ok(_) => abort("unknown result-event key accepted")
  }
  // labels must map to strings
  let bad_labels = RESULT_EVENT_TRANSFORM.replace(
    old="\"labels\":{\"market\":\"cn\"}",
    new="\"labels\":{\"market\":1}",
  )
  match
    parse_spec(
      result_pipeline_doc("[" + bad_labels + "]", sink, "nf.results", ""),
    ) {
    Err(errors) => {
      assert_eq(errors[0].path, "$.spec.transforms[0].labels.market")
      assert_eq(errors[0].code, "bad-type")
    }
    Ok(_) => abort("non-string result-event label accepted")
  }
  // notify must be a boolean
  let bad_notify = RESULT_EVENT_TRANSFORM.replace(
    old="\"notify\":true",
    new="\"notify\":\"yes\"",
  )
  match
    parse_spec(
      result_pipeline_doc("[" + bad_notify + "]", sink, "nf.results", ""),
    ) {
    Err(errors) => {
      assert_eq(errors[0].path, "$.spec.transforms[0].notify")
      assert_eq(errors[0].code, "bad-type")
    }
    Ok(_) => abort("string result-event notify accepted")
  }
  // event_time_format is a closed enum
  let bad_time_format = RESULT_EVENT_TRANSFORM.replace(
    old="\"event_time_format\":\"iso8601\"",
    new="\"event_time_format\":\"unix\"",
  )
  match
    parse_spec(
      result_pipeline_doc("[" + bad_time_format + "]", sink, "nf.results", ""),
    ) {
    Err(errors) => {
      assert_eq(errors[0].path, "$.spec.transforms[0].event_time_format")
      assert_eq(errors[0].code, "bad-value")
    }
    Ok(_) => abort("bad event_time_format accepted")
  }
  // required identity segment
  let no_env = RESULT_EVENT_TRANSFORM.replace(old="\"env\":\"prod\",", new="")
  match
    parse_spec(result_pipeline_doc("[" + no_env + "]", sink, "nf.results", "")) {
    Err(errors) => {
      assert_eq(errors[0].path, "$.spec.transforms[0].env")
      assert_eq(errors[0].code, "missing-field")
    }
    Ok(_) => abort("result-event without env accepted")
  }
  // unknown transform types list result-event as supported
  match
    parse_spec(
      result_pipeline_doc("[{\"type\":\"bogus\"}]", sink, "nf.results", ""),
    ) {
    Err(errors) => assert_true(errors[0].message.contains("result-event"))
    Ok(_) => abort("unknown transform type accepted")
  }
}

///|
test "result-projection sink parses with policy and validates the URL" {
  let text = result_pipeline_doc(
    "[]",
    RESULT_PROJECTION_SINK,
    "nf.results",
    "nf.state",
  )
  match parse_spec(text) {
    Ok(spec) =>
      match spec.sink {
        ResultProjection(projection) => {
          assert_eq(
            projection.mqtt_url,
            "mqtt://127.0.0.1:1884/moonflux/v1/results/prod/stock/nf-factors-std?qos=1&retain=0",
          )
          assert_eq(
            projection.mqtt_topic,
            "moonflux/v1/results/prod/stock/nf-factors-std",
          )
          assert_eq(projection.env, "prod")
          assert_eq(projection.tenant, "stock")
          assert_eq(projection.pipeline, "nf-factors-std")
          assert_eq(projection.ledger_topic, Some("nf.results.projection"))
          assert_true(projection.policy.version.has_prefix("sha1:"))
          assert_eq(projection.policy.version.length(), 17)
          assert_eq(projection.policy.include.length(), 1)
          assert_eq(projection.policy.include[0].name, "alerts")
          assert_false(projection.policy.default)
        }
        _ => abort("expected ResultProjection sink")
      }
    Err(errors) => abort("valid result-projection sink rejected: \{errors}")
  }
  // mqtts requires ca= in the URL; with it the sink is accepted
  let tls_sink = RESULT_PROJECTION_SINK
    .replace(old="mqtt://127.0.0.1:1884", new="mqtts://broker:8883")
    .replace(old="?qos=1&retain=0", new="?qos=1&retain=0&ca=/etc/ssl/ca.pem")
  assert_true(
    parse_spec(result_pipeline_doc("[]", tls_sink, "nf.results", "nf.state"))
    is Ok(_),
  )
  // without ca, mqtts is refused at the URL
  let tls_no_ca = RESULT_PROJECTION_SINK.replace(
    old="mqtt://127.0.0.1:1884",
    new="mqtts://broker:8883",
  )
  match
    parse_spec(result_pipeline_doc("[]", tls_no_ca, "nf.results", "nf.state")) {
    Err(errors) => {
      assert_eq(errors[0].path, "$.spec.sink.url")
      assert_true(
        errors[0].code == "missing-field" || errors[0].code == "bad-value",
      )
    }
    Ok(_) => abort("mqtts projection sink without ca accepted")
  }
  // bad qos / retain values are refused
  for
    bad_url in [
      "mqtt://127.0.0.1:1884/moonflux/v1/results/prod/stock/nf-factors-std?qos=0&retain=0",
      "mqtt://127.0.0.1:1884/moonflux/v1/results/prod/stock/nf-factors-std?qos=1&retain=1",
      "mqtt://127.0.0.1:1884/moonflux/v1/results/prod/stock/nf-factors-std?retain=0",
      "mqtt://127.0.0.1:1884/moonflux/v1/results/prod/stock/nf-factors-std?qos=1&retain=0&x=1",
    ] {
    let bad_sink = RESULT_PROJECTION_SINK.replace(
      old="mqtt://127.0.0.1:1884/moonflux/v1/results/prod/stock/nf-factors-std?qos=1&retain=0",
      new=bad_url,
    )
    match
      parse_spec(result_pipeline_doc("[]", bad_sink, "nf.results", "nf.state")) {
      Err(errors) => {
        assert_eq(errors[0].path, "$.spec.sink.url")
        assert_eq(errors[0].code, "bad-value")
      }
      Ok(_) => abort("bad projection URL accepted: \{bad_url}")
    }
  }
  // missing url is a clear error; unknown sink fields are refused
  let no_url = "{\"type\":\"result-projection\",\"env\":\"prod\",\"tenant\":\"stock\",\"pipeline\":\"nf-factors-std\"}"
  match
    parse_spec(result_pipeline_doc("[]", no_url, "nf.results", "nf.state")) {
    Err(errors) => {
      assert_eq(errors[0].path, "$.spec.sink.url")
      assert_eq(errors[0].code, "missing-field")
    }
    Ok(_) => abort("projection sink without url accepted")
  }
  let ca_field = RESULT_PROJECTION_SINK.replace(
    old="\"env\":\"prod\"",
    new="\"ca\":\"/etc/ssl/ca.pem\",\"env\":\"prod\"",
  )
  match
    parse_spec(result_pipeline_doc("[]", ca_field, "nf.results", "nf.state")) {
    Err(errors) => {
      assert_eq(errors[0].path, "$.spec.sink.ca")
      assert_eq(errors[0].code, "unknown-field")
    }
    Ok(_) => abort("projection sink with top-level ca accepted")
  }
}

///|
test "result-projection ledger topic must differ from data and state topics" {
  // equal to the data topic
  let data_ledger = RESULT_PROJECTION_SINK.replace(
    old="\"ledger_topic\":\"nf.results.projection\"",
    new="\"ledger_topic\":\"nf.results\"",
  )
  match
    parse_spec(result_pipeline_doc("[]", data_ledger, "nf.results", "nf.state")) {
    Err(errors) =>
      assert_true(
        errors
        .iter()
        .any(fn(e) {
          e.path == "$.spec.sink.ledger_topic" && e.code == "bad-value"
        }),
      )
    Ok(_) => abort("ledger topic equal to the data topic accepted")
  }
  // equal to the state topic
  let state_ledger = RESULT_PROJECTION_SINK.replace(
    old="\"ledger_topic\":\"nf.results.projection\"",
    new="\"ledger_topic\":\"nf.projection-state\"",
  )
  match
    parse_spec(
      result_pipeline_doc(
        "[]", state_ledger, "nf.results", "nf.projection-state",
      ),
    ) {
    Err(errors) =>
      assert_true(
        errors
        .iter()
        .any(fn(e) {
          e.path == "$.spec.sink.ledger_topic" &&
          e.code == "bad-value" &&
          e.message.contains("state topic")
        }),
      )
    Ok(_) => abort("ledger topic equal to the state topic accepted")
  }
  // without a state topic only the data-topic rule applies; a topic that would
  // have collided with a state topic is fine when no state exists
  match parse_spec(result_pipeline_doc("[]", state_ledger, "nf.results", "")) {
    Ok(spec) =>
      match spec.sink {
        ResultProjection(projection) =>
          assert_eq(projection.ledger_topic, Some("nf.projection-state"))
        _ => abort("expected ResultProjection sink")
      }
    Err(errors) => abort("ledger without state topic rejected: \{errors}")
  }
}

///|
test "result-projection ledger topic name is validated by core/spec" {
  let bad = RESULT_PROJECTION_SINK.replace(
    old="\"ledger_topic\":\"nf.results.projection\"",
    new="\"ledger_topic\":\"Nf Results\"",
  )
  match parse_spec(result_pipeline_doc("[]", bad, "nf.results", "nf.state")) {
    Err(errors) => {
      assert_eq(errors[0].path, "$.spec.sink.ledger_topic")
      assert_eq(errors[0].code, "bad-name")
    }
    Ok(_) => abort("invalid ledger topic name accepted")
  }
  // the same rule applies to a sink in the sinks array, at its own path
  let sinks_doc = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"nf-factors\"},\"spec\":{\"source\":{\"type\":\"file\",\"path\":\"in.jsonl\"},\"topic\":{\"name\":\"nf.results\"},\"state\":{\"topic\":\"nf.state\"},\"sinks\":[" +
    bad +
    "]}}"
  match parse_spec(sinks_doc) {
    Err(errors) => {
      assert_eq(errors[0].path, "$.spec.sinks[0].ledger_topic")
      assert_eq(errors[0].code, "bad-name")
    }
    Ok(_) => abort("invalid ledger topic name in sinks array accepted")
  }
}

///|
test "non-projection sinks reject projection-only fields" {
  for key in ["policy", "ledger_topic", "env", "tenant", "pipeline"] {
    let sink = "{\"type\":\"stdout\",\"" + key + "\":\"x\"}"
    match parse_spec(result_pipeline_doc("[]", sink, "nf.results", "")) {
      Err(errors) =>
        assert_true(
          errors
          .iter()
          .any(fn(e) { e.path == "$.spec.sink." + key && e.code == "bad-value" }),
        )
      Ok(_) => abort("stdout sink accepted projection field \{key}")
    }
  }
  // an mqtt sink carrying a result projection field is also refused
  let mqtt_sink = "{\"type\":\"mqtt\",\"url\":\"mqtt://127.0.0.1:1884/t\",\"policy\":{}}"
  match parse_spec(result_pipeline_doc("[]", mqtt_sink, "nf.results", "")) {
    Err(errors) =>
      assert_true(
        errors
        .iter()
        .any(fn(e) { e.path == "$.spec.sink.policy" && e.code == "bad-value" }),
      )
    Ok(_) => abort("mqtt sink accepted a policy field")
  }
}

///|
fn event_time_watermark_spec(watermark : String) -> String {
  "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"wm\"},\"spec\":{\"source\":{\"type\":\"file\",\"path\":\"in.txt\"},\"topic\":{\"name\":\"t\"},\"sink\":{\"type\":\"stdout\"},\"watermark\":{" +
  watermark +
  "}}}"
}

///|
test "event-time watermark policy parses with explicit field, format and out-of-orderness" {
  let text = event_time_watermark_spec(
    "\"event_time\":{\"field\":\"ts\",\"format\":\"epoch_ms\",\"max_out_of_orderness_ms\":1000}",
  )
  match parse_spec(text) {
    Ok(spec) =>
      match spec.watermark_event_time {
        Some(cfg) => {
          assert_eq(cfg.field, "ts")
          assert_eq(cfg.format, "epoch_ms")
          assert_eq(cfg.max_out_of_orderness_ms, 1000L)
        }
        None => abort("event_time policy was dropped")
      }
    Err(errors) => abort("valid event-time watermark rejected: \{errors}")
  }
  // event_time alone is a complete watermark policy (no idle_ms/eof_flush)
  let iso = event_time_watermark_spec(
    "\"event_time\":{\"field\":\"ts\",\"format\":\"iso8601\",\"max_out_of_orderness_ms\":0}",
  )
  match parse_spec(iso) {
    Ok(spec) =>
      match spec.watermark_event_time {
        Some(cfg) => {
          assert_eq(cfg.format, "iso8601")
          assert_eq(cfg.max_out_of_orderness_ms, 0L)
        }
        None => abort("event_time-only policy was dropped")
      }
    Err(errors) => abort("event_time-only policy rejected: \{errors}")
  }
}

///|
test "event-time watermark policy refuses missing, malformed and unknown fields by name" {
  let missing_field = event_time_watermark_spec(
    "\"event_time\":{\"format\":\"epoch_ms\",\"max_out_of_orderness_ms\":1}",
  )
  match parse_spec(missing_field) {
    Err(errors) =>
      assert_true(
        errors
        .iter()
        .any(fn(e) {
          e.path == "$.spec.watermark.event_time.field" &&
          e.code == "missing-field"
        }),
      )
    Ok(_) => abort("event_time without field accepted")
  }
  let bad_format = event_time_watermark_spec(
    "\"event_time\":{\"field\":\"ts\",\"format\":\"seconds\",\"max_out_of_orderness_ms\":1}",
  )
  match parse_spec(bad_format) {
    Err(errors) =>
      assert_true(
        errors
        .iter()
        .any(fn(e) {
          e.path == "$.spec.watermark.event_time.format" &&
          e.code == "bad-value"
        }),
      )
    Ok(_) => abort("unknown event_time format accepted")
  }
  let negative = event_time_watermark_spec(
    "\"event_time\":{\"field\":\"ts\",\"format\":\"epoch_ms\",\"max_out_of_orderness_ms\":-1}",
  )
  match parse_spec(negative) {
    Err(errors) =>
      assert_true(
        errors
        .iter()
        .any(fn(e) {
          e.path == "$.spec.watermark.event_time.max_out_of_orderness_ms" &&
          e.code == "bad-value"
        }),
      )
    Ok(_) => abort("negative out-of-orderness accepted")
  }
  let unknown = event_time_watermark_spec(
    "\"event_time\":{\"field\":\"ts\",\"format\":\"epoch_ms\",\"max_out_of_orderness_ms\":1,\"policy\":\"x\"}",
  )
  match parse_spec(unknown) {
    Err(errors) => assert_true(!errors.is_empty())
    Ok(_) => abort("unknown event_time key accepted")
  }
}

///|
test "C4 delivery.transactional parses the narrow loop and refuses other shapes by name" {
  let base = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"txn\"},\"spec\":{\"source\":{\"type\":\"topic\",\"name\":\"src\",\"from\":\"beginning\"},\"topic\":{\"name\":\"src\"},\"state\":{\"topic\":\"st\"},\"sink\":{\"type\":\"topic\",\"name\":\"out\"},\"delivery\":{\"transactional\":true}}}"
  match parse_spec(base) {
    Ok(spec) => {
      assert_true(spec.transactional)
      assert_true(!spec.outbox)
    }
    Err(errors) => abort("valid transactional spec rejected: \{errors}")
  }
  let group = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"txn\"},\"spec\":{\"source\":{\"type\":\"group\",\"name\":\"src\",\"group\":\"g\"},\"topic\":{\"name\":\"src\"},\"state\":{\"topic\":\"st\"},\"sink\":{\"type\":\"topic\",\"name\":\"out\"},\"delivery\":{\"transactional\":true}}}"
  match parse_spec(group) {
    Ok(spec) => assert_true(spec.transactional)
    Err(errors) => abort("valid transactional group spec rejected: \{errors}")
  }
  // C5a: several internal topic sinks are one transaction (linear fan-out or
  // a graph); they are distinct and distinct from source/state.
  let multi = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"txn\"},\"spec\":{\"source\":{\"type\":\"topic\",\"name\":\"src\",\"from\":\"beginning\"},\"topic\":{\"name\":\"src\"},\"state\":{\"topic\":\"st\"},\"sinks\":[{\"type\":\"topic\",\"name\":\"out-a\"},{\"type\":\"topic\",\"name\":\"out-b\"}],\"delivery\":{\"transactional\":true}}}"
  match parse_spec(multi) {
    Ok(spec) => {
      assert_true(spec.transactional)
      assert_eq(spec.sinks.length(), 2)
    }
    Err(errors) =>
      abort("valid multi-sink transactional spec rejected: \{errors}")
  }
  let legacy = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"txn\"},\"spec\":{\"source\":{\"type\":\"file\",\"path\":\"in.txt\"},\"topic\":{\"name\":\"t\"},\"sink\":{\"type\":\"stdout\"}}}"
  match parse_spec(legacy) {
    Ok(spec) => assert_true(!spec.transactional)
    Err(errors) => abort("legacy spec rejected: \{errors}")
  }
  let check = fn(text : String, needle : String) {
    match parse_spec(text) {
      Err(errors) => {
        let mut found = false
        for e in errors {
          if e.path == "$.spec.delivery.transactional" &&
            e.code == "unsupported-transactional" &&
            e.message.contains(needle) {
            found = true
          }
        }
        if !found {
          abort(
            "expected [unsupported-transactional] mentioning '\{needle}', got \{errors}",
          )
        }
      }
      Ok(_) => abort("unsupported transactional shape accepted ('\{needle}')")
    }
  }
  // a non-topic/group source
  check(
    "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"txn\"},\"spec\":{\"source\":{\"type\":\"file\",\"path\":\"in.txt\"},\"topic\":{\"name\":\"src\"},\"state\":{\"topic\":\"st\"},\"sink\":{\"type\":\"topic\",\"name\":\"out\"},\"delivery\":{\"transactional\":true}}}",
    "supports only a topic or group source",
  )
  // an external sink (single or mixed with topic sinks)
  check(
    "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"txn\"},\"spec\":{\"source\":{\"type\":\"topic\",\"name\":\"src\",\"from\":\"beginning\"},\"topic\":{\"name\":\"src\"},\"state\":{\"topic\":\"st\"},\"sink\":{\"type\":\"stdout\"},\"delivery\":{\"transactional\":true}}}",
    "supports only internal topic sinks",
  )
  check(
    "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"txn\"},\"spec\":{\"source\":{\"type\":\"topic\",\"name\":\"src\",\"from\":\"beginning\"},\"topic\":{\"name\":\"src\"},\"state\":{\"topic\":\"st\"},\"sinks\":[{\"type\":\"topic\",\"name\":\"out-a\"},{\"type\":\"stdout\"}],\"delivery\":{\"transactional\":true}}}",
    "supports only internal topic sinks",
  )
  // duplicate sink topics
  check(
    "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"txn\"},\"spec\":{\"source\":{\"type\":\"topic\",\"name\":\"src\",\"from\":\"beginning\"},\"topic\":{\"name\":\"src\"},\"state\":{\"topic\":\"st\"},\"sinks\":[{\"type\":\"topic\",\"name\":\"out\"},{\"type\":\"topic\",\"name\":\"out\"}],\"delivery\":{\"transactional\":true}}}",
    "requires distinct sink topics",
  )
  // any sink equal to the source
  check(
    "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"txn\"},\"spec\":{\"source\":{\"type\":\"topic\",\"name\":\"src\",\"from\":\"beginning\"},\"topic\":{\"name\":\"src\"},\"state\":{\"topic\":\"st\"},\"sinks\":[{\"type\":\"topic\",\"name\":\"out-a\"},{\"type\":\"topic\",\"name\":\"src\"}],\"delivery\":{\"transactional\":true}}}",
    "cannot read and write the same topic",
  )
  // any sink equal to the state topic
  check(
    "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"txn\"},\"spec\":{\"source\":{\"type\":\"topic\",\"name\":\"src\",\"from\":\"beginning\"},\"topic\":{\"name\":\"src\"},\"state\":{\"topic\":\"out-b\"},\"sinks\":[{\"type\":\"topic\",\"name\":\"out-a\"},{\"type\":\"topic\",\"name\":\"out-b\"}],\"delivery\":{\"transactional\":true}}}",
    "requires the state topic and sink topic to differ",
  )
  // extra sources
  check(
    "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"txn\"},\"spec\":{\"source\":{\"type\":\"topic\",\"name\":\"src\",\"from\":\"beginning\"},\"sources\":{\"side\":{\"type\":\"file\",\"path\":\"in.txt\"}},\"topic\":{\"name\":\"src\"},\"state\":{\"topic\":\"st\"},\"sink\":{\"type\":\"topic\",\"name\":\"out\"},\"delivery\":{\"transactional\":true}}}",
    "does not support extra sources/joins",
  )
  // dead letter
  check(
    "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"txn\"},\"spec\":{\"source\":{\"type\":\"topic\",\"name\":\"src\",\"from\":\"beginning\"},\"topic\":{\"name\":\"src\"},\"state\":{\"topic\":\"st\"},\"sink\":{\"type\":\"topic\",\"name\":\"out\"},\"dead_letter\":{\"topic\":\"dlq\"},\"delivery\":{\"transactional\":true}}}",
    "does not include dead-letter writes",
  )
  // outbox + transactional
  check(
    "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"txn\"},\"spec\":{\"source\":{\"type\":\"topic\",\"name\":\"src\",\"from\":\"beginning\"},\"topic\":{\"name\":\"src\"},\"state\":{\"topic\":\"st\"},\"sink\":{\"type\":\"topic\",\"name\":\"out\"},\"delivery\":{\"transactional\":true,\"outbox\":true}}}",
    "replaces delivery.outbox",
  )
  // watermark policy
  check(
    "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"txn\"},\"spec\":{\"source\":{\"type\":\"topic\",\"name\":\"src\",\"from\":\"beginning\"},\"topic\":{\"name\":\"src\"},\"state\":{\"topic\":\"st\"},\"sink\":{\"type\":\"topic\",\"name\":\"out\"},\"watermark\":{\"idle_ms\":100},\"delivery\":{\"transactional\":true}}}",
    "does not support watermark policies yet",
  )
  // source == sink
  check(
    "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"txn\"},\"spec\":{\"source\":{\"type\":\"topic\",\"name\":\"src\",\"from\":\"beginning\"},\"topic\":{\"name\":\"src\"},\"state\":{\"topic\":\"st\"},\"sink\":{\"type\":\"topic\",\"name\":\"src\"},\"delivery\":{\"transactional\":true}}}",
    "cannot read and write the same topic",
  )
  // state == sink
  check(
    "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"txn\"},\"spec\":{\"source\":{\"type\":\"topic\",\"name\":\"src\",\"from\":\"beginning\"},\"topic\":{\"name\":\"src\"},\"state\":{\"topic\":\"out\"},\"sink\":{\"type\":\"topic\",\"name\":\"out\"},\"delivery\":{\"transactional\":true}}}",
    "requires the state topic and sink topic to differ",
  )
  // state == source is refused by the generic state rule before the
  // transactional closure is reached (the state field parses as absent)
  match
    parse_spec(
      "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"txn\"},\"spec\":{\"source\":{\"type\":\"topic\",\"name\":\"src\",\"from\":\"beginning\"},\"topic\":{\"name\":\"src\"},\"state\":{\"topic\":\"src\"},\"sink\":{\"type\":\"topic\",\"name\":\"out\"},\"delivery\":{\"transactional\":true}}}",
    ) {
    Err(errors) => {
      let mut found = false
      for e in errors {
        if e.path == "$.spec.state.topic" &&
          e.code == "bad-value" &&
          e.message.contains("state topic must differ from the data topic") {
          found = true
        }
      }
      assert_true(found)
    }
    Ok(_) => abort("state == source was accepted")
  }
  // host callout
  check(
    "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"txn\"},\"spec\":{\"source\":{\"type\":\"topic\",\"name\":\"src\",\"from\":\"beginning\"},\"topic\":{\"name\":\"src\"},\"state\":{\"topic\":\"st\"},\"transforms\":[{\"type\":\"callout\",\"method\":\"GET\",\"url\":\"http://127.0.0.1:1/x\",\"mode\":\"live\"}],\"sink\":{\"type\":\"topic\",\"name\":\"out\"},\"delivery\":{\"transactional\":true}}}",
    "does not include host HTTP callouts",
  )
  // join
  check(
    "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"txn\"},\"spec\":{\"source\":{\"type\":\"topic\",\"name\":\"src\",\"from\":\"beginning\"},\"sources\":{\"rights\":{\"type\":\"topic\",\"name\":\"right\",\"from\":\"beginning\"}},\"topic\":{\"name\":\"src\"},\"state\":{\"topic\":\"st\"},\"transforms\":[{\"type\":\"join\",\"right\":\"rights\",\"how\":\"inner\",\"on\":\"left.payload.id == right.payload.id\",\"window_ms\":1000,\"left_key\":\"payload.id\",\"right_key\":\"payload.id\",\"left_time_field\":\"ts\",\"right_time_field\":\"ts\",\"time_format\":\"epoch_ms\"}],\"sink\":{\"type\":\"topic\",\"name\":\"out\"},\"delivery\":{\"transactional\":true}}}",
    "does not support join transforms",
  )
  // as-of
  check(
    "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"txn\"},\"spec\":{\"source\":{\"type\":\"topic\",\"name\":\"src\",\"from\":\"beginning\"},\"sources\":{\"prices\":{\"type\":\"topic\",\"name\":\"price\",\"from\":\"beginning\"}},\"topic\":{\"name\":\"src\"},\"state\":{\"topic\":\"st\"},\"transforms\":[{\"type\":\"as-of\",\"id\":\"lookup\",\"table\":\"prices\",\"probe_key\":\"payload.k\",\"table_key\":\"payload.k\",\"probe_time_field\":\"t\",\"table_time_field\":\"t\",\"max_versions\":8}],\"sink\":{\"type\":\"topic\",\"name\":\"out\"},\"delivery\":{\"transactional\":true}}}",
    "does not support as-of transforms",
  )
  // non-boolean flag is a type error at its own path
  match
    parse_spec(
      "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"txn\"},\"spec\":{\"source\":{\"type\":\"topic\",\"name\":\"src\",\"from\":\"beginning\"},\"topic\":{\"name\":\"src\"},\"state\":{\"topic\":\"st\"},\"sink\":{\"type\":\"topic\",\"name\":\"out\"},\"delivery\":{\"transactional\":\"yes\"}}}",
    ) {
    Err(errors) => {
      let mut found = false
      for e in errors {
        if e.path == "$.spec.delivery.transactional" &&
          e.code == "bad-type" &&
          e.message.contains("transactional must be a boolean") {
          found = true
        }
      }
      assert_true(found)
    }
    Ok(_) => abort("non-boolean transactional was accepted")
  }
}

///|
test "C5b: kafka transactional/isolation URL options and their roles at apply time" {
  let sink_template = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"x\"},\"spec\":{\"source\":{\"type\":\"file\",\"path\":\"in\"},\"topic\":{\"name\":\"t\"},\"sink\":{\"type\":\"kafka\",\"url\":\"URL\"}}}"
  let source_template = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"x\"},\"spec\":{\"source\":{\"type\":\"kafka\",\"url\":\"URL\"},\"topic\":{\"name\":\"t\"},\"sink\":{\"type\":\"stdout\"}}}"
  assert_true(
    parse_spec(
      sink_template.replace(
        old="URL",
        new="kafka://broker/events?acks=all&transactional=true&transactional_id=tx",
      ),
    )
    is Ok(_),
  )
  assert_true(
    parse_spec(
      sink_template.replace(
        old="URL",
        new="kafka://broker/events?acks=1&transactional=true&transactional_id=tx",
      ),
    )
    is Err(_),
  )
  assert_true(
    parse_spec(
      sink_template.replace(
        old="URL",
        new="kafka://broker/events?acks=all&transactional=true",
      ),
    )
    is Err(_),
  )
  assert_true(
    parse_spec(
      sink_template.replace(
        old="URL",
        new="kafka://broker/events?acks=all&transactional_id=tx",
      ),
    )
    is Err(_),
  )
  // isolation is a source option, transactional options are sink options
  assert_true(
    parse_spec(
      sink_template.replace(
        old="URL",
        new="kafka://broker/events?acks=all&isolation=read_committed",
      ),
    )
    is Err(_),
  )
  assert_true(
    parse_spec(
      source_template.replace(
        old="URL",
        new="kafka://broker/events?isolation=read_committed",
      ),
    )
    is Ok(_),
  )
  assert_true(
    parse_spec(
      source_template.replace(
        old="URL",
        new="kafka://broker/events?transactional=true&transactional_id=tx&acks=all",
      ),
    )
    is Err(_),
  )
  assert_true(
    parse_spec(
      source_template.replace(
        old="URL",
        new="kafka://broker/events?isolation=snapshot",
      ),
    )
    is Err(_),
  )
}
