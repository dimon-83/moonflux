// SPDX-License-Identifier: Apache-2.0

// Whitebox tests for apps/connectors — URL/request/response parsing
// and the shared text-shaper. Live HTTP round trips are covered by
// scripts/e2e-p1-connectors.sh against a real fixture server.

///|
test "url parsing: default port, explicit port, path" {
  assert_eq(
    parse_http_url("http://example.com/a/b"),
    Ok(("http", "example.com", 80, "/a/b")),
  )
  assert_eq(
    parse_http_url("http://127.0.0.1:8080"),
    Ok(("http", "127.0.0.1", 8080, "/")),
  )
  assert_eq(
    parse_http_url("http://127.0.0.1:18080/data?x=1"),
    Ok(("http", "127.0.0.1", 18080, "/data?x=1")),
  )
  // https is supported now: the scheme decides the port default and the
  // transport (TLS), and the CA comes from the spec (decision 91)
  assert_eq(
    parse_http_url("https://example.com/"),
    Ok(("https", "example.com", 443, "/")),
  )
  assert_eq(
    parse_http_url("https://h.example:8443/x"),
    Ok(("https", "h.example", 8443, "/x")),
  )
  assert_true(parse_http_url("ftp://example.com/") is Err(_))
  assert_true(parse_http_url("http://example.com:abc/") is Err(_))
  assert_true(parse_http_url("http://") is Err(_))
}

///|
test "request building: GET and POST shapes" {
  let get = @utf8.decode_lossy(
    parse_view(build_http_request("GET", "h.example", 80, "/x", b"", [])),
  )
  assert_true(get.has_prefix("GET /x HTTP/1.1\r\n"))
  assert_true(get.contains("Host: h.example\r\n"))
  assert_true(get.has_suffix("\r\n\r\n"))
  let post = @utf8.decode_lossy(
    parse_view(
      build_http_request("POST", "h.example", 8080, "/sink", b"a\nb\n", []),
    ),
  )
  assert_true(post.contains("Host: h.example:8080\r\n"))
  assert_true(post.contains("Content-Length: 4\r\n"))
  assert_true(post.has_suffix("\r\n\r\na\nb\n"))
}

///|
test "response parsing: status, body, binary preservation" {
  let response = b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\nab\x00c"
  match parse_http_response(response) {
    Ok((status, body)) => {
      assert_eq(status, 200)
      assert_true(body == b"ab\x00c")
    }
    Err(e) => abort("parse failed: \{e}")
  }
  match parse_http_response(b"HTTP/1.1 404 Not Found\r\n\r\nnope") {
    Ok((status, body)) => {
      assert_eq(status, 404)
      assert_true(body == b"nope")
    }
    Err(e) => abort("parse failed: \{e}")
  }
  assert_true(parse_http_response(b"garbage without terminator") is Err(_))
  assert_true(parse_http_response(b"HTTP/1.1 two-hundred OK\r\n\r\n") is Err(_))
}

///|
test "response parsing: chunked transfer coding is decoded" {
  // Multiple chunks, mixed-case header, a stale Content-Length and a trailer:
  // Transfer-Encoding wins and the trailer section is consumed, not returned.
  let response = b"HTTP/1.1 200 OK\r\nContent-Length: 999\r\nTransfer-Encoding: Chunked\r\n\r\n4\r\nWiki\r\n5\r\npedia\r\n0\r\nX-Trailer: yes\r\n\r\n"
  match parse_http_response(response) {
    Ok((status, body)) => {
      assert_eq(status, 200)
      assert_eq(body, b"Wikipedia")
    }
    Err(e) => abort("chunked parse failed: \{e}")
  }
  // Chunk extensions are ignored, and chunk data is binary-safe: the CRLF
  // inside the data is payload, not framing.
  let binary = b"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n6;ext=1\r\na\r\nb\x00c\r\n0\r\n\r\n"
  match parse_http_response(binary) {
    Ok((_, body)) => assert_eq(body, b"a\r\nb\x00c")
    Err(e) => abort("binary chunked parse failed: \{e}")
  }
  // An empty chunked body and a zero chunk with an extension both finish.
  match
    parse_http_response(
      b"HTTP/1.1 204 No Content\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n",
    ) {
    Ok((status, body)) => {
      assert_eq(status, 204)
      assert_eq(body.length(), 0)
    }
    Err(e) => abort("empty chunked parse failed: \{e}")
  }
  match
    parse_http_response(
      b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n0;ext\r\n\r\n",
    ) {
    Ok((_, body)) => assert_eq(body.length(), 0)
    Err(e) => abort("zero chunk extension parse failed: \{e}")
  }
}

///|
test "response parsing: malformed and unsupported chunked framing is refused" {
  let cases : Array[(Bytes, String)] = [
    (
      b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\nzz\r\nabc\r\n0\r\n\r\n",
      "invalid chunk size",
    ),
    (
      b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n4\r\nWikiX\r\n0\r\n\r\n",
      "not followed by CRLF",
    ),
    (
      b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n4\r\nWiki\r\n", "missing terminal chunk",
    ),
    (
      b"HTTP/1.1 200 OK\r\nTransfer-Encoding: gzip\r\n\r\npayload", "unsupported Transfer-Encoding",
    ),
    (
      b"HTTP/1.1 200 OK\r\nTransfer-Encoding: gzip, chunked\r\n\r\n0\r\n\r\n", "unsupported Transfer-Encoding",
    ),
  ]
  for case in cases {
    let (bytes, needle) = case
    match parse_http_response(bytes) {
      Ok(_) => abort("malformed chunked response was accepted: \{needle}")
      Err(e) => assert_true(e.contains(needle))
    }
  }
}

///|
test "response framing: chunked completion stops before EOF" {
  match
    http_framing_for_head("HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n") {
    Ok(Chunked) => ()
    Ok(_) => abort("chunked framing not recognized")
    Err(e) => abort("chunked framing refused: \{e}")
  }
  match http_framing_for_head("HTTP/1.1 200 OK\r\nContent-Length: 4\r\n") {
    Ok(Length(4)) => ()
    _ => abort("content-length framing not recognized")
  }
  match
    http_framing_for_head(
      "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nContent-Length: 4\r\n",
    ) {
    Ok(Chunked) => ()
    _ => abort("Transfer-Encoding must win over Content-Length")
  }
  assert_eq(chunked_body_complete(b"4\r\nWi"), Ok(false))
  assert_eq(chunked_body_complete(b"4\r\nWiki\r\n0\r\nX: y\r\n\r\n"), Ok(true))
  assert_eq(chunked_body_complete(b"4\r\nWiki\r\n"), Ok(false))
  assert_eq(
    http_response_complete(
      b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n4\r\nWiki\r\n0\r\n\r\n",
    ),
    Ok(true),
  )
  assert_eq(
    http_response_complete(
      b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n4\r\nWi",
    ),
    Ok(false),
  )
  assert_true(chunked_body_complete(b"4\r\nWikiX\r\n0\r\n\r\n") is Err(_))
  assert_true(chunked_body_complete(b"zz\r\n") is Err(_))
}

///|
test "text records: CRLF trimmed, blank lines dropped" {
  let records = records_from_text("alpha\r\n\r\nbravo\ncharlie\n", 7L)
  assert_eq(records.length(), 3)
  assert_eq(value_text(records[0]), "alpha")
  assert_eq(value_text(records[1]), "bravo")
  assert_eq(value_text(records[2]), "charlie")
  assert_eq(records[0].timestamp, 7L)
}

///|
test "keyed shaping: split at the first separator, keep the rest in the value" {
  let shaped = text_records_keyed(
    "a:1\nb:2:3\n:emptykey\r\nno-separator\n",
    9L,
    SplitAt(":"),
  )
  assert_eq(shaped.skipped, 1)
  assert_eq(shaped.records.length(), 3)
  assert_eq(@utf8.decode_lossy(shaped.records[0].key), "a")
  assert_eq(value_text(shaped.records[0]), "1")
  assert_eq(@utf8.decode_lossy(shaped.records[1].key), "b")
  assert_eq(value_text(shaped.records[1]), "2:3")
  // a separator at the head is an empty key, not a skipped line
  assert_eq(shaped.records[2].key.length(), 0)
  assert_eq(value_text(shaped.records[2]), "emptykey")
  assert_eq(shaped.records[0].timestamp, 9L)
}

///|
test "keyed shaping: a constant key stamps every record; NoKey is the old rule" {
  let constant = text_records_keyed("x\ny\n", 0L, ConstKey(b"k"))
  assert_eq(constant.skipped, 0)
  assert_eq(constant.records.length(), 2)
  assert_eq(@utf8.decode_lossy(constant.records[0].key), "k")
  assert_eq(@utf8.decode_lossy(constant.records[1].key), "k")
  let plain = text_records_keyed("x\ny\n", 0L, NoKey)
  assert_eq(plain.records.length(), 2)
  assert_eq(plain.records[0].key.length(), 0)
}

///|
test "file source pulls records through the fs adapter" {
  let _ = @fs.mkdirs("/tmp/moonflux_connectors_test")
  let path = "/tmp/moonflux_connectors_test/connector.txt"
  let _ = @fs.write_file(path, b"one\ntwo\n")
  let source = file_source(path, 1L)
  match (source.pull)() {
    Ok(Records(records)) => {
      assert_eq(records.length(), 2)
      assert_eq(value_text(records[0]), "one")
    }
    _ => abort("first pull did not deliver records")
  }
  // the one-shot contract (P19): a file source is not tailed, and its
  // second pull says so instead of replaying the file — a runner loop
  // that conflated "nothing yet" with "fresh data" would append the
  // whole file again and again
  match (source.pull)() {
    Ok(Exhausted) => ()
    Ok(_) => abort("a one-shot source replayed or stayed quiet")
    Err(e) => abort("second pull failed: \{e}")
  }
  // missing file is a structured error, not a panic
  let missing = file_source("/tmp/moonflux_connectors_test/nope.txt", 1L)
  assert_true((missing.pull)() is Err(_))
  let _ = @fs.remove_file(path)
}

///|
test "mqtt urls parse into host, port, topic, and credentials" {
  // core/spec validates the shape before storing one of these; the
  // connector parses the parts
  match parse_mqtt_url("mqtt://broker.local:1884/events/raw") {
    Ok(broker) => {
      assert_eq(broker.host, "broker.local")
      assert_eq(broker.port, 1884)
      assert_eq(broker.topic, "events/raw")
      assert_true(broker.user is None)
    }
    Err(e) => abort("parse failed: \{e}")
  }
  // default port, and credentials before an @
  match parse_mqtt_url("mqtt://user:secret@127.0.0.1/sensors") {
    Ok(broker) => {
      assert_eq(broker.host, "127.0.0.1")
      assert_eq(broker.port, 1883)
      assert_eq(broker.topic, "sensors")
      assert_eq(broker.user, Some("user"))
      assert_eq(broker.password, Some("secret"))
    }
    Err(e) => abort("parse failed: \{e}")
  }
  // refusals: wrong scheme, missing topic, missing host, bad port
  assert_true(parse_mqtt_url("http://x/y") is Err(_))
  assert_true(parse_mqtt_url("mqtt://hostonly") is Err(_))
  assert_true(parse_mqtt_url("mqtt://:1883/topic") is Err(_))
  assert_true(parse_mqtt_url("mqtt://h:notaport/topic") is Err(_))
}

///|
test "mqtt remaining-length varint round-trips its boundaries" {
  // 1 byte, 2 bytes, 3 bytes, 4 bytes — and the largest legal value
  assert_eq(encode_remaining_length(0), b"\x00")
  assert_eq(encode_remaining_length(127), b"\x7f")
  assert_eq(encode_remaining_length(128), b"\x80\x01")
  assert_eq(encode_remaining_length(16383), b"\xff\x7f")
  assert_eq(encode_remaining_length(16384), b"\x80\x80\x01")
  assert_eq(encode_remaining_length(2097151), b"\xff\xff\x7f")
  assert_eq(encode_remaining_length(268435455), b"\xff\xff\xff\x7f")
}

///|
test "mqtt CONNECT carries the protocol name, flags, and credentials" {
  let plain = build_connect("client-1", None, None, None, None, 0, false)
  // fixed header: CONNECT (0x10) + remaining length 0x14 = 20 body
  // bytes (MQTT string 6 + level + flags + keepalive 2 + client id 10)
  assert_eq(plain[0], 0x10)
  assert_eq(plain[1], 0x14)
  // protocol name "MQTT", level 4, clean-session flag, keepalive 30
  assert_eq(plain[1:11], b"\x14\x00\x04MQTT\x04\x02\x00")
  // with credentials the flags gain user|password bits
  let authed = build_connect(
    "client-1",
    Some("u"),
    Some("p"),
    None,
    None,
    0,
    false,
  )
  assert_eq(authed[9], 0xC2)
  // will flags: will, will QoS 1, will retain, plus user/password/clean session
  let willed = build_connect(
    "client-1",
    Some("u"),
    Some("p"),
    Some("down/client-1"),
    Some("gone"),
    1,
    true,
  )
  assert_eq(willed[9], 0xEE)
  assert_true(willed.length() > plain.length())
}

///|
test "mqtt URLs parse TLS, QoS, retain and will options" {
  match
    parse_mqtt_url(
      "mqtts://broker:8884/sensors?ca=/tmp/ca.pem&qos=1&retain=true&will_topic=down&will_payload=gone&will_qos=1&will_retain=1",
    ) {
    Ok(broker) => {
      assert_true(broker.tls)
      assert_eq(broker.port, 8884)
      assert_eq(broker.ca, "/tmp/ca.pem")
      assert_eq(broker.qos, 1)
      assert_true(broker.retain)
      assert_eq(broker.will_topic, Some("down"))
      assert_eq(broker.will_payload, Some("gone"))
      assert_eq(broker.will_qos, 1)
      assert_true(broker.will_retain)
    }
    Err(e) => abort("mqtt URL options failed: \{e}")
  }
  match parse_mqtt_url("mqtts://broker/t?ca=/tmp/ca.pem") {
    Ok(broker) => assert_eq(broker.port, 8883)
    Err(e) => abort("mqtts default port failed: \{e}")
  }
  // TLS needs an explicit anchor; a plain URL may not claim one
  assert_true(parse_mqtt_url("mqtts://broker/t") is Err(_))
  assert_true(parse_mqtt_url("mqtt://broker/t?ca=/tmp/ca.pem") is Err(_))
  assert_true(parse_mqtt_url("mqtt://broker/t?qos=2") is Err(_))
  assert_true(parse_mqtt_url("mqtt://broker/t?qos=1") is Ok(_))
  assert_true(parse_mqtt_url("mqtt://broker/t?retain=maybe") is Err(_))
  assert_true(parse_mqtt_url("mqtt://broker/t?unknown=1") is Err(_))
  assert_true(parse_mqtt_url("mqtt://broker/t?will_payload=x") is Err(_))
}

///|
test "mqtt SUBSCRIBE, QoS 1 PUBLISH and PUBACK carry their flags" {
  assert_eq(build_subscribe(5, "t", 1), b"\x82\x06\x00\x05\x00\x01t\x01")
  assert_eq(
    build_publish("t", b"hi", 1, 42, true),
    b"\x33\x07\x00\x01t\x00\x2ahi",
  )
  assert_eq(
    build_publish("t", b"hi", 1, 42, false),
    b"\x32\x07\x00\x01t\x00\x2ahi",
  )
  assert_eq(build_puback(42), b"\x40\x02\x00\x2a")
}

///|
test "mqtt PUBLISH decodes its topic, payload, and QoS shape" {
  // QoS 0: no packet id between topic and payload
  let body0 = b"\x00\x07sensors\x01\x02\x03"
  match decode_publish(0x30, body0) {
    Ok(publish) => {
      assert_eq(publish.topic, "sensors")
      assert_eq(publish.qos, 0)
      assert_eq(publish.payload, b"\x01\x02\x03")
    }
    Err(e) => abort("qos0 decode failed: \{e}")
  }
  // QoS 1: two packet-id bytes sit before the payload
  let body1 = b"\x00\x03top\x00\x2ahello"
  match decode_publish(0x32, body1) {
    Ok(publish) => {
      assert_eq(publish.topic, "top")
      assert_eq(publish.qos, 1)
      assert_eq(publish.packet_id, 42)
      assert_eq(publish.payload, b"hello")
    }
    Err(e) => abort("qos1 decode failed: \{e}")
  }
  // truncated packets are errors, not panics
  assert_true(decode_publish(0x30, b"\x00") is Err(_))
  assert_true(decode_publish(0x30, b"\x00\x09short") is Err(_))
  assert_true(decode_publish(0x32, b"\x00\x03top\x00") is Err(_))
}

///|
test "stdout sink renders one line per value" {
  // exercised via the shared renderer: the sink prints through
  // println; here we pin the value shaping it relies on
  let records = records_from_text("x\ny\n", 0L)
  assert_eq(value_text(records[1]), "y")
}

///|
fn parse_view(bytes : Bytes) -> BytesView {
  bytes[0:bytes.length()]
}

// ---------------------------------------------------------------------------
// Kafka (P20): URL parsing, zigzag varints, and the record batch format

///|
fn krec(key : String, value : String, ts : Int64) -> @protocol.Record {
  @protocol.Record::{
    timestamp: ts,
    key: @utf8.encode(key[0:key.length()]),
    value: @utf8.encode(value[0:value.length()]),
    headers: [],
  }
}

///|
/// A byte-wise patch, for tampering with a built batch.
fn patch_byte(bytes : Bytes, at : Int32, value : Int32) -> Bytes {
  let out = Buffer::Buffer()
  out.write_bytes(bytes[0:at])
  out.write_byte(value.to_byte())
  out.write_bytes(bytes[at + 1:bytes.length()])
  out.to_bytes()
}

///|
fn patch_u32(bytes : Bytes, at : Int32, value : UInt32) -> Bytes {
  let out = Buffer::Buffer()
  out.write_bytes(bytes[0:at])
  out.write_byte((value >> 24).to_byte())
  out.write_byte(((value >> 16) & 0xFFU).to_int().to_byte())
  out.write_byte(((value >> 8) & 0xFFU).to_int().to_byte())
  out.write_byte((value & 0xFFU).to_int().to_byte())
  out.write_bytes(bytes[at + 4:bytes.length()])
  out.to_bytes()
}

///|
test "kafka urls parse host, port, topic, partition, and from" {
  match parse_kafka_url("kafka://broker.local:9093/events") {
    Ok(target) => {
      assert_eq(target.host, "broker.local")
      assert_eq(target.port, 9093)
      assert_eq(target.topic, "events")
      assert_eq(target.partition, 0)
      assert_eq(target.from, Earliest)
    }
    Err(e) => abort("parse failed: \{e}")
  }
  match
    parse_kafka_url("kafka://127.0.0.1:9092/orders?partition=2&from=latest") {
    Ok(target) => {
      assert_eq(target.port, 9092)
      assert_eq(target.partition, 2)
      assert_eq(target.from, Latest)
    }
    Err(e) => abort("parse failed: \{e}")
  }
  // default port, explicit offset
  match parse_kafka_url("kafka://127.0.0.1/audit?from=42") {
    Ok(target) => {
      assert_eq(target.port, 9092)
      assert_eq(target.from, At(42L))
    }
    Err(e) => abort("parse failed: \{e}")
  }
  // refusals
  assert_true(parse_kafka_url("mqtt://x/y") is Err(_))
  assert_true(parse_kafka_url("kafka://hostonly") is Err(_))
  assert_true(parse_kafka_url("kafka://h:9092/") is Err(_))
  assert_true(parse_kafka_url("kafka://h:9092/t?partition=-1") is Err(_))
  assert_true(parse_kafka_url("kafka://h:9092/t?from=whenever") is Err(_))
  assert_true(parse_kafka_url("kafka://h:9092/t?bogus=1") is Err(_))
}

///|
test "kafka URLs parse TLS, SASL, acks, and refuse unsafe combinations" {
  match
    parse_kafka_url(
      "kafkas://alice:secret@broker:9094/events?ca=/tmp/ca.pem&sasl=plain&acks=all&compression=gzip&partition=2&from=latest",
    ) {
    Ok(target) => {
      assert_true(target.tls)
      assert_eq(target.port, 9094)
      assert_eq(target.ca, "/tmp/ca.pem")
      assert_eq(target.sasl, Some("plain"))
      assert_eq(target.user, Some("alice"))
      assert_eq(target.password, Some("secret"))
      assert_eq(target.acks, -1)
      assert_true(target.gzip)
      assert_eq(target.partition, 2)
      assert_eq(target.from, Latest)
    }
    Err(e) => abort("kafka URL options failed: \{e}")
  }
  match parse_kafka_url("kafkas://broker/events?ca=/tmp/ca.pem") {
    Ok(target) => assert_eq(target.port, 9093)
    Err(e) => abort("kafkas default port failed: \{e}")
  }
  match parse_kafka_url("kafka://broker/events?acks=0") {
    Ok(target) => assert_eq(target.acks, 0)
    Err(e) => abort("kafka acks=0 failed: \{e}")
  }
  match
    parse_kafka_url(
      "kafka://broker/events?group=g1&session_timeout_ms=4000&rebalance_timeout_ms=6000&heartbeat_ms=1000",
    ) {
    Ok(target) => {
      assert_eq(target.group, Some("g1"))
      assert_eq(target.session_timeout_ms, 4000)
      assert_eq(target.rebalance_timeout_ms, 6000)
      assert_eq(target.heartbeat_ms, 1000)
    }
    Err(e) => abort("kafka group options failed: \{e}")
  }
  assert_true(parse_kafka_url("kafka://broker/events?group=") is Err(_))
  assert_true(
    parse_kafka_url("kafka://broker/events?heartbeat_ms=1000") is Err(_),
  )
  assert_true(
    parse_kafka_url(
      "kafka://broker/events?group=g&session_timeout_ms=4000&heartbeat_ms=2000",
    )
    is Err(_),
  )
  assert_true(
    parse_kafka_url(
      "kafka://broker/events?group=g&session_timeout_ms=6000&rebalance_timeout_ms=4000&heartbeat_ms=1000",
    )
    is Err(_),
  )
  assert_true(parse_kafka_url("kafkas://broker/events") is Err(_))
  assert_true(parse_kafka_url("kafka://broker/events?ca=/tmp/ca.pem") is Err(_))
  assert_true(parse_kafka_url("kafka://u:p@broker/events") is Err(_))
  assert_true(parse_kafka_url("kafka://u:p@broker/events?sasl=plain") is Err(_))
  assert_true(
    parse_kafka_url("kafkas://broker/events?ca=/tmp/ca.pem&sasl=plain")
    is Err(_),
  )
  assert_true(
    parse_kafka_url("kafkas://broker/events?ca=/tmp/ca.pem&sasl=scram")
    is Err(_),
  )
  assert_true(parse_kafka_url("kafka://broker/events?acks=bogus") is Err(_))
}

///|
test "kafka group assignment is deterministic and only one member owns a partition" {
  let members = [
    (
      "m2",
      kafka_group_member_metadata(KafkaUrl::{
        host: "h",
        port: 9092,
        topic: "events",
        partition: 0,
        partitions: [],
        from: Earliest,
        gzip: false,
        tls: false,
        ca: "",
        sasl: None,
        user: None,
        password: None,
        acks: 1,
        idempotent: false,
        transactional: false,
        transactional_id: None,
        isolation: None,
        group: Some("g"),
        session_timeout_ms: 10000,
        rebalance_timeout_ms: 10000,
        heartbeat_ms: 3000,
      }),
    ),
    (
      "m1",
      kafka_group_member_metadata(KafkaUrl::{
        host: "h",
        port: 9092,
        topic: "events",
        partition: 0,
        partitions: [],
        from: Earliest,
        gzip: false,
        tls: false,
        ca: "",
        sasl: None,
        user: None,
        password: None,
        acks: 1,
        idempotent: false,
        transactional: false,
        transactional_id: None,
        isolation: None,
        group: Some("g"),
        session_timeout_ms: 10000,
        rebalance_timeout_ms: 10000,
        heartbeat_ms: 3000,
      }),
    ),
    (
      "m3",
      kafka_group_member_metadata(KafkaUrl::{
        host: "h",
        port: 9092,
        topic: "events",
        partition: 1,
        partitions: [],
        from: Earliest,
        gzip: false,
        tls: false,
        ca: "",
        sasl: None,
        user: None,
        password: None,
        acks: 1,
        idempotent: false,
        transactional: false,
        transactional_id: None,
        isolation: None,
        group: Some("g"),
        session_timeout_ms: 10000,
        rebalance_timeout_ms: 10000,
        heartbeat_ms: 3000,
      }),
    ),
  ]
  let assigned = kafka_group_assignments(members)
  assert_eq(assigned.length(), 3)
  assert_eq(assigned[0].0, "m1")
  assert_true(assigned[0].1.length() > 0)
  assert_eq(assigned[1].0, "m2")
  assert_eq(assigned[1].1.length(), 0)
  assert_eq(assigned[2].0, "m3")
  assert_true(assigned[2].1.length() > 0)
  let reader = @codec.Reader::new(assigned[0].1)
  match kr_i16(reader) {
    Ok(version) => assert_eq(version, 1)
    Err(e) => abort("assignment version: \{e}")
  }
  match kr_array_len(reader) {
    Ok(Some(count)) => assert_eq(count, 1)
    _ => abort("assignment count missing")
  }
  match kr_string(reader) {
    Ok(topic) => assert_eq(topic, "events")
    Err(e) => abort("assignment topic: \{e}")
  }
  match kr_i32(reader) {
    Ok(partition) => assert_eq(partition, 0)
    Err(e) => abort("assignment partition: \{e}")
  }
}

///|
test "ws URLs parse ws/wss and frame encoding is RFC-shaped" {
  match parse_ws_url("wss://broker:8443/feed?x=1") {
    Ok(ws) => {
      assert_true(ws.tls)
      assert_eq(ws.host, "broker")
      assert_eq(ws.port, 8443)
      assert_eq(ws.path, "/feed?x=1")
    }
    Err(e) => abort("ws URL parse failed: \{e}")
  }
  match parse_ws_url("ws://broker") {
    Ok(ws) => {
      assert_true(!ws.tls)
      assert_eq(ws.port, 80)
      assert_eq(ws.path, "/")
    }
    Err(e) => abort("ws default path failed: \{e}")
  }
  match parse_ws_url("ws://broker?x=1") {
    Ok(ws) => assert_eq(ws.path, "/?x=1")
    Err(e) => abort("ws query path failed: \{e}")
  }
  assert_true(parse_ws_url("http://broker/x") is Err(_))
  assert_true(parse_ws_url("ws://") is Err(_))
  assert_true(parse_ws_url("ws://user:pass@broker/x") is Err(_))
  assert_true(parse_ws_url("ws://broker:0/x") is Err(_))
  assert_true(parse_ws_url("ws://broker/x\r\n") is Err(_))
  // RFC 6455 §1.3's worked accept-key example.
  assert_eq(
    ws_accept_key("dGhlIHNhbXBsZSBub25jZQ=="),
    "s3pPLMBiTxaQ9kYGzzhZRbK+xOo=",
  )
  let frame = ws_encode_client_frame(1, b"hi")
  assert_eq(frame[0], 0x81) // FIN + text
  assert_eq(frame[1], 0x82) // masked + two-byte payload
  let mask = frame[2:6]
  assert_eq(
    Bytes::from_array([
      (frame[6].to_uint() ^ mask[0].to_uint()).to_byte(),
      (frame[7].to_uint() ^ mask[1].to_uint()).to_byte(),
    ]),
    b"hi",
  )
}

///|
test "zigzag varints round-trip their boundaries" {
  for
    value in [
      0L, -1L, 1L, -2L, 63L, -64L, 64L, -65L, 8192L, -8192L, 2147483647L, -2147483648L,
      9223372036854775807L, -9223372036854775808L,
    ] {
    let buf = Buffer::Buffer()
    write_zigzag_varint(buf, value)
    let reader = @codec.Reader::new(buf.to_bytes())
    match read_zigzag_varint(reader) {
      Ok(back) => assert_eq(back, value)
      Err(e) => abort("round trip failed for \{value}: \{e}")
    }
    assert_eq(reader.remaining(), 0)
  }
  // the wire shape itself: zigzag maps 0→0x00, -1→0x01, 1→0x02
  let zero = Buffer::Buffer()
  write_zigzag_varint(zero, 0L)
  assert_eq(zero.to_bytes(), b"\x00")
  let neg_one = Buffer::Buffer()
  write_zigzag_varint(neg_one, -1L)
  assert_eq(neg_one.to_bytes(), b"\x01")
  let one = Buffer::Buffer()
  write_zigzag_varint(one, 1L)
  assert_eq(one.to_bytes(), b"\x02")
}

///|
test "a built batch parses back with offsets, keys, and timestamps" {
  let records = [
    krec("k1", "first", 1000L),
    krec("", "second", 1010L),
    krec("k3", "third", 1020L),
  ]
  let batch = build_batch(records, 1000L, false)
  // header shape: magic 2 at offset 16, CRC at 17, attributes at 21
  assert_eq(batch[16], 2)
  let parsed : Array[KafkaRecord] = []
  match parse_batches(batch, parsed) {
    Ok(_) => ()
    Err(e) => abort("parse failed: \{e}")
  }
  assert_eq(parsed.length(), 3)
  assert_eq(parsed[0].offset, 0L)
  assert_eq(parsed[2].offset, 2L)
  assert_eq(parsed[0].record.key, @utf8.encode("k1"))
  assert_eq(parsed[1].record.key.length(), 0) // null key round-trips as empty
  assert_eq(parsed[0].record.timestamp, 1000L)
  assert_eq(parsed[2].record.timestamp, 1020L)
  assert_eq(parsed[1].record.value, @utf8.encode("second"))
  // empty batches are legal on the wire and parse to nothing
  let empty : Array[KafkaRecord] = []
  match parse_batches(build_batch([], 5L, false), empty) {
    Ok(_) => assert_eq(empty.length(), 0)
    Err(e) => abort("empty batch failed: \{e}")
  }
}

///|
test "kafka record headers round-trip uncompressed and gzipped" {
  let records = [
    @protocol.Record::{
      timestamp: 1000L,
      key: @utf8.encode("k1"),
      value: @utf8.encode("v1"),
      headers: [
        (@utf8.encode("trace-id"), @utf8.encode("abc123")),
        (@utf8.encode("empty"), b""),
        (@utf8.encode("bin"), b"\x00\x01"),
      ],
    },
  ]
  for gzip in [false, true] {
    let batch = build_batch(records, 1000L, gzip)
    let parsed : Array[KafkaRecord] = []
    match parse_batches(batch, parsed) {
      Ok(_) => ()
      Err(e) => abort("header batch failed (gzip=\{gzip}): \{e}")
    }
    assert_eq(parsed.length(), 1)
    assert_eq(parsed[0].record.headers.length(), 3)
    assert_eq(parsed[0].record.headers[0].0, @utf8.encode("trace-id"))
    assert_eq(parsed[0].record.headers[0].1, @utf8.encode("abc123"))
    assert_eq(parsed[0].record.headers[1].0, @utf8.encode("empty"))
    assert_eq(parsed[0].record.headers[1].1.length(), 0)
    assert_eq(parsed[0].record.headers[2].1, b"\x00\x01")
  }
}

///|
test "a corrupted batch fails its CRC instead of parsing" {
  let batch = build_batch([krec("", "payload", 1L)], 1L, false)
  // flip the last byte: inside the CRC-covered region, and never
  // already 0xFF (an earlier draft patched a baseSequence -1 and the
  // "corruption" was a no-op — a test that cannot fail is not a test)
  let tampered = patch_byte(batch, batch.length() - 1, 0xFF)
  let out : Array[KafkaRecord] = []
  match parse_batches(tampered, out) {
    Ok(_) => abort("a corrupted batch parsed")
    Err(e) => assert_true(e.contains("CRC-32C"))
  }
}

///|
test "a batch that lies about gzip is refused at the container" {
  let batch = build_batch([krec("", "payload", 1L)], 1L, false)
  // set the gzip codec bit in the attributes (covered offset 21) and
  // recompute the CRC, so the ONLY objection left is that the records
  // section is not actually a compressed container
  let with_codec = patch_byte(batch, 22, 1)
  let covered = with_codec[21:with_codec.length()]
  let crc = @codec.crc32c_view(covered)
  let consistent = patch_u32(with_codec, 17, crc)
  let out : Array[KafkaRecord] = []
  match parse_batches(consistent, out) {
    Ok(_) => abort("a lying compressed batch parsed")
    Err(e) => assert_true(e.contains("failed to decompress"))
  }
}

///|
test "a snappy batch is refused by codec name" {
  let batch = build_batch([krec("", "payload", 1L)], 1L, false)
  let with_codec = patch_byte(batch, 22, 2)
  let covered = with_codec[21:with_codec.length()]
  let crc = @codec.crc32c_view(covered)
  let consistent = patch_u32(with_codec, 17, crc)
  let out : Array[KafkaRecord] = []
  match parse_batches(consistent, out) {
    Ok(_) => abort("a snappy batch parsed")
    Err(e) => {
      assert_true(e.contains("snappy"))
      assert_true(e.contains("not supported"))
    }
  }
}

///|
test "a gzip batch round trips through build and parse" {
  let batch = build_batch(
    [krec("key-one", "payload-one", 1L), krec("", "payload-two", 2L)],
    1L,
    true,
  )
  let out : Array[KafkaRecord] = []
  match parse_batches(batch, out) {
    Ok(_) => ()
    Err(e) => abort("our own gzip batch failed to parse: \{e}")
  }
  assert_eq(out.length(), 2)
  assert_eq(out[0].record.key, b"key-one")
  assert_eq(out[0].record.value, b"payload-one")
  assert_eq(out[1].record.value, b"payload-two")
}

///|
test "the compression query param parses into the url" {
  match parse_kafka_url("kafka://h:9092/t?compression=gzip") {
    Ok(url) => assert_true(url.gzip)
    Err(e) => abort("parse failed: \{e}")
  }
  match parse_kafka_url("kafka://h:9092/t") {
    Ok(url) => assert_true(!url.gzip)
    Err(e) => abort("parse failed: \{e}")
  }
}

///|
/// Request headers land in the request head, before Connection, in the order
/// they were given (the spec sorts them, so the wire bytes are deterministic).
test "request headers are written into the head" {
  let raw = build_http_request("GET", "h.example", 80, "/x", b"", [
    ("Accept-Profile", "ia_csc"),
    ("X-Trace", "abc"),
  ])
  let text = @utf8.decode_lossy(raw)
  assert_true(text.has_prefix("GET /x HTTP/1.1\r\nHost: h.example\r\n"))
  assert_true(text.contains("Accept-Profile: ia_csc\r\n"))
  assert_true(text.contains("X-Trace: abc\r\n"))
  // headers sit between Host and Connection, and the head ends with a blank line
  assert_true(text.contains("X-Trace: abc\r\nConnection: close\r\n\r\n"))
}

///|
test "http sink breaker opens, blocks, half-opens and resets" {
  let breaker = HttpSinkBreaker::new(2, 1000)
  assert_true(breaker.open_for(0L) is None)
  breaker.note(false, 10L)
  assert_eq(breaker.failures, 1)
  assert_true(breaker.open_for(100L) is None)
  breaker.note(false, 20L)
  assert_eq(breaker.failures, 2)
  assert_eq(breaker.open_for(1019L), Some(1L))
  // at the deadline the one half-open probe is allowed
  assert_true(breaker.open_for(1020L) is None)
  // a failed probe reopens for another cooldown
  breaker.note(false, 1021L)
  assert_eq(breaker.open_for(2020L), Some(1L))
  // a successful probe resets consecutive failures
  breaker.note(true, 2021L)
  assert_eq(breaker.failures, 0)
  assert_true(breaker.open_for(2021L) is None)
  // zero threshold means the breaker is disabled
  let off = HttpSinkBreaker::new(0, 0)
  off.note(false, 0L)
  assert_true(off.open_for(0L) is None)
}

///|
test "kafka partitions URL param is explicit, sorted, and exclusive" {
  match parse_kafka_url("kafka://broker/events?partitions=2,0,1") {
    Ok(target) => assert_eq(target.partitions, [0, 1, 2])
    Err(e) => abort("partitions URL rejected: \{e}")
  }
  assert_true(parse_kafka_url("kafka://broker/events?partitions=") is Err(_))
  assert_true(parse_kafka_url("kafka://broker/events?partitions=0,0") is Err(_))
  assert_true(parse_kafka_url("kafka://broker/events?partitions=-1") is Err(_))
  assert_true(parse_kafka_url("kafka://broker/events?partitions=x") is Err(_))
  assert_true(
    parse_kafka_url("kafka://broker/events?partitions=0,1&partition=0")
    is Err(_),
  )
  assert_true(parse_kafka_url("kafka://broker/events?partitions=all") is Err(_))
}

///|
test "kafka idempotent URL requires acks=all and is opt-in" {
  match parse_kafka_url("kafka://broker/events?acks=all&idempotent=true") {
    Ok(target) => assert_true(target.idempotent)
    Err(e) => abort("idempotent URL rejected: \{e}")
  }
  match parse_kafka_url("kafka://broker/events?acks=all&idempotent=false") {
    Ok(target) => assert_true(!target.idempotent)
    Err(e) => abort("non-idempotent URL rejected: \{e}")
  }
  assert_true(
    parse_kafka_url("kafka://broker/events?idempotent=true") is Err(_),
  )
  assert_true(
    parse_kafka_url("kafka://broker/events?acks=1&idempotent=true") is Err(_),
  )
  assert_true(
    parse_kafka_url("kafka://broker/events?acks=all&idempotent=yes") is Err(_),
  )
}

///|
test "C5b: kafka transactional and isolation URL options" {
  match
    parse_kafka_url(
      "kafka://broker/events?acks=all&transactional=true&transactional_id=tx-7",
    ) {
    Ok(target) => {
      assert_true(target.transactional)
      // a transactional producer is an idempotent producer with an id
      assert_true(target.idempotent)
      assert_eq(target.transactional_id, Some("tx-7"))
      assert_eq(target.isolation, None)
    }
    Err(e) => abort("transactional kafka URL rejected: \{e}")
  }
  match parse_kafka_url("kafka://broker/events?isolation=read_committed") {
    Ok(target) => {
      assert_eq(target.isolation, Some("read_committed"))
      assert_true(!target.transactional)
    }
    Err(e) => abort("isolation kafka URL rejected: \{e}")
  }
  match parse_kafka_url("kafka://broker/events?isolation=read_uncommitted") {
    Ok(target) => assert_eq(target.isolation, Some("read_uncommitted"))
    Err(e) => abort("read_uncommitted kafka URL rejected: \{e}")
  }
  // transactional requires acks=all and a transactional_id; an id without the
  // flag is refused rather than silently ignored, and isolation has only two
  // values
  assert_true(
    parse_kafka_url(
      "kafka://broker/events?acks=1&transactional=true&transactional_id=tx",
    )
    is Err(_),
  )
  assert_true(
    parse_kafka_url("kafka://broker/events?acks=all&transactional=true")
    is Err(_),
  )
  assert_true(
    parse_kafka_url("kafka://broker/events?acks=all&transactional_id=tx")
    is Err(_),
  )
  assert_true(
    parse_kafka_url(
      "kafka://broker/events?acks=all&transactional=true&transactional_id=",
    )
    is Err(_),
  )
  assert_true(
    parse_kafka_url("kafka://broker/events?isolation=snapshot") is Err(_),
  )
  // a transactional batch sets attributes bit 4 (0x10) at offset 21; a plain
  // batch leaves the attributes at 0
  let rec = krec("k", "v", 7L)
  let plain = build_batch_with_producer([rec], 7L, false, -1L, -1, -1, false)
  let txn = build_batch_with_producer([rec], 7L, false, 1000L, 0, 0, true)
  assert_eq(plain[21].to_int(), 0)
  assert_eq(plain[22].to_int(), 0)
  assert_eq(txn[21].to_int(), 0)
  assert_eq(txn[22].to_int(), 16)
}
