// SPDX-License-Identifier: Apache-2.0
// MQTT 3.1.1 client (P19): the subscription connector.
//
// Hand-rolled on top of net-native. The dependency rule (AGENTS §1:
// no third-party libraries; a connector's protocol client is exactly
// the kind of capability the platform is supposed to own) makes
// "write the client" the cheaper half of the trade: MQTT is a small
// binary protocol — a fixed header, a remaining-length varint, and a
// dozen control packets.
//
// Scope, stated as boundary rather than TODO: subscribe and publish at
// QoS 0. A subscription at QoS 0 makes the broker downgrade per
// min(publish, subscribe), so inbound traffic is QoS 0 — a defensive
// QoS 1 path still ACKs and skips its packet id rather than letting
// two bytes of packet id be read as payload. Outbound QoS 1 would need
// packet ids and PUBACK waits (candidate). No TLS, no will, no
// retained-message semantics, no auto-reconnect: a broken connection
// is a structured error, and retrying is the caller's business (the
// posture the cluster discipline already takes — failure is the next
// tick's problem, not a hidden retry loop).

///|
/// A parsed `mqtt://[user:pass@]host[:port]/topic` URL. The topic is
/// required — a subscription without a filter is not a subscription.
/// Credentials in the URL travel into the pipeline spec, which is
/// persisted (`topology.json`): prefer a trusted network or broker-side
/// ACLs, and know that a URL is not a secret store.
#derive(Debug)
pub(all) struct MqttUrl {
  host : String
  port : Int32
  topic : String
  user : String?
  password : String?
  /// mqtts:// requires ?ca=<bundle>; plain mqtt:// always verifies nothing.
  tls : Bool
  ca : String
  /// Requested subscription QoS (source) or publish QoS (sink); 0 or 1.
  qos : Int32
  /// Publish retain bit (sink).
  retain : Bool
  /// Last-will settings carried in CONNECT, optional.
  will_topic : String?
  will_payload : String?
  will_qos : Int32
  will_retain : Bool
}

///|
fn mqtt_bool_value(value : String) -> Bool? {
  if value == "1" || value == "true" {
    Some(true)
  } else if value == "0" || value == "false" {
    Some(false)
  } else {
    None
  }
}

///|
pub fn parse_mqtt_url(url : String) -> Result[MqttUrl, String] {
  let (tls, skip) = if url.has_prefix("mqtts://") {
    (true, 8)
  } else if url.has_prefix("mqtt://") {
    (false, 7)
  } else {
    return Err("url must start with mqtt:// or mqtts://")
  }
  let rest = url[skip:url.length()].to_owned()
  let (authority, path_query) = match rest.split_once("/") {
    Some((authority, path)) => (authority.to_owned(), path.to_owned())
    None => return Err("mqtt url needs a topic: mqtt://host:port/topic")
  }
  let (topic, query) = match path_query.split_once("?") {
    Some((topic, query)) => (topic.to_owned(), query.to_owned())
    None => (path_query, "")
  }
  if authority.length() == 0 || topic.length() == 0 {
    return Err(
      "mqtt url needs both an authority and a topic: mqtt://[user:pass@]host[:port]/topic",
    )
  }
  let (user, password) = match authority.split_once("@") {
    Some((userinfo, _)) =>
      match userinfo.split_once(":") {
        Some((user, password)) =>
          (Some(user.to_owned()), Some(password.to_owned()))
        None => (Some(userinfo.to_owned()), None)
      }
    None => (None, None)
  }
  let hostport = match authority.split_once("@") {
    Some((_, hostport)) => hostport.to_owned()
    None => authority
  }
  let (host, port) = match hostport.rev_split_once(":") {
    Some((host, port)) =>
      match (Ok(@string.parse_int(port.to_owned())) catch { e => Err(e) }) {
        Ok(port) =>
          if port <= 0 || port > 65535 {
            return Err("bad port in mqtt url: \{port}")
          } else {
            (host.to_owned(), port)
          }
        Err(_) => return Err("bad port in mqtt url")
      }
    None => (hostport, if tls { 8883 } else { 1883 })
  }
  if host.length() == 0 {
    return Err("mqtt url needs a host")
  }
  let mut ca = ""
  let mut qos = 0
  let mut retain = false
  let mut will_topic : String? = None
  let mut will_payload : String? = None
  let mut will_qos = 0
  let mut will_retain = false
  if query.length() > 0 {
    for pair in query.split("&") {
      if pair.length() == 0 {
        continue
      }
      let (key, value) = match pair.split_once("=") {
        Some((key, value)) => (key.to_owned(), value.to_owned())
        None => (pair.to_owned(), "")
      }
      match key {
        "ca" =>
          if value.length() == 0 {
            return Err("mqtt ca must be non-empty")
          } else {
            ca = value
          }
        "qos" =>
          match
            (Ok(@string.parse_int(value[0:value.length()])) catch {
              e => Err(e)
            }) {
            Ok(n) if n == 0 || n == 1 => qos = n
            _ => return Err("mqtt qos must be 0 or 1")
          }
        "retain" =>
          match mqtt_bool_value(value) {
            Some(value) => retain = value
            None => return Err("mqtt retain must be 0/1/true/false")
          }
        "will_topic" =>
          if value.length() == 0 {
            return Err("mqtt will_topic must not be empty")
          } else {
            will_topic = Some(value)
          }
        "will_payload" => will_payload = Some(value)
        "will_qos" =>
          match
            (Ok(@string.parse_int(value[0:value.length()])) catch {
              e => Err(e)
            }) {
            Ok(n) if n == 0 || n == 1 => will_qos = n
            _ => return Err("mqtt will_qos must be 0 or 1")
          }
        "will_retain" =>
          match mqtt_bool_value(value) {
            Some(value) => will_retain = value
            None => return Err("mqtt will_retain must be 0/1/true/false")
          }
        _ => return Err("unknown mqtt url parameter \{key}")
      }
    }
  }
  if tls && ca.length() == 0 {
    return Err(
      "mqtts needs a trust anchor: add ?ca=<bundle> (no implicit system store)",
    )
  }
  if !tls && ca.length() > 0 {
    return Err("mqtt ?ca= is only valid with mqtts://")
  }
  if will_topic is None &&
    (will_payload is Some(_) || will_qos > 0 || will_retain) {
    return Err("mqtt will_payload/will_qos/will_retain require will_topic")
  }
  Ok(MqttUrl::{
    host,
    port,
    topic,
    user,
    password,
    tls,
    ca,
    qos,
    retain,
    will_topic,
    will_payload,
    will_qos,
    will_retain,
  })
}

// ---------------------------------------------------------------------------
// Packet encoding

///|
/// The MQTT remaining-length varint: 7 bits per byte, high bit marks a
/// continuation, at most four bytes (268 435 455).
fn encode_remaining_length(len : Int32) -> Bytes {
  let out = Buffer::Buffer()
  let mut value = len
  while true {
    let mut digit = value % 128
    value = value / 128
    if value > 0 {
      digit = digit | 0x80
    }
    out.write_byte(digit.to_byte())
    if value == 0 {
      break
    }
  }
  out.to_bytes()
}

///|
fn mqtt_packet(type_flags : Int32, body : Bytes) -> Bytes {
  let out = Buffer::Buffer()
  out.write_byte(type_flags.to_byte())
  out.write_bytes(encode_remaining_length(body.length()))
  out.write_bytes(body)
  out.to_bytes()
}

///|
/// An MQTT UTF-8 string: two big-endian length bytes, then the bytes.
fn write_mqtt_string(buf : Buffer, text : String) -> Unit {
  let bytes = @utf8.encode(text[0:text.length()])
  buf.write_byte((bytes.length() >> 8).to_byte())
  buf.write_byte((bytes.length() & 0xFF).to_byte())
  buf.write_bytes(bytes)
}

///|
fn build_connect(
  client_id : String,
  user : String?,
  password : String?,
  will_topic : String?,
  will_payload : String?,
  will_qos : Int32,
  will_retain : Bool,
) -> Bytes {
  let body = Buffer::Buffer()
  write_mqtt_string(body, "MQTT")
  body.write_byte(b'\x04') // protocol level 4 = MQTT 3.1.1
  let mut flags = 0x02 // clean session: this client owns no session state
  if user is Some(_) {
    flags = flags | 0x80
  }
  if password is Some(_) {
    flags = flags | 0x40
  }
  if will_topic is Some(_) {
    flags = flags | 0x04
    flags = flags | ((will_qos & 0x03) << 3)
    if will_retain {
      flags = flags | 0x20
    }
  }
  body.write_byte(flags.to_byte())
  body.write_byte(b'\x00') // keepalive 30 s, big-endian
  body.write_byte(b'\x1e')
  write_mqtt_string(body, client_id)
  match will_topic {
    Some(topic) => {
      write_mqtt_string(body, topic)
      match will_payload {
        Some(payload) => write_mqtt_string(body, payload)
        None => write_mqtt_string(body, "")
      }
    }
    None => ()
  }
  match user {
    Some(user) => write_mqtt_string(body, user)
    None => ()
  }
  match password {
    Some(password) => write_mqtt_string(body, password)
    None => ()
  }
  mqtt_packet(0x10, body.to_bytes())
}

///|
fn build_subscribe(packet_id : Int32, topic : String, qos : Int32) -> Bytes {
  let body = Buffer::Buffer()
  body.write_byte((packet_id >> 8).to_byte())
  body.write_byte((packet_id & 0xFF).to_byte())
  write_mqtt_string(body, topic)
  body.write_byte((qos & 0x01).to_byte()) // requested QoS 0 or 1
  mqtt_packet(0x82, body.to_bytes())
}

///|
fn build_publish(
  topic : String,
  payload : Bytes,
  qos : Int32,
  packet_id : Int32,
  retain : Bool,
) -> Bytes {
  let body = Buffer::Buffer()
  write_mqtt_string(body, topic)
  if qos > 0 {
    body.write_byte((packet_id >> 8).to_byte())
    body.write_byte((packet_id & 0xFF).to_byte())
  }
  body.write_bytes(payload)
  let flags = 0x30 | ((qos & 0x03) << 1) | (if retain { 1 } else { 0 })
  mqtt_packet(flags, body.to_bytes())
}

///|
fn build_puback(packet_id : Int32) -> Bytes {
  let body = Buffer::Buffer()
  body.write_byte((packet_id >> 8).to_byte())
  body.write_byte((packet_id & 0xFF).to_byte())
  mqtt_packet(0x40, body.to_bytes())
}

///|
fn read_uint16_be(bytes : Bytes, at : Int32) -> Int32 {
  (bytes[at].to_int() << 8) | bytes[at + 1].to_int()
}

// ---------------------------------------------------------------------------
// Transport: plaintext blocking socket or a non-blocking TLS session

///|
priv enum MqttTransport {
  Plain(@net.TcpStream)
  Tls(@net.TcpStream, @tls.TlsContext, @tls.TlsSession)
}

///|
fn mqtt_now_ms() -> Int64 {
  @env.now().reinterpret_as_int64()
}

///|
fn mqtt_transport_close(transport : MqttTransport) -> Unit {
  match transport {
    Plain(stream) => {
      let _ = stream.close()
    }
    Tls(stream, context, session) => {
      session.close()
      let _ = stream.close()
      context.free()
    }
  }
}

///|
fn mqtt_transport_send_all(
  transport : MqttTransport,
  data : Bytes,
  timeout_ms : Int32,
) -> Result[Unit, String] {
  match transport {
    Plain(stream) => {
      match stream.set_send_timeout_ms(timeout_ms) {
        Ok(_) => ()
        Err(e) => return Err("set send timeout: \{e}")
      }
      match stream.send_all(data) {
        Ok(_) => Ok(())
        Err(e) => Err("\{e}")
      }
    }
    Tls(_, _, session) => {
      let deadline = mqtt_now_ms() + timeout_ms.to_int64()
      let mut sent = 0
      while sent < data.length() {
        match session.write_some(data[sent:data.length()].to_owned()) {
          Ok(Some(n)) =>
            if n <= 0 {
              return Err("TLS write made no progress")
            } else {
              sent += n
            }
          Ok(None) => {
            let left = deadline - mqtt_now_ms()
            if left <= 0L {
              return Err("TLS write timed out")
            }
            let wait = if left > 50L { 50 } else { left.to_int() }
            let _ = @net.poll_fds([session.fd()], wait, true)
          }
          Err(e) => return Err(e)
        }
      }
      Ok(())
    }
  }
}

///|
fn mqtt_transport_recv_some(
  transport : MqttTransport,
  buf : FixedArray[Byte],
  len : Int32,
  timeout_ms : Int32,
) -> Result[Int32?, String] {
  match transport {
    Plain(stream) => {
      match stream.set_recv_timeout_ms(timeout_ms) {
        Ok(_) => ()
        Err(e) => return Err("set recv timeout: \{e}")
      }
      match stream.recv(buf, len) {
        Ok(n) => Ok(Some(n))
        Err(TimedOut) => Ok(None)
        Err(e) => Err("recv: \{e}")
      }
    }
    Tls(_, _, session) => {
      let deadline = mqtt_now_ms() + timeout_ms.to_int64()
      while true {
        let left = deadline - mqtt_now_ms()
        if session.pending() == 0 && left <= 0L {
          return Ok(None)
        }
        match session.read_some(buf, len) {
          Ok(Some(n)) => return Ok(Some(n))
          Ok(None) => {
            if mqtt_now_ms() >= deadline {
              return Ok(None)
            }
            let wait = if left > 50L { 50 } else { 50 }
            let _ = @net.poll_fds([session.fd()], wait, false)
          }
          Err(e) => return Err(e)
        }
      } nobreak {
        Err("unreachable: TLS receive loop returns on data or deadline")
      }
    }
  }
}

///|
fn mqtt_open_transport(broker : MqttUrl) -> Result[MqttTransport, String] {
  let stream = match @net.TcpStream::connect(broker.host, broker.port) {
    Ok(stream) => stream
    Err(e) => return Err("connect \{broker.host}:\{broker.port}: \{e}")
  }
  if !broker.tls {
    return Ok(Plain(stream))
  }
  let context = match @tls.client_context(broker.ca, None, None) {
    Ok(context) => context
    Err(e) => {
      let _ = stream.close()
      return Err(e)
    }
  }
  match stream.set_nonblocking(true) {
    Ok(_) => ()
    Err(e) => {
      context.free()
      let _ = stream.close()
      return Err("mqtt TLS nonblocking: \{e}")
    }
  }
  let session = match context.attach(stream.raw_fd()) {
    Ok(session) => session
    Err(e) => {
      context.free()
      let _ = stream.close()
      return Err(e)
    }
  }
  session.set_host(broker.host)
  let deadline = mqtt_now_ms() + 2000L
  let mut done = false
  let mut failure = ""
  while !done {
    match session.connect() {
      Ok(Done) => done = true
      Ok(Pending(want_write)) => {
        let _ = @net.poll_fds([session.fd()], 50, want_write)
        if mqtt_now_ms() >= deadline {
          failure = "TLS handshake timed out"
          break
        }
      }
      Err(e) => {
        failure = e
        break
      }
    }
  }
  if !done {
    session.close()
    let _ = stream.close()
    context.free()
    return Err("MQTT TLS to \{broker.host}:\{broker.port}: \{failure}")
  }
  Ok(Tls(stream, context, session))
}

// ---------------------------------------------------------------------------
// Packet reading

///|
fn mqtt_read_exact(
  transport : MqttTransport,
  n : Int32,
) -> Result[Bytes, String] {
  let out = Buffer::Buffer()
  let chunk : FixedArray[Byte] = FixedArray::make(n, b'\x00')
  let mut need = n
  while need > 0 {
    match mqtt_transport_recv_some(transport, chunk, need, 2000) {
      Ok(None) => return Err("broker stalled mid-packet")
      Ok(Some(0)) => return Err("connection closed mid-packet")
      Ok(Some(got)) => {
        out.write_bytes(Bytes::from_fixedarray(chunk, len=got)[0:got])
        need -= got
      }
      Err(e) => return Err("\{e}")
    }
  }
  Ok(out.to_bytes())
}

///|
/// One control packet as `(type_flags, body)`, or `None` when the socket is
/// quiet for the requested first-byte deadline. Only the first byte may time
/// out; after that a stall is a broken packet.
fn mqtt_read_packet(
  transport : MqttTransport,
  quiet_timeout_ms : Int32,
) -> Result[(Int32, Bytes)?, String] {
  let head : FixedArray[Byte] = FixedArray::make(1, b'\x00')
  match mqtt_transport_recv_some(transport, head, 1, quiet_timeout_ms) {
    Ok(None) => return Ok(None)
    Ok(Some(0)) => return Err("broker closed the connection")
    Ok(Some(_)) => ()
    Err(e) => return Err("\{e}")
  }
  let first = head[0].to_int()
  let mut remaining = 0
  let mut multiplier = 1
  let mut digits = 0
  while true {
    let length_byte = match mqtt_read_exact(transport, 1) {
      Ok(bytes) => bytes[0].to_int()
      Err(e) => return Err(e)
    }
    remaining = remaining + (length_byte & 0x7F) * multiplier
    multiplier = multiplier * 128
    digits += 1
    if (length_byte & 0x80) == 0 {
      break
    }
    if digits == 4 {
      return Err("remaining length overflows four bytes")
    }
  }
  match mqtt_read_exact(transport, remaining) {
    Ok(body) => Ok(Some((first, body)))
    Err(e) => Err(e)
  }
}

// ---------------------------------------------------------------------------
// The connector pair

///|
/// How a publish is decoded: topic, payload, and its QoS (from the fixed
/// header's low bits, so the body parser knows whether a packet id sits
/// between the topic and the payload).
priv struct Publish {
  topic : String
  payload : Bytes
  qos : Int32
  packet_id : Int32
}

///|
fn decode_publish(type_flags : Int32, body : Bytes) -> Result[Publish, String] {
  if body.length() < 2 {
    return Err("publish shorter than its topic length")
  }
  let topic_len = read_uint16_be(body, 0)
  if body.length() < 2 + topic_len {
    return Err("publish topic runs past the packet")
  }
  let topic = @utf8.decode_lossy(body[2:2 + topic_len])
  let qos = (type_flags >> 1) & 0x03
  let mut payload_at = 2 + topic_len
  let mut packet_id = 0
  if qos > 0 {
    if body.length() < payload_at + 2 {
      return Err("publish missing its packet id")
    }
    packet_id = read_uint16_be(body, payload_at)
    payload_at += 2
  }
  Ok(Publish::{
    topic,
    payload: body[payload_at:body.length()].to_owned(),
    qos,
    packet_id,
  })
}

///|
/// A source's connection state: one broker session, reused across pulls. A
/// session that was established and then drops may be reopened once within
/// the same pull; an initial connect failure remains a structured error.
priv struct MqttSourceState {
  mut transport : MqttTransport?
  mut last_io_ms : Int64
}

///|
/// MQTT source: subscribe once, then each pull drains whatever the broker has
/// sent and says `Quiet` when nothing arrived before the read deadline. The
/// record timestamp is the arrival time. `?qos=1` subscribes at QoS 1 (the
/// inbound PUBLISH is PUBACKed); `?will_*` is sent in CONNECT.
pub fn mqtt_source(url : String) -> Source {
  let parsed = parse_mqtt_url(url)
  let state = MqttSourceState::{ transport: None, last_io_ms: 0L, }
  Source::{
    name: "mqtt:\{url}",
    retryable: false,
    pull: fn() {
      let broker = match parsed {
        Ok(broker) => broker
        Err(e) => return Err(e)
      }
      let records : Array[@protocol.Record] = []
      let mut reconnects = 0
      let mut last_error = ""
      while true {
        let transport = match state.transport {
          Some(transport) => transport
          None => {
            let opened = match mqtt_connect(broker, "moonflux-source", true) {
              Ok(transport) => transport
              Err(e) => {
                if records.length() > 0 {
                  return Ok(Records(records))
                }
                return Err(e)
              }
            }
            state.transport = Some(opened)
            state.last_io_ms = mqtt_now_ms()
            opened
          }
        }
        let now = mqtt_now_ms()
        let mut connection_failed = false
        if now - state.last_io_ms > 10000L {
          match mqtt_transport_send_all(transport, b"\xc0\x00", 2000) {
            Ok(_) => state.last_io_ms = now
            Err(e) => {
              last_error = e
              connection_failed = true
            }
          }
        }
        if !connection_failed {
          let mut quiet = false
          while !quiet {
            match mqtt_read_packet(transport, 300) {
              Ok(None) => quiet = true
              Ok(Some((type_flags, body))) => {
                state.last_io_ms = mqtt_now_ms()
                let packet_type = (type_flags >> 4) & 0x0F
                if packet_type == 3 {
                  match decode_publish(type_flags, body) {
                    Ok(publish) => {
                      if publish.qos == 1 {
                        match
                          mqtt_transport_send_all(
                            transport,
                            build_puback(publish.packet_id),
                            2000,
                          ) {
                          Ok(_) => ()
                          Err(e) => {
                            last_error = e
                            connection_failed = true
                            quiet = true
                          }
                        }
                      }
                      records.push(@protocol.Record::{
                        timestamp: mqtt_now_ms(),
                        key: b"",
                        value: publish.payload,
                        headers: [],
                      })
                    }
                    Err(e) => return Err("bad publish: \{e}")
                  }
                }
              }
              Err(e) => {
                last_error = e
                connection_failed = true
                quiet = true
              }
            }
          }
        }
        if connection_failed {
          mqtt_transport_close(transport)
          state.transport = None
          if reconnects == 0 {
            reconnects = 1
            continue
          }
          if records.length() > 0 {
            return Ok(Records(records))
          }
          return Err(last_error)
        }
        break
      }
      if records.length() > 0 {
        Ok(Records(records))
      } else {
        Ok(Quiet)
      }
    },
  }
}

///|
/// A sink's connection state (one session, reused across flushes).
priv struct MqttSinkState {
  mut transport : MqttTransport?
  mut next_packet_id : Int32
}

///|
fn mqtt_wait_puback(
  transport : MqttTransport,
  packet_id : Int32,
  timeout_ms : Int32,
) -> Result[Unit, String] {
  let deadline = mqtt_now_ms() + timeout_ms.to_int64()
  while true {
    let left = deadline - mqtt_now_ms()
    if left <= 0L {
      return Err("timed out waiting for PUBACK")
    }
    let wait = if left > 50L { 50 } else { left.to_int() }
    match mqtt_read_packet(transport, wait) {
      Ok(None) => ()
      Ok(Some((type_flags, body))) =>
        if ((type_flags >> 4) & 0x0F) == 4 &&
          body.length() >= 2 &&
          read_uint16_be(body, 0) == packet_id {
          return Ok(())
        }
      Err(e) => return Err(e)
    }
  } nobreak {
    Err("unreachable: PUBACK wait returns on match or timeout")
  }
}

///|
/// MQTT sink: publish each record's value. `?qos=1` assigns a packet id and
/// waits for PUBACK; `?retain=1` sets the retain bit. A broken established
/// session is reconnected once for the current record; a reconnect failure
/// (or an initial connect failure) is returned to the pipeline.
pub fn mqtt_sink(url : String) -> Sink {
  let parsed = parse_mqtt_url(url)
  let state = MqttSinkState::{ transport: None, next_packet_id: 1, }
  Sink::{
    name: "mqtt-publish:\{url}",
    flush: fn(records) {
      let broker = match parsed {
        Ok(broker) => broker
        Err(e) => return Err(e)
      }
      for record in records {
        let mut reconnects = 0
        while true {
          let transport = match state.transport {
            Some(transport) => transport
            None => {
              let opened = match mqtt_connect(broker, "moonflux-sink", false) {
                Ok(transport) => transport
                Err(e) => return Err(e)
              }
              state.transport = Some(opened)
              opened
            }
          }
          let packet_id = if broker.qos == 1 {
            let current = state.next_packet_id
            state.next_packet_id = if current >= 65535 {
              1
            } else {
              current + 1
            }
            current
          } else {
            0
          }
          let packet = build_publish(
            broker.topic,
            record.value,
            broker.qos,
            packet_id,
            broker.retain,
          )
          let outcome = match mqtt_transport_send_all(transport, packet, 2000) {
            Ok(_) =>
              if broker.qos == 1 {
                mqtt_wait_puback(transport, packet_id, 2000)
              } else {
                Ok(())
              }
            Err(e) => Err(e)
          }
          match outcome {
            Ok(_) => break
            Err(e) => {
              mqtt_transport_close(transport)
              state.transport = None
              if reconnects == 0 {
                reconnects = 1
              } else {
                return Err("publish: \{e}")
              }
            }
          }
        }
      }
      Ok(())
    },
  }
}

///|
/// Opens the session: TCP/TLS connect, CONNECT/CONNACK, optional SUBSCRIBE,
/// and returns the transport. A failed handshake closes every handle it
/// acquired before returning the structured reason.
fn mqtt_connect(
  broker : MqttUrl,
  role : String,
  subscribe : Bool,
) -> Result[MqttTransport, String] {
  let transport = match mqtt_open_transport(broker) {
    Ok(transport) => transport
    Err(e) => return Err(e)
  }
  let client_id = "\{role}-\{@env.now()}"
  match
    mqtt_transport_send_all(
      transport,
      build_connect(
        client_id,
        broker.user,
        broker.password,
        broker.will_topic,
        broker.will_payload,
        broker.will_qos,
        broker.will_retain,
      ),
      2000,
    ) {
    Ok(_) => ()
    Err(e) => {
      mqtt_transport_close(transport)
      return Err("send CONNECT: \{e}")
    }
  }
  match mqtt_read_packet(transport, 2000) {
    Ok(Some((type_flags, body))) =>
      if ((type_flags >> 4) & 0x0F) != 2 || body.length() < 2 {
        mqtt_transport_close(transport)
        return Err("expected CONNACK, got packet type \{type_flags >> 4}")
      } else if body[1].to_int() != 0 {
        let code = body[1].to_int()
        mqtt_transport_close(transport)
        return Err("broker refused CONNECT (code \{code})")
      }
    Ok(None) => {
      mqtt_transport_close(transport)
      return Err("broker said nothing to CONNECT")
    }
    Err(e) => {
      mqtt_transport_close(transport)
      return Err(e)
    }
  }
  if subscribe {
    match
      mqtt_transport_send_all(
        transport,
        build_subscribe(1, broker.topic, broker.qos),
        2000,
      ) {
      Ok(_) => ()
      Err(e) => {
        mqtt_transport_close(transport)
        return Err("send SUBSCRIBE: \{e}")
      }
    }
    match mqtt_read_packet(transport, 2000) {
      Ok(Some((type_flags, body))) =>
        if ((type_flags >> 4) & 0x0F) != 9 || body.length() < 3 {
          mqtt_transport_close(transport)
          return Err("expected SUBACK, got packet type \{type_flags >> 4}")
        } else if body[2].to_int() == 0x80 {
          mqtt_transport_close(transport)
          return Err("broker refused the subscription to \{broker.topic}")
        }
      Ok(None) => {
        mqtt_transport_close(transport)
        return Err("broker said nothing to SUBSCRIBE")
      }
      Err(e) => {
        mqtt_transport_close(transport)
        return Err(e)
      }
    }
  }
  Ok(transport)
}
