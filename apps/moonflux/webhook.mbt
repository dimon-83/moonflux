// SPDX-License-Identifier: Apache-2.0
// HTTP inbound webhook receiver: a small, independent adapter that accepts a
// JSON/NDJSON/raw POST and appends it to a Moonflux topic. It is deliberately
// a bridge, not a pipeline source: the topic is the queue, and the receiver
// answers only after the append succeeded (at-least-once, no sender dedup).

///|
const WEBHOOK_MAX_HEADER_BYTES : Int32 = 65536

///|
const WEBHOOK_MAX_BODY_BYTES : Int32 = 4194304

///|
const WEBHOOK_MAX_RECORDS : Int32 = 10000

///|
const WEBHOOK_MAX_CONNECTIONS : Int32 = 64

///|
priv struct WebhookConfig {
  data_dir : String
  control : String?
  topic : String
  path : String
  format : String
  secret : String
  link : PeerLink
}

///|
priv struct WebhookConn {
  stream : @net.TcpStream
  mut buffer : Bytes
  mut closed : Bool
}

///|
fn webhook_append_bytes(existing : Bytes, extra : Bytes) -> Bytes {
  if existing.length() == 0 {
    return extra
  }
  let buf = @buffer.Buffer::Buffer()
  buf.write_bytes(existing)
  buf.write_bytes(extra)
  buf.to_bytes()
}

///|
fn webhook_find_bytes(haystack : Bytes, needle : Bytes) -> Int32? {
  if needle.length() == 0 {
    return Some(0)
  }
  if haystack.length() < needle.length() {
    return None
  }
  let limit = haystack.length() - needle.length() + 1
  for i in 0..<limit {
    let mut same = true
    for j in 0..<needle.length() {
      if haystack[i + j] != needle[j] {
        same = false
        break
      }
    }
    if same {
      return Some(i)
    }
  }
  None
}

///|
fn webhook_http_response(
  status : Int32,
  content_type : String,
  body : String,
) -> Bytes {
  let reason = match status {
    200 => "OK"
    202 => "Accepted"
    400 => "Bad Request"
    401 => "Unauthorized"
    404 => "Not Found"
    405 => "Method Not Allowed"
    413 => "Payload Too Large"
    415 => "Unsupported Media Type"
    503 => "Service Unavailable"
    _ => "Error"
  }
  @utf8.encode(
    "HTTP/1.1 \{status} \{reason}\r\nContent-Type: \{content_type}\r\nContent-Length: \{body.length()}\r\nConnection: close\r\n\r\n\{body}",
  )
}

///|
fn webhook_respond(
  conn : WebhookConn,
  status : Int32,
  content_type : String,
  body : String,
) -> Unit {
  if conn.closed {
    return
  }
  let _ = conn.stream.set_nonblocking(false)
  let _ = conn.stream.set_send_timeout_ms(2000)
  let _ = conn.stream.send_all(
    webhook_http_response(status, content_type, body),
  )
  let _ = conn.stream.close()
  conn.closed = true
}

///|
fn webhook_close(conn : WebhookConn) -> Unit {
  if conn.closed {
    return
  }
  let _ = conn.stream.close()
  conn.closed = true
}

///|
fn webhook_secret_ok(head : String, secret : String) -> Bool {
  let bearer = match http_header(head, "Authorization") {
    Some(value) if value.has_prefix("Bearer ") =>
      Some(value[7:value.length()].to_owned())
    _ => None
  }
  let header = http_header(head, "X-Webhook-Secret")
  let candidate = match bearer {
    Some(value) => Some(value)
    None => header
  }
  match candidate {
    Some(value) => @auth.constant_time_eq(value, secret)
    None => false
  }
}

///|
fn webhook_records(
  format : String,
  key : String,
  body : Bytes,
  now : Int64,
) -> Result[Array[@protocol.Record], String] {
  let records : Array[@protocol.Record] = []
  let key_bytes = @utf8.encode(key)
  if format == "raw" {
    if body.length() == 0 {
      return Err("empty webhook body")
    }
    records.push(@protocol.Record::{
      timestamp: now,
      key: key_bytes,
      value: body,
      headers: [],
    })
  } else if format == "json" {
    let text = @utf8.decode_lossy(body[0:body.length()])
    let doc = match (Ok(@json.parse(text)) catch { e => Err(e) }) {
      Ok(doc) => doc
      Err(_) => return Err("body is not valid JSON")
    }
    let items : Array[Json] = match doc {
      Array(items) => items
      _ => {
        let one : Array[Json] = []
        one.push(doc)
        one
      }
    }
    for item in items {
      let value = match item {
        String(s) => @utf8.encode(s)
        _ => @utf8.encode(item.stringify())
      }
      records.push(@protocol.Record::{
        timestamp: now,
        key: key_bytes,
        value,
        headers: [],
      })
    }
  } else {
    let text = @utf8.decode_lossy(body[0:body.length()])
    for line in text.split("\n") {
      let line = line.to_owned().trim().to_owned()
      if line.length() == 0 {
        continue
      }
      match (Ok(@json.parse(line)) catch { e => Err(e) }) {
        Ok(_) => ()
        Err(_) => return Err("an NDJSON line is not valid JSON")
      }
      records.push(@protocol.Record::{
        timestamp: now,
        key: key_bytes,
        value: @utf8.encode(line),
        headers: [],
      })
    }
  }
  if records.length() == 0 {
    return Err("no records in webhook body")
  }
  if records.length() > WEBHOOK_MAX_RECORDS.to_int() {
    return Err("webhook body has too many records")
  }
  for record in records {
    match @protocol.record_size_violation(record) {
      Some(reason) => return Err(reason)
      None => ()
    }
  }
  Ok(records)
}

///|
fn webhook_append(
  cfg : WebhookConfig,
  records : Array[@protocol.Record],
) -> Result[Unit, String] {
  match cfg.control {
    Some(sc) =>
      match append_to_cluster(sc, cfg.topic, records, cfg.link) {
        Ok(_) => Ok(())
        Err(e) => Err(e)
      }
    None => {
      let log = match open_topic_log(cfg.data_dir, cfg.topic) {
        Ok(log) => log
        Err(e) => return Err(e)
      }
      match log.append(records) {
        Ok(_) => Ok(())
        Err(e) => Err("\{e}")
      }
    }
  }
}

///|
fn webhook_content_length(head : String) -> Result[Int32, String] {
  match http_header(head, "Transfer-Encoding") {
    Some(_) =>
      return Err(
        "chunked transfer encoding is not supported; send Content-Length",
      )
    None => ()
  }
  match http_header(head, "Content-Length") {
    None => Ok(0)
    Some(text) =>
      match
        (Ok(@string.parse_int(text[0:text.length()])) catch { e => Err(e) }) {
        Ok(length) if length >= 0 && length <= WEBHOOK_MAX_BODY_BYTES =>
          Ok(length)
        Ok(_) => Err("Content-Length is too large")
        Err(_) => Err("Content-Length is not a non-negative integer")
      }
  }
}

///|
fn webhook_try_handle(cfg : WebhookConfig, conn : WebhookConn) -> Unit {
  let sep = match webhook_find_bytes(conn.buffer, b"\r\n\r\n") {
    Some(sep) => sep
    None => {
      if conn.buffer.length() > WEBHOOK_MAX_HEADER_BYTES {
        webhook_respond(
          conn, 413, "text/plain", "webhook request headers are too large\n",
        )
      }
      return
    }
  }
  let head = @utf8.decode_lossy(conn.buffer[0:sep])
  let content_length = match webhook_content_length(head) {
    Ok(length) => length
    Err(e) => {
      if e.contains("too large") {
        webhook_respond(conn, 413, "text/plain", "\{e}\n")
      } else {
        webhook_respond(conn, 400, "text/plain", "\{e}\n")
      }
      return
    }
  }
  let body_start = sep + 4
  let total = body_start + content_length
  if conn.buffer.length() < total {
    return
  }
  let body = conn.buffer[body_start:total].to_owned()
  let first_end = match head.find("\r\n") {
    Some(index) => index
    None => head.length()
  }
  let first = head[0:first_end].to_owned()
  let (verb, rest) = match first.split_once(" ") {
    Some((verb, rest)) => (verb.to_owned(), rest.to_owned())
    None => {
      webhook_respond(conn, 400, "text/plain", "bad request line\n")
      return
    }
  }
  let target = match rest.split_once(" ") {
    Some((target, _)) => target.to_owned()
    None => rest
  }
  let path = match target.split_once("?") {
    Some((path, _)) => path.to_owned()
    None => target
  }
  if verb != "POST" {
    webhook_respond(conn, 405, "text/plain", "webhook only accepts POST\n")
    return
  }
  if path != cfg.path {
    webhook_respond(conn, 404, "text/plain", "webhook path not found\n")
    return
  }
  if !webhook_secret_ok(head, cfg.secret) {
    webhook_respond(conn, 401, "text/plain", "unauthorized webhook\n")
    return
  }
  let key = match http_header(head, "X-Moonflux-Key") {
    Some(value) => value
    None => ""
  }
  let now = @env.now().reinterpret_as_int64()
  let records = match webhook_records(cfg.format, key, body, now) {
    Ok(records) => records
    Err(e) => {
      webhook_respond(conn, 400, "text/plain", "\{e}\n")
      return
    }
  }
  match webhook_append(cfg, records) {
    Ok(_) =>
      webhook_respond(
        conn,
        202,
        "application/json",
        "{\"accepted\":\{records.length()}}\n",
      )
    Err(e) => {
      warn("webhook: append to \{cfg.topic}: \{e}\n")
      webhook_respond(conn, 503, "text/plain", "could not append to topic\n")
    }
  }
}

///|
/// `moonflux webhook --listen host:port --topic T (--data-dir D | --control SC)
///   [--secret S] [--path /webhook] [--format json|ndjson|raw]`
fn cmd_webhook(argv : Array[String]) -> Unit {
  let flags = parse_flags(argv)
  let listen = flags.require("listen")
  let topic = flags.require("topic")
  if !@spec.valid_topic_name(topic) {
    fail("--topic must be a valid topic name (1..128 of [a-z0-9._-])")
  }
  let data_dir = flags.get("data-dir")
  let control = flags.get("control")
  if data_dir.is_some() == control.is_some() {
    fail(
      "webhook needs exactly one of --data-dir DIR (local topic) or --control SC (cluster topic)",
    )
  }
  let secret = match flags.get("secret") {
    Some(text) => text
    None =>
      match @env.get_env_var("MOONFLUX_WEBHOOK_SECRET") {
        Some(text) => text
        None =>
          fail(
            "webhook requires a shared secret: set --secret or MOONFLUX_WEBHOOK_SECRET",
          )
      }
  }
  if secret.length() == 0 {
    fail("webhook secret must not be empty")
  }
  let path = flags.get("path") |> unwrap_or("/webhook")
  if !path.has_prefix("/") {
    fail("--path must start with /")
  }
  let format = flags.get("format") |> unwrap_or("json")
  if format != "json" && format != "ndjson" && format != "raw" {
    fail("--format expects json, ndjson or raw, got \{format}")
  }
  let (host, port) = parse_listen_addr(listen)
  let listener = match @net.TcpListener::bind_listen(host, port) {
    Ok(listener) => listener
    Err(e) => fail("webhook bind \{listen}: \{e}")
  }
  let _ = listener.set_accept_timeout_ms(50)
  cli_install_term_handler()
  let cfg = WebhookConfig::{
    data_dir: data_dir |> unwrap_or(""),
    control,
    topic,
    path,
    format,
    secret,
    link: peer_link(flags),
  }
  let destination = match cfg.control {
    Some(sc) => "cluster topic \{cfg.topic} via \{sc}"
    None => "local topic \{cfg.topic} under \{cfg.data_dir}"
  }
  note(
    "webhook listening on http://\{host}:\{port}\{cfg.path} -> \{destination}; POST with Authorization: Bearer <secret> (or X-Webhook-Secret)",
  )
  let mut conns : Array[WebhookConn] = []
  let chunk : FixedArray[Byte] = FixedArray::make(65536, b'\x00')
  while cli_term_requested() == 0 {
    let live : Array[WebhookConn] = []
    for conn in conns {
      if !conn.closed {
        live.push(conn)
      }
    }
    conns = live
    // Keep the polled connection list stable for this round; accepts after
    // this point are seen on the next round.
    let open_conns = conns.copy()
    let fds : Array[Int32] = [listener.raw_fd()]
    for conn in open_conns {
      fds.push(conn.stream.raw_fd())
    }
    let ready = match @net.poll_fds(fds, 50, false) {
      Ok(ready) => ready
      Err(e) => {
        warn("webhook poll: \{e}\n")
        continue
      }
    }
    for idx in ready {
      if idx == 0 {
        match listener.accept() {
          Ok(stream) =>
            if conns.length() >= WEBHOOK_MAX_CONNECTIONS {
              let _ = stream.close()
            } else {
              let _ = stream.set_nonblocking(true)
              conns.push(WebhookConn::{ stream, buffer: b"", closed: false, })
            }
          Err(_) => ()
        }
      } else {
        let ci = idx - 1
        if ci >= 0 && ci < open_conns.length() {
          let conn = open_conns[ci]
          if !conn.closed {
            match conn.stream.recv_some(chunk, chunk.length()) {
              Ok(0) => webhook_close(conn)
              Ok(n) => {
                conn.buffer = webhook_append_bytes(
                  conn.buffer,
                  Bytes::from_array(chunk[:n]),
                )
                webhook_try_handle(cfg, conn)
              }
              Err(WouldBlock) => ()
              Err(_) => webhook_close(conn)
            }
          }
        }
      }
    }
  }
  for conn in conns {
    webhook_close(conn)
  }
  let _ = listener.close()
  cli_exit(0)
}
