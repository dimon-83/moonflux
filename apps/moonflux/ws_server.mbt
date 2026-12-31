// SPDX-License-Identifier: Apache-2.0
// Inbound WebSocket receiver (server role): external WS clients push
// application messages, the receiver appends them to a Moonflux topic. It is
// a bridge, not the browser MFS gateway: no MFS frames and no command dispatch.

///|
const WS_SERVER_MAX_HEADER_BYTES : Int32 = 65536

///|
const WS_SERVER_MAX_MESSAGE_BYTES : Int32 = @protocol.MAX_RECORD_BYTES

///|
const WS_SERVER_MAX_BUFFER_BYTES : Int32 = @protocol.MAX_RECORD_BYTES + 65536

///|
const WS_SERVER_MAX_CONNECTIONS : Int32 = 64

///|
const WS_SERVER_HANDSHAKE : Int32 = 0

///|
const WS_SERVER_OPEN : Int32 = 1

///|
priv struct WsServerConfig {
  path : String
  secret : String
  ack : Bool
  bridge : WebhookConfig
  /// True for the server-push subscription role: records flow from a topic
  /// to subscribed clients, and inbound data frames are refused.
  push : Bool
  /// Sink frame type for push mode: "binary" (default) or "text".
  frame : String
}

///|
priv struct WsServerConn {
  stream : @net.TcpStream
  mut buffer : Bytes
  mut closed : Bool
  mut phase : Int32
  mut key : Bytes
  mut frag_opcode : Int32
  mut frag_data : Bytes
  /// Nonblocking data-path outbox. Push mode queues frames here so one slow
  /// subscriber cannot block the event loop; receive mode leaves it empty.
  mut outbox : Bytes
  mut outbox_progress_ms : Int64
}

///|
fn ws_server_close(conn : WsServerConn) -> Unit {
  if conn.closed {
    return
  }
  let _ = conn.stream.close()
  conn.closed = true
}

///|
/// Sends one server frame. Server-to-client frames carry no mask. The socket
/// is temporarily blocking with a short deadline because this is a small
/// bridge response (handshake/ack/pong), not the main data path.
fn ws_server_send_frame(
  conn : WsServerConn,
  opcode : Int32,
  payload : Bytes,
) -> Result[Unit, String] {
  if conn.closed {
    return Err("websocket connection is closed")
  }
  let bytes = ws_encode_frame(opcode, payload)
  match conn.stream.set_nonblocking(false) {
    Ok(_) => ()
    Err(e) => {
      ws_server_close(conn)
      return Err("set blocking: \{e}")
    }
  }
  match conn.stream.set_send_timeout_ms(2000) {
    Ok(_) => ()
    Err(e) => {
      ws_server_close(conn)
      return Err("set send deadline: \{e}")
    }
  }
  let outcome = conn.stream.send_all(bytes)
  let _ = conn.stream.set_nonblocking(true)
  match outcome {
    Ok(_) => Ok(())
    Err(e) => {
      ws_server_close(conn)
      Err("send: \{e}")
    }
  }
}

///|
fn ws_server_http_error(
  conn : WsServerConn,
  status : Int32,
  body : String,
) -> Unit {
  let bytes = webhook_http_response(status, "text/plain", body)
  match conn.stream.set_nonblocking(false) {
    Ok(_) => ()
    Err(_) => {
      ws_server_close(conn)
      return
    }
  }
  let _ = conn.stream.set_send_timeout_ms(2000)
  let _ = conn.stream.send_all(bytes)
  ws_server_close(conn)
}

///|
fn ws_server_protocol_close(
  conn : WsServerConn,
  code : Int32,
  reason : String,
) -> Unit {
  let payload = Buffer::Buffer()
  payload.write_byte(((code >> 8) & 0xFF).to_byte())
  payload.write_byte((code & 0xFF).to_byte())
  payload.write_bytes(@utf8.encode(reason))
  let _ = ws_server_send_frame(conn, WS_CLOSE, payload.to_bytes())
  ws_server_close(conn)
}

///|
fn ws_server_append(
  cfg : WsServerConfig,
  conn : WsServerConn,
  opcode : Int32,
  payload : Bytes,
) -> Unit {
  if payload.length() > WS_SERVER_MAX_MESSAGE_BYTES {
    ws_server_protocol_close(conn, 1009, "message too large")
    return
  }
  if opcode == WS_TEXT {
    match
      (Ok(@utf8.decode(payload[0:payload.length()])) catch { e => Err(e) }) {
      Ok(_) => ()
      Err(_) => {
        ws_server_protocol_close(conn, 1007, "text frame is not valid UTF-8")
        return
      }
    }
  }
  let record = @protocol.Record::{
    timestamp: @env.now().reinterpret_as_int64(),
    key: conn.key,
    value: payload,
    headers: [],
  }
  let records : Array[@protocol.Record] = [record]
  match webhook_append(cfg.bridge, records) {
    Ok(_) =>
      if cfg.ack {
        let ack = @utf8.encode("{\"accepted\":1}")
        match ws_server_send_frame(conn, WS_TEXT, ack) {
          Ok(_) => ()
          Err(e) => warn("ws-server: ack write failed: \{e}\n")
        }
      }
    Err(e) => {
      warn("ws-server: append to \{cfg.bridge.topic}: \{e}\n")
      if cfg.ack {
        let ack = @utf8.encode("{\"error\":\"append failed\"}")
        let _ = ws_server_send_frame(conn, WS_TEXT, ack)
      }
      ws_server_close(conn)
    }
  }
}

///|
fn ws_server_try_frames(cfg : WsServerConfig, conn : WsServerConn) -> Unit {
  if conn.closed || conn.phase != WS_SERVER_OPEN {
    return
  }
  while !conn.closed && conn.buffer.length() >= 2 {
    let buffer = conn.buffer
    let b0 = buffer[0].to_int()
    let b1 = buffer[1].to_int()
    if (b0 & 0x70) != 0 {
      ws_server_protocol_close(conn, 1002, "RSV bits must be zero")
      return
    }
    let fin = (b0 & 0x80) != 0
    let opcode = b0 & 0x0F
    if (b1 & 0x80) == 0 {
      ws_server_protocol_close(conn, 1002, "client frames must be masked")
      return
    }
    let mut len = b1 & 0x7F
    let mut offset = 2
    if len == 126 {
      if buffer.length() < 4 {
        return
      }
      len = (buffer[2].to_int() << 8) | buffer[3].to_int()
      offset = 4
    } else if len == 127 {
      if buffer.length() < 10 {
        return
      }
      let mut big = 0L
      for i in 0..<8 {
        big = (big << 8) | buffer[2 + i].to_int64()
      }
      if big < 0L || big > WS_SERVER_MAX_MESSAGE_BYTES.to_int64() {
        ws_server_protocol_close(conn, 1009, "message too large")
        return
      }
      len = big.to_int()
      offset = 10
    }
    if len < 0 || len > WS_SERVER_MAX_MESSAGE_BYTES {
      ws_server_protocol_close(conn, 1009, "message too large")
      return
    }
    if opcode >= 8 && (!fin || len > 125) {
      ws_server_protocol_close(conn, 1002, "bad control frame")
      return
    }
    if buffer.length() < offset + 4 + len {
      return
    }
    let mask_at = offset
    let payload = Buffer::Buffer()
    for i in 0..<len {
      payload.write_byte(
        (buffer[mask_at + 4 + i].to_uint() ^ buffer[mask_at + i % 4].to_uint()).to_byte(),
      )
    }
    let consumed = offset + 4 + len
    conn.buffer = buffer[consumed:buffer.length()].to_owned()
    let payload = payload.to_bytes()
    match opcode {
      WS_PING => {
        let _ = ws_server_send_frame(conn, WS_PONG, payload)
      }
      WS_PONG => ()
      WS_CLOSE => {
        let _ = ws_server_send_frame(conn, WS_CLOSE, payload)
        ws_server_close(conn)
        return
      }
      WS_TEXT | WS_BINARY =>
        if cfg.push {
          ws_server_protocol_close(
            conn, 1008, "ws-push is a subscription; it does not accept data frames",
          )
          return
        } else if conn.frag_opcode != 0 {
          ws_server_protocol_close(
            conn, 1002, "new data frame while fragmented message is open",
          )
          return
        } else if fin {
          ws_server_append(cfg, conn, opcode, payload)
        } else {
          conn.frag_opcode = opcode
          conn.frag_data = payload
        }
      WS_CONTINUATION =>
        if cfg.push {
          ws_server_protocol_close(
            conn, 1008, "ws-push is a subscription; it does not accept data frames",
          )
          return
        } else if conn.frag_opcode == 0 {
          ws_server_protocol_close(
            conn, 1002, "continuation without fragmented message",
          )
          return
        } else {
          let total = conn.frag_data.length() + payload.length()
          if total > WS_SERVER_MAX_MESSAGE_BYTES {
            ws_server_protocol_close(conn, 1009, "message too large")
            return
          }
          let buf = Buffer::Buffer()
          buf.write_bytes(conn.frag_data)
          buf.write_bytes(payload)
          conn.frag_data = buf.to_bytes()
          if fin {
            let value = conn.frag_data
            let original = conn.frag_opcode
            conn.frag_opcode = 0
            conn.frag_data = b""
            ws_server_append(cfg, conn, original, value)
          }
        }
      _ => ws_server_protocol_close(conn, 1002, "unsupported opcode")
    }
  }
}

///|
/// Reads the HTTP upgrade head, validates the shared secret, path and
/// handshake headers, answers 101 and switches the connection to frames.
fn ws_server_try_handshake(cfg : WsServerConfig, conn : WsServerConn) -> Unit {
  let sep = match webhook_find_bytes(conn.buffer, b"\r\n\r\n") {
    Some(sep) => sep
    None => {
      if conn.buffer.length() > WS_SERVER_MAX_HEADER_BYTES {
        ws_server_http_error(
          conn, 400, "websocket handshake headers are too large\n",
        )
      }
      return
    }
  }
  if sep > WS_SERVER_MAX_HEADER_BYTES {
    ws_server_http_error(
      conn, 400, "websocket handshake headers are too large\n",
    )
    return
  }
  let head = @utf8.decode_lossy(conn.buffer[0:sep])
  let leftover = conn.buffer[sep + 4:conn.buffer.length()].to_owned()
  let mut first = ""
  for line in head.split("\r\n") {
    first = line.to_owned()
    break
  }
  let (verb, rest) = match first.split_once(" ") {
    Some((verb, rest)) => (verb.to_owned(), rest.to_owned())
    None => {
      ws_server_http_error(conn, 400, "not a websocket GET upgrade\n")
      return
    }
  }
  if verb != "GET" {
    ws_server_http_error(conn, 400, "not a websocket GET upgrade\n")
    return
  }
  let target = match rest.split_once(" ") {
    Some((target, _)) => target.to_owned()
    None => rest
  }
  let path = match target.split_once("?") {
    Some((path, _)) => path.to_owned()
    None => target
  }
  if path != cfg.path {
    ws_server_http_error(conn, 404, "websocket path not found\n")
    return
  }
  let upgrade = match http_header(head, "Upgrade") {
    Some(value) => value.to_lower()
    None => ""
  }
  let connection = match http_header(head, "Connection") {
    Some(value) => value.to_lower()
    None => ""
  }
  let version = match http_header(head, "Sec-WebSocket-Version") {
    Some(value) => value
    None => ""
  }
  let key = match http_header(head, "Sec-WebSocket-Key") {
    Some(value) => value
    None => ""
  }
  if upgrade != "websocket" ||
    !connection.contains("upgrade") ||
    version != "13" ||
    key.length() == 0 {
    ws_server_http_error(
      conn, 400, "not a websocket upgrade: need Upgrade/Connection/Sec-WebSocket-Version 13/Sec-WebSocket-Key\n",
    )
    return
  }
  if !webhook_secret_ok(head, cfg.secret) {
    ws_server_http_error(conn, 401, "unauthorized websocket\n")
    return
  }
  let accept = ws_accept_key(key)
  let response = "HTTP/1.1 101 Switching Protocols\r\n" +
    "Upgrade: websocket\r\n" +
    "Connection: Upgrade\r\n" +
    "Sec-WebSocket-Accept: \{accept}\r\n\r\n"
  match conn.stream.set_nonblocking(false) {
    Ok(_) => ()
    Err(e) => {
      warn("ws-server: set blocking for handshake: \{e}\n")
      ws_server_close(conn)
      return
    }
  }
  let _ = conn.stream.set_send_timeout_ms(2000)
  let sent = conn.stream.send_all(@utf8.encode(response))
  let _ = conn.stream.set_nonblocking(true)
  match sent {
    Ok(_) => ()
    Err(e) => {
      warn("ws-server: handshake response: \{e}\n")
      ws_server_close(conn)
      return
    }
  }
  conn.key = match http_header(head, "X-Moonflux-Key") {
    Some(value) => @utf8.encode(value)
    None => b""
  }
  conn.phase = WS_SERVER_OPEN
  conn.buffer = leftover
  ws_server_try_frames(cfg, conn)
}

///|
/// `moonflux ws-server --listen host:port --topic T (--data-dir D | --control SC)
///   [--secret S] [--path /ws] [--ack]`
fn cmd_ws_server(argv : Array[String]) -> Unit {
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
      "ws-server needs exactly one of --data-dir DIR (local topic) or --control SC (cluster topic)",
    )
  }
  let secret = match flags.get("secret") {
    Some(text) => text
    None =>
      match @env.get_env_var("MOONFLUX_WS_SECRET") {
        Some(text) => text
        None =>
          fail(
            "ws-server requires a shared secret: set --secret or MOONFLUX_WS_SECRET",
          )
      }
  }
  if secret.length() == 0 {
    fail("ws-server secret must not be empty")
  }
  let path = flags.get("path") |> unwrap_or("/ws")
  if !path.has_prefix("/") {
    fail("--path must start with /")
  }
  let ack = flags.get("ack") is Some(_)
  let (host, port) = parse_listen_addr(listen)
  let listener = match @net.TcpListener::bind_listen(host, port) {
    Ok(listener) => listener
    Err(e) => fail("ws-server bind \{listen}: \{e}")
  }
  let _ = listener.set_accept_timeout_ms(50)
  cli_install_term_handler()
  let bridge = WebhookConfig::{
    data_dir: data_dir |> unwrap_or(""),
    control,
    topic,
    path: "/",
    format: "raw",
    secret,
    link: peer_link(flags),
  }
  let cfg = WsServerConfig::{
    path,
    secret,
    ack,
    bridge,
    push: false,
    frame: "",
  }
  let destination = match bridge.control {
    Some(sc) => "cluster topic \{bridge.topic} via \{sc}"
    None => "local topic \{bridge.topic} under \{bridge.data_dir}"
  }
  note(
    "ws-server listening on ws://\{host}:\{port}\{path} -> \{destination}; authenticate with Authorization: Bearer <secret> (or X-Webhook-Secret); X-Moonflux-Key names each record's key",
  )
  warn(
    "ws-server: plaintext WebSocket with shared-secret auth; put TLS in front of it before exposing it beyond a trusted network\n",
  )
  let mut conns : Array[WsServerConn] = []
  let chunk : FixedArray[Byte] = FixedArray::make(65536, b'\x00')
  while cli_term_requested() == 0 {
    let live : Array[WsServerConn] = []
    for conn in conns {
      if !conn.closed {
        live.push(conn)
      }
    }
    conns = live
    let open_conns = conns.copy()
    let fds : Array[Int32] = [listener.raw_fd()]
    for conn in open_conns {
      fds.push(conn.stream.raw_fd())
    }
    let ready = match @net.poll_fds(fds, 50, false) {
      Ok(ready) => ready
      Err(e) => {
        warn("ws-server poll: \{e}\n")
        continue
      }
    }
    for idx in ready {
      if idx == 0 {
        match listener.accept() {
          Ok(stream) =>
            if conns.length() >= WS_SERVER_MAX_CONNECTIONS {
              let _ = stream.close()
            } else {
              let _ = stream.set_nonblocking(true)
              conns.push(WsServerConn::{
                stream,
                buffer: b"",
                closed: false,
                phase: WS_SERVER_HANDSHAKE,
                key: b"",
                frag_opcode: 0,
                frag_data: b"",
                outbox: b"",
                outbox_progress_ms: 0L,
              })
            }
          Err(_) => ()
        }
      } else {
        let ci = idx - 1
        if ci >= 0 && ci < open_conns.length() {
          let conn = open_conns[ci]
          if !conn.closed {
            match conn.stream.recv_some(chunk, chunk.length()) {
              Ok(0) => ws_server_close(conn)
              Ok(n) => {
                conn.buffer = webhook_append_bytes(
                  conn.buffer,
                  Bytes::from_array(chunk[:n]),
                )
                if conn.buffer.length() > WS_SERVER_MAX_BUFFER_BYTES {
                  ws_server_close(conn)
                } else if conn.phase == WS_SERVER_HANDSHAKE {
                  ws_server_try_handshake(cfg, conn)
                } else {
                  ws_server_try_frames(cfg, conn)
                }
              }
              Err(WouldBlock) => ()
              Err(_) => ws_server_close(conn)
            }
          }
        }
      }
    }
  }
  for conn in conns {
    ws_server_close(conn)
  }
  let _ = listener.close()
  cli_exit(0)
}
