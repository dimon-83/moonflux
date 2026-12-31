// SPDX-License-Identifier: Apache-2.0
// Generic WebSocket data connector (client role).
//
// This is deliberately separate from `serve --ws`: that gateway carries MFS
// frames for the browser, while this connector carries application data over
// text/binary WebSocket messages. A source turns each message into one record;
// a sink sends each record value as one binary (default) or text message.
// It is a small hand-written RFC 6455 client: handshake, masked writes,
// unmasked reads, fragments and ping/pong. wss uses the same explicit-CA TLS
// transport as the other connectors (no implicit system trust store).

///|
const WS_GUID : String = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

///|
const WS_MAX_MESSAGE_BYTES : Int32 = @protocol.MAX_RECORD_BYTES

///|
const WS_HANDSHAKE_TIMEOUT_MS : Int32 = 5000

///|
const WS_IO_TIMEOUT_MS : Int32 = 5000

///|
const WS_QUIET_MS : Int32 = 300

///|
const WS_MAX_HEADER_BYTES : Int32 = 65536

///|
const WS_CONTINUATION : Int32 = 0

///|
const WS_TEXT : Int32 = 1

///|
const WS_BINARY : Int32 = 2

///|
const WS_CLOSE : Int32 = 8

///|
const WS_PING : Int32 = 9

///|
const WS_PONG : Int32 = 10

///|
/// A module counter feeds the nonce/mask sequence. The handshake key and masks
/// are freshness values, not secrets; RFC 6455's security comes from TLS,
/// masking server-bound frames and verifying the Accept checksum.
let ws_nonce_counter : Ref[Int32] = Ref::new(0)

///|
fn ws_now_ms() -> Int64 {
  @env.now().reinterpret_as_int64()
}

///|
fn ws_next_nonce() -> Bytes {
  let count = ws_nonce_counter.val
  ws_nonce_counter.val = count + 1
  let seed = "moonflux-ws-\{@env.now()}-\{count}"
  let digest = @codec.sha1(@utf8.encode(seed))
  digest[0:16].to_owned()
}

///|
fn ws_client_key() -> String {
  @codec.base64_encode(ws_next_nonce())
}

///|
fn ws_accept_key(client_key : String) -> String {
  let combined = client_key + WS_GUID
  @codec.base64_encode(@codec.sha1(@utf8.encode(combined)))
}

///|
/// A parsed ws:// or wss:// URL. The path always starts with `/`; query bytes
/// are preserved as part of the request target.
priv struct WsUrl {
  tls : Bool
  host : String
  port : Int32
  path : String
}

///|
fn parse_ws_url(url : String) -> Result[WsUrl, String] {
  let (tls, skip) = if url.has_prefix("wss://") {
    (true, 6)
  } else if url.has_prefix("ws://") {
    (false, 5)
  } else {
    return Err("websocket url must start with ws:// or wss://")
  }
  for i in 0..<url.length() {
    let ch = url.unsafe_get(i)
    if ch == '\r' || ch == '\n' {
      return Err("websocket url must not contain CR or LF")
    }
  }
  let rest = url[skip:url.length()].to_owned()
  let (authority, path) = match rest.find("/") {
    Some(at) => (rest[0:at].to_owned(), rest[at:rest.length()].to_owned())
    None =>
      match rest.find("?") {
        Some(at) =>
          (rest[0:at].to_owned(), "/" + rest[at:rest.length()].to_owned())
        None => (rest, "/")
      }
  }
  if authority.length() == 0 {
    return Err("websocket url needs a host")
  }
  for i in 0..<authority.length() {
    if authority.unsafe_get(i) == '@' {
      return Err(
        "websocket url must not embed credentials; put Authorization in headers",
      )
    }
  }
  let (host, port) = match authority.rev_split_once(":") {
    Some((host, port_text)) =>
      match
        (Ok(@string.parse_int(port_text[0:port_text.length()])) catch {
          e => Err(e)
        }) {
        Ok(port) =>
          if port <= 0 || port > 65535 {
            return Err("bad port in websocket url: \{port}")
          } else {
            (host.to_owned(), port)
          }
        Err(_) => return Err("bad port in websocket url: \{port_text}")
      }
    None => (authority, if tls { 443 } else { 80 })
  }
  if host.length() == 0 {
    return Err("websocket url needs a host")
  }
  if !path.has_prefix("/") {
    return Err("websocket url path must start with /")
  }
  Ok(WsUrl::{ tls, host, port, path, })
}

///|
/// Names the client must own in the handshake request. User headers may carry
/// Authorization, cookie, protocol selection, etc., but not these.
fn ws_header_allowed(name : String, value : String) -> Result[Unit, String] {
  let lower = name.to_lower()
  if lower == "host" ||
    lower == "upgrade" ||
    lower == "connection" ||
    lower == "sec-websocket-key" ||
    lower == "sec-websocket-version" ||
    lower == "sec-websocket-accept" ||
    lower == "sec-websocket-extensions" {
    return Err("websocket handshake header \{name} is managed by the connector")
  }
  if name.length() == 0 {
    return Err("websocket header name must not be empty")
  }
  for i in 0..<name.length() {
    let ch = name.unsafe_get(i)
    let ok = (ch >= 'a' && ch <= 'z') ||
      (ch >= 'A' && ch <= 'Z') ||
      (ch >= '0' && ch <= '9') ||
      ch == '-' ||
      ch == '_' ||
      ch == '.' ||
      ch == '*'
    if !ok {
      return Err("websocket header name \{name} has an invalid character")
    }
  }
  for i in 0..<value.length() {
    let ch = value.unsafe_get(i)
    if ch == '\r' || ch == '\n' || ch == '\u{0}' {
      return Err("websocket header value must not contain CR, LF or NUL")
    }
  }
  Ok(())
}

///|
fn ws_build_handshake(
  ws : WsUrl,
  headers : Array[(String, String)],
  key : String,
) -> Result[Bytes, String] {
  let host = if (ws.tls && ws.port == 443) || (!ws.tls && ws.port == 80) {
    ws.host
  } else {
    "\{ws.host}:\{ws.port}"
  }
  let sb = StringBuilder::new()
  sb.write_string("GET \{ws.path} HTTP/1.1\r\n")
  sb.write_string("Host: \{host}\r\n")
  sb.write_string("Upgrade: websocket\r\n")
  sb.write_string("Connection: Upgrade\r\n")
  sb.write_string("Sec-WebSocket-Key: \{key}\r\n")
  sb.write_string("Sec-WebSocket-Version: 13\r\n")
  for header in headers {
    match ws_header_allowed(header.0, header.1) {
      Ok(_) => ()
      Err(e) => return Err(e)
    }
    sb.write_string("\{header.0}: \{header.1}\r\n")
  }
  sb.write_string("\r\n")
  Ok(@utf8.encode(sb.to_string()))
}

///|
fn ws_header_value(head : String, wanted : String) -> String? {
  let want = wanted.to_lower()
  for line in head.split("\r\n") {
    let line = line.to_owned()
    match line.split_once(":") {
      Some((name, value)) =>
        if name.to_lower() == want {
          return Some(value.trim().to_owned())
        }
      None => ()
    }
  }
  None
}

// ---------------------------------------------------------------------------
// Transport: plain blocking socket or non-blocking TLS session

///|
priv enum WsTransport {
  Plain(@net.TcpStream)
  Tls(@net.TcpStream, @tls.TlsContext, @tls.TlsSession)
}

///|
fn ws_transport_close(transport : WsTransport) -> Unit {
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
fn ws_transport_send_all(
  transport : WsTransport,
  data : Bytes,
  timeout_ms : Int32,
) -> Result[Unit, String] {
  match transport {
    Plain(stream) => {
      match stream.set_send_timeout_ms(timeout_ms) {
        Ok(_) => ()
        Err(e) => return Err("set send deadline: \{e}")
      }
      match stream.send_all(data) {
        Ok(_) => Ok(())
        Err(e) => Err("send: \{e}")
      }
    }
    Tls(_, _, session) => {
      let deadline = ws_now_ms() + timeout_ms.to_int64()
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
            let left = deadline - ws_now_ms()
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
fn ws_transport_recv_some(
  transport : WsTransport,
  buf : FixedArray[Byte],
  len : Int32,
  timeout_ms : Int32,
) -> Result[Int32?, String] {
  match transport {
    Plain(stream) => {
      match stream.set_recv_timeout_ms(timeout_ms) {
        Ok(_) => ()
        Err(e) => return Err("set recv deadline: \{e}")
      }
      match stream.recv(buf, len) {
        Ok(n) => Ok(Some(n))
        Err(TimedOut) => Ok(None)
        Err(e) => Err("recv: \{e}")
      }
    }
    Tls(_, _, session) => {
      let deadline = ws_now_ms() + timeout_ms.to_int64()
      while true {
        let left = deadline - ws_now_ms()
        if session.pending() == 0 && left <= 0L {
          return Ok(None)
        }
        match session.read_some(buf, len) {
          Ok(Some(n)) => return Ok(Some(n))
          Ok(None) => {
            if ws_now_ms() >= deadline {
              return Ok(None)
            }
            let wait = if left > 50L { 50 } else { left.to_int() }
            let _ = @net.poll_fds(
              [session.fd()],
              if wait < 1 {
                1
              } else {
                wait
              },
              false,
            )
          }
          Err(e) => return Err(e)
        }
      } nobreak {
        Err(
          "unreachable: websocket TLS receive loop returns on data or deadline",
        )
      }
    }
  }
}

///|
fn ws_open_transport(ws : WsUrl, ca : String) -> Result[WsTransport, String] {
  let stream = match @net.TcpStream::connect(ws.host, ws.port) {
    Ok(stream) => stream
    Err(e) => return Err("connect \{ws.host}:\{ws.port}: \{e}")
  }
  if !ws.tls {
    if ca.length() > 0 {
      let _ = stream.close()
      return Err("ca is only valid for wss:// websocket URLs")
    }
    return Ok(Plain(stream))
  }
  if ca.length() == 0 {
    let _ = stream.close()
    return Err("wss needs a trust anchor: set ca (no implicit system store)")
  }
  let context = match @tls.client_context(ca, None, None) {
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
      return Err("websocket TLS nonblocking: \{e}")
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
  session.set_host(ws.host)
  let deadline = ws_now_ms() + WS_HANDSHAKE_TIMEOUT_MS.to_int64()
  let mut done = false
  let mut failure = ""
  while !done {
    match session.connect() {
      Ok(Done) => done = true
      Ok(Pending(want_write)) => {
        let _ = @net.poll_fds([session.fd()], 50, want_write)
        if ws_now_ms() >= deadline {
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
    return Err("websocket TLS to \{ws.host}:\{ws.port}: \{failure}")
  }
  Ok(Tls(stream, context, session))
}

///|
fn ws_read_exact(transport : WsTransport, n : Int32) -> Result[Bytes, String] {
  let out = Buffer::Buffer()
  let chunk : FixedArray[Byte] = FixedArray::make(4096, b'\x00')
  let mut need = n
  while need > 0 {
    let want = if need > 4096 { 4096 } else { need }
    match ws_transport_recv_some(transport, chunk, want, WS_IO_TIMEOUT_MS) {
      Ok(None) => return Err("websocket frame timed out")
      Ok(Some(0)) => return Err("websocket closed mid-frame")
      Ok(Some(got)) => {
        out.write_bytes(Bytes::from_fixedarray(chunk, len=got)[0:got])
        need -= got
      }
      Err(e) => return Err(e)
    }
  }
  Ok(out.to_bytes())
}

///|
fn ws_read_head(transport : WsTransport) -> Result[String, String] {
  let out = Buffer::Buffer()
  let one : FixedArray[Byte] = FixedArray::make(1, b'\x00')
  let deadline = ws_now_ms() + WS_HANDSHAKE_TIMEOUT_MS.to_int64()
  let mut length = 0
  while true {
    if length > WS_MAX_HEADER_BYTES {
      return Err("websocket handshake response headers are too large")
    }
    let left = deadline - ws_now_ms()
    if left <= 0L {
      return Err("websocket handshake timed out")
    }
    let wait = if left > 500L { 500 } else { left.to_int() }
    match ws_transport_recv_some(transport, one, 1, wait) {
      Ok(None) => continue
      Ok(Some(0)) => return Err("websocket closed during handshake")
      Ok(Some(_)) => {
        out.write_byte(one[0])
        length += 1
        if out.to_bytes().has_suffix(b"\r\n\r\n") {
          break
        }
      }
      Err(e) => return Err(e)
    }
  }
  Ok(@utf8.decode_lossy(out.to_bytes()))
}

///|
fn ws_handshake(
  transport : WsTransport,
  ws : WsUrl,
  headers : Array[(String, String)],
) -> Result[Unit, String] {
  let key = ws_client_key()
  let request = match ws_build_handshake(ws, headers, key) {
    Ok(request) => request
    Err(e) => return Err(e)
  }
  match ws_transport_send_all(transport, request, WS_HANDSHAKE_TIMEOUT_MS) {
    Ok(_) => ()
    Err(e) => return Err("websocket handshake send: \{e}")
  }
  let head = match ws_read_head(transport) {
    Ok(head) => head
    Err(e) => return Err(e)
  }
  let status = match head.split("\r\n").next() {
    Some(line) => line.to_owned()
    None => return Err("empty websocket handshake response")
  }
  if !status.has_prefix("HTTP/1.1 101") && !status.has_prefix("HTTP/1.0 101") {
    return Err("websocket handshake failed: \{status}")
  }
  let upgrade = match ws_header_value(head, "Upgrade") {
    Some(value) => value.to_lower()
    None => return Err("websocket handshake response has no Upgrade header")
  }
  if upgrade != "websocket" {
    return Err("websocket handshake response Upgrade is not websocket")
  }
  let connection = match ws_header_value(head, "Connection") {
    Some(value) => value.to_lower()
    None => return Err("websocket handshake response has no Connection header")
  }
  if !connection.contains("upgrade") {
    return Err("websocket handshake response Connection is not Upgrade")
  }
  let accept = match ws_header_value(head, "Sec-WebSocket-Accept") {
    Some(value) => value
    None =>
      return Err("websocket handshake response has no Sec-WebSocket-Accept")
  }
  if accept != ws_accept_key(key) {
    return Err("websocket handshake Sec-WebSocket-Accept mismatch")
  }
  Ok(())
}

///|
fn ws_connect(
  ws : WsUrl,
  headers : Array[(String, String)],
  ca : String,
) -> Result[WsTransport, String] {
  let transport = match ws_open_transport(ws, ca) {
    Ok(transport) => transport
    Err(e) => return Err(e)
  }
  match ws_handshake(transport, ws, headers) {
    Ok(_) => Ok(transport)
    Err(e) => {
      ws_transport_close(transport)
      Err(e)
    }
  }
}

// ---------------------------------------------------------------------------
// Frames

///|
priv struct WsFrame {
  fin : Bool
  opcode : Int32
  payload : Bytes
}

///|
/// Encodes a client frame. Client-to-server frames MUST be masked (RFC 6455
/// §5.1); the four-byte mask is a freshness value here, not a secret.
fn ws_encode_client_frame(opcode : Int32, payload : Bytes) -> Bytes {
  let out = Buffer::Buffer()
  out.write_byte((0x80 | opcode).to_byte())
  let len = payload.length()
  if len < 126 {
    out.write_byte((0x80 | len).to_byte())
  } else if len <= 65535 {
    out.write_byte(b'\xFE')
    out.write_byte(((len >> 8) & 0xFF).to_byte())
    out.write_byte((len & 0xFF).to_byte())
  } else {
    out.write_byte(b'\xFF')
    for i in 0..<8 {
      let shift = (7 - i) * 8
      out.write_byte(((len >> shift) & 0xFF).to_byte())
    }
  }
  let nonce = ws_next_nonce()
  let mask = nonce[0:4]
  out.write_bytes(mask)
  for i in 0..<len {
    out.write_byte((payload[i].to_uint() ^ mask[i % 4].to_uint()).to_byte())
  }
  out.to_bytes()
}

///|
fn ws_send_frame(
  transport : WsTransport,
  opcode : Int32,
  payload : Bytes,
  timeout_ms : Int32,
) -> Result[Unit, String] {
  ws_transport_send_all(
    transport,
    ws_encode_client_frame(opcode, payload),
    timeout_ms,
  )
}

///|
/// Reads one message from a WebSocket server (the client role). Server frames
/// must be unmasked; a mask bit is a protocol violation. `None` means the
/// socket was quiet for the requested first-byte deadline.
fn ws_read_frame(
  transport : WsTransport,
  quiet_timeout_ms : Int32,
) -> Result[WsFrame?, String] {
  let head : FixedArray[Byte] = FixedArray::make(1, b'\x00')
  let first = match
    ws_transport_recv_some(transport, head, 1, quiet_timeout_ms) {
    Ok(None) => return Ok(None)
    Ok(Some(0)) => return Err("websocket closed")
    Ok(Some(_)) => head[0].to_int()
    Err(e) => return Err(e)
  }
  let second = match ws_read_exact(transport, 1) {
    Ok(bytes) => bytes[0].to_int()
    Err(e) => return Err(e)
  }
  if (first & 0x70) != 0 {
    return Err("websocket RSV bits must be zero (no extensions negotiated)")
  }
  let fin = (first & 0x80) != 0
  let opcode = first & 0x0F
  if (second & 0x80) != 0 {
    return Err("server websocket frames must not be masked")
  }
  let mut len = second & 0x7F
  if len == 126 {
    let ext = match ws_read_exact(transport, 2) {
      Ok(bytes) => bytes
      Err(e) => return Err(e)
    }
    len = (ext[0].to_int() << 8) | ext[1].to_int()
  } else if len == 127 {
    let ext = match ws_read_exact(transport, 8) {
      Ok(bytes) => bytes
      Err(e) => return Err(e)
    }
    let mut big = 0L
    for i in 0..<8 {
      big = (big << 8) | ext[i].to_int64()
    }
    if big < 0L || big > WS_MAX_MESSAGE_BYTES.to_int64() {
      return Err("websocket message exceeds the record-size budget")
    }
    len = big.to_int()
  }
  if len < 0 || len > WS_MAX_MESSAGE_BYTES {
    return Err("websocket message exceeds the record-size budget")
  }
  if opcode >= 8 && (len > 125 || !fin) {
    return Err("websocket control frames must be final and at most 125 bytes")
  }
  let payload = if len > 0 {
    match ws_read_exact(transport, len) {
      Ok(bytes) => bytes
      Err(e) => return Err(e)
    }
  } else {
    b""
  }
  Ok(Some(WsFrame::{ fin, opcode, payload, }))
}

// ---------------------------------------------------------------------------
// Source and sink

///|
priv struct WsSourceState {
  mut transport : WsTransport?
  mut frag_opcode : Int32
  mut frag_data : Bytes
}

///|
fn ws_source_drop(state : WsSourceState) -> Unit {
  match state.transport {
    Some(transport) => ws_transport_close(transport)
    None => ()
  }
  state.transport = None
  state.frag_opcode = 0
  state.frag_data = b""
}

///|
/// A WebSocket data source (client role): connect, optionally send one text
/// subscription message, then each complete text/binary server message
/// becomes one record. Ping is answered with pong; close is a structured
/// error and the pipeline's run retries with backoff. It never returns
/// Exhausted.
pub fn ws_source(
  url : String,
  headers : Array[(String, String)],
  ca : String,
  send : String?,
) -> Source {
  let parsed = parse_ws_url(url)
  let state = WsSourceState::{
    transport: None,
    frag_opcode: 0,
    frag_data: b"",
  }
  Source::{
    name: "ws:\{url}",
    retryable: true,
    pull: fn() {
      let ws = match parsed {
        Ok(ws) => ws
        Err(e) => return Err(e)
      }
      let transport = match state.transport {
        Some(transport) => transport
        None => {
          let transport = match ws_connect(ws, headers, ca) {
            Ok(transport) => transport
            Err(e) => return Err(e)
          }
          match send {
            Some(text) =>
              match
                ws_send_frame(
                  transport,
                  WS_TEXT,
                  @utf8.encode(text),
                  WS_IO_TIMEOUT_MS,
                ) {
                Ok(_) => ()
                Err(e) => {
                  ws_transport_close(transport)
                  return Err("websocket initial send failed: \{e}")
                }
              }
            None => ()
          }
          state.transport = Some(transport)
          transport
        }
      }
      while true {
        let frame = match ws_read_frame(transport, WS_QUIET_MS) {
          Ok(frame) => frame
          Err(e) => {
            ws_source_drop(state)
            return Err(e)
          }
        }
        match frame {
          None => return Ok(Quiet)
          Some(frame) =>
            match frame.opcode {
              WS_PING =>
                match
                  ws_send_frame(
                    transport,
                    WS_PONG,
                    frame.payload,
                    WS_IO_TIMEOUT_MS,
                  ) {
                  Ok(_) => ()
                  Err(e) => {
                    ws_source_drop(state)
                    return Err("websocket pong failed: \{e}")
                  }
                }
              WS_PONG => ()
              WS_CLOSE => {
                let _ = ws_send_frame(
                  transport,
                  WS_CLOSE,
                  frame.payload,
                  WS_IO_TIMEOUT_MS,
                )
                ws_source_drop(state)
                return Err("websocket closed by peer")
              }
              WS_TEXT | WS_BINARY =>
                if state.frag_opcode != 0 {
                  ws_source_drop(state)
                  return Err(
                    "websocket protocol: new data frame while a fragmented message is open",
                  )
                } else if frame.fin {
                  let record = @protocol.Record::{
                    timestamp: ws_now_ms(),
                    key: b"",
                    value: frame.payload,
                    headers: [],
                  }
                  return Ok(Records([record]))
                } else {
                  state.frag_opcode = frame.opcode
                  state.frag_data = frame.payload
                }
              WS_CONTINUATION =>
                if state.frag_opcode == 0 {
                  ws_source_drop(state)
                  return Err(
                    "websocket protocol: continuation without a fragmented message",
                  )
                } else {
                  let total = state.frag_data.length() + frame.payload.length()
                  if total > WS_MAX_MESSAGE_BYTES {
                    ws_source_drop(state)
                    return Err(
                      "websocket fragmented message exceeds the record-size budget",
                    )
                  }
                  let buf = Buffer::Buffer()
                  buf.write_bytes(state.frag_data)
                  buf.write_bytes(frame.payload)
                  state.frag_data = buf.to_bytes()
                  if frame.fin {
                    let value = state.frag_data
                    state.frag_opcode = 0
                    state.frag_data = b""
                    let record = @protocol.Record::{
                      timestamp: ws_now_ms(),
                      key: b"",
                      value,
                      headers: [],
                    }
                    return Ok(Records([record]))
                  }
                }
              _ => {
                ws_source_drop(state)
                return Err("unsupported websocket opcode \{frame.opcode}")
              }
            }
        }
      } nobreak {
        Ok(Quiet)
      }
    },
  }
}

///|
priv struct WsSinkState {
  mut transport : WsTransport?
}

///|
/// A WebSocket data sink (client role): each record value is sent as one
/// binary (default) or text message. Text values must be valid UTF-8; the
/// whole batch is validated before the first frame so an invalid value does
/// not produce a half-sent batch. The sink connection is reused across
/// flushes; a transport error drops it and the pipeline's existing retry
/// reconnects on the next flush. Server frames/pings are not consumed.
pub fn ws_sink(
  url : String,
  headers : Array[(String, String)],
  ca : String,
  frame : String,
) -> Sink {
  let parsed = parse_ws_url(url)
  let state = WsSinkState::{ transport: None, }
  Sink::{
    name: "ws:\{url}",
    flush: fn(records) {
      if records.length() == 0 {
        return Ok(())
      }
      let ws = match parsed {
        Ok(ws) => ws
        Err(e) => return Err(e)
      }
      if frame == "text" {
        for record in records {
          match
            (Ok(@utf8.decode(record.value[0:record.value.length()])) catch {
              e => Err(e)
            }) {
            Ok(_) => ()
            Err(_) =>
              return Err(
                "websocket text frame value is not valid UTF-8; use frame:\"binary\" for arbitrary bytes",
              )
          }
        }
      }
      let transport = match state.transport {
        Some(transport) => transport
        None =>
          match ws_connect(ws, headers, ca) {
            Ok(transport) => {
              state.transport = Some(transport)
              transport
            }
            Err(e) => return Err(e)
          }
      }
      let opcode = if frame == "text" { WS_TEXT } else { WS_BINARY }
      for record in records {
        match ws_send_frame(transport, opcode, record.value, WS_IO_TIMEOUT_MS) {
          Ok(_) => ()
          Err(e) => {
            ws_transport_close(transport)
            state.transport = None
            return Err("websocket send: \{e}")
          }
        }
      }
      Ok(())
    },
  }
}
