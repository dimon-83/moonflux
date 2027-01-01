// SPDX-License-Identifier: Apache-2.0
// MCP Streamable HTTP transport (2026-07-28 modern + legacy handshake).
//
// One mcpflux process serves one MCP endpoint (POST /mcp) from a single poll
// loop: authentication and rate limiting happen before the body is parsed;
// modern requests validate MCP-Protocol-Version / Mcp-Method / Mcp-Name against
// the body; legacy initialize sessions are supported only for handshake-era
// clients. Responses are single JSON objects (every request is its own POST),
// Connection: close, with nonblocking per-connection outboxes so one slow
// reader cannot stall the loop. No SSE stream or subscriptions/listen is
// offered; GET and DELETE return 405 Allow: POST.

///|
const MCP_HTTP_MAX_HEADER_BYTES : Int32 = 64 * 1024

///|
const MCP_HTTP_MAX_BODY_BYTES : Int32 = 256 * 1024

///|
const MCP_HTTP_READ_TIMEOUT_MS : Int64 = 5000L

///|
const MCP_HTTP_WRITE_TIMEOUT_MS : Int64 = 5000L

///|
const MCP_HTTP_SESSION_TTL_MS : Int64 = 3600000L

///|
const MCP_HTTP_MAX_SESSIONS : Int32 = 64

///|
priv struct McpHttpSession {
  version : String
  created_ms : Int64
}

///|
priv struct McpHttpState {
  runtime : McpRuntime
  gate : AuthGate
  sessions : Map[String, McpHttpSession]
  mut counter : Int64
}

///|
priv struct McpHttpReply {
  status : Int32
  body : String
  content_type : String
  extra_headers : Array[(String, String)]
}

///|
priv struct McpHttpConn {
  stream : @net.TcpStream
  mut buf : Array[Byte]
  mut outbox : Bytes
  mut created_ms : Int64
  mut last_ms : Int64
  mut closed : Bool
}

///|
fn mcp_http_reply(
  status : Int32,
  body : String,
  content_type : String,
  extra_headers : Array[(String, String)],
) -> McpHttpReply {
  McpHttpReply::{ status, body, content_type, extra_headers, }
}

///|
fn mcp_http_json_reply(
  status : Int32,
  value : Json,
  extra_headers : Array[(String, String)],
) -> McpHttpReply {
  mcp_http_reply(
    status,
    @mcp.canonical_json(value),
    "application/json",
    extra_headers,
  )
}

///|
fn mcp_http_empty_reply(
  status : Int32,
  extra_headers : Array[(String, String)],
) -> McpHttpReply {
  mcp_http_reply(status, "", "", extra_headers)
}

///|
fn mcp_http_rpc_error(
  status : Int32,
  id : Json?,
  err : @mcp.RpcError,
  extra_headers : Array[(String, String)],
) -> McpHttpReply {
  mcp_http_json_reply(status, @mcp.encode_error(id, err), extra_headers)
}

///|
fn mcp_http_reason(status : Int32) -> String {
  match status {
    200 => "OK"
    202 => "Accepted"
    400 => "Bad Request"
    401 => "Unauthorized"
    403 => "Forbidden"
    404 => "Not Found"
    405 => "Method Not Allowed"
    406 => "Not Acceptable"
    413 => "Payload Too Large"
    429 => "Too Many Requests"
    500 => "Internal Server Error"
    503 => "Service Unavailable"
    _ => "Error"
  }
}

///|
fn mcp_http_render(reply : McpHttpReply) -> Bytes {
  let sb = StringBuilder::new()
  sb.write_string(
    "HTTP/1.1 \{reply.status} \{mcp_http_reason(reply.status)}\r\n",
  )
  if reply.content_type.length() > 0 {
    sb.write_string("Content-Type: \{reply.content_type}\r\n")
  }
  sb.write_string("Content-Length: \{reply.body.length()}\r\n")
  sb.write_string("Connection: close\r\n")
  for header in reply.extra_headers {
    sb.write_string("\{header.0}: \{header.1}\r\n")
  }
  sb.write_string("\r\n")
  sb.write_string(reply.body)
  @utf8.encode(sb.to_string())
}

///|
fn mcp_http_find_header_end(buf : Array[Byte]) -> Int32 {
  let n = buf.length()
  if n < 4 {
    return -1
  }
  let mut i = 0
  while i + 3 < n {
    if buf[i] == b'\r' &&
      buf[i + 1] == b'\n' &&
      buf[i + 2] == b'\r' &&
      buf[i + 3] == b'\n' {
      return i
    }
    i = i + 1
  }
  -1
}

///|
fn mcp_http_safe_headers() -> Array[String] {
  [
    "mcp-protocol-version", "mcp-method", "mcp-name", "mcp-session-id", "content-length",
    "content-type", "origin", "authorization",
  ]
}

///|
/// Parse an HTTP/1.x request head. Returns (method, path, headers,
/// content_length, duplicate_header).
fn mcp_http_parse_head(
  head : String,
) -> Result[(String, String, Map[String, String], Int32, String?), String] {
  let lines : Array[String] = []
  for line in head.split("\r\n") {
    lines.push(line.to_owned())
  }
  if lines.length() == 0 {
    return Err("empty request head")
  }
  let first = lines[0].trim()
  let parts : Array[String] = []
  for part in first.split(" ") {
    parts.push(part.to_owned())
  }
  if parts.length() != 3 {
    return Err("malformed request line")
  }
  let method = parts[0]
  let target = parts[1]
  let version = parts[2]
  if !version.has_prefix("HTTP/1.") {
    return Err("unsupported HTTP version")
  }
  let path = match target.split_once("?") {
    Some((path, _)) => path.to_owned()
    None => target
  }
  let headers : Map[String, String] = Map([])
  let mut duplicate : String? = None
  for i in 1..<lines.length() {
    let line = lines[i]
    if line.length() == 0 {
      continue
    }
    match line.split_once(":") {
      Some((key, value)) => {
        let name = key.trim().to_owned().to_lower()
        let val = value.trim().to_owned()
        if headers.contains(name) && mcp_http_safe_headers().contains(name) {
          duplicate = Some(name)
        }
        headers[name] = val
      }
      None => return Err("malformed header line")
    }
  }
  if headers.contains("transfer-encoding") {
    return Err("chunked request bodies are not supported; send Content-Length")
  }
  let content_length = match headers.get("content-length") {
    None => 0
    Some(text) =>
      match
        (Ok(@string.parse_int(text[0:text.length()])) catch { e => Err(e) }) {
        Ok(length) if length >= 0 && length <= MCP_HTTP_MAX_BODY_BYTES => length
        Ok(_) =>
          return Err(
            "too large: request body exceeds \{MCP_HTTP_MAX_BODY_BYTES} bytes",
          )
        Err(_) => return Err("Content-Length is not a non-negative integer")
      }
  }
  Ok((method, path, headers, content_length, duplicate))
}

///|
fn mcp_http_bearer_token(headers : Map[String, String]) -> String? {
  match headers.get("authorization") {
    None => None
    Some(value) => {
      let parts : Array[String] = []
      for part in value.trim().split(" ") {
        parts.push(part.to_owned())
      }
      if parts.length() == 2 &&
        parts[0].to_lower() == "bearer" &&
        parts[1].length() > 0 {
        Some(parts[1])
      } else {
        None
      }
    }
  }
}

///|
fn mcp_http_purge_sessions(state : McpHttpState, now : Int64) -> Unit {
  let expired : Array[String] = []
  for id, session in state.sessions {
    if now - session.created_ms > MCP_HTTP_SESSION_TTL_MS {
      expired.push(id)
    }
  }
  for id in expired {
    state.sessions.remove(id)
  }
}

///|
fn mcp_http_mint_session(state : McpHttpState, version : String) -> String? {
  let now = @env.now().reinterpret_as_int64()
  mcp_http_purge_sessions(state, now)
  if state.sessions.length() >= MCP_HTTP_MAX_SESSIONS {
    return None
  }
  state.counter = state.counter + 1L
  let id = "mcp-\{state.counter}-\{now}-\{cli_pid()}"
  state.sessions[id] = McpHttpSession::{ version, created_ms: now, }
  Some(id)
}

///|
fn mcp_http_body_has_modern_meta(value : Json) -> Bool {
  match value {
    Object(obj) =>
      match obj.get("params") {
        Some(Object(params)) =>
          match params.get("_meta") {
            Some(Object(meta)) => meta.contains(@mcp.META_PROTOCOL_VERSION)
            _ => false
          }
        _ => false
      }
    _ => false
  }
}

///|
fn mcp_http_body_method(value : Json) -> String {
  match value {
    Object(obj) =>
      match obj.get("method") {
        Some(String(method)) => method
        _ => ""
      }
    _ => ""
  }
}

///|
fn mcp_http_origin_allowed(
  cfg : McpServeConfig,
  headers : Map[String, String],
) -> Bool {
  match headers.get("origin") {
    None => true
    Some(origin) => {
      let lower = origin.to_lower()
      let mut allowed = false
      for candidate in cfg.allow_origins {
        if candidate == lower {
          allowed = true
        }
      }
      allowed
    }
  }
}

///|
/// One HTTP request, after authentication and body parsing: route, select
/// era/session, process the JSON-RPC message, and build the response.
fn mcp_http_handle_request(
  state : McpHttpState,
  method : String,
  path : String,
  headers : Map[String, String],
  body_text : String,
  duplicate : String?,
  identity : @auth.Identity?,
) -> McpHttpReply {
  let cfg = state.runtime.cfg
  if !mcp_http_origin_allowed(cfg, headers) {
    return mcp_http_rpc_error(
      403,
      None,
      @mcp.RpcError::new(@mcp.FORBIDDEN, "invalid Origin header"),
      [],
    )
  }
  if path != "/mcp" {
    return mcp_http_rpc_error(
      404,
      None,
      @mcp.RpcError::new(@mcp.METHOD_NOT_FOUND, "Not found"),
      [],
    )
  }
  if method != "POST" {
    return mcp_http_empty_reply(405, [("Allow", "POST")])
  }
  match headers.get("content-type") {
    Some(value) =>
      if !value.to_lower().has_prefix("application/json") {
        return mcp_http_reply(
          400,
          "Content-Type must be application/json\n",
          "text/plain",
          [],
        )
      }
    None =>
      return mcp_http_reply(
        400,
        "Content-Type: application/json is required\n",
        "text/plain",
        [],
      )
  }
  match headers.get("accept") {
    Some(value) =>
      if !value.contains("application/json") &&
        !value.contains("text/event-stream") &&
        !value.contains("*/*") {
        return mcp_http_empty_reply(406, [])
      }
    None => ()
  }
  match duplicate {
    Some(name) =>
      return mcp_http_rpc_error(
        400,
        None,
        @mcp.header_mismatch_error("\{name} header appears more than once"),
        [],
      )
    None => ()
  }
  let active = match identity {
    Some(id) => Some(id)
    None => None
  }
  let role = match active {
    Some(id) => Some(id.role)
    None => None
  }
  let value = @json.parse(body_text) catch {
    _ =>
      return mcp_http_rpc_error(
        400,
        None,
        @mcp.RpcError::new(@mcp.PARSE_ERROR, "Parse error"),
        [],
      )
  }
  let method_name = mcp_http_body_method(value)
  let is_init = method_name == "initialize"
  let sid = headers.get("mcp-session-id")
  let vh = headers.get("mcp-protocol-version")
  let body_modern = mcp_http_body_has_modern_meta(value)
  // A body carrying the modern per-request envelope is a modern request even
  // if its version header is wrong: the modern ladder must then report
  // HeaderMismatch (-32020) rather than treating it as a legacy session error.
  let modern = if is_init {
    false
  } else if body_modern {
    true
  } else {
    match vh {
      Some(v) =>
        if @mcp.is_modern_protocol_version(v) {
          true
        } else if @mcp.is_legacy_protocol_version(v) {
          false
        } else {
          // unknown version: let the modern header/version ladder name it
          true
        }
      None =>
        match sid {
          Some(id) => !state.sessions.contains(id)
          None => true
        }
    }
  }
  if !modern {
    let now = @env.now().reinterpret_as_int64()
    mcp_http_purge_sessions(state, now)
    if is_init {
      let ctx = McpRequestContext::{
        identity: active,
        role,
        modern: false,
        protocol_version: @mcp.LATEST_LEGACY_VERSION,
        http: true,
      }
      let reply = mcp_process(state.runtime, ctx, value, None)
      match reply.response {
        Some(response) =>
          if reply.legacy_version is Some(version) {
            match mcp_http_mint_session(state, version) {
              Some(session_id) =>
                mcp_http_json_reply(reply.http_status, response, [
                  ("Mcp-Session-Id", session_id),
                ])
              None =>
                mcp_http_rpc_error(
                  503,
                  None,
                  @mcp.RpcError::new(
                    @mcp.INTERNAL_ERROR,
                    "too many MCP sessions",
                  ),
                  [],
                )
            }
          } else {
            mcp_http_json_reply(reply.http_status, response, [])
          }
        None => mcp_http_empty_reply(reply.http_status, [])
      }
    } else {
      let session = match sid {
        Some(id) =>
          match state.sessions.get(id) {
            Some(session) => Ok(session)
            None => Err("unknown or expired Mcp-Session-Id; initialize first")
          }
        None => Err("missing Mcp-Session-Id; initialize first")
      }
      let session = match session {
        Ok(session) => session
        Err(message) =>
          return mcp_http_rpc_error(
            400,
            None,
            @mcp.RpcError::new(@mcp.INVALID_REQUEST, message),
            [],
          )
      }
      match vh {
        Some(version) =>
          if version != session.version {
            return mcp_http_rpc_error(
              400,
              None,
              @mcp.RpcError::new(
                @mcp.INVALID_REQUEST,
                "MCP-Protocol-Version does not match the initialized session",
              ),
              [],
            )
          }
        None => ()
      }
      let ctx = McpRequestContext::{
        identity: active,
        role,
        modern: false,
        protocol_version: session.version,
        http: true,
      }
      let reply = mcp_process(state.runtime, ctx, value, None)
      match reply.response {
        Some(response) => mcp_http_json_reply(reply.http_status, response, [])
        None => mcp_http_empty_reply(reply.http_status, [])
      }
    }
  } else {
    let ctx = McpRequestContext::{
      identity: active,
      role,
      modern: true,
      protocol_version: @mcp.LATEST_PROTOCOL_VERSION,
      http: true,
    }
    let reply = mcp_process(state.runtime, ctx, value, Some(headers))
    match reply.response {
      Some(response) =>
        if reply.notification {
          mcp_http_empty_reply(202, [])
        } else {
          mcp_http_json_reply(reply.http_status, response, [])
        }
      None =>
        mcp_http_empty_reply(
          if reply.notification {
            202
          } else {
            reply.http_status
          },
          [],
        )
    }
  }
}

///|
/// Authenticate/rate-limit from the request head (before the JSON body is
/// parsed), then route into mcp_http_handle_request. Returns the HTTP reply.
fn mcp_http_route(
  state : McpHttpState,
  method : String,
  path : String,
  headers : Map[String, String],
  body_text : String,
  duplicate : String?,
) -> McpHttpReply {
  let cfg = state.runtime.cfg
  let mut identity : @auth.Identity? = None
  let mut rejected : Int32? = None
  if cfg.auth_enabled {
    match mcp_http_bearer_token(headers) {
      None => rejected = Some(401)
      Some(token) =>
        match state.gate.present(token) {
          Accepted(id) => identity = Some(id)
          NotRequired => ()
          Rejected(_) => rejected = Some(401)
        }
    }
  }
  // Origin validation first: a browser page from an unapproved origin cannot
  // probe credential validity. Authentication is next, before any request
  // line/method/body handling ("authenticate before serving anything", P12).
  if !mcp_http_origin_allowed(cfg, headers) {
    return mcp_http_rpc_error(
      403,
      None,
      @mcp.RpcError::new(@mcp.FORBIDDEN, "invalid Origin header"),
      [],
    )
  }
  match rejected {
    Some(401) =>
      return mcp_http_rpc_error(
        401,
        None,
        @mcp.RpcError::new(
          @mcp.UNAUTHORIZED,
          "Unauthorized: missing or invalid bearer token",
        ),
        [("WWW-Authenticate", "Bearer realm=\"moonflux\"")],
      )
    Some(429) =>
      return mcp_http_rpc_error(
        429,
        None,
        @mcp.RpcError::new(@mcp.RATE_LIMITED, "Too many requests"),
        [],
      )
    Some(_) | None => ()
  }
  if rejected.is_none() {
    let now = @env.now().reinterpret_as_int64()
    let high_priority = match identity {
      Some(id) => id.high_priority
      None => false
    }
    if !cfg.limiter.allow(now, high_priority) {
      return mcp_http_rpc_error(
        429,
        None,
        @mcp.RpcError::new(@mcp.RATE_LIMITED, "Too many requests"),
        [],
      )
    }
    match identity {
      Some(id) =>
        if !cfg.limiter.allow_identity(id.name, id.max_rps, now) {
          return mcp_http_rpc_error(
            429,
            None,
            @mcp.RpcError::new(@mcp.RATE_LIMITED, "Too many requests"),
            [],
          )
        }
      None => ()
    }
  }
  mcp_http_handle_request(
    state, method, path, headers, body_text, duplicate, identity,
  )
}

///|
fn mcp_http_close(conn : McpHttpConn) -> Unit {
  if !conn.closed {
    conn.closed = true
    let _ = conn.stream.close()
  }
}

///|
fn mcp_http_flush(conn : McpHttpConn, now : Int64) -> Unit {
  if conn.closed || conn.outbox.length() == 0 {
    return
  }
  match conn.stream.send_some(conn.outbox) {
    Ok(n) =>
      if n > 0 {
        conn.last_ms = now
        conn.outbox = conn.outbox[n:conn.outbox.length()].to_owned()
        if conn.outbox.length() == 0 {
          mcp_http_close(conn)
        }
      }
    Err(WouldBlock) => ()
    Err(_) => mcp_http_close(conn)
  }
}

///|
fn mcp_http_conn_queue(conn : McpHttpConn, reply : McpHttpReply) -> Unit {
  conn.outbox = mcp_http_render(reply)
  conn.last_ms = @env.now().reinterpret_as_int64()
}

///|
fn mcp_http_try_handle(state : McpHttpState, conn : McpHttpConn) -> Unit {
  if conn.closed || conn.outbox.length() > 0 {
    return
  }
  let buf = conn.buf
  let sep = mcp_http_find_header_end(buf)
  if sep < 0 {
    if buf.length() > MCP_HTTP_MAX_HEADER_BYTES {
      mcp_http_conn_queue(
        conn,
        mcp_http_reply(413, "request headers are too large\n", "text/plain", []),
      )
    }
    return
  }
  if sep > MCP_HTTP_MAX_HEADER_BYTES {
    mcp_http_conn_queue(
      conn,
      mcp_http_reply(413, "request headers are too large\n", "text/plain", []),
    )
    return
  }
  let head_bytes : Array[Byte] = []
  for i in 0..<sep {
    head_bytes.push(buf[i])
  }
  let head = @utf8.decode_lossy(Bytes::from_array(head_bytes))
  let parsed = mcp_http_parse_head(head)
  let (method, path, headers, content_length, duplicate) = match parsed {
    Ok(parsed) => parsed
    Err(message) => {
      let status : Int32 = if message.contains("too large") { 413 } else { 400 }
      mcp_http_conn_queue(
        conn,
        mcp_http_reply(status, "\{message}\n", "text/plain", []),
      )
      return
    }
  }
  let body_start = sep + 4
  let total = body_start + content_length
  if buf.length() < total {
    if buf.length() > MCP_HTTP_MAX_HEADER_BYTES + MCP_HTTP_MAX_BODY_BYTES + 1024 {
      mcp_http_conn_queue(
        conn,
        mcp_http_reply(413, "request body is too large\n", "text/plain", []),
      )
    }
    return
  }
  let body_bytes : Array[Byte] = []
  for i in body_start..<total {
    body_bytes.push(buf[i])
  }
  let body_text = @utf8.decode_lossy(Bytes::from_array(body_bytes))
  // Host work may call note()/println(); keep stdout clean for HTTP too.
  mcp_stdout_to_stderr()
  let reply = mcp_http_route(state, method, path, headers, body_text, duplicate)
  mcp_stdout_restore()
  mcp_http_conn_queue(conn, reply)
  conn.buf = []
  mcp_http_flush(conn, @env.now().reinterpret_as_int64())
}

///|
fn mcp_serve_http(cfg : McpServeConfig, host : String, port : Int32) -> Unit {
  let runtime = match mcp_runtime_new(cfg) {
    Ok(runtime) => runtime
    Err(e) => fail("mcp: cannot start HTTP server: \{e}")
  }
  let listener = match @net.TcpListener::bind_listen(host, port) {
    Ok(listener) => listener
    Err(e) => fail("mcp: bind \{host}:\{port}: \{e}")
  }
  let _ = listener.set_accept_timeout_ms(1)
  cli_install_term_handler()
  let bound_port = match listener.local_port() {
    Ok(p) => p
    Err(_) => port
  }
  let auth_text = if cfg.auth_enabled {
    "auth enabled (static bearer)"
  } else {
    "authentication DISABLED (loopback only)"
  }
  warn(
    "mcp http: listening on http://\{host}:\{bound_port}/mcp (data-dir \{cfg.data_dir}; \{auth_text}; modern 2026-07-28 + legacy handshake; JSON responses only, no SSE)",
  )
  let state = McpHttpState::{
    runtime,
    gate: AuthGate::{ config: cfg.auth, data_dir: cfg.data_dir, },
    sessions: Map([]),
    counter: 0L,
  }
  let mut conns : Array[McpHttpConn] = []
  let chunk : FixedArray[Byte] = FixedArray::make(65536, b'\x00')
  while cli_term_requested() == 0 {
    let now = @env.now().reinterpret_as_int64()
    // flush queued responses; reap stalled or slow connections
    for conn in conns {
      mcp_http_flush(conn, now)
    }
    let live : Array[McpHttpConn] = []
    for conn in conns {
      let limit = if conn.outbox.length() > 0 {
        MCP_HTTP_WRITE_TIMEOUT_MS
      } else {
        MCP_HTTP_READ_TIMEOUT_MS
      }
      if !conn.closed && now - conn.last_ms > limit {
        if conn.outbox.length() > 0 {
          warn("mcp http: closing a stalled response writer")
        }
        mcp_http_close(conn)
      }
      if !conn.closed {
        live.push(conn)
      }
    }
    conns = live
    let mut any_out = false
    for conn in conns {
      if conn.outbox.length() > 0 {
        any_out = true
      }
    }
    let read_conns : Array[McpHttpConn] = []
    let fds : Array[Int32] = [listener.raw_fd()]
    for conn in conns {
      if conn.outbox.length() == 0 && !conn.closed {
        read_conns.push(conn)
        fds.push(conn.stream.raw_fd())
      }
    }
    let ready = match @net.poll_fds(fds, if any_out { 1 } else { 25 }, false) {
      Ok(ready) => ready
      Err(e) => {
        if cli_term_requested() != 0 {
          break
        }
        warn("mcp http: poll: \{e}")
        continue
      }
    }
    for idx in ready {
      if idx == 0 {
        while conns.length() < state.runtime.cfg.max_connections {
          match listener.accept() {
            Ok(stream) =>
              match stream.set_nonblocking(true) {
                Ok(_) => {
                  let now2 = @env.now().reinterpret_as_int64()
                  conns.push(McpHttpConn::{
                    stream,
                    buf: [],
                    outbox: b"",
                    created_ms: now2,
                    last_ms: now2,
                    closed: false,
                  })
                }
                Err(_) => {
                  let _ = stream.close()
                }
              }
            Err(_) => break
          }
        }
      } else {
        let ci = idx - 1
        if ci >= 0 && ci < read_conns.length() {
          let conn = read_conns[ci]
          if !conn.closed && conn.outbox.length() == 0 {
            match conn.stream.recv_some(chunk, chunk.length()) {
              Ok(0) => mcp_http_close(conn)
              Ok(n) => {
                for i in 0..<n {
                  conn.buf.push(chunk[i])
                }
                conn.last_ms = @env.now().reinterpret_as_int64()
                mcp_http_try_handle(state, conn)
              }
              Err(WouldBlock) => ()
              Err(_) => mcp_http_close(conn)
            }
          }
        }
      }
    }
  }
  for conn in conns {
    mcp_http_close(conn)
  }
  let _ = listener.close()
  warn("mcp http: shutting down")
}
