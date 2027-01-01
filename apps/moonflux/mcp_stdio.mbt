// SPDX-License-Identifier: Apache-2.0
// MCP stdio transport: one JSON-RPC message per line on stdin/stdout, logs on
// stderr, stdout carries protocol frames only. Legacy handshake versions are
// detected from the opening initialize; modern 2026-07-28 requests carry
// per-request _meta. stdin is read incrementally (fs_read, not read_stdin which
// waits for EOF), and stdout is guarded while host calls run so legacy note()
// diagnostics can never corrupt the protocol channel.

///|
priv struct McpStdioState {
  /// 0 = undecided, 1 = modern (2026-07-28), 2 = legacy handshake.
  mut era : Int32
  mut initialized : Bool
}

///|
fn mcp_request_id(value : Json) -> Json? {
  match value {
    Object(obj) =>
      match obj.get("id") {
        Some(id) =>
          match id {
            String(_) | Number(_, ..) => Some(id)
            _ => None
          }
        _ => None
      }
    _ => None
  }
}

///|
fn mcp_has_modern_meta(value : Json) -> Bool {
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
fn mcp_stdio_write(response : Json) -> Unit {
  println(@mcp.canonical_json(response))
  flush_streams()
}

///|
fn mcp_modern_initialize_error() -> @mcp.RpcError {
  let supported : Array[Json] = []
  for version in @mcp.modern_protocol_versions() {
    supported.push(Json::string(version))
  }
  let data : Map[String, Json] = Map([])
  data["supported"] = Json::array(supported)
  data["requested"] = Json::string("initialize")
  @mcp.RpcError::with_data(
    @mcp.UNSUPPORTED_PROTOCOL_VERSION,
    "initialize is not part of protocol 2026-07-28; use server/discover and per-request _meta",
    Json::object(data),
  )
}

///|
fn mcp_stdio_handle_line(
  runtime : McpRuntime,
  line : String,
  state : McpStdioState,
) -> Unit {
  let value = @json.parse(line) catch {
    e => {
      let err = @mcp.RpcError::new(@mcp.PARSE_ERROR, "Parse error: \{e}")
      mcp_stdio_write(@mcp.encode_error(None, err))
      return
    }
  }
  let incoming = match @mcp.parse_incoming(value) {
    Ok(incoming) => incoming
    Err(e) => {
      mcp_stdio_write(@mcp.encode_error(mcp_request_id(value), e))
      return
    }
  }
  match incoming {
    @mcp.Incoming::Notification(_note) => {
      // No response to notifications. Notifications do not decide the era or
      // satisfy the legacy initialize precondition.
      let ctx = McpRequestContext::{
        identity: None,
        role: None,
        modern: state.era == 1,
        protocol_version: if state.era == 1 {
          @mcp.LATEST_PROTOCOL_VERSION
        } else {
          @mcp.LATEST_LEGACY_VERSION
        },
        http: false,
      }
      mcp_stdout_to_stderr()
      let _ = mcp_process(runtime, ctx, value, None)
      mcp_stdout_restore()
    }
    @mcp.Incoming::Request(req) => {
      if req.method == "initialize" {
        if state.era == 1 {
          mcp_stdio_write(
            @mcp.encode_error(Some(req.id), mcp_modern_initialize_error()),
          )
          return
        }
        state.era = 2
        let ctx = McpRequestContext::{
          identity: None,
          role: None,
          modern: false,
          protocol_version: @mcp.LATEST_LEGACY_VERSION,
          http: false,
        }
        mcp_stdout_to_stderr()
        let reply = mcp_process(runtime, ctx, value, None)
        mcp_stdout_restore()
        match reply.response {
          Some(response) => mcp_stdio_write(response)
          None => ()
        }
        if reply.legacy_version is Some(_) {
          state.initialized = true
        }
        return
      }
      if state.era == 0 {
        if mcp_has_modern_meta(value) {
          state.era = 1
        } else {
          state.era = 2
          state.initialized = false
        }
      }
      if state.era == 2 && !state.initialized {
        let err = @mcp.RpcError::new(
          @mcp.INVALID_REQUEST,
          "Not initialized: send initialize first (legacy protocol), or use server/discover with 2026-07-28 per-request _meta",
        )
        mcp_stdio_write(@mcp.encode_error(Some(req.id), err))
        return
      }
      let ctx = McpRequestContext::{
        identity: None,
        role: None,
        modern: state.era == 1,
        protocol_version: if state.era == 1 {
          @mcp.LATEST_PROTOCOL_VERSION
        } else {
          @mcp.LATEST_LEGACY_VERSION
        },
        http: false,
      }
      mcp_stdout_to_stderr()
      let reply = mcp_process(runtime, ctx, value, None)
      mcp_stdout_restore()
      match reply.response {
        Some(response) => mcp_stdio_write(response)
        None => ()
      }
    }
  }
}

///|
fn mcp_stdio_mode_text(cfg : McpServeConfig) -> String {
  let mut parts = "read-only metadata"
  if cfg.allow_write {
    parts = parts + ", write enabled"
  }
  if cfg.allow_read_data {
    parts = parts + ", data preview enabled"
  }
  parts
}

///|
fn mcp_serve_stdio(cfg : McpServeConfig) -> Unit {
  let runtime = match mcp_runtime_new(cfg) {
    Ok(runtime) => runtime
    Err(e) => fail("mcp: cannot start stdio server: \{e}")
  }
  cli_install_term_handler()
  warn(
    "mcp stdio: ready (data-dir \{cfg.data_dir}; \{mcp_stdio_mode_text(cfg)}; modern 2026-07-28 + legacy handshake)",
  )
  let state = McpStdioState::{ era: 0, initialized: false, }
  let buf : FixedArray[Byte] = FixedArray::make(4096, b'\x00')
  let mut pending : Array[Byte] = []
  let running = true
  while running && cli_term_requested() == 0 {
    let n = @fs.fs_read(0, buf, 4096)
    if n < 0 {
      if cli_term_requested() != 0 {
        break
      }
      if n == -4 {
        continue
      }
      warn("mcp stdio: read error (\{n}); exiting")
      break
    }
    if n == 0 {
      break
    }
    for i in 0..<n {
      pending.push(buf[i])
    }
    let mut more = true
    while more {
      let mut newline = -1
      for i, byte in pending {
        if byte == b'\n' {
          newline = i
          break
        }
      }
      if newline < 0 {
        more = false
      } else {
        let seg : Array[Byte] = []
        for i in 0..<newline {
          seg.push(pending[i])
        }
        let rest : Array[Byte] = []
        for i in (newline + 1)..<pending.length() {
          rest.push(pending[i])
        }
        pending = rest
        let line = @utf8.decode_lossy(Bytes::from_array(seg)).trim().to_owned()
        if line.length() > 0 {
          mcp_stdio_handle_line(runtime, line, state)
        }
      }
    }
  }
  warn("mcp stdio: stdin closed or terminated; exiting")
}
