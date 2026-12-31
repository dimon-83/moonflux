// SPDX-License-Identifier: Apache-2.0
// WebSocket server-push subscription role: authenticated external clients
// subscribe to one Moonflux topic, and the server sends each record's value to
// every current subscriber. The browser MFS gateway is a different transport.
//
// This is a live fanout server with a server-level cursor, not a durable
// per-subscriber consumer: no ack, no resume, no redelivery. See README 261.

///|
const WS_PUSH_WINDOW : Int32 = 256

///|
const WS_PUSH_HIGH_WATER_BYTES : Int32 = 1024 * 1024

///|
const WS_PUSH_MAX_OUTBOX_BYTES : Int32 = 8 * 1024 * 1024

///|
const WS_PUSH_STALL_MS : Int64 = 5000L

///|
/// Validates `--from`. `None` means the source position (beginning/end) needs
/// the log/leader; `Some(offset)` is the explicit absolute offset.
fn ws_push_from_offset(from : String) -> Result[Int64?, String] {
  if from == "beginning" || from == "end" {
    return Ok(None)
  }
  if from.has_prefix("offset:") {
    let text = from[7:from.length()].to_owned()
    match (Ok(@string.parse_int(text[0:text.length()])) catch { e => Err(e) }) {
      Ok(n) if n >= 0 => Ok(Some(n.to_int64()))
      _ => Err("--from offset:<n> expects a non-negative integer, got \{from}")
    }
  } else {
    Err("--from must be end, beginning or offset:<n> (got \{from})")
  }
}

///|
/// Resolves the initial push cursor. Local sources use the log's first offset
/// for beginning; a cluster source uses 0, like the existing topic source.
fn ws_push_resolve_from(
  from : String,
  first : Int64,
  end : Int64,
) -> Result[Int64, String] {
  match ws_push_from_offset(from) {
    Ok(Some(offset)) => Ok(offset)
    Ok(None) => if from == "beginning" { Ok(first) } else { Ok(end) }
    Err(e) => Err(e)
  }
}

///|
/// Queues one frame for push mode. Returns true only when the frame was added
/// to the outbox; a subscriber whose queue would exceed the bound is dropped.
fn ws_push_queue(conn : WsServerConn, opcode : Int32, payload : Bytes) -> Bool {
  if conn.closed {
    return false
  }
  let frame = ws_encode_frame(opcode, payload)
  if conn.outbox.length() + frame.length() > WS_PUSH_MAX_OUTBOX_BYTES {
    warn(
      "ws-push: dropping subscriber whose outbound queue exceeded \{WS_PUSH_MAX_OUTBOX_BYTES} bytes\n",
    )
    ws_server_close(conn)
    return false
  }
  if conn.outbox.length() == 0 {
    conn.outbox_progress_ms = now_ms()
  }
  conn.outbox = webhook_append_bytes(conn.outbox, frame)
  true
}

///|
fn ws_push_flush(conn : WsServerConn, now : Int64) -> Unit {
  if conn.closed || conn.outbox.length() == 0 {
    return
  }
  match conn.stream.send_some(conn.outbox) {
    Ok(n) =>
      if n > 0 {
        conn.outbox_progress_ms = now
        conn.outbox = conn.outbox[n:conn.outbox.length()].to_owned()
      }
    Err(e) => {
      warn("ws-push: subscriber write failed: \{e}\n")
      ws_server_close(conn)
    }
  }
}

///|
fn ws_push_expire_stalled(conn : WsServerConn, now : Int64) -> Unit {
  if !conn.closed &&
    conn.outbox.length() > 0 &&
    now - conn.outbox_progress_ms >= WS_PUSH_STALL_MS {
    warn("ws-push: dropping stalled subscriber (no write progress)\n")
    ws_server_close(conn)
  }
}

///|
fn ws_push_has_open(conns : Array[WsServerConn]) -> Bool {
  for conn in conns {
    if !conn.closed && conn.phase == WS_SERVER_OPEN {
      return true
    }
  }
  false
}

///|
fn ws_push_any_outbox(conns : Array[WsServerConn]) -> Bool {
  for conn in conns {
    if !conn.closed && conn.outbox.length() > 0 {
      return true
    }
  }
  false
}

///|
fn ws_push_below_high_water(conns : Array[WsServerConn]) -> Bool {
  for conn in conns {
    if !conn.closed &&
      conn.phase == WS_SERVER_OPEN &&
      conn.outbox.length() >= WS_PUSH_HIGH_WATER_BYTES {
      return false
    }
  }
  true
}

///|
/// Sends a read window to every currently open subscriber, one record at a
/// time. It stops before a record when any subscriber's outbox is at the high
/// water mark, so a slow subscriber pauses the shared cursor instead of
/// forcing unbounded buffering. Returns the next cursor when at least one
/// record was queued to at least one subscriber.
fn ws_push_send_entries(
  conns : Array[WsServerConn],
  entries : Array[@log.LogEntry],
  frame : String,
) -> Result[Int64?, String] {
  if frame == "text" {
    for entry in entries {
      let value = entry.record.value
      match (Ok(@utf8.decode(value[0:value.length()])) catch { e => Err(e) }) {
        Ok(_) => ()
        Err(_) =>
          return Err(
            "ws-push: record at offset \{entry.offset} is not valid UTF-8 for --frame text",
          )
      }
    }
  }
  let opcode = if frame == "text" { WS_TEXT } else { WS_BINARY }
  let mut next : Int64? = None
  for entry in entries {
    if !ws_push_has_open(conns) || !ws_push_below_high_water(conns) {
      break
    }
    let mut queued = false
    for conn in conns {
      if !conn.closed && conn.phase == WS_SERVER_OPEN {
        if ws_push_queue(conn, opcode, entry.record.value) {
          queued = true
        }
      }
    }
    let now = now_ms()
    for conn in conns {
      ws_push_flush(conn, now)
    }
    if queued {
      next = Some(entry.offset + 1L)
    }
  }
  Ok(next)
}

///|
/// Serves the push subscription role until interrupted. Records come from one
/// partition (partition 0) of `cfg.bridge.topic`; each record value is one
/// WebSocket data message. Inbound data frames are refused by the shared frame
/// handler; only control frames are accepted.
fn ws_push_loop(
  cfg : WsServerConfig,
  from : String,
  listener : @net.TcpListener,
) -> Unit {
  let bridge = cfg.bridge
  let topic = bridge.topic
  let is_cluster = bridge.control is Some(_)
  let mut local_log : @log.SegmentedLog? = None
  let mut cluster_consumer : @client.Consumer? = None
  let mut cursor = 0L
  if is_cluster {
    let sc = match bridge.control {
      Some(sc) => sc
      None => fail("ws-push: internal: cluster mode without a control plane")
    }
    let leader = match leader_address(sc, topic, 0, bridge.link) {
      Ok(address) => address
      Err(e) => fail("ws-push: topic \{topic}: \{e}")
    }
    if leader.length() == 0 {
      fail(
        "ws-push: topic \{topic} has no leader — declare it and give the cluster a data node",
      )
    }
    let (host, port) = parse_listen_addr(leader)
    let consumer = match
      connect_consumer_transport_timeout(
        host,
        port,
        bridge.link.token,
        bridge.link.tls,
        2000,
      ) {
      Ok(consumer) => consumer
      Err(e) => fail("ws-push: connect \{leader}: \{e}")
    }
    let leo = match watermarks_of(leader, topic, 0, bridge.link) {
      Ok((_, leo)) => leo
      Err(e) => fail("ws-push: topic \{topic}: \{e}")
    }
    cursor = match ws_push_resolve_from(from, 0L, leo) {
      Ok(offset) => offset
      Err(e) => fail(e)
    }
    cluster_consumer = Some(consumer)
  } else {
    let log = match open_topic_log_shared(bridge.data_dir, topic) {
      Ok(log) => log
      Err(e) => fail("ws-push: topic \{topic}: \{e}")
    }
    cursor = match
      ws_push_resolve_from(from, log.first_offset(), log.high_watermark()) {
      Ok(offset) => offset
      Err(e) => fail(e)
    }
    local_log = Some(log)
  }
  let mut conns : Array[WsServerConn] = []
  let chunk : FixedArray[Byte] = FixedArray::make(65536, b'\x00')
  while cli_term_requested() == 0 {
    let now = now_ms()
    for conn in conns {
      ws_push_flush(conn, now)
      ws_push_expire_stalled(conn, now)
    }
    let live : Array[WsServerConn] = []
    for conn in conns {
      if !conn.closed {
        live.push(conn)
      }
    }
    conns = live
    // Do not read client frames while a connection has queued outbound data:
    // the shared frame handler uses short blocking writes for pong/close, and
    // those must never overtake an unfinished data frame.
    let read_conns : Array[WsServerConn] = []
    let any_outbox = ws_push_any_outbox(conns)
    for conn in conns {
      if !conn.closed && conn.outbox.length() == 0 {
        read_conns.push(conn)
      }
    }
    let fds : Array[Int32] = [listener.raw_fd()]
    for conn in read_conns {
      fds.push(conn.stream.raw_fd())
    }
    let ready = match
      @net.poll_fds(fds, if any_outbox { 10 } else { 50 }, false) {
      Ok(ready) => ready
      Err(e) => {
        warn("ws-push poll: \{e}\n")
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
        if ci >= 0 && ci < read_conns.length() {
          let conn = read_conns[ci]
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
    if ws_push_has_open(conns) && ws_push_below_high_water(conns) {
      if is_cluster {
        match cluster_consumer {
          Some(consumer) =>
            match
              consumer.fetch_partition_window(topic, 0, cursor, WS_PUSH_WINDOW) {
              Ok(window) =>
                match ws_push_send_entries(conns, window.entries, cfg.frame) {
                  Ok(Some(next)) => cursor = next
                  Ok(None) => ()
                  Err(e) => fail(e)
                }
              Err(e) => fail("ws-push: fetch \{topic}[0]: \{e}")
            }
          None => fail("ws-push: internal: no cluster consumer")
        }
      } else {
        let log = match local_log {
          Some(log) => log
          None => fail("ws-push: internal: no local log")
        }
        let end = log.high_watermark()
        if cursor >= end {
          // A follower must reopen (uncached) to see another process's appends,
          // exactly like the pipeline's topic source.
          let reopened = match open_topic_log_shared(bridge.data_dir, topic) {
            Ok(log) => log
            Err(e) => fail("ws-push: topic \{topic}: \{e}")
          }
          local_log = Some(reopened)
        }
        let log = match local_log {
          Some(log) => log
          None => fail("ws-push: internal: no local log")
        }
        if cursor < log.high_watermark() {
          let entries = match log.read(cursor, WS_PUSH_WINDOW) {
            Ok(entries) => entries
            Err(e) => fail("ws-push: read \{topic}: \{e}")
          }
          match ws_push_send_entries(conns, entries, cfg.frame) {
            Ok(Some(next)) => cursor = next
            Ok(None) => ()
            Err(e) => fail(e)
          }
        }
      }
    }
  }
  for conn in conns {
    ws_server_close(conn)
  }
  match cluster_consumer {
    Some(consumer) => consumer.close()
    None => ()
  }
}

///|
/// `moonflux ws-push --listen host:port --topic T (--data-dir D | --control SC)
///   [--secret S] [--path /ws] [--from end|beginning|offset:N]
///   [--frame binary|text]`
fn cmd_ws_push(argv : Array[String]) -> Unit {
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
      "ws-push needs exactly one of --data-dir DIR (local topic) or --control SC (cluster topic)",
    )
  }
  let secret = match flags.get("secret") {
    Some(text) => text
    None =>
      match @env.get_env_var("MOONFLUX_WS_SECRET") {
        Some(text) => text
        None =>
          fail(
            "ws-push requires a shared secret: set --secret or MOONFLUX_WS_SECRET",
          )
      }
  }
  if secret.length() == 0 {
    fail("ws-push secret must not be empty")
  }
  let path = flags.get("path") |> unwrap_or("/ws")
  if !path.has_prefix("/") {
    fail("--path must start with /")
  }
  let from = flags.get("from") |> unwrap_or("end")
  match ws_push_from_offset(from) {
    Ok(_) => ()
    Err(e) => fail(e)
  }
  let frame = flags.get("frame") |> unwrap_or("binary")
  if frame != "binary" && frame != "text" {
    fail("--frame must be binary or text")
  }
  let (host, port) = parse_listen_addr(listen)
  let listener = match @net.TcpListener::bind_listen(host, port) {
    Ok(listener) => listener
    Err(e) => fail("ws-push bind \{listen}: \{e}")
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
    ack: false,
    bridge,
    push: true,
    frame,
  }
  let destination = match bridge.control {
    Some(sc) => "cluster topic \{bridge.topic} via \{sc}"
    None => "local topic \{bridge.topic} under \{bridge.data_dir}"
  }
  note(
    "ws-push listening on ws://\{host}:\{port}\{path} -> \{destination} (from=\{from}, frame=\{frame}); authenticate with Authorization: Bearer <secret> (or X-Webhook-Secret); subscribers share one live cursor, no ack/resume",
  )
  warn(
    "ws-push: plaintext WebSocket with shared-secret auth; put TLS in front of it before exposing it beyond a trusted network\n",
  )
  ws_push_loop(cfg, from, listener)
  let _ = listener.close()
  cli_exit(0)
}
