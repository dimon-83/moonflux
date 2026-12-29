// SPDX-License-Identifier: Apache-2.0
// The connection hub: one thread, many connections (P5).
//
// Before this, `serve` accepted a connection and serviced it until it
// closed. That is fine for a CLI that connects, asks, and leaves — and
// fatal for anything that stays: a browser's WebSocket held the single
// slot, and every other client looked like a hung cluster. P4's gate hit
// exactly that.
//
// The fix is not threads. Each node is a single-threaded loop that
// alternates between serving and housekeeping (AGENTS §1.2), and this
// keeps that shape: poll every connection, advance the ones that have
// bytes, and never wait on one while another has work.
//
// A connection is a small state machine, not a function call stack:
//   reading → (a whole frame arrived?) → dispatch → writing → reading
// Partial frames simply stay buffered until the rest arrives, which is
// what lets a slow client coexist with a fast one.

///|
/// How much one connection may buffer before the hub gives up on it:
/// one protocol batch — the largest data frame a peer has any business
/// sending — plus an envelope's worth of slack (frame header, topic
/// name, a WebSocket header).
///
/// It used to be a hand-written 8 MiB, which sat *below* the 16 MiB
/// batch the decoder accepts. An 8.7 MiB produce was therefore refused
/// by a cap the sender could not know about, and the refusal looked
/// like a connection reset with nothing in the log (P15). A transport
/// may not be stricter than the protocol it carries without saying so;
/// now the bound is derived from the protocol, and crossing it is
/// reported rather than silent.
const MAX_INBOX_BYTES : Int32 = @protocol.MAX_BATCH_BYTES + 1048576

///|
/// The same bound for the write side. The server's own largest reply is
/// one batch frame, so a peer that reads at all never reaches it; a
/// peer that has stopped reading is dropped instead of being allowed to
/// grow this process's heap. Reported, like the inbox.
const MAX_OUTBOX_BYTES : Int32 = @protocol.MAX_BATCH_BYTES + 1048576

///|
/// One served connection.
pub struct HubConnection {
  /// The plain socket under this connection: kept for polling, even
  /// when the bytes themselves travel through a TLS session.
  socket : @net.TcpStream
  /// What the layers above actually read and write: a plain socket, or a
  /// TLS session over it (P12), decided once when the connection is
  /// adopted.
  stream : @net.Stream
  /// The TLS session while it is being negotiated, and afterwards.
  tls : @tls.TlsSession?
  /// bytes read from the socket, not yet consumed by the parser
  mut inbox : Bytes
  /// bytes read this round, not yet joined into `inbox`. Kept apart
  /// because joining on every read made receiving a batch quadratic —
  /// 8 KiB reads copied a 17 MiB buffer 2,000 times, and a 20 MiB
  /// produce took ten seconds of pure memcpy (P15). One join per poll
  /// round costs the same bytes once.
  mut pending : Array[Bytes]
  /// how many bytes `pending` holds
  mut pending_len : Int32
  /// for WebSocket connections: payload bytes unwrapped from WS frames,
  /// waiting for the frame parser. A WS frame is *envelope*, the bytes
  /// inside it are the session's frames — conflating the two makes every
  /// command look like it has cmd 0 (which is what the first cut did).
  mut decoded : Bytes
  /// replies queued for this peer, not yet written
  mut outbox : Bytes
  /// the session state: what this connection speaks and where it is
  mut phase : Phase
  /// who this connection is, once it has said so (P12). `None` while
  /// unauthenticated: the transport refuses to serve commands then, so
  /// a handler never sees `None` on a path that requires an identity.
  mut identity : @auth.Identity?
  /// when the TLS handshake must be finished by (0 for plaintext). A
  /// deadline the *loop* checks, not one the socket enforces: no call in
  /// this file waits for a peer any more.
  tls_deadline : Int64
  /// the configured handshake window, for the log line when it expires
  window_hint_ms : Int32
  /// a label for logs: "tcp" or "websocket"
  mut kind : String
}

///|
#derive(Debug, Eq)
pub(all) enum Phase {
  /// A TLS session is being negotiated on this connection. It is stepped
  /// once per poll round and never waited on (P13): waiting is what made
  /// a peer that connects and says nothing expensive.
  TlsHandshake
  /// Waiting for the handshake (HELLO as a frame, or an HTTP upgrade).
  Handshake
  /// Handshake done; frames are serviced as they complete.
  Frames
  /// The peer went away; the hub drops it on the next pass.
  Closed
}

///|
/// What the hub needs to know about one request to answer it. The
/// handlers are the same functions the single-connection path uses — the
/// hub only decides *when* they run.
pub(all) struct HubHandler {
  /// Handles one complete frame, returning the reply frame to send.
  ///
  /// The identity is the *connection's*, resolved by the AUTH exchange
  /// this layer owns (it already owns the handshake): `None` means the
  /// session has not authenticated, and a handler that needs an
  /// identity must say so rather than invent one.
  on_frame : (@client.Frame, @auth.Identity?) -> @client.Frame
  /// Called once the handshake completes (after WELCOME is queued).
  on_ready : () -> Unit
  /// The node's credential table. Owned here because *this* is the
  /// layer that knows whether a connection has presented a credential —
  /// per-connection session state, which is precisely what the hub has
  /// and a dispatcher does not.
  auth : AuthGate
}

///|
/// Adds the metrics/health surface (P35). The listener joins the SAME poll
/// set: this is a second *socket*, not a second thread, and a scrape is
/// answered inside the round that found it ready.
pub fn ConnectionHub::with_metrics(
  self : ConnectionHub,
  listener : @net.TcpListener,
  metrics : Metrics,
  health : () -> Array[(String, Bool)],
) -> ConnectionHub {
  self.metrics_listener = Some(listener)
  self.metrics = Some(metrics)
  self.health = Some(health)
  self
}

///|
/// The hub: an accept backlog plus every connection currently open.
pub struct ConnectionHub {
  listener : @net.TcpListener
  /// Present when this listener speaks TLS (P12). The hub does not care
  /// beyond "attach a session and drive it": TLS is a property of the
  /// transport, and the protocol above is identical. Mutable so the
  /// rotation watcher (P24) can swap in a fresh context for NEW
  /// connections — sessions already established keep the context they
  /// were built on until they close naturally.
  mut tls : @tls.TlsContext?
  mut conns : Array[HubConnection]
  /// the longest frame header + the largest payload this server accepts
  max_frame : Int32
  poll_timeout_ms : Int32
  /// The metrics/health listener (P35), when this server has one. It sits at
  /// the END of the poll set on purpose: connections are `index - 1` in the
  /// existing math, and appending a listener keeps every one of those indices
  /// valid. A read-only HTTP surface is not a command path, so it does not go
  /// through `handler` and cannot reach the protocol above.
  mut metrics_listener : @net.TcpListener?
  /// The counters this process publishes.
  mut metrics : Metrics?
  /// The health checks `/healthz` answers with, evaluated per request.
  mut health : (() -> Array[(String, Bool)])?
  /// how long one accepted connection may spend in its TLS handshake.
  /// A parameter, not a constant, because the cost of a peer that
  /// connects and says nothing is paid by the *loop*: the control plane
  /// keeps a 3s liveness window, so it takes a tighter bound than a data
  /// port whose peers are all nodes it already knows.
  handshake_deadline_ms : Int32
  /// Maximum simultaneously open connections (0 = unlimited). Enforced at
  /// accept time, before the connection enters the poll set.
  mut max_connections : Int32
  /// Connections refused at the cap (first refusal and every 1000th are
  /// logged, so an attacker cannot flood the log).
  mut refused_connections : Int64
  /// Application-frame rate limiter (0 rps = disabled).
  rate_limiter : RateLimiter
}

///|
pub fn ConnectionHub::new(
  listener : @net.TcpListener,
  poll_timeout_ms : Int32,
) -> ConnectionHub {
  ConnectionHub::{
    listener,
    tls: None,
    conns: [],
    metrics_listener: None,
    metrics: None,
    health: None,
    max_frame: @client.MAX_FRAME_PAYLOAD + 13,
    poll_timeout_ms,
    handshake_deadline_ms: HANDSHAKE_DEADLINE_MS,
    max_connections: 0,
    refused_connections: 0L,
    rate_limiter: RateLimiter::new(),
  }
}

///|
/// Admission cap for simultaneously open connections. A peer that connects
/// over the cap is closed immediately instead of being adopted: without a cap
/// a client could exhaust the process's descriptors and heap one idle socket
/// at a time, and the single-threaded loop would have to poll every one of
/// them on every round. `0` means unlimited (the pre-cap behaviour).
pub fn ConnectionHub::with_max_connections(
  self : ConnectionHub,
  max_connections : Int32,
) -> ConnectionHub {
  self.max_connections = max_connections
  self
}

///|
pub fn ConnectionHub::with_max_rps(
  self : ConnectionHub,
  max_rps : Int32,
) -> ConnectionHub {
  self.rate_limiter.max_rps = max_rps
  self
}

///|
/// `--max-rps-reserve N`: tokens reserved for high-priority credentials in
/// the process-wide bucket. The default 0 preserves the old behaviour.
pub fn ConnectionHub::with_max_rps_reserve(
  self : ConnectionHub,
  reserve : Int32,
) -> ConnectionHub {
  self.rate_limiter.reserve = reserve
  self
}

///|
/// Parse the process-wide rate-limit pair together, so the reserve can be
/// checked against the cap at startup instead of silently making no sense.
pub fn ConnectionHub::with_rate_limit_flags(
  self : ConnectionHub,
  flags : Flags,
) -> ConnectionHub {
  let max_rps = max_rps_flag(flags)
  let reserve = max_rps_reserve_flag(flags)
  if reserve > 0 && max_rps <= 0 {
    fail(
      "--max-rps-reserve requires --max-rps N (N > 0); --max-rps is \{max_rps}",
    )
  }
  if reserve > max_rps {
    fail(
      "--max-rps-reserve (\{reserve}) must not exceed --max-rps (\{max_rps})",
    )
  }
  self.rate_limiter.max_rps = max_rps
  self.rate_limiter.reserve = reserve
  self
}

///|
/// Process-wide token bucket for application frames (after the session
/// handshake; HELLO/AUTH are not charged). `max_rps <= 0` disables it. One
/// bucket per server process, not per connection: opening more sockets must
/// not multiply the request budget — a shed request gets a structured
/// `ERR_OVERLOADED` reply and leaves the connection open for a retry.
struct RateLimiter {
  mut max_rps : Int32
  /// A low-priority request must leave this many tokens behind. The check is
  /// `tokens >= 1 + reserve`, so a low-priority grant cannot dip into the
  /// reserve; high-priority grants only need one token.
  mut reserve : Int32
  mut tokens : Double
  mut last_ms : Int64
  mut rejected : Int64
  /// Per-credential buckets keyed by credential name (the set is bounded by
  /// auth.json, never by request payload). A credential with max_rps > 0 is
  /// limited by its own bucket in addition to the process-wide bucket.
  buckets : Map[String, Bucket]
}

///|
fn RateLimiter::new() -> RateLimiter {
  RateLimiter::{
    max_rps: 0,
    reserve: 0,
    tokens: 0.0,
    last_ms: 0L,
    rejected: 0L,
    buckets: {},
  }
}

///|
fn RateLimiter::allow(
  self : RateLimiter,
  now : Int64,
  high_priority : Bool,
) -> Bool {
  if self.max_rps <= 0 {
    return true
  }
  let burst = self.max_rps.to_double()
  if self.last_ms == 0L {
    self.last_ms = now
    self.tokens = burst
  } else {
    let elapsed = now - self.last_ms
    if elapsed > 0L {
      self.tokens = self.tokens + elapsed.to_double() * burst / 1000.0
      if self.tokens > burst {
        self.tokens = burst
      }
      self.last_ms = now
    }
  }
  let need = if high_priority { 1.0 } else { 1.0 + self.reserve.to_double() }
  if self.tokens >= need {
    self.tokens -= 1.0
    true
  } else {
    self.rejected += 1L
    false
  }
}

///|
struct Bucket {
  mut max_rps : Int32
  mut tokens : Double
  mut last_ms : Int64
  mut rejected : Int64
}

///|
fn Bucket::new(max_rps : Int32) -> Bucket {
  Bucket::{ max_rps, tokens: 0.0, last_ms: 0L, rejected: 0L, }
}

///|
fn Bucket::allow(self : Bucket, now : Int64) -> Bool {
  let burst = self.max_rps.to_double()
  if self.last_ms == 0L {
    self.last_ms = now
    self.tokens = burst
  } else {
    let elapsed = now - self.last_ms
    if elapsed > 0L {
      self.tokens = self.tokens + elapsed.to_double() * burst / 1000.0
      if self.tokens > burst {
        self.tokens = burst
      }
      self.last_ms = now
    }
  }
  if self.tokens >= 1.0 {
    self.tokens -= 1.0
    true
  } else {
    self.rejected += 1L
    false
  }
}

///|
/// Charge one request against a credential's own quota. `max_rps <= 0` means
/// the credential has no personal cap (returns true). The bucket is stored
/// back explicitly because map reads yield a value copy.
fn RateLimiter::allow_identity(
  self : RateLimiter,
  name : String,
  max_rps : Int32,
  now : Int64,
) -> Bool {
  if max_rps <= 0 {
    return true
  }
  let bucket = match self.buckets.get(name) {
    Some(bucket) => bucket
    None => Bucket::new(max_rps)
  }
  bucket.max_rps = max_rps
  let allowed = bucket.allow(now)
  self.buckets[name] = bucket
  allowed
}

///|
/// `--max-rps N`: application-frame rate limit for the hub (default 0 = off).
/// Non-numeric or negative values are refused by name.
fn max_rps_flag(flags : Flags) -> Int32 {
  match flags.get("max-rps") {
    None => 0
    Some(text) =>
      match
        (Ok(@string.parse_int(text[0:text.length()])) catch { e => Err(e) }) {
        Ok(n) if n >= 0 => n
        _ => fail("--max-rps expects a non-negative integer, got \{text}")
      }
  }
}

///|
/// `--max-rps-reserve N`: tokens in the process-wide bucket that only a
/// high-priority credential may spend (default 0 = no reservation).
fn max_rps_reserve_flag(flags : Flags) -> Int32 {
  match flags.get("max-rps-reserve") {
    None => 0
    Some(text) =>
      match
        (Ok(@string.parse_int(text[0:text.length()])) catch { e => Err(e) }) {
        Ok(n) if n >= 0 => n
        _ =>
          fail("--max-rps-reserve expects a non-negative integer, got \{text}")
      }
  }
}

///|
/// The process-wide admission cap: 1024 open connections by default,
/// `--max-connections N` overrides it, and `0` disables the cap explicitly.
/// A non-numeric or negative value is refused by name rather than silently
/// treated as unlimited.
const DEFAULT_MAX_CONNECTIONS : Int32 = 1024

///|
fn max_connections_flag(flags : Flags) -> Int32 {
  match flags.get("max-connections") {
    None => DEFAULT_MAX_CONNECTIONS
    Some(text) =>
      match
        (Ok(@string.parse_int(text[0:text.length()])) catch { e => Err(e) }) {
        Ok(n) if n >= 0 => n
        _ =>
          fail("--max-connections expects a non-negative integer, got \{text}")
      }
  }
}

///|
/// The same hub, speaking TLS on this listener.
pub fn ConnectionHub::with_tls(
  self : ConnectionHub,
  tls : @tls.TlsContext,
) -> ConnectionHub {
  ConnectionHub::{
    listener: self.listener,
    tls: Some(tls),
    conns: self.conns,
    metrics_listener: self.metrics_listener,
    metrics: self.metrics,
    health: self.health,
    max_frame: self.max_frame,
    poll_timeout_ms: self.poll_timeout_ms,
    handshake_deadline_ms: self.handshake_deadline_ms,
    max_connections: self.max_connections,
    refused_connections: self.refused_connections,
    rate_limiter: self.rate_limiter,
  }
}

///|
/// Swaps in a rotated TLS context (P24): only connections accepted
/// AFTER this see the new certificate; handshakes already in flight
/// finish on the context they started with, which is exactly the
/// semantics a cert rotation wants — nothing existing is dropped.
pub fn ConnectionHub::rotate_tls(
  self : ConnectionHub,
  next : @tls.TlsContext,
) -> Unit {
  self.tls = Some(next)
}

///|
/// The same hub, with a tighter handshake bound. See
/// `handshake_deadline_ms`: this is the knob that decides how much a
/// peer that connects and says nothing can cost the loop.
pub fn ConnectionHub::with_handshake_deadline(
  self : ConnectionHub,
  ms : Int32,
) -> ConnectionHub {
  ConnectionHub::{
    listener: self.listener,
    tls: self.tls,
    conns: self.conns,
    metrics_listener: self.metrics_listener,
    metrics: self.metrics,
    health: self.health,
    max_frame: self.max_frame,
    poll_timeout_ms: self.poll_timeout_ms,
    handshake_deadline_ms: ms,
    max_connections: self.max_connections,
    refused_connections: self.refused_connections,
    rate_limiter: self.rate_limiter,
  }
}

///|
/// Registers an accepted stream as a connection.
///
/// The TLS handshake is **stepped, not waited on** (P13). The session is
/// attached here and driven one step per poll round from `service`; the
/// deadline below is checked by the loop. The first design ran the
/// handshake to completion here with a receive deadline, which is simpler
/// to read and was wrong in the way that matters: a peer that connects
/// and says nothing held the loop for the whole deadline, and enough of
/// them starved the connections that had real work (a measured failure —
/// a live node was declared dead). Bounding how many such waits a round
/// may do only converts it into head-of-line blocking, because the stalled
/// peer sits at the front of the backlog. Not waiting at all is the fix.
fn ConnectionHub::adopt(self : ConnectionHub, stream : @net.TcpStream) -> Unit {
  // non-blocking *before* the session is attached: every SSL call must
  // return "wants more" rather than block, which is what lets the loop
  // step it
  match stream.set_nonblocking(true) {
    Ok(_) => ()
    Err(e) => {
      note("dropping a connection: cannot go non-blocking (\{e})")
      return
    }
  }
  match self.tls {
    None =>
      self.conns.push(HubConnection::{
        socket: stream,
        stream: stream.stream(),
        tls: None,
        inbox: b"",
        pending: [],
        pending_len: 0,
        decoded: b"",
        outbox: b"",
        phase: Handshake,
        tls_deadline: 0L,
        window_hint_ms: 0,
        kind: "tcp",
        identity: None,
      })
    Some(context) => {
      let attached = match context.attach(stream.raw_fd()) {
        Ok(attached) => attached
        Err(e) => {
          note("dropping a connection: \{e}")
          let _ = stream.close()
          return
        }
      }
      self.conns.push(HubConnection::{
        socket: stream,
        stream: @native.tls_stream_over(stream, attached),
        tls: Some(attached),
        inbox: b"",
        pending: [],
        pending_len: 0,
        decoded: b"",
        outbox: b"",
        phase: TlsHandshake,
        tls_deadline: now_ms() + self.handshake_deadline_ms.to_int64(),
        window_hint_ms: self.handshake_deadline_ms,
        kind: "tls",
        identity: None,
      })
    }
  }
}

///|
/// The deadline this connection was given, for the log line. Kept as a
/// derived read rather than a second stored field: two copies of a
/// number is one copy too many.
fn HubConnection::handshake_ms_hint(self : HubConnection) -> Int32 {
  self.window_hint_ms
}

///|
/// One step of a TLS handshake. `true` when the connection moved on (or
/// was dropped), so the caller knows whether its phase changed.
fn step_handshake(conn : HubConnection) -> Unit {
  let session = match conn.tls {
    Some(session) => session
    None => {
      conn.phase = Handshake
      return
    }
  }
  match session.accept() {
    Ok(Done) => conn.phase = Handshake
    Ok(Pending(_)) =>
      // nothing to do: the next round steps it again. There is no
      // direction to poll for here — SSL_accept reads and writes the
      // socket itself, and a step that is not ready costs nothing.
      if conn.tls_deadline != 0L && now_ms() > conn.tls_deadline {
        note(
          "dropping a connection: TLS handshake did not finish within \{conn.handshake_ms_hint()}ms",
        )
        conn.phase = Closed
      }
    Err(e) => {
      note("TLS handshake failed: \{e}")
      conn.phase = Closed
    }
  }
}

///|
/// How long a TLS handshake may take before the connection is dropped.
const HANDSHAKE_DEADLINE_MS : Int32 = 2000

///|
/// Answers the metrics listener's queued scrapes, at most a few per round.
/// A bounded number on purpose: a scrape is a nicety and must never let a
/// hundred of them starve the data plane's connections (the P13 question —
/// "does this make one round longer?" — answered by capping the work).
///
/// The request is read with a short deadline and answered without keep-alive.
/// A client that connects and says nothing therefore costs one round, not the
/// loop: exactly the lesson the control plane learned in P13.
fn ConnectionHub::serve_metrics(self : ConnectionHub) -> Unit {
  let listener = match self.metrics_listener {
    Some(listener) => listener
    None => return
  }
  let mut served = 0
  while served < METRICS_PER_ROUND {
    match listener.accept() {
      Ok(stream) => {
        served = served + 1
        // A peer that sends bytes WITHOUT a newline must not hold the loop:
        // measured — a client that sent `MFS...` and stopped got no reply at
        // all, because the second recv blocked inside the event loop. The
        // read deadline is what turns that into a 400, exactly like the
        // handshake deadline does for a silent TLS peer (P13).
        match stream.set_recv_timeout_ms(METRICS_READ_DEADLINE_MS) {
          Ok(_) => ()
          Err(_) => ()
        }
        let request = read_http_request(stream)
        let now = @env.now().reinterpret_as_int64()
        let (status, content_type, body) = match (self.metrics, self.health) {
          (Some(metrics), Some(health)) =>
            answer_metrics_request(request, metrics, now, health)
          (_, _) =>
            (503, "text/plain", "metrics are not configured on this server\n")
        }
        let response = http_response(status, content_type, body)
        let bytes = @utf8.encode(response)
        match stream.send_all(bytes) {
          Ok(_) => ()
          Err(e) => note("metrics: write: \{e}")
        }
        let _ = stream.close()
      }
      Err(_) => break
    }
  }
}

///|
/// How long a metrics client has to finish its request line. Small: this is a
/// scrape, not a data transfer, and the deadline is the whole reason a
/// stalled peer cannot cost the loop (P13's rule, applied to a new listener).
const METRICS_READ_DEADLINE_MS : Int32 = 250

///|
/// How many scrapes one round will answer. Small: an operator scraping every
/// second is one connection, and a fleet of them must not be able to turn the
/// data plane's loop into a metrics server.
const METRICS_PER_ROUND : Int32 = 4

///|
/// Reads an HTTP request line (enough to route: method and path). Headers and
/// bodies are not parsed — a scrape sends neither, and parsing what nobody
/// sends is how a surface grows a second state machine.
fn read_http_request(stream : @net.TcpStream) -> String {
  let buf : FixedArray[Byte] = FixedArray::make(1024, b'\x00')
  let out = StringBuilder::new()
  let mut chars = 0
  for _ in 0..<4 {
    let n = match stream.recv(buf, 1024) {
      Ok(n) => n
      Err(_) => 0
    }
    if n <= 0 {
      break
    }
    for i in 0..<n {
      let byte = buf[i]
      if byte == b'\n' {
        return out.to_string()
      }
      out.write_char(byte.to_char())
      chars = chars + 1
    }
    if chars >= 512 {
      break
    }
  }
  out.to_string()
}

///|
/// Accepts every queued connection, none more. The listener's own
/// deadline stays installed for any other caller; this drain simply
/// never calls accept on a listener the OS has not already marked
/// ready — accept on a not-ready listener blocks for its whole
/// deadline, which is exactly the wait the poll loop exists to avoid.
fn ConnectionHub::drain_accepts(
  self : ConnectionHub,
  on_new_connection : (String) -> Unit,
) -> Unit {
  while true {
    match @net.poll_fds([self.listener.raw_fd()], 0, false) {
      Ok(ready) => if ready.length() == 0 { return }
      Err(e) => {
        note("poll: \{e}")
        return
      }
    }
    match self.listener.accept() {
      Ok(stream) => {
        // Overload admission: refuse before adopting, so the refused peer
        // never enters the poll set or gets an inbox/outbox allocation.
        if self.max_connections > 0 &&
          self.conns.length() >= self.max_connections {
          self.refused_connections += 1L
          if self.refused_connections == 1L ||
            self.refused_connections % 1000L == 0L {
            note(
              "connection refused at capacity (\{self.max_connections} open; \{self.refused_connections} refused so far)",
            )
          }
          let _ = stream.close()
          continue
        }
        self.adopt(stream)
        let kind = if self.conns.length() > 0 {
          self.conns[self.conns.length() - 1].kind
        } else {
          "tcp"
        }
        on_new_connection(kind)
      }
      Err(TimedOut) => return
      Err(WouldBlock) => return
      Err(e) => {
        // a listener error is worth reporting, but not worth dying for
        note("accept: \{e}")
        return
      }
    }
  }
}

///|
/// One pass: wait once for everything, accept what is queued, read
/// what is readable, answer what is complete, write what is queued,
/// and forget what closed.
///
/// Returns the number of live connections, so a caller can log churn
/// without asking again.
pub fn ConnectionHub::poll_once(
  self : ConnectionHub,
  handler : HubHandler,
  on_new_connection : (String) -> Unit,
) -> Int32 {
  // 1. one wait for everything: the listener and every live connection
  //    share one poll set, so a request is read in the round it
  //    arrives. The listener used to be waited on *first and alone* —
  //    accept() blocked for up to a whole tick before the connections
  //    were ever polled, and a request-response peer (whose next
  //    request lands just after the previous reply) sat out that block
  //    every round: a constant per-request tax of one hub tick,
  //    size-independent (the P17 benchmark measured it at ~200 ms on a
  //    ~1 ms round trip; see ticket 75).
  let fds : Array[Int32] = [self.listener.raw_fd()]
  for conn in self.conns {
    fds.push((conn.stream.fd)())
  }
  let metrics_index = match self.metrics_listener {
    Some(listener) => {
      fds.push(listener.raw_fd())
      fds.length() - 1
    }
    None => -1
  }
  let ready = match @net.poll_fds(fds, self.poll_timeout_ms, false) {
    Ok(ready) => ready
    Err(e) => {
      note("poll: \{e}")
      return self.conns.length()
    }
  }
  // 2. accept what the wait found queued. A backlog must not sit until
  //    the next tick just because one connection is busy; accepting is
  //    cheap, TLS included — the handshake is attached and then
  //    *stepped* (see `adopt`), so there is no wait to budget for.
  for index in ready {
    if index == 0 {
      self.drain_accepts(on_new_connection)
      break
    }
  }
  // 2b. advance every TLS session that is still negotiating. This is the
  //     whole of the handshake as far as a peer can see: a step that is
  //     not ready returns immediately, so a peer that says nothing costs
  //     one call per round until its deadline — not a stalled loop.
  for conn in self.conns {
    if conn.phase is TlsHandshake {
      step_handshake(conn)
    }
  }
  // 3. read them, then service whichever connections now hold one or
  // more complete frames. Index 0 is the listener; the connections sit
  // at index - 1. Connections adopted this round only append, so the
  // mapping against the poll set still holds.
  for index in ready {
    if index == 0 {
      continue
    }
    if index == metrics_index {
      // one scrape per readiness notification; the surface is read-only and
      // its answers are small
      self.serve_metrics()
      continue
    }
    let conn = self.conns[index - 1]
    if conn.phase is TlsHandshake {
      // its bytes belong to the handshake, not to the protocol above it
      continue
    }
    match read_available(conn) {
      Ok(_) => ()
      Err(e) =>
        if !(conn.phase is Closed) {
          // A reset after a completed handshake is an ordinary
          // disconnect (a peer that closed with data still queued), and
          // a data node sees one per replication round: logging those
          // would be a line per partition per tick (P7).
          if !(conn.phase is Frames) {
            note("connection (\{conn.kind}) closed: \{e}")
          }
          conn.phase = Closed
        }
    }
  }
  for i in 0..<self.conns.length() {
    if self.conns[i].phase is Closed || self.conns[i].phase is TlsHandshake {
      continue
    }
    service(self.conns[i], handler, self.rate_limiter, self.conns)
  }
  // 4. write replies and drop the dead
  let alive : Array[HubConnection] = []
  for conn in self.conns {
    if conn.phase is Closed {
      // best effort, and deliberately before the close: a refusal or a
      // closing handshake is written here rather than vanishing
      let _ = flush(conn)
      (conn.stream.close)()
      continue
    }
    if conn.phase is TlsHandshake {
      // nothing can be written before the session is up
      alive.push(conn)
      continue
    }
    match flush(conn) {
      Ok(_) => alive.push(conn)
      Err(e) => {
        note("connection (\{conn.kind}) dropped while writing: \{e}")
        (conn.stream.close)()
      }
    }
  }
  self.conns = alive
  self.conns.length()
}

///|
/// Reads everything currently available into the connection's inbox.
/// A zero-byte read is a clean close; WouldBlock means "nothing yet",
/// which is not an error and must not be logged as one.
fn read_available(conn : HubConnection) -> Result[Unit, String] {
  let buf : FixedArray[Byte] = FixedArray::make(READ_CHUNK_BYTES, b'\x00')
  while true {
    match (conn.stream.recv_some)(buf, buf.length()) {
      Ok(0) => {
        conn.phase = Closed
        return Ok(())
      }
      Ok(n) => {
        // stash the chunk; the join happens once per round, not once
        // per read (see `pending`)
        conn.pending.push(Bytes::from_array(buf[0:n]))
        conn.pending_len += n
        if conn.inbox.length() + conn.pending_len > MAX_INBOX_BYTES {
          // loud on purpose: this is the one read outcome that used to
          // be indistinguishable from a peer that simply went away, and
          // an operator staring at a client-side "connection reset" has
          // nothing else to go on (P15)
          note(
            "dropping \{conn.kind} connection: \{conn.inbox.length() + conn.pending_len} bytes buffered with no complete request (limit \{MAX_INBOX_BYTES}); the largest frame this server accepts is one \{@protocol.MAX_BATCH_BYTES}-byte batch",
          )
          return Err(
            "peer sent \{conn.inbox.length() + conn.pending_len} bytes without a complete request",
          )
        }
      }
      Err(WouldBlock) => return Ok(())
      Err(e) => return Err("\{e}")
    }
  }
  Ok(())
}

///|
/// How much one socket read takes. Large enough that a batch is a few
/// reads rather than a few thousand (which is what made the join cost
/// visible in the first place), small enough to stay a buffer and not
/// an allocation.
const READ_CHUNK_BYTES : Int32 = 65536

///|
/// Joins this round's reads into the contiguous inbox the parser needs.
/// Called once per connection per round: the copy happens at most once
/// per poll, whatever the peer's write pattern was.
fn HubConnection::materialize(self : HubConnection) -> Unit {
  if self.pending.length() == 0 {
    return
  }
  if self.inbox.length() == 0 && self.pending.length() == 1 {
    // a frame that arrived in one read: no copy at all
    self.inbox = self.pending[0]
  } else {
    let merged = @buffer.Buffer::Buffer()
    merged.write_bytes(self.inbox[0:self.inbox.length()])
    for chunk in self.pending {
      merged.write_bytes(chunk[0:chunk.length()])
    }
    self.inbox = merged.to_bytes()
  }
  self.pending = []
  self.pending_len = 0
}

///|
/// Drives the connection's protocol state machine over whatever is
/// buffered. HTTP upgrades and frame sessions both live here, so a
/// browser and a CLI are served by the same code path from the same
/// loop.
fn service(
  conn : HubConnection,
  handler : HubHandler,
  limiter : RateLimiter,
  conns : Array[HubConnection],
) -> Unit {
  conn.materialize()
  match conn.phase {
    TlsHandshake =>
      // handled by `step_handshake` in the poll loop, before this runs
      ()
    Handshake => {
      if conn.inbox.length() >= 4 && looks_like_http(conn.inbox[0:4].to_owned()) {
        // a browser: finish the HTTP upgrade if it is complete
        match try_upgrade(conn) {
          Ok(true) => {
            conn.kind = "websocket"
            (handler.on_ready)()
          }
          Ok(false) => () // the request head is still arriving
          Err(e) => {
            // an HTTP client deserves an HTTP answer: silence from the
            // right port reads as "the server is broken"
            note("upgrade refused: \{e}")
            queue(conn, http_bad_request(e))
            conn.phase = Closed
          }
        }
        return
      }
      // either transport: wait for the full HELLO frame (over
      // WebSocket the frames live inside WS envelopes, so unwrap first)
      if conn.kind == "websocket" {
        match drain_ws_frames(conn) {
          Ok(_) => ()
          Err(e) => {
            note("websocket frame error: \{e}")
            conn.phase = Closed
            return
          }
        }
      }
      match next_frame(conn) {
        Ok(None) => ()
        Ok(Some(frame)) => {
          let reply = (handler.on_frame)(frame, conn.identity)
          queue(conn, @client.encode_frame_bytes(reply))
          if reply.cmd == @client.CMD_ERR {
            // a refused handshake ends the session, as it does on the
            // single-connection path
            conn.phase = Closed
            return
          }
          conn.phase = Frames
          (handler.on_ready)()
        }
        Err(e) => {
          note("handshake failed: \{e}")
          conn.phase = Closed
        }
      }
    }
    Frames => {
      if conn.kind == "websocket" {
        match drain_ws_frames(conn) {
          Ok(_) => ()
          Err(e) => {
            note("websocket frame error: \{e}")
            conn.phase = Closed
            return
          }
        }
        if conn.phase is Closed {
          return
        }
      }
      while true {
        let frame = match next_frame(conn) {
          Ok(None) => return
          Ok(Some(frame)) => frame
          Err(e) => {
            note("frame error: \{e}")
            conn.phase = Closed
            return
          }
        }
        // the credential exchange is the *transport's* business (P12):
        // it is per-connection session state, and it must happen before
        // any command reaches a handler
        if frame.cmd == @client.CMD_AUTH {
          let token = @utf8.decode_lossy(
            frame.payload[0:frame.payload.length()],
          )
          let reply = match handler.auth.present(token) {
            Accepted(identity) => {
              // Per-credential connection admission: count live authenticated
              // sessions for this credential name (the key set is bounded by
              // auth.json). The current connection is not counted yet.
              let mut active = 0
              let scope = if identity.tenant.length() > 0 {
                identity.tenant
              } else {
                identity.name
              }
              for other in conns {
                match other.identity {
                  Some(existing) => {
                    let other_scope = if existing.tenant.length() > 0 {
                      existing.tenant
                    } else {
                      existing.name
                    }
                    if other_scope == scope {
                      active += 1
                    }
                  }
                  None => ()
                }
              }
              if identity.max_connections > 0 &&
                active >= identity.max_connections {
                note(
                  "connection refused for credential \{identity.name} at max_connections \{identity.max_connections} (\{active} open)",
                )
                @client.Frame::{
                  cmd: @client.CMD_ERR,
                  rid: frame.rid,
                  payload: @client.encode_error(
                    @client.ERR_OVERLOADED,
                    "credential \{identity.name} is at its connection limit (\{identity.max_connections}); retry later",
                  ),
                }
              } else {
                conn.identity = Some(identity)
                note(
                  "connection authenticated as \{identity.name} (\{@auth.role_name(identity.role)})",
                )
                @client.Frame::{
                  cmd: @client.CMD_OK,
                  rid: frame.rid,
                  payload: @utf8.encode(@auth.role_name(identity.role)),
                }
              }
            }
            NotRequired =>
              // no credentials configured on this node: the session is
              // trusted (and says so), so permission checks still have
              // a role to work with
              @client.Frame::{
                cmd: @client.CMD_OK,
                rid: frame.rid,
                payload: @utf8.encode("none"),
              }
            Rejected(reason) =>
              @client.Frame::{
                cmd: @client.CMD_ERR,
                rid: frame.rid,
                payload: @client.encode_error(
                  @client.ERR_AUTH_REQUIRED,
                  "\{reason}: this node requires a valid credential",
                ),
              }
          }
          queue(conn, @client.encode_frame_bytes(reply))
          if reply.cmd == @client.CMD_ERR {
            conn.phase = Closed
            return
          }
          continue
        }
        // everything else waits until the session is identified
        if handler.auth.config.required() && conn.identity is None {
          let reply = @client.Frame::{
            cmd: @client.CMD_ERR,
            rid: frame.rid,
            payload: @client.encode_error(
              @client.ERR_AUTH_REQUIRED,
              "authenticate first: send CMD_AUTH with this node's credential",
            ),
          }
          queue(conn, @client.encode_frame_bytes(reply))
          conn.phase = Closed
          return
        }
        // Load shedding before the handler: a shed request never touches
        // storage or auth, and the peer gets a structured retryable error.
        let now = now_ms()
        let mut allowed = true
        let mut high_priority = false
        match conn.identity {
          Some(identity) => {
            high_priority = identity.high_priority
            let scope = if identity.tenant.length() > 0 {
              identity.tenant
            } else {
              identity.name
            }
            if !limiter.allow_identity(scope, identity.max_rps, now) {
              allowed = false
            }
          }
          None => ()
        }
        if allowed {
          allowed = limiter.allow(now, high_priority)
        }
        if !allowed {
          if limiter.rejected == 1L || limiter.rejected % 1000L == 0L {
            note(
              "request refused at rate limit (\{limiter.max_rps}/s; \{limiter.rejected} shed so far)",
            )
          }
          let reply = @client.Frame::{
            cmd: @client.CMD_ERR,
            rid: frame.rid,
            payload: @client.encode_error(
              @client.ERR_OVERLOADED,
              "server is overloaded: request rate limit exceeded (retry later)",
            ),
          }
          queue(conn, @client.encode_frame_bytes(reply))
          continue
        }
        let reply = (handler.on_frame)(frame, conn.identity)
        queue(conn, @client.encode_frame_bytes(reply))
      }
    }
    Closed => ()
  }
}

///|
/// Pulls one complete session frame out of the inbox, leaving a partial
/// frame in place for the next pass.
fn next_frame(conn : HubConnection) -> Result[@client.Frame?, String] {
  let source = conn.source()
  if source.length() < 13 {
    return Ok(None)
  }
  let head = source[0:13]
  if head[0] != b'M' || head[1] != b'F' || head[2] != b'S' {
    return Err("not an MFS frame")
  }
  let payload_len = ((head[9].to_uint() << 24) |
  (head[10].to_uint() << 16) |
  (head[11].to_uint() << 8) |
  head[12].to_uint()).to_int()
  if payload_len < 0 || payload_len > @client.MAX_FRAME_PAYLOAD {
    return Err("frame payload of \{payload_len} bytes is out of range")
  }
  if source.length() < 13 + payload_len {
    return Ok(None) // the rest is still on its way
  }
  let cmd = head[4].to_int()
  let rid = ((head[5].to_uint() << 24) |
  (head[6].to_uint() << 16) |
  (head[7].to_uint() << 8) |
  head[8].to_uint()).to_int()
  let payload = source[13:13 + payload_len].to_owned()
  conn.consume(13 + payload_len)
  Ok(Some(@client.Frame::{ cmd, rid, payload, }))
}

///|
/// Completes the WebSocket handshake if the HTTP head has arrived.
/// Returns false while it is still arriving.
fn try_upgrade(conn : HubConnection) -> Result[Bool, String] {
  let text = @utf8.decode_lossy(conn.inbox[0:conn.inbox.length()])
  let head_end = match text.find("\r\n\r\n") {
    Some(index) => index
    None => {
      if conn.inbox.length() > 8192 {
        return Err("HTTP request head too large")
      }
      return Ok(false)
    }
  }
  let head = text[0:head_end + 4].to_owned()
  let upgrade = match http_header(head, "Upgrade") {
    Some(value) => value.to_lower()
    None => return Err("not a websocket upgrade (no Upgrade header)")
  }
  if upgrade != "websocket" {
    return Err("Upgrade is '\{upgrade}', not websocket")
  }
  let key = match http_header(head, "Sec-WebSocket-Key") {
    Some(key) => key
    None => return Err("missing Sec-WebSocket-Key")
  }
  let response = "HTTP/1.1 101 Switching Protocols\r\n" +
    "Upgrade: websocket\r\n" +
    "Connection: Upgrade\r\n" +
    "Sec-WebSocket-Accept: \{ws_accept_key(key)}\r\n\r\n"
  queue(conn, @utf8.encode(response[0:response.length()]))
  conn.inbox = conn.inbox[head_end + 4:conn.inbox.length()].to_owned()
  Ok(true)
}

///|
/// Frames the bytes for the transport this connection speaks: raw MFS
/// for a CLI, a WebSocket binary frame for a browser.
fn queue(conn : HubConnection, bytes : Bytes) -> Unit {
  let framed = if conn.kind == "websocket" {
    ws_encode_frame(WS_BINARY, bytes)
  } else {
    bytes
  }
  conn.outbox = append(conn.outbox, framed)
  if conn.outbox.length() > MAX_OUTBOX_BYTES {
    note(
      "peer is not reading (\{conn.outbox.length()} bytes queued); dropping it",
    )
    conn.phase = Closed
  }
}

///|
/// Writes what is queued, tolerating a full socket buffer: whatever
/// does not fit stays queued for the next pass. A blocking write here
/// would reintroduce exactly the starvation this hub exists to remove.
fn flush(conn : HubConnection) -> Result[Unit, String] {
  while conn.outbox.length() > 0 {
    match (conn.stream.send_some)(conn.outbox) {
      Ok(0) => return Ok(()) // socket buffer full; try next pass
      Ok(n) => conn.outbox = conn.outbox[n:conn.outbox.length()].to_owned()
      Err(WouldBlock) => return Ok(())
      Err(e) => return Err("\{e}")
    }
  }
  Ok(())
}

///|
fn append(a : Bytes, b : Bytes) -> Bytes {
  let buf = @buffer.Buffer::Buffer()
  buf.write_bytes(a[0:a.length()])
  buf.write_bytes(b[0:b.length()])
  buf.to_bytes()
}

///|
/// The buffer the session's frame parser reads from: raw socket bytes
/// for a CLI, unwrapped WebSocket payloads for a browser.
fn HubConnection::source(self : HubConnection) -> Bytes {
  if self.kind == "websocket" {
    self.decoded
  } else {
    self.inbox
  }
}

///|
/// Drops `n` consumed bytes from that same buffer.
fn HubConnection::consume(self : HubConnection, n : Int32) -> Unit {
  if self.kind == "websocket" {
    self.decoded = self.decoded[n:self.decoded.length()].to_owned()
  } else {
    self.inbox = self.inbox[n:self.inbox.length()].to_owned()
  }
}

///|
/// Unwraps every complete WebSocket frame currently buffered into the
/// decoded buffer, answering pings and honouring close. Returns when a
/// frame is incomplete (its bytes stay in the inbox for the next pass).
fn drain_ws_frames(conn : HubConnection) -> Result[Unit, String] {
  let mut more = true
  while more {
    match unwrap_ws_frame(conn) {
      Ok(consumed) => more = consumed
      Err(e) => return Err(e)
    }
  }
  Ok(())
}

///|
/// One WebSocket frame out of the inbox. Returns false when the frame is
/// not fully here yet.
fn unwrap_ws_frame(conn : HubConnection) -> Result[Bool, String] {
  if conn.inbox.length() < 2 {
    return Ok(false)
  }
  let opcode = (conn.inbox[0] & 0x0F).to_int()
  let masked = (conn.inbox[1] & 0x80) != b'\x00'
  let mut len = (conn.inbox[1] & 0x7F).to_int()
  let mut header = 2
  if len == 126 {
    if conn.inbox.length() < 4 {
      return Ok(false)
    }
    len = (conn.inbox[2].to_int() << 8) | conn.inbox[3].to_int()
    header = 4
  } else if len == 127 {
    if conn.inbox.length() < 10 {
      return Ok(false)
    }
    let mut big : Int64 = 0L
    for i in 0..<8 {
      big = (big << 8) | conn.inbox[2 + i].to_int64()
    }
    if big > 67108864L {
      return Err("websocket frame larger than the 64MiB cap")
    }
    len = big.to_int()
    header = 10
  }
  if !masked {
    return Err("client frames must be masked (RFC 6455 §5.1)")
  }
  let total = header + 4 + len
  if conn.inbox.length() < total {
    return Ok(false)
  }
  let mask = conn.inbox[header:header + 4]
  let unmasked : FixedArray[Byte] = FixedArray::make(len, b'\x00')
  for i in 0..<len {
    unmasked[i] = (conn.inbox[header + 4 + i].to_uint() ^ mask[i % 4].to_uint()).to_byte()
  }
  conn.inbox = conn.inbox[total:conn.inbox.length()].to_owned()
  match opcode {
    WS_BINARY | WS_TEXT | WS_CONTINUATION => {
      conn.decoded = append(conn.decoded, Bytes::from_array(unmasked))
      Ok(true)
    }
    WS_PING => {
      queue(conn, ws_encode_frame(WS_PONG, Bytes::from_array(unmasked)))
      Ok(true)
    }
    WS_PONG => Ok(true)
    WS_CLOSE => {
      queue(conn, ws_encode_frame(WS_CLOSE, b""))
      conn.phase = Closed
      Ok(true)
    }
    other => Err("unsupported websocket opcode \{other}")
  }
}
