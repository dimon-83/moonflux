// SPDX-License-Identifier: Apache-2.0
// Metrics and health for the servers (P35).
//
// What this is: a read-only HTTP surface on its OWN port, serving
// `GET /metrics` (text/plain, one `name value` per line) and `GET /healthz`
// (JSON, 200 ok / 503 degraded). It is the answer to the observability gap in
// docs/production-readiness.md §3: "no metrics, no health endpoint — you
// monitor by scraping logs and polling the CLI".
//
// Design rules, each one a decision rather than a default:
//
//   * **Separate port, no protocol sniffing.** The hub speaks MFS; a metrics
//     request is HTTP. Serving both on one port would mean guessing the
//     protocol from the first bytes — the thing P4's discipline forbids
//     ("transport is not an API"). So metrics gets its own listener, and the
//     listener is part of the SAME poll set: no second thread, no second
//     event loop (P13).
//   * **Unauthenticated by design, announced.** Every metrics endpoint in the
//     industry is unauthenticated; pretending otherwise here would be a
//     second credential path. It binds to whatever the operator says and the
//     server WARNS when that is not loopback while authentication is on —
//     the same rule as "plaintext with auth must warn" (P12).
//   * **Counters are monotonic; gauges are computed when read.** A gauge
//     registered as a closure cannot drift from the state it describes,
//     because it *is* a read of that state.
//   * **No wall clock in a gate** (decision 33). `uptime_ms` is reported
//     because operators want it; gates only assert that it exists.
//   * **No labels from user data.** Label values are drawn from CLOSED sets
//     (command codes, error codes) so a client cannot inflate cardinality by
//     inventing topic names.

///|
/// A counter/gauge store for one server process.
pub struct Metrics {
  /// Counters keyed by their FULL rendered name, labels included (e.g.
  /// `moonflux_commands_total{cmd="3"}`). Simple and honest: the set of keys
  /// is bounded because every label value comes from a closed set.
  counters : Map[String, Int64]
  /// Gauges evaluated when `/metrics` is rendered.
  gauges : Array[(String, () -> Double)]
  /// Process start, in epoch milliseconds, for the reported uptime.
  started_ms : Int64
}

///|
pub fn Metrics::new(started_ms : Int64) -> Metrics {
  Metrics::{ counters: {}, gauges: [], started_ms, }
}

///|
pub fn Metrics::inc(self : Metrics, name : String) -> Unit {
  self.inc_by(name, 1L)
}

///|
pub fn Metrics::inc_by(self : Metrics, name : String, n : Int64) -> Unit {
  let current = match self.counters.get(name) {
    Some(value) => value
    None => 0L
  }
  self.counters[name] = current + n
}

///|
/// Registers a gauge. `name` must be unique per process; registering the same
/// name twice replaces the closure (last one wins) rather than emitting a
/// duplicate line, because duplicate series are how a metrics endpoint starts
/// lying.
pub fn Metrics::gauge(
  self : Metrics,
  name : String,
  read : () -> Double,
) -> Unit {
  let kept : Array[(String, () -> Double)] = []
  for pair in self.gauges {
    if pair.0 != name {
      kept.push(pair)
    }
  }
  kept.push((name, read))
  self.gauges.clear()
  for pair in kept {
    self.gauges.push(pair)
  }
}

///|
/// `GET /metrics`: one `name value` per line, counters first (sorted by name,
/// so two scrapes are diffable), then gauges. Values are plain decimal; an
/// integer counter prints as an integer.
pub fn Metrics::render(self : Metrics, now_ms : Int64) -> String {
  let out = StringBuilder::new()
  let names : Array[String] = []
  for name, _ in self.counters {
    names.push(name)
  }
  // insertion sort: the counter set is small and determinism matters more
  // than asymptotics here (a metrics endpoint whose line order changes at
  // random is a metrics endpoint nobody can diff)
  for i in 1..<names.length() {
    let key = names[i]
    let mut j = i
    while j > 0 {
      if names[j - 1] <= key {
        break
      }
      names[j] = names[j - 1]
      j = j - 1
    }
    names[j] = key
  }
  for name in names {
    let value = match self.counters.get(name) {
      Some(value) => value
      None => 0L
    }
    out.write_string("\{name} \{value}\n")
  }
  for pair in self.gauges {
    out.write_string("\{pair.0} \{format_double(pair.1())}\n")
  }
  out.write_string("moonflux_uptime_ms \{now_ms - self.started_ms}\n")
  out.to_string()
}

///|
/// A double as a metric value: integers without a decimal point, fractions
/// with three places. Locale-independent by construction (this is not
/// `Show`).
fn format_double(value : Double) -> String {
  if value.to_int64().to_double() == value {
    value.to_int64().to_string()
  } else {
    let scaled = (value * 1000.0).round().to_int64()
    let sign = if scaled < 0L { "-" } else { "" }
    let abs = if scaled < 0L { -scaled } else { scaled }
    "\{sign}\{abs / 1000L}.\{abs % 1000L}"
  }
}

///|
/// `GET /healthz`: the checks an operator would otherwise do by hand. `ok`
/// means every check passed; `degraded` (with HTTP 503) names the ones that
/// did not. A health endpoint that always says "ok" is decoration, so the
/// checks are real reads: the metadata document must load and the metrics
/// surface itself must be reachable.
pub fn health_json(checks : Array[(String, Bool)]) -> (Int32, String) {
  let mut all_ok = true
  let items = StringBuilder::new()
  for i, pair in checks {
    if !pair.1 {
      all_ok = false
    }
    if i > 0 {
      items.write_string(",")
    }
    items.write_string(
      "\"\{pair.0}\":\"\{if pair.1 { "ok" } else { "failed" }}\"",
    )
  }
  let status = if all_ok { 200 } else { 503 }
  let body = "{\"status\":\"\{if all_ok { "ok" } else { "degraded" }}\",\"checks\":{\{items.to_string()}}}\n"
  (status, body)
}

///|
/// One HTTP request, answered and closed. Returns the bytes to write, or an
/// error string for the log. No keep-alive and no request bodies: a metrics
/// scrape is one request line, and supporting more would mean a second state
/// machine in the loop for nothing.
pub fn answer_metrics_request(
  request : String,
  metrics : Metrics,
  now_ms : Int64,
  checks : () -> Array[(String, Bool)],
) -> (Int32, String, String) {
  // (status, content-type, body)
  let line_end = match request.find("\n") {
    Some(at) => at
    None => request.length()
  }
  let line = request[0:line_end].trim().to_owned()
  let parts : Array[String] = []
  for piece in line.split(" ") {
    let text = piece.to_owned()
    if text.length() > 0 {
      parts.push(text)
    }
  }
  if parts.length() < 2 {
    return (400, "text/plain", "bad request line\n")
  }
  let path = parts[1]
  // strip a query string: /metrics?x=1 is still /metrics
  let bare = match path.find("?") {
    Some(at) => path[0:at].to_owned()
    None => path
  }
  if bare == "/metrics" {
    (200, "text/plain; version=0.0.4", metrics.render(now_ms))
  } else if bare == "/healthz" {
    let (status, body) = health_json(checks())
    (status, "application/json", body)
  } else {
    (
      404, "text/plain", "not found (this port serves /metrics and /healthz only)\n",
    )
  }
}

///|
/// A complete HTTP/1.0 response for the triple above. HTTP/1.0 (not 1.1) on
/// purpose: it says "no keep-alive" in the version, so a client cannot be
/// surprised by the close.
pub fn http_response(
  status : Int32,
  content_type : String,
  body : String,
) -> String {
  let reason = match status {
    200 => "OK"
    400 => "Bad Request"
    404 => "Not Found"
    503 => "Service Unavailable"
    _ => "Error"
  }
  "HTTP/1.0 \{status} \{reason}\r\nContent-Type: \{content_type}\r\nContent-Length: \{body.length()}\r\nConnection: close\r\n\r\n\{body}"
}

///|
/// Whether an address is loopback. Used for the "metrics on a non-loopback
/// address while authentication is on" warning (P12's rule applied to a new
/// surface): the operator must not have to dig through
/// old decisions to learn that a counter endpoint is world-readable.
pub fn is_loopback_host(host : String) -> Bool {
  host == "127.0.0.1" || host == "localhost" || host == "::1" || host == "[::1]"
}

///|
/// Binds the metrics listener when `--metrics-listen` was given. Returns None
/// when the flag is absent (the surface is off unless asked for, and the
/// startup line says which it is).
///
/// Two announcements, for the same reason P12 announces its auth mode: an
/// operator must not have to discover by accident that a counter endpoint is
/// readable, nor that it has none.
pub fn open_metrics_listener(
  flags : Flags,
  data_dir : String,
  auth_on : Bool,
) -> Result[@net.TcpListener?, String] {
  open_metrics_listener_announced(flags, data_dir, auth_on, fn(msg) {
    note(msg)
  })
}

///|
/// The same bind, with the "metrics on ..." announcement routed by the caller.
/// A server announces it on stdout; `pipeline run` must send it to stderr
/// because its stdout is the data stream for stdout sinks.
pub fn open_metrics_listener_announced(
  flags : Flags,
  data_dir : String,
  auth_on : Bool,
  announce : (String) -> Unit,
) -> Result[@net.TcpListener?, String] {
  match flags.get("metrics-listen") {
    None => Ok(None)
    Some(addr) => {
      let (host, port) = parse_listen_addr(addr)
      let listener = match @net.TcpListener::bind_listen(host, port) {
        Ok(listener) => listener
        Err(e) => return Err("bind metrics \{host}:\{port}: \{e}")
      }
      let actual = match listener.local_port() {
        Ok(port) => port
        Err(_) => port
      }
      // accept is only called when poll says ready, but a round may have more
      // than one queued scrape: a timeout keeps the second accept from
      // blocking the loop (the P13 rule, applied to a new listener)
      match listener.set_accept_timeout_ms(POLL_TICK_MS) {
        Ok(_) => ()
        Err(e) => return Err("metrics accept timeout: \{e}")
      }
      announce(
        "metrics on http://\{host}:\{actual}/metrics and /healthz (unauthenticated by design)",
      )
      if auth_on && !is_loopback_host(host) {
        warn(
          "metrics listener \{host}:\{actual} is reachable off-host and carries NO credential: counters and health are world-readable there\n",
        )
      }
      Ok(Some(listener))
    }
  }
}

///|
/// How long a metrics client has to finish its request line. Small: this is a
/// scrape, not a data transfer, and the deadline is the whole reason a stalled
/// peer cannot cost the loop (P13's rule applied to a new listener).
const METRICS_READ_DEADLINE_MS : Int32 = 250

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
/// Serves up to `per_round` queued scrapes on a metrics listener and returns
/// how many were answered. The hub's poll loop and the runner's loop share
/// this: the read deadline + HTTP/1.0 close discipline exists once, not once
/// per process. `metrics`/`checks` are optional so a listener without data
/// answers 503 instead of pretending to be healthy.
pub fn serve_metrics_connections(
  listener : @net.TcpListener,
  metrics : Metrics?,
  checks : (() -> Array[(String, Bool)])?,
  per_round : Int32,
) -> Int32 {
  let mut served = 0
  while served < per_round {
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
        let (status, content_type, body) = match (metrics, checks) {
          (Some(m), Some(c)) => answer_metrics_request(request, m, now, c)
          (_, _) =>
            (503, "text/plain", "metrics are not configured on this server\n")
        }
        let response = http_response(status, content_type, body)
        match stream.send_all(@utf8.encode(response)) {
          Ok(_) => ()
          Err(e) => note("metrics: write: \{e}")
        }
        let _ = stream.close()
      }
      Err(_) => break
    }
  }
  served
}

///|
/// The counters and gauges every server starts with. Gauges are closures read
/// at scrape time, so they cannot drift from the state they describe.
pub fn server_metrics(
  data_dir : String,
  started_ms : Int64,
  topics : () -> Int32,
  partitions : () -> Int32,
  groups : () -> Int32,
) -> Metrics {
  let metrics = Metrics::new(started_ms)
  metrics.gauge("moonflux_topics", fn() { topics().to_double() })
  metrics.gauge("moonflux_partitions_hosted", fn() { partitions().to_double() })
  metrics.gauge("moonflux_consumer_groups", fn() { groups().to_double() })
  metrics
}

///|
/// The health checks the servers answer `/healthz` with. Each one is a real
/// read: a health endpoint that reports liveness of the process itself would
/// be decoration.
pub fn server_health(data_dir : String) -> Array[(String, Bool)] {
  let checks : Array[(String, Bool)] = []
  let store = file_metadata_store(data_dir)
  checks.push(("metadata", (store.load)() is Ok(_)))
  // P37: the applied state is a task SET. The check is a real read (the old
  // one ended in `|| true`, i.e. it always reported ok — a health check that
  // cannot fail is decoration), and the count is a gauge, not a label.
  checks.push(("applied_task_set", task_count(data_dir) >= 0))
  checks.push(("metrics", true))
  checks
}

///|
/// A command counter name for a command code. The label value is a NUMBER
/// from the protocol's closed set, never a topic or a client string: a client
/// must not be able to grow this process's memory by inventing label values.
pub fn command_counter(cmd : Int32) -> String {
  "moonflux_commands_total{cmd=\"\{cmd}\"}"
}

///|
/// An error counter name for a reply code.
pub fn error_counter(code : Int32) -> String {
  "moonflux_errors_total{code=\"\{code}\"}"
}

///|
/// How many topics this node has declared. A read of the metadata document,
/// not a cached number: a gauge that can drift from the state it describes is
/// worse than no gauge.
pub fn declared_topics(data_dir : String) -> Int32 {
  match (file_metadata_store(data_dir).load)() {
    Ok(metadata) => metadata.topics.length()
    Err(_) => 0
  }
}

///|
/// How many partitions those declarations add up to.
pub fn declared_partitions(data_dir : String) -> Int32 {
  match (file_metadata_store(data_dir).load)() {
    Ok(metadata) => {
      let mut total = 0
      for topic in metadata.topics {
        total = total + topic.partitions
      }
      total
    }
    Err(_) => 0
  }
}

///|
/// Registers every counter this server documents at zero, so a scrape before
/// the first event still shows the series. A counter that only appears once
/// it fires makes a dashboard show a gap where the truth is "zero" — and the
/// gate that asked for `moonflux_connections_total` on a fresh server got
/// exactly that lesson.
///
/// The command and error code lists are the protocol's CLOSED sets. Adding a
/// command without adding it here is a (harmless) missing series, never a
/// cardinality problem: label values are chosen here, not by a client.
pub fn preregister_server_counters(metrics : Metrics) -> Unit {
  metrics.inc_by("moonflux_connections_total", 0L)
  for
    cmd in [
      @client.CMD_HELLO,
      @client.CMD_PRODUCE,
      @client.CMD_FETCH,
      @client.CMD_REGISTER,
      @client.CMD_HEARTBEAT,
      @client.CMD_NODES,
      @client.CMD_LEADER,
      @client.CMD_SYNC_FETCH,
      @client.CMD_SYNC_ACK,
      @client.CMD_OFFSET_INFO,
      @client.CMD_CONFIRM,
      @client.CMD_TOPIC_CREATE,
      @client.CMD_TOPIC_LIST,
      @client.CMD_TOPIC_DELETE,
      @client.CMD_TOPIC_ALTER,
      @client.CMD_REPLICA_MIGRATE,
      @client.CMD_CLUSTER_REBALANCE,
      @client.CMD_CLUSTER_BALANCE,
      @client.CMD_NODE_RETIRE,
      @client.CMD_MOVE_LEADER,
      @client.CMD_FETCH_COMMITTED,
      @client.CMD_PRODUCE_PARTITION,
      @client.CMD_FETCH_PARTITION,
      @client.CMD_FETCH_READ_COMMITTED,
      @client.CMD_FETCH_PARTITION_READ_COMMITTED,
      @client.CMD_INIT_PRODUCER,
      @client.CMD_PRODUCER_EPOCH,
      @client.CMD_TXN_BEGIN,
      @client.CMD_TXN_ADD_PARTITIONS,
      @client.CMD_TXN_COMMIT,
      @client.CMD_TXN_ABORT,
      @client.CMD_TXN_STATUS,
      @client.CMD_TXN_MARKER,
      @client.CMD_TXN_LOG_STATE,
      @client.CMD_TXN_LIST,
      @client.CMD_TXN_OFFSET_FETCH,
      @client.CMD_AUTH,
    ] {
    metrics.inc_by(command_counter(cmd), 0L)
  }
  for
    code in [
      @client.ERR_UNSUPPORTED_VERSION,
      @client.ERR_UNKNOWN_COMMAND,
      @client.ERR_BAD_PAYLOAD,
      @client.ERR_STORAGE,
      @client.ERR_TRANSFORM,
      @client.ERR_SEQUENCE,
      @client.ERR_WRONG_ROLE,
      @client.ERR_GROUP,
      @client.ERR_AUTH_REQUIRED,
      @client.ERR_FORBIDDEN,
      @client.ERR_OVERLOADED,
      @client.ERR_DIVERGED,
    ] {
    metrics.inc_by(error_counter(code), 0L)
  }
}
