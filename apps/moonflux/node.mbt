// SPDX-License-Identifier: Apache-2.0
// Node roles (P3): the single binary grows the cluster shape the
// architecture calls for — one program, several subcommands
// (AGENTS §1.2). `serve` stays what it always was: a single process
// that owns its data dir and speaks the data protocol. `spu` is that
// same data node plus a control-plane relationship; `sc` is the
// control plane itself.
//
// Both loops are single-threaded on purpose. A node alternates
// between "serve whatever arrives" and "do housekeeping" using a
// listener timeout (`net-native`'s SO_RCVTIMEO), which keeps the
// process model honest: no background threads means no hidden
// concurrency in the parts the fault-injection gate will kill.

///|
/// A node's persistent identity: `<data-dir>/node.json`. Written once
/// and reused, so a restart is the *same* node returning rather than a
/// new one — which is exactly what the rejoin path is about.
struct NodeIdentity {
  id : String
  role : @client.NodeRole
  address : String
}

///|
fn node_identity_path(data_dir : String) -> String {
  "\{data_dir}/node.json"
}

///|
/// Reads the identity, or creates it from the given defaults. A node
/// that already has one keeps its id even if the command line now
/// says otherwise: identity is not a flag.
fn load_or_create_identity(
  data_dir : String,
  default_id : String,
  role : @client.NodeRole,
  address : String,
) -> Result[NodeIdentity, String] {
  let path = node_identity_path(data_dir)
  match @fs.read_file(path) {
    Ok(bytes) => {
      let text = @utf8.decode_lossy(bytes[0:bytes.length()])
      let json = @json.parse(text[0:text.length()]) catch {
        e => return Err("node.json is not valid JSON: \{e}")
      }
      let obj = match json {
        Object(obj) => obj
        _ => return Err("node.json must be an object")
      }
      let id = match obj.get("id") {
        Some(String(id)) => id
        _ => default_id
      }
      let stored_role = match obj.get("role") {
        Some(String(name)) =>
          match @client.parse_node_role(name) {
            Ok(r) => r
            Err(e) => return Err("node.json: \{e}")
          }
        _ => role
      }
      let stored_address = match obj.get("address") {
        Some(String(a)) => a
        _ => address
      }
      Ok(NodeIdentity::{ id, role: stored_role, address: stored_address, })
    }
    Err(_) => {
      match @fs.mkdirs(data_dir) {
        Ok(_) => ()
        Err(e) => return Err("mkdir \{data_dir}: \{e}")
      }
      let identity = NodeIdentity::{ id: default_id, role, address, }
      let doc_map : Map[String, Json] = {}
      doc_map["id"] = Json::string(identity.id)
      doc_map["role"] = Json::string(@client.role_name(identity.role))
      doc_map["address"] = Json::string(identity.address)
      let doc = Json::object(doc_map)
      let text = doc.stringify(indent=2)
      match @fs.write_file(path, @utf8.encode(text[0:text.length()])) {
        Ok(_) => ()
        Err(e) => return Err("write \{path}: \{e}")
      }
      Ok(identity)
    }
  }
}

///|
/// The control-plane client: one short-lived connection per call
/// (register / heartbeat / leader view / confirm / asset pull), handshake
/// included. Short-lived on purpose — a persistent control channel is a
/// reconnect state machine, and this milestone's job is the cluster
/// semantics, not a connection cache.
///
/// Every control call in this codebase goes through here and *presents
/// this process's link* (P12): a credential, a TLS session, or both. The
/// call that took no link was deleted when the last caller was converted
/// — a helper that dials without authenticating is a footgun, not a
/// convenience, because the caller that forgets looks exactly like the
/// caller that meant it.
fn control_call_secure(
  addr : String,
  cmd : Int32,
  payload : Bytes,
  link : PeerLink,
) -> Result[Bytes, String] {
  control_call_full(addr, cmd, payload, CONTROL_CALL_TIMEOUT_MS, link)
}

///|
/// A control-call failure that keeps the peer's structured code. `Transport`
/// errors have no peer answer; `Refused` carries the CMD_ERR code and message
/// plus the phase prefix the legacy string form used. New callers that must
/// distinguish "coordinator refused" from "coordinator unreachable" use this;
/// the string helpers above remain the wording every older caller reads.
#derive(Debug, Eq)
enum ControlCallError {
  ControlTransport(String)
  ControlRefused(String, Int32, String)
}

///|
fn control_call_error_text(error : ControlCallError) -> String {
  match error {
    ControlTransport(msg) => msg
    ControlRefused(prefix, code, msg) => "\{prefix} (code \{code}): \{msg}"
  }
}

///|
/// Coded variant of `control_call_secure` for callers that map a coordinator
/// refusal vs. an unreachable coordinator onto different wire codes.
fn control_call_secure_coded(
  addr : String,
  cmd : Int32,
  payload : Bytes,
  link : PeerLink,
) -> Result[Bytes, ControlCallError] {
  control_call_full_coded(addr, cmd, payload, CONTROL_CALL_TIMEOUT_MS, link)
}

///|
/// The peer-to-peer deadline. Shorter than the control plane's on
/// purpose (P7): a node talks to *every* partition's leader each tick,
/// and a busy peer must not hold this node's loop — the same "deadline,
/// not a wait" rule as the control path, tightened because the fan-out
/// is now per partition.
///
/// A missed call is not a failure of the protocol: replication is
/// convergent and the next tick retries, so a short deadline costs a
/// retry, never a record (failures are reported once, not per tick).
const PEER_CALL_TIMEOUT_MS : Int32 = 2000

///|
/// How long a peer connection may take to establish. A listening peer
/// accepts from the backlog immediately, so this is a routing check
/// (nothing there) rather than a patience setting.
const CONNECT_TIMEOUT_MS : Int32 = 300

///|
fn control_call_full(
  addr : String,
  cmd : Int32,
  payload : Bytes,
  timeout_ms : Int32,
  link : PeerLink,
) -> Result[Bytes, String] {
  match control_call_full_coded(addr, cmd, payload, timeout_ms, link) {
    Ok(answer) => Ok(answer)
    Err(e) => Err(control_call_error_text(e))
  }
}

///|
/// The coded endpoint loop: a comma-separated endpoint list is the client-side
/// stand-in for a VIP; the first answer wins, a single endpoint keeps its own
/// failure, and a list reports the last failure. The wording matches the
/// string helper exactly (`gates and operators read "connect host:port: ..."`).
fn control_call_full_coded(
  addr : String,
  cmd : Int32,
  payload : Bytes,
  timeout_ms : Int32,
  link : PeerLink,
) -> Result[Bytes, ControlCallError] {
  let endpoints = addr.split(",")
  let tried : Array[String] = []
  let mut last_err = ""
  let mut last : ControlCallError = ControlTransport("")
  for piece in endpoints {
    let endpoint = piece.trim().to_owned()
    if endpoint.length() == 0 {
      continue
    }
    tried.push(endpoint)
    match control_call_one_coded(endpoint, cmd, payload, timeout_ms, link) {
      Ok(answer) => return Ok(answer)
      Err(e) => {
        last_err = control_call_error_text(e)
        last = e
      }
    }
  }
  if tried.length() == 0 {
    return Err(ControlTransport("no control-plane endpoint in '\{addr}'"))
  }
  if tried.length() == 1 {
    return Err(last)
  }
  Err(
    ControlTransport(
      "all \{tried.length()} control-plane endpoints failed (\{tried.join(", ")}); last error: \{last_err}",
    ),
  )
}

///|
fn control_call_one(
  addr : String,
  cmd : Int32,
  payload : Bytes,
  timeout_ms : Int32,
  link : PeerLink,
) -> Result[Bytes, String] {
  match control_call_one_coded(addr, cmd, payload, timeout_ms, link) {
    Ok(answer) => Ok(answer)
    Err(e) => Err(control_call_error_text(e))
  }
}

///|
fn control_call_one_coded(
  addr : String,
  cmd : Int32,
  payload : Bytes,
  timeout_ms : Int32,
  link : PeerLink,
) -> Result[Bytes, ControlCallError] {
  let (host, port) = parse_listen_addr(addr)
  // a deadline, not a wait: every node is a single-threaded loop, so
  // a busy peer must fail this call rather than block this node's
  // whole tick. The TLS branch passes the same deadline into the
  // connection itself — the handshake being bounded says nothing about
  // the peer going quiet *after* it, which is the failure mode a
  // replication peer actually has.
  let conn = match link.tls {
    None =>
      match @native.tcp_with_timeout(host, port, timeout_ms) {
        Ok(conn) => conn
        Err(e) => return Err(ControlTransport("connect \{addr}: \{e}"))
      }
    Some(options) =>
      match
        @native.tls_conn_with_timeout(
          host,
          port,
          options.ca,
          options.cert,
          options.key,
          NODE_HANDSHAKE_TIMEOUT_MS,
          timeout_ms,
        ) {
        Ok(conn) => conn
        Err(e) => return Err(ControlTransport("connect \{addr}: \{e}"))
      }
  }
  let result = control_call_on_coded(conn, cmd, payload, link.token)
  (conn.close)()
  result
}

///|
fn control_call_on(
  conn : @client.Conn,
  cmd : Int32,
  payload : Bytes,
  token : String?,
) -> Result[Bytes, String] {
  match control_call_on_coded(conn, cmd, payload, token) {
    Ok(answer) => Ok(answer)
    Err(e) => Err(control_call_error_text(e))
  }
}

///|
fn control_call_on_coded(
  conn : @client.Conn,
  cmd : Int32,
  payload : Bytes,
  token : String?,
) -> Result[Bytes, ControlCallError] {
  match
    conn.send_frame(@client.Frame::{
      cmd: @client.CMD_HELLO,
      rid: 0,
      payload: @client.encode_hello(1, 0),
    }) {
    Ok(_) => ()
    Err(e) => return Err(ControlTransport("hello: \{e}"))
  }
  match conn.recv_frame() {
    Ok(Some(frame)) =>
      if frame.cmd == @client.CMD_ERR {
        let (code, msg) = @client.decode_error(frame.payload)
        return Err(ControlRefused("handshake rejected", code, msg))
      }
    Ok(None) =>
      return Err(ControlTransport("control plane closed during handshake"))
    Err(e) => return Err(ControlTransport("handshake: \{e}"))
  }
  // the credential, before the request (P12): a node with a token
  // authenticates on every call, because the peer may require it
  match token {
    Some(token) => {
      match
        conn.send_frame(@client.Frame::{
          cmd: @client.CMD_AUTH,
          rid: 0,
          payload: @utf8.encode(token[0:token.length()]),
        }) {
        Ok(_) => ()
        Err(e) => return Err(ControlTransport("auth: \{e}"))
      }
      match conn.recv_frame() {
        Ok(Some(frame)) =>
          if frame.cmd == @client.CMD_ERR {
            let (code, msg) = @client.decode_error(frame.payload)
            return Err(ControlRefused("authentication rejected", code, msg))
          }
        Ok(None) =>
          return Err(ControlTransport("peer closed during authentication"))
        Err(e) => return Err(ControlTransport("auth: \{e}"))
      }
    }
    None => ()
  }
  match conn.send_frame(@client.Frame::{ cmd, rid: 1, payload, }) {
    Ok(_) => ()
    Err(e) => return Err(ControlTransport("send: \{e}"))
  }
  match conn.recv_frame() {
    Ok(Some(frame)) =>
      if frame.cmd == @client.CMD_ERR {
        let (code, msg) = @client.decode_error(frame.payload)
        Err(ControlRefused("rejected", code, msg))
      } else {
        Ok(frame.payload)
      }
    Ok(None) => Err(ControlTransport("control plane closed before replying"))
    Err(e) => Err(ControlTransport("reply: \{e}"))
  }
}

///|
/// Sends the node's record to the control plane (register or
/// heartbeat — the two differ only in what the control plane does
/// with the fact that the node is *new*).
fn report_to_control(
  sc_addr : String,
  record : @client.NodeRecord,
  reports : Array[@client.PartitionReport],
  cmd : Int32,
  link : PeerLink,
) -> Result[Bytes, String] {
  let payload = match
    control_call_secure(
      sc_addr,
      cmd,
      @client.encode_node_full(record, reports),
      link,
    ) {
    Ok(payload) => payload
    Err(e) => return Err(e)
  }
  // the reply carries this node's assignments: placement is the
  // control plane's state, and the heartbeat is the channel that
  // delivers it (README 决策 20's pattern, applied to placement)
  @client.decode_assignments(payload)
  |> Result::map(fn(_assignments) { payload })
}

///|
/// The assignments in a heartbeat reply, or an empty list when the
/// reply is empty (a control plane with no placements).
fn assignments_of(
  payload : Bytes,
) -> Result[Array[@client.AssignmentView], String] {
  match @client.decode_assignments_full(payload) {
    Ok(parts) => {
      let (assignments, _floors, _revision) = parts
      Ok(assignments)
    }
    Err(e) => Err(e)
  }
}

///|
/// The same reply's floors, keyed the way the host table looks them up.
fn floors_of(payload : Bytes) -> Result[Array[@client.GroupFloor], String] {
  match @client.decode_assignments_full(payload) {
    Ok(parts) => {
      let (_assignments, floors, _revision) = parts
      Ok(floors)
    }
    Err(e) => Err(e)
  }
}

///|
/// The cluster pipeline revision the control plane reports, or None
/// when this reply predates the field (an older control plane).
fn pipeline_revision_of(payload : Bytes) -> Int64? {
  match @client.decode_assignments_full(payload) {
    Ok(parts) => {
      let (_assignments, _floors, revision) = parts
      if revision > 0L {
        Some(revision)
      } else {
        None
      }
    }
    Err(_) => None
  }
}

///|
/// The floor a host should remember for a partition: the entry the
/// coordinator sent, or None when it sent nothing (no group consumes
/// this partition).
fn floor_for(
  floors : Array[@client.GroupFloor],
  topic : String,
  partition : Int32,
) -> Int64? {
  for floor in floors {
    if floor.topic == topic && floor.partition == partition {
      return Some(floor.floor)
    }
  }
  None
}

///|
/// `moonflux spu --id A --listen host:port --data-dir D [--sc host:port]`
///
/// A data node: serves the data protocol exactly as `serve` does (same
/// handler, same command codes — a `consume --remote` against an spu
/// cannot tell the difference), and reports itself to the control
/// plane on a timer. Without `--sc` it is simply a data node that
/// nobody is watching, which is a legitimate way to run one.
fn cmd_spu(argv : Array[String]) -> Unit {
  let flags = parse_flags(argv)
  log_otlp_init(flags, "spu")
  let data_dir = flags.get("data-dir") |> unwrap_or(".moonflux-data")
  let addr = flags.require("listen")
  let id = flags.require("id")
  let sc = flags.get("sc")
  let (host, port) = parse_listen_addr(addr)
  let identity = match load_or_create_identity(data_dir, id, Spu, addr) {
    Ok(identity) => identity
    Err(e) => fail("node identity: \{e}")
  }
  let listener = match @net.TcpListener::bind_listen(host, port) {
    Ok(l) => l
    Err(e) => fail("bind \{host}:\{port}: \{e}")
  }
  let actual = match listener.local_port() {
    Ok(port) => port
    Err(_) => port
  }
  // The accept timeout is the *loop* tick, not the heartbeat cadence:
  // a blocking accept makes every poll cost a full timeout, and the
  // pump polls several times per cycle (P7 measured 1.0-1.5s client
  // latency, all of it spent waiting for an idle accept). The heartbeat
  // keeps its 500ms rhythm through its own gate below.
  match listener.set_accept_timeout_ms(POLL_TICK_MS) {
    Ok(_) => ()
    Err(e) => fail("accept timeout: \{e}")
  }
  note(
    "moonflux spu '\{identity.id}' listening on \{host}:\{actual} (data dir \{data_dir})",
  )
  match sc {
    Some(sc_addr) =>
      note(
        "  reporting to control plane \{sc_addr} every \{HOUSEKEEPING_INTERVAL_MS}ms",
      )
    None => note("  no control plane configured (standalone data node)")
  }
  note(
    "  ack semantics: leader-local fsync (acks=1); use `produce --wait-committed` to wait for the committed high watermark",
  )
  let rules = RuleState::new()
  // A data node serves many peers at once (P7): every partition's
  // followers pull from its leader, so "one connection at a time" turns
  // into peers starving each other — the same problem `serve` solved in
  // P5, with the same hub. The housekeeping tick (heartbeat, placement,
  // replication) runs between polls.
  // What this node hosts is the control plane's decision, delivered in
  // the heartbeat reply; a node with no control plane falls back to the
  // degenerate single-node placement (partition 0 of its applied topic)
  // and says so, because then nobody else is holding the data.
  let hosts = HostTable::new(
    data_dir,
    identity.id,
    "\{host}:\{actual}",
    peer_link(flags),
  )
  let sc_addr = match sc {
    Some(addr) => addr
    None => ""
  }
  // Leader-lease calibration knob: only meaningful when a control plane is
  // configured. Out-of-range/invalid values fall back to the default instead
  // of silently turning fencing off.
  let leader_lease_ms : Int64 = match
    @env.get_env_var("MOONFLUX_LEADER_LEASE_MS") {
    Some(text) =>
      match
        (Ok(@string.parse_int(text[0:text.length()])) catch { e => Err(e) }) {
        Ok(n) if n >= 200 && n <= 2500 => n.to_int64()
        _ => LEADERSHIP_LEASE_MS
      }
    None => LEADERSHIP_LEASE_MS
  }
  hosts.lease_required = sc is Some(_)
  hosts.lease_duration_us = leader_lease_ms * 1000L
  // this node's link (P12): presented to the control plane and to every
  // partition's leader, because either may require it
  let sc_link = peer_link(flags)
  hosts.applied_topics = applied_topics_set(data_dir)
  if sc is None {
    hosts.self_place("no control plane configured")
    if hosts.applied_topics.length() == 0 {
      note(
        "no pipeline applied yet: this node serves requests but hosts nothing",
      )
    }
  }
  // The poll timeout must stay well under the peer deadline: a busy
  // node only notices an inbound pull when it polls, and a follower
  // that waits longer than PEER_CALL_TIMEOUT_MS for its handshake
  // gives up (P7 measured exactly that: 500ms poll vs 300ms
  // deadline, every replication call timing out). The heartbeat keeps
  // its own 500ms cadence through the gate below.
  //
  // TLS on the data port (P12): replication and client traffic both
  // arrive here, and both are configured by the same flags, so a node
  // cannot end up serving one of them in the clear by accident.
  let tls_context = tls_listener(flags)
  let hub = match tls_context {
    None =>
      ConnectionHub::new(listener, POLL_TICK_MS)
      .with_max_connections(max_connections_flag(flags))
      .with_rate_limit_flags(flags)
    Some(context) =>
      ConnectionHub::new(listener, POLL_TICK_MS)
      .with_tls(context)
      .with_max_connections(max_connections_flag(flags))
      .with_rate_limit_flags(flags)
  }
  let auth_config = AuthConfig::load(data_dir)
  announce_auth_mode(data_dir, auth_config, tls_context is Some(_))
  // metrics + health on the data node (P35 surface, extended to spu):
  // counters for every MFS command and error, plus gauges that read the
  // node's hosted partitions / log ends / committed prefixes at scrape time.
  let metrics = Metrics::new(now_ms())
  preregister_server_counters(metrics)
  let metrics_listener = match
    open_metrics_listener(flags, data_dir, auth_config.required()) {
    Ok(listener) => listener
    Err(e) => fail(e)
  }
  let handler = HubHandler::{
    on_frame: fn(frame, identity) {
      metrics.inc(command_counter(frame.cmd))
      let reply = dispatch_data_frame(
        frame, data_dir, rules, hosts, sc_addr, sc_link, identity,
      )
      if reply.0 == @client.CMD_ERR {
        let (code, _) = @client.decode_error(reply.1)
        metrics.inc(error_counter(code))
      }
      @client.Frame::{ cmd: reply.0, rid: frame.rid, payload: reply.1, }
    },
    auth: AuthGate::{ config: auth_config, data_dir, },
    on_ready: fn() { () },
  }
  metrics.gauge("moonflux_hosted_partitions", fn() {
    hosts.host_count().to_double()
  })
  metrics.gauge("moonflux_hosted_leaders", fn() {
    let mut count = 0
    for host in hosts.hosts {
      if host.is_leader() {
        count += 1
      }
    }
    count.to_double()
  })
  metrics.gauge("moonflux_hosted_log_end", fn() {
    let mut total = 0L
    for host in hosts.hosts {
      total += host.leo()
    }
    total.to_double()
  })
  metrics.gauge("moonflux_hosted_committed", fn() {
    let mut total = 0L
    for host in hosts.hosts {
      total += host.committed_prefix()
    }
    total.to_double()
  })
  metrics.gauge("moonflux_hosted_replication_lag", fn() {
    let mut total = 0L
    for host in hosts.hosts {
      let lag = host.leo() - host.committed_prefix()
      if lag > 0L {
        total += lag
      }
    }
    total.to_double()
  })
  match metrics_listener {
    Some(surface) => {
      let _ = hub.with_metrics(surface, metrics, fn() {
        server_health(data_dir)
      })
    }
    None =>
      note(
        "metrics disabled (pass --metrics-listen host:port to expose /metrics and /healthz)",
      )
  }
  // the pump: what every outbound call does first. It is the same
  // poll the main loop runs, so a peer's inbound handshake is served
  // between our calls rather than after all of them.
  let pump = fn() {
    let _ = hub.poll_once(handler, fn(_kind) {
      metrics.inc("moonflux_connections_total")
    })
  }
  let rotator = RotationWatch::for_server(flags, data_dir)
  let mut last_report : Int64 = -1L
  let mut registered = false
  let mut last_assignment_count = -1
  // adoption failures are reported once per revision, not per heartbeat
  let adoption = AdoptionState::{ failed_revision: -1L, reported: false, }
  while true {
    let _ = hub.poll_once(handler, fn(_kind) {
      metrics.inc("moonflux_connections_total")
    })
    match sc {
      None => ()
      Some(sc_addr) => {
        let now = now_ms()
        if last_report < 0L ||
          now - last_report >= HOUSEKEEPING_INTERVAL_MS.to_int64() {
          last_report = now
          rotator.check(hub, handler.auth)
          // the node-level leo stays: it is the compat field every
          // pre-P7 reader knows, and it means partition 0 of the
          // applied topic (the real truth travels per partition below)
          let leo = local_leo(data_dir)
          let record = @client.NodeRecord::{
            id: identity.id,
            role: Spu,
            address: "\{host}:\{actual}",
            leo,
          }
          hosts.applied_topics = applied_topics_set(data_dir)
          let cmd = if registered {
            @client.CMD_HEARTBEAT
          } else {
            @client.CMD_REGISTER
          }
          match
            report_to_control(sc_addr, record, hosts.reports(), cmd, sc_link) {
            Ok(payload) => {
              if not(registered) {
                registered = true
                note(
                  "registered with control plane \{sc_addr} as \{identity.id}",
                )
              }
              // placement arrives with the reply: adopt what is
              // assigned here, drop what is not, then do this node's
              // half of every partition it holds
              match assignments_of(payload) {
                Ok(assignments) => {
                  if assignments.length() != last_assignment_count {
                    last_assignment_count = assignments.length()
                    note(
                      "placement: \{assignments.length()} partition(s) assigned to this node",
                    )
                  }
                  let floors = match floors_of(payload) {
                    Ok(floors) => floors
                    Err(_) => []
                  }
                  // the cluster's pipeline (P11): the heartbeat carries
                  // its revision, and the document is pulled only when
                  // that revision is ahead of what this node runs
                  match pipeline_revision_of(payload) {
                    Some(revision) => {
                      let _ = adopt_cluster_pipeline(
                        data_dir,
                        sc_addr,
                        file_metadata_store(data_dir),
                        revision,
                        adoption,
                        sc_link,
                      )
                    }
                    None => ()
                  }
                  for assignment in assignments {
                    hosts.adopt(
                      assignment,
                      floor_for(floors, assignment.topic, assignment.partition),
                    )
                  }
                  hosts.retain(assignments)
                  // one partition at a time, serving connections in
                  // between: the fan-out must not starve the peers
                  // whose pulls this node is answering
                  for i = 0; i < hosts.host_count(); i = i + 1 {
                    hosts.tick_one(sc_addr, i, pump)
                  }
                }
                Err(e) =>
                  note("warning: cannot read this node's assignments: \{e}")
              }
              // the reply itself is the lease renewal: every host this node
              // holds (including ones just adopted above) may lead only until
              // the deadline. This runs after adoption so a newly promoted
              // host never starts with lease_until_us = 0 (which means
              // "standalone, no lease").
              let deadline_us = cli_now_us() + leader_lease_ms * 1000L
              for i = 0; i < hosts.hosts.length(); i = i + 1 {
                hosts.hosts[i].lease_until_us = deadline_us
              }
            }
            Err(e) =>
              // A control plane that is down must not take the data node
              // down: it keeps serving, and re-registers later. The
              // warning is a *transition* report — one line when contact
              // is lost, then silence until it comes back (the P3 rule
              // for derived liveness, applied to this call as well: a
              // line every 500ms forever is how a log stops being read).
              if registered {
                registered = false
                note(
                  "warning: control plane \{sc_addr} unreachable: \{e} (this node keeps serving; leader writes are fenced after \{leader_lease_ms}ms without a heartbeat)",
                )
              }
          }
        }
      }
    }
    // leader lease expiry is checked every loop tick (not only on heartbeat
    // attempts) so a blocked outbound report cannot delay self-fencing; the
    // write path also checks the deadline synchronously in require_leader.
    for i = 0; i < hosts.hosts.length(); i = i + 1 {
      let host = hosts.hosts[i]
      if host.is_leader() &&
        host.lease_until_us > 0L &&
        cli_now_us() > host.lease_until_us {
        host.lose_leadership(leader_lease_ms)
        hosts.hosts[i] = host
      }
    }
  }
}

///|
/// `moonflux sc --listen host:port --data-dir D`
///
/// The control plane: accepts node reports, keeps the table, and
/// sweeps for silence. It does not touch topic logs — that is the
/// data plane's job, and keeping the two apart is what lets a data
/// node run without it.
fn cmd_sc(argv : Array[String]) -> Unit {
  let flags = parse_flags(argv)
  log_otlp_init(flags, "sc")
  let data_dir = flags.get("data-dir") |> unwrap_or(".moonflux-data")
  let addr = flags.require("listen")
  // opt-in periodic offline-replica repair (0/absent = disabled; the
  // cluster rebalance --repair command remains available manually)
  let auto_repair_ms = match flags.get("auto-repair-ms") {
    Some(text) => parse_positive(text, "auto-repair-ms")
    None => 0
  }
  let auto_repair_moves = match flags.get("auto-repair-max-moves") {
    Some(text) => {
      let value = parse_positive(text, "auto-repair-max-moves")
      if value > 1024 {
        fail("--auto-repair-max-moves must be at most 1024")
      }
      value
    }
    None => 8
  }
  // opt-in periodic follower balance (never leaders; absent = disabled)
  let auto_balance_ms = match flags.get("auto-follower-balance-ms") {
    Some(text) => parse_positive(text, "auto-follower-balance-ms")
    None => 0
  }
  let auto_balance_moves = match flags.get("auto-follower-balance-max-moves") {
    Some(text) => {
      let value = parse_positive(text, "auto-follower-balance-max-moves")
      if value > 1024 {
        fail("--auto-follower-balance-max-moves must be at most 1024")
      }
      value
    }
    None => 8
  }
  // opt-in periodic leader balance (never changes replica sets; absent = off)
  let auto_leader_balance_ms = match flags.get("auto-leader-balance-ms") {
    Some(text) => parse_positive(text, "auto-leader-balance-ms")
    None => 0
  }
  let auto_leader_balance_moves = match
    flags.get("auto-leader-balance-max-moves") {
    Some(text) => {
      let value = parse_positive(text, "auto-leader-balance-max-moves")
      if value > 1024 {
        fail("--auto-leader-balance-max-moves must be at most 1024")
      }
      value
    }
    None => 8
  }
  // opt-in automatic scale-in: retire surplus online spus down to this count
  // (never creates a node; each retirement uses the existing safe preflight)
  let auto_retire_target_spus = match flags.get("auto-retire-target-spus") {
    Some(text) => parse_positive(text, "auto-retire-target-spus")
    None => 0
  }
  // opt-in scale-out hook: when active spus fall below min, call an external
  // executable that provisions/registers a node; SC itself never creates one
  let auto_scale_min_spus = match flags.get("auto-scale-min-spus") {
    Some(text) => parse_positive(text, "auto-scale-min-spus")
    None => 0
  }
  let scale_hook = match flags.get("scale-hook") {
    Some(path) => path
    None => ""
  }
  if auto_scale_min_spus > 0 && scale_hook.length() == 0 {
    fail(
      "--auto-scale-min-spus requires --scale-hook PATH (an external provisioner)",
    )
  }
  if scale_hook.length() > 0 && auto_scale_min_spus == 0 {
    fail("--scale-hook requires --auto-scale-min-spus N")
  }
  let (host, port) = parse_listen_addr(addr)
  let listener = match @net.TcpListener::bind_listen(host, port) {
    Ok(l) => l
    Err(e) => fail("bind \{host}:\{port}: \{e}")
  }
  let actual = match listener.local_port() {
    Ok(port) => port
    Err(_) => port
  }
  // The accept timeout is the *loop* tick, like the data plane's: a
  // blocking accept makes every poll cost a full timeout, and the loop
  // has housekeeping to do (sweeps, reconcile) whether or not anyone is
  // connecting.
  match listener.set_accept_timeout_ms(POLL_TICK_MS) {
    Ok(_) => ()
    Err(e) => fail("accept timeout: \{e}")
  }
  note(
    "moonflux sc listening on \{host}:\{actual} (data dir \{data_dir}, liveness timeout \{NODE_TIMEOUT_MS}ms)",
  )
  let table = NodeTable::new(NODE_TIMEOUT_MS)
  // runs are aged out by the SAME window and the same beat as nodes (P37-2):
  // one liveness clock for the cluster, so "silent" means one thing
  let runs = RunTable::new(NODE_TIMEOUT_MS.to_int64())
  // consumer groups: the control plane coordinates them with the same
  // liveness timeout it uses for nodes, so "a member went silent" and
  // "a node went silent" mean the same amount of time (P9)
  let groups = GroupRegistry::new(data_dir, NODE_TIMEOUT_MS.to_int64())
  // the cluster's applied pipeline: the authority nodes pull from (P11)
  let asset = ClusterAsset::load(data_dir)
  // the control plane's credential table (P12), announced like every
  // other mode this process runs in
  let control_auth = AuthConfig::load(data_dir)
  let tls_context = tls_listener(flags)
  announce_auth_mode(data_dir, control_auth, tls_context is Some(_))
  // control-plane HA (P34): off unless asked for, announced either way
  let ha = flags.get("ha") is Some(_)
  let lease_ms = match flags.get("lease-ms") {
    Some(text) =>
      match
        (Ok(@string.parse_int(text[0:text.length()])) catch { e => Err(e) }) {
        Ok(n) => if n >= 200 { n.to_int64() } else { DEFAULT_LEASE_MS }
        Err(_) => DEFAULT_LEASE_MS
      }
    None => DEFAULT_LEASE_MS
  }
  // optional majority witness locks: the operator names independent shared
  // directories; a process needs len/2+1 exclusive locks there to be active.
  let witness_dirs : Array[String] = match flags.get("ha-witness") {
    None => []
    Some(list) => {
      let out : Array[String] = []
      for piece in list.split(",") {
        let dir = piece.to_owned()
        if dir.length() == 0 {
          fail("--ha-witness entries must not be empty")
        }
        if out.contains(dir) {
          fail("--ha-witness directories must be distinct")
        }
        out.push(dir)
      }
      out
    }
  }
  if witness_dirs.length() > 0 && !ha {
    fail("--ha-witness requires --ha")
  }
  let keeper = if witness_dirs.length() > 0 {
    LeaseKeeper::with_witnesses(data_dir, addr, lease_ms, witness_dirs)
  } else {
    LeaseKeeper::new(data_dir, addr, lease_ms)
  }
  if ha && witness_dirs.length() > 0 {
    note(
      "control-plane HA ENABLED with a majority witness lock: \{witness_dirs.length()} witness director(ies), majority \{witness_dirs.length() / 2 + 1}, lease \{lease_ms}ms (a paused holder keeps its locks until it exits)",
    )
  } else if ha {
    note(
      "control-plane HA ENABLED: active/standby over the shared data dir \{data_dir}, lease \{lease_ms}ms, no quorum (a shared directory is assumed)",
    )
  } else {
    note(
      "control-plane HA disabled: this is the only control plane for \{data_dir} (pass --ha for active/standby)",
    )
  }
  let store = if ha {
    fenced_metadata_store(data_dir, keeper)
  } else {
    file_metadata_store(data_dir)
  }
  // C1 producer epochs are published by this coordinator. The handler
  // already refuses a standby before dispatch; this re-check happens
  // immediately before the durable registry write so a pause between
  // the two cannot publish an epoch after the lease was lost.
  let producer_fence = fn() {
    if ha && !keeper.is_active() {
      Err(standby_message(data_dir))
    } else {
      Ok(())
    }
  }
  // metrics + health (P35)
  let metrics = Metrics::new(now_ms())
  preregister_server_counters(metrics)
  let metrics_listener = match
    open_metrics_listener(flags, data_dir, control_auth.required()) {
    Ok(listener) => listener
    Err(e) => fail(e)
  }
  let placement = PlacementState::new(data_dir)
  // scheduling (P37-5b): the workers that beat, and the reconciliation table
  // built from desired (the cluster's task set) vs actual (the run table).
  // The worker sweep rides the SAME liveness clock as nodes and runs, so
  // "silent" means one thing across the whole control plane.
  let workers = WorkerRegistry::new(NODE_TIMEOUT_MS.to_int64())
  let scheduler = Scheduler::new()
  // The control plane is served by the same hub as the data plane (P13).
  // It used to accept one connection at a time and serve it to
  // completion, which made a single slow peer everyone's problem — and
  // with TLS in front, a peer that connected and said nothing could cost
  // a healthy node its liveness window. One thread, poll-driven, is the
  // shape the whole project runs on; the control plane was the last
  // server still doing it the other way.
  let hub = match tls_context {
    None =>
      ConnectionHub::new(listener, POLL_TICK_MS)
      .with_max_connections(max_connections_flag(flags))
      .with_rate_limit_flags(flags)
    Some(context) =>
      ConnectionHub::new(listener, POLL_TICK_MS)
      .with_tls(context)
      .with_handshake_deadline(CONTROL_HANDSHAKE_DEADLINE_MS)
      .with_max_connections(max_connections_flag(flags))
      .with_rate_limit_flags(flags)
  }
  let handler = HubHandler::{
    on_frame: fn(frame, identity) {
      // a standby serves NOTHING — including node traffic. Answering a
      // REGISTER or a group command from a process that does not own the
      // cluster would be worse than being unreachable, because it looks
      // like a working control plane.
      if ha && !keeper.is_active() {
        // the reply shape every error uses: CMD_ERR plus encode_error, so a
        // client decodes it as an error and not as a truncated payload
        // (measured: a raw string payload reads back as "truncated string
        // field", which names the parser, not the problem)
        return @client.Frame::{
          cmd: @client.CMD_ERR,
          rid: frame.rid,
          payload: @client.encode_error(
            @client.ERR_WRONG_ROLE,
            standby_message(data_dir),
          ),
        }
      }
      metrics.inc(command_counter(frame.cmd))
      let reply = dispatch_control_frame(
        frame, data_dir, table, placement, store, groups, asset, runs, workers, scheduler,
        identity, producer_fence,
      )
      // the control plane puts the CODE in the reply's cmd field (P12's
      // shape), so anything that is not CMD_OK is an error code here
      if reply.0 != @client.CMD_OK {
        metrics.inc(error_counter(reply.0))
      }
      @client.Frame::{ cmd: reply.0, rid: frame.rid, payload: reply.1, }
    },
    auth: AuthGate::{ config: control_auth, data_dir, },
    on_ready: fn() { () },
  }
  note("serving connections concurrently (one thread, poll-driven)")
  // gauges read state at scrape time; the lease check makes a STANDBY
  // report 503, which is exactly what a load balancer in front of two
  // control planes needs to see (P35)
  metrics.gauge("moonflux_tasks", fn() { task_count(data_dir).to_double() })
  // the run table, as COUNTS: task names are user input and a metric label
  // must not be (decision 79), so per-run detail goes through `run list`
  metrics.gauge("moonflux_runs", fn() {
    runs.count(RunState::Running).to_double()
  })
  metrics.gauge("moonflux_runs_offline", fn() {
    runs.count(RunState::Offline).to_double()
  })
  metrics.gauge("moonflux_nodes_online", fn() {
    table.online_count().to_double()
  })
  metrics.gauge("moonflux_topics", fn() {
    declared_topics(data_dir).to_double()
  })
  metrics.gauge("moonflux_partitions_declared", fn() {
    declared_partitions(data_dir).to_double()
  })
  metrics.gauge("moonflux_consumer_members", fn() {
    groups.member_count().to_double()
  })
  // Committed group offsets against the leader's reported per-partition LEO.
  // A partition whose leader is unknown/offline contributes zero (the gauge
  // is the known backlog, not a guess). Group names never become labels.
  metrics.gauge("moonflux_group_lag_records", fn() {
    groups
    .lag_records(fn(topic, partition) {
      let view = placement.view(topic, partition)
      if view.leader.length() == 0 {
        0L
      } else {
        table.leo_of(view.leader, topic, partition)
      }
    })
    .to_double()
  })
  match metrics_listener {
    Some(surface) => {
      let _ = hub.with_metrics(surface, metrics, fn() {
        let checks = server_health(data_dir)
        if ha {
          checks.push(("lease", keeper.is_active()))
        }
        checks
      })
    }
    None =>
      note(
        "metrics disabled (pass --metrics-listen host:port to expose /metrics and /healthz)",
      )
  }
  let rotator = RotationWatch::for_server(flags, data_dir)
  let mut last_rotation : Int64 = -1L
  let mut last_auto_repair : Int64 = -1L
  let mut last_auto_balance : Int64 = -1L
  let mut last_auto_leader_balance : Int64 = -1L
  let mut last_auto_retire_attempt : Int64 = -1L
  let mut last_scale_hook_attempt : Int64 = -1L
  let mut last_role : LeaseRole? = None
  while true {
    // the lease is stepped BEFORE anything is served: a command must never
    // run on a lease that this round has already found stale
    if ha {
      let role = match keeper.step(now_ms()) {
        Ok(role) => role
        Err(e) => fail("control-plane lease: \{e}")
      }
      match (role, last_role) {
        (Active, Some(Active)) => ()
        (Active, _) => {
          placement.on_active()
          note("this control plane is ACTIVE (epoch \{keeper.epoch.val})")
        }
        (Standby(holder), Some(Standby(previous))) =>
          if previous != holder {
            note("this control plane is STANDBY; \{holder} holds the lease")
          }
        (Standby(holder), _) =>
          note("this control plane is STANDBY; \{holder} holds the lease")
        (SteppedDown(holder), _) =>
          warn(
            "this control plane STEPPED DOWN: \{holder} took the lease while this one was not renewing it; refusing commands until the lease comes back",
          )
      }
      last_role = Some(role)
    }
    let _ = hub.poll_once(handler, fn(_kind) { () })
    if ha && !keeper.is_active() {
      // a standby does not sweep: it has seen no heartbeats and no group
      // members, so sweeping would move generations for members it never
      // met. It waits, and that is all it does.
      continue
    }
    let now_rotation = now_ms()
    if last_rotation < 0L || now_rotation - last_rotation >= 1000L {
      last_rotation = now_rotation
      rotator.check(hub, handler.auth)
    }
    // consumer-group members go silent on the same clock: the sweep
    // moves their groups' generations, which is what starts the next
    // rebalance (the survivors learn it in their heartbeat reply)
    let left = groups.sweep(now_ms())
    for pair in left {
      let (group, member) = pair
      note(
        "group \{group}: \{member} went silent; generation moved, its partitions will be reassigned",
      )
    }
    let swept = table.sweep(now_ms())
    for node in swept {
      note("node \{node} is offline (no heartbeat within \{NODE_TIMEOUT_MS}ms)")
    }
    let reaped = runs.sweep(now_ms())
    for run in reaped {
      note("run \{run} is offline (no report within \{NODE_TIMEOUT_MS}ms)")
    }
    let gone_workers = workers.sweep(now_ms())
    for worker in gone_workers {
      // the event that makes a lost owner's tasks REASSIGNABLE: the next
      // reconciliation cannot place work on a worker that is no longer here
      note("worker \{worker} is offline (no beat within \{NODE_TIMEOUT_MS}ms)")
    }
    placement.tick(table)
    // opt-in periodic repair: only on an active control plane, on the same
    // tick that already elected/placed, with the same persisted, cancelable
    // repair-owned migrations as the manual command.
    if auto_repair_ms > 0 {
      let now_auto = now_ms()
      if last_auto_repair < 0L ||
        now_auto - last_auto_repair >= auto_repair_ms.to_int64() {
        last_auto_repair = now_auto
        let (started, _plan) = placement.start_repair(
          table, "", auto_repair_moves,
        )
        if started > 0 {
          note(
            "auto-repair: started \{started} offline-replica migration(s) (max \{auto_repair_moves})",
          )
        }
      }
    }
    // opt-in periodic follower balance: recompute against current placement
    // and start only follower migrations; leaders are never moved here.
    if auto_balance_ms > 0 {
      let now_auto = now_ms()
      if last_auto_balance < 0L ||
        now_auto - last_auto_balance >= auto_balance_ms.to_int64() {
        last_auto_balance = now_auto
        let (started, _plan) = placement.start_balance(
          table, "", auto_balance_moves,
        )
        if started > 0 {
          note(
            "auto-follower-balance: started \{started} learner migration(s) (max \{auto_balance_moves})",
          )
        }
      }
    }
    // opt-in periodic leader balance: move leadership among existing replicas
    // by leader count; the replica sets and data never move.
    if auto_leader_balance_ms > 0 {
      let now_auto = now_ms()
      if last_auto_leader_balance < 0L ||
        now_auto - last_auto_leader_balance >= auto_leader_balance_ms.to_int64() {
        last_auto_leader_balance = now_auto
        let (started, _plan) = placement.start_leader_balance(
          table, "", auto_leader_balance_moves,
        )
        if started > 0 {
          note(
            "auto-leader-balance: started \{started} leader move(s) (max \{auto_leader_balance_moves})",
          )
        }
      }
    }
    // opt-in automatic scale-in: while more active spus than the target are
    // online, retire the least-loaded one through the same safe preflight as
    // `cluster retire` (retiring/retired/draining nodes do not count). One
    // attempt per second at most, so a topology that cannot retire yet does
    // not hammer the preflight.
    if auto_retire_target_spus > 0 {
      let now_retire = now_ms()
      if last_auto_retire_attempt < 0L ||
        now_retire - last_auto_retire_attempt >= 1000L {
        let online_spus : Array[String] = []
        for node in table.snapshot() {
          if node.role is Spu &&
            !placement.is_retiring(node.address) &&
            !placement.is_retired(node.address) &&
            !placement.is_draining(node.address) {
            online_spus.push(node.address)
          }
        }
        if online_spus.length() > auto_retire_target_spus {
          last_auto_retire_attempt = now_retire
          let mut candidate = ""
          let mut best_replicas = 0
          let mut best_leaders = 0
          for addr in online_spus {
            let mut replicas = 0
            let mut leaders = 0
            for rs in placement.state.partitions {
              if rs.replicas.contains(addr) {
                replicas += 1
                if rs.leader == addr {
                  leaders += 1
                }
              }
            }
            if candidate.length() == 0 ||
              replicas < best_replicas ||
              (
                replicas == best_replicas &&
                (
                  leaders < best_leaders ||
                  (leaders == best_leaders && addr.compare(candidate) < 0)
                )
              ) {
              candidate = addr
              best_replicas = replicas
              best_leaders = leaders
            }
          }
          if candidate.length() > 0 {
            match placement.retire_start(candidate, table) {
              Ok(_) =>
                note(
                  "auto-scale-in: retiring \{candidate} to keep \{auto_retire_target_spus} active spu(s)",
                )
              Err(_) => ()
            }
          }
        }
      }
    }
    // opt-in scale-out hook: when fewer active spus than the minimum are
    // online, ask an external provisioner (at most once per second) to add
    // one. SC never spawns a data node itself; the hook must start a node that
    // registers with this control plane. The count excludes retiring/retired/
    // draining nodes, so a pending scale-in does not trigger scale-out.
    if auto_scale_min_spus > 0 {
      let now_scale = now_ms()
      if last_scale_hook_attempt < 0L ||
        now_scale - last_scale_hook_attempt >= 1000L {
        let active_spus : Array[String] = []
        for node in table.snapshot() {
          if node.role is Spu &&
            !placement.is_retiring(node.address) &&
            !placement.is_retired(node.address) &&
            !placement.is_draining(node.address) {
            active_spus.push(node.address)
          }
        }
        if active_spus.length() < auto_scale_min_spus {
          last_scale_hook_attempt = now_scale
          let args = flat_argv([
            scale_hook,
            "scale-out",
            active_spus.length().to_string(),
            auto_scale_min_spus.to_string(),
          ])
          let pid = cli_spawn_to(
            @utf8.encode(scale_hook),
            args,
            @utf8.encode("\{data_dir}/scale-hook.log"),
          )
          if pid >= 0 {
            note(
              "auto-scale-out: asked \{scale_hook} to scale from \{active_spus.length()} to \{auto_scale_min_spus} active spu(s) (pid \{pid})",
            )
          }
        }
      }
    }
    // the reconciliation itself: desired (the cluster's task set) against
    // actual (the run table), recomputed every round. Placement replies do
    // not wait for this tick — the dispatch path re-ticks before answering a
    // beat — so a worker's question is answered with the freshest table.
    scheduler.tick(
      asset.document,
      asset.revision,
      workers,
      runs.running_tasks(),
      runs.crash_loops(
        now_ms(),
        CRASH_LOOP_WINDOW_MS,
        CRASH_LOOP_MAX_LIFESPAN_MS,
        CRASH_LOOP_MIN_RUNS,
      ),
      tenant_task_caps(data_dir),
    )
  }
}

///|
/// How long a control connection may spend in its TLS handshake. Tighter
/// than the hub's 2s default on purpose, for the same reason the hub runs
/// one handshake per round (P13): the cost is paid by the loop, and the
/// loop is what keeps a heartbeat inside its liveness window. A healthy
/// handshake on loopback is sub-millisecond, so this is still ~500x
/// headroom.

///|
/// Default control-plane lease (P34). Long enough to survive a busy event
/// loop (tens of rounds) and short enough that a dead active is replaced in
/// a couple of seconds; `--lease-ms` moves it, with a floor of 200ms so a
/// typo cannot make the lease expire faster than a round trip.
const DEFAULT_LEASE_MS : Int64 = 1500L

///|
/// How long a node-to-node control call may take. Comfortably longer
/// than a healthy round trip (sub-millisecond on loopback) and
/// comfortably shorter than the liveness timeout, so a stuck peer
/// costs one tick instead of the whole cluster.
const CONTROL_CALL_TIMEOUT_MS : Int32 = 1000

///|
/// How long a control connection may spend in its TLS handshake. Tighter
/// than the hub's 2s default on purpose, for the same reason the hub runs
/// one handshake per round (P13): the cost is paid by the loop, and the
/// loop is what keeps a heartbeat inside its liveness window. A healthy
/// handshake on loopback is sub-millisecond, so this is still ~500x
/// headroom.
const CONTROL_HANDSHAKE_DEADLINE_MS : Int32 = 500

///|
/// How long the node's event loop may wait for a connection before
/// looking at its housekeeping clock again. Small on purpose: it is
/// the worst-case delay before an inbound replication pull is served.
const POLL_TICK_MS : Int32 = 50

///|
/// How often a node does housekeeping (its accept timeout, and the
/// heartbeat cadence). Deliberately faster than the liveness timeout
/// so that a healthy node is never late by accident.
const HOUSEKEEPING_INTERVAL_MS : Int32 = 500

///|
/// How long a data node may keep serving writes as a leader after its last
/// successful control-plane heartbeat. A node with a control plane fences
/// itself after this window even if the control plane never tells it about a
/// successor; a node without a control plane (standalone spu / serve) has no
/// lease and never expires.
///
/// 1000ms is deliberately below both control-plane paths that can promote a
/// successor: the single-SC liveness sweep (`NODE_TIMEOUT_MS` = 3000ms) and the
/// SC-HA standby takeover lease (`DEFAULT_LEASE_MS` = 1500ms). A leader
/// therefore stops accepting writes before any successor can be offered the
/// partition. The heartbeat cadence is 500ms (two missed replies are tolerated).
/// Override with `MOONFLUX_LEADER_LEASE_MS` (200..2500) on hosts with slower
/// clocks/scheduling; raising it past the promotion path reopens the window.
const LEADERSHIP_LEASE_MS : Int64 = 1000L

///|
/// After a control plane becomes ACTIVE (startup or SC-HA takeover), its
/// node table is empty: every live data node must re-register. Fallback
/// elections wait this long so a surviving old leader gets its heartbeat in
/// before it can be mistaken for a dead one and replaced. This only delays
/// elections after activation; an ordinary leader failure mid-run still
/// elects as soon as the node table knows the leader is gone.
const SC_ELECTION_GRACE_MS : Int64 = 2000L

///|
/// How long the control plane waits before calling a node offline.
/// Must be a comfortable multiple of the heartbeat interval: three
/// missed beats is a failure, one is a hiccup.
const NODE_TIMEOUT_MS : Int32 = 3000

///|
/// The host clock in milliseconds. Nodes read it here rather than in
/// the kernel (AGENTS §5); every call site is a deliberate one.
/// `@env.now()` is already milliseconds since the epoch — scaling it
/// again silently turns a 3-second liveness timeout into a
/// 3-kilosecond one, which is exactly how a "node never goes offline"
/// bug looks from the outside.
fn now_ms() -> Int64 {
  @env.now().reinterpret_as_int64()
}

///|
/// The node's own log end for its single partition, or 0 when it holds
/// no data yet. Reported to the control plane so that election can
/// prefer the replica that is furthest along (core/replica decides).
/// Read-only by intent: a heartbeat must not create a log for a topic
/// this node has never been given, so the segment is only opened when
/// it already exists.
fn local_leo(data_dir : String) -> Int64 {
  let applied = match load_applied(data_dir) {
    Some(applied) => applied
    None => return 0L
  }
  let name = applied.spec.topic.name
  if !partition_has_bytes(data_dir, name, 0) {
    return 0L
  }
  // opening is safe here (there are bytes): it also migrates a pre-P8
  // single file into the segmented layout
  match open_partition_log(data_dir, name, 0) {
    Ok(log) => log.high_watermark()
    Err(_) => 0L
  }
}

///|
/// One node as the control plane sees it.
struct NodeEntry {
  record : @client.NodeRecord
  /// per-partition progress (P7). `record.leo` stays for readers that
  /// predate this section; elections read these.
  reports : Array[@client.PartitionReport]
  last_seen_ms : Int64
  online : Bool
}

///|
/// The control plane's node table. Liveness is derived, never
/// declared: a node is online because it spoke recently enough, and
/// the transition to offline is computed from the clock rather than
/// triggered by an event — the same level-triggered stance as
/// core/cluster's reconcile.
struct NodeTable {
  entries : Array[NodeEntry]
  timeout_ms : Int32
}

///|
fn NodeTable::new(timeout_ms : Int32) -> NodeTable {
  NodeTable::{ entries: [], timeout_ms, }
}

///|
/// Looks a node up by the address it advertises. Placement and
/// elections speak in addresses (that is what peers dial), while the
/// table is keyed by node id — this is the one translation between
/// the two, kept next to the table it reads.
fn NodeTable::find_address(self : NodeTable, address : String) -> NodeEntry? {
  for entry in self.entries {
    if entry.record.address == address {
      return Some(entry)
    }
  }
  None
}

///|
fn NodeTable::find(self : NodeTable, id : String) -> NodeEntry? {
  for entry in self.entries {
    if entry.record.id == id {
      return Some(entry)
    }
  }
  None
}

///|
/// Records a report. First contact is a registration; later contact
/// is a heartbeat (and keeps the newest LEO — a node that restarted
/// must not look like it lost its data).
fn NodeTable::observe(
  self : NodeTable,
  record : @client.NodeRecord,
  reports : Array[@client.PartitionReport],
  now : Int64,
) -> Bool {
  for i in 0..<self.entries.length() {
    if self.entries[i].record.id == record.id {
      let was_online = self.entries[i].online
      self.entries[i] = NodeEntry::{
        record,
        reports,
        last_seen_ms: now,
        online: true,
      }
      return was_online
    }
  }
  self.entries.push(NodeEntry::{
    record,
    reports,
    last_seen_ms: now,
    online: true,
  })
  true
}

///|
/// The last LEO this node reported for a partition, or 0 when it has
/// never mentioned it (a node that holds nothing is not a candidate,
/// and 0 says exactly that).
fn NodeTable::leo_of(
  self : NodeTable,
  address : String,
  topic : String,
  partition : Int32,
) -> Int64 {
  match self.find_address(address) {
    Some(entry) => {
      for report in entry.reports {
        if report.topic == topic && report.partition == partition {
          return report.leo
        }
      }
      0L
    }
    None => 0L
  }
}

///|
/// Marks nodes offline whose last report is older than the timeout;
/// returns the ones that just went offline (so the caller can say so
/// once rather than every tick).

///|
/// How many registered nodes are currently considered online (P35). A read of
/// the same state the liveness sweep uses, so the gauge and the sweep cannot
/// disagree about who is up.
fn NodeTable::online_count(self : NodeTable) -> Int32 {
  let mut total = 0
  for entry in self.entries {
    if entry.online {
      total = total + 1
    }
  }
  total
}

///|
fn NodeTable::sweep(self : NodeTable, now : Int64) -> Array[String] {
  let went_offline : Array[String] = []
  for i in 0..<self.entries.length() {
    if self.entries[i].online {
      let silence = now - self.entries[i].last_seen_ms
      if silence > self.timeout_ms.to_int64() {
        self.entries[i] = NodeEntry::{
          record: self.entries[i].record,
          reports: self.entries[i].reports,
          last_seen_ms: self.entries[i].last_seen_ms,
          online: false,
        }
        went_offline.push(self.entries[i].record.id)
      }
    }
  }
  went_offline
}

///|
/// The table as the wire sees it: only online nodes, id-sorted so two
/// reads of an unchanged cluster are byte-identical.
fn NodeTable::snapshot(self : NodeTable) -> Array[@client.NodeRecord] {
  let out : Array[@client.NodeRecord] = []
  for entry in self.entries {
    if entry.online {
      out.push(entry.record)
    }
  }
  out.sort_by(fn(a, b) { a.id.compare(b.id) })
  out
}

///|
/// Handles one control-plane connection: the v2 handshake, then
/// REGISTER / HEARTBEAT / NODES. Data commands against the control
/// port get a structured refusal — the control plane is not a broker,
/// and silently proxying would hide a misconfigured client.
fn dispatch_control_frame(
  frame : @client.Frame,
  data_dir : String,
  table : NodeTable,
  placement : PlacementState,
  store : MetadataStore,
  groups : GroupRegistry,
  asset : ClusterAsset,
  runs : RunTable,
  workers : WorkerRegistry,
  scheduler : Scheduler,
  identity : @auth.Identity?,
  producer_fence : () -> Result[Unit, String],
) -> (Int32, Bytes) {
  // one permission check for every control command (P12), before the
  // payload is parsed: the control port is where a forged REGISTER or
  // SYNC_ACK would land, and a refusal must not depend on the request
  // being well-formed
  match identity {
    Some(resolved) =>
      if !@auth.permit(resolved.role, frame.cmd) {
        audit_deny(
          data_dir,
          resolved.name,
          @auth.role_name(resolved.role),
          frame.cmd,
          None,
          "role table",
        )
        return (
          @client.CMD_ERR,
          @client.encode_error(
            @client.ERR_FORBIDDEN,
            "\{resolved.name} (\{@auth.role_name(resolved.role)}) may not issue command \{frame.cmd}",
          ),
        )
      }
    None => ()
  }
  // Tenant-bound Node credentials are not cluster-wide data nodes: refuse the
  // node infrastructure commands before any payload is parsed.
  match authorize_cluster_node_identity(identity, data_dir, frame.cmd) {
    Err((code, message)) =>
      return (@client.CMD_ERR, @client.encode_error(code, message))
    Ok(_) => ()
  }
  // The cluster task-set document is global. Check its three commands before
  // any arm parses a payload or reads the asset.
  let global_task_set_action = match frame.cmd {
    @client.CMD_CLUSTER_PIPELINE_APPLY => Some("apply")
    @client.CMD_CLUSTER_PIPELINE_DELETE => Some("delete")
    @client.CMD_CLUSTER_PIPELINE_FETCH => Some("fetch")
    @client.CMD_CLUSTER_PIPELINE_PLAN => Some("plan")
    _ => None
  }
  match global_task_set_action {
    Some(action) =>
      match authorize_global_task_set(identity, data_dir, frame.cmd, action) {
        Err((code, message)) =>
          return (@client.CMD_ERR, @client.encode_error(code, message))
        Ok(_) => ()
      }
    None => ()
  }
  // Function-set assets are shared by every pipeline on this node, so a
  // tenant-bound credential may not manage them or fetch them for a node.
  match function_set_global_action(frame.cmd) {
    Some(action) =>
      match
        authorize_global_function_set(identity, data_dir, frame.cmd, action) {
        Err((code, message)) =>
          return (@client.CMD_ERR, @client.encode_error(code, message))
        Ok(_) => ()
      }
    None => ()
  }
  // The cluster node view and node drain are infrastructure-wide: tenant
  // prefixes do not partition nodes, so only unscoped credentials may use
  // them. Check before the drain payload names a node.
  match cluster_infra_action(frame.cmd) {
    Some(action) =>
      match
        authorize_global_cluster_infra(identity, data_dir, frame.cmd, action) {
        Err((code, message)) =>
          return (@client.CMD_ERR, @client.encode_error(code, message))
        Ok(_) => ()
      }
    None => ()
  }
  let reply = match frame.cmd {
    @client.CMD_HELLO => {
      // The hub hands the handshake frame to the same dispatcher every
      // other command goes through (that is how `serve` and the data node
      // are built), so the control plane answers it here: major version
      // gate, then WELCOME.
      let (major, _minor, _caps) = match
        @client.decode_hello_caps(frame.payload) {
        Ok(parts) => parts
        Err(e) =>
          return (
            @client.CMD_ERR,
            @client.encode_error(@client.ERR_BAD_PAYLOAD, e),
          )
      }
      if major != 1 {
        return (
          @client.CMD_ERR,
          @client.encode_error(
            @client.ERR_UNSUPPORTED_VERSION,
            "control plane speaks major version 1 (frames v2); client sent \{major}",
          ),
        )
      }
      // the reply's *command* is WELCOME, not OK: this arm answers the
      // handshake rather than a request, so it returns the frame itself
      return (
        @client.CMD_WELCOME,
        @client.encode_hello_caps(
          1,
          0,
          @client.HELLO_CAP_IDEMPOTENT_PRODUCER |
          @client.HELLO_CAP_TRANSACTIONS |
          @client.HELLO_CAP_READ_COMMITTED |
          @client.HELLO_CAP_TXN_PIPELINE,
        ),
      )
    }
    @client.CMD_INIT_PRODUCER =>
      match @client.decode_init_producer(frame.payload) {
        Err(e) => Err((@client.ERR_BAD_PAYLOAD, e))
        Ok(requested_id) =>
          match
            allocate_producer_identity(data_dir, requested_id, producer_fence) {
            Err(e) => Err((@client.ERR_STORAGE, e))
            Ok(allocation) =>
              Ok(
                @client.encode_producer_identity(
                  allocation.producer_id,
                  allocation.producer_epoch,
                ),
              )
          }
      }
    @client.CMD_PRODUCER_EPOCH =>
      match @client.decode_init_producer(frame.payload) {
        Err(e) => Err((@client.ERR_BAD_PAYLOAD, e))
        Ok(producer_id) =>
          match current_producer_epoch(data_dir, producer_id) {
            Ok(Some(epoch)) => Ok(@client.encode_producer_epoch(epoch))
            Ok(None) => Ok(@client.encode_producer_epoch(-1))
            Err(e) => Err((@client.ERR_STORAGE, e))
          }
      }
    @client.CMD_REGISTER | @client.CMD_HEARTBEAT =>
      match @client.decode_node_full(frame.payload) {
        Ok(parts) => {
          let (record, reports) = parts
          let first_contact = table.observe(record, reports, now_ms())
          // A second heartbeat after a drain began is the acknowledgement
          // that the node adopted the reply which withdrew its leadership.
          placement.observe_heartbeat(record.address)
          if first_contact && frame.cmd == @client.CMD_REGISTER {
            note(
              "node \{record.id} (\{@client.role_name(record.role)}) registered at \{record.address}",
            )
          }
          // the reply carries this node's assignments: placement is
          // the control plane's state, and this is the channel the
          // node already polls (README 决策 29)
          let assignments = placement.assignments_for(record.address)
          // the floors: what consumers still need on the partitions
          // this node holds, so its retention can respect them
          let partitions : Array[@cluster.PartitionId] = []
          for assignment in assignments {
            partitions.push(@cluster.PartitionId::{
              topic: assignment.topic,
              index: assignment.partition,
            })
          }
          Ok(
            @client.encode_assignments_full(
              assignments,
              groups.floors(partitions),
              asset.revision,
            ),
          )
        }
        Err(e) => Err((@client.ERR_BAD_PAYLOAD, "bad node record: \{e}"))
      }
    @client.CMD_NODES => Ok(@client.encode_nodes(table.snapshot()))
    @client.CMD_TOPIC_CREATE =>
      match @client.decode_wire_topic(frame.payload) {
        Ok(wire) =>
          match
            authorize_tenant_topic(
              identity,
              data_dir,
              wire.name,
              @client.CMD_TOPIC_CREATE,
            ) {
            Err(e) => Err(e)
            Ok(_) =>
              match
                authorize_tenant_topic_creation(
                  identity,
                  data_dir,
                  wire.name,
                  wire.partitions,
                  store,
                  frame.cmd,
                ) {
                Err(e) => Err(e)
                Ok(_) =>
                  match
                    create_topic(store, ClusterMetadataTopic::{
                      name: wire.name,
                      partitions: wire.partitions,
                      replication_factor: wire.replication_factor,
                    }) {
                    Ok(_) => {
                      note(
                        "topic \{wire.name} declared (\{wire.partitions} partition(s), \{wire.replication_factor} replica(s))",
                      )
                      audit_topic(
                        data_dir,
                        match identity {
                          Some(identity) => Some(identity.name)
                          None => None
                        },
                        wire.name,
                        "declare",
                      )
                      // the next reconcile tick turns the declaration into
                      // placement — no further instruction is needed
                      Ok(@client.encode_wire_topic(wire))
                    }
                    Err(e) => Err((@client.ERR_BAD_PAYLOAD, "\{e}"))
                  }
              }
          }
        Err(e) => Err((@client.ERR_BAD_PAYLOAD, e))
      }
    @client.CMD_TOPIC_LIST =>
      match list_topics(store) {
        Ok(topics) => {
          let wire : Array[@client.WireTopic] = []
          for topic in topics {
            if !tenant_topic_allowed(identity, topic.name) {
              continue
            }
            wire.push(@client.WireTopic::{
              name: topic.name,
              partitions: topic.partitions,
              replication_factor: topic.replication_factor,
            })
          }
          Ok(@client.encode_wire_topics(wire))
        }
        Err(e) => Err((@client.ERR_STORAGE, "\{e}"))
      }
    @client.CMD_TOPIC_DELETE =>
      match @client.decode_wire_topic(frame.payload) {
        Ok(wire) =>
          match
            authorize_tenant_topic(
              identity,
              data_dir,
              wire.name,
              @client.CMD_TOPIC_DELETE,
            ) {
            Err(e) => Err(e)
            Ok(_) =>
              match delete_topic(store, wire.name) {
                Ok(_) => {
                  note(
                    "topic \{wire.name} undeclared; its partitions will be removed",
                  )
                  audit_topic(
                    data_dir,
                    match identity {
                      Some(identity) => Some(identity.name)
                      None => None
                    },
                    wire.name,
                    "undeclare",
                  )
                  Ok(b"")
                }
                Err(e) => Err((@client.ERR_BAD_PAYLOAD, "\{e}"))
              }
          }
        Err(e) => Err((@client.ERR_BAD_PAYLOAD, e))
      }
    @client.CMD_TOPIC_ALTER =>
      match @client.decode_wire_topic(frame.payload) {
        Ok(wire) =>
          match
            authorize_tenant_topic_change(
              identity,
              data_dir,
              wire.name,
              wire.partitions,
              store,
              @client.CMD_TOPIC_ALTER,
            ) {
            Err(e) => Err(e)
            Ok(_) =>
              match
                state_topic_owner_in_set_text(
                  asset.document,
                  "the cluster task set",
                  wire.name,
                ) {
                Err(e) =>
                  Err(
                    (
                      @client.ERR_BAD_PAYLOAD,
                      "cannot inspect the cluster task set before altering topic \{wire.name}: \{e}",
                    ),
                  )
                Ok(Some(task)) =>
                  Err(
                    (
                      @client.ERR_BAD_PAYLOAD,
                      state_topic_growth_refusal(wire.name, task),
                    ),
                  )
                Ok(None) =>
                  match
                    alter_topic_partitions(store, wire.name, wire.partitions) {
                    Ok((_, updated)) => {
                      note(
                        "topic \{updated.name} grown to \{updated.partitions} partition(s), \{updated.replication_factor} replica(s); new partitions are placed on the next reconcile",
                      )
                      audit_topic(
                        data_dir,
                        match identity {
                          Some(identity) => Some(identity.name)
                          None => None
                        },
                        updated.name,
                        "alter partitions",
                      )
                      Ok(
                        @client.encode_wire_topic(@client.WireTopic::{
                          name: updated.name,
                          partitions: updated.partitions,
                          replication_factor: updated.replication_factor,
                        }),
                      )
                    }
                    Err(e) => Err((@client.ERR_BAD_PAYLOAD, "\{e}"))
                  }
              }
          }
        Err(e) => Err((@client.ERR_BAD_PAYLOAD, e))
      }
    // the cluster's task set (P11 + P37): published here, pulled by nodes.
    // Three shapes arrive on one verb, and the shape is what the CLI said:
    //   bare spec text              -> upsert (the pre-P37 payload, still valid)
    //   {"mode":"upsert"|"replace"|"set","document":"..."}
    // A bare spec stays accepted so an older client keeps working, and it keeps
    // the meaning it always had for the single-pipeline cluster.
    @client.CMD_CLUSTER_PIPELINE_APPLY => {
      let text = @utf8.decode_lossy(frame.payload[0:frame.payload.length()])
      match parse_publish_payload(text) {
        Err(e) => Err((@client.ERR_BAD_PAYLOAD, e))
        Ok((document, mode, expected_plan_id)) => {
          let stale = match expected_plan_id {
            Some(expected) => {
              let actual = cluster_plan_id(
                mode,
                asset.revision,
                asset.document,
                document,
              )
              actual != expected
            }
            None => false
          }
          if stale {
            Err(
              (
                @client.ERR_BAD_PAYLOAD,
                "stale_plan: the cluster task set or the incoming document changed since the plan was issued; re-run pipeline plan --remote",
              ),
            )
          } else {
            match asset.publish(document, mode, store) {
              Ok((revision, names)) => {
                note(
                  "cluster task set now revision \{revision} (\{names.length()} task(s): \{names.join(", ")}); data nodes pull it on their next heartbeat",
                )
                // The client ships the document verbatim, so this is the only
                // place a REMOTE apply can see the deployment traps: they go to
                // the control plane's log, not to the operator's terminal.
                match
                  task_docs_from_set_text(asset.document, "<cluster task set>") {
                  Ok(docs) =>
                    for task in docs {
                      for warning in @spec.replay_warnings(task.spec) {
                        note("warning: task \{task.name}: \{warning}")
                      }
                    }
                  // publish already validated the document; a parse failure here
                  // would be a second opinion nobody asked for
                  Err(_) => ()
                }
                Ok(
                  @client.encode_cluster_pipeline(@client.ClusterPipeline::{
                    revision,
                    document: "",
                  }),
                )
              }
              Err(e) => Err((@client.ERR_TRANSFORM, e))
            }
          }
        }
      }
    }
    @client.CMD_CLUSTER_PIPELINE_PLAN => {
      let text = @utf8.decode_lossy(frame.payload[0:frame.payload.length()])
      match parse_publish_payload(text) {
        Err(e) => Err((@client.ERR_BAD_PAYLOAD, e))
        Ok((document, mode, _)) =>
          match asset.plan(document, mode, store) {
            Ok((plan, plan_id)) =>
              Ok(
                @client.encode_cluster_plan(@client.ClusterPlan::{
                  revision: plan.base_revision,
                  plan_id,
                  text: render_task_set_plan(plan),
                }),
              )
            Err(e) => Err((@client.ERR_TRANSFORM, e))
          }
      }
    }
    @client.CMD_CLUSTER_PIPELINE_DELETE => {
      let name = @utf8.decode_lossy(frame.payload[0:frame.payload.length()])
      match asset.delete_task(name) {
        Ok((revision, names)) => {
          note(
            "deleted task \{name}: cluster task set now revision \{revision} (\{names.length()} task(s))",
          )
          Ok(
            @client.encode_cluster_pipeline(@client.ClusterPipeline::{
              revision,
              document: "",
            }),
          )
        }
        Err(e) => Err((@client.ERR_BAD_PAYLOAD, e))
      }
    }
    // runs (P37-2): a runner's report, and the table it produces. Both live on
    // the control plane because that is where "what is running" is asked, and
    // the sweep that ages them out rides the same beat as the node sweep.
    @client.CMD_RUN_REPORT =>
      match @client.decode_run(frame.payload) {
        Err(e) => Err((@client.ERR_BAD_PAYLOAD, e))
        Ok(record) =>
          match
            authorize_tenant_run(
              identity,
              data_dir,
              record.id,
              record.task,
              frame.cmd,
            ) {
            Err(e) => Err(e)
            Ok(_) =>
              match authorize_run_host(workers, scheduler, record) {
                Err(e) => Err((@client.ERR_FORBIDDEN, e))
                Ok(_) => {
                  let is_new = runs.observe(record, now_ms())
                  if is_new {
                    note(
                      "run \{record.id} registered (task \{record.task}, pid \{record.pid}, revision \{record.revision})",
                    )
                  }
                  if record.stopped {
                    note("run \{record.id} stopped on purpose")
                  }
                  Ok(@client.encode_run(record))
                }
              }
          }
      }
    @client.CMD_RUN_LIST => {
      let visible : Array[@client.RunRecord] = []
      for record in runs.rows() {
        if tenant_run_allowed(identity, record.id, record.task) {
          visible.push(tenant_visible_run(identity, record))
        }
      }
      Ok(@client.encode_runs(visible))
    }
    // a worker's beat (P37-5b): capacity, not liveness of any one run. The
    // table is re-ticked BEFORE the reply so the answer is the freshest
    // reconciliation, not the last round's — a worker that just asked should
    // not have to wait a tick to learn what changed.
    @client.CMD_WORKER_HEARTBEAT =>
      match @client.decode_worker_beat(frame.payload) {
        Err(e) => Err((@client.ERR_BAD_PAYLOAD, e))
        Ok(beat) => {
          let first = workers.observe_beat(
            beat.worker,
            beat.address,
            beat.data_dir,
            now_ms(),
            beat.max_tasks,
          )
          if first {
            note(
              "worker \{beat.worker} announced (address \{beat.address}, data dir \{beat.data_dir})",
            )
          }
          scheduler.tick(
            asset.document,
            asset.revision,
            workers,
            runs.running_tasks(),
            runs.crash_loops(
              now_ms(),
              CRASH_LOOP_WINDOW_MS,
              CRASH_LOOP_MAX_LIFESPAN_MS,
              CRASH_LOOP_MIN_RUNS,
            ),
            tenant_task_caps(data_dir),
          )
          Ok(
            @client.encode_worker_placement(
              scheduler.placement_for(beat.worker),
            ),
          )
        }
      }
    @client.CMD_SCHEDULE_LIST => {
      let visible : Array[@client.ScheduleRow] = []
      for row in scheduler.rows {
        if tenant_task_allowed(identity, row.task) {
          visible.push(row)
        }
      }
      Ok(@client.encode_schedule_rows(visible))
    }
    // task start/stop --remote (P37-5b): the write half, one level up. The
    // flip lands in the cluster's document, the revision moves, and the
    // reconciliation does the rest — no worker is dialed (决策 20).
    @client.CMD_TASK_ENABLED =>
      match @client.decode_task_enabled(frame.payload) {
        Err(e) => Err((@client.ERR_BAD_PAYLOAD, e))
        Ok((name, enabled)) =>
          match authorize_tenant_task(identity, data_dir, name, frame.cmd) {
            Err(e) => Err(e)
            Ok(_) =>
              match asset.set_task_enabled(name, enabled) {
                Ok((revision, names)) => {
                  note(
                    "task \{name}: enabled=\{enabled}; cluster task set now revision \{revision} (\{names.length()} task(s))",
                  )
                  audit_topic(
                    data_dir,
                    match identity {
                      Some(identity) => Some(identity.name)
                      None => None
                    },
                    name,
                    if enabled {
                      "task start"
                    } else {
                      "task stop"
                    },
                  )
                  Ok(
                    @client.encode_cluster_pipeline(@client.ClusterPipeline::{
                      revision,
                      document: "",
                    }),
                  )
                }
                Err(e) => Err((@client.ERR_BAD_PAYLOAD, e))
              }
          }
      }
    // online drain: an operator asks this control plane to hand a node's
    // leadership to caught-up replicas without stopping the node. No data
    // node is dialed; the changed leader view travels the heartbeat it
    // already polls (决策 20).
    @client.CMD_NODE_DRAIN =>
      match @client.decode_node_drain_request(frame.payload) {
        Err(e) => Err((@client.ERR_BAD_PAYLOAD, e))
        Ok((address, op)) => {
          let outcome = match op {
            @client.NODE_DRAIN_STATUS => Ok(())
            @client.NODE_DRAIN_START => placement.drain_start(address, table)
            @client.NODE_DRAIN_CANCEL => placement.drain_cancel(address)
            _ => Err("unknown drain operation \{op}")
          }
          match outcome {
            Ok(_) =>
              Ok(
                @client.encode_node_drain_status(
                  placement.drain_status(address),
                ),
              )
            Err(e) => Err((@client.ERR_BAD_PAYLOAD, e))
          }
        }
      }
    @client.CMD_NODE_RETIRE =>
      match @client.decode_node_retire_request(frame.payload) {
        Err(e) => Err((@client.ERR_BAD_PAYLOAD, e))
        Ok((address, op)) => {
          let outcome = match op {
            @client.NODE_RETIRE_STATUS => Ok(())
            @client.NODE_RETIRE_START => placement.retire_start(address, table)
            @client.NODE_RETIRE_CANCEL => placement.retire_cancel(address)
            _ => Err("unknown retire operation \{op}")
          }
          match outcome {
            Ok(_) =>
              Ok(
                @client.encode_node_retire_status(
                  placement.retire_status(address),
                ),
              )
            Err(e) => Err((@client.ERR_BAD_PAYLOAD, e))
          }
        }
      }
    @client.CMD_MOVE_LEADER =>
      match @client.decode_move_leader_request(frame.payload) {
        Err(e) => Err((@client.ERR_BAD_PAYLOAD, e))
        Ok(request) => {
          let outcome = match request.op {
            @client.LEADER_MOVE_START =>
              placement.start_leader_move(
                request.topic,
                request.partition,
                request.target,
                table,
              )
            @client.LEADER_MOVE_STATUS => Ok(())
            @client.LEADER_MOVE_CANCEL =>
              placement.cancel_leader_move(request.topic, request.partition)
            _ => Err("unknown leader move operation \{request.op}")
          }
          match outcome {
            Ok(_) =>
              Ok(
                @client.encode_leader_move_status(
                  placement.leader_move_status(request.topic, request.partition),
                ),
              )
            Err(e) => Err((@client.ERR_BAD_PAYLOAD, e))
          }
        }
      }
    @client.CMD_REPLICA_MIGRATE =>
      match @client.decode_replica_migrate_request(frame.payload) {
        Err(e) => Err((@client.ERR_BAD_PAYLOAD, e))
        Ok(request) => {
          let outcome = match request.op {
            @client.REPLICA_MIGRATE_START =>
              match
                placement.start_replica_migration(
                  table,
                  request.topic,
                  request.partition,
                  request.from,
                  request.to,
                ) {
                Ok(_) => {
                  note(
                    "replica migration started: \{request.topic}[\{request.partition}] \{request.from} -> \{request.to} (the learner catches up before the switch)",
                  )
                  audit_topic(
                    data_dir,
                    match identity {
                      Some(identity) => Some(identity.name)
                      None => None
                    },
                    request.topic,
                    "replica-migrate",
                  )
                  Ok(())
                }
                Err(e) => Err(e)
              }
            @client.REPLICA_MIGRATE_STATUS => Ok(())
            @client.REPLICA_MIGRATE_CANCEL =>
              match
                placement.cancel_replica_migration(
                  request.topic,
                  request.partition,
                ) {
                Ok(_) => Ok(())
                Err(e) => Err(e)
              }
            _ => Err("unknown replica migration operation \{request.op}")
          }
          match outcome {
            Ok(_) =>
              match
                placement.replica_migrate_status(
                  request.topic,
                  request.partition,
                ) {
                Some(status) =>
                  Ok(@client.encode_replica_migrate_status(status))
                None =>
                  Err(
                    (
                      @client.ERR_BAD_PAYLOAD,
                      "no such partition \{request.topic}[\{request.partition}]",
                    ),
                  )
              }
            Err(e) => Err((@client.ERR_BAD_PAYLOAD, e))
          }
        }
      }
    @client.CMD_CLUSTER_REBALANCE =>
      match @client.decode_rebalance_request(frame.payload) {
        Err(e) => Err((@client.ERR_BAD_PAYLOAD, e))
        Ok(request) => {
          let outcome = match request.op {
            @client.REBALANCE_START =>
              match
                placement.start_rebalance(table, request.target, request.topic) {
                Ok(started) => {
                  note(
                    "rebalance to \{request.target}: started \{started} learner migration(s) (the leader stays; rf=1 partitions and partitions already holding it are skipped)",
                  )
                  Ok(())
                }
                Err(e) => Err(e)
              }
            @client.REBALANCE_STATUS => Ok(())
            @client.REBALANCE_CANCEL => {
              let removed = placement.cancel_rebalance(request.target)
              note(
                "rebalance cancelled: withdrew \{removed} learner migration(s) towards \{request.target}",
              )
              Ok(())
            }
            _ => Err("unknown rebalance operation \{request.op}")
          }
          match outcome {
            Ok(_) =>
              Ok(
                @client.encode_rebalance_status(@client.RebalanceStatus::{
                  pending: placement.rebalance_pending(request.target),
                  target: request.target,
                }),
              )
            Err(e) => Err((@client.ERR_BAD_PAYLOAD, e))
          }
        }
      }
    @client.CMD_CLUSTER_BALANCE =>
      match @client.decode_balance_request(frame.payload) {
        Err(e) => Err((@client.ERR_BAD_PAYLOAD, e))
        Ok(request) => {
          let outcome = match request.op {
            @client.BALANCE_PLAN => {
              let plan = placement.plan_balance(
                table,
                request.topic,
                request.max_moves,
              )
              note(
                "balance plan (dry run): \{plan.length()} move(s) with max_moves=\{request.max_moves}",
              )
              Ok((plan.length(), balance_plan_text(plan)))
            }
            @client.BALANCE_START => {
              let (started, plan) = placement.start_balance(
                table,
                request.topic,
                request.max_moves,
              )
              note(
                "balance: started \{started} learner migration(s) (follower slots only; the leader stays)",
              )
              Ok((started, balance_plan_text(plan)))
            }
            @client.BALANCE_STATUS => Ok((0, ""))
            @client.BALANCE_CANCEL => {
              let removed = placement.cancel_balance()
              note(
                "balance cancelled: withdrew \{removed} automatic learner migration(s)",
              )
              Ok((removed, ""))
            }
            @client.BALANCE_LEADER_PLAN => {
              let plan = placement.plan_leader_balance(
                table,
                request.topic,
                request.max_moves,
              )
              note(
                "leader balance plan (dry run): \{plan.length()} move(s) with max_moves=\{request.max_moves}",
              )
              Ok((plan.length(), balance_plan_text(plan)))
            }
            @client.BALANCE_LEADER_START => {
              let (started, plan) = placement.start_leader_balance(
                table,
                request.topic,
                request.max_moves,
              )
              note("leader balance: started \{started} leader move(s)")
              Ok((started, balance_plan_text(plan)))
            }
            @client.BALANCE_LEADER_STATUS => Ok((0, ""))
            @client.BALANCE_LEADER_CANCEL =>
              match placement.cancel_leader_balance() {
                Ok(removed) => {
                  note(
                    "leader balance cancelled: withdrew \{removed} automatic leader move(s)",
                  )
                  Ok((removed, ""))
                }
                Err(e) => Err(e)
              }
            @client.BALANCE_REPAIR_PLAN => {
              let plan = placement.plan_repair(
                table,
                request.topic,
                request.max_moves,
              )
              note(
                "repair plan (dry run): \{plan.length()} move(s) with max_moves=\{request.max_moves}",
              )
              Ok((plan.length(), balance_plan_text(plan)))
            }
            @client.BALANCE_REPAIR_START => {
              let (started, plan) = placement.start_repair(
                table,
                request.topic,
                request.max_moves,
              )
              note("repair: started \{started} offline-replica migration(s)")
              Ok((started, balance_plan_text(plan)))
            }
            @client.BALANCE_REPAIR_STATUS => Ok((0, ""))
            @client.BALANCE_REPAIR_CANCEL => {
              let removed = placement.cancel_repair()
              note("repair cancelled: withdrew \{removed} repair migration(s)")
              Ok((removed, ""))
            }
            _ => Err("unknown balance operation \{request.op}")
          }
          let pending = if request.op >= @client.BALANCE_REPAIR_PLAN {
            placement.repair_pending()
          } else if request.op >= @client.BALANCE_LEADER_PLAN {
            placement.leader_balance_pending()
          } else {
            placement.balance_pending()
          }
          match outcome {
            Ok((count, plan_text)) =>
              Ok(
                @client.encode_balance_reply(@client.BalanceReply::{
                  started: count,
                  pending,
                  plan: plan_text,
                }),
              )
            Err(e) => Err((@client.ERR_BAD_PAYLOAD, e))
          }
        }
      }
    @client.CMD_CLUSTER_PIPELINE_FETCH =>
      // the empty payload asks "which revision?"; anything else asks
      // for the document. The revision rides every heartbeat; the
      // document only when it changed.
      if frame.payload.length() == 0 {
        Ok(
          @client.encode_cluster_pipeline(@client.ClusterPipeline::{
            revision: asset.revision,
            document: "",
          }),
        )
      } else if asset.document.length() == 0 {
        Err((@client.ERR_BAD_PAYLOAD, "no pipeline is applied on this cluster"))
      } else {
        Ok(
          @client.encode_cluster_pipeline(@client.ClusterPipeline::{
            revision: asset.revision,
            document: asset.document,
          }),
        )
      }
    @client.CMD_FUNCTION_SET_FETCH => {
      // the control plane is the authoritative copy of the rule
      // assets; a node that needs one pulls it (P11/T54). The reply
      // is the stored document as-is — including its revision, which
      // is the number a node compares against its own to know
      // whether it is behind.
      let name = @utf8.decode_lossy(frame.payload[0:frame.payload.length()])
      match get_function_set(store, name) {
        Ok(set) => {
          let text = encode_function_set_doc(set).stringify()
          Ok(@utf8.encode(text[0:text.length()]))
        }
        Err(e) => Err((@client.ERR_BAD_PAYLOAD, "\{e}"))
      }
    }
    // consumer groups (P9): the control plane is the coordinator
    @client.CMD_GROUP_JOIN =>
      match @client.decode_group_join(frame.payload) {
        Ok(join) =>
          match
            authorize_tenant_group(identity, data_dir, join.group, frame.cmd) {
            Err(e) => Err(e)
            Ok(_) =>
              match
                authorize_tenant_member(
                  identity,
                  data_dir,
                  join.group,
                  join.member.id,
                  frame.cmd,
                ) {
                Err(e) => Err(e)
                Ok(_) =>
                  match groups.join(join, store, now_ms()) {
                    Ok(view) => Ok(@client.encode_group_view(view))
                    Err(e) => Err((@client.ERR_GROUP, e))
                  }
              }
          }
        Err(e) => Err((@client.ERR_BAD_PAYLOAD, e))
      }
    @client.CMD_GROUP_HEARTBEAT =>
      match @client.decode_group_heartbeat(frame.payload) {
        Ok(beat) =>
          match
            authorize_tenant_group(identity, data_dir, beat.group, frame.cmd) {
            Err(e) => Err(e)
            Ok(_) =>
              match
                authorize_tenant_member(
                  identity,
                  data_dir,
                  beat.group,
                  beat.member.id,
                  frame.cmd,
                ) {
                Err(e) => Err(e)
                Ok(_) =>
                  match groups.heartbeat(beat, store, now_ms()) {
                    Ok(view) => Ok(@client.encode_group_view(view))
                    Err(e) => Err((@client.ERR_GROUP, e))
                  }
              }
          }
        Err(e) => Err((@client.ERR_BAD_PAYLOAD, e))
      }
    // leaving is a heartbeat that says goodbye: same fields, one
    // different consequence
    @client.CMD_GROUP_LEAVE =>
      match @client.decode_group_heartbeat(frame.payload) {
        Ok(beat) =>
          match
            authorize_tenant_group(identity, data_dir, beat.group, frame.cmd) {
            Err(e) => Err(e)
            Ok(_) =>
              match
                authorize_tenant_member(
                  identity,
                  data_dir,
                  beat.group,
                  beat.member.id,
                  frame.cmd,
                ) {
                Err(e) => Err(e)
                Ok(_) =>
                  match groups.leave(beat.group, beat.member.id) {
                    Ok(_) => Ok(b"")
                    Err(e) => Err((@client.ERR_GROUP, e))
                  }
              }
          }
        Err(e) => Err((@client.ERR_BAD_PAYLOAD, e))
      }
    @client.CMD_GROUP_COMMIT =>
      match @client.decode_group_commit(frame.payload) {
        Ok(commit) =>
          match
            authorize_tenant_group(identity, data_dir, commit.group, frame.cmd) {
            Err(e) => Err(e)
            Ok(_) =>
              match
                authorize_tenant_member(
                  identity,
                  data_dir,
                  commit.group,
                  commit.member,
                  frame.cmd,
                ) {
                Err(e) => Err(e)
                Ok(_) =>
                  match groups.commit(commit, store) {
                    Ok(_) => Ok(b"")
                    Err(e) => Err((@client.ERR_GROUP, e))
                  }
              }
          }
        Err(e) => Err((@client.ERR_BAD_PAYLOAD, e))
      }
    @client.CMD_GROUP_DESCRIBE => {
      let group = @utf8.decode_lossy(frame.payload[0:frame.payload.length()])
      if group.length() == 0 {
        // an empty name lists the groups; the reply is JSON so the
        // CLI can print a table without a second codec
        let all : Array[Json] = []
        for entry in groups.list() {
          let (name, epoch, members, commits) = entry
          if tenant_group_allowed(identity, name) {
            let doc : Map[String, Json] = {}
            doc["name"] = Json::string(name)
            doc["epoch"] = Json::number(epoch.to_double())
            doc["members"] = Json::number(members.to_double())
            doc["commits"] = Json::number(commits.to_double())
            all.push(Json::object(doc))
          }
        }
        let text = Json::array(all).stringify()
        Ok(@utf8.encode(text[0:text.length()]))
      } else {
        match authorize_tenant_group(identity, data_dir, group, frame.cmd) {
          Err(e) => Err(e)
          Ok(_) =>
            match groups.describe(group) {
              Ok(desc) => Ok(@client.encode_group_description(desc))
              Err(e) => Err((@client.ERR_GROUP, e))
            }
        }
      }
    }
    cmd if is_function_set_command(cmd) =>
      match dispatch_function_set(frame, store) {
        Ok(payload) => Ok(payload)
        Err((_code, message)) => Err((@client.ERR_BAD_PAYLOAD, message))
      }
    @client.CMD_CONFIRM =>
      match @client.decode_confirmation(frame.payload) {
        Ok(confirmation) =>
          match
            placement.confirm(
              confirmation.partition.topic,
              confirmation.partition.partition,
              confirmation.candidate,
            ) {
            Ok(_) => Ok(b"")
            Err(e) => Err((@client.ERR_SEQUENCE, e))
          }
        Err(e) => Err((@client.ERR_BAD_PAYLOAD, e))
      }
    @client.CMD_LEADER =>
      match @client.decode_partition_ref(frame.payload) {
        Ok(ref) =>
          Ok(
            @client.encode_partition_view(
              placement.view(ref.topic, ref.partition),
            ),
          )
        Err(e) => Err((@client.ERR_BAD_PAYLOAD, e))
      }
    @client.CMD_TXN_BEGIN =>
      match parse_txn_begin_request(frame.payload) {
        Err(e) => Err(e)
        Ok(req) =>
          match
            txn_begin_owned(
              data_dir,
              req.producer_id,
              req.producer_epoch,
              req.timeout_ms,
              req.owner,
              now_ms(),
              producer_fence,
            ) {
            Ok(record) => Ok(txn_record_reply(record))
            Err(e) => Err(txn_error_reply(e))
          }
      }
    @client.CMD_TXN_ADD_PARTITIONS =>
      match parse_txn_add_partitions_request(frame.payload) {
        Err(e) => Err(e)
        Ok((txn_id, producer_id, producer_epoch, partitions)) =>
          match
            txn_add_partitions(
              data_dir,
              txn_id,
              producer_id,
              producer_epoch,
              partitions,
              now_ms(),
              producer_fence,
            ) {
            Ok(record) => Ok(txn_record_reply(record))
            Err(e) => Err(txn_error_reply(e))
          }
      }
    @client.CMD_TXN_COMMIT =>
      match parse_txn_commit_request(frame.payload) {
        Err(e) => Err(e)
        Ok(req) =>
          if req.group.length() > 0 {
            match
              groups.check_txn_commit_fence(
                store,
                req.group,
                req.member_id,
                req.generation,
                req.offsets,
              ) {
              Err(msg) => Err((@client.ERR_GROUP, msg))
              Ok(_) =>
                match
                  txn_commit_with_offsets(
                    data_dir,
                    req.txn_id,
                    req.producer_id,
                    req.producer_epoch,
                    req.group,
                    req.offsets,
                    now_ms(),
                    producer_fence,
                  ) {
                  Ok(record) => Ok(txn_record_reply(record))
                  Err(e) => Err(txn_error_reply(e))
                }
            }
          } else {
            match
              txn_commit_with_offsets(
                data_dir,
                req.txn_id,
                req.producer_id,
                req.producer_epoch,
                "",
                [],
                now_ms(),
                producer_fence,
              ) {
              Ok(record) => Ok(txn_record_reply(record))
              Err(e) => Err(txn_error_reply(e))
            }
          }
      }
    @client.CMD_TXN_ABORT =>
      match parse_txn_decide_request(frame.payload) {
        Err(e) => Err(e)
        Ok((txn_id, producer_id, producer_epoch)) =>
          match
            txn_abort(
              data_dir,
              txn_id,
              producer_id,
              producer_epoch,
              now_ms(),
              producer_fence,
            ) {
            Ok(record) => Ok(txn_record_reply(record))
            Err(e) => Err(txn_error_reply(e))
          }
      }
    @client.CMD_TXN_STATUS =>
      match parse_txn_status_request(frame.payload) {
        Err(e) => Err(e)
        Ok(txn_id) =>
          match txn_status(data_dir, txn_id, now_ms(), producer_fence) {
            Ok(record) => Ok(txn_record_reply(record))
            Err(e) => Err(txn_error_reply(e))
          }
      }
    @client.CMD_TXN_LIST =>
      match parse_txn_list_request(frame.payload) {
        Err(e) => Err(e)
        Ok(req) =>
          match
            txn_list_owned(
              data_dir,
              req.owner,
              req.state,
              now_ms(),
              producer_fence,
            ) {
            Ok(records) => Ok(txn_list_reply(records))
            Err(e) => Err(txn_error_reply(e))
          }
      }
    @client.CMD_TXN_OFFSET_FETCH =>
      match parse_txn_offsets_fetch_request(frame.payload) {
        Err(e) => Err(e)
        Ok(group) =>
          match
            txn_offsets_for_group(data_dir, group, now_ms(), producer_fence) {
            Ok(offsets) => Ok(txn_offsets_reply(group, offsets))
            Err(e) => Err(txn_error_reply(e))
          }
      }
    @client.CMD_TXN_MARKER | @client.CMD_TXN_LOG_STATE =>
      Err(
        (
          @client.ERR_WRONG_ROLE,
          "transaction markers and partition log state belong to a partition leader (data node); the control plane only decides transactions",
        ),
      )
    @client.CMD_PRODUCE
    | @client.CMD_FETCH
    | @client.CMD_FETCH_READ_COMMITTED
    | @client.CMD_FETCH_PARTITION_READ_COMMITTED =>
      Err(
        (
          @client.ERR_WRONG_ROLE,
          "this is the control plane; produce/fetch belong to a data node",
        ),
      )
    _ => Err((@client.ERR_UNKNOWN_COMMAND, "unknown command \{frame.cmd}"))
  }
  let frame_out = match reply {
    Ok(payload) =>
      @client.Frame::{ cmd: @client.CMD_OK, rid: frame.rid, payload, }
    Err((code, message)) =>
      @client.Frame::{
        cmd: @client.CMD_ERR,
        rid: frame.rid,
        payload: @client.encode_error(code, message),
      }
  }
  (frame_out.cmd, frame_out.payload)
}

// ---------------------------------------------------------------------
// Replication (T22): the leader serves raw frames, followers pull
// them. The reference system replicates follower-pull and so does
// this — a leader that pushed would need per-follower send state and a
// backpressure story, and the milestone's gate is about watermarks,
// not about inventing a second protocol.

///|
/// What a data node knows about the partition it hosts. One instance
/// per process, mutated by the housekeeping tick and read by request
/// handlers — the same pattern as RuleState, and the only shared
/// mutable state in the process (single-threaded by design).
struct PartitionHost {
  data_dir : String
  /// which partition of the topic this host owns (P7): every call the
  /// host makes on the wire names this pair, so the `partition: 0`
  /// literal that used to live in the replication helpers is gone
  partition : Int32
  /// the topic this node was given, or "" when nothing is applied;
  /// mutable because a node learns it from the applied pipeline
  topic : String
  /// the address this node advertises to peers
  address : String
  /// this node's identity
  node_id : String
  /// leader-side progress ledger; only meaningful while leading
  mut ledger : @replica.ProgressLedger?
  /// who leads the partition right now ("" = nobody yet)
  mut leader_addr : String
  /// the addresses that hold the partition (from the control plane)
  mut replicas : Array[String]
  /// set once the follower has reported its first successful pull
  mut caught_up : Bool
  /// the LEO this host last reported to its leader (-1 = never), so an
  /// idle follower does not re-ack a position the leader already knows
  mut last_acked : Int64
  /// whether the *first* replication failure has been reported. A
  /// follower that has never succeeded says why once instead of every
  /// tick — silence here cost a debugging session (P7).
  mut reported_failure : Bool
  /// the replica the control plane is currently offering this
  /// partition to ("" = no election pending); carried in the
  /// assignment so a candidate needs no extra round trip to notice
  mut nominated : String
  /// the oldest offset consumers still need (P9/T50). `None` means no
  /// group is consuming this partition — which is *not* the same as a
  /// group sitting at zero, and retention must not conflate them.
  mut group_floor : Int64?
  /// the committed prefix as the **leader last reported it** (P14). A
  /// leader's floor is its ledger's high watermark; a follower's is
  /// this, so both replicas compact the same prefix and their segments
  /// stay byte-identical. It can lag, and then a follower deletes less —
  /// never more, which is the direction that matters.
  mut committed_from_leader : Int64
  /// The next offset the content probe will compare (errata E1). The
  /// probe walks the prefix one frame per round and wraps at the end, so
  /// every frame is checked within a bounded number of rounds without a
  /// second request per round.
  mut probe_base : Int64
  /// Rounds seen; the probe rides every `VERIFY_EVERY`-th one.
  mut ticks : Int32
  /// the follower's persistent connection to this partition's leader
  /// (P10). Dropped on any error, redialled on the next round; `None`
  /// means "not connected", which is the normal state for a leader.
  /// Named `sync` because `link_auth` below is a different thing: how
  /// this node identifies *itself*, not where it is connected.
  mut sync : SyncLink?
  /// how this node identifies itself to its peers (P12): credential and
  /// transport. Passed in rather than defaulted, so a host that forgot
  /// it cannot reach a leader unauthenticated.
  link_auth : PeerLink
  /// wall-independent deadline (monotonic microseconds) until which this host
  /// may serve writes as leader. 0 = no lease required (standalone data node
  /// with no control plane). Refreshed by every successful control-plane
  /// heartbeat; checked at the write path, not just once per loop tick.
  mut lease_until_us : Int64
  /// Cached identity of this host's last frame (content anchor tail reported
  /// in SYNC_ACK): base offset, record count and frame CRC. Unknown until the
  /// first append/read after start or a truncation; then refreshed from the
  /// log's last segment once.
  mut tail_anchor_known : Bool
  mut tail_base : Int64
  mut tail_records : Int64
  mut tail_crc : UInt32
  /// Cached prefix digest chain over this host's readable log frames, from
  /// `chain_first` up to `chain_upto`. `chain_points` holds (frame end
  /// offset, digest-after-frame) for every frame walked so far. Reset when
  /// the log's first offset moves or the log shrinks; compaction holes make
  /// chain verification unsupported (callers fall back to the tail anchor).
  mut chain_first : Int64
  mut chain_upto : Int64
  mut chain_digest : UInt32
  mut chain_points : Array[(Int64, UInt32)]
  /// Whether the current leader advertised prefix-chain support in its sync
  /// responses. Only then does this follower append the chain tail to its
  /// SYNC_ACK (an older leader rejects unknown trailing bytes after the
  /// anchor).
  mut peer_supports_chain : Bool
  /// Compaction-aware record-level prefix proof cache (wave 2): digests over
  /// the *surviving* records from `survivor_first` up to `survivor_upto`.
  /// `survivor_sealed_sig` signatures the sealed segments: compaction and
  /// retention only rewrite those, so an unchanged signature keeps the cached
  /// prefix valid (appends to the active segment do not move it).
  mut survivor_valid : Bool
  mut survivor_first : Int64
  mut survivor_upto : Int64
  mut survivor_content : UInt32
  mut survivor_offsets : UInt32
  mut survivor_count : Int64
  mut survivor_sealed_sig : UInt32
  /// CMD_SYNC_SURVIVOR capability of the current leader: -1 = not tried yet,
  /// 0 = refused (older leader), 1 = answered a survivor probe.
  mut peer_supports_survivor : Int32
  /// Says the "survivor proof accepted" line once per successful proof run.
  mut survivor_proven : Bool
  /// LEO at which a survivor mismatch was seen beyond the committed prefix.
  /// While the follower still holds exactly this LEO the probe yields its
  /// rounds to the record-level walk, which localizes and repairs the
  /// divergence; once the LEO moves the proof is asked again.
  mut survivor_mismatch_leo : Int64
  /// F4 digest-probe capability of the current leader: 0 = not tried yet,
  /// 1 = answered a digest request, -1 = refused it (older leader). The
  /// record-level probe is the fallback whenever this is not 1.
  mut digest_probe : Int32
  /// After a leader that could not build the chain answered `available:false`,
  /// wait until this tick before asking again; the probe rounds in between
  /// use the record-level walk (one call per tick is still the budget).
  mut digest_next_try : Int32
  /// A binary localization of the last common frame boundary is in progress
  /// (F4). `locate_lo`/`locate_hi` index the boundary list: 0 is the empty
  /// prefix at `locate_first`, i is the end of `chain_points[i-1]`.
  mut locate_active : Bool
  mut locate_first : Int64
  mut locate_lo : Int32
  mut locate_hi : Int32
  mut locate_probes : Int32
  /// True when this replica's own content probe found a divergence inside
  /// the committed prefix: automatic rollback is refused and committed reads
  /// for this partition fail closed until an operator rebuilds the replica.
  mut committed_divergence : Bool
  /// Leader-side list of replica addresses that reported a committed
  /// divergence and have not yet sent a verified-matching ACK. Non-empty means
  /// committed reads on this partition fail closed.
  mut diverged_replicas : Array[String]
}

///|
fn PartitionHost::new(
  data_dir : String,
  node_id : String,
  address : String,
  link_auth : PeerLink,
  topic : String,
  partition : Int32,
) -> PartitionHost {
  PartitionHost::{
    data_dir,
    partition,
    topic,
    address,
    node_id,
    ledger: None,
    leader_addr: "",
    replicas: [],
    caught_up: false,
    last_acked: -1L,
    reported_failure: false,
    nominated: "",
    group_floor: None,
    committed_from_leader: 0L,
    probe_base: 0L,
    ticks: 0,
    sync: None,
    link_auth,
    lease_until_us: 0L,
    tail_anchor_known: false,
    tail_base: 0L,
    tail_records: 0L,
    tail_crc: 0U,
    chain_first: 0L,
    chain_upto: 0L,
    chain_digest: 0U,
    chain_points: [],
    peer_supports_chain: false,
    survivor_valid: false,
    survivor_first: 0L,
    survivor_upto: 0L,
    survivor_content: 0U,
    survivor_offsets: 0U,
    survivor_count: 0L,
    survivor_sealed_sig: 0U,
    peer_supports_survivor: -1,
    survivor_proven: false,
    survivor_mismatch_leo: -1L,
    digest_probe: 0,
    digest_next_try: 0,
    locate_active: false,
    locate_first: 0L,
    locate_lo: 0,
    locate_hi: 0,
    locate_probes: 0,
    committed_divergence: false,
    diverged_replicas: [],
  }
}

///|
/// An address for a log line: "" is a state, not a typo (nobody leads
/// this partition right now).
fn display_addr(address : String) -> String {
  if address.length() == 0 {
    "nobody"
  } else {
    address
  }
}

///|
/// How this host names itself in logs and errors.
fn PartitionHost::label(self : PartitionHost) -> String {
  "\{self.topic}[\{self.partition}]"
}

///|
/// Opens this node's log for the topic it hosts, creating it if
/// needed. Returns None when no topic is applied.
fn PartitionHost::open_log(self : PartitionHost) -> @log.SegmentedLog? {
  if self.topic.length() == 0 {
    return None
  }
  match open_partition_log(self.data_dir, self.topic, self.partition) {
    Ok(log) => Some(log)
    Err(e) => {
      note("warning: cannot open log for \{self.label()}: \{e}")
      None
    }
  }
}

///|
/// This node's log end, 0 when it holds nothing.
fn PartitionHost::leo(self : PartitionHost) -> Int64 {
  match self.open_log() {
    Some(log) => log.high_watermark()
    None => 0L
  }
}

///|
/// Am I the leader right now?
fn PartitionHost::is_leader(self : PartitionHost) -> Bool {
  self.leader_addr.length() > 0 && self.leader_addr == self.address
}

///|
/// The committed prefix this host knows about: the leader's replicated high
/// watermark, or (on a follower) the watermark the leader last reported.
/// Reads the in-memory progress ledger only; no log scan, no clock.
fn PartitionHost::committed_prefix(self : PartitionHost) -> Int64 {
  match self.ledger {
    Some(ledger) => ledger.high_watermark()
    None => self.committed_from_leader
  }
}

///|
/// The leader lease expired: drop local leadership (the ledger is per
/// incarnation and goes with it) and say so once. The control plane still
/// owns placement; a later heartbeat reply naming this node leader re-adopts
/// the partition through the normal `adopt_view` path.
fn PartitionHost::lose_leadership(
  self : PartitionHost,
  lease_ms : Int64,
) -> Unit {
  if !self.is_leader() {
    return
  }
  note(
    "fenced: leadership lease expired for \{self.label()} after \{lease_ms}ms without a control-plane heartbeat; this node refuses writes until a leader is confirmed",
  )
  self.leader_addr = ""
  self.ledger = None
  self.caught_up = false
}

///|
/// Remembers the identity of the last frame in `frames` (the frames just
/// appended by replication) as this host's content anchor. Frames are decoded
/// only far enough to get base/count/CRC; no record copies.
fn PartitionHost::remember_frames_tail(
  self : PartitionHost,
  frames : Bytes,
) -> Unit {
  let reader = @codec.Reader::new(frames)
  let mut last : (Int64, Int64, UInt32)? = None
  while reader.remaining() > 0 {
    let before = reader.position()
    match @protocol.decode_frame(reader) {
      Ok(batch) =>
        if batch.records.length() > 0 {
          // a zero-record transaction marker is not a content anchor (the
          // anchor contract needs records > 0 so base + records == LEO)
          match
            @protocol.frame_identity(
              frames[before:reader.position()].to_owned(),
            ) {
            Ok(identity) => last = Some(identity)
            Err(_) => ()
          }
        }
      Err(_) => break
    }
  }
  match last {
    Some((base, records, crc)) => {
      self.tail_anchor_known = true
      self.tail_base = base
      self.tail_records = records
      self.tail_crc = crc
    }
    None => ()
  }
}

///|
/// Extends the prefix digest chain to at least `target` (`D_k = crc32c(D_{k-1}
/// || frame_k bytes)`, starting at the log's readable first offset). Returns
/// false when the chain cannot be built — a moved first offset resets the
/// cache; a compaction hole (the next frame is not where the chain ended)
/// makes this attempt fail so callers fall back to the tail-frame anchor.
fn PartitionHost::extend_chain(
  self : PartitionHost,
  log : @log.SegmentedLog,
  target : Int64,
) -> Bool {
  let first = log.first_offset()
  if self.chain_first != first || self.chain_upto > log.high_watermark() {
    self.chain_first = first
    self.chain_upto = first
    self.chain_digest = 0U
    self.chain_points = []
  }
  if target <= self.chain_upto {
    return true
  }
  while self.chain_upto < target {
    let window = match
      log.read_raw_bounded(self.chain_upto, 512, @protocol.MAX_BATCH_BYTES) {
      Ok(window) => window
      Err(_) => return false
    }
    if window.record_count == 0 || window.base_offset != self.chain_upto {
      return false
    }
    let reader = @codec.Reader::new(window.bytes)
    let mut digest = self.chain_digest
    let mut upto = self.chain_upto
    let points : Array[(Int64, UInt32)] = []
    while reader.remaining() > 0 {
      let before = reader.position()
      let batch = match @protocol.decode_frame(reader) {
        Ok(batch) => batch
        Err(_) => return false
      }
      let frame = window.bytes[before:reader.position()].to_owned()
      digest = @codec.crc32c_extend(digest, frame)
      let end = batch.base_offset + batch.records.length().to_int64()
      if batch.base_offset != upto {
        return false
      }
      upto = end
      points.push((end, digest))
    }
    if upto == self.chain_upto {
      return false
    }
    for point in points {
      self.chain_points.push(point)
    }
    self.chain_upto = upto
    self.chain_digest = digest
  }
  true
}

///|
/// The chain digest at a frame-end offset, or None when the chain cannot be
/// built up to it (compaction holes / target not a frame boundary). The
/// empty-prefix digest is 0; a non-empty prefix always ends with a frame.
fn PartitionHost::chain_digest_at(
  self : PartitionHost,
  log : @log.SegmentedLog,
  offset : Int64,
) -> UInt32? {
  if !self.extend_chain(log, offset) {
    return None
  }
  if offset == self.chain_first {
    return Some(0U)
  }
  let mut i = self.chain_points.length()
  while i > 0 {
    i -= 1
    let point = self.chain_points[i]
    if point.0 == offset {
      return Some(point.1)
    }
  }
  None
}

///|
/// The signature of this log's sealed segments: compaction and retention only
/// rewrite sealed segments (the active segment is append-only), so a cached
/// record-level prefix stays valid until this signature moves.
fn sealed_segments_signature(log : @log.SegmentedLog) -> UInt32 {
  let summaries = log.segment_summaries()
  let buf = @buffer.Buffer::Buffer()
  for i, summary in summaries {
    if i + 1 == summaries.length() {
      break
    }
    buf.write_int64_be(summary.base)
    buf.write_int64_be(summary.records)
    buf.write_uint_be(summary.bytes.reinterpret_as_uint())
  }
  @codec.crc32c(buf.to_bytes())
}

///|
/// The compaction-aware record-level prefix proof at `target` (the surviving
/// records with offset < target). The cache advances only across whole frames;
/// a target inside a frame is answered without mutating the cache. `None`
/// means the proof cannot be built here: the offset is past this log's end or
/// a read failed. Callers fall back — never read this as a divergence.
fn PartitionHost::survivor_proof_at(
  self : PartitionHost,
  log : @log.SegmentedLog,
  target : Int64,
) -> @client.SurvivorProof? {
  let first = log.first_offset()
  let sig = sealed_segments_signature(log)
  if !(self.survivor_valid &&
    self.survivor_first == first &&
    self.survivor_sealed_sig == sig &&
    target >= self.survivor_upto) {
    self.survivor_valid = true
    self.survivor_first = first
    self.survivor_upto = first
    self.survivor_content = 0U
    self.survivor_offsets = 0U
    self.survivor_count = 0L
    self.survivor_sealed_sig = sig
  }
  let mut content = self.survivor_content
  let mut offsets = self.survivor_offsets
  let mut count = self.survivor_count
  let mut upto = self.survivor_upto
  while upto < target {
    let window = match
      log.read_raw_bounded(upto, 512, @protocol.MAX_BATCH_BYTES) {
      Ok(window) => window
      Err(_) => return None
    }
    if window.record_count == 0 {
      return None
    }
    let reader = @codec.Reader::new(window.bytes)
    let mut progressed = false
    let mut stop = false
    while reader.remaining() > 0 {
      let batch = match @protocol.decode_frame(reader) {
        Ok(batch) => batch
        Err(_) => return None
      }
      if batch.base_offset >= target {
        stop = true
        break
      }
      let frame_end = batch.base_offset + batch.records.length().to_int64()
      if frame_end <= target {
        for i, record in batch.records {
          let (next_content, next_offsets) = @protocol.survivor_digest_step(
            content,
            offsets,
            batch.base_offset + i.to_int64(),
            record,
          )
          content = next_content
          offsets = next_offsets
          count += 1L
        }
        upto = frame_end
        progressed = true
      } else {
        for i, record in batch.records {
          let offset = batch.base_offset + i.to_int64()
          if offset < target {
            let (next_content, next_offsets) = @protocol.survivor_digest_step(
              content, offsets, offset, record,
            )
            content = next_content
            offsets = next_offsets
            count += 1L
          }
        }
        return Some(@client.SurvivorProof::{
          first_offset: self.survivor_first,
          count,
          offsets_digest: offsets,
          content_digest: content,
        })
      }
    }
    if stop {
      break
    }
    if !progressed {
      return None
    }
  }
  self.survivor_upto = upto
  self.survivor_content = content
  self.survivor_offsets = offsets
  self.survivor_count = count
  Some(@client.SurvivorProof::{
    first_offset: self.survivor_first,
    count,
    offsets_digest: offsets,
    content_digest: content,
  })
}

///|
/// Fills the content-anchor cache from the log's last frame when unknown
/// (process start, or after a truncation changed the tail). Reads only the
/// last segment.
fn PartitionHost::ensure_tail_anchor(
  self : PartitionHost,
  log : @log.SegmentedLog,
) -> Unit {
  if self.tail_anchor_known {
    return
  }
  match log.tail_anchor() {
    Ok(Some((base, records, crc))) => {
      self.tail_anchor_known = true
      self.tail_base = base
      self.tail_records = records
      self.tail_crc = crc
    }
    Ok(None) => ()
    Err(_) => ()
  }
}

///|
/// Whether two replica address lists hold the same members (order-insensitive).
fn same_addresses(a : Array[String], b : Array[String]) -> Bool {
  if a.length() != b.length() {
    return false
  }
  for x in a {
    if !b.contains(x) {
      return false
    }
  }
  for y in b {
    if !a.contains(y) {
      return false
    }
  }
  true
}

///|
/// Adopts the control plane's view of the partition. Becoming leader
/// seeds the progress ledger with every replica at its last known
/// progress (zero for a replica that has never reported) — which is
/// what keeps the high watermark honest: it cannot advance until the
/// replicas actually confirm, so a dead follower stalls it.
fn PartitionHost::adopt_view(
  self : PartitionHost,
  view : @client.PartitionView,
) -> Unit {
  let was_leader = self.is_leader()
  let old_leader = self.leader_addr
  let old_replicas = self.replicas.copy()
  let leader_changed = old_leader != view.leader
  // A new leader has no progress from this node yet, and a learner that is
  // promoted into the voting set becomes a new replica for a leader that was
  // ignoring its ACKs. Re-ack even when the LEO did not move, or the new
  // leader keeps this node at 0 and the high watermark stalls until the next
  // write (observed when a retiring leader handed ev to c while c's follower
  // slot moved from b to the learner d in the same window).
  let became_replica = !old_replicas.contains(self.address) &&
    view.replicas.contains(self.address)
  if leader_changed || became_replica {
    self.last_acked = -1L
  }
  self.leader_addr = view.leader
  if old_leader != view.leader {
    // A different peer may be a different generation: retry the digest
    // capability and abandon any localization that indexed the old chain.
    self.digest_probe = 0
    self.digest_next_try = 0
    self.locate_active = false
    // A different peer may not speak the survivor proof at all. Forget the
    // old leader's capability before the next ACK, so a new follower never
    // appends a section an older leader's strict decoder would refuse.
    self.peer_supports_survivor = -1
    self.survivor_mismatch_leo = -1L
    self.survivor_proven = false
  }
  self.replicas = view.replicas
  self.nominated = view.nominated
  if self.is_leader() {
    if !was_leader || self.ledger is None {
      let progress : Array[@replica.ReplicaProgress] = []
      // carry over anything already known about replicas
      let known = self.ledger
      for address in view.replicas {
        let leo = if address == self.address {
          self.leo()
        } else {
          match known {
            Some(ledger) =>
              match ledger.leo_of(address) {
                Some(leo) => leo
                None => 0L
              }
            None => 0L
          }
        }
        progress.push(@replica.ReplicaProgress::{ spu: address, leo, })
      }
      match @replica.ProgressLedger::new(self.address, progress) {
        Ok(ledger) => {
          self.ledger = Some(ledger)
          if !was_leader {
            self.caught_up = true
            note(
              "partition \{self.label()} is led by this node (\{self.address}), replica set \{view.replicas.length()}",
            )
          }
        }
        Err(e) => note("warning: cannot track replica progress: \{e}")
      }
    } else if !same_addresses(old_replicas, view.replicas) {
      // The replica set changed while this node stays leader (controlled
      // follower migration). Survivors keep their known LEOs; a newly added
      // replica was a learner the control plane promoted only after it
      // reported the leader's LEO, so seeding it at the old high watermark is
      // truthful and keeps the high watermark from moving back.
      let old_hw = match self.ledger {
        Some(ledger) => ledger.high_watermark()
        None => 0L
      }
      let progress : Array[@replica.ReplicaProgress] = []
      for address in view.replicas {
        let leo = if address == self.address {
          self.leo()
        } else {
          match self.ledger {
            Some(ledger) =>
              match ledger.leo_of(address) {
                Some(leo) => leo
                None => old_hw
              }
            None => old_hw
          }
        }
        progress.push(@replica.ReplicaProgress::{ spu: address, leo, })
      }
      match @replica.ProgressLedger::new(self.address, progress) {
        Ok(ledger) => self.ledger = Some(ledger)
        Err(e) => note("warning: cannot track replica progress: \{e}")
      }
    }
  } else if was_leader {
    if view.leader.length() > 0 {
      note(
        "stepped down: \{view.leader} leads \{self.label()} now, this node follows",
      )
    } else {
      note(
        "stepped down: \{self.label()} has no leader now (planned drain or leader loss), this node waits",
      )
    }
    self.ledger = None
    self.caught_up = false
  }
}

///|
/// Folds this node's own log end into the progress ledger. The
/// leader's LEO is not something anyone reports to it — it is a fact
/// about its own log — so it must be read back out of the log before
/// any watermark arithmetic happens. Skipping this makes a leader
/// advertise "leo 0" while holding data, and every follower then
/// concludes there is nothing to fetch.
fn PartitionHost::sync_leader_leo(self : PartitionHost) -> Unit {
  if !self.is_leader() {
    return
  }
  let leo = self.leo()
  match self.ledger {
    Some(ledger) =>
      match ledger.advance_leader(leo) {
        Ok(_) => ()
        Err(e) => note("warning: progress ledger: \{e}")
      }
    None => ()
  }
}

///|
/// F4: one prefix-digest probe. An equal digest at this follower's LEO proves
/// the whole readable prefix identical in one call. Unequal starts a binary
/// search over this follower's frame grid for the last common boundary (each
/// probe is one `CMD_SYNC_DIGEST`). A frame-byte chain only builds while the
/// frames are contiguous: a compaction that actually deleted records leaves
/// offset holes, both sides then fail to build the chain and this probe
/// declines — it must never call a legitimate compaction difference a
/// divergence. Returns 1 when this tick was spent (a request was sent or the
/// link was dropped), 0 when no call was made (the caller may walk a frame).
fn PartitionHost::probe_digest(
  self : PartitionHost,
  pump : () -> Unit,
  link : SyncLink,
  log : @log.SegmentedLog,
  my_leo : Int64,
) -> Int32 {
  let first = log.first_offset()
  let local = match self.chain_digest_at(log, my_leo) {
    Some(digest) => digest
    None => return 0
  }
  let response = match
    sync_digest(pump, link, self.topic, self.partition, first, my_leo) {
    Ok(response) => response
    Err(e) => {
      if e.starts_with("rejected (code ") {
        // An older leader's closed permission table / dispatcher refuses an
        // unknown command. Remember it; the record-level probe takes over.
        self.digest_probe = -1
        note(
          "prefix digest probe unavailable at \{self.leader_addr} (\{e}); \{self.label()} falls back to the record-level probe",
        )
        return 1
      }
      link.close()
      self.sync = None
      return 1
    }
  }
  if !response.available {
    // The leader cannot build the same chain (compaction, a different first
    // offset, or our LEO is past its end). Keep the capability, but skip one
    // probe round so the record-level walk still runs.
    self.digest_next_try = self.ticks + 2 * VERIFY_EVERY
    return 1
  }
  self.digest_probe = 1
  if response.digest == local {
    return 1
  }
  if self.chain_points.length() == 0 {
    return 1
  }
  self.locate_active = true
  self.locate_first = self.chain_first
  self.locate_lo = 0
  self.locate_hi = self.chain_points.length()
  self.locate_probes = 0
  return 1
}

///|
/// Compaction-aware record-level probe (wave 2): ask the leader for its
/// survivor proof at this follower's LEO and compare. When both logs kept the
/// same surviving records at the same offsets the whole readable prefix is
/// proven in one call even after compaction removed records (a frame-byte
/// chain cannot build across holes). A legitimate difference in what each side
/// has compacted is "not comparable" and falls back to the record probe; equal
/// sets with different content are a real divergence: inside the committed
/// prefix it fails closed (G5), otherwise the record probe still localizes it.
fn PartitionHost::probe_survivor(
  self : PartitionHost,
  pump : () -> Unit,
  link : SyncLink,
  log : @log.SegmentedLog,
  my_leo : Int64,
) -> Int32 {
  if self.peer_supports_survivor == 0 || my_leo == self.survivor_mismatch_leo {
    // The record-level walk owns the probe rounds while this LEO is known to
    // differ; a moved LEO asks the proof again.
    return 0
  }
  let local = match self.survivor_proof_at(log, my_leo) {
    Some(proof) => proof
    None => return 0
  }
  let response = match
    sync_survivor(pump, link, self.topic, self.partition, my_leo) {
    Ok(response) => response
    Err(e) => {
      if e.starts_with("rejected (code ") {
        self.peer_supports_survivor = 0
        note(
          "survivor proof probe unavailable at \{self.leader_addr} (\{e}); \{self.label()} falls back to the record-level probe",
        )
        return 1
      }
      link.close()
      self.sync = None
      return 1
    }
  }
  self.peer_supports_survivor = 1
  if !response.available {
    return 1
  }
  match @client.compare_survivor_proofs(local, response.proof) {
    Proven => {
      self.survivor_mismatch_leo = -1L
      if !self.survivor_proven {
        self.survivor_proven = true
        note(
          "survivor proof accepted for \{self.label()} at leo \{my_leo}: the surviving record set matches the leader across compaction",
        )
      }
    }
    NotComparable => {
      // Legitimate: the two logs compacted different record sets. The
      // frame-level/record-level probes remain the fallback; never divergence.
      self.survivor_mismatch_leo = -1L
      self.survivor_proven = false
    }
    Diverged => {
      self.survivor_proven = false
      if my_leo <= self.committed_from_leader {
        self.committed_divergence = true
        self.last_acked = -1L
        note(
          "committed divergence: \{self.label()} surviving records differ from the leader below the committed prefix (hw \{self.committed_from_leader}); refusing automatic rollback and committed reads until operator recovery",
        )
        self.send_ack(pump, link, log)
      } else {
        self.survivor_mismatch_leo = my_leo
        note(
          "survivor proof mismatch: \{self.label()} surviving records differ from the leader at leo \{my_leo} beyond the committed prefix; the record-level probe localizes it",
        )
      }
    }
  }
  1
}

///|
/// F4: one step of the binary localization. Boundary 0 is `locate_first`
/// (the empty prefix); boundary i is the end of `chain_points[i-1]`. `lo` is
/// known common, `hi` known divergent; converge to `hi - lo == 1`, whose
/// lower boundary is the last common frame boundary. One request per tick.
fn PartitionHost::locate_step(
  self : PartitionHost,
  pump : () -> Unit,
  link : SyncLink,
  log : @log.SegmentedLog,
) -> Unit {
  if !self.locate_active {
    return
  }
  // A compaction/retention that moved the readable start invalidates the
  // frame grid this search indexes. Abandon; the next probe round walks.
  if self.chain_first != self.locate_first ||
    self.locate_lo < 0 ||
    self.locate_hi > self.chain_points.length() ||
    self.locate_lo >= self.locate_hi {
    self.locate_active = false
    return
  }
  if self.locate_hi - self.locate_lo == 1 {
    let base = if self.locate_lo == 0 {
      self.locate_first
    } else {
      self.chain_points[self.locate_lo - 1].0
    }
    let probes = self.locate_probes
    let before = log.high_watermark()
    self.locate_active = false
    if base < self.committed_from_leader {
      // G5, now with the exact first divergent frame base: do not silently
      // repair inside the announced committed prefix.
      self.committed_divergence = true
      self.last_acked = -1L
      note(
        "committed divergence: \{self.label()} holds different records at offset \{base} inside the committed prefix (hw \{self.committed_from_leader}); refusing automatic rollback and committed reads until operator recovery (prefix digest localization, \{probes} probe(s))",
      )
      self.send_ack(pump, link, log)
      return
    }
    note(
      "divergent prefix: \{self.label()} holds different records at offset \{base} than the leader (same length, different bytes)",
    )
    match log.truncate_to_boundary(base) {
      Ok(report) => {
        self.caught_up = false
        self.last_acked = -1L
        self.probe_base = base
        self.tail_anchor_known = false
        self.chain_first = 0L
        self.chain_upto = 0L
        self.chain_digest = 0U
        self.chain_points = []
        self.survivor_valid = false
        note(
          "divergent prefix: rolled back \{self.label()} from \{before} to \{base} (dropped \{report.dropped_records} records, \{report.dropped_bytes} bytes; first mismatch at frame base \{base}; prefix digest localization, \{probes} probe(s))",
        )
      }
      Err(e) => note("warning: cannot roll back a divergent prefix: \{e}")
    }
    return
  }
  let mid = (self.locate_lo + self.locate_hi) / 2
  let point = self.chain_points[mid - 1]
  let response = match
    sync_digest(
      pump,
      link,
      self.topic,
      self.partition,
      self.locate_first,
      point.0,
    ) {
    Ok(response) => response
    Err(e) => {
      self.locate_active = false
      if e.starts_with("rejected (code ") {
        self.digest_probe = -1
        return
      }
      link.close()
      self.sync = None
      return
    }
  }
  if !response.available {
    // The grid stopped being comparable; give up on the shortcut and let the
    // record-level probe answer next time.
    self.digest_probe = -1
    self.locate_active = false
    return
  }
  self.locate_probes = self.locate_probes + 1
  if response.digest == point.1 {
    self.locate_lo = mid
  } else {
    self.locate_hi = mid
  }
}

///|
/// The content probe (errata E1): compare the records at one offset of
/// this replica's prefix with the leader's records at the same offsets.
///
/// Equal LEOs say nothing about content, so a replica whose tail was
/// written by a different leader looks "caught up" while holding other
/// bytes at the same offsets — and the watermark counts those bytes as
/// committed. The probe walks the prefix (one frame per round, wrapping at
/// the end) and compares *records by offset*, not frame bytes: compaction
/// re-frames each replica independently, so equal bytes are not the
/// invariant — equal records at equal offsets are. Compaction only deletes
/// records it has superseded, so a leader-side hole is stepped over rather
/// than reported: the probe never calls a legitimate compaction
/// difference a divergence.
fn PartitionHost::verify_prefix_once(
  self : PartitionHost,
  pump : () -> Unit,
  link : SyncLink,
  log : @log.SegmentedLog,
  my_leo : Int64,
) -> Unit {
  if self.committed_divergence {
    return
  }
  if self.probe_base < log.first_offset() || self.probe_base >= my_leo {
    self.probe_base = log.first_offset()
  }
  let mine = match
    log.read_raw_bounded(self.probe_base, 1, @protocol.MAX_BATCH_BYTES) {
    Ok(window) => window
    Err(_) => {
      // the cursor fell into a hole (compaction or retention): restart
      // the walk at the readable beginning
      self.probe_base = log.first_offset()
      return
    }
  }
  if mine.record_count == 0 {
    self.probe_base = log.first_offset()
    return
  }
  let base = mine.base_offset
  // ask for enough records to cover our whole frame; one frame per round
  let theirs = match
    sync_fetch(pump, link, self.topic, self.partition, base, mine.record_count) {
    Ok(window) => window
    Err(_) => {
      // a probe that cannot be answered is not evidence of divergence:
      // drop the link (the replication discipline) and let the next round
      // redial and resume pulling
      link.close()
      self.sync = None
      return
    }
  }
  // advance to the next boundary of *our* log: the cursor must always sit
  // on a frame base, or the next probe would be refused
  self.probe_base = base + mine.record_count.to_int64()
  let my_frame = match @protocol.decode_frame(@codec.Reader::new(mine.bytes)) {
    Ok(batch) => batch
    Err(_) => return
  }
  // the leader's reply may span several frames; collect (offset, record)
  // pairs so a hole or a different frame grid cannot misalign the compare
  let their_pairs : Array[(Int64, @protocol.Record)] = []
  let reader = @codec.Reader::new(theirs.frames)
  while reader.remaining() > 0 {
    match @protocol.decode_frame(reader) {
      Ok(batch) =>
        for i, record in batch.records {
          their_pairs.push((batch.base_offset + i.to_int64(), record))
        }
      Err(_) => break
    }
  }
  // compare only offsets both sides hold: an offset the leader compacted
  // away is a legitimate difference, not a divergence
  let mut mismatch = false
  for i, my_record in my_frame.records {
    let offset = my_frame.base_offset + i.to_int64()
    for entry in their_pairs {
      if entry.0 == offset {
        if entry.1 != my_record {
          mismatch = true
        }
        break
      }
    }
    if mismatch {
      break
    }
  }
  if !mismatch {
    return
  }
  if base < self.committed_from_leader {
    // G5: divergence inside the committed prefix is not silently repaired.
    // Consumers may already have read this range as committed; fail closed
    // and let an operator rebuild the replica from a verified source.
    self.committed_divergence = true
    self.last_acked = -1L
    note(
      "committed divergence: \{self.label()} holds different records at offset \{base} inside the committed prefix (hw \{self.committed_from_leader}); refusing automatic rollback and committed reads until operator recovery",
    )
    // Report the flag now: this probe round already holds the sync link, and
    // the leader must fail committed reads closed even before the next tick.
    self.send_ack(pump, link, log)
    return
  }
  note(
    "divergent prefix: \{self.label()} holds different records at offset \{base} than the leader (same length, different bytes)",
  )
  match log.truncate_to_boundary(base) {
    Ok(report) => {
      // the next ack must be sent even if the number is unchanged, and the
      // data path must resume from the rolled-back end
      self.caught_up = false
      self.last_acked = -1L
      self.probe_base = base
      self.tail_anchor_known = false
      self.chain_first = 0L
      self.chain_upto = 0L
      self.chain_digest = 0U
      self.chain_points = []
      self.survivor_valid = false
      note(
        "divergent prefix: rolled back \{self.label()} from \{my_leo} to \{base} (dropped \{report.dropped_records} records, \{report.dropped_bytes} bytes; first mismatch at frame base \{base})",
      )
    }
    Err(e) => note("warning: cannot roll back a divergent prefix: \{e}")
  }
}

///|
/// One follower tick: make this node's log match the leader's.
///
/// The order matters. The follower asks the leader where its log
/// ends *first*, because that answer is the only authority for a
/// rejoin — and because a request phrased as "send me bytes from
/// offset N" cannot be answered at all when N is past the leader's
/// end, which is exactly the divergent case.
///
/// The rejoin rule is the project's own (the reference has no epoch
/// to compare tails with): **the leader's LEO wins**. A local tail
/// past it was never replicated, so it is cut — and the cut is
/// reported, never silent.
fn PartitionHost::replicate_once(
  self : PartitionHost,
  pump : () -> Unit,
) -> Unit {
  if self.is_leader() ||
    self.leader_addr.length() == 0 ||
    self.topic.length() == 0 {
    return
  }
  let log = match self.open_log() {
    Some(log) => log
    None => return
  }
  let my_leo = log.high_watermark()
  // The link is dialled once and reused: the handshake is the part
  // worth paying once, and with per-partition fan-out the connection
  // churn was the largest remaining per-tick cost (decision 30's
  // follow-up). A dropped link is redialled next round.
  if self.sync is None {
    self.sync = match
      SyncLink::connect(self.leader_addr, self.link_auth, pump) {
      Ok(link) => {
        note(
          "sync link to \{self.leader_addr} for \{self.label()} open (\{link.opens} dial(s) this incarnation)",
        )
        Some(link)
      }
      Err(e) => {
        if self.caught_up || !self.reported_failure {
          self.caught_up = false
          self.reported_failure = true
          note(
            "warning: replication from \{self.leader_addr} interrupted: \{e}",
          )
        }
        return
      }
    }
  }
  let link = match self.sync {
    Some(link) => link
    None => return
  }
  if self.committed_divergence {
    // G5 fail-closed: report the flag (with the last anchor/chain) to the
    // leader and do not pull or repair anything automatically.
    self.send_ack(pump, link, log)
    return
  }
  // **One request per tick per partition still holds** (P7): every
  // `VERIFY_EVERY`-th round the probe below *replaces* the pull instead
  // of adding to it. Comparing LEOs cannot see a replica that is the
  // same length but holds different bytes (errata E1); the probe is what
  // can, so it is the one place allowed to spend the round on content.
  self.ticks = self.ticks + 1
  if self.locate_active {
    // F4 localization: one digest probe per tick, no pull in between, until
    // the last common frame boundary is found (or the grid is invalidated).
    self.locate_step(pump, link, log)
    return
  }
  if my_leo > 0L && self.ticks % VERIFY_EVERY == 0 {
    let chain_probe_spent = if self.digest_probe >= 0 &&
      self.peer_supports_chain &&
      self.ticks >= self.digest_next_try {
      self.probe_digest(pump, link, log, my_leo) != 0
    } else {
      false
    }
    if chain_probe_spent {
      return
    }
    if self.probe_survivor(pump, link, log, my_leo) != 0 {
      return
    }
    self.verify_prefix_once(pump, link, log, my_leo)
    return
  }
  // **One** request per tick per partition (P7): the pull *is* the
  // probe. Asking "where does your log end?" first cost an extra call
  // per partition, and with every node leading some partitions and
  // following others, the fan-out of those calls is what made three
  // nodes deafen each other. The reply to a pull already carries the
  // leader's end and high watermark, so it answers everything the
  // separate question did — including whether this replica has
  // diverged.
  let window = match
    sync_fetch(
      pump,
      link,
      self.topic,
      self.partition,
      my_leo,
      REPLICATION_BATCH,
    ) {
    Ok(window) => window
    Err(e) => {
      link.close()
      self.sync = None
      if self.caught_up || !self.reported_failure {
        self.caught_up = false
        self.reported_failure = true
        note(
          "warning: replication from \{self.leader_addr} interrupted: \{e} (the sync link was dropped; the next round dials again)",
        )
      }
      return
    }
  }
  self.peer_supports_chain = window.supports_chain
  // the leader's answer also carries the committed prefix (P14): a
  // compaction on this replica must delete no more than the leader
  // did, and the way to guarantee that is to use the leader's number
  if window.high_watermark > self.committed_from_leader {
    self.committed_from_leader = window.high_watermark
  }
  if window.log_end_offset < my_leo {
    // the leader's end is the authority: a local tail past it was never
    // replicated, so it is cut — and the cut is reported, never silent
    // the boundary form: the leader's end may land inside one of this
    // log's frames, and a partial batch is not a thing this log stores
    match log.truncate_to_boundary(window.log_end_offset) {
      Ok(report) => {
        // the leader's view of this replica just changed: the next ack
        // must be sent even if the number is unchanged
        self.last_acked = -1L
        self.tail_anchor_known = false
        self.chain_first = 0L
        self.chain_upto = 0L
        self.chain_digest = 0U
        self.chain_points = []
        self.survivor_valid = false
        note(
          "divergent tail: truncated \{self.label()} from \{my_leo} to \{window.log_end_offset} (dropped \{report.dropped_records} records, \{report.dropped_bytes} bytes)",
        )
      }
      Err(e) => {
        note("warning: cannot truncate divergent tail: \{e}")
        return
      }
    }
  } else if window.frames.length() > 0 {
    // A window may carry data frames, zero-record transaction markers, or
    // both. Markers do not advance offsets, so a follower at the leader's LEO
    // still has to receive marker-only windows; append_replicated_window
    // appends data byte-identically and applies markers idempotently.
    if window.base_offset > my_leo {
      // the leader's log was compacted below this replica's end: the
      // frames in between were deleted and exist nowhere any more, so
      // the replica adopts the hole rather than stalling — and says so,
      // because a silent gap in a replicated log is exactly the kind of
      // thing that should never be discovered later
      match log.skip_to(window.base_offset) {
        Ok(skipped) =>
          note(
            "replication \{self.label()}: adopted a compacted hole of \{skipped} offset(s) (\{my_leo} -> \{window.base_offset})",
          )
        Err(e) => {
          note("warning: cannot adopt a compacted hole: \{e}")
          return
        }
      }
    } else if window.base_offset != my_leo {
      note(
        "warning: leader offered \{self.label()} from \{window.base_offset} but this node ends at \{my_leo}; refusing to guess",
      )
      return
    }
    match log.append_replicated_window(window.frames, window.record_count) {
      Ok(_) => self.remember_frames_tail(window.frames)
      Err(e) => {
        note("warning: cannot apply replicated frames: \{e}")
        return
      }
    }
  }
  self.send_ack(pump, link, log)
}

///|
fn PartitionHost::send_ack(
  self : PartitionHost,
  pump : () -> Unit,
  link : SyncLink,
  log : @log.SegmentedLog,
) -> Unit {
  // tell the leader how far this node has durably stored — but only
  // when that is news. Re-acking the same LEO every tick was a second
  // call per partition per tick for nothing.
  let acked = log.high_watermark()
  if acked == self.last_acked {
    return
  }
  self.ensure_tail_anchor(log)
  let has_anchor = acked > 0L &&
    self.tail_anchor_known &&
    self.tail_base + self.tail_records == acked
  let chain_at_acked = match self.chain_digest_at(log, acked) {
    Some(digest) => Some(digest)
    None => None
  }
  let has_chain = has_anchor &&
    self.peer_supports_chain &&
    chain_at_acked is Some(_)
  let chain_digest_value = match chain_at_acked {
    Some(digest) => digest
    None => 0U
  }
  // Wave 2: when the leader answered a survivor probe, carry the record-level
  // prefix proof too. It survives compaction holes the frame-byte chain cannot
  // cross; the leader compares it before counting this LEO.
  let survivor_proof = if has_anchor && self.peer_supports_survivor == 1 {
    self.survivor_proof_at(log, acked)
  } else {
    None
  }
  let has_survivor = survivor_proof is Some(_)
  let survivor = match survivor_proof {
    Some(proof) => proof
    None => @client.survivor_proof_empty()
  }
  match
    sync_ack(
      pump,
      link,
      self.topic,
      self.partition,
      self.address,
      acked,
      has_anchor,
      self.tail_base,
      self.tail_records,
      self.tail_crc,
      has_chain,
      self.chain_first,
      chain_digest_value,
      self.committed_divergence,
      has_survivor,
      survivor,
    ) {
    Ok(_) => {
      self.last_acked = acked
      self.reported_failure = false
      if !self.caught_up {
        self.caught_up = true
        note(
          "replicating \{self.label()} from \{self.leader_addr}; caught up to \{acked}",
        )
      }
    }
    Err(e) => {
      link.close()
      self.sync = None
      if self.caught_up {
        self.caught_up = false
        note(
          "warning: ack to \{self.leader_addr} failed: \{e} (the sync link was dropped)",
        )
      }
    }
  }
}

///|
/// How many records one replication round pulls. Bounded so a node
/// stays responsive (serving requests between rounds) and so a
/// freshly started follower does not try to swallow a whole log in
/// one gulp.
const REPLICATION_BATCH : Int32 = 512

///|
/// How many bytes one replication round may carry. The record bound
/// above keeps a round small in *work*; this keeps it small in
/// *bytes*, because a reply is one frame written by a tick-driven
/// loop: the leader writes what the socket accepts, then waits for the
/// next poll, so a 16 MiB reply needs dozens of rounds — longer than
/// the 2s peer deadline, which is how a follower ends up timing out on
/// every round and never catching up (P15 measured it: hw stuck at 0
/// with a 12 MiB batch and a batch-sized window).
///
/// One MiB is ~0.2s of writing at that cadence: comfortably inside the
/// deadline, and still 20 MB/s per partition per tick.
const REPLICATION_WINDOW_BYTES : Int32 = 1048576

///|
/// How often a follower spends a round on the content probe instead of a
/// data pull (errata E1). One frame is compared per probe and the cursor
/// wraps, so a quiet partition costs one frame read every N rounds and a
/// busy one loses one N-th of its pull opportunities.
const VERIFY_EVERY : Int32 = 8

///|
/// Asks the leader for raw frames from `from`.
fn sync_fetch(
  pump : () -> Unit,
  link : SyncLink,
  topic : String,
  partition : Int32,
  from : Int64,
  max_records : Int32,
) -> Result[@client.SyncResponse, String] {
  let request = @client.SyncRequest::{
    partition: @client.PartitionRef::{ topic, partition, },
    from,
    max_records,
    supports_chain: true,
  }
  let payload = match
    link.call(
      pump,
      @client.CMD_SYNC_FETCH,
      @client.encode_sync_request(request),
      PEER_CALL_TIMEOUT_MS,
    ) {
    Ok(payload) => payload
    Err(e) => return Err(e)
  }
  @client.decode_sync_response(payload)
}

///|
/// F4: asks the leader for its prefix digest chain at one frame-end offset.
/// It rides the same sync link (and the same one-call-per-tick budget) as the
/// pull; an older leader refuses the unknown command and the caller falls
/// back to the record-level probe.
fn sync_digest(
  pump : () -> Unit,
  link : SyncLink,
  topic : String,
  partition : Int32,
  first_offset : Int64,
  offset : Int64,
) -> Result[@client.SyncDigestResponse, String] {
  let payload = match
    link.call(
      pump,
      @client.CMD_SYNC_DIGEST,
      @client.encode_sync_digest_request(
        @client.PartitionRef::{ topic, partition, },
        first_offset,
        offset,
      ),
      PEER_CALL_TIMEOUT_MS,
    ) {
    Ok(payload) => payload
    Err(e) => return Err(e)
  }
  @client.decode_sync_digest_response(payload)
}

///|
/// Wave 2: asks the leader for its compaction-aware record-level prefix proof
/// at one offset. Rides the sync link and the same one-call-per-tick budget as
/// the pull; an older leader refuses the unknown command and the caller falls
/// back to the frame/record probes.
fn sync_survivor(
  pump : () -> Unit,
  link : SyncLink,
  topic : String,
  partition : Int32,
  offset : Int64,
) -> Result[@client.SyncSurvivorResponse, String] {
  let payload = match
    link.call(
      pump,
      @client.CMD_SYNC_SURVIVOR,
      @client.encode_sync_survivor_request(
        @client.PartitionRef::{ topic, partition, },
        offset,
      ),
      PEER_CALL_TIMEOUT_MS,
    ) {
    Ok(payload) => payload
    Err(e) => return Err(e)
  }
  @client.decode_sync_survivor_response(payload)
}

///|
/// Reports this node's log end to its leader and returns the leader's
/// watermarks.
fn sync_ack(
  pump : () -> Unit,
  link : SyncLink,
  topic : String,
  partition : Int32,
  from : String,
  leo : Int64,
  has_anchor : Bool,
  anchor_base : Int64,
  anchor_records : Int64,
  anchor_crc : UInt32,
  has_chain : Bool,
  chain_first_offset : Int64,
  chain_digest : UInt32,
  committed_divergence : Bool,
  has_survivor : Bool,
  survivor : @client.SurvivorProof,
) -> Result[(Int64, Int64), String] {
  let ack = @client.SyncAck::{
    partition: @client.PartitionRef::{ topic, partition, },
    from,
    leo,
    has_anchor,
    anchor_base,
    anchor_records,
    anchor_crc,
    has_chain,
    chain_first_offset,
    chain_digest,
    committed_divergence,
    has_survivor,
    survivor,
  }
  let payload = match
    link.call(
      pump,
      @client.CMD_SYNC_ACK,
      @client.encode_sync_ack(ack),
      PEER_CALL_TIMEOUT_MS,
    ) {
    Ok(payload) => payload
    Err(e) => return Err(e)
  }
  @client.decode_offset_info(payload)
}

///|
/// Asks the control plane who leads a partition. Placement otherwise
/// arrives with the heartbeat reply; this is the *on-demand* path a
/// request handler uses when it meets a partition it has not heard
/// about yet — the window between "the control plane placed it" and
/// "the next heartbeat told this node".
fn ask_leader(
  sc_addr : String,
  topic : String,
  partition : Int32,
  link : PeerLink,
) -> Result[@client.PartitionView, String] {
  let ref = @client.PartitionRef::{ topic, partition, }
  let payload = match
    control_call_secure(
      sc_addr,
      @client.CMD_LEADER,
      @client.encode_partition_ref(ref),
      link,
    ) {
    Ok(payload) => payload
    Err(e) => return Err(e)
  }
  @client.decode_partition_view(payload)
}

///|
/// Leader-side: apply a follower's report and answer with the
/// watermarks that result. The ledger is where HW = min(LEO) lives
/// (core/replica); this function only moves the numbers.
fn PartitionHost::observe_follower(
  self : PartitionHost,
  ref : @client.PartitionRef,
  address : String,
  leo : Int64,
  has_anchor : Bool,
  anchor_base : Int64,
  anchor_records : Int64,
  anchor_crc : UInt32,
  has_chain : Bool,
  chain_first_offset : Int64,
  chain_digest : UInt32,
  committed_divergence : Bool,
  has_survivor : Bool,
  survivor : @client.SurvivorProof,
) -> Result[(Int64, Int64), String] {
  if self.topic != ref.topic || self.partition != ref.partition {
    return Err(
      "this node hosts \{self.label()}, not \{ref.topic}[\{ref.partition}]",
    )
  }
  let ledger = match self.ledger {
    Some(ledger) => ledger
    None => return Err("this node is not tracking progress for \{self.label()}")
  }
  if committed_divergence {
    let current = ledger.offset_info()
    if !self.diverged_replicas.contains(address) {
      self.diverged_replicas.push(address)
    }
    note(
      "committed divergence reported by \{self.label()} replica \{address}; committed reads fail closed until a verified recovery",
    )
    return Ok((current.high_watermark, current.log_end_offset))
  }
  if has_anchor {
    let current = ledger.offset_info()
    // A content anchor is evidence only if it covers exactly the reported
    // LEO and the leader's own frame at that base is the same frame. A
    // mismatch means this replica's tail was produced by someone else (or it
    // holds a forked prefix): do not let its number advance the watermark.
    let well_formed = anchor_base >= 0L &&
      anchor_records > 0L &&
      anchor_base + anchor_records == leo &&
      anchor_records <= 2147483647L
    if !well_formed {
      note(
        "content anchor rejected for \{self.label()} replica \{address}: anchor (base \{anchor_base}, records \{anchor_records}) does not cover leo \{leo}",
      )
      return Ok((current.high_watermark, current.log_end_offset))
    }
    let log = self.open_log()
    let verified = match log {
      None => false
      Some(log) =>
        match
          log.read_raw_bounded(
            anchor_base,
            anchor_records.to_int(),
            @protocol.MAX_BATCH_BYTES,
          ) {
          Err(_) => false
          Ok(window) =>
            match @protocol.frame_identity(window.bytes) {
              Err(_) => false
              Ok((base, records, crc)) =>
                base == anchor_base &&
                records == anchor_records &&
                crc == anchor_crc
            }
        }
    }
    if !verified {
      note(
        "content anchor mismatch for \{self.label()} replica \{address}: leo \{leo} frame (base \{anchor_base}, records \{anchor_records}, crc \{anchor_crc}) is not this leader's frame; not counted toward the high watermark",
      )
      return Ok((current.high_watermark, current.log_end_offset))
    }
    // A matching tail frame is not proof that the whole prefix is the same:
    // an earlier frame can differ while the last one is identical. When the
    // sender also supplied its prefix chain digest and the leader can build
    // its own over the same starting offset, compare those chains too. A
    // leader that cannot build a chain (compaction holes, different first
    // offset) falls back to the tail-anchor result above.
    if has_chain {
      match log {
        Some(log) =>
          match self.chain_digest_at(log, leo) {
            Some(own_digest) =>
              if chain_first_offset == self.chain_first &&
                own_digest != chain_digest {
                note(
                  "content chain mismatch for \{self.label()} replica \{address}: prefix digest at leo \{leo} (from \{chain_first_offset}) is not this leader's prefix; not counted toward the high watermark",
                )
                return Ok((current.high_watermark, current.log_end_offset))
              }
            None => ()
          }
        None => ()
      }
    }
  }
  // Wave 2: a compaction-aware record-level proof from the follower. When the
  // two sides kept the same surviving record set (first offset, count, offset
  // digest equal), the content digest decides: equal proves the whole readable
  // prefix, different is a real divergence and this LEO must not count.
  // Different survivor sets are legitimate compaction lag: fall through to the
  // anchor/chain result the previous sections already established.
  if has_survivor {
    let current = ledger.offset_info()
    match self.open_log() {
      Some(log) =>
        match self.survivor_proof_at(log, leo) {
          Some(own) =>
            match @client.compare_survivor_proofs(survivor, own) {
              Diverged => {
                note(
                  "survivor proof mismatch for \{self.label()} replica \{address}: comparable surviving sets at leo \{leo} differ in content; not counted toward the high watermark",
                )
                return Ok((current.high_watermark, current.log_end_offset))
              }
              _ => ()
            }
          None => ()
        }
      None => ()
    }
  }
  if self.diverged_replicas.contains(address) {
    let kept : Array[String] = []
    for replica in self.diverged_replicas {
      if replica != address {
        kept.push(replica)
      }
    }
    self.diverged_replicas = kept
  }
  if !self.replicas.contains(address) {
    // A learner catching up (or a replica the control plane just removed)
    // may report progress, but only the voting set moves the high watermark.
    let info = ledger.offset_info()
    return Ok((info.high_watermark, info.log_end_offset))
  }
  match ledger.observe(address, leo) {
    Ok(_) => ()
    Err(e) => return Err("replica \{address}: \{e}")
  }
  let info = ledger.offset_info()
  Ok((info.high_watermark, info.log_end_offset))
}

///|
/// The topic the applied pipeline writes to, or "" when nothing is
/// applied. A node's *identity* is persistent; what it *hosts* comes
/// from the control plane's view of the world, which today is the
/// applied pipeline's topic (topic creation becomes a control-plane
/// verb in T24).
fn applied_topics_set(data_dir : String) -> Array[String] {
  // every applied task's topic (P37): a node that runs two tasks may need to
  // hold the partition of either one, and the degenerate self-hosting rule
  // (P7) applies to each of them
  let out : Array[String] = []
  for task in load_task_set(data_dir).tasks {
    let topic = task.spec.topic.name
    if topic.length() > 0 && !out.contains(topic) {
      out.push(topic)
    }
  }
  out
}

///|
/// Takes a partition the control plane has offered this node:
/// promotes itself, so the confirmation it sends back reports
/// something that already happened rather than asking permission.
/// That ordering is the reference's — the candidate decides it is
/// ready, and the control plane learns.
///
/// `core/replica.promote` owns the judgement about whether this node
/// may lead (it was offered the partition, it is not already leading),
/// so "no self-promotion without a nomination" has exactly one
/// implementation.
fn PartitionHost::take_nomination(
  self : PartitionHost,
  view : @client.PartitionView,
) -> Result[Unit, String] {
  if view.nominated != self.address {
    return Err(
      "the control plane offered \{view.nominated}, not \{self.address}",
    )
  }
  if self.address == view.leader {
    return Err("this node already leads the partition")
  }
  let state = @replica.ReplicaState::follower(self.address, view.leader)
  let nomination = @replica.Nomination::{
    partition_leader: view.leader,
    candidate: view.nominated,
  }
  let promoted = match @replica.promote(state, nomination) {
    Ok(promoted) => promoted
    Err(e) => return Err("\{e}")
  }
  if !(promoted.role is @replica.Leader) {
    return Err("promotion did not produce a leader")
  }
  self.leader_addr = self.address
  self.replicas = view.replicas
  self.caught_up = true
  // seed the ledger with every replica at zero except this node: the
  // others report their real positions within a heartbeat, and until
  // they do, a low watermark is the honest answer
  let progress : Array[@replica.ReplicaProgress] = []
  let replicas = if view.replicas.length() > 0 {
    view.replicas
  } else {
    [self.address]
  }
  for replica in replicas {
    let leo = if replica == self.address { self.leo() } else { 0L }
    progress.push(@replica.ReplicaProgress::{ spu: replica, leo, })
  }
  match @replica.ProgressLedger::new(self.address, progress) {
    Ok(ledger) => self.ledger = Some(ledger)
    Err(e) => return Err("cannot track replica progress: \{e}")
  }
  note(
    "promoted: this node now leads \{self.topic} (the control plane offered it, this node accepted)",
  )
  Ok(())
}

///|
/// Reports a self-promotion to the control plane, which accepts it
/// only if this node was the one it offered the partition to.
fn confirm_leadership(
  sc_addr : String,
  topic : String,
  partition : Int32,
  candidate : String,
  link : PeerLink,
) -> Result[Unit, String] {
  let confirmation = @client.Confirmation::{
    partition: @client.PartitionRef::{ topic, partition, },
    candidate,
  }
  match
    control_call_secure(
      sc_addr,
      @client.CMD_CONFIRM,
      @client.encode_confirmation(confirmation),
      link,
    ) {
    Ok(_) => Ok(())
    Err(e) => Err(e)
  }
}

///|
/// Every partition this node hosts (P7). A data node is a *set* of
/// hosts, not one partition: placement decides which ones, and the
/// control plane delivers that decision in the heartbeat reply.
///
/// Dropping a host never deletes data: the log stays on disk, so a
/// partition that comes back to this node resumes instead of
/// rebuilding. The ledger, though, is per-incarnation state and goes
/// with the host (the next adoption seeds it from the replicas).
struct HostTable {
  data_dir : String
  node_id : String
  address : String
  /// the link this node presents to peers (P12): the table is the
  /// per-node context, so the credential and the transport live here and
  /// each host copies them
  link : PeerLink
  /// the topic the applied pipeline writes to ("" = none). Placement
  /// wins whenever a control plane declares this topic; when nobody
  /// declares it, this node is the only holder there is, and that is
  /// the degenerate placement `self_place` makes — the pre-P7 behavior,
  /// now written down instead of implied.
  mut applied_topics : Array[String]
  mut hosts : Array[PartitionHost]
  /// Last background-compaction attempt per `topic/partition` (P28).
  /// Keyed by partition, not indexed by host slot, so placement changes
  /// cannot misattribute a timestamp: an unknown key is simply due now,
  /// and a stale key for a partition no longer hosted is never visited.
  /// The map object is mutated in place, so the field binding is not.
  compaction_due : Map[String, Int64]
  /// Leader-lease policy for this table: enabled only when a control plane is
  /// configured, and the duration of one lease in microseconds. A host created
  /// by on-demand placement (`ensure`) gets `now + lease_duration_us` so it can
  /// never lead forever while waiting for its first heartbeat; the heartbeat
  /// reply renews every host's deadline.
  mut lease_required : Bool
  mut lease_duration_us : Int64
}

///|
fn HostTable::new(
  data_dir : String,
  node_id : String,
  address : String,
  link : PeerLink,
) -> HostTable {
  HostTable::{
    data_dir,
    node_id,
    address,
    link,
    applied_topics: [],
    hosts: [],
    compaction_due: Map::new(),
    lease_required: false,
    lease_duration_us: 0L,
  }
}

///|
/// Holds partition 0 of the applied topic alone. Called only when no
/// control plane placement exists for it — a declared topic is always
/// the control plane's call, never this node's.
fn HostTable::self_place(self : HostTable, reason : String) -> Unit {
  // one partition 0 per applied task's topic: with several tasks a node may
  // legitimately hold each of their partitions alone (the degenerate
  // undeclared case, P7), and skipping the second task would make half the
  // node's own work unreadable
  for topic in self.applied_topics {
    match self.get(topic, 0) {
      Some(_) => ()
      None => {
        let host = PartitionHost::new(
          self.data_dir,
          self.node_id,
          self.address,
          self.link,
          topic,
          0,
        )
        host.adopt_view(@client.PartitionView::{
          leader: self.address,
          replicas: [self.address],
          nominated: "",
        })
        self.hosts.push(host)
        note(
          "hosting \{topic}[0] alone (\{reason}); committed prefix = log end until a replica set says otherwise",
        )
      }
    }
  }
}

///|
fn HostTable::find(
  self : HostTable,
  topic : String,
  partition : Int32,
) -> Int32? {
  for i, host in self.hosts {
    if host.topic == topic && host.partition == partition {
      return Some(i)
    }
  }
  None
}

///|
/// The host for a partition, or None when this node does not hold it.
fn HostTable::get(
  self : HostTable,
  topic : String,
  partition : Int32,
) -> PartitionHost? {
  match self.find(topic, partition) {
    Some(i) => Some(self.hosts[i])
    None => None
  }
}

///|
/// Creates or updates the host for an assignment. An existing host
/// keeps its ledger across updates — progress is a fact about the
/// replicas, and re-seeding it every tick would make the high
/// watermark flap.
fn HostTable::adopt(
  self : HostTable,
  assignment : @client.AssignmentView,
  group_floor : Int64?,
) -> Unit {
  let view = @client.PartitionView::{
    leader: assignment.leader,
    replicas: assignment.replicas,
    nominated: assignment.nominated,
  }
  match self.find(assignment.topic, assignment.partition) {
    Some(i) => {
      let host = self.hosts[i]
      let leader_changed = host.leader_addr != assignment.leader
      host.adopt_view(view)
      host.group_floor = group_floor
      self.hosts[i] = host
      if leader_changed {
        note(
          "\{host.label()}: leader is now \{display_addr(assignment.leader)}",
        )
      }
    }
    None => {
      let host = PartitionHost::new(
        self.data_dir,
        self.node_id,
        self.address,
        self.link,
        assignment.topic,
        assignment.partition,
      )
      host.adopt_view(view)
      host.group_floor = group_floor
      if self.lease_required {
        host.lease_until_us = cli_now_us() + self.lease_duration_us
      }
      self.hosts.push(host)
      note(
        "hosting \{host.label()} (leader \{assignment.leader}, \{assignment.replicas.length()} replica(s))",
      )
    }
  }
}

///|
/// The host for a partition, asking the control plane once when this
/// node has not heard about it yet. Only a partition this node is
/// actually assigned becomes a host — the control plane's answer is
/// the authority, this is just latency, not a second placement rule.
fn HostTable::ensure(
  self : HostTable,
  sc_addr : String,
  topic : String,
  partition : Int32,
) -> PartitionHost? {
  match self.get(topic, partition) {
    Some(host) => return Some(host)
    None => ()
  }
  if sc_addr.length() == 0 {
    // nobody to ask: the applied topic is all this node knows, and it
    // is the only holder there is
    if self.applied_topics.contains(topic) && partition == 0 {
      self.self_place("no control plane configured")
      return self.get(topic, partition)
    }
    return None
  }
  match ask_leader(sc_addr, topic, partition, self.link) {
    Ok(view) => {
      if view.replicas.length() == 0 &&
        self.applied_topics.contains(topic) &&
        partition == 0 {
        // the control plane knows nothing about this topic (nobody
        // declared it), and this node runs the pipeline that writes it
        self.self_place("no declaration on the control plane")
        return self.get(topic, partition)
      }
      if !view.replicas.contains(self.address) {
        return None
      }
      // on-demand resolution has no floors to hand (that is the
      // heartbeat's job): the host keeps whatever it knew, and a host
      // that knew nothing keeps None — "no consumer" until told
      // otherwise, which is the conservative direction for retention
      self.adopt(
        @client.AssignmentView::{
          topic,
          partition,
          leader: view.leader,
          replicas: view.replicas,
          nominated: view.nominated,
        },
        self.get(topic, partition).map(fn(host) { host.group_floor }).flatten(),
      )
      self.get(topic, partition)
    }
    Err(e) => {
      if self.applied_topics.contains(topic) && partition == 0 {
        // the control plane is unreachable: fall back to holding the
        // pipeline's own partition rather than failing the request.
        // A divergence this creates is resolved by the rejoin rule
        // (the leader's LEO wins, and the cut is reported).
        self.self_place("control plane unreachable")
        return self.get(topic, partition)
      }
      note("warning: cannot resolve placement for \{topic}[\{partition}]: \{e}")
      None
    }
  }
}

///|
/// Drops hosts the control plane no longer assigns here.
fn HostTable::retain(
  self : HostTable,
  assignments : Array[@client.AssignmentView],
) -> Unit {
  let kept : Array[PartitionHost] = []
  for host in self.hosts {
    let mut still_assigned = false
    for a in assignments {
      if a.topic == host.topic && a.partition == host.partition {
        still_assigned = true
      }
    }
    if still_assigned {
      kept.push(host)
    } else {
      note("no longer assigned \{host.label()}; its log stays on disk")
    }
  }
  self.hosts = kept
}

///|
/// The per-partition progress this node reports upward.
fn HostTable::reports(self : HostTable) -> Array[@client.PartitionReport] {
  let out : Array[@client.PartitionReport] = []
  for host in self.hosts {
    out.push(@client.PartitionReport::{
      topic: host.topic,
      partition: host.partition,
      leo: host.leo(),
    })
  }
  out
}

///|
/// One housekeeping pass over every host: promote if this node is the
/// nominated candidate, then do this node's half of the partition —
/// a leader folds its own log end into the ledger, a follower pulls.
///
/// Nothing here asks the control plane anything: the assignment that
/// arrived with the heartbeat already carries leader, replicas and
/// nomination, so placement costs zero extra round trips.
fn HostTable::host_count(self : HostTable) -> Int32 {
  self.hosts.length()
}

///|
/// One partition's housekeeping round. Split out from the loop so the
/// caller can serve connections *between* partitions: with replication
/// fanning out per partition, a pass that never polled made peers wait
/// a whole deadline per partition (P7 measured this: three nodes, all
/// of them pulling at once, handshakes timing out).
///
/// It is also where storage housekeeping happens (P8/T46) — and only
/// on the **leader**: the committed prefix is the leader's answer, and a
/// follower keeps what it holds. The floor is that prefix (hw), so
/// retention can never delete data a replica still needs.
fn HostTable::tick_one(
  self : HostTable,
  sc_addr : String,
  i : Int32,
  pump : () -> Unit,
) -> Unit {
  let host = self.hosts[i]
  if host.is_leader() {
    host.sync_leader_leo()
    if host.topic.length() > 0 {
      match
        retain_partition(
          self.data_dir,
          host.topic,
          host.partition,
          partition_floor(host),
          now_ms(),
        ) {
        Ok(_) => ()
        Err(e) => note("warning: \{e}")
      }
      // background compaction (P28): the tick is 50 ms — far hotter
      // than a sealed-segment scan should run — so the pass keeps its
      // own per-partition cadence (`MOONFLUX_COMPACT_MS`, off unless an
      // operator set it). Same floor retention uses: the committed
      // prefix lowered by whatever consumers still need.
      let now = now_ms()
      let key = "\{host.topic}/\{host.partition}"
      let last = match self.compaction_due.get(key) {
        Some(t) => t
        None => -1L
      }
      if maintenance_due(last, now, compact_interval_ms()) {
        self.compaction_due[key] = now
        match
          compact_partition(
            self.data_dir,
            host.topic,
            host.partition,
            partition_floor(host),
            now,
            @log.CompactionPolicy::{
              min_dirty_bytes: compaction_min_dirty_bytes(),
            },
          ) {
          Ok(_) => ()
          Err(e) => note("warning: \{e}")
        }
      }
    }
  } else if host.topic.length() > 0 {
    if host.nominated == host.address && !host.is_leader() {
      let view = @client.PartitionView::{
        leader: host.leader_addr,
        replicas: host.replicas,
        nominated: host.nominated,
      }
      match host.take_nomination(view) {
        Ok(_) =>
          match
            confirm_leadership(
              sc_addr,
              host.topic,
              host.partition,
              host.address,
              self.link,
            ) {
            Ok(_) => ()
            Err(e) => note("warning: could not confirm leadership: \{e}")
          }
        Err(e) => note("warning: refused a nomination: \{e}")
      }
    }
    host.replicate_once(pump)
  }
  self.hosts[i] = host
}

///|
/// Every host once, in order — the form the tests and any caller
/// without connections to serve use.
fn HostTable::tick(
  self : HostTable,
  sc_addr : String,
  pump : () -> Unit,
) -> Unit {
  for i, _ in self.hosts {
    self.tick_one(sc_addr, i, pump)
  }
}

///|
/// The topic a produce payload names (its first field). Peeking beats
/// re-decoding: routing needs the name, the handler needs the batch.
fn peek_topic(payload : Bytes) -> Result[String, String] {
  let reader = @codec.Reader::new(payload)
  read_topic_name(reader)
}

///|
/// The partition a committed read names. The committed read reuses the
/// *unpartitioned* fetch payload (topic, from, max) — partitioning it
/// was deliberately left out when the read modes landed — so it means
/// partition 0, exactly as the plain FETCH does.
fn peek_committed_ref(payload : Bytes) -> Result[@client.PartitionRef, String] {
  let reader = @codec.Reader::new(payload)
  let topic = match read_topic_name(reader) {
    Ok(topic) => topic
    Err(e) => return Err(e)
  }
  Ok(@client.PartitionRef::{ topic, partition: 0, })
}

///|
/// The host for a partition, or the error reply to send instead: a
/// routing miss is answered, never guessed at.
fn host_or_error(
  hosts : HostTable,
  sc_addr : String,
  topic : String,
  partition : Int32,
) -> Result[PartitionHost, (Int32, Bytes)] {
  match hosts.ensure(sc_addr, topic, partition) {
    Some(host) => Ok(host)
    None =>
      Err(
        (
          @client.CMD_ERR,
          @client.encode_error(
            @client.ERR_WRONG_ROLE,
            "this node does not host \{topic}[\{partition}]",
          ),
        ),
      )
  }
}

///|
/// The floor a storage decision on this partition may use: the committed
/// prefix, lowered by whatever consumers still need (README 决策
/// 31/32). Replicas bound it from one side, the slowest group from the
/// other — deleting data a consumer has not read is the one storage
/// mistake that cannot be undone. Retention and compaction share it.
fn partition_floor(host : PartitionHost) -> Int64 {
  let committed = if host.is_leader() {
    match host.ledger {
      Some(ledger) => ledger.offset_info().high_watermark
      None => 0L
    }
  } else {
    // a follower compacts the same prefix the leader would: the last
    // watermark the leader reported. It may lag, and then the follower
    // deletes less than the leader did — a later pass with a fresher
    // watermark catches up. The reverse (deleting more) cannot happen,
    // which is the only direction that would lose data
    host.committed_from_leader
  }
  match host.group_floor {
    Some(consumer_floor) =>
      if consumer_floor < committed {
        consumer_floor
      } else {
        committed
      }
    None => committed
  }
}

///|
/// Writes belong to a partition's leader (P7): a follower accepts no
/// produce and says who the leader is, so a misdirected client can
/// correct itself instead of hanging.
fn require_leader(
  host : PartitionHost,
  topic : String,
  partition : Int32,
) -> Result[Unit, (Int32, Bytes)] {
  if host.is_leader() {
    if host.lease_until_us == 0L || cli_now_us() <= host.lease_until_us {
      return Ok(())
    }
  }
  let leased_expired = host.lease_until_us != 0L &&
    cli_now_us() > host.lease_until_us
  let leader = if host.leader_addr.length() > 0 && !leased_expired {
    host.leader_addr
  } else {
    "unknown"
  }
  Err(
    (
      @client.CMD_ERR,
      @client.encode_error(
        @client.ERR_WRONG_ROLE,
        "writes for \{topic}[\{partition}] must go to its leader (\{leader})",
      ),
    ),
  )
}

///|
/// Asks the control plane for a producer's current epoch while a data
/// node is deciding whether to accept an MFB v2 batch. C1 correctness
/// wins over the extra round trip here: an unknown producer, a stale
/// epoch, or an unreachable coordinator all fail closed instead of
/// letting a partition accept an identity the coordinator did not
/// issue. A later slice can cache/push this registry and keep the same
/// decision. `None` means the coordinator has never issued that id.
fn lookup_coordinator_producer_epoch(
  sc_addr : String,
  link : PeerLink,
  producer_id : Int64,
) -> Result[Int32?, String] {
  if sc_addr.length() == 0 {
    return Err(
      "this data node has no control plane to validate a producer identity",
    )
  }
  let payload = match
    control_call_secure(
      sc_addr,
      @client.CMD_PRODUCER_EPOCH,
      @client.encode_producer_epoch_query(producer_id),
      link,
    ) {
    Ok(payload) => payload
    Err(e) => return Err(e)
  }
  match @client.decode_producer_epoch(payload) {
    Ok(epoch) => if epoch < 0 { Ok(None) } else { Ok(Some(epoch)) }
    Err(e) => Err(e)
  }
}

///|
/// Asks the control plane for one transaction's durable record (state,
/// producer identity/epoch, participant partitions) while a partition leader
/// decides whether to accept transactional data or a marker. An unreachable
/// coordinator fails closed as storage; a coordinator refusal keeps its code
/// (a bad transaction id is a bad payload, a corrupt document is storage).
fn lookup_coordinator_txn(
  sc_addr : String,
  link : PeerLink,
  txn_id : String,
) -> Result[TxnRecord, (Int32, String)] {
  if sc_addr.length() == 0 {
    return Err(
      (
        @client.ERR_STORAGE,
        "this data node has no control plane to validate a transaction",
      ),
    )
  }
  let payload = match
    control_call_secure_coded(
      sc_addr,
      @client.CMD_TXN_STATUS,
      txn_status_request_bytes(txn_id),
      link,
    ) {
    Ok(payload) => payload
    Err(ControlTransport(msg)) =>
      return Err(
        (@client.ERR_STORAGE, "transaction coordinator unreachable: \{msg}"),
      )
    Err(ControlRefused(_prefix, code, msg)) => return Err((code, msg))
  }
  parse_txn_record_reply(payload)
}

///|
/// The leader's C2 check for a transactional batch: validate against the
/// coordinator's durable record (open, matching producer/epoch, participant).
fn data_node_txn_check(
  sc_addr : String,
  sc_link : PeerLink,
) -> (String, Int64, Int32, String, Int32) -> Result[Unit, (Int32, String)] {
  fn(txn_id, producer_id, producer_epoch, topic, partition) {
    let record = match lookup_coordinator_txn(sc_addr, sc_link, txn_id) {
      Ok(record) => record
      Err(e) => return Err(e)
    }
    txn_validate_data(
      record, txn_id, producer_id, producer_epoch, topic, partition,
    )
  }
}

///|
/// One request against a data node. Data commands behave exactly as
/// they do under `serve`; the replication commands are answered only
/// by the node that is actually the leader for the partition, so a
/// follower can never be mistaken for the source of truth.
fn dispatch_data_frame(
  frame : @client.Frame,
  data_dir : String,
  rules : RuleState,
  hosts : HostTable,
  sc_addr : String,
  sc_link : PeerLink,
  identity : @auth.Identity?,
) -> (Int32, Bytes) {
  // one permission check for every data command (P12)
  match identity {
    Some(identity) =>
      if !@auth.permit(identity.role, frame.cmd) {
        audit_deny(
          data_dir,
          identity.name,
          @auth.role_name(identity.role),
          frame.cmd,
          None,
          "role table",
        )
        return (
          @client.CMD_ERR,
          @client.encode_error(
            @client.ERR_FORBIDDEN,
            "\{identity.name} (\{@auth.role_name(identity.role)}) may not issue command \{frame.cmd}",
          ),
        )
      }
    None => ()
  }
  match authorize_cluster_node_identity(identity, data_dir, frame.cmd) {
    Err((code, message)) =>
      return (@client.CMD_ERR, @client.encode_error(code, message))
    Ok(_) => ()
  }
  let epoch_check = fn(producer_id) {
    lookup_coordinator_producer_epoch(sc_addr, sc_link, producer_id)
  }
  let txn_check = data_node_txn_check(sc_addr, sc_link)
  match frame.cmd {
    @client.CMD_HELLO => {
      // the hub delivers the handshake frame to the same dispatcher the
      // data commands use (that is how `serve` works too), so the data
      // node answers it here rather than in a separate connection loop
      let (major, _minor, _caps) = match
        @client.decode_hello_caps(frame.payload) {
        Ok(parts) => parts
        Err(e) =>
          return (
            @client.CMD_ERR,
            @client.encode_error(@client.ERR_BAD_PAYLOAD, e),
          )
      }
      if major != 1 {
        return (
          @client.CMD_ERR,
          @client.encode_error(
            @client.ERR_UNSUPPORTED_VERSION,
            "data node speaks major version 1 (frames v2); client sent \{major}",
          ),
        )
      }
      (
        @client.CMD_WELCOME,
        @client.encode_hello_caps(
          1,
          0,
          @client.HELLO_CAP_IDEMPOTENT_PRODUCER |
          @client.HELLO_CAP_TRANSACTIONS |
          @client.HELLO_CAP_READ_COMMITTED |
          @client.HELLO_CAP_TXN_PIPELINE,
        ),
      )
    }
    @client.CMD_INIT_PRODUCER =>
      (
        @client.CMD_ERR,
        @client.encode_error(
          @client.ERR_WRONG_ROLE,
          "producer identities are allocated by the control plane (sc) or standalone serve, not by a data node; call InitProducerId there, then attach the identity to the leader",
        ),
      )
    @client.CMD_PRODUCE => {
      // the unpartitioned commands mean partition 0 of the topic they
      // name — true since P5, still true here
      let topic = match peek_topic(frame.payload) {
        Ok(topic) => topic
        Err(e) =>
          return (
            @client.CMD_ERR,
            @client.encode_error(@client.ERR_BAD_PAYLOAD, e),
          )
      }
      let host = match host_or_error(hosts, sc_addr, topic, 0) {
        Ok(host) => host
        Err(reply) => return reply
      }
      match require_leader(host, topic, 0) {
        Ok(_) => ()
        Err(reply) => return reply
      }
      // A data node accepts v2 idempotent batches under the partition
      // log's epoch/sequence state. The leader also asks the coordinator
      // for the current epoch before appending, so an unknown id, a
      // never-issued epoch and a superseded epoch all fail before the
      // log is touched (C1's immediate fencing).
      let reply = dispatch_produce(
        frame.payload,
        data_dir,
        identity,
        true,
        Some(epoch_check),
        Some(txn_check),
      )
      // the append just moved this node's log end; the ledger is what
      // the watermark arithmetic reads
      match hosts.get(topic, 0) {
        Some(fresh) => fresh.sync_leader_leo()
        None => ()
      }
      reply
    }
    @client.CMD_FETCH => {
      rules.sync(data_dir)
      dispatch_fetch(frame.payload, data_dir, rules, identity, false)
    }
    @client.CMD_FETCH_READ_COMMITTED => {
      rules.sync(data_dir)
      dispatch_fetch(frame.payload, data_dir, rules, identity, true)
    }
    @client.CMD_FETCH_COMMITTED => {
      let ref = match peek_committed_ref(frame.payload) {
        Ok(ref) => ref
        Err(e) =>
          return (
            @client.CMD_ERR,
            @client.encode_error(@client.ERR_BAD_PAYLOAD, e),
          )
      }
      let host = match host_or_error(hosts, sc_addr, ref.topic, ref.partition) {
        Ok(host) => host
        Err(reply) => return reply
      }
      // a committed read is a question for the leader: only it knows
      // how far the replicas have confirmed
      match require_leader(host, ref.topic, ref.partition) {
        Ok(_) => ()
        Err(reply) => return reply
      }
      // G5: a partition with an unresolved committed divergence refuses
      // committed reads on every replica until the diverged source is rebuilt.
      if host.committed_divergence || host.diverged_replicas.length() > 0 {
        let detail = if host.committed_divergence {
          "this replica holds different content below the committed prefix"
        } else {
          "reported by replica(s) \{host.diverged_replicas.join(", ")}"
        }
        return (
          @client.CMD_ERR,
          @client.encode_error(
            @client.ERR_DIVERGED,
            "committed divergence on \{host.label()}: \{detail}; committed reads fail closed until operator recovery",
          ),
        )
      }
      rules.sync(data_dir)
      host.sync_leader_leo()
      let mut host = host
      match hosts.get(ref.topic, ref.partition) {
        Some(fresh) => host = fresh
        None => ()
      }
      let (hw, leo) = match host.ledger {
        Some(ledger) => {
          let info = ledger.offset_info()
          (info.high_watermark, info.log_end_offset)
        }
        None => (0L, host.leo())
      }
      dispatch_fetch_committed(
        frame.payload,
        data_dir,
        rules,
        hw,
        leo,
        identity,
      )
    }
    @client.CMD_PRODUCE_PARTITION => {
      let ref = match @client.decode_partitioned_produce(frame.payload) {
        Ok(parts) => {
          let (topic, partition, _frame) = parts
          @client.PartitionRef::{ topic, partition, }
        }
        Err(e) =>
          return (
            @client.CMD_ERR,
            @client.encode_error(@client.ERR_BAD_PAYLOAD, e),
          )
      }
      let host = match host_or_error(hosts, sc_addr, ref.topic, ref.partition) {
        Ok(host) => host
        Err(reply) => return reply
      }
      match require_leader(host, ref.topic, ref.partition) {
        Ok(_) => ()
        Err(reply) => return reply
      }
      let (code, payload) = dispatch_produce_partition(
        frame.payload,
        data_dir,
        identity,
        true,
        Some(epoch_check),
        Some(txn_check),
      )
      match hosts.get(ref.topic, ref.partition) {
        Some(fresh) => fresh.sync_leader_leo()
        None => ()
      }
      (code, payload)
    }
    @client.CMD_FETCH_PARTITION => {
      rules.sync(data_dir)
      let (code, payload) = dispatch_fetch_partition(
        frame.payload,
        data_dir,
        rules,
        identity,
        false,
      )
      (code, payload)
    }
    @client.CMD_FETCH_PARTITION_READ_COMMITTED => {
      rules.sync(data_dir)
      let (code, payload) = dispatch_fetch_partition(
        frame.payload,
        data_dir,
        rules,
        identity,
        true,
      )
      (code, payload)
    }
    @client.CMD_SYNC_FETCH => {
      let request = match @client.decode_sync_request(frame.payload) {
        Ok(request) => request
        Err(e) =>
          return (
            @client.CMD_ERR,
            @client.encode_error(@client.ERR_BAD_PAYLOAD, e),
          )
      }
      let host = match
        host_or_error(
          hosts,
          sc_addr,
          request.partition.topic,
          request.partition.partition,
        ) {
        Ok(host) => host
        Err(reply) => return reply
      }
      if !host.is_leader() {
        return (
          @client.CMD_ERR,
          @client.encode_error(
            @client.ERR_WRONG_ROLE,
            "this node does not lead \{host.label()}; ask \{host.leader_addr}",
          ),
        )
      }
      let log = match host.open_log() {
        Some(log) => log
        None =>
          return (
            @client.CMD_ERR,
            @client.encode_error(
              @client.ERR_STORAGE,
              "no log for \{host.label()}",
            ),
          )
      }
      host.sync_leader_leo()
      let partition = host
      // A pull from past this log's end is not an error: it is how a
      // diverged follower asks. Answering with an empty window at our
      // own end hands it the fact it needs (the leader's LEO is the
      // authority) instead of an error it can only retry (P7).
      // the byte budget is what keeps a sync reply inside one
      // transport frame: whole frames only, at least one, and the
      // follower asks for the rest on the next round (P15)
      let window = match
        log.read_replication_window(
          request.from,
          request.max_records,
          REPLICATION_WINDOW_BYTES,
        ) {
        Ok(window) => window
        Err(_) =>
          if request.from > log.high_watermark() {
            @log.RawWindow::{
              base_offset: request.from,
              record_count: 0,
              bytes: b"",
            }
          } else {
            return (
              @client.CMD_ERR,
              @client.encode_error(
                @client.ERR_STORAGE,
                "cannot read \{request.partition.topic}[\{request.partition.partition}] from \{request.from}",
              ),
            )
          }
      }
      let (hw, leo) = match partition.ledger {
        Some(ledger) => {
          let info = ledger.offset_info()
          (info.high_watermark, info.log_end_offset)
        }
        // no ledger yet (no follower has ever reported): the log end
        // is the only fact this node has, and claiming a watermark
        // equal to it would be a lie — report zero replicated prefix
        None => (0L, log.high_watermark())
      }
      let response = @client.SyncResponse::{
        base_offset: window.base_offset,
        record_count: window.record_count,
        high_watermark: hw,
        log_end_offset: leo,
        frames: window.bytes,
        supports_chain: request.supports_chain,
      }
      (@client.CMD_OK, @client.encode_sync_response(response))
    }
    @client.CMD_SYNC_DIGEST => {
      // F4: answer with this leader's prefix digest at one frame end, or say
      // it cannot be built (different first offset / compaction holes /
      // not one of our frame ends). "Cannot answer" is not "we differ".
      let parsed = match @client.decode_sync_digest_request(frame.payload) {
        Ok(parsed) => parsed
        Err(e) =>
          return (
            @client.CMD_ERR,
            @client.encode_error(@client.ERR_BAD_PAYLOAD, e),
          )
      }
      let (ref, first_offset, offset) = parsed
      let host = match host_or_error(hosts, sc_addr, ref.topic, ref.partition) {
        Ok(host) => host
        Err(reply) => return reply
      }
      if !host.is_leader() {
        return (
          @client.CMD_ERR,
          @client.encode_error(
            @client.ERR_WRONG_ROLE,
            "this node does not lead \{host.label()}; ask \{host.leader_addr}",
          ),
        )
      }
      let log = match host.open_log() {
        Some(log) => log
        None =>
          return (
            @client.CMD_ERR,
            @client.encode_error(
              @client.ERR_STORAGE,
              "no log for \{host.label()}",
            ),
          )
      }
      host.sync_leader_leo()
      let response = if host.chain_first != first_offset {
        @client.SyncDigestResponse::{ available: false, digest: 0U, }
      } else {
        match host.chain_digest_at(log, offset) {
          Some(digest) =>
            @client.SyncDigestResponse::{ available: true, digest, }
          None => @client.SyncDigestResponse::{ available: false, digest: 0U, }
        }
      }
      (@client.CMD_OK, @client.encode_sync_digest_response(response))
    }
    @client.CMD_SYNC_SURVIVOR => {
      // Wave 2: answer with this leader's compaction-aware record-level prefix
      // proof at the requested offset, or say it cannot be built (offset past
      // this log's end / unreadable). "Cannot answer" is not "we differ".
      let parsed = match @client.decode_sync_survivor_request(frame.payload) {
        Ok(parsed) => parsed
        Err(e) =>
          return (
            @client.CMD_ERR,
            @client.encode_error(@client.ERR_BAD_PAYLOAD, e),
          )
      }
      let (ref, offset) = parsed
      let host = match host_or_error(hosts, sc_addr, ref.topic, ref.partition) {
        Ok(host) => host
        Err(reply) => return reply
      }
      if !host.is_leader() {
        return (
          @client.CMD_ERR,
          @client.encode_error(
            @client.ERR_WRONG_ROLE,
            "this node does not lead \{host.label()}; ask \{host.leader_addr}",
          ),
        )
      }
      let log = match host.open_log() {
        Some(log) => log
        None =>
          return (
            @client.CMD_ERR,
            @client.encode_error(
              @client.ERR_STORAGE,
              "no log for \{host.label()}",
            ),
          )
      }
      host.sync_leader_leo()
      let response = match host.survivor_proof_at(log, offset) {
        Some(proof) => @client.SyncSurvivorResponse::{ available: true, proof, }
        None =>
          @client.SyncSurvivorResponse::{
            available: false,
            proof: @client.survivor_proof_empty(),
          }
      }
      (@client.CMD_OK, @client.encode_sync_survivor_response(response))
    }
    @client.CMD_SYNC_ACK => {
      let ack = match @client.decode_sync_ack(frame.payload) {
        Ok(ack) => ack
        Err(e) =>
          return (
            @client.CMD_ERR,
            @client.encode_error(@client.ERR_BAD_PAYLOAD, e),
          )
      }
      let host = match
        host_or_error(
          hosts,
          sc_addr,
          ack.partition.topic,
          ack.partition.partition,
        ) {
        Ok(host) => host
        Err(reply) => return reply
      }
      match
        host.observe_follower(
          ack.partition,
          ack.from,
          ack.leo,
          ack.has_anchor,
          ack.anchor_base,
          ack.anchor_records,
          ack.anchor_crc,
          ack.has_chain,
          ack.chain_first_offset,
          ack.chain_digest,
          ack.committed_divergence,
          ack.has_survivor,
          ack.survivor,
        ) {
        Ok((hw, leo)) => (@client.CMD_OK, @client.encode_offset_info(hw, leo))
        Err(e) =>
          (@client.CMD_ERR, @client.encode_error(@client.ERR_WRONG_ROLE, e))
      }
    }
    @client.CMD_SEGMENTS => {
      let ref = match @client.decode_partition_ref(frame.payload) {
        Ok(ref) => ref
        Err(e) =>
          return (
            @client.CMD_ERR,
            @client.encode_error(@client.ERR_BAD_PAYLOAD, e),
          )
      }
      match
        authorize_data_command(
          identity,
          data_dir,
          ref.topic,
          false,
          @client.CMD_SEGMENTS,
        ) {
        Ok(_) => ()
        Err((code, message)) =>
          return (@client.CMD_ERR, @client.encode_error(code, message))
      }
      match segment_view(data_dir, ref) {
        Ok(payload) => (@client.CMD_OK, payload)
        Err((code, message)) =>
          (@client.CMD_ERR, @client.encode_error(code, message))
      }
    }
    @client.CMD_COMPACT => {
      // compaction deletes records, so it is the leader's call and
      // nobody else's: a follower holding a copy has no business
      // deciding what the log forgets
      let ref = match @client.decode_partition_ref(frame.payload) {
        Ok(ref) => ref
        Err(e) =>
          return (
            @client.CMD_ERR,
            @client.encode_error(@client.ERR_BAD_PAYLOAD, e),
          )
      }
      match
        authorize_data_command(
          identity,
          data_dir,
          ref.topic,
          true,
          @client.CMD_COMPACT,
        ) {
        Ok(_) => ()
        Err((code, message)) =>
          return (@client.CMD_ERR, @client.encode_error(code, message))
      }
      let host = match host_or_error(hosts, sc_addr, ref.topic, ref.partition) {
        Ok(host) => host
        Err(reply) => return reply
      }
      // any host of the partition compacts its **own** copy: a pass that
      // ran only on the leader would resurrect deleted keys on failover,
      // and the copies must agree about what a keyed log contains. The
      // safety is in the floor, not in the role: a follower's floor is
      // the watermark the leader last reported, so it can only ever
      // delete a subset of what the leader deleted (P14)
      match
        compact_partition(
          data_dir,
          ref.topic,
          ref.partition,
          partition_floor(host),
          now_ms(),
          // the operator asked for this pass by name: rewrite as soon
          // as anything is droppable (threshold 0), exactly as before
          @log.CompactionPolicy::{ min_dirty_bytes: 0, },
        ) {
        Ok(report) => {
          let wire : Array[@client.WireCompaction] = []
          for seg in report.rewritten {
            wire.push(@client.WireCompaction::{
              base: seg.base,
              frames_before: seg.frames_before,
              frames_after: seg.frames_after,
              dropped_records: seg.dropped_records,
              bytes_before: seg.bytes_before,
              bytes_after: seg.bytes_after,
            })
          }
          (@client.CMD_OK, @client.encode_wire_compactions(wire))
        }
        Err(message) =>
          (@client.CMD_ERR, @client.encode_error(@client.ERR_STORAGE, message))
      }
    }
    @client.CMD_OFFSET_INFO => {
      // the request optionally names a partition; empty means partition
      // 0 (the pre-P5 clients' shape, kept working)
      let asked = match @client.decode_partition_ref_opt(frame.payload) {
        Ok(asked) => asked
        Err(e) =>
          return (
            @client.CMD_ERR,
            @client.encode_error(@client.ERR_BAD_PAYLOAD, e),
          )
      }
      match
        authorize_data_command(
          identity,
          data_dir,
          asked.topic,
          false,
          @client.CMD_OFFSET_INFO,
        ) {
        Ok(_) => ()
        Err((code, message)) =>
          return (@client.CMD_ERR, @client.encode_error(code, message))
      }
      // every partition answers the same way now (P7): the host's
      // ledger is the watermark truth, and a host with no ledger yet
      // (no follower has ever reported) has a replicated prefix of
      // zero — claiming its log end would be a lie
      if asked.topic.length() == 0 {
        return (
          @client.CMD_ERR,
          @client.encode_error(
            @client.ERR_BAD_PAYLOAD,
            "offset info must name a topic: watermarks are per partition",
          ),
        )
      }
      let host = match
        host_or_error(hosts, sc_addr, asked.topic, asked.partition) {
        Ok(host) => host
        Err(reply) => return reply
      }
      host.sync_leader_leo()
      let (hw, leo) = match host.ledger {
        Some(ledger) => {
          let info = ledger.offset_info()
          (info.high_watermark, info.log_end_offset)
        }
        None => (0L, host.leo())
      }
      (@client.CMD_OK, @client.encode_offset_info(hw, leo))
    }
    @client.CMD_ACK_INFO => {
      let query = match @client.decode_ack_query(frame.payload) {
        Ok(query) => query
        Err(e) =>
          return (
            @client.CMD_ERR,
            @client.encode_error(@client.ERR_BAD_PAYLOAD, e),
          )
      }
      if query.topic.length() == 0 {
        return (
          @client.CMD_ERR,
          @client.encode_error(
            @client.ERR_BAD_PAYLOAD,
            "ack info must name a topic",
          ),
        )
      }
      match
        authorize_data_command(
          identity,
          data_dir,
          query.topic,
          false,
          @client.CMD_ACK_INFO,
        ) {
        Ok(_) => ()
        Err((code, message)) =>
          return (@client.CMD_ERR, @client.encode_error(code, message))
      }
      let host = match
        host_or_error(hosts, sc_addr, query.topic, query.partition) {
        Ok(host) => host
        Err(reply) => return reply
      }
      if !host.is_leader() {
        return (
          @client.CMD_ERR,
          @client.encode_error(
            @client.ERR_WRONG_ROLE,
            "ack info is tracked by the leader of \{query.topic}[\{query.partition}], not this node",
          ),
        )
      }
      host.sync_leader_leo()
      let (leader_leo, acked, quorum, replicas) = match host.ledger {
        Some(ledger) =>
          (
            ledger.leader_leo(),
            ledger.ack_count(query.target),
            ledger.quorum_size(),
            ledger.replica_count(),
          )
        None => {
          let local = host.leo()
          let acked = if local >= query.target { 1 } else { 0 }
          (local, acked, 1, 1)
        }
      }
      (
        @client.CMD_OK,
        @client.encode_ack_info(@client.AckInfo::{
          leader_leo,
          acked: acked.to_int64(),
          quorum: quorum.to_int64(),
          replicas: replicas.to_int64(),
        }),
      )
    }
    @client.CMD_TXN_BEGIN
    | @client.CMD_TXN_ADD_PARTITIONS
    | @client.CMD_TXN_COMMIT
    | @client.CMD_TXN_ABORT
    | @client.CMD_TXN_STATUS
    | @client.CMD_TXN_LIST
    | @client.CMD_TXN_OFFSET_FETCH =>
      (
        @client.CMD_ERR,
        @client.encode_error(
          @client.ERR_WRONG_ROLE,
          "transaction coordinator commands belong to the control plane (sc) or standalone serve, not a data node",
        ),
      )
    @client.CMD_TXN_MARKER => {
      let (topic, partition, txn_id, commit) = match
        parse_txn_marker_request(frame.payload) {
        Ok(parsed) => parsed
        Err((code, message)) =>
          return (@client.CMD_ERR, @client.encode_error(code, message))
      }
      match
        authorize_data_command(
          identity,
          data_dir,
          topic,
          true,
          @client.CMD_TXN_MARKER,
        ) {
        Ok(_) => ()
        Err((code, message)) =>
          return (@client.CMD_ERR, @client.encode_error(code, message))
      }
      let host = match host_or_error(hosts, sc_addr, topic, partition) {
        Ok(host) => host
        Err(reply) => return reply
      }
      match require_leader(host, topic, partition) {
        Ok(_) => ()
        Err(reply) => return reply
      }
      // markers are accepted only under the coordinator's durable decision:
      // the leader asks the coordinator instead of trusting the sender
      let record = match lookup_coordinator_txn(sc_addr, sc_link, txn_id) {
        Ok(record) => record
        Err((code, message)) =>
          return (@client.CMD_ERR, @client.encode_error(code, message))
      }
      match txn_validate_marker(record, txn_id, topic, partition, commit) {
        Ok(_) => ()
        Err((code, message)) =>
          return (@client.CMD_ERR, @client.encode_error(code, message))
      }
      let log = match open_partition_log(data_dir, topic, partition) {
        Ok(log) => log
        Err(e) =>
          return (
            @client.CMD_ERR,
            @client.encode_error(
              @client.ERR_STORAGE,
              "open partition log: \{e}",
            ),
          )
      }
      match txn_append_marker(log, txn_id, commit) {
        Ok(offset) => {
          match hosts.get(topic, partition) {
            Some(fresh) => fresh.sync_leader_leo()
            None => ()
          }
          (@client.CMD_OK, txn_marker_reply(txn_id, commit, offset))
        }
        Err((code, message)) =>
          (@client.CMD_ERR, @client.encode_error(code, message))
      }
    }
    @client.CMD_TXN_LOG_STATE => {
      let (topic, partition) = match
        parse_txn_log_state_request(frame.payload) {
        Ok(parsed) => parsed
        Err((code, message)) =>
          return (@client.CMD_ERR, @client.encode_error(code, message))
      }
      match
        authorize_data_command(
          identity,
          data_dir,
          topic,
          false,
          @client.CMD_TXN_LOG_STATE,
        ) {
        Ok(_) => ()
        Err((code, message)) =>
          return (@client.CMD_ERR, @client.encode_error(code, message))
      }
      let host = match host_or_error(hosts, sc_addr, topic, partition) {
        Ok(host) => host
        Err(reply) => return reply
      }
      match require_leader(host, topic, partition) {
        Ok(_) => ()
        Err(reply) => return reply
      }
      let log = match open_partition_log(data_dir, topic, partition) {
        Ok(log) => log
        Err(e) =>
          return (
            @client.CMD_ERR,
            @client.encode_error(
              @client.ERR_STORAGE,
              "open partition log: \{e}",
            ),
          )
      }
      match txn_log_state_bytes(log, topic, partition) {
        Ok(payload) => (@client.CMD_OK, payload)
        Err((code, message)) =>
          (@client.CMD_ERR, @client.encode_error(code, message))
      }
    }
    @client.CMD_LEADER =>
      (
        @client.CMD_ERR,
        @client.encode_error(
          @client.ERR_WRONG_ROLE,
          "placement lives with the control plane (sc), not a data node",
        ),
      )
    other =>
      (
        @client.CMD_ERR,
        @client.encode_error(
          @client.ERR_UNKNOWN_COMMAND,
          "unknown command \{other}",
        ),
      )
  }
}

// ---------------------------------------------------------------------
// Placement (T22/T24 boundary): the control plane turns "these nodes
// exist" plus "these topics should exist" into "this partition lives
// here and is led by that node". The decision procedure is
// core/cluster's reconcile — pure, deterministic, and already tested;
// what lives here is only the wiring: reading the topic declarations,
// remembering the resulting state, and answering leader queries.

///|
/// One controlled follower migration: while the learner has not caught up,
/// `to` is a non-voting replica (it receives a follower assignment even though
/// it is not in `replicas`); once its reported LEO reaches the leader's, the
/// control plane swaps `from` for `to` in the replica set. `from` is never
/// the leader. Persisted with placement so a control-plane restart resumes
/// waiting instead of forgetting the learner.
struct ReplicaMigration {
  topic : String
  partition : Int32
  from : String
  to : String
  /// true when automatic balance planned this migration; --cancel on balance
  /// withdraws only these, leaving explicit move-replica/rebalance moves alone
  auto : Bool
  /// true when node retirement started this migration; retire --cancel
  /// withdraws only these, leaving explicit and balance moves alone
  retire : Bool
  /// true when offline-replica repair started this migration; repair --cancel
  /// withdraws only these
  repair : Bool
}

///|
/// A controlled leader move for one partition. `from` stays in the state as
/// leader while its view hides that role; after `beats` heartbeats prove it
/// saw the withdrawal, `to` is nominated. `beats` is session state and is
/// deliberately reset on a control-plane restart (the step-down is re-run).
struct LeaderMove {
  topic : String
  partition : Int32
  from : String
  to : String
  beats : Int32
  /// true when automatic leader balance planned this move; --leaders --cancel
  /// withdraws only these, leaving explicit move-leader moves alone
  auto : Bool
}

///|
/// The control plane's placement memory: the topic declarations it
/// last saw, and the cluster state core/cluster's reconcile produced
/// from them. Re-reading the declarations every tick is what makes
/// this level-triggered: an edited file is picked up without any
/// event, and an unchanged file produces no actions.
struct PlacementState {
  data_dir : String
  mut state : @cluster.ClusterState
  mut declarations : Array[ClusterMetadataTopic]
  /// addresses this control plane has ever assigned a partition to: an
  /// assigned node that is merely *down* stays in the replica set (it
  /// may come back and catch up), which is the difference between
  /// "the cluster lost a node" and "the cluster rebalanced"
  assigned : Array[String]
  /// pending elections: partition label -> the replica offered it. A
  /// nomination is a *state* here rather than a call, because the
  /// control plane must never dial a data node: both sides are
  /// single-threaded loops, and mutual calls let a busy node hang the
  /// cluster's brain. The candidate learns of its offer in the leader
  /// reply and confirms once it has taken the partition.
  mut nominated : Array[(String, String)]
  /// partitions already reported as having no eligible leader, so the
  /// condition is stated once rather than every tick
  mut reported_offline : Array[String]
  /// data nodes seen online at the last tick. The view consults it so
  /// that a leader which has gone silent is reported as *nobody*
  /// leading rather than as the address that used to
  mut online : Array[String]
  /// addresses an operator is draining, paired with how many heartbeats
  /// this control plane has received from them since the drain began
  /// (capped at 2). The count is the proof that the node received the
  /// "you are not leader" view before a successor is nominated: heartbeat
  /// replies are ordered on the node's single loop, so its second report
  /// can only follow a processed first reply. Session state, not metadata:
  /// a control-plane restart safely forgets a drain and re-elects the
  /// surviving leader (the node has already stepped down if it saw the view).
  mut draining : Array[(String, Int32)]
  /// when this control plane last became ACTIVE. Fallback elections are
  /// deferred for a short grace so live nodes can re-report after takeover.
  mut active_since_ms : Int64
  /// follower replacements waiting for their learner to catch up (wave 3).
  mut migrations : Array[ReplicaMigration]
  /// data nodes an operator asked to retire: their leaders and follower
  /// slots are being evacuated. Distinct from draining (leaders only).
  mut retiring : Array[String]
  /// nodes whose retirement completed: no partition references them, and they
  /// are excluded from new placement and balance targets.
  retired : Array[String]
  /// retiring nodes whose drain this command started (so --cancel can undo
  /// only that drain and leave a pre-existing manual drain alone)
  mut retire_drained : Array[String]
  /// controlled one-partition leader moves (wave 3): the old leader is hidden
  /// in views, then the named target is nominated once the leader stepped down
  mut leader_moves : Array[LeaderMove]
}

///|
fn cluster_state_path(data_dir : String) -> String {
  "\{data_dir}/cluster-state.json"
}

///|
fn PlacementState::new(data_dir : String) -> PlacementState {
  let empty = PlacementState::{
    data_dir,
    state: @cluster.ClusterState::{ partitions: [], },
    declarations: [],
    assigned: [],
    nominated: [],
    reported_offline: [],
    online: [],
    draining: [],
    active_since_ms: now_ms(),
    migrations: [],
    retiring: [],
    retired: [],
    retire_drained: [],
    leader_moves: [],
  }
  // assignments outlive the process: a control-plane restart must not
  // forget where partitions live, or a restart would look like a
  // rebalance and move replicas that were perfectly fine
  let bytes = match @fs.read_file(cluster_state_path(data_dir)) {
    Ok(bytes) => bytes
    Err(_) => return empty
  }
  let text = @utf8.decode_lossy(bytes[0:bytes.length()])
  let json = @json.parse(text[0:text.length()]) catch {
    _ => {
      note(
        "warning: \{cluster_state_path(data_dir)} is unreadable; starting from an empty placement",
      )
      return empty
    }
  }
  let obj = match json {
    Object(obj) => obj
    _ => {
      note("warning: cluster state must be a JSON object; ignoring it")
      return empty
    }
  }
  let partitions : Array[@cluster.ReplicaSet] = []
  match obj.get("partitions") {
    Some(Array(items)) =>
      for item in items {
        match parse_replica_set(item) {
          Some(rs) => partitions.push(rs)
          None => ()
        }
      }
    _ => ()
  }
  let state = @cluster.ClusterState::{ partitions, }
  let assigned : Array[String] = []
  for rs in state.partitions {
    for replica in rs.replicas {
      if !assigned.contains(replica) {
        assigned.push(replica)
      }
    }
  }
  // A drain is an operator's intent for the whole session, so it must
  // survive a control-plane restart just like the leader it is moving.
  // The heartbeat proof count is deliberately not persisted: after a
  // restart the node must again show two heartbeats before a successor is
  // nominated. That re-runs the step-down, which is safe (the node was
  // already withdrawn from the leader view).
  let draining : Array[(String, Int32)] = []
  match obj.get("draining") {
    Some(Array(items)) =>
      for item in items {
        match item {
          String(address) => draining.push((address, 0))
          _ => ()
        }
      }
    _ => ()
  }
  let retiring : Array[String] = []
  match obj.get("retiring") {
    Some(Array(items)) =>
      for item in items {
        match item {
          String(address) => retiring.push(address)
          _ => ()
        }
      }
    _ => ()
  }
  let retired : Array[String] = []
  match obj.get("retired") {
    Some(Array(items)) =>
      for item in items {
        match item {
          String(address) => retired.push(address)
          _ => ()
        }
      }
    _ => ()
  }
  let leader_moves : Array[LeaderMove] = []
  match obj.get("leader_moves") {
    Some(Array(items)) =>
      for item in items {
        match item {
          Object(m) => {
            let topic = match m.get("topic") {
              Some(String(t)) => t
              _ => ""
            }
            let partition = match m.get("partition") {
              Some(Number(n)) => n.to_int()
              _ => -1
            }
            let from = match m.get("from") {
              Some(String(f)) => f
              _ => ""
            }
            let to = match m.get("to") {
              Some(String(t)) => t
              _ => ""
            }
            if topic.length() > 0 &&
              partition >= 0 &&
              from.length() > 0 &&
              to.length() > 0 {
              let auto = m.get("auto") is Some(True)
              leader_moves.push(LeaderMove::{
                topic,
                partition,
                from,
                to,
                beats: 0,
                auto,
              })
            }
          }
          _ => ()
        }
      }
    _ => ()
  }
  let retire_drained : Array[String] = []
  match obj.get("retire_drained") {
    Some(Array(items)) =>
      for item in items {
        match item {
          String(address) => retire_drained.push(address)
          _ => ()
        }
      }
    _ => ()
  }
  let migrations : Array[ReplicaMigration] = []
  match obj.get("migrations") {
    Some(Array(items)) =>
      for item in items {
        match item {
          Object(m) => {
            let topic = match m.get("topic") {
              Some(String(t)) => t
              _ => ""
            }
            let partition = match m.get("partition") {
              Some(Number(n)) => n.to_int()
              _ => -1
            }
            let from = match m.get("from") {
              Some(String(f)) => f
              _ => ""
            }
            let to = match m.get("to") {
              Some(String(t)) => t
              _ => ""
            }
            let auto = m.get("auto") is Some(True)
            let retire = m.get("retire") is Some(True)
            let repair = m.get("repair") is Some(True)
            if topic.length() > 0 &&
              partition >= 0 &&
              from.length() > 0 &&
              to.length() > 0 {
              migrations.push(ReplicaMigration::{
                topic,
                partition,
                from,
                to,
                auto,
                retire,
                repair,
              })
            }
          }
          _ => ()
        }
      }
    _ => ()
  }
  PlacementState::{
    data_dir,
    state,
    declarations: [],
    assigned,
    nominated: [],
    reported_offline: [],
    online: [],
    draining,
    active_since_ms: now_ms(),
    migrations,
    retiring,
    retired,
    retire_drained,
    leader_moves,
  }
}

///|
fn parse_replica_set(json : Json) -> @cluster.ReplicaSet? {
  let obj = match json {
    Object(obj) => obj
    _ => return None
  }
  let topic = match obj.get("topic") {
    Some(String(topic)) => topic
    _ => return None
  }
  let index = match obj.get("partition") {
    Some(Number(n)) => n.to_int()
    _ => return None
  }
  let leader = match obj.get("leader") {
    Some(String(leader)) => leader
    _ => ""
  }
  let replicas : Array[String] = []
  match obj.get("replicas") {
    Some(Array(items)) =>
      for item in items {
        match item {
          String(address) => replicas.push(address)
          _ => ()
        }
      }
    _ => return None
  }
  if replicas.length() == 0 {
    return None
  }
  Some(@cluster.ReplicaSet::{
    partition: @cluster.PartitionId::{ topic, index, },
    leader,
    replicas,
  })
}

///|
/// Writes the placement to disk. Best-effort but never silent: a
/// control plane that cannot persist its decisions says so, because
/// the next restart would otherwise quietly forget them.
fn PlacementState::save(self : PlacementState) -> Unit {
  let items : Array[Json] = []
  for rs in self.state.partitions {
    let replicas : Array[Json] = []
    for replica in rs.replicas {
      replicas.push(Json::string(replica))
    }
    let doc_map : Map[String, Json] = {}
    doc_map["topic"] = Json::string(rs.partition.topic)
    doc_map["partition"] = Json::number(rs.partition.index.to_double())
    doc_map["leader"] = Json::string(rs.leader)
    doc_map["replicas"] = Json::array(replicas)
    items.push(Json::object(doc_map))
  }
  let root_map : Map[String, Json] = {}
  root_map["partitions"] = Json::array(items)
  let drains : Array[Json] = []
  for pair in self.draining {
    drains.push(Json::string(pair.0))
  }
  root_map["draining"] = Json::array(drains)
  let migs : Array[Json] = []
  for m in self.migrations {
    let doc : Map[String, Json] = {}
    doc["topic"] = Json::string(m.topic)
    doc["partition"] = Json::number(m.partition.to_double())
    doc["from"] = Json::string(m.from)
    doc["to"] = Json::string(m.to)
    if m.auto {
      doc["auto"] = Json::boolean(true)
    }
    if m.retire {
      doc["retire"] = Json::boolean(true)
    }
    if m.repair {
      doc["repair"] = Json::boolean(true)
    }
    migs.push(Json::object(doc))
  }
  root_map["migrations"] = Json::array(migs)
  let retiring : Array[Json] = []
  for address in self.retiring {
    retiring.push(Json::string(address))
  }
  root_map["retiring"] = Json::array(retiring)
  let retired : Array[Json] = []
  for address in self.retired {
    retired.push(Json::string(address))
  }
  root_map["retired"] = Json::array(retired)
  let leader_moves : Array[Json] = []
  for lm in self.leader_moves {
    let doc : Map[String, Json] = {}
    doc["topic"] = Json::string(lm.topic)
    doc["partition"] = Json::number(lm.partition.to_double())
    doc["from"] = Json::string(lm.from)
    doc["to"] = Json::string(lm.to)
    if lm.auto {
      doc["auto"] = Json::boolean(true)
    }
    leader_moves.push(Json::object(doc))
  }
  root_map["leader_moves"] = Json::array(leader_moves)
  let retire_drained : Array[Json] = []
  for address in self.retire_drained {
    retire_drained.push(Json::string(address))
  }
  root_map["retire_drained"] = Json::array(retire_drained)
  let text = Json::object(root_map).stringify(indent=2)
  let path = cluster_state_path(self.data_dir)
  match @fs.mkdirs(self.data_dir) {
    Ok(_) => ()
    Err(e) => {
      note("warning: cannot create \{self.data_dir}: \{e}")
      return
    }
  }
  match @fs.write_file(path, @utf8.encode(text[0:text.length()])) {
    Ok(_) => ()
    Err(e) => note("warning: cannot persist placement to \{path}: \{e}")
  }
}

///|
/// The current replica set and leader of one partition, or None.
fn PlacementState::replica_set_of(
  self : PlacementState,
  topic : String,
  partition : Int32,
) -> @cluster.ReplicaSet? {
  for rs in self.state.partitions {
    if rs.partition.topic == topic && rs.partition.index == partition {
      return Some(rs)
    }
  }
  None
}

///|
/// The view a replica-migration request sees: whether one is catching up,
/// who leads, and which nodes are currently the voting replica set. A learner
/// is not in `replicas` until the switch completes.
fn PlacementState::replica_migrate_status(
  self : PlacementState,
  topic : String,
  partition : Int32,
) -> @client.ReplicaMigrateStatus? {
  match self.replica_set_of(topic, partition) {
    Some(rs) => {
      let mut pending = false
      for m in self.migrations {
        if m.topic == topic && m.partition == partition {
          pending = true
        }
      }
      Some(@client.ReplicaMigrateStatus::{
        pending,
        leader: rs.leader,
        replicas: rs.replicas,
      })
    }
    None => None
  }
}

///|
/// Starts a controlled follower replacement: `to` (an online, registered data
/// node not in the set) becomes a learner; once it reports the leader's LEO
/// the control plane swaps `from` out for it. `from` must be a current
/// non-leader replica: moving a leader would require a drain first, and a
/// learner is never allowed to become the leader while catching up.
fn PlacementState::start_replica_migration(
  self : PlacementState,
  table : NodeTable,
  topic : String,
  partition : Int32,
  from : String,
  to : String,
) -> Result[Unit, String] {
  let rs = match self.replica_set_of(topic, partition) {
    Some(rs) => rs
    None => return Err("no such partition \{topic}[\{partition}]")
  }
  let label = "\{topic}[\{partition}]"
  if rs.leader.length() == 0 {
    return Err("\{label} has no leader right now")
  }
  if from == to {
    return Err("replica migration --from and --to must differ")
  }
  if rs.leader == from {
    return Err(
      "\{from} is the leader of \{label}; move a follower instead (or drain the leader first)",
    )
  }
  if !rs.replicas.contains(from) {
    return Err("\{from} is not a replica of \{label}")
  }
  if rs.replicas.contains(to) {
    return Err("\{to} is already a replica of \{label}")
  }
  for m in self.migrations {
    if m.topic == topic && m.partition == partition {
      return Err("a replica migration is already in progress for \{label}")
    }
  }
  if self.leader_move_busy(topic, partition) {
    return Err("a leader move is in progress for \{label}")
  }
  match table.find_address(to) {
    None => return Err("\{to} is not a registered node")
    Some(entry) =>
      if !entry.online {
        return Err("\{to} is not online")
      } else if !(entry.record.role is Spu) {
        return Err("\{to} is not a data node (spu)")
      }
  }
  if self.is_draining(to) || self.is_retiring(to) || self.is_retired(to) {
    return Err(
      "\{to} is draining, retiring or retired and cannot take a replica",
    )
  }
  self.migrations.push(ReplicaMigration::{
    topic,
    partition,
    from,
    to,
    auto: false,
    retire: false,
    repair: false,
  })
  self.save()
  Ok(())
}

///|
/// Withdraws a pending migration before its switch: the learner simply stops
/// receiving a follower assignment on the next heartbeat; the voting set was
/// never changed.
fn PlacementState::cancel_replica_migration(
  self : PlacementState,
  topic : String,
  partition : Int32,
) -> Result[Unit, String] {
  let kept : Array[ReplicaMigration] = []
  let mut found = false
  for m in self.migrations {
    if m.topic == topic && m.partition == partition {
      found = true
    } else {
      kept.push(m)
    }
  }
  if !found {
    return Err("no replica migration is in progress for \{topic}[\{partition}]")
  }
  self.migrations = kept
  self.save()
  Ok(())
}

///|
/// Whether a partition already has a pending migration (started by any
/// command). Balance planning never stacks a second move on one partition.
fn PlacementState::migration_busy(
  self : PlacementState,
  topic : String,
  partition : Int32,
) -> Bool {
  for m in self.migrations {
    if m.topic == topic && m.partition == partition {
      return true
    }
  }
  false
}

///|
/// Current replica load per node, with pending migrations already credited at
/// their destinations (source -1, destination +1). Balance planning and
/// retirement target choice read the same commitments.
fn PlacementState::replica_load(self : PlacementState) -> Map[String, Int32] {
  let load : Map[String, Int32] = {}
  for rs in self.state.partitions {
    for replica in rs.replicas {
      let current = match load.get(replica) {
        Some(v) => v
        None => 0
      }
      load[replica] = current + 1
    }
  }
  for m in self.migrations {
    let from_load = match load.get(m.from) {
      Some(v) => v
      None => 0
    }
    if from_load > 0 {
      load[m.from] = from_load - 1
    }
    let to_load = match load.get(m.to) {
      Some(v) => v
      None => 0
    }
    load[m.to] = to_load + 1
  }
  load
}

///|
/// Plans automatic follower moves. Load is the number of replicas each node
/// holds across every partition (leaders included, since they are replicas
/// too); pending migrations are already counted at their destination so an
/// in-flight plan does not get re-planned. Repeatedly picks the partition
/// whose gain is largest: a non-leader replica on the most loaded node, an
/// online spu outside the replica set on the least loaded one, and only when
/// that lowers the difference by at least two. The leader is never a source
/// or target, rf=1 partitions have no source, and the result is deterministic
/// (partitions sorted by topic/index, addresses sorted, earliest wins ties).
fn PlacementState::plan_balance(
  self : PlacementState,
  table : NodeTable,
  topic_filter : String,
  max_moves : Int32,
) -> Array[(String, Int32, String, String)] {
  let out : Array[(String, Int32, String, String)] = []
  if max_moves <= 0 {
    return out
  }
  let online : Array[String] = []
  for rec in table.snapshot() {
    if rec.role is Spu &&
      !self.is_retiring(rec.address) &&
      !self.is_retired(rec.address) &&
      !self.is_draining(rec.address) {
      online.push(rec.address)
    }
  }
  if online.length() == 0 {
    return out
  }
  online.sort_by(fn(a, b) { a.compare(b) })
  let sets = self.state.partitions.copy()
  let load = self.replica_load()
  sets.sort_by(fn(a, b) {
    let t = a.partition.topic.compare(b.partition.topic)
    if t != 0 {
      t
    } else {
      a.partition.index.compare(b.partition.index)
    }
  })
  let mut step = 0
  while step < max_moves {
    let mut best_diff = 1
    let mut best_topic = ""
    let mut best_partition = -1
    let mut best_from = ""
    let mut best_to = ""
    for rs in sets {
      let topic = rs.partition.topic
      let partition = rs.partition.index
      if topic_filter.length() > 0 && topic != topic_filter {
        continue
      }
      if rs.replicas.length() <= 1 || rs.leader.length() == 0 {
        continue
      }
      let leader_online = match table.find_address(rs.leader) {
        Some(entry) => entry.online && entry.record.role is Spu
        None => false
      }
      if !leader_online ||
        self.migration_busy(topic, partition) ||
        self.leader_move_busy(topic, partition) {
        continue
      }
      let mut planned = false
      for p in out {
        if p.0 == topic && p.1 == partition {
          planned = true
        }
      }
      if planned {
        continue
      }
      let mut from = ""
      let mut from_load = -1
      for replica in rs.replicas {
        if replica == rs.leader {
          continue
        }
        let l = match load.get(replica) {
          Some(v) => v
          None => 0
        }
        if l > from_load {
          from = replica
          from_load = l
        }
      }
      if from.length() == 0 {
        continue
      }
      let mut to = ""
      let mut to_load = 0
      for addr in online {
        if rs.replicas.contains(addr) {
          continue
        }
        let l = match load.get(addr) {
          Some(v) => v
          None => 0
        }
        if to.length() == 0 || l < to_load {
          to = addr
          to_load = l
        }
      }
      if to.length() == 0 {
        continue
      }
      let diff = from_load - to_load
      if diff >= 2 && diff > best_diff {
        best_diff = diff
        best_topic = topic
        best_partition = partition
        best_from = from
        best_to = to
      }
    }
    if best_partition < 0 {
      break
    }
    out.push((best_topic, best_partition, best_from, best_to))
    let fl = match load.get(best_from) {
      Some(v) => v
      None => 0
    }
    let tl = match load.get(best_to) {
      Some(v) => v
      None => 0
    }
    load[best_from] = fl - 1
    load[best_to] = tl + 1
    step += 1
  }
  out
}

///|
/// Starts the planned automatic migrations, marking them as owned by balance.
/// Returns the count started and the plan that was applied.
fn PlacementState::start_balance(
  self : PlacementState,
  table : NodeTable,
  topic_filter : String,
  max_moves : Int32,
) -> (Int32, Array[(String, Int32, String, String)]) {
  let plan = self.plan_balance(table, topic_filter, max_moves)
  for p in plan {
    self.migrations.push(ReplicaMigration::{
      topic: p.0,
      partition: p.1,
      from: p.2,
      to: p.3,
      auto: true,
      retire: false,
      repair: false,
    })
  }
  if plan.length() > 0 {
    self.save()
  }
  (plan.length(), plan)
}

///|
/// How many pending automatic-balance migrations remain.
fn PlacementState::balance_pending(self : PlacementState) -> Int32 {
  let mut n = 0
  for m in self.migrations {
    if m.auto {
      n += 1
    }
  }
  n
}

///|
/// Withdraws every pending automatic-balance migration. Explicit move-replica
/// and rebalance moves are left alone. The voting sets were never changed.
fn PlacementState::cancel_balance(self : PlacementState) -> Int32 {
  let kept : Array[ReplicaMigration] = []
  let mut removed = 0
  for m in self.migrations {
    if m.auto {
      removed += 1
    } else {
      kept.push(m)
    }
  }
  self.migrations = kept
  if removed > 0 {
    self.save()
  }
  removed
}

///|
/// The plan as operator-facing lines: one move per line, empty when balanced.
fn balance_plan_text(plan : Array[(String, Int32, String, String)]) -> String {
  let sb = StringBuilder::new()
  for p in plan {
    sb.write_string("\{p.0}[\{p.1}] \{p.2} -> \{p.3}\n")
  }
  sb.to_string()
}

///|
/// Starts one learner migration towards `target` for every eligible
/// partition: target is an online spu not already in the replica set, the
/// partition has a leader and at least one follower to replace (rf>=2), and no
/// migration is already in progress for it. The leader is never the outgoing
/// replica. Returns how many migrations started; the caller polls the
/// target's pending count for completion.
fn PlacementState::start_rebalance(
  self : PlacementState,
  table : NodeTable,
  target : String,
  topic_filter : String,
) -> Result[Int32, String] {
  if target.length() == 0 {
    return Err("a rebalance needs a target node address")
  }
  match table.find_address(target) {
    None => return Err("\{target} is not a registered node")
    Some(entry) =>
      if !entry.online {
        return Err("\{target} is not online")
      } else if !(entry.record.role is Spu) {
        return Err("\{target} is not a data node (spu)")
      }
  }
  if self.is_draining(target) ||
    self.is_retiring(target) ||
    self.is_retired(target) {
    return Err(
      "\{target} is draining, retiring or retired and cannot take replicas",
    )
  }
  let mut started = 0
  for rs in self.state.partitions {
    if topic_filter.length() > 0 && rs.partition.topic != topic_filter {
      continue
    }
    if rs.replicas.contains(target) ||
      rs.leader.length() == 0 ||
      rs.replicas.length() <= 1 {
      continue
    }
    let mut busy = false
    for m in self.migrations {
      if m.topic == rs.partition.topic && m.partition == rs.partition.index {
        busy = true
      }
    }
    if busy || self.leader_move_busy(rs.partition.topic, rs.partition.index) {
      continue
    }
    let mut from = ""
    for replica in rs.replicas {
      if replica != rs.leader && from.length() == 0 {
        from = replica
      }
    }
    if from.length() == 0 {
      continue
    }
    self.migrations.push(ReplicaMigration::{
      topic: rs.partition.topic,
      partition: rs.partition.index,
      from,
      to: target,
      auto: false,
      retire: false,
      repair: false,
    })
    started += 1
  }
  if started > 0 {
    self.save()
  }
  Ok(started)
}

///|
/// How many pending learner migrations still target this node.
fn PlacementState::rebalance_pending(
  self : PlacementState,
  target : String,
) -> Int32 {
  let mut n = 0
  for m in self.migrations {
    if m.to == target {
      n += 1
    }
  }
  n
}

///|
/// Withdraws every pending learner migration towards `target` (including one
/// started by a single move-replica). The voting sets were never changed, so
/// there is nothing to roll back. Returns how many were removed.
fn PlacementState::cancel_rebalance(
  self : PlacementState,
  target : String,
) -> Int32 {
  let kept : Array[ReplicaMigration] = []
  let mut removed = 0
  for m in self.migrations {
    if m.to == target {
      removed += 1
    } else {
      kept.push(m)
    }
  }
  self.migrations = kept
  self.save()
  removed
}

///|
/// Advances every pending migration. It switches only when the learner's
/// reported LEO has reached the leader's (the leader must be online), and it
/// aborts a migration that became unsafe (the `from` follower was elected
/// leader meanwhile, or the partition disappeared). The switch itself is one
/// in-place replacement, keeping the leader and the replication factor; the
/// leader rebuilds its progress ledger from the old watermark, so the high
/// watermark cannot move back.
fn PlacementState::tick_replica_migrations(
  self : PlacementState,
  table : NodeTable,
) -> Unit {
  if self.migrations.length() == 0 {
    return
  }
  let kept : Array[ReplicaMigration] = []
  let mut changed = false
  for m in self.migrations {
    let label = "\{m.topic}[\{m.partition}]"
    match self.replica_set_of(m.topic, m.partition) {
      None => {
        note(
          "replica migration aborted: \{label} no longer exists (was \{m.from} -> \{m.to})",
        )
        changed = true
      }
      Some(rs) => {
        if rs.leader.length() == 0 {
          kept.push(m)
          continue
        }
        if rs.leader == m.from {
          note(
            "replica migration aborted: \{label} elected \{m.from} leader meanwhile (learner \{m.to} withdrawn)",
          )
          changed = true
          continue
        }
        if !rs.replicas.contains(m.from) || rs.replicas.contains(m.to) {
          note(
            "replica migration dropped: \{label} replica set changed underneath it (was \{m.from} -> \{m.to})",
          )
          changed = true
          continue
        }
        // Wait for the leader to be visible in the node table: a missing
        // report would read as LEO 0 and let an empty learner switch in too
        // early.
        let leader_online = match table.find_address(rs.leader) {
          Some(entry) => entry.online
          None => false
        }
        if !leader_online {
          kept.push(m)
          continue
        }
        let leader_leo = table.leo_of(rs.leader, m.topic, m.partition)
        let learner_leo = table.leo_of(m.to, m.topic, m.partition)
        if learner_leo < leader_leo {
          kept.push(m)
          continue
        }
        let new_replicas : Array[String] = []
        for replica in rs.replicas {
          if replica == m.from {
            new_replicas.push(m.to)
          } else {
            new_replicas.push(replica)
          }
        }
        let partitions : Array[@cluster.ReplicaSet] = []
        for p in self.state.partitions {
          if p.partition.topic == m.topic && p.partition.index == m.partition {
            partitions.push(@cluster.ReplicaSet::{
              partition: p.partition,
              leader: rs.leader,
              replicas: new_replicas,
            })
          } else {
            partitions.push(p)
          }
        }
        self.state = @cluster.ClusterState::{ partitions, }
        // `m.to` reached the leader's end before the switch, so the learner
        // has everything the old replica set had; note records the operator
        // action's completion.
        note(
          "replica migration complete: \{label} replaced follower \{m.from} with \{m.to} (leader \{rs.leader})",
        )
        changed = true
      }
    }
  }
  self.migrations = kept
  if changed {
    self.save()
  }
}

///|
/// One reconcile tick: observe (online data nodes + declared topics),
/// decide (reconcile), record (apply_actions). Errors are reported
/// once per tick and never take the control plane down — a cluster
/// whose declarations are unsatisfiable (more replicas than nodes) is
/// a configuration to fix, not a crash.
fn PlacementState::tick(self : PlacementState, table : NodeTable) -> Unit {
  // declarations come from the metadata store: the same document the
  // `topic` verbs write, read fresh every tick, which is what makes an
  // operator's change take effect without any event
  let declarations = match list_topics(file_metadata_store(self.data_dir)) {
    Ok(topics) => topics
    Err(e) => {
      note("warning: cannot read topic declarations: \{e}")
      []
    }
  }
  // the pool is "everyone we have ever placed on" plus "everyone
  // present now": a node that goes down keeps its partitions (and so
  // keeps the high watermark honest), while a node that joins becomes
  // eligible to receive one
  let pool : Array[String] = []
  for address in self.assigned {
    if !self.is_retiring(address) && !self.is_retired(address) {
      pool.push(address)
    }
  }
  for node in table.snapshot() {
    if node.role is Spu &&
      !self.is_retiring(node.address) &&
      !self.is_retired(node.address) &&
      !pool.contains(node.address) {
      pool.push(node.address)
    }
  }
  let spus : Array[@cluster.SpuSpec] = []
  for address in pool {
    spus.push(@cluster.SpuSpec::{ id: address, address, })
  }
  let topics : Array[@cluster.TopicSpec] = []
  for decl in declarations {
    topics.push(@cluster.TopicSpec::{
      name: decl.name,
      partitions: decl.partitions,
      replication_factor: decl.replication_factor,
    })
  }
  let spec = @cluster.ClusterSpec::{ topics, spus, }
  match @cluster.reconcile(self.state, spec) {
    Err(e) =>
      // a refused reconcile is a steady state, not an event storm:
      // only say it when the declarations changed
      if declarations.length() != self.declarations.length() {
        note("warning: cannot place partitions: \{e}")
      }
    Ok(actions) =>
      if actions.length() > 0 {
        self.state = @cluster.apply_actions(self.state, actions)
        for action in actions {
          match action {
            @cluster.PlacePartition(partition, replicas) => {
              for replica in replicas {
                if !self.assigned.contains(replica) {
                  self.assigned.push(replica)
                }
              }
              note(
                "placed \{partition.topic}[\{partition.index}] on \{replicas.length()} replica(s): \{format_addresses(replicas)}",
              )
            }
            @cluster.AssignLeader(partition, leader) =>
              note(
                "assigned leader of \{partition.topic}[\{partition.index}]: \{leader}",
              )
            @cluster.RemovePartition(partition) =>
              note("removed \{partition.topic}[\{partition.index}]")
          }
        }
        self.save()
      }
  }
  self.declarations = declarations
  // placement is settled; now the availability question: does every
  // partition still have a living leader?
  self.elect_fallen_leaders(table)
  // controlled leader moves: after the old leader's step-down is proved by
  // heartbeats, nominate the named target (no follower migration overlaps).
  self.tick_leader_moves(table)
  // controlled follower replacements wait for their learner, then switch.
  self.tick_replica_migrations(table)
  // retirements advance after the switch step: evacuate leaders through the
  // drain, then move the node's remaining follower slots, then mark retired.
  self.retire_tick(table)
}

///|
/// How many heartbeats this control plane has received from a draining node,
/// or -1 when the address is not being drained.
fn PlacementState::drain_phase(
  self : PlacementState,
  address : String,
) -> Int32 {
  for pair in self.draining {
    if pair.0 == address {
      return pair.1
    }
  }
  -1
}

///|
fn PlacementState::is_draining(self : PlacementState, address : String) -> Bool {
  self.drain_phase(address) >= 0
}

///|
/// Marks the moment this control plane became active. The SC-HA loop calls
/// this on every transition to ACTIVE; a single-sc node gets it at
/// construction. The node table is empty at that point by construction.
fn PlacementState::on_active(self : PlacementState) -> Unit {
  self.active_since_ms = now_ms()
}

///|
/// Every draining address, for the exclusion list of an election.
fn PlacementState::draining_addresses(self : PlacementState) -> Array[String] {
  let out : Array[String] = []
  for pair in self.draining {
    out.push(pair.0)
  }
  out
}

///|
/// One heartbeat from a node while its drain is active. The first reply
/// after the drain began told it that it is no longer leader; its next
/// heartbeat proves that reply was processed (a node's loop cannot send
/// the next report before adopting the previous one). After the second
/// heartbeat a successor is safe to nominate.
fn PlacementState::observe_heartbeat(
  self : PlacementState,
  address : String,
) -> Unit {
  let updated : Array[(String, Int32)] = []
  for pair in self.draining {
    if pair.0 == address && pair.1 < 2 {
      updated.push((pair.0, pair.1 + 1))
    } else {
      updated.push(pair)
    }
  }
  self.draining = updated
  if self.leader_moves.length() > 0 {
    let moves : Array[LeaderMove] = []
    for lm in self.leader_moves {
      if lm.from == address && lm.beats < 2 {
        moves.push(LeaderMove::{
          topic: lm.topic,
          partition: lm.partition,
          from: lm.from,
          to: lm.to,
          beats: lm.beats + 1,
          auto: lm.auto,
        })
      } else {
        moves.push(lm)
      }
    }
    self.leader_moves = moves
  }
}

///|
/// A replacement for a draining leader that is still alive: it uses the
/// current leader's reported LEO as the yardstick, and excludes every
/// draining node. The candidate must be a currently online data node.
fn PlacementState::handoff_candidate(
  self : PlacementState,
  rs : @cluster.ReplicaSet,
  table : NodeTable,
) -> String? {
  let progress : Array[@replica.ReplicaProgress] = []
  for replica in rs.replicas {
    progress.push(@replica.ReplicaProgress::{
      spu: replica,
      leo: table.leo_of(replica, rs.partition.topic, rs.partition.index),
    })
  }
  let ledger = match @replica.ProgressLedger::new(rs.leader, progress) {
    Ok(ledger) => ledger
    Err(_) => return None
  }
  let excluded = self.draining_addresses()
  excluded.push(rs.leader)
  let policy = @replica.LrsPolicy::{
    max_lag_records: @replica.DEFAULT_MAX_LAG,
  }
  match @replica.elect_candidate_excluding(ledger, policy, excluded) {
    Some(candidate) =>
      match table.find_address(candidate) {
        Some(entry) =>
          if entry.online && entry.record.role is Spu {
            Some(candidate)
          } else {
            None
          }
        None => None
      }
    None => None
  }
}

///|
/// Starts (or reports) an online drain. All-or-nothing on purpose: if any
/// partition this node leads has no eligible online replacement, nothing is
/// marked and the request is refused by name. That keeps the operator's
/// "safe to stop" question from becoming an availability accident.
fn PlacementState::drain_start(
  self : PlacementState,
  address : String,
  table : NodeTable,
) -> Result[Unit, String] {
  let known = self.assigned.contains(address) ||
    table.find_address(address) is Some(_)
  if !known {
    return Err("node \{address} is not known to this control plane")
  }
  if self.is_draining(address) {
    return Ok(())
  }
  for lm in self.leader_moves {
    if lm.from == address {
      return Err(
        "cannot drain \{address}: a leader move is in progress for \{lm.topic}[\{lm.partition}]",
      )
    }
  }
  let mut led = 0
  let blocked : Array[String] = []
  for rs in self.state.partitions {
    if rs.leader == address {
      led += 1
      match self.handoff_candidate(rs, table) {
        Some(_) => ()
        None => blocked.push("\{rs.partition.topic}[\{rs.partition.index}]")
      }
    }
  }
  if blocked.length() > 0 {
    let sb = StringBuilder::new()
    for i, label in blocked {
      if i > 0 {
        sb.write_string(", ")
      }
      sb.write_string(label)
    }
    return Err(
      "cannot drain \{address}: no eligible online replacement for \{sb.to_string()}",
    )
  }
  self.draining.push((address, 0))
  self.save()
  note(
    "draining \{address}: \{led} partition(s) will be handed off after it steps down",
  )
  Ok(())
}

///|
/// Cancels a drain once no handoff is mid-flight. A pending nomination is
/// the one unsafe moment: the candidate may already be promoting itself, so
/// restoring the old leader's view could produce two leaders. Wait for the
/// confirmation (or let the candidate fail) before cancelling.
fn PlacementState::drain_cancel(
  self : PlacementState,
  address : String,
) -> Result[Unit, String] {
  for rs in self.state.partitions {
    if rs.leader == address {
      let label = "\{rs.partition.topic}[\{rs.partition.index}]"
      match self.nomination_of(label) {
        Some(candidate) =>
          return Err(
            "cannot cancel drain of \{address}: handoff of \{label} to \{candidate} is already in progress",
          )
        None => ()
      }
    }
  }
  let was = self.is_draining(address)
  let kept : Array[(String, Int32)] = []
  for pair in self.draining {
    if pair.0 != address {
      kept.push(pair)
    }
  }
  self.draining = kept
  if was {
    self.save()
    note("drain cancelled for \{address}")
  }
  Ok(())
}

///|
fn PlacementState::drain_status(
  self : PlacementState,
  address : String,
) -> @client.NodeDrainStatus {
  let mut led = 0
  let mut pending = 0
  for rs in self.state.partitions {
    if rs.leader == address {
      led += 1
      let label = "\{rs.partition.topic}[\{rs.partition.index}]"
      if self.nomination_of(label) is Some(_) {
        pending += 1
      }
    }
  }
  @client.NodeDrainStatus::{ active: self.is_draining(address), led, pending, }
}

///|
/// Whether a leader move is active for this partition.
fn PlacementState::leader_move_busy(
  self : PlacementState,
  topic : String,
  partition : Int32,
) -> Bool {
  for lm in self.leader_moves {
    if lm.topic == topic && lm.partition == partition {
      return true
    }
  }
  false
}

///|
/// Whether this address is the old leader of an active leader move for the
/// partition. Views hide it, exactly as a drain hides a draining leader.
fn PlacementState::leader_evicting(
  self : PlacementState,
  topic : String,
  partition : Int32,
  leader : String,
) -> Bool {
  for lm in self.leader_moves {
    if lm.topic == topic && lm.partition == partition && lm.from == leader {
      return true
    }
  }
  false
}

///|
/// Whether `target` would be the eligible choice if every other replica were
/// excluded: the LRS rule with one candidate. Used before a leader move starts
/// and again before its nomination, so a lagging target is never promoted.
fn PlacementState::leader_move_target_eligible(
  self : PlacementState,
  rs : @cluster.ReplicaSet,
  target : String,
  table : NodeTable,
) -> Bool {
  let progress : Array[@replica.ReplicaProgress] = []
  for replica in rs.replicas {
    progress.push(@replica.ReplicaProgress::{
      spu: replica,
      leo: table.leo_of(replica, rs.partition.topic, rs.partition.index),
    })
  }
  let ledger = match @replica.ProgressLedger::new(rs.leader, progress) {
    Ok(ledger) => ledger
    Err(_) => return false
  }
  let excluded : Array[String] = []
  for replica in rs.replicas {
    if replica != target {
      excluded.push(replica)
    }
  }
  let policy = @replica.LrsPolicy::{
    max_lag_records: @replica.DEFAULT_MAX_LAG,
  }
  match @replica.elect_candidate_excluding(ledger, policy, excluded) {
    Some(candidate) => candidate == target
    None => false
  }
}

///|
/// Starts a controlled leader move for one partition. The old leader stays in
/// the state but is hidden from views; its heartbeat count proves it stepped
/// down, then `tick_leader_moves` nominates the named target. Refuses a
/// non-replica, offline/draining target, a leader with a migration or drain in
/// progress, or a target that is not caught up under the LRS rule.
fn PlacementState::start_leader_move(
  self : PlacementState,
  topic : String,
  partition : Int32,
  target : String,
  table : NodeTable,
) -> Result[Unit, String] {
  self.start_leader_move_inner(topic, partition, target, table, false)
}

///|
/// The body of `start_leader_move`, with the origin flag set by automatic
/// leader balance.
fn PlacementState::start_leader_move_inner(
  self : PlacementState,
  topic : String,
  partition : Int32,
  target : String,
  table : NodeTable,
  auto : Bool,
) -> Result[Unit, String] {
  let rs = match self.replica_set_of(topic, partition) {
    Some(rs) => rs
    None => return Err("no such partition \{topic}[\{partition}]")
  }
  let label = "\{topic}[\{partition}]"
  if rs.leader.length() == 0 {
    return Err("\{label} has no leader right now")
  }
  if target.length() == 0 {
    return Err("a leader move needs a target node address")
  }
  if target == rs.leader {
    return Err("\{target} is already the leader of \{label}")
  }
  if self.leader_move_busy(topic, partition) {
    return Err("a leader move is already in progress for \{label}")
  }
  if self.migration_busy(topic, partition) {
    return Err(
      "a replica migration is in progress for \{label}; finish or cancel it before moving the leader",
    )
  }
  if self.is_draining(rs.leader) ||
    self.is_retiring(rs.leader) ||
    self.is_retired(rs.leader) {
    return Err(
      "leader \{rs.leader} of \{label} is draining, retiring or retired",
    )
  }
  match self.nomination_of(label) {
    Some(candidate) =>
      return Err(
        "an election for \{label} is already pending (candidate \{candidate})",
      )
    None => ()
  }
  match table.find_address(target) {
    None => return Err("\{target} is not a registered node")
    Some(entry) =>
      if !entry.online {
        return Err("\{target} is not online")
      } else if !(entry.record.role is Spu) {
        return Err("\{target} is not a data node (spu)")
      }
  }
  if !rs.replicas.contains(target) {
    return Err(
      "\{target} is not a replica of \{label}; a leader can only move to a replica",
    )
  }
  match table.find_address(rs.leader) {
    Some(entry) =>
      if !entry.online {
        return Err("leader \{rs.leader} of \{label} is not online")
      }
    None => return Err("leader \{rs.leader} of \{label} is not registered")
  }
  if self.is_draining(target) ||
    self.is_retiring(target) ||
    self.is_retired(target) {
    return Err(
      "\{target} is draining, retiring or retired and cannot take leadership",
    )
  }
  if !self.leader_move_target_eligible(rs, target, table) {
    return Err(
      "\{target} is not a caught-up eligible replica of \{label}; leader move refused",
    )
  }
  self.leader_moves.push(LeaderMove::{
    topic,
    partition,
    from: rs.leader,
    to: target,
    beats: 0,
    auto,
  })
  self.save()
  note(
    "moving leadership of \{label} from \{rs.leader} to \{target} (old leader steps down, then target is nominated)",
  )
  Ok(())
}

///|
fn PlacementState::leader_move_status(
  self : PlacementState,
  topic : String,
  partition : Int32,
) -> @client.LeaderMoveStatus {
  let mut active = false
  let mut target = ""
  for lm in self.leader_moves {
    if lm.topic == topic && lm.partition == partition {
      active = true
      target = lm.to
    }
  }
  let leader = match self.replica_set_of(topic, partition) {
    Some(rs) => rs.leader
    None => ""
  }
  @client.LeaderMoveStatus::{ active, leader, target, }
}

///|
/// Withdraws a leader move before its nomination. Once the target has been
/// offered leadership, cancellation is refused until the confirmation (or its
/// failure) settles, exactly like drain cancel.
fn PlacementState::cancel_leader_move(
  self : PlacementState,
  topic : String,
  partition : Int32,
) -> Result[Unit, String] {
  let label = "\{topic}[\{partition}]"
  if self.nomination_of(label) is Some(candidate) {
    return Err(
      "cannot cancel leader move for \{label}: handoff to \{candidate} is already in progress",
    )
  }
  let kept : Array[LeaderMove] = []
  let mut removed = false
  for lm in self.leader_moves {
    if lm.topic == topic && lm.partition == partition {
      removed = true
    } else {
      kept.push(lm)
    }
  }
  self.leader_moves = kept
  if removed {
    self.save()
    note("leader move cancelled for \{label}")
  }
  Ok(())
}

///|
/// Plans automatic leader moves by leader count: each node's load is how many
/// leader slots it holds (including the current leaders of partitions whose
/// leader is offline, because those slots exist), with active leader moves
/// already credited at their targets. Repeatedly picks the partition with the
/// largest gain: its leader is the most loaded node, and its target is the
/// least loaded online eligible replica that is caught up under the LRS rule.
/// Only a difference of at least two is worth a move. A partition with a
/// pending election, follower migration or leader move is skipped, as is an
/// rf=1 partition (no other replica can lead). Deterministic order: partitions
/// by topic/index, target tie by address; the leader never changes nodes
/// except through the planned move.
fn PlacementState::plan_leader_balance(
  self : PlacementState,
  table : NodeTable,
  topic_filter : String,
  max_moves : Int32,
) -> Array[(String, Int32, String, String)] {
  let out : Array[(String, Int32, String, String)] = []
  if max_moves <= 0 {
    return out
  }
  let load : Map[String, Int32] = {}
  for rs in self.state.partitions {
    if rs.leader.length() > 0 {
      let current = match load.get(rs.leader) {
        Some(v) => v
        None => 0
      }
      load[rs.leader] = current + 1
    }
  }
  for lm in self.leader_moves {
    let from_load = match load.get(lm.from) {
      Some(v) => v
      None => 0
    }
    if from_load > 0 {
      load[lm.from] = from_load - 1
    }
    let to_load = match load.get(lm.to) {
      Some(v) => v
      None => 0
    }
    load[lm.to] = to_load + 1
  }
  let sets = self.state.partitions.copy()
  sets.sort_by(fn(a, b) {
    let t = a.partition.topic.compare(b.partition.topic)
    if t != 0 {
      t
    } else {
      a.partition.index.compare(b.partition.index)
    }
  })
  let mut step = 0
  while step < max_moves {
    let mut best_diff = 1
    let mut best_topic = ""
    let mut best_partition = -1
    let mut best_from = ""
    let mut best_to = ""
    for rs in sets {
      let topic = rs.partition.topic
      let partition = rs.partition.index
      if topic_filter.length() > 0 && topic != topic_filter {
        continue
      }
      if rs.replicas.length() <= 1 || rs.leader.length() == 0 {
        continue
      }
      let leader = rs.leader
      if self.migration_busy(topic, partition) ||
        self.leader_move_busy(topic, partition) ||
        self.is_draining(leader) ||
        self.is_retiring(leader) ||
        self.is_retired(leader) {
        continue
      }
      let mut pending_election = false
      let label = "\{topic}[\{partition}]"
      match self.nomination_of(label) {
        Some(_) => pending_election = true
        None => ()
      }
      if pending_election {
        continue
      }
      let leader_online = match table.find_address(leader) {
        Some(entry) => entry.online && entry.record.role is Spu
        None => false
      }
      if !leader_online {
        continue
      }
      let mut planned = false
      for p in out {
        if p.0 == topic && p.1 == partition {
          planned = true
        }
      }
      if planned {
        continue
      }
      let mut target = ""
      let mut target_load = 0
      for replica in rs.replicas {
        if replica == leader {
          continue
        }
        let eligible = match table.find_address(replica) {
          Some(entry) =>
            entry.online &&
            entry.record.role is Spu &&
            !self.is_draining(replica) &&
            !self.is_retiring(replica) &&
            !self.is_retired(replica)
          None => false
        }
        if !eligible {
          continue
        }
        if !self.leader_move_target_eligible(rs, replica, table) {
          continue
        }
        let l = match load.get(replica) {
          Some(v) => v
          None => 0
        }
        if target.length() == 0 ||
          l < target_load ||
          (l == target_load && replica.compare(target) < 0) {
          target = replica
          target_load = l
        }
      }
      if target.length() == 0 {
        continue
      }
      let from_load = match load.get(leader) {
        Some(v) => v
        None => 0
      }
      let diff = from_load - target_load
      if diff >= 2 && diff > best_diff {
        best_diff = diff
        best_topic = topic
        best_partition = partition
        best_from = leader
        best_to = target
      }
    }
    if best_partition < 0 {
      break
    }
    out.push((best_topic, best_partition, best_from, best_to))
    let fl = match load.get(best_from) {
      Some(v) => v
      None => 0
    }
    let tl = match load.get(best_to) {
      Some(v) => v
      None => 0
    }
    load[best_from] = fl - 1
    load[best_to] = tl + 1
    step += 1
  }
  out
}

///|
/// Starts the planned automatic leader moves, marking them as owned by leader
/// balance. Returns how many actually started and the plan applied.
fn PlacementState::start_leader_balance(
  self : PlacementState,
  table : NodeTable,
  topic_filter : String,
  max_moves : Int32,
) -> (Int32, Array[(String, Int32, String, String)]) {
  let plan = self.plan_leader_balance(table, topic_filter, max_moves)
  let applied : Array[(String, Int32, String, String)] = []
  for p in plan {
    match self.start_leader_move_inner(p.0, p.1, p.3, table, true) {
      Ok(_) => applied.push(p)
      Err(_) => ()
    }
  }
  (applied.length(), applied)
}

///|
/// How many pending automatic leader-balance moves remain.
fn PlacementState::leader_balance_pending(self : PlacementState) -> Int32 {
  let mut n = 0
  for lm in self.leader_moves {
    if lm.auto {
      n += 1
    }
  }
  n
}

///|
/// Withdraws every pending automatic leader move. Explicit move-leader moves
/// stay. All-or-nothing: if any automatic move already has a nomination in
/// flight, nothing is withdrawn and the refusal names the partition.
fn PlacementState::cancel_leader_balance(
  self : PlacementState,
) -> Result[Int32, String] {
  for lm in self.leader_moves {
    if lm.auto {
      let label = "\{lm.topic}[\{lm.partition}]"
      match self.nomination_of(label) {
        Some(candidate) =>
          return Err(
            "cannot cancel leader balance: handoff of \{label} to \{candidate} is already in progress",
          )
        None => ()
      }
    }
  }
  let kept : Array[LeaderMove] = []
  let mut removed = 0
  for lm in self.leader_moves {
    if lm.auto {
      removed += 1
    } else {
      kept.push(lm)
    }
  }
  if removed > 0 {
    self.leader_moves = kept
    self.save()
  }
  Ok(removed)
}

///|
/// Plans offline-replica repair. A partition is eligible when it has an online
/// leader, at least two replicas, no pending election, follower migration or
/// leader move, and at least one non-leader replica whose node is not an
/// online spu in the node table (and is not being retired, which the retirement
/// state machine already evacuates). The offline replica becomes `from`; the
/// replacement is the least loaded online, non-draining, non-retiring spu
/// outside the replica set (tie by address), regardless of LRS membership: a
/// learner catches up from the leader. One repair per partition per plan,
/// earliest partition first, capped by max_moves.
fn PlacementState::plan_repair(
  self : PlacementState,
  table : NodeTable,
  topic_filter : String,
  max_moves : Int32,
) -> Array[(String, Int32, String, String)] {
  let out : Array[(String, Int32, String, String)] = []
  if max_moves <= 0 {
    return out
  }
  let load = self.replica_load()
  let sets = self.state.partitions.copy()
  sets.sort_by(fn(a, b) {
    let t = a.partition.topic.compare(b.partition.topic)
    if t != 0 {
      t
    } else {
      a.partition.index.compare(b.partition.index)
    }
  })
  let mut step = 0
  while step < max_moves {
    let mut picked = false
    for rs in sets {
      if picked {
        continue
      }
      let topic = rs.partition.topic
      let partition = rs.partition.index
      if topic_filter.length() > 0 && topic != topic_filter {
        continue
      }
      if rs.replicas.length() <= 1 || rs.leader.length() == 0 {
        continue
      }
      let leader = rs.leader
      let leader_online = match table.find_address(leader) {
        Some(entry) => entry.online && entry.record.role is Spu
        None => false
      }
      if !leader_online ||
        self.migration_busy(topic, partition) ||
        self.leader_move_busy(topic, partition) {
        continue
      }
      let mut pending_election = false
      match self.nomination_of("\{topic}[\{partition}]") {
        Some(_) => pending_election = true
        None => ()
      }
      if pending_election {
        continue
      }
      let mut planned = false
      for p in out {
        if p.0 == topic && p.1 == partition {
          planned = true
        }
      }
      if planned {
        continue
      }
      let mut from = ""
      for replica in rs.replicas {
        if replica == leader ||
          self.is_retiring(replica) ||
          self.is_retired(replica) {
          continue
        }
        let online = match table.find_address(replica) {
          Some(entry) => entry.online && entry.record.role is Spu
          None => false
        }
        if !online && from.length() == 0 {
          from = replica
        }
      }
      if from.length() == 0 {
        continue
      }
      let mut target = ""
      let mut target_load = 0
      for rec in table.snapshot() {
        if !(rec.role is Spu) {
          continue
        }
        let addr = rec.address
        if rs.replicas.contains(addr) ||
          self.is_draining(addr) ||
          self.is_retiring(addr) ||
          self.is_retired(addr) {
          continue
        }
        let l = match load.get(addr) {
          Some(v) => v
          None => 0
        }
        if target.length() == 0 ||
          l < target_load ||
          (l == target_load && addr.compare(target) < 0) {
          target = addr
          target_load = l
        }
      }
      if target.length() == 0 {
        continue
      }
      out.push((topic, partition, from, target))
      let fl = match load.get(from) {
        Some(v) => v
        None => 0
      }
      let tl = match load.get(target) {
        Some(v) => v
        None => 0
      }
      load[from] = fl - 1
      load[target] = tl + 1
      picked = true
    }
    if !picked {
      break
    }
    step += 1
  }
  out
}

///|
/// Starts the planned offline-replica repairs, marking the migrations as owned
/// by repair. Each entry is re-checked before it is pushed, so a node that
/// came back or a partition that gained migration/election state in the
/// meantime is skipped. Returns how many started and the plan applied.
fn PlacementState::start_repair(
  self : PlacementState,
  table : NodeTable,
  topic_filter : String,
  max_moves : Int32,
) -> (Int32, Array[(String, Int32, String, String)]) {
  let plan = self.plan_repair(table, topic_filter, max_moves)
  let applied : Array[(String, Int32, String, String)] = []
  for p in plan {
    let rs = match self.replica_set_of(p.0, p.1) {
      Some(rs) => rs
      None => continue
    }
    if rs.leader == p.2 ||
      rs.replicas.contains(p.3) ||
      self.migration_busy(p.0, p.1) ||
      self.leader_move_busy(p.0, p.1) {
      continue
    }
    let source_offline = match table.find_address(p.2) {
      Some(entry) => !entry.online
      None => true
    }
    let target_ok = match table.find_address(p.3) {
      Some(entry) =>
        entry.online &&
        entry.record.role is Spu &&
        !self.is_draining(p.3) &&
        !self.is_retiring(p.3) &&
        !self.is_retired(p.3)
      None => false
    }
    if !source_offline || !target_ok {
      continue
    }
    self.migrations.push(ReplicaMigration::{
      topic: p.0,
      partition: p.1,
      from: p.2,
      to: p.3,
      auto: false,
      retire: false,
      repair: true,
    })
    self.save()
    applied.push(p)
  }
  (applied.length(), applied)
}

///|
/// How many pending offline-replica repair migrations remain.
fn PlacementState::repair_pending(self : PlacementState) -> Int32 {
  let mut n = 0
  for m in self.migrations {
    if m.repair {
      n += 1
    }
  }
  n
}

///|
/// Withdraws every pending repair migration. Balance, retirement and explicit
/// moves are left alone.
fn PlacementState::cancel_repair(self : PlacementState) -> Int32 {
  let kept : Array[ReplicaMigration] = []
  let mut removed = 0
  for m in self.migrations {
    if m.repair {
      removed += 1
    } else {
      kept.push(m)
    }
  }
  if removed > 0 {
    self.migrations = kept
    self.save()
  }
  removed
}

///|
/// Advances leader moves. A move whose leader changed (the target confirmed,
/// or an ordinary election took over) is finished; a move whose old leader or
/// target vanished is aborted so the normal leader view/election applies.
/// Once the old leader has shown two heartbeats after its role was withdrawn,
/// the tracked target is nominated if it is still eligible.
fn PlacementState::tick_leader_moves(
  self : PlacementState,
  table : NodeTable,
) -> Unit {
  if self.leader_moves.length() == 0 {
    return
  }
  let kept : Array[LeaderMove] = []
  let mut changed = false
  for lm in self.leader_moves {
    let label = "\{lm.topic}[\{lm.partition}]"
    match self.replica_set_of(lm.topic, lm.partition) {
      None => changed = true
      Some(rs) =>
        if rs.leader != lm.from {
          // the target confirmed (or another election replaced the leader)
          changed = true
        } else if self.nomination_of(label) is Some(_) {
          kept.push(lm)
        } else {
          let from_online = match table.find_address(lm.from) {
            Some(entry) => entry.online
            None => false
          }
          let target_ok = match table.find_address(lm.to) {
            Some(entry) =>
              entry.online &&
              entry.record.role is Spu &&
              rs.replicas.contains(lm.to) &&
              !self.is_draining(lm.to) &&
              !self.is_retiring(lm.to) &&
              !self.is_retired(lm.to)
            None => false
          }
          if !from_online {
            changed = true
            note(
              "leader move for \{label} aborted: old leader \{lm.from} is offline (normal election continues)",
            )
          } else if !target_ok {
            changed = true
            note(
              "leader move for \{label} aborted: target \{lm.to} is no longer an eligible online replica",
            )
          } else if lm.beats >= 2 {
            if self.leader_move_target_eligible(rs, lm.to, table) {
              self.set_nomination(label, lm.to)
              note(
                "offering \{label} to \{lm.to} (planned leader move from \{lm.from})",
              )
              kept.push(lm)
            } else {
              changed = true
              note(
                "leader move for \{label} aborted: target \{lm.to} is no longer caught up",
              )
            }
          } else {
            kept.push(lm)
          }
        }
    }
  }
  if changed || kept.length() != self.leader_moves.length() {
    self.leader_moves = kept
    self.save()
  }
}

///|
/// Whether a node is currently retiring (its leaders and replicas are being
/// evacuated).
fn PlacementState::is_retiring(self : PlacementState, address : String) -> Bool {
  self.retiring.contains(address)
}

///|
/// Whether a node's retirement completed. Retired nodes hold no replicas and
/// are excluded from new placement and balance targets.
fn PlacementState::is_retired(self : PlacementState, address : String) -> Bool {
  self.retired.contains(address)
}

///|
/// The least loaded online spu that can take a replica of `rs`: not already
/// in its replica set, not retiring/retired, and not manually draining. Ties
/// follow the id-sorted node snapshot, so the choice is deterministic. Load
/// comes from the caller's snapshot, already including pending migrations.
fn PlacementState::retire_target_for(
  self : PlacementState,
  rs : @cluster.ReplicaSet,
  table : NodeTable,
  load : Map[String, Int32],
) -> String? {
  let mut best = ""
  let mut best_load = 0
  for rec in table.snapshot() {
    if !(rec.role is Spu) {
      continue
    }
    let addr = rec.address
    if rs.replicas.contains(addr) ||
      self.is_retiring(addr) ||
      self.is_retired(addr) ||
      self.is_draining(addr) {
      continue
    }
    let current = match load.get(addr) {
      Some(v) => v
      None => 0
    }
    if best.length() == 0 || current < best_load {
      best = addr
      best_load = current
    }
  }
  if best.length() > 0 {
    Some(best)
  } else {
    None
  }
}

///|
/// Starts retiring a data node. All-or-nothing preflight: every partition
/// holding the node must have an online leader, at most one replica (a sole
/// replica cannot be evacuated), no migration in progress, a replacement
/// leader candidate when the node leads it, and an online spu outside the
/// replica set for its follower slot. Nothing is marked if any check fails.
/// Leaders are handed off through the existing drain; follower slots are
/// migrated by `retire_tick`.
fn PlacementState::retire_start(
  self : PlacementState,
  address : String,
  table : NodeTable,
) -> Result[Unit, String] {
  if self.is_retired(address) {
    return Err("node \{address} is already retired")
  }
  if self.is_retiring(address) {
    return Ok(())
  }
  let known = self.assigned.contains(address) ||
    table.find_address(address) is Some(_)
  if !known {
    return Err("node \{address} is not known to this control plane")
  }
  match table.find_address(address) {
    Some(entry) =>
      if !(entry.record.role is Spu) {
        return Err("\{address} is not a data node (spu)")
      }
    None => ()
  }
  let blocked : Array[String] = []
  for m in self.migrations {
    if m.to == address {
      blocked.push(
        "\{m.topic}[\{m.partition}] has a learner arriving at this node",
      )
    }
  }
  let mut replicas = 0
  let mut led = 0
  for rs in self.state.partitions {
    if !rs.replicas.contains(address) {
      continue
    }
    replicas += 1
    let label = "\{rs.partition.topic}[\{rs.partition.index}]"
    let leader_online = match table.find_address(rs.leader) {
      Some(entry) => entry.online
      None => false
    }
    if !leader_online {
      blocked.push("\{label} has no online leader")
      continue
    }
    if self.migration_busy(rs.partition.topic, rs.partition.index) {
      blocked.push("\{label} already has a replica migration in progress")
      continue
    }
    if self.leader_move_busy(rs.partition.topic, rs.partition.index) {
      blocked.push("\{label} already has a leader move in progress")
      continue
    }
    if rs.replicas.length() <= 1 {
      blocked.push("\{label} has only this replica")
      continue
    }
    if rs.leader == address {
      led += 1
      match self.handoff_candidate(rs, table) {
        Some(_) => ()
        None =>
          blocked.push(
            "\{label} has no eligible online replacement for its leader",
          )
      }
    }
    let mut has_target = false
    for rec in table.snapshot() {
      if rec.role is Spu &&
        rec.address != address &&
        !rs.replicas.contains(rec.address) &&
        !self.is_retiring(rec.address) &&
        !self.is_retired(rec.address) &&
        !self.is_draining(rec.address) {
        has_target = true
      }
    }
    if !has_target {
      blocked.push("\{label} has no online spu to take its replica")
    }
  }
  if blocked.length() > 0 {
    let sb = StringBuilder::new()
    for i, reason in blocked {
      if i > 0 {
        sb.write_string("; ")
      }
      sb.write_string(reason)
    }
    return Err("cannot retire \{address}: \{sb.to_string()}")
  }
  let was_draining = self.is_draining(address)
  if led > 0 && !was_draining {
    match self.drain_start(address, table) {
      Ok(_) => ()
      Err(e) => return Err(e)
    }
    if !self.retire_drained.contains(address) {
      self.retire_drained.push(address)
    }
  }
  self.retiring.push(address)
  self.save()
  note(
    "retiring \{address}: \{replicas} replica(s), \{led} leader(s) to evacuate (leader handoff then learner follower moves)",
  )
  Ok(())
}

///|
fn PlacementState::retire_status(
  self : PlacementState,
  address : String,
) -> @client.NodeRetireStatus {
  let mut replicas = 0
  let mut led = 0
  for rs in self.state.partitions {
    if rs.replicas.contains(address) {
      replicas += 1
      if rs.leader == address {
        led += 1
      }
    }
  }
  let mut pending = 0
  for m in self.migrations {
    if m.retire && m.from == address {
      pending += 1
    }
  }
  @client.NodeRetireStatus::{
    active: self.is_retiring(address),
    retired: self.is_retired(address),
    replicas,
    led,
    pending,
  }
}

///|
/// Withdraws a retirement before it completes. Only retire-owned learner
/// migrations (from this node) are removed, and only a drain that retirement
/// itself started is cancelled; explicit moves, balance moves and a manual
/// drain stay. A completed retirement cannot be undone here.
fn PlacementState::retire_cancel(
  self : PlacementState,
  address : String,
) -> Result[Unit, String] {
  if self.is_retired(address) {
    return Err("node \{address} is already retired and cannot be un-retired")
  }
  let owns_drain = self.retire_drained.contains(address)
  if owns_drain {
    // drain_cancel refuses while a handoff nomination is pending; doing this
    // first means a refusal leaves the retirement state untouched
    match self.drain_cancel(address) {
      Ok(_) => ()
      Err(e) => return Err(e)
    }
  }
  let kept : Array[ReplicaMigration] = []
  let mut removed = 0
  for m in self.migrations {
    if m.retire && m.from == address {
      removed += 1
    } else {
      kept.push(m)
    }
  }
  self.migrations = kept
  let remaining : Array[String] = []
  for active in self.retiring {
    if active != address {
      remaining.push(active)
    }
  }
  self.retiring = remaining
  let kept_drained : Array[String] = []
  for active in self.retire_drained {
    if active != address {
      kept_drained.push(active)
    }
  }
  self.retire_drained = kept_drained
  self.save()
  note(
    "retirement cancelled for \{address}: withdrew \{removed} retire-owned learner migration(s)",
  )
  Ok(())
}

///|
/// Advances every active retirement. A node with no replica left is marked
/// retired and dropped from drain/ownership state. A node that still leads
/// partitions gets (or keeps) a drain; every follower slot it still holds
/// gets one learner migration towards the least loaded eligible online spu.
/// Each tick retries what is missing, so a control-plane restart resumes and
/// a cancelled migration is restarted while the retirement stays active.
fn PlacementState::retire_tick(
  self : PlacementState,
  table : NodeTable,
) -> Unit {
  if self.retiring.length() == 0 {
    return
  }
  let load = self.replica_load()
  let mut changed = false
  let remaining : Array[String] = []
  for address in self.retiring {
    let mut replicas = 0
    let mut led = 0
    for rs in self.state.partitions {
      if rs.replicas.contains(address) {
        replicas += 1
        if rs.leader == address {
          led += 1
        }
      }
    }
    if replicas == 0 {
      let kept_drains : Array[(String, Int32)] = []
      for pair in self.draining {
        if pair.0 != address {
          kept_drains.push(pair)
        }
      }
      self.draining = kept_drains
      let kept_drained : Array[String] = []
      for active in self.retire_drained {
        if active != address {
          kept_drained.push(active)
        }
      }
      self.retire_drained = kept_drained
      if !self.retired.contains(address) {
        self.retired.push(address)
      }
      changed = true
      note(
        "node \{address} retired: no replicas remain; excluded from new placement and balance targets",
      )
      continue
    }
    remaining.push(address)
    if led > 0 && !self.is_draining(address) {
      match self.drain_start(address, table) {
        Ok(_) => {
          if !self.retire_drained.contains(address) {
            self.retire_drained.push(address)
          }
          changed = true
        }
        Err(_) => ()
      }
    }
    for rs in self.state.partitions {
      if rs.leader == address || !rs.replicas.contains(address) {
        continue
      }
      if rs.replicas.length() <= 1 ||
        self.migration_busy(rs.partition.topic, rs.partition.index) ||
        self.leader_move_busy(rs.partition.topic, rs.partition.index) {
        continue
      }
      let target = match self.retire_target_for(rs, table, load) {
        Some(target) => target
        None => continue
      }
      self.migrations.push(ReplicaMigration::{
        topic: rs.partition.topic,
        partition: rs.partition.index,
        from: address,
        to: target,
        auto: false,
        retire: true,
        repair: false,
      })
      let from_load = match load.get(address) {
        Some(v) => v
        None => 0
      }
      let to_load = match load.get(target) {
        Some(v) => v
        None => 0
      }
      load[address] = from_load - 1
      load[target] = to_load + 1
      changed = true
    }
  }
  if remaining.length() != self.retiring.length() {
    self.retiring = remaining
    changed = true
  }
  if changed {
    self.save()
  }
}

///|
/// Decides who should take a partition whose leader is gone, and
/// offers it to them.
///
/// Who deserves it: the **least lagging eligible replica**
/// (core/replica's `elect_candidate`, which knows the LRS rule and
/// excludes the vanished leader). Eligibility comes from each node's
/// reported LEO — the same numbers the leader used for its watermark,
/// so the election cannot disagree with replication about who was
/// furthest along. When nobody is eligible the partition has no
/// leader, and that steady state is reported once rather than every
/// tick.
///
/// The offer is recorded, not sent: the candidate reads it from the
/// leader reply and confirms after promoting itself. A control plane
/// that dialed data nodes could be blocked by a busy one.
fn PlacementState::elect_fallen_leaders(
  self : PlacementState,
  table : NodeTable,
) -> Unit {
  let online : Array[String] = []
  for node in table.snapshot() {
    if node.role is Spu {
      online.push(node.address)
    }
  }
  self.online = online
  let election_grace = now_ms() - self.active_since_ms < SC_ELECTION_GRACE_MS
  for rs in self.state.partitions {
    let label = "\{rs.partition.topic}[\{rs.partition.index}]"
    // A nomination whose candidate has gone silent before confirming is
    // stale: clear it so an old leader can resume (or a new candidate be
    // offered) instead of hiding the partition forever behind a dead
    // nominee. A live candidate keeps its offer; the leader view stays ""
    // until it confirms, so a returning old leader cannot resume beside it.
    match self.nomination_of(label) {
      Some(candidate) => {
        let candidate_online = match table.find_address(candidate) {
          Some(entry) => entry.online
          None => false
        }
        if !candidate_online {
          self.clear_nomination(label)
        }
      }
      None => ()
    }
    let leader_alive = rs.leader.length() > 0 && online.contains(rs.leader)
    let draining = rs.leader.length() > 0 && self.is_draining(rs.leader)
    if leader_alive && !draining {
      continue // the leader is alive: nothing to decide
    }
    if draining && leader_alive {
      // The leader is up but has been withdrawn from the leader view. Its
      // second heartbeat after that view is proof it has stepped down; only
      // then may a successor be offered. A stopped draining node needs no
      // such proof (its lease already fences it): the ordinary fallen-leader
      // path below handles that case.
      if self.drain_phase(rs.leader) < 2 {
        continue
      }
      match self.handoff_candidate(rs, table) {
        Some(candidate) =>
          if online.contains(candidate) {
            let already = match self.nomination_of(label) {
              Some(current) => current == candidate
              None => false
            }
            if !already {
              self.set_nomination(label, candidate)
              note(
                "offering \{label} to \{candidate} (planned handoff from draining leader \{rs.leader})",
              )
            }
          }
        None =>
          if !self.reported_offline.contains(label) {
            self.reported_offline.push(label)
            note(
              "no eligible replacement for \{label}: its draining leader stepped down and no online replica is caught up",
            )
          }
      }
      continue
    }
    // Activation grace: wait for live nodes to re-report before treating a
    // leader absent from the fresh table as gone.
    if election_grace {
      continue
    }
    // build the ledger from what the nodes themselves reported, so
    // the election reads exactly the facts replication does
    let progress : Array[@replica.ReplicaProgress] = []
    for replica in rs.replicas {
      // the candidate weighting must read *this partition's* progress
      // (P7): a node that is far along on another partition is not
      // therefore a good candidate for this one
      let leo = table.leo_of(replica, rs.partition.topic, rs.partition.index)
      progress.push(@replica.ReplicaProgress::{ spu: replica, leo, })
    }
    // the yardstick is the best *surviving* copy, not the vanished
    // leader's last number: measuring "too far behind" against a node
    // that no longer exists would call every survivor caught up
    let mut yardstick = rs.leader
    let mut best : Int64 = -1L
    for p in progress {
      if p.leo > best {
        best = p.leo
        yardstick = p.spu
      }
    }
    let ledger = match @replica.ProgressLedger::new(yardstick, progress) {
      Ok(ledger) => ledger
      Err(e) => {
        note("warning: cannot weigh candidates for \{label}: \{e}")
        continue
      }
    }
    let policy = @replica.LrsPolicy::{
      max_lag_records: @replica.DEFAULT_MAX_LAG,
    }
    let excluded = self.draining_addresses()
    excluded.push(rs.leader)
    match @replica.elect_candidate_excluding(ledger, policy, excluded) {
      Some(candidate) =>
        if online.contains(candidate) {
          let already = match self.nomination_of(label) {
            Some(current) => current == candidate
            None => false
          }
          if !already {
            self.set_nomination(label, candidate)
            note(
              "offering \{label} to \{candidate} (least lagging eligible replica; previous leader \{rs.leader} is gone)",
            )
          }
        }
      None =>
        if !self.reported_offline.contains(label) {
          self.reported_offline.push(label)
          note(
            "no eligible replica for \{label}: partition is offline (a replica too far behind has no vote)",
          )
        }
    }
  }
}

///|
fn PlacementState::nomination_of(
  self : PlacementState,
  label : String,
) -> String? {
  for pair in self.nominated {
    if pair.0 == label {
      return Some(pair.1)
    }
  }
  None
}

///|
fn PlacementState::set_nomination(
  self : PlacementState,
  label : String,
  candidate : String,
) -> Unit {
  let kept : Array[(String, String)] = []
  for pair in self.nominated {
    if pair.0 != label {
      kept.push(pair)
    }
  }
  kept.push((label, candidate))
  self.nominated = kept
}

///|
fn PlacementState::clear_nomination(
  self : PlacementState,
  label : String,
) -> Unit {
  let kept : Array[(String, String)] = []
  for pair in self.nominated {
    if pair.0 != label {
      kept.push(pair)
    }
  }
  self.nominated = kept
}

///|
/// Accepts a candidate's claim to a partition — but only if this
/// control plane was the one that offered it. That check is what
/// keeps "promotion requires a nomination" true end to end: a node
/// cannot talk its way into leadership, it can only report a
/// promotion that was already authorized.
fn PlacementState::confirm(
  self : PlacementState,
  topic : String,
  partition : Int32,
  candidate : String,
) -> Result[Unit, String] {
  let label = "\{topic}[\{partition}]"
  match self.nomination_of(label) {
    None =>
      return Err(
        "no election was pending for \{label}; \{candidate} promoted itself without a nomination",
      )
    Some(expected) =>
      if expected != candidate {
        return Err("\{label} was offered to \{expected}, not \{candidate}")
      }
  }
  let updated : Array[@cluster.ReplicaSet] = []
  for rs in self.state.partitions {
    if rs.partition.topic == topic && rs.partition.index == partition {
      updated.push(@cluster.ReplicaSet::{
        partition: rs.partition,
        leader: candidate,
        replicas: rs.replicas,
      })
    } else {
      updated.push(rs)
    }
  }
  self.state = @cluster.ClusterState::{ partitions: updated, }
  self.clear_nomination(label)
  let kept : Array[String] = []
  for seen in self.reported_offline {
    if seen != label {
      kept.push(seen)
    }
  }
  self.reported_offline = kept
  self.save()
  note("elected \{candidate} leader of \{label}")
  Ok(())
}

///|
/// The view of one partition: who leads it, who holds it, and who is
/// The partitions a node holds, with the view it needs to act on
/// each: leader, replica set, and any pending nomination. A node that
/// is not in a replica set is not assigned that partition, full stop.
///
/// The leader reported here is "" while its node is offline or draining —
/// the nomination still travels, which is how a candidate learns to take
/// over.
fn PlacementState::assignments_for(
  self : PlacementState,
  address : String,
) -> Array[@client.AssignmentView] {
  let out : Array[@client.AssignmentView] = []
  for rs in self.state.partitions {
    let mut is_learner = false
    for m in self.migrations {
      if m.topic == rs.partition.topic &&
        m.partition == rs.partition.index &&
        m.to == address {
        is_learner = true
      }
    }
    if !rs.replicas.contains(address) && !is_learner {
      continue
    }
    let label = "\{rs.partition.topic}[\{rs.partition.index}]"
    // A learner follows the leader but is not part of the voting set, so it
    // is never offered a nomination.
    let nominated = if is_learner {
      ""
    } else {
      match self.nomination_of(label) {
        Some(candidate) => candidate
        None => ""
      }
    }
    // A draining leader, or one whose takeover is already in progress, must
    // stop looking like a leader. Hiding it on every pending nomination is
    // what makes an SC-HA takeover safe: a surviving old leader that
    // re-registers after a follower was nominated must not re-adopt
    // leadership while that follower may be promoting itself.
    let leader = if nominated.length() == 0 &&
      self.online.contains(rs.leader) &&
      !self.is_draining(rs.leader) &&
      !self.leader_evicting(rs.partition.topic, rs.partition.index, rs.leader) {
      rs.leader
    } else {
      ""
    }
    out.push(@client.AssignmentView::{
      topic: rs.partition.topic,
      partition: rs.partition.index,
      leader,
      replicas: rs.replicas,
      nominated,
    })
  }
  out
}

///|
/// being offered it. The offer rides along because the candidate has
/// to learn about its nomination somehow, and this is the one reply
/// every data node already asks for on every tick.
fn PlacementState::view(
  self : PlacementState,
  topic : String,
  partition : Int32,
) -> @client.PartitionView {
  let label = "\{topic}[\{partition}]"
  let nominated = match self.nomination_of(label) {
    Some(candidate) => candidate
    None => ""
  }
  for rs in self.state.partitions {
    if rs.partition.topic == topic && rs.partition.index == partition {
      // a silent/draining leader, or any leader during a pending takeover,
      // leads nothing: report nobody (the nomination still travels)
      let leader = if nominated.length() == 0 &&
        self.online.contains(rs.leader) &&
        !self.is_draining(rs.leader) &&
        !self.leader_evicting(rs.partition.topic, rs.partition.index, rs.leader) {
        rs.leader
      } else {
        ""
      }
      return @client.PartitionView::{
        leader,
        replicas: rs.replicas,
        nominated,
      }
    }
  }
  @client.PartitionView::{ leader: "", replicas: [], nominated, }
}

///|
fn format_addresses(addresses : Array[String]) -> String {
  let sb = StringBuilder::new()
  for i, address in addresses {
    if i > 0 {
      sb.write_string(",")
    }
    sb.write_string(address)
  }
  sb.to_string()
}

///|
/// Reads a publish payload: either a bare spec document (the pre-P37 shape,
/// meaning upsert) or the envelope the current CLI sends. Accepting both keeps
/// an older client working and keeps the meaning it had.
fn parse_publish_payload(
  text : String,
) -> Result[(String, PublishMode, String?), String] {
  let doc = @json.parse(text[0:text.length()]) catch {
    _ => return Ok((text, PublishMode::Upsert, None))
  }
  let mode = match doc.value("mode") {
    Some(String(mode)) => mode
    _ => return Ok((text, PublishMode::Upsert, None))
  }
  let document = match doc.value("document") {
    Some(String(document)) => document
    _ => return Err("a publish envelope needs a \"document\" string")
  }
  let plan_id = match doc.value("plan_id") {
    None => None
    Some(String(id)) => Some(id)
    Some(_) => return Err("a publish envelope's \"plan_id\" must be a string")
  }
  match mode {
    "upsert" => Ok((document, PublishMode::Upsert, plan_id))
    "replace" => Ok((document, PublishMode::Replace, plan_id))
    "set" => Ok((document, PublishMode::Set, plan_id))
    _ => Err("unknown publish mode \{mode} (upsert, replace or set)")
  }
}
