// SPDX-License-Identifier: Apache-2.0
// A stable TCP entry point for an SC-HA pair.
//
// This is a byte-forwarding gateway, not a virtual IP and not consensus. It
// reads the active holder from the shared HA directory's sc-lease.json, opens
// an upstream connection to that control plane for each client, and copies
// bytes both ways. When the lease holder changes it closes existing pairs so
// clients reconnect through the same stable address and reach the new active
// SC. TLS and MFS authentication stay end to end: the gateway never parses or
// terminates them.
//
// Boundaries (stated where the code is, not only in docs): the lease file is
// the only discovery source, so the gateway must be able to read the same
// shared data dir as the SCs; connecting upstream is a blocking connect (the
// SC is normally local); each direction buffers at most GATEWAY_HIGH_WATER
// bytes and stops reading that side until it drains. A real L4 VIP is an
// external deployment component.

///|
const GATEWAY_HIGH_WATER : Int32 = 1048576

///|
const GATEWAY_MAX_PIPES : Int32 = 60

///|
struct GatewayPipe {
  client : @net.TcpStream
  upstream : @net.TcpStream
  mut client_to_up : Bytes
  mut up_to_client : Bytes
  mut closed : Bool
}

///|
fn GatewayPipe::close(self : GatewayPipe) -> Unit {
  if self.closed {
    return
  }
  self.closed = true
  let _ = self.client.close()
  let _ = self.upstream.close()
}

///|
fn gateway_append(existing : Bytes, extra : Bytes) -> Bytes {
  if existing.length() == 0 {
    return extra
  }
  let buf = @buffer.Buffer::Buffer()
  buf.write_bytes(existing)
  buf.write_bytes(extra)
  buf.to_bytes()
}

///|
fn gateway_flush(pipe : GatewayPipe) -> Unit {
  if pipe.closed {
    return
  }
  if pipe.client_to_up.length() > 0 {
    match pipe.upstream.send_some(pipe.client_to_up) {
      Ok(n) =>
        if n > 0 {
          pipe.client_to_up = pipe.client_to_up[n:pipe.client_to_up.length()].to_owned()
        }
      Err(_) => {
        pipe.close()
        return
      }
    }
  }
  if pipe.up_to_client.length() > 0 {
    match pipe.client.send_some(pipe.up_to_client) {
      Ok(n) =>
        if n > 0 {
          pipe.up_to_client = pipe.up_to_client[n:pipe.up_to_client.length()].to_owned()
        }
      Err(_) => {
        pipe.close()
        return
      }
    }
  }
}

///|
/// Splits an SC address without aborting the gateway on a malformed lease.
fn gateway_split_addr(addr : String) -> Result[(String, Int32), String] {
  match addr.rev_split_once(":") {
    Some((host, port)) =>
      match
        (Ok(@string.parse_int(port[0:port.length()])) catch { e => Err(e) }) {
        Ok(port) if port > 0 && port <= 65535 => Ok((host.to_owned(), port))
        _ => Err("bad control-plane port in '\{addr}'")
      }
    None => Err("control-plane address '\{addr}' is not host:port")
  }
}

///|
/// `moonflux gateway --listen host:port --ha-dir DIR [--max-connections N]`
fn cmd_gateway(argv : Array[String]) -> Unit {
  let flags = parse_flags(argv)
  let listen = flags.require("listen")
  let ha_dir = flags.require("ha-dir")
  let max_pipes = match flags.get("max-connections") {
    Some(text) =>
      match
        (Ok(@string.parse_int(text[0:text.length()])) catch { e => Err(e) }) {
        Ok(n) if n > 0 && n <= 60 => n
        _ =>
          fail(
            "--max-connections for the gateway must be 1..60 (the poll descriptor limit)",
          )
      }
    None => GATEWAY_MAX_PIPES
  }
  let (host, port) = parse_listen_addr(listen)
  let listener = match @net.TcpListener::bind_listen(host, port) {
    Ok(listener) => listener
    Err(e) => fail("gateway bind \{listen}: \{e}")
  }
  cli_install_term_handler()
  note(
    "gateway listening on \{listen}; routing to the active SC named by \{ha_dir}/sc-lease.json",
  )
  let mut parts : Array[GatewayPipe] = []
  let mut active_addr = ""
  let mut last_lease_check = -1000L
  let buf : FixedArray[Byte] = FixedArray::make(65536, b'\x00')
  while cli_term_requested() == 0 {
    let now = now_ms()
    if now - last_lease_check >= 100L {
      last_lease_check = now
      let next = match read_lease(ha_dir) {
        Ok(Some(lease)) => lease.holder
        _ => ""
      }
      if next != active_addr {
        let old = active_addr
        active_addr = next
        for pipe in parts {
          pipe.close()
        }
        if next.length() == 0 {
          warn(
            "gateway: no readable active control plane lease in \{ha_dir}; new connections will be closed\n",
          )
        } else if old.length() > 0 {
          note(
            "gateway: active control plane moved from \{old} to \{next}; closed existing pairs",
          )
        } else {
          note("gateway: active control plane is \{next}")
        }
      }
    }
    // Drop closed pairs first, then try to drain the remaining buffers.
    let live : Array[GatewayPipe] = []
    for pipe in parts {
      if !pipe.closed {
        live.push(pipe)
      }
    }
    parts = live
    for pipe in parts {
      gateway_flush(pipe)
    }
    // Compaction again: a failed flush may have closed a pipe.
    let open : Array[GatewayPipe] = []
    for pipe in parts {
      if !pipe.closed {
        open.push(pipe)
      }
    }
    parts = open
    let fds : Array[Int32] = [listener.raw_fd()]
    let owners : Array[(Int32, Bool)] = [(-1, false)]
    for i, pipe in parts {
      if pipe.client_to_up.length() < GATEWAY_HIGH_WATER {
        fds.push(pipe.client.raw_fd())
        owners.push((i, false))
      }
      if pipe.up_to_client.length() < GATEWAY_HIGH_WATER {
        fds.push(pipe.upstream.raw_fd())
        owners.push((i, true))
      }
    }
    let ready = match @net.poll_fds(fds, 10, false) {
      Ok(ready) => ready
      Err(e) => {
        warn("gateway poll: \{e}\n")
        continue
      }
    }
    for idx in ready {
      if idx == 0 {
        if parts.length() < max_pipes {
          match listener.accept() {
            Ok(client) => {
              if active_addr.length() == 0 {
                let _ = client.close()
                continue
              }
              let (up_host, up_port) = match gateway_split_addr(active_addr) {
                Ok(addr) => addr
                Err(e) => {
                  warn("gateway: \{e}\n")
                  let _ = client.close()
                  continue
                }
              }
              match @net.TcpStream::connect(up_host, up_port) {
                Ok(upstream) => {
                  let _ = client.set_nonblocking(true)
                  let _ = upstream.set_nonblocking(true)
                  parts.push(GatewayPipe::{
                    client,
                    upstream,
                    client_to_up: b"",
                    up_to_client: b"",
                    closed: false,
                  })
                }
                Err(e) => {
                  warn("gateway: connect \{active_addr}: \{e}\n")
                  let _ = client.close()
                }
              }
            }
            Err(_) => ()
          }
        }
      } else {
        let (pi, from_up) = owners[idx]
        if pi >= 0 && pi < parts.length() {
          let pipe = parts[pi]
          if !pipe.closed {
            let source = if from_up { pipe.upstream } else { pipe.client }
            match source.recv_some(buf, buf.length()) {
              Ok(0) => pipe.close()
              Ok(n) => {
                let got = Bytes::from_array(buf[:n])
                if from_up {
                  pipe.up_to_client = gateway_append(pipe.up_to_client, got)
                } else {
                  pipe.client_to_up = gateway_append(pipe.client_to_up, got)
                }
              }
              Err(_) => pipe.close()
            }
          }
        }
      }
    }
    for pipe in parts {
      gateway_flush(pipe)
    }
  }
  for pipe in parts {
    pipe.close()
  }
  let _ = listener.close()
  cli_exit(0)
}

///|
/// `gateway` is deliberately its own process: an SC that cannot serve must not
/// take the stable entry point down with it.
