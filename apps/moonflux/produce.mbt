// SPDX-License-Identifier: Apache-2.0
// produce: file Source -> RecordBatch -> topic log (local or remote).

///|
/// A trace-context header value is forwarded as an HTTP header by the
/// callout/sink path, so a CR/LF from untrusted input must never get that
/// far. The names are a closed set at the forwarding sites.
fn trace_header_value_ok(value : String) -> Bool {
  if value.length() == 0 {
    return false
  }
  for i = 0; i < value.length(); i = i + 1 {
    let ch = value.unsafe_get(i)
    if ch == '\r' || ch == '\n' {
      return false
    }
  }
  true
}

///|
/// The trace headers a `produce` attaches to every record in its file. The
/// caller must pass only validated values; the variants are optional.
fn trace_context_headers(
  flags : Flags,
) -> Result[Array[(Bytes, Bytes)], String] {
  let out : Array[(Bytes, Bytes)] = []
  match flags.get("traceparent") {
    Some(text) =>
      if !@protocol.valid_traceparent(text) {
        return Err(
          "--traceparent must be W3C traceparent (00-<32 lowercase hex>-<16 lowercase hex>-<2 lowercase hex flags>)",
        )
      } else {
        out.push((@utf8.encode("traceparent"), @utf8.encode(text)))
      }
    None => ()
  }
  match flags.get("tracestate") {
    Some(text) =>
      if !trace_header_value_ok(text) {
        return Err("--tracestate must be a non-empty single-line value")
      } else {
        out.push((@utf8.encode("tracestate"), @utf8.encode(text)))
      }
    None => ()
  }
  match flags.get("baggage") {
    Some(text) =>
      if !trace_header_value_ok(text) {
        return Err("--baggage must be a non-empty single-line value")
      } else {
        out.push((@utf8.encode("baggage"), @utf8.encode(text)))
      }
    None => ()
  }
  Ok(out)
}

///|
fn cmd_produce(argv : Array[String]) -> Unit {
  let flags = parse_flags(argv)
  let trace_headers = match trace_context_headers(flags) {
    Ok(headers) => headers
    Err(e) => fail(e)
  }
  let topic = flags.require("topic")
  let file = flags.require("file")
  let key_mode = match flags.get("key") {
    Some(key) =>
      match flags.get("key-separator") {
        Some(_) => fail("--key and --key-separator are mutually exclusive")
        None => @connectors.ConstKey(@utf8.encode(key[0:key.length()]))
      }
    None =>
      match flags.get("key-separator") {
        Some(sep) =>
          if sep.length() == 0 {
            fail("--key-separator must not be empty")
          } else {
            @connectors.SplitAt(sep)
          }
        None => @connectors.NoKey
      }
  }
  let partition = match flags.get("partition") {
    Some(text) =>
      match
        (Ok(@string.parse_int(text[0:text.length()])) catch { e => Err(e) }) {
        Ok(n) if n >= 0 => n
        _ => fail("--partition expects a non-negative integer, got \{text}")
      }
    None => 0
  }
  // The ack means "on the leader's disk", not "on every replica": a
  // failover to a lagging replica truncates an acked-but-unreplicated
  // tail (docs/production-readiness.md §3.11). `--acks quorum` waits for a
  // majority of the replica set; `--wait-committed` / `--acks all` waits for
  // the watermark, which requires every replica.
  let wait_committed_flag = flags.get("wait-committed") is Some(_)
  let (wait_committed, wait_quorum) = match flags.get("acks") {
    Some("leader") =>
      if wait_committed_flag {
        fail("--acks leader conflicts with --wait-committed")
      } else {
        (false, false)
      }
    Some("quorum") =>
      if wait_committed_flag {
        fail(
          "--acks quorum conflicts with --wait-committed (use --acks all to wait for every replica)",
        )
      } else {
        (false, true)
      }
    Some("all") => (true, false)
    Some(other) => fail("--acks expects leader, quorum or all, got \{other}")
    None => (wait_committed_flag, false)
  }
  let wait_ms = match flags.get("wait-ms") {
    Some(text) =>
      match
        (Ok(@string.parse_int(text[0:text.length()])) catch { e => Err(e) }) {
        Ok(n) if n > 0 => n
        _ => fail("--wait-ms expects a positive integer, got \{text}")
      }
    None => 5000
  }
  match flags.get("remote") {
    Some(addr) =>
      produce_remote(
        topic,
        partition,
        file,
        key_mode,
        addr,
        client_token(flags),
        tls_options(flags),
        wait_committed,
        wait_quorum,
        wait_ms,
        trace_headers,
      )
    None => {
      let data_dir = flags.get("data-dir") |> unwrap_or(".moonflux-data")
      produce_local(
        topic, file, key_mode, data_dir, wait_committed, wait_quorum, trace_headers,
      )
    }
  }
}

///|
fn unwrap_or(opt : String?, fallback : String) -> String {
  match opt {
    Some(v) => v
    None => fallback
  }
}

///|
/// The produce file source goes through the shared connector shaping
/// rule (same text shaping — CRLF trimming included — as the pipeline
/// path; no duplicate implementation), plus the key mode and the skip
/// count the keyed modes must report.
fn file_records(
  path : String,
  key_mode : @connectors.KeyMode,
  trace_headers : Array[(Bytes, Bytes)],
) -> Result[Array[@protocol.Record], String] {
  let shaped = match
    @connectors.file_records_keyed(
      path,
      @env.now().reinterpret_as_int64(),
      key_mode,
    ) {
    Ok(shaped) => shaped
    Err(e) => return Err(e)
  }
  if shaped.skipped > 0 {
    warn(
      "warning: skipped \{shaped.skipped} line(s) without the key separator\n",
    )
  }
  if trace_headers.length() == 0 {
    return Ok(shaped.records)
  }
  let out : Array[@protocol.Record] = []
  for record in shaped.records {
    let headers : Array[(Bytes, Bytes)] = []
    for header in record.headers {
      headers.push(header)
    }
    for header in trace_headers {
      headers.push(header)
    }
    out.push(@protocol.Record::{
      timestamp: record.timestamp,
      key: record.key,
      value: record.value,
      headers,
    })
  }
  Ok(out)
}

///|
fn produce_local(
  topic : String,
  file : String,
  key_mode : @connectors.KeyMode,
  data_dir : String,
  wait_committed : Bool,
  wait_quorum : Bool,
  trace_headers : Array[(Bytes, Bytes)],
) -> Unit {
  let records = match file_records(file, key_mode, trace_headers) {
    Ok(records) => records
    Err(e) => fail(e)
  }
  let log = match open_topic_log(data_dir, topic) {
    Ok(log) => log
    Err(e) => fail(e)
  }
  // the same chunking the wire path does, for the same reason: the
  // kernel refuses a batch over `MAX_BATCH_BYTES` (`BatchTooLarge`), and
  // a 20 MiB file used to hit that wall on the local path while the
  // remote path had already learned to split it (P15). One rule for
  // both directions: a file is as big as the operator wants, a frame
  // is not.
  let batches = @protocol.split_batches(records, @client.PRODUCE_CHUNK_BYTES)
  let mut first : Int64 = 0L
  let mut total = 0
  for index, batch in batches {
    let base = match log.append(batch) {
      Ok(base) => base
      Err(e) => fail("append: \{e}")
    }
    if index == 0 {
      first = base
    }
    total += batch.length()
  }
  println(
    "produced \{total} records to topic \{topic} at offsets \{first}..\{first + total.to_int64()} (log end \{log.high_watermark()})",
  )
  // a single-replica log is committed at its own end: the flag is a
  // no-op here, but saying so keeps the two paths from meaning different
  // things under the same flag name
  if wait_committed {
    println(
      "committed: watermark \{log.high_watermark()} covers offsets \{first}..\{first + total.to_int64()} (single replica)",
    )
  }
  if wait_quorum {
    println(
      "quorum-acked: 1 of 1 replicas (quorum 1) are durable through offsets \{first}..\{first + total.to_int64()} (single replica)",
    )
  }
  cli_exit(0)
}

///|
/// Turns the produce ack into "committed": waits until the replicated
/// prefix — the watermark every replica has confirmed — covers the batch.
/// The ack alone is the leader's local durable append, so a failover to a
/// lagging replica can truncate it; this is the wait that removes that
/// window for callers that ask for it.
fn wait_for_committed(
  addr : String,
  topic : String,
  partition : Int32,
  target : Int64,
  wait_ms : Int32,
  token : String?,
  tls : TlsOptions?,
) -> Result[Int64, String] {
  let link = PeerLink::{ token, tls, }
  let ask = @client.encode_partition_ref(@client.PartitionRef::{
    topic,
    partition,
  })
  // a monotonic clock: a wall-clock jump must not shorten or extend the wait
  let deadline = cli_now_us() + wait_ms.to_int64() * 1000L
  let mut hw : Int64 = -1L
  let mut leo : Int64 = -1L
  let mut last = ""
  while true {
    match control_call_secure(addr, @client.CMD_OFFSET_INFO, ask, link) {
      Ok(payload) =>
        match @client.decode_offset_info(payload) {
          Ok((h, l)) => {
            hw = h
            leo = l
            if h >= target {
              return Ok(h)
            }
          }
          Err(e) => last = "offset info: \{e}"
        }
      // a leader change or a dropped link is not the answer; keep asking
      // until the deadline, and report the last reason if it expires
      Err(e) => last = e
    }
    if cli_now_us() >= deadline {
      let detail = if last == "" { "" } else { " (\{last})" }
      return Err(
        "not committed after \{wait_ms} ms: hw=\{hw} leo=\{leo}, the batch ends at \{target}; a lagging or dead replica keeps the watermark below it\{detail}",
      )
    }
    cli_sleep_ms(50)
  } nobreak {
    Err("unreachable: the wait loop returns on success or on the deadline")
  }
}

///|
/// Turns the leader-local ack into a majority-durable ack: asks the leader how
/// many replica-set members have reached the batch end. The denominator is the
/// whole voting set, so a minority can be offline without blocking the write.
fn wait_for_quorum(
  addr : String,
  topic : String,
  partition : Int32,
  target : Int64,
  wait_ms : Int32,
  token : String?,
  tls : TlsOptions?,
) -> Result[(Int64, Int64, Int64, Int64), String] {
  let link = PeerLink::{ token, tls, }
  let ask = @client.encode_ack_query(@client.AckQuery::{
    topic,
    partition,
    target,
  })
  let deadline = cli_now_us() + wait_ms.to_int64() * 1000L
  let mut acked : Int64 = -1L
  let mut quorum : Int64 = -1L
  let mut replicas : Int64 = -1L
  let mut leader_leo : Int64 = -1L
  let mut last = ""
  while true {
    match control_call_secure(addr, @client.CMD_ACK_INFO, ask, link) {
      Ok(payload) =>
        match @client.decode_ack_info(payload) {
          Ok(info) => {
            acked = info.acked
            quorum = info.quorum
            replicas = info.replicas
            leader_leo = info.leader_leo
            if info.replicas > 0L && info.acked >= info.quorum {
              return Ok(
                (info.leader_leo, info.acked, info.quorum, info.replicas),
              )
            }
          }
          Err(e) => last = "ack info: \{e}"
        }
      Err(e) => last = e
    }
    if cli_now_us() >= deadline {
      let detail = if last == "" { "" } else { " (\{last})" }
      return Err(
        "not quorum-acked after \{wait_ms} ms: acked=\{acked} of replicas=\{replicas} (quorum=\{quorum}), leader leo=\{leader_leo}, the batch ends at \{target}\{detail}",
      )
    }
    cli_sleep_ms(50)
  } nobreak {
    Err(
      "unreachable: the quorum wait loop returns on success or on the deadline",
    )
  }
}

///|
fn produce_remote(
  topic : String,
  partition : Int32,
  file : String,
  key_mode : @connectors.KeyMode,
  addr : String,
  token : String?,
  tls : TlsOptions?,
  wait_committed : Bool,
  wait_quorum : Bool,
  wait_ms : Int32,
  trace_headers : Array[(Bytes, Bytes)],
) -> Unit {
  let records = match file_records(file, key_mode, trace_headers) {
    Ok(records) => records
    Err(e) => fail(e)
  }
  let (host, port) = parse_listen_addr(addr)
  let producer = match connect_producer_transport(host, port, token, tls) {
    Ok(producer) => producer
    Err(e) => fail("connect \{host}:\{port}: \{e}")
  }
  let produced = if partition == 0 {
    producer.send(topic, records)
  } else {
    producer.send_partition(topic, partition, records)
  }
  match produced {
    Ok((base, count)) => {
      println(
        "produced \{count} records to topic \{topic}[\{partition}] at offsets \{base}..\{base + count.to_int64()}",
      )
      if wait_committed {
        let target = base + count.to_int64()
        match
          wait_for_committed(
            addr, topic, partition, target, wait_ms, token, tls,
          ) {
          Ok(hw) =>
            println(
              "committed: watermark \{hw} covers offsets \{base}..\{target}",
            )
          Err(e) => fail("produce --wait-committed: \{e}")
        }
      }
      if wait_quorum {
        let target = base + count.to_int64()
        match
          wait_for_quorum(addr, topic, partition, target, wait_ms, token, tls) {
          Ok((leader_leo, acked, quorum, replicas)) =>
            println(
              "quorum-acked: \{acked} of \{replicas} replicas (quorum \{quorum}) are durable through offsets \{base}..\{target}; leader leo \{leader_leo}",
            )
          Err(e) => fail("produce --acks quorum: \{e}")
        }
      }
    }
    Err(e) => fail("send: \{e}")
  }
  producer.close()
  cli_exit(0)
}
