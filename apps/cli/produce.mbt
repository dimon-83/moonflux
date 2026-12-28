// SPDX-License-Identifier: Apache-2.0
// produce: file Source -> RecordBatch -> topic log (local or remote).

///|
fn cmd_produce(argv : Array[String]) -> Unit {
  let flags = parse_flags(argv)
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
  // tail (docs/production-readiness.md §3.11). `--wait-committed` turns
  // the ack into the stronger statement by waiting for the watermark.
  let wait_committed = flags.get("wait-committed") is Some(_)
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
        wait_ms,
      )
    None => {
      let data_dir = flags.get("data-dir") |> unwrap_or(".moonflux-data")
      produce_local(topic, file, key_mode, data_dir, wait_committed)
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
  Ok(shaped.records)
}

///|
fn produce_local(
  topic : String,
  file : String,
  key_mode : @connectors.KeyMode,
  data_dir : String,
  wait_committed : Bool,
) -> Unit {
  let records = match file_records(file, key_mode) {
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
fn produce_remote(
  topic : String,
  partition : Int32,
  file : String,
  key_mode : @connectors.KeyMode,
  addr : String,
  token : String?,
  tls : TlsOptions?,
  wait_committed : Bool,
  wait_ms : Int32,
) -> Unit {
  let records = match file_records(file, key_mode) {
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
    }
    Err(e) => fail("send: \{e}")
  }
  producer.close()
  cli_exit(0)
}
