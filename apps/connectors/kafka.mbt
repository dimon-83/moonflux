// SPDX-License-Identifier: Apache-2.0
// Kafka connector (P20): the interoperability client.
//
// Kafka is an interoperability endpoint, not a reference system: this
// file speaks *Kafka's* wire protocol so a moonflux pipeline can sit
// beside real Kafka brokers, and it changes nothing about moonflux's
// own semantics (AGENTS §7 — a peer's assumptions are not our spec).
// It is hand-rolled for the same reason the MQTT client is: the
// dependency rule makes a protocol client the platform's own
// capability, and the record batch format is a documented binary
// structure, not a library feature.
//
// Pinned protocol versions (non-flexible encodings, no tagged fields).
// The layouts below were taken from the Kafka protocol definitions and
// cross-checked field by field against kafka-python 3.0.11 during
// development (a development-time reference only — not a dependency,
// not a gate):
//
//   ApiVersions v0 (key 18)   Metadata v1 (key 3)   ListOffsets v1 (key 2)
//   Produce v3 (key 0)        Fetch v4 (key 1)
//   SaslHandshake v0 (key 17) only when the URL asks for sasl=plain
//
// The client probes ApiVersions first and refuses a broker whose
// supported range excludes our versions: a clear error at connect beats
// a mis-parse at 3 a.m.
//
// Boundaries, written as boundaries rather than TODOs: compression is
// gzip only (other codecs are refused by name); without `?group=NAME` the
// read offset lives in this process, while with it the source joins the
// group's custom single-partition protocol, heartbeats, fetches committed
// offsets and commits after processing (at-least-once; no LeaveGroup on
// process exit); no idempotence/transactions (producer_id = -1); TLS only
// through `kafkas://` with an explicit CA, SASL only PLAIN and only over
// TLS, acks 0/1/all (default 1), record headers preserved, partition 0
// unless the URL says otherwise.

///|
/// Where a kafka source starts reading. `Earliest`/`Latest` resolve
/// through ListOffsets (timestamp -2 / -1); `At` is an explicit offset.
#derive(Debug, Eq, Show)
pub(all) enum KafkaFrom {
  Earliest
  Latest
  At(Int64)
}

///|
/// A parsed `kafka[s]://[user:pass@]host:port/topic` URL with partition/from/
/// compression, TLS CA, SASL/PLAIN, acks and consumer-group options. The
/// topic is the URL's path; the bootstrap address is host:port (default 9092
/// plain, 9093 TLS).
#derive(Debug)
pub(all) struct KafkaUrl {
  host : String
  port : Int32
  topic : String
  partition : Int32
  /// `?partitions=0,1,2`: explicit multi-partition source selection. Empty
  /// means the historical single `partition` field. Sinks and `partition`
  /// combination are refused.
  partitions : Array[Int32]
  from : KafkaFrom
  /// `?compression=gzip` (P25): outgoing batches carry the gzip
  /// container, the codec real brokers' producers use. Absent means
  /// uncompressed — the byte-identical default P20's gate pins.
  gzip : Bool
  /// `kafkas://`: TLS with an explicit trust anchor (`?ca=`). There is no
  /// implicit system store and no plaintext fallback.
  tls : Bool
  ca : String
  /// `?sasl=plain`, with userinfo credentials (the only supported mechanism).
  sasl : String?
  user : String?
  password : String?
  /// Produce acks: 0 = fire and forget, 1 = leader (default), -1 = all ISR.
  acks : Int32
  /// `?idempotent=true`: opt in to Kafka's idempotent producer protocol
  /// (InitProducerId + producerId/epoch/sequence in every batch). Requires
  /// acks=all and a sink; the broker deduplicates retried batches.
  idempotent : Bool
  /// `?transactional=true&transactional_id=ID` (a sink option, C5b): a Kafka
  /// transactional producer. Each flush is one Kafka transaction:
  /// InitProducerId(transactional_id) -> AddPartitionsToTxn -> Produce with
  /// the transactional bit -> EndTxn(commit). Requires acks=all; a broker
  /// that does not advertise AddPartitionsToTxn v0 / EndTxn v0 is refused at
  /// connect time. This is Kafka's own transaction, not Moonflux's.
  transactional : Bool
  transactional_id : String?
  /// `?isolation=read_committed|read_uncommitted` (a source option, C5b):
  /// the Fetch v4 isolation_level byte. `read_committed` (1) asks the broker
  /// to hide records of aborted and still-open Kafka transactions.
  isolation : String?
  /// `?group=NAME`: join a Kafka consumer group. Without it, offsets are
  /// process memory only (the original P20 behavior).
  group : String?
  session_timeout_ms : Int32
  rebalance_timeout_ms : Int32
  heartbeat_ms : Int32
}

///|
pub fn parse_kafka_url(url : String) -> Result[KafkaUrl, String] {
  let (tls, skip) = if url.has_prefix("kafkas://") {
    (true, 9)
  } else if url.has_prefix("kafka://") {
    (false, 8)
  } else {
    return Err("url must start with kafka:// or kafkas://")
  }
  let rest = url[skip:url.length()].to_owned()
  let (authority_and_topic, query) = match rest.split_once("?") {
    Some((head, query)) => (head.to_owned(), query.to_owned())
    None => (rest, "")
  }
  let (authority, topic) = match authority_and_topic.split_once("/") {
    Some((authority, topic)) => (authority.to_owned(), topic.to_owned())
    None => return Err("kafka url needs a topic: kafka://host:port/topic")
  }
  if authority.length() == 0 || topic.length() == 0 {
    return Err(
      "kafka url needs both an authority and a topic: kafka://host:port/topic",
    )
  }
  let (userinfo, hostport) = match authority.split_once("@") {
    Some((userinfo, hostport)) =>
      (Some(userinfo.to_owned()), hostport.to_owned())
    None => (None, authority)
  }
  let (user, password) = match userinfo {
    Some(info) =>
      match info.split_once(":") {
        Some((user, password)) =>
          (Some(user.to_owned()), Some(password.to_owned()))
        None => (Some(info), None)
      }
    None => (None, None)
  }
  let (host, port) = match hostport.rev_split_once(":") {
    Some((host, port)) =>
      match (Ok(@string.parse_int(port.to_owned())) catch { e => Err(e) }) {
        Ok(port) =>
          if port <= 0 || port > 65535 {
            return Err("bad port in kafka url: \{port}")
          } else {
            (host.to_owned(), port)
          }
        Err(_) => return Err("bad port in kafka url")
      }
    None => (hostport, if tls { 9093 } else { 9092 })
  }
  if host.length() == 0 {
    return Err("kafka url needs a host")
  }
  let mut partition = 0
  let mut partitions : Array[Int32] = []
  let mut has_partition = false
  let mut from = Earliest
  let mut gzip = false
  let mut ca = ""
  let mut sasl : String? = None
  let mut acks = 1
  let mut idempotent = false
  let mut transactional = false
  let mut transactional_id : String? = None
  let mut isolation : String? = None
  let mut group : String? = None
  let mut session_timeout_ms = 10000
  let mut rebalance_timeout_ms = 10000
  let mut heartbeat_ms = 3000
  let mut group_tuning = false
  if query.length() > 0 {
    for pair in query.split("&") {
      let pair = pair.to_owned()
      match pair.split_once("=") {
        Some((key, value)) =>
          match key.to_owned() {
            "partition" =>
              match
                (Ok(@string.parse_int(value.to_owned())) catch { e => Err(e) }) {
                Ok(n) =>
                  if n < 0 {
                    return Err("partition must not be negative in kafka url")
                  } else {
                    partition = n
                    has_partition = true
                  }
                Err(_) => return Err("bad partition in kafka url: \{value}")
              }
            "partitions" => {
              if value.length() == 0 {
                return Err(
                  "partitions must be a comma-separated list of partition indexes",
                )
              }
              if value == "all" {
                return Err(
                  "partitions=all is not supported; list partitions explicitly (e.g. partitions=0,1,2)",
                )
              }
              let parsed : Array[Int32] = []
              for piece in value.split(",") {
                let piece = piece.to_owned()
                match (Ok(@string.parse_int(piece)) catch { e => Err(e) }) {
                  Ok(n) =>
                    if n < 0 {
                      return Err(
                        "partitions must not contain negative indexes in kafka url",
                      )
                    } else if parsed.contains(n) {
                      return Err(
                        "partitions must not repeat a partition index in kafka url",
                      )
                    } else {
                      parsed.push(n)
                    }
                  Err(_) =>
                    return Err(
                      "bad partition in kafka url partitions list: \{piece}",
                    )
                }
              }
              if parsed.length() > 1024 {
                return Err("partitions accepts at most 1024 partition indexes")
              }
              parsed.sort()
              partitions = parsed
            }
            "compression" =>
              match value.to_owned() {
                "gzip" => gzip = true
                "none" => gzip = false
                other =>
                  return Err(
                    "unsupported compression '\{other}' in kafka url (gzip or none)",
                  )
              }
            "from" =>
              match value.to_owned() {
                "earliest" => from = Earliest
                "latest" => from = Latest
                other =>
                  match (Ok(@string.parse_int(other)) catch { e => Err(e) }) {
                    Ok(n) =>
                      if n < 0 {
                        return Err("from offset must not be negative")
                      } else {
                        from = At(n.to_int64())
                      }
                    Err(_) =>
                      return Err(
                        "from must be earliest, latest, or an offset in kafka url",
                      )
                  }
              }
            "ca" =>
              if value.length() == 0 {
                return Err("kafka ca must be non-empty")
              } else {
                ca = value.to_owned()
              }
            "sasl" =>
              if value == "plain" {
                sasl = Some("plain")
              } else {
                return Err(
                  "unsupported kafka sasl mechanism '\{value}' (supported: plain)",
                )
              }
            "acks" =>
              match value.to_owned() {
                "0" => acks = 0
                "1" => acks = 1
                "all" | "-1" => acks = -1
                other =>
                  return Err("kafka acks must be 0, 1, or all (got \{other})")
              }
            "idempotent" =>
              match value.to_owned() {
                "true" => idempotent = true
                "false" => idempotent = false
                other =>
                  return Err(
                    "kafka idempotent must be true or false (got \{other})",
                  )
              }
            "transactional" =>
              match value.to_owned() {
                "true" => transactional = true
                "false" => transactional = false
                other =>
                  return Err(
                    "kafka transactional must be true or false (got \{other})",
                  )
              }
            "transactional_id" =>
              if value.length() == 0 {
                return Err("kafka transactional_id must not be empty")
              } else if value.length() > 255 {
                return Err(
                  "kafka transactional_id must be at most 255 characters",
                )
              } else {
                transactional_id = Some(value.to_owned())
              }
            "isolation" =>
              match value.to_owned() {
                "read_committed" => isolation = Some("read_committed")
                "read_uncommitted" => isolation = Some("read_uncommitted")
                other =>
                  return Err(
                    "kafka isolation must be read_committed or read_uncommitted (got \{other})",
                  )
              }
            "group" =>
              if value.length() == 0 {
                return Err("kafka group must not be empty")
              } else {
                group = Some(value.to_owned())
              }
            "session_timeout_ms" =>
              match
                (Ok(@string.parse_int(value[0:value.length()])) catch {
                  e => Err(e)
                }) {
                Ok(n) if n > 0 => {
                  session_timeout_ms = n
                  group_tuning = true
                }
                _ => return Err("kafka session_timeout_ms must be positive")
              }
            "rebalance_timeout_ms" =>
              match
                (Ok(@string.parse_int(value[0:value.length()])) catch {
                  e => Err(e)
                }) {
                Ok(n) if n > 0 => {
                  rebalance_timeout_ms = n
                  group_tuning = true
                }
                _ => return Err("kafka rebalance_timeout_ms must be positive")
              }
            "heartbeat_ms" =>
              match
                (Ok(@string.parse_int(value[0:value.length()])) catch {
                  e => Err(e)
                }) {
                Ok(n) if n > 0 => {
                  heartbeat_ms = n
                  group_tuning = true
                }
                _ => return Err("kafka heartbeat_ms must be positive")
              }
            other => return Err("unknown kafka url parameter: \{other}")
          }
        None => return Err("kafka url parameters look like key=value")
      }
    }
  }
  if has_partition && partitions.length() > 0 {
    return Err("kafka url cannot combine partition with partitions")
  }
  if idempotent && acks != -1 {
    return Err(
      "kafka idempotent producer requires acks=all (use acks=all&idempotent=true)",
    )
  }
  if transactional && acks != -1 {
    return Err(
      "kafka transactional producer requires acks=all (use acks=all&transactional=true)",
    )
  }
  if transactional {
    match transactional_id {
      Some(_) => ()
      None =>
        return Err("kafka transactional=true requires transactional_id=NAME")
    }
  } else if transactional_id is Some(_) {
    return Err("kafka transactional_id requires transactional=true")
  }
  // a transactional producer is an idempotent producer with a transactional
  // id: the producer id/epoch/sequence machinery below applies to both
  if transactional {
    idempotent = true
  }
  if tls && ca.length() == 0 {
    return Err(
      "kafkas needs a trust anchor: add ?ca=<bundle> (no implicit system store)",
    )
  }
  if !tls && ca.length() > 0 {
    return Err("kafka ?ca= is only valid with kafkas://")
  }
  if sasl is Some(_) {
    if !tls {
      return Err(
        "kafka SASL requires kafkas:// (TLS); SASL_PLAINTEXT would send credentials in the clear",
      )
    }
    let has_user = match user {
      Some(name) => name.length() > 0
      None => false
    }
    let has_password = match password {
      Some(secret) => secret.length() > 0
      None => false
    }
    if !has_user || !has_password {
      return Err("kafka ?sasl=plain needs user:password@ in the URL")
    }
  } else if user is Some(_) || password is Some(_) {
    return Err("kafka url credentials require ?sasl=plain")
  }
  match group {
    Some(name) => {
      if name.length() > 255 {
        return Err("kafka group must be at most 255 characters")
      }
      if session_timeout_ms < 1000 || session_timeout_ms > 300000 {
        return Err("kafka session_timeout_ms must be 1000..300000")
      }
      if rebalance_timeout_ms < 1000 || rebalance_timeout_ms > 600000 {
        return Err("kafka rebalance_timeout_ms must be 1000..600000")
      }
      if heartbeat_ms < 100 || heartbeat_ms * 3 > session_timeout_ms {
        return Err(
          "kafka heartbeat_ms must be >=100 and at most one third of session_timeout_ms",
        )
      }
      if rebalance_timeout_ms < session_timeout_ms {
        return Err("kafka rebalance_timeout_ms must be >= session_timeout_ms")
      }
    }
    None =>
      if group_tuning {
        return Err("kafka group tuning options require ?group=NAME")
      }
  }
  Ok(KafkaUrl::{
    host,
    port,
    topic,
    partition,
    partitions,
    from,
    gzip,
    tls,
    ca,
    sasl,
    user,
    password,
    acks,
    idempotent,
    transactional,
    transactional_id,
    isolation,
    group,
    session_timeout_ms,
    rebalance_timeout_ms,
    heartbeat_ms,
  })
}

// ---------------------------------------------------------------------------
// Wire primitives (Kafka's framing: big-endian, i16-prefixed strings,
// i32-counted arrays, i32-length-prefixed bytes)

///|
fn kw_i16(buf : Buffer, value : Int32) -> Unit {
  buf.write_byte((value >> 8).to_byte())
  buf.write_byte((value & 0xFF).to_byte())
}

///|
fn kw_i32(buf : Buffer, value : Int32) -> Unit {
  buf.write_byte((value >> 24).to_byte())
  buf.write_byte(((value >> 16) & 0xFF).to_byte())
  buf.write_byte(((value >> 8) & 0xFF).to_byte())
  buf.write_byte((value & 0xFF).to_byte())
}

///|
fn kw_i64(buf : Buffer, value : Int64) -> Unit {
  for shift in [56, 48, 40, 32, 24, 16, 8, 0] {
    buf.write_byte(((value >> shift) & 0xFFL).to_int().to_byte())
  }
}

///|
fn kw_u32(buf : Buffer, value : UInt32) -> Unit {
  buf.write_byte((value >> 24).to_byte())
  buf.write_byte(((value >> 16) & 0xFFU).to_int().to_byte())
  buf.write_byte(((value >> 8) & 0xFFU).to_int().to_byte())
  buf.write_byte((value & 0xFFU).to_int().to_byte())
}

///|
fn kw_string(buf : Buffer, text : String) -> Unit {
  let bytes = @utf8.encode(text[0:text.length()])
  kw_i16(buf, bytes.length())
  buf.write_bytes(bytes)
}

///|
/// A nullable string: -1 on the wire for `None`.
fn kw_nullable_string(buf : Buffer, text : String?) -> Unit {
  match text {
    None => kw_i16(buf, -1)
    Some(text) => kw_string(buf, text)
  }
}

///|
fn kw_bytes(buf : Buffer, bytes : Bytes) -> Unit {
  kw_i32(buf, bytes.length())
  buf.write_bytes(bytes)
}

///|
/// Signed 16-bit read (sign-extends, so -1 arrives as -1).
fn kr_i16(reader : @codec.Reader) -> Result[Int32, String] {
  match reader.read_u16_be() {
    Ok(v) => {
      let raw = v.to_int()
      Ok(if raw >= 0x8000 { raw - 0x10000 } else { raw })
    }
    Err(_) => Err("truncated i16")
  }
}

///|
fn kr_i32(reader : @codec.Reader) -> Result[Int32, String] {
  match reader.read_u32_be() {
    Ok(v) => Ok(v.reinterpret_as_int())
    Err(_) => Err("truncated i32")
  }
}

///|
fn kr_i64(reader : @codec.Reader) -> Result[Int64, String] {
  match reader.read_i64_be() {
    Ok(v) => Ok(v)
    Err(_) => Err("truncated i64")
  }
}

///|
fn kr_u32(reader : @codec.Reader) -> Result[UInt32, String] {
  match reader.read_u32_be() {
    Ok(v) => Ok(v)
    Err(_) => Err("truncated u32")
  }
}

///|
fn kr_string(reader : @codec.Reader) -> Result[String, String] {
  let len = match kr_i16(reader) {
    Ok(len) => len
    Err(e) => return Err(e)
  }
  if len < 0 {
    return Err("unexpected null string")
  }
  match reader.read_bytes(len) {
    Ok(bytes) => Ok(@utf8.decode_lossy(bytes[0:bytes.length()]))
    Err(_) => Err("truncated string")
  }
}

///|
/// A nullable string: -1 is `None`.
fn kr_nullable_string(reader : @codec.Reader) -> Result[String?, String] {
  let len = match kr_i16(reader) {
    Ok(len) => len
    Err(e) => return Err(e)
  }
  if len < 0 {
    return Ok(None)
  }
  match reader.read_bytes(len) {
    Ok(bytes) => Ok(Some(@utf8.decode_lossy(bytes[0:bytes.length()])))
    Err(_) => Err("truncated nullable string")
  }
}

///|
/// An i32-counted array: `None` for -1 (Kafka's null array), otherwise
/// the count — the caller reads that many elements.
fn kr_array_len(reader : @codec.Reader) -> Result[Int32?, String] {
  let len = match kr_i32(reader) {
    Ok(len) => len
    Err(e) => return Err(e)
  }
  if len < 0 {
    return Ok(None)
  }
  // a count that cannot possibly fit in what remains is corruption,
  // not a big array: every element costs at least one byte
  if len > reader.remaining() + 1 {
    return Err(
      "array count \{len} exceeds the remaining \{reader.remaining()} bytes",
    )
  }
  Ok(Some(len))
}

///|
/// An i32-length-prefixed bytes field: -1 is the empty byte string
/// (Kafka uses null bytes for "no records" and readers treat it so).
fn kr_bytes_field(reader : @codec.Reader) -> Result[Bytes, String] {
  let len = match kr_i32(reader) {
    Ok(len) => len
    Err(e) => return Err(e)
  }
  if len < 0 {
    return Ok(b"")
  }
  match reader.read_bytes(len) {
    Ok(bytes) => Ok(bytes)
    Err(_) => Err("truncated bytes field")
  }
}

// ---------------------------------------------------------------------------
// Record-level varints (zigzag). Kafka's record fields use
// zigzag-encoded varints; the batch header's counts do not — exactly
// the kind of detail that makes a wire format feel personal.

///|
fn zigzag64(value : Int64) -> UInt64 {
  ((value << 1) ^ (value >> 63)).reinterpret_as_uint64()
}

///|
fn unzigzag64(value : UInt64) -> Int64 {
  let low = (value & 1UL).reinterpret_as_int64()
  (value >> 1).reinterpret_as_int64() ^ -low
}

///|
fn write_varint64(buf : Buffer, value : UInt64) -> Unit {
  let mut v = value
  while true {
    let mut digit = (v & 0x7FUL).to_int()
    v = v >> 7
    if v != 0UL {
      digit = digit | 0x80
    }
    buf.write_byte(digit.to_byte())
    if v == 0UL {
      break
    }
  }
}

///|
fn write_zigzag_varint(buf : Buffer, value : Int64) -> Unit {
  write_varint64(buf, zigzag64(value))
}

///|
fn read_zigzag_varint(reader : @codec.Reader) -> Result[Int64, String] {
  match reader.read_uleb128() {
    Ok(v) => Ok(unzigzag64(v))
    Err(_) => Err("truncated varint")
  }
}

// ---------------------------------------------------------------------------
// RecordBatch v2

///|
/// The batch header's fixed part, up to and including the record count.
/// Layout (big-endian): baseOffset i64, batchLength i32 (total minus
/// 12), partitionLeaderEpoch i32, magic u8 (= 2), crc u32, attributes
/// i16, lastOffsetDelta i32, firstTimestamp i64, maxTimestamp i64,
/// producerId i64, producerEpoch i16, baseSequence i32, recordCount i32.
///
/// **The CRC covers from `attributes` (offset 21) to the end** — the
/// base offset and the length are outside it, which is precisely how a
/// broker assigns an offset by rewriting eight bytes.
const BATCH_HEADER_BYTES : Int32 = 61

///|
/// Builds one v2 batch from records. Offsets are deltas 0..n-1
/// relative to the batch's base offset (the broker assigns the base);
/// timestamps are deltas relative to the first record's. With `gzip`
/// the records section is compressed with the gzip container — what a
/// real broker's producer path emits — and the CRC (which covers from
/// attributes to the end) is computed over the COMPRESSED bytes, so a
/// broker can verify the batch before it ever inflates it.
fn build_batch(
  records : Array[@protocol.Record],
  now_ms : Int64,
  gzip : Bool,
) -> Bytes {
  build_batch_with_producer(records, now_ms, gzip, -1L, -1, -1, false)
}

///|
fn build_batch_with_producer(
  records : Array[@protocol.Record],
  now_ms : Int64,
  gzip : Bool,
  producer_id : Int64,
  producer_epoch : Int32,
  base_sequence : Int32,
  transactional : Bool,
) -> Bytes {
  let base_ts = if records.length() > 0 { records[0].timestamp } else { now_ms }
  let mut max_ts = base_ts
  let records_bytes = Buffer::Buffer()
  for i, record in records {
    let body = Buffer::Buffer()
    body.write_byte(0) // record attributes: none
    write_zigzag_varint(body, record.timestamp - base_ts) // timestamp delta
    write_zigzag_varint(body, i.to_int64()) // offset delta
    if record.key.length() == 0 {
      write_zigzag_varint(body, -1L) // null key
    } else {
      write_zigzag_varint(body, record.key.length().to_int64())
      body.write_bytes(record.key)
    }
    write_zigzag_varint(body, record.value.length().to_int64())
    body.write_bytes(record.value)
    write_zigzag_varint(body, record.headers.length().to_int64())
    for header in record.headers {
      let (key, value) = header
      write_zigzag_varint(body, key.length().to_int64())
      body.write_bytes(key)
      write_zigzag_varint(body, value.length().to_int64())
      body.write_bytes(value)
    }
    let record_bytes = body.to_bytes()
    write_zigzag_varint(records_bytes, record_bytes.length().to_int64())
    records_bytes.write_bytes(record_bytes)
    if record.timestamp > max_ts {
      max_ts = record.timestamp
    }
  }
  // the CRC-covered section: attributes .. end
  let covered = Buffer::Buffer()
  // attributes: bits 0..2 = codec, bit 4 = transactional (C5b)
  let attributes = (if gzip { 1 } else { 0 }) |
    (if transactional { 16 } else { 0 })
  kw_i16(covered, attributes)
  kw_i32(covered, records.length() - 1) // lastOffsetDelta
  kw_i64(covered, base_ts)
  kw_i64(covered, max_ts)
  kw_i64(covered, producer_id) // producerId (-1 = not idempotent)
  kw_i16(covered, producer_epoch)
  kw_i32(covered, base_sequence) // baseSequence (-1 = not idempotent)
  kw_i32(covered, records.length())
  let records_plain = records_bytes.to_bytes()
  if gzip {
    covered.write_bytes(@codec.kafka_compress_gzip(records_plain))
  } else {
    covered.write_bytes(records_plain)
  }
  let covered_bytes = covered.to_bytes()
  let crc = @codec.crc32c(covered_bytes)
  let batch = Buffer::Buffer()
  kw_i64(batch, 0L) // baseOffset: assigned by the broker
  kw_i32(batch, 9 + covered_bytes.length()) // batchLength = total - 12
  kw_i32(batch, -1) // partitionLeaderEpoch: unknown to a producer
  batch.write_byte(2) // magic: record batch v2
  kw_u32(batch, crc)
  batch.write_bytes(covered_bytes)
  batch.to_bytes()
}

///|
/// One decoded record, with its absolute Kafka offset.
priv struct KafkaRecord {
  offset : Int64
  record : @protocol.Record
}

///|
/// Parses a concatenation of v2 batches. Verifies every batch's CRC-32C
/// and refuses compressed batches by name — a silent misread of
/// compressed bytes would be worse than a refusal, and pretending to
/// decompress would be a lie.
fn parse_batches(
  bytes : Bytes,
  out : Array[KafkaRecord],
) -> Result[Unit, String] {
  let reader = @codec.Reader::new(bytes)
  while reader.remaining() > 0 {
    if reader.remaining() < BATCH_HEADER_BYTES {
      return Err("truncated batch header (\{reader.remaining()} bytes left)")
    }
    let base_offset = match kr_i64(reader) {
      Ok(v) => v
      Err(e) => return Err(e)
    }
    let batch_len = match kr_i32(reader) {
      Ok(v) => v
      Err(e) => return Err(e)
    }
    let _leader_epoch = match kr_i32(reader) {
      Ok(v) => v
      Err(e) => return Err(e)
    }
    let magic = match reader.read_byte() {
      Ok(b) => b.to_int()
      Err(_) => return Err("truncated batch magic")
    }
    let crc = match kr_u32(reader) {
      Ok(v) => v
      Err(e) => return Err(e)
    }
    if magic != 2 {
      return Err(
        "unsupported record batch magic \{magic} (this client speaks v2)",
      )
    }
    let covered_len = batch_len - 9
    if covered_len < 0 || covered_len > reader.remaining() {
      return Err("batch length \{batch_len} does not fit the remaining bytes")
    }
    let covered = match reader.read_bytes(covered_len) {
      Ok(bytes) => bytes
      Err(_) => return Err("truncated batch body")
    }
    if @codec.crc32c(covered) != crc {
      return Err("batch at offset \{base_offset} failed its CRC-32C check")
    }
    let covered_reader = @codec.Reader::new(covered)
    let attributes = match kr_i16(covered_reader) {
      Ok(v) => v
      Err(e) => return Err(e)
    }
    // the compression column (P25): gzip inflates (the codec real
    // producers and brokers ship); everything else is refused BY NAME
    // — a silent misread of compressed bytes would be worse than a
    // refusal, and pretending to decompress would be a lie
    let codec = attributes & 0x07
    if codec == 2 || codec == 3 || codec == 4 || (codec != 0 && codec != 1) {
      let name = match codec {
        2 => "snappy"
        3 => "lz4"
        4 => "zstd"
        other => "unknown (\{other})"
      }
      return Err(
        "batch at offset \{base_offset} uses the \{name} codec, which is not supported; only gzip and uncompressed batches are readable",
      )
    }
    let log_append_time = (attributes & 0x08) != 0
    let _last_offset_delta = match kr_i32(covered_reader) {
      Ok(v) => v
      Err(e) => return Err(e)
    }
    let first_ts = match kr_i64(covered_reader) {
      Ok(v) => v
      Err(e) => return Err(e)
    }
    let max_ts = match kr_i64(covered_reader) {
      Ok(v) => v
      Err(e) => return Err(e)
    }
    let _producer_id = match kr_i64(covered_reader) {
      Ok(v) => v
      Err(e) => return Err(e)
    }
    let _producer_epoch = match kr_i16(covered_reader) {
      Ok(v) => v
      Err(e) => return Err(e)
    }
    let _base_sequence = match kr_i32(covered_reader) {
      Ok(v) => v
      Err(e) => return Err(e)
    }
    let count = match kr_i32(covered_reader) {
      Ok(v) => v
      Err(e) => return Err(e)
    }
    if count < 0 {
      return Err("negative record count in batch")
    }
    // the records section: raw from here for uncompressed batches, or
    // the whole remaining slice inflated first (the cap is the one
    // batch budget — a decompressed batch that large is refused, not
    // allocated; the decompression-bomb boundary lives here too)
    let records_reader = if codec == 1 {
      let compressed = covered[covered_reader.position():covered.length()].to_owned()
      let plain = match
        @codec.kafka_decompress(compressed, @protocol.MAX_BATCH_BYTES) {
        Ok(plain) => plain
        Err(e) =>
          return Err(
            "batch at offset \{base_offset} failed to decompress: \{e}",
          )
      }
      @codec.Reader::new(plain)
    } else {
      covered_reader
    }
    for _i in 0..<count {
      let record_len = match read_zigzag_varint(records_reader) {
        Ok(v) => v
        Err(e) => return Err(e)
      }
      if record_len < 0 || record_len.to_int() > records_reader.remaining() {
        return Err("record length does not fit its batch")
      }
      let record_end = records_reader.position() + record_len.to_int()
      let _attributes = match records_reader.read_byte() {
        Ok(b) => b
        Err(_) => return Err("truncated record attributes")
      }
      let ts_delta = match read_zigzag_varint(records_reader) {
        Ok(v) => v
        Err(e) => return Err(e)
      }
      let offset_delta = match read_zigzag_varint(records_reader) {
        Ok(v) => v
        Err(e) => return Err(e)
      }
      let key_len = match read_zigzag_varint(records_reader) {
        Ok(v) => v
        Err(e) => return Err(e)
      }
      let key = if key_len < 0 {
        b""
      } else {
        match records_reader.read_bytes(key_len.to_int()) {
          Ok(bytes) => bytes
          Err(_) => return Err("truncated record key")
        }
      }
      let value_len = match read_zigzag_varint(records_reader) {
        Ok(v) => v
        Err(e) => return Err(e)
      }
      let value = if value_len < 0 {
        b""
      } else {
        match records_reader.read_bytes(value_len.to_int()) {
          Ok(bytes) => bytes
          Err(_) => return Err("truncated record value")
        }
      }
      let header_count = match read_zigzag_varint(records_reader) {
        Ok(v) => v
        Err(e) => return Err(e)
      }
      if header_count < 0 ||
        header_count > @protocol.MAX_HEADERS_PER_RECORD.to_int64() {
        return Err("invalid header count \{header_count} in record")
      }
      let headers : Array[(Bytes, Bytes)] = []
      for _h in 0..<header_count.to_int() {
        let h_key_len = match read_zigzag_varint(records_reader) {
          Ok(v) => v
          Err(e) => return Err(e)
        }
        if h_key_len < 0 {
          return Err("null header key in record")
        }
        let h_key = match records_reader.read_bytes(h_key_len.to_int()) {
          Ok(bytes) => bytes
          Err(_) => return Err("truncated record header key")
        }
        let h_value_len = match read_zigzag_varint(records_reader) {
          Ok(v) => v
          Err(e) => return Err(e)
        }
        let h_value = if h_value_len < 0 {
          b""
        } else {
          match records_reader.read_bytes(h_value_len.to_int()) {
            Ok(bytes) => bytes
            Err(_) => return Err("truncated record header value")
          }
        }
        headers.push((h_key, h_value))
      }
      // the record's own length is authoritative: seek to its end
      // rather than trusting this field list — a parser that trusts
      // its own list over the wire's count drifts the moment the
      // format grows
      let overshoot = records_reader.position() - record_end
      if overshoot > 0 {
        return Err("record parsed \{overshoot} bytes past its own length")
      }
      if overshoot < 0 {
        let _ = records_reader.read_bytes(-overshoot)
      }
      out.push(KafkaRecord::{
        offset: base_offset + offset_delta,
        record: @protocol.Record::{
          // log-append-time batches carry the broker's clock in
          // maxTimestamp and no per-record delta worth trusting
          timestamp: if log_append_time {
            max_ts
          } else {
            first_ts + ts_delta
          },
          key,
          value,
          headers,
        },
      })
    }
  }
  Ok(())
}

// ---------------------------------------------------------------------------
// Transport: plain TCP or a non-blocking TLS session

///|
priv enum KafkaTransport {
  Plain(@net.TcpStream)
  Tls(@net.TcpStream, @tls.TlsContext, @tls.TlsSession)
}

///|
fn kafka_now_ms() -> Int64 {
  @env.now().reinterpret_as_int64()
}

///|
fn kafka_transport_close(transport : KafkaTransport) -> Unit {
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
fn kafka_transport_send_all(
  transport : KafkaTransport,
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
      let deadline = kafka_now_ms() + timeout_ms.to_int64()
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
            let left = deadline - kafka_now_ms()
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
/// Reads exactly `n` bytes from the transport with a deadline. The caller
/// decides what an empty fetch response means; a timeout here is an error.
fn kafka_transport_recv_exact(
  transport : KafkaTransport,
  n : Int32,
  timeout_ms : Int32,
) -> Result[Bytes, String] {
  let out = Buffer::Buffer()
  match transport {
    Plain(stream) => {
      let chunk : FixedArray[Byte] = FixedArray::make(65536, b'\x00')
      let mut need = n
      match stream.set_recv_timeout_ms(timeout_ms) {
        Ok(_) => ()
        Err(e) => return Err("set read deadline: \{e}")
      }
      while need > 0 {
        let want = if need > 65536 { 65536 } else { need }
        match stream.recv(chunk, want) {
          Ok(0) => return Err("broker closed mid-response")
          Ok(got) => {
            out.write_bytes(Bytes::from_fixedarray(chunk, len=got)[0:got])
            need -= got
          }
          Err(e) => return Err("recv: \{e}")
        }
      }
    }
    Tls(_, _, session) => {
      let deadline = kafka_now_ms() + timeout_ms.to_int64()
      let chunk : FixedArray[Byte] = FixedArray::make(65536, b'\x00')
      let mut need = n
      while need > 0 {
        let left = deadline - kafka_now_ms()
        if left <= 0L && session.pending() == 0 {
          return Err("recv: timed out")
        }
        let want = if need > 65536 { 65536 } else { need }
        match session.read_some(chunk, want) {
          Ok(Some(0)) => return Err("broker closed mid-response")
          Ok(Some(got)) => {
            out.write_bytes(Bytes::from_fixedarray(chunk, len=got)[0:got])
            need -= got
          }
          Ok(None) => {
            if kafka_now_ms() >= deadline {
              return Err("recv: timed out")
            }
            let wait = if left > 50L { 50 } else { 50 }
            let _ = @net.poll_fds([session.fd()], wait, false)
          }
          Err(e) => return Err(e)
        }
      }
    }
  }
  Ok(out.to_bytes())
}

///|
/// Opens the TCP or TLS transport. TLS verifies the chain against the explicit
/// CA and the broker host name; no system trust store is used.
fn kafka_open_transport(
  target : KafkaUrl,
  host : String,
  port : Int32,
) -> Result[KafkaTransport, String] {
  let stream = match @net.TcpStream::connect(host, port) {
    Ok(stream) => stream
    Err(e) => return Err("connect \{host}:\{port}: \{e}")
  }
  if !target.tls {
    return Ok(Plain(stream))
  }
  let context = match @tls.client_context(target.ca, None, None) {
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
      return Err("kafka TLS nonblocking: \{e}")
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
  session.set_host(host)
  let deadline = kafka_now_ms() + 5000L
  let mut done = false
  let mut failure = ""
  while !done {
    match session.connect() {
      Ok(Done) => done = true
      Ok(Pending(want_write)) => {
        let _ = @net.poll_fds([session.fd()], 50, want_write)
        if kafka_now_ms() >= deadline {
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
    return Err("Kafka TLS to \{host}:\{port}: \{failure}")
  }
  Ok(Tls(stream, context, session))
}

///|
/// SASL/PLAIN over an already-established transport (which the URL requires to
/// be TLS). The flow mirrors the pre-KIP-152 handshake: a SaslHandshake v0
/// request, then the PLAIN token as a raw length-prefixed blob; success is a
/// zero-length response. No plaintext credential path exists here.
fn kafka_sasl_plain(
  conn : KafkaConn,
  transport : KafkaTransport,
  target : KafkaUrl,
) -> Result[Unit, String] {
  let body = Buffer::Buffer()
  kw_string(body, "PLAIN")
  let answer = match
    kafka_request(conn, transport, 17, 0, body.to_bytes(), 3000) {
    Ok(answer) => answer
    Err(e) => return Err("SASL handshake: \{e}")
  }
  let reader = @codec.Reader::new(answer)
  let error = match kr_i16(reader) {
    Ok(v) => v
    Err(e) => return Err("SASL handshake: \{e}")
  }
  if error != 0 {
    return Err("SASL handshake: broker error code \{error}")
  }
  let count = match kr_array_len(reader) {
    Ok(Some(count)) => count
    Ok(None) => return Err("SASL handshake: null mechanism list")
    Err(e) => return Err("SASL handshake: \{e}")
  }
  let mut enabled = ""
  let mut has_plain = false
  for _i in 0..<count {
    let name = match kr_string(reader) {
      Ok(v) => v
      Err(e) => return Err("SASL handshake: \{e}")
    }
    if enabled.length() > 0 {
      enabled = "\{enabled},\{name}"
    } else {
      enabled = name
    }
    if name == "PLAIN" {
      has_plain = true
    }
  }
  if !has_plain {
    return Err(
      "broker does not support SASL/PLAIN (enabled mechanisms: \{enabled})",
    )
  }
  let user = match target.user {
    Some(user) => user
    None => return Err("SASL/PLAIN requires a username")
  }
  let password = match target.password {
    Some(password) => password
    None => return Err("SASL/PLAIN requires a password")
  }
  let token = Buffer::Buffer()
  token.write_byte(b'\x00') // empty authzid: authenticate as the given user
  token.write_bytes(@utf8.encode(user))
  token.write_byte(b'\x00')
  token.write_bytes(@utf8.encode(password))
  let token_bytes = token.to_bytes()
  let size = Buffer::Buffer()
  kw_i32(size, token_bytes.length())
  size.write_bytes(token_bytes)
  match kafka_transport_send_all(transport, size.to_bytes(), 3000) {
    Ok(_) => ()
    Err(e) => return Err("SASL/PLAIN send: \{e}")
  }
  let head = match kafka_transport_recv_exact(transport, 4, 3000) {
    Ok(bytes) => bytes
    Err(e) => return Err("SASL/PLAIN authentication failed: \{e}")
  }
  let response_size = (head[0].to_int() << 24) |
    (head[1].to_int() << 16) |
    (head[2].to_int() << 8) |
    head[3].to_int()
  if response_size < 0 || response_size > 4096 {
    return Err("SASL/PLAIN authentication failed: implausible response")
  }
  if response_size == 0 {
    return Ok(())
  }
  let detail = match
    kafka_transport_recv_exact(transport, response_size, 3000) {
    Ok(bytes) => @utf8.decode_lossy(bytes)
    Err(e) => return Err("SASL/PLAIN authentication failed: \{e}")
  }
  Err("SASL/PLAIN authentication failed: \{detail}")
}

// ---------------------------------------------------------------------------
// The session

///|
/// One broker session. Kafka is request/response with a correlation id
/// per request; the connection is kept across calls (a session per
/// request would pay a metadata round trip per batch).
priv struct KafkaConn {
  mut correlation : Int32
}

///|
/// One request/response round: header (api key, version, correlation,
/// client id), body, then the framed answer (i32 size, i32
/// correlation, body). The correlation must echo — a mismatched answer
/// is a protocol violation, not something to paper over.
fn kafka_send_request(
  conn : KafkaConn,
  transport : KafkaTransport,
  api_key : Int32,
  api_version : Int32,
  body : Bytes,
  timeout_ms : Int32,
) -> Result[Int32, String] {
  conn.correlation += 1
  let correlation = conn.correlation
  let out = Buffer::Buffer()
  kw_i16(out, api_key)
  kw_i16(out, api_version)
  kw_i32(out, correlation)
  kw_string(out, "moonflux-kafka")
  out.write_bytes(body)
  // requests are size-prefixed exactly like responses: without it the
  // broker reads the api key as a length and waits for four million
  // more bytes (the gate caught this as a connect-time hang)
  let payload = out.to_bytes()
  let framed = Buffer::Buffer()
  kw_i32(framed, payload.length())
  framed.write_bytes(payload)
  match kafka_transport_send_all(transport, framed.to_bytes(), timeout_ms) {
    Ok(_) => Ok(correlation)
    Err(e) => Err(e)
  }
}

///|
/// One request/response round: header (api key, version, correlation,
/// client id), body, then the framed answer (i32 size, i32
/// correlation, body). The correlation must echo — a mismatched answer
/// is a protocol violation, not something to paper over.
fn kafka_request(
  conn : KafkaConn,
  transport : KafkaTransport,
  api_key : Int32,
  api_version : Int32,
  body : Bytes,
  timeout_ms : Int32,
) -> Result[Bytes, String] {
  let correlation = match
    kafka_send_request(conn, transport, api_key, api_version, body, timeout_ms) {
    Ok(correlation) => correlation
    Err(e) => return Err(e)
  }
  let head = match kafka_transport_recv_exact(transport, 4, timeout_ms) {
    Ok(bytes) => bytes
    Err(e) => return Err(e)
  }
  let size = (head[0].to_int() << 24) |
    (head[1].to_int() << 16) |
    (head[2].to_int() << 8) |
    head[3].to_int()
  if size < 4 || size > 64 * 1024 * 1024 {
    return Err("implausible response size \{size}")
  }
  let frame = match kafka_transport_recv_exact(transport, size, timeout_ms) {
    Ok(bytes) => bytes
    Err(e) => return Err(e)
  }
  let echo = (frame[0].to_int() << 24) |
    (frame[1].to_int() << 16) |
    (frame[2].to_int() << 8) |
    frame[3].to_int()
  if echo != correlation {
    return Err(
      "correlation mismatch: sent \{correlation}, got \{echo} (the session is out of step)",
    )
  }
  Ok(frame[4:size].to_owned())
}

///|
/// Opens a session to `host:port`: TCP, then the ApiVersions probe,
/// then the version assertion. The probe exists so a broker that only
/// speaks newer (or much older) protocol versions fails here, with its
/// own advertised range in the message, instead of failing later as a
/// mis-parse.
fn kafka_connect(
  host : String,
  port : Int32,
  target : KafkaUrl,
  conn : KafkaConn,
) -> Result[KafkaTransport, String] {
  let transport = match kafka_open_transport(target, host, port) {
    Ok(transport) => transport
    Err(e) => return Err(e)
  }
  if target.sasl is Some(_) {
    match kafka_sasl_plain(conn, transport, target) {
      Ok(_) => ()
      Err(e) => {
        kafka_transport_close(transport)
        return Err(e)
      }
    }
  }
  let versions = match kafka_api_versions(conn, transport) {
    Ok(versions) => versions
    Err(e) => {
      kafka_transport_close(transport)
      return Err(e)
    }
  }
  let requirements : Array[(Int32, Int32, Int32, String)] = [
    (0, 3, 3, "Produce v3"),
    (1, 4, 4, "Fetch v4"),
    (2, 1, 1, "ListOffsets v1"),
    (3, 1, 1, "Metadata v1"),
    (18, 0, 0, "ApiVersions v0"),
  ]
  if target.idempotent {
    requirements.push((22, 0, 0, "InitProducerId v0"))
  }
  if target.transactional {
    requirements.push((24, 0, 0, "AddPartitionsToTxn v0"))
    requirements.push((26, 0, 0, "EndTxn v0"))
  }
  if target.group is Some(_) {
    requirements.push((8, 2, 2, "OffsetCommit v2"))
    requirements.push((9, 1, 1, "OffsetFetch v1"))
    requirements.push((10, 0, 0, "FindCoordinator v0"))
    requirements.push((11, 1, 1, "JoinGroup v1"))
    requirements.push((12, 0, 0, "Heartbeat v0"))
    requirements.push((14, 0, 0, "SyncGroup v0"))
  }
  for requirement in requirements {
    let (key, min, max, label) = requirement
    match versions.get(key) {
      Some(range) =>
        if range.0 > max || range.1 < min {
          kafka_transport_close(transport)
          return Err(
            "broker does not support \{label} (advertises v\{range.0}..v\{range.1}); this client pins non-flexible versions",
          )
        }
      None => {
        kafka_transport_close(transport)
        return Err("broker does not advertise \{label}")
      }
    }
  }
  Ok(transport)
}

///|
/// ApiVersions v0: an empty body; the answer maps api key → (min, max).
fn kafka_api_versions(
  conn : KafkaConn,
  transport : KafkaTransport,
) -> Result[Map[Int32, (Int32, Int32)], String] {
  let body = match kafka_request(conn, transport, 18, 0, b"", 3000) {
    Ok(body) => body
    Err(e) => return Err(e)
  }
  let reader = @codec.Reader::new(body)
  let error = match kr_i16(reader) {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  if error != 0 {
    return Err("ApiVersions failed with error code \{error}")
  }
  let count = match kr_array_len(reader) {
    Ok(Some(count)) => count
    Ok(None) => return Err("ApiVersions returned a null array")
    Err(e) => return Err(e)
  }
  let out : Map[Int32, (Int32, Int32)] = {}
  for _i in 0..<count {
    let key = match kr_i16(reader) {
      Ok(v) => v
      Err(e) => return Err(e)
    }
    let min = match kr_i16(reader) {
      Ok(v) => v
      Err(e) => return Err(e)
    }
    let max = match kr_i16(reader) {
      Ok(v) => v
      Err(e) => return Err(e)
    }
    out[key] = (min, max)
  }
  Ok(out)
}

///|
/// The host:port a topic partition's leader lives on (Metadata v1).
fn kafka_leader(
  conn : KafkaConn,
  transport : KafkaTransport,
  topic : String,
  partition : Int32,
) -> Result[String, String] {
  let body = Buffer::Buffer()
  kw_i32(body, 1) // topics array: exactly one
  kw_string(body, topic)
  let answer = match
    kafka_request(conn, transport, 3, 1, body.to_bytes(), 3000) {
    Ok(answer) => answer
    Err(e) => return Err(e)
  }
  let reader = @codec.Reader::new(answer)
  let broker_count = match kr_array_len(reader) {
    Ok(Some(count)) => count
    Ok(None) => return Err("metadata brokers: null array")
    Err(e) => return Err(e)
  }
  let brokers : Map[Int32, String] = {}
  for _i in 0..<broker_count {
    let node_id = match kr_i32(reader) {
      Ok(v) => v
      Err(e) => return Err(e)
    }
    let host = match kr_string(reader) {
      Ok(v) => v
      Err(e) => return Err(e)
    }
    let port = match kr_i32(reader) {
      Ok(v) => v
      Err(e) => return Err(e)
    }
    let _rack = match kr_nullable_string(reader) {
      Ok(v) => v
      Err(e) => return Err(e)
    }
    brokers[node_id] = "\{host}:\{port}"
  }
  let _controller_id = match kr_i32(reader) {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  let topic_count = match kr_array_len(reader) {
    Ok(Some(count)) => count
    Ok(None) => return Err("metadata topics: null array")
    Err(e) => return Err(e)
  }
  if topic_count == 0 {
    return Err("broker has no metadata for topic \{topic}")
  }
  let mut leader = ""
  for _t in 0..<topic_count {
    let topic_error = match kr_i16(reader) {
      Ok(v) => v
      Err(e) => return Err(e)
    }
    let name = match kr_string(reader) {
      Ok(v) => v
      Err(e) => return Err(e)
    }
    let _is_internal = match reader.read_byte() {
      Ok(b) => b
      Err(_) => return Err("truncated is_internal")
    }
    if topic_error != 0 {
      return Err("metadata for \{name}: broker error code \{topic_error}")
    }
    let part_count = match kr_array_len(reader) {
      Ok(Some(count)) => count
      Ok(None) => return Err("metadata partitions: null array")
      Err(e) => return Err(e)
    }
    let mut saw_partition = false
    for _p in 0..<part_count {
      let part_error = match kr_i16(reader) {
        Ok(v) => v
        Err(e) => return Err(e)
      }
      let index = match kr_i32(reader) {
        Ok(v) => v
        Err(e) => return Err(e)
      }
      let leader_id = match kr_i32(reader) {
        Ok(v) => v
        Err(e) => return Err(e)
      }
      let replicas = match kr_array_len(reader) {
        Ok(Some(count)) => count
        Ok(None) => return Err("replicas: null array")
        Err(e) => return Err(e)
      }
      for _r in 0..<replicas {
        let _ = kr_i32(reader)
      }
      let isr = match kr_array_len(reader) {
        Ok(Some(count)) => count
        Ok(None) => return Err("isr: null array")
        Err(e) => return Err(e)
      }
      for _r in 0..<isr {
        let _ = kr_i32(reader)
      }
      if name == topic && index == partition {
        saw_partition = true
        if part_error != 0 {
          return Err(
            "partition \{partition} of \{topic}: broker error code \{part_error}",
          )
        }
        match brokers.get(leader_id) {
          Some(addr) => leader = addr
          None =>
            return Err("metadata names leader \{leader_id} but no such broker")
        }
      }
    }
    if name == topic && !saw_partition {
      return Err(
        "topic \{topic} has no partition \{partition} (the broker's metadata lists \{part_count})",
      )
    }
  }
  if leader == "" {
    return Err("no leader found for \{topic}[\{partition}]")
  }
  Ok(leader)
}

///|
/// ListOffsets v1: timestamp -2 = earliest, -1 = latest.
fn kafka_resolve_offset(
  conn : KafkaConn,
  transport : KafkaTransport,
  topic : String,
  partition : Int32,
  timestamp : Int64,
) -> Result[Int64, String] {
  let body = Buffer::Buffer()
  kw_i32(body, -1) // replica_id: a consumer
  kw_i32(body, 1) // topics array: exactly one
  kw_string(body, topic)
  kw_i32(body, 1) // partitions array: exactly one
  kw_i32(body, partition)
  kw_i64(body, timestamp)
  let answer = match
    kafka_request(conn, transport, 2, 1, body.to_bytes(), 3000) {
    Ok(answer) => answer
    Err(e) => return Err(e)
  }
  let reader = @codec.Reader::new(answer)
  let topic_count = match kr_array_len(reader) {
    Ok(Some(count)) => count
    Ok(None) => return Err("list_offsets topics: null array")
    Err(e) => return Err(e)
  }
  for _t in 0..<topic_count {
    let _name = match kr_string(reader) {
      Ok(v) => v
      Err(e) => return Err(e)
    }
    let part_count = match kr_array_len(reader) {
      Ok(Some(count)) => count
      Ok(None) => return Err("list_offsets partitions: null array")
      Err(e) => return Err(e)
    }
    for _p in 0..<part_count {
      let _index = match kr_i32(reader) {
        Ok(v) => v
        Err(e) => return Err(e)
      }
      let error = match kr_i16(reader) {
        Ok(v) => v
        Err(e) => return Err(e)
      }
      let _ts = match kr_i64(reader) {
        Ok(v) => v
        Err(e) => return Err(e)
      }
      let offset = match kr_i64(reader) {
        Ok(v) => v
        Err(e) => return Err(e)
      }
      if error != 0 {
        return Err("ListOffsets: broker error code \{error}")
      }
      return Ok(offset)
    }
  }
  Err("ListOffsets answered nothing for \{topic}[\{partition}]")
}

///|
/// Names the transactional errors a broker can return (C5b): 47 is the
/// fencing error (another producer took over the transactional id) and 48 is
/// an invalid transaction state. Every other code keeps the historical
/// "broker error code N" wording.
fn kafka_txn_error_text(what : String, code : Int32) -> String {
  if code == 47 {
    "\{what}: producer fenced (error 47): another producer took over the transactional_id; this sink stops until restart"
  } else if code == 48 {
    "\{what}: invalid transaction state (error 48)"
  } else {
    "\{what}: broker error code \{code}"
  }
}

///|
/// True when a produce/AddPartitions/EndTxn error came from the broker as an
/// error code (the connection is still healthy) rather than from the
/// transport. The sink uses this to abort the open transaction before it
/// resets the producer; a transport failure just re-initializes.
fn kafka_error_is_broker_code(e : String) -> Bool {
  e.contains("broker error code") ||
  e.contains("producer fenced (error 47)") ||
  e.contains("invalid transaction state (error 48)")
}

///|
/// AddPartitionsToTxn v0 (C5b): add one partition to the producer's open
/// Kafka transaction. Called before every transactional Produce; it is
/// idempotent for a partition already in the transaction and begins a new
/// transaction when none is open.
fn kafka_add_partitions_to_txn(
  conn : KafkaConn,
  transport : KafkaTransport,
  transactional_id : String,
  producer_id : Int64,
  producer_epoch : Int32,
  topic : String,
  partition : Int32,
) -> Result[Unit, String] {
  let body = Buffer::Buffer()
  kw_string(body, transactional_id)
  kw_i64(body, producer_id)
  kw_i16(body, producer_epoch)
  kw_i32(body, 1) // topics: exactly one
  kw_string(body, topic)
  kw_i32(body, 1) // partitions: exactly one
  kw_i32(body, partition)
  let answer = match
    kafka_request(conn, transport, 24, 0, body.to_bytes(), 7000) {
    Ok(answer) => answer
    Err(e) => return Err(e)
  }
  let reader = @codec.Reader::new(answer)
  let _throttle = match kr_i32(reader) {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  let topic_count = match kr_array_len(reader) {
    Ok(Some(count)) => count
    Ok(None) => return Err("AddPartitionsToTxn: null topics array")
    Err(e) => return Err(e)
  }
  for _t in 0..<topic_count {
    let _name = match kr_string(reader) {
      Ok(v) => v
      Err(e) => return Err(e)
    }
    let part_count = match kr_array_len(reader) {
      Ok(Some(count)) => count
      Ok(None) => return Err("AddPartitionsToTxn: null partitions array")
      Err(e) => return Err(e)
    }
    for _p in 0..<part_count {
      let _index = match kr_i32(reader) {
        Ok(v) => v
        Err(e) => return Err(e)
      }
      let error = match kr_i16(reader) {
        Ok(v) => v
        Err(e) => return Err(e)
      }
      if error != 0 {
        return Err(kafka_txn_error_text("AddPartitionsToTxn", error))
      }
    }
  }
  Ok(())
}

///|
/// EndTxn v0 (C5b): commit (or abort) the producer's Kafka transaction. A
/// repeated EndTxn with the same result is idempotent at the coordinator;
/// a fenced/unknown producer is an error the sink reports by name.
fn kafka_end_txn(
  conn : KafkaConn,
  transport : KafkaTransport,
  transactional_id : String,
  producer_id : Int64,
  producer_epoch : Int32,
  committed : Bool,
) -> Result[Unit, String] {
  let body = Buffer::Buffer()
  kw_string(body, transactional_id)
  kw_i64(body, producer_id)
  kw_i16(body, producer_epoch)
  body.write_byte(if committed { 1 } else { 0 })
  let answer = match
    kafka_request(conn, transport, 26, 0, body.to_bytes(), 7000) {
    Ok(answer) => answer
    Err(e) => return Err(e)
  }
  let reader = @codec.Reader::new(answer)
  let _throttle = match kr_i32(reader) {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  let error = match kr_i16(reader) {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  if error != 0 {
    return Err(kafka_txn_error_text("EndTxn", error))
  }
  Ok(())
}

///|
/// InitProducerId v0 (key 22): asks the broker for a producer id/epoch for
/// this connection. A null transactional_id means idempotent-only (no
/// transaction); a non-null one (C5b) asks for a transactional producer,
/// which fences any older epoch of that transactional id. The id/epoch are
/// reused across reconnects of the same sink state; only a fresh sink (or a
/// reset transactional sink) asks again.
fn kafka_init_producer_id(
  conn : KafkaConn,
  transport : KafkaTransport,
  transactional_id : String?,
) -> Result[(Int64, Int32), String] {
  let body = Buffer::Buffer()
  // transactional_id: null = idempotence only; a name = a transactional
  // producer whose InitProducerId fences any older epoch of that name
  kw_nullable_string(body, transactional_id)
  kw_i32(body, 60000) // transaction_timeout_ms
  let answer = match
    kafka_request(conn, transport, 22, 0, body.to_bytes(), 7000) {
    Ok(answer) => answer
    Err(e) => return Err(e)
  }
  let reader = @codec.Reader::new(answer)
  let _throttle = match kr_i32(reader) {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  let error = match kr_i16(reader) {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  if error != 0 {
    return Err("InitProducerId: broker error code \{error}")
  }
  let producer_id = match kr_i64(reader) {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  let producer_epoch = match kr_i16(reader) {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  Ok((producer_id, producer_epoch))
}

///|
/// Produce v3: one partition, one batch, acks=1.
fn kafka_produce(
  conn : KafkaConn,
  transport : KafkaTransport,
  topic : String,
  partition : Int32,
  batch : Bytes,
  acks : Int32,
  transactional_id : String?,
) -> Result[Int64, String] {
  let body = Buffer::Buffer()
  kw_nullable_string(body, transactional_id) // transactional_id
  kw_i16(body, acks) // 0 = no response, 1 = leader, -1 = all ISR
  kw_i32(body, 10000) // timeout_ms
  kw_i32(body, 1) // topic_data: exactly one
  kw_string(body, topic)
  kw_i32(body, 1) // partition_data: exactly one
  kw_i32(body, partition)
  kw_bytes(body, batch)
  if acks == 0 {
    match kafka_send_request(conn, transport, 0, 3, body.to_bytes(), 11000) {
      Ok(_) => return Ok(-1L)
      Err(e) => return Err(e)
    }
  }
  let answer = match
    kafka_request(conn, transport, 0, 3, body.to_bytes(), 11000) {
    Ok(answer) => answer
    Err(e) => return Err(e)
  }
  let reader = @codec.Reader::new(answer)
  let topic_count = match kr_array_len(reader) {
    Ok(Some(count)) => count
    Ok(None) => return Err("produce responses: null array")
    Err(e) => return Err(e)
  }
  for _t in 0..<topic_count {
    let _name = match kr_string(reader) {
      Ok(v) => v
      Err(e) => return Err(e)
    }
    let part_count = match kr_array_len(reader) {
      Ok(Some(count)) => count
      Ok(None) => return Err("produce partitions: null array")
      Err(e) => return Err(e)
    }
    for _p in 0..<part_count {
      let _index = match kr_i32(reader) {
        Ok(v) => v
        Err(e) => return Err(e)
      }
      let error = match kr_i16(reader) {
        Ok(v) => v
        Err(e) => return Err(e)
      }
      let base_offset = match kr_i64(reader) {
        Ok(v) => v
        Err(e) => return Err(e)
      }
      let _log_append_time = match kr_i64(reader) {
        Ok(v) => v
        Err(e) => return Err(e)
      }
      if error != 0 {
        return Err(kafka_txn_error_text("produce", error))
      }
      return Ok(base_offset)
    }
  }
  let _throttle = match kr_i32(reader) {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  Err("produce answered nothing for \{topic}[\{partition}]")
}

///|
/// Fetch v4: one partition, wait up to 300 ms for at least one byte —
/// an empty answer after the wait is the caller's "quiet", returned as
/// an empty record list rather than a socket timeout.
fn kafka_fetch(
  conn : KafkaConn,
  transport : KafkaTransport,
  topic : String,
  partition : Int32,
  fetch_offset : Int64,
  read_committed : Bool,
) -> Result[Array[KafkaRecord], String] {
  let body = Buffer::Buffer()
  kw_i32(body, -1) // replica_id: a consumer
  kw_i32(body, 300) // max_wait_ms
  kw_i32(body, 1) // min_bytes: answer as soon as there is anything
  kw_i32(body, 4 * 1024 * 1024) // max_bytes
  // isolation_level: 0 = read_uncommitted, 1 = read_committed (C5b). The
  // broker, not this client, hides aborted/open transactional records.
  body.write_byte(if read_committed { 1 } else { 0 })
  kw_i32(body, 1) // topics array: exactly one
  kw_string(body, topic)
  kw_i32(body, 1) // partitions array: exactly one
  kw_i32(body, partition)
  kw_i64(body, fetch_offset)
  kw_i32(body, 4 * 1024 * 1024) // partition_max_bytes
  let answer = match
    kafka_request(conn, transport, 1, 4, body.to_bytes(), 6000) {
    Ok(answer) => answer
    Err(e) => return Err(e)
  }
  let reader = @codec.Reader::new(answer)
  let _throttle = match kr_i32(reader) {
    Ok(v) => v
    Err(e) => return Err(e)
  }
  let topic_count = match kr_array_len(reader) {
    Ok(Some(count)) => count
    Ok(None) => return Err("fetch responses: null array")
    Err(e) => return Err(e)
  }
  let records : Array[KafkaRecord] = []
  for _t in 0..<topic_count {
    let _name = match kr_string(reader) {
      Ok(v) => v
      Err(e) => return Err(e)
    }
    let part_count = match kr_array_len(reader) {
      Ok(Some(count)) => count
      Ok(None) => return Err("fetch partitions: null array")
      Err(e) => return Err(e)
    }
    for _p in 0..<part_count {
      let _index = match kr_i32(reader) {
        Ok(v) => v
        Err(e) => return Err(e)
      }
      let error = match kr_i16(reader) {
        Ok(v) => v
        Err(e) => return Err(e)
      }
      let _high_watermark = match kr_i64(reader) {
        Ok(v) => v
        Err(e) => return Err(e)
      }
      let _last_stable_offset = match kr_i64(reader) {
        Ok(v) => v
        Err(e) => return Err(e)
      }
      // aborted_transactions: a nullable array of (producer_id, first_offset)
      match kr_array_len(reader) {
        Ok(Some(count)) =>
          for _a in 0..<count {
            let _producer = kr_i64(reader)
            let _first = kr_i64(reader)
          }
        Ok(None) => ()
        Err(e) => return Err(e)
      }
      let bytes = match kr_bytes_field(reader) {
        Ok(bytes) => bytes
        Err(e) => return Err(e)
      }
      if error != 0 {
        return Err("fetch: broker error code \{error}")
      }
      match parse_batches(bytes, records) {
        Ok(_) => ()
        Err(e) => return Err(e)
      }
    }
  }
  Ok(records)
}

// ---------------------------------------------------------------------------
// Consumer groups (custom single-partition protocol)
//
// The group coordinator is a Kafka broker; the group protocol is our own
// ("moonflux" / "single-partition") so a source consumes exactly the
// topic/partition named in its URL. Members exchange a small metadata blob
// (topic, partition); the leader assigns each requested partition to one
// member deterministically by member id, and others receive an empty
// assignment. This is real JoinGroup/SyncGroup/Heartbeat fencing, but it is
// not the Java consumer's range/sticky assignor.

///|
priv enum KafkaGroupFailure {
  GroupRetry(Int32, String)
  GroupFatal(String)
}

///|
fn kafka_group_failure_text(failure : KafkaGroupFailure) -> String {
  match failure {
    GroupRetry(code, message) =>
      "group rejoin required (\{message}, error code \{code})"
    GroupFatal(message) => message
  }
}

///|
fn kafka_group_code_failure(code : Int32, what : String) -> KafkaGroupFailure {
  // ILLEGAL_GENERATION (22), UNKNOWN_MEMBER_ID (25), REBALANCE_IN_PROGRESS (27).
  if code == 22 || code == 25 || code == 27 {
    GroupRetry(code, "\{what}: broker error code \{code}")
  } else {
    GroupFatal("\{what}: broker error code \{code}")
  }
}

///|
/// The JoinGroup v1 answer: the member id the coordinator assigned, the
/// generation, the leader, and every member's protocol metadata. The leader
/// assigns; followers receive the leader's assignments through SyncGroup.
priv struct KafkaJoinResult {
  member_id : String
  generation_id : Int32
  leader_id : String
  members : Array[(String, Bytes)]
}

///|
priv struct KafkaGroupState {
  conn : KafkaConn
  transport : KafkaTransport
  mut member_id : String
  mut generation_id : Int32
  mut leader : Bool
  mut assigned : Bool
  mut last_heartbeat_ms : Int64
}

///|
fn kafka_group_close(group : KafkaGroupState) -> Unit {
  kafka_transport_close(group.transport)
}

///|
/// FindCoordinator v0 for a consumer group. The answer is advertised to the
/// bootstrap broker, not guessed from the topic leader.
fn kafka_find_coordinator(
  conn : KafkaConn,
  transport : KafkaTransport,
  group_id : String,
) -> Result[(String, Int32), KafkaGroupFailure] {
  let body = Buffer::Buffer()
  kw_string(body, group_id)
  let answer = match
    kafka_request(conn, transport, 10, 0, body.to_bytes(), 3000) {
    Ok(answer) => answer
    Err(e) => return Err(GroupFatal(e))
  }
  let reader = @codec.Reader::new(answer)
  let error = match kr_i16(reader) {
    Ok(v) => v
    Err(e) => return Err(GroupFatal(e))
  }
  if error != 0 {
    return Err(kafka_group_code_failure(error, "FindCoordinator"))
  }
  let _coordinator_id = match kr_i32(reader) {
    Ok(v) => v
    Err(e) => return Err(GroupFatal(e))
  }
  let host = match kr_string(reader) {
    Ok(v) => v
    Err(e) => return Err(GroupFatal(e))
  }
  let port = match kr_i32(reader) {
    Ok(v) => v
    Err(e) => return Err(GroupFatal(e))
  }
  Ok((host, port))
}

///|
fn kafka_open_group(
  leader_conn : KafkaConn,
  leader_transport : KafkaTransport,
  target : KafkaUrl,
) -> Result[KafkaGroupState, String] {
  let group_id = match target.group {
    Some(group_id) => group_id
    None => return Err("group is not configured")
  }
  let (host, port) = match
    kafka_find_coordinator(leader_conn, leader_transport, group_id) {
    Ok(address) => address
    Err(failure) => return Err(kafka_group_failure_text(failure))
  }
  let conn = KafkaConn::{ correlation: 0, }
  let transport = match kafka_connect(host, port, target, conn) {
    Ok(transport) => transport
    Err(e) => return Err(e)
  }
  Ok(KafkaGroupState::{
    conn,
    transport,
    member_id: "",
    generation_id: -1,
    leader: false,
    assigned: false,
    last_heartbeat_ms: 0L,
  })
}

///|
/// Our custom protocol metadata: version 1 + the one topic/partition the
/// source wants. The protocol type is "moonflux", so it never collides with
/// the Java consumer's "consumer" protocol subscribers.
fn kafka_group_member_metadata(target : KafkaUrl) -> Bytes {
  let metadata = Buffer::Buffer()
  kw_i16(metadata, 1)
  kw_string(metadata, target.topic)
  kw_i32(metadata, target.partition)
  metadata.to_bytes()
}

///|
/// Parses one member's metadata; malformed metadata gets no assignment rather
/// than failing the whole group (the leader cannot see that member's intent).
fn kafka_parse_member_metadata(metadata : Bytes) -> (String, Int32)? {
  let reader = @codec.Reader::new(metadata)
  let version = match kr_i16(reader) {
    Ok(v) => v
    Err(_) => return None
  }
  if version != 1 {
    return None
  }
  let topic = match kr_string(reader) {
    Ok(v) => v
    Err(_) => return None
  }
  let partition = match kr_i32(reader) {
    Ok(v) => v
    Err(_) => return None
  }
  Some((topic, partition))
}

///|
/// JoinGroup v1: member id "" requests a new identity; a known member id
/// rejoins after a rebalance. The response includes every member's metadata.
fn kafka_join_group(
  conn : KafkaConn,
  transport : KafkaTransport,
  target : KafkaUrl,
  group_id : String,
  member_id : String,
) -> Result[KafkaJoinResult, KafkaGroupFailure] {
  let body = Buffer::Buffer()
  kw_string(body, group_id)
  kw_i32(body, target.session_timeout_ms)
  kw_i32(body, target.rebalance_timeout_ms)
  kw_string(body, member_id)
  kw_string(body, "moonflux")
  kw_i32(body, 1) // one protocol: single-partition
  kw_string(body, "single-partition")
  kw_bytes(body, kafka_group_member_metadata(target))
  let answer = match
    kafka_request(
      conn,
      transport,
      11,
      1,
      body.to_bytes(),
      target.rebalance_timeout_ms + 2000,
    ) {
    Ok(answer) => answer
    Err(e) => return Err(GroupFatal(e))
  }
  let reader = @codec.Reader::new(answer)
  let error = match kr_i16(reader) {
    Ok(v) => v
    Err(e) => return Err(GroupFatal(e))
  }
  if error != 0 {
    return Err(kafka_group_code_failure(error, "JoinGroup"))
  }
  let generation_id = match kr_i32(reader) {
    Ok(v) => v
    Err(e) => return Err(GroupFatal(e))
  }
  let _protocol = match kr_string(reader) {
    Ok(v) => v
    Err(e) => return Err(GroupFatal(e))
  }
  let leader_id = match kr_string(reader) {
    Ok(v) => v
    Err(e) => return Err(GroupFatal(e))
  }
  let assigned_member_id = match kr_string(reader) {
    Ok(v) => v
    Err(e) => return Err(GroupFatal(e))
  }
  let member_count = match kr_array_len(reader) {
    Ok(Some(count)) => count
    Ok(None) => return Err(GroupFatal("JoinGroup: null members array"))
    Err(e) => return Err(GroupFatal(e))
  }
  let members : Array[(String, Bytes)] = []
  for _i in 0..<member_count {
    let id = match kr_string(reader) {
      Ok(v) => v
      Err(e) => return Err(GroupFatal(e))
    }
    let metadata = match kr_bytes_field(reader) {
      Ok(v) => v
      Err(e) => return Err(GroupFatal(e))
    }
    members.push((id, metadata))
  }
  Ok(KafkaJoinResult::{
    member_id: assigned_member_id,
    generation_id,
    leader_id,
    members,
  })
}

///|
/// SyncGroup v0. The leader passes assignments; followers pass an empty array
/// and wait for the coordinator to return their assignment bytes.
fn kafka_sync_group(
  conn : KafkaConn,
  transport : KafkaTransport,
  target : KafkaUrl,
  group_id : String,
  generation_id : Int32,
  member_id : String,
  assignments : Array[(String, Bytes)]?,
) -> Result[Array[(String, Int32)], KafkaGroupFailure] {
  let body = Buffer::Buffer()
  kw_string(body, group_id)
  kw_i32(body, generation_id)
  kw_string(body, member_id)
  match assignments {
    Some(assignments) => {
      kw_i32(body, assignments.length())
      for assignment in assignments {
        kw_string(body, assignment.0)
        kw_bytes(body, assignment.1)
      }
    }
    None => kw_i32(body, 0)
  }
  let answer = match
    kafka_request(
      conn,
      transport,
      14,
      0,
      body.to_bytes(),
      target.rebalance_timeout_ms + 2000,
    ) {
    Ok(answer) => answer
    Err(e) => return Err(GroupFatal(e))
  }
  let reader = @codec.Reader::new(answer)
  let error = match kr_i16(reader) {
    Ok(v) => v
    Err(e) => return Err(GroupFatal(e))
  }
  if error != 0 {
    return Err(kafka_group_code_failure(error, "SyncGroup"))
  }
  let bytes = match kr_bytes_field(reader) {
    Ok(v) => v
    Err(e) => return Err(GroupFatal(e))
  }
  let out : Array[(String, Int32)] = []
  if bytes.length() == 0 {
    return Ok(out)
  }
  let assignment_reader = @codec.Reader::new(bytes)
  let version = match kr_i16(assignment_reader) {
    Ok(v) => v
    Err(e) => return Err(GroupFatal(e))
  }
  if version != 1 {
    return Err(GroupFatal("unsupported group assignment version \{version}"))
  }
  let count = match kr_array_len(assignment_reader) {
    Ok(Some(count)) => count
    Ok(None) => return Err(GroupFatal("group assignment: null partitions"))
    Err(e) => return Err(GroupFatal(e))
  }
  for _i in 0..<count {
    let topic = match kr_string(assignment_reader) {
      Ok(v) => v
      Err(e) => return Err(GroupFatal(e))
    }
    let partition = match kr_i32(assignment_reader) {
      Ok(v) => v
      Err(e) => return Err(GroupFatal(e))
    }
    out.push((topic, partition))
  }
  Ok(out)
}

///|
/// Deterministically assigns each requested (topic, partition) to one member.
/// Members are sorted by id and the first claimant wins; everyone else gets
/// empty assignment bytes. This is the leader-side assignor for our custom
/// single-partition protocol.
fn kafka_group_assignments(
  members : Array[(String, Bytes)],
) -> Array[(String, Bytes)] {
  let ordered = members.copy()
  ordered.sort_by(fn(a, b) { a.0.compare(b.0) })
  let claimed : Map[String, String] = {}
  let out : Array[(String, Bytes)] = []
  for member in ordered {
    let (id, metadata) = member
    let mut assignment = b""
    match kafka_parse_member_metadata(metadata) {
      Some((topic, partition)) => {
        let key = "\{topic}:\{partition}"
        match claimed.get(key) {
          Some(_) => ()
          None => {
            claimed[key] = id
            let buf = Buffer::Buffer()
            kw_i16(buf, 1)
            kw_i32(buf, 1)
            kw_string(buf, topic)
            kw_i32(buf, partition)
            assignment = buf.to_bytes()
          }
        }
      }
      None => ()
    }
    out.push((id, assignment))
  }
  out
}

///|
fn kafka_group_assignment_contains(
  assignments : Array[(String, Int32)],
  topic : String,
  partition : Int32,
) -> Bool {
  for assignment in assignments {
    if assignment.0 == topic && assignment.1 == partition {
      return true
    }
  }
  false
}

///|
/// Heartbeat v0. The answer code is the coordinator's generation/rebalance
/// fence; codes 22/25/27 make the caller rejoin.
fn kafka_heartbeat(
  conn : KafkaConn,
  transport : KafkaTransport,
  group_id : String,
  generation_id : Int32,
  member_id : String,
) -> Result[Unit, KafkaGroupFailure] {
  let body = Buffer::Buffer()
  kw_string(body, group_id)
  kw_i32(body, generation_id)
  kw_string(body, member_id)
  let answer = match
    kafka_request(conn, transport, 12, 0, body.to_bytes(), 3000) {
    Ok(answer) => answer
    Err(e) => return Err(GroupFatal(e))
  }
  let reader = @codec.Reader::new(answer)
  let error = match kr_i16(reader) {
    Ok(v) => v
    Err(e) => return Err(GroupFatal(e))
  }
  if error != 0 {
    return Err(kafka_group_code_failure(error, "Heartbeat"))
  }
  Ok(())
}

///|
/// OffsetFetch v1: the group's committed offset for our exact topic/partition.
/// `None` means there is no committed offset yet; the caller then applies the
/// URL's `from` policy.
fn kafka_group_offset_fetch(
  conn : KafkaConn,
  transport : KafkaTransport,
  group_id : String,
  topic : String,
  partition : Int32,
) -> Result[Int64?, KafkaGroupFailure] {
  let body = Buffer::Buffer()
  kw_string(body, group_id)
  kw_i32(body, 1) // topics
  kw_string(body, topic)
  kw_i32(body, 1) // partitions
  kw_i32(body, partition)
  let answer = match
    kafka_request(conn, transport, 9, 1, body.to_bytes(), 3000) {
    Ok(answer) => answer
    Err(e) => return Err(GroupFatal(e))
  }
  let reader = @codec.Reader::new(answer)
  let topic_count = match kr_array_len(reader) {
    Ok(Some(count)) => count
    Ok(None) => return Err(GroupFatal("OffsetFetch: null topics"))
    Err(e) => return Err(GroupFatal(e))
  }
  for _t in 0..<topic_count {
    let _name = match kr_string(reader) {
      Ok(v) => v
      Err(e) => return Err(GroupFatal(e))
    }
    let part_count = match kr_array_len(reader) {
      Ok(Some(count)) => count
      Ok(None) => return Err(GroupFatal("OffsetFetch: null partitions"))
      Err(e) => return Err(GroupFatal(e))
    }
    for _p in 0..<part_count {
      let index = match kr_i32(reader) {
        Ok(v) => v
        Err(e) => return Err(GroupFatal(e))
      }
      let offset = match kr_i64(reader) {
        Ok(v) => v
        Err(e) => return Err(GroupFatal(e))
      }
      let _metadata = match kr_string(reader) {
        Ok(v) => v
        Err(e) => return Err(GroupFatal(e))
      }
      let error = match kr_i16(reader) {
        Ok(v) => v
        Err(e) => return Err(GroupFatal(e))
      }
      if error != 0 {
        return Err(kafka_group_code_failure(error, "OffsetFetch"))
      }
      if index == partition {
        return Ok(if offset < 0L { None } else { Some(offset) })
      }
    }
  }
  Err(GroupFatal("OffsetFetch answered nothing for \{topic}[\{partition}]"))
}

///|
/// OffsetCommit v2 while the caller owns a live generation. The commit is
/// made only after the previous batch has been processed (at-least-once).
fn kafka_group_offset_commit(
  conn : KafkaConn,
  transport : KafkaTransport,
  group_id : String,
  generation_id : Int32,
  member_id : String,
  topic : String,
  partition : Int32,
  offset : Int64,
) -> Result[Unit, KafkaGroupFailure] {
  let body = Buffer::Buffer()
  kw_string(body, group_id)
  kw_i32(body, generation_id)
  kw_string(body, member_id)
  kw_i64(body, -1L) // retention_time: broker default
  kw_i32(body, 1) // topics
  kw_string(body, topic)
  kw_i32(body, 1) // partitions
  kw_i32(body, partition)
  kw_i64(body, offset)
  kw_string(body, "") // metadata
  let answer = match
    kafka_request(conn, transport, 8, 2, body.to_bytes(), 3000) {
    Ok(answer) => answer
    Err(e) => return Err(GroupFatal(e))
  }
  let reader = @codec.Reader::new(answer)
  let topic_count = match kr_array_len(reader) {
    Ok(Some(count)) => count
    Ok(None) => return Err(GroupFatal("OffsetCommit: null topics"))
    Err(e) => return Err(GroupFatal(e))
  }
  let mut committed = false
  for _t in 0..<topic_count {
    let _name = match kr_string(reader) {
      Ok(v) => v
      Err(e) => return Err(GroupFatal(e))
    }
    let part_count = match kr_array_len(reader) {
      Ok(Some(count)) => count
      Ok(None) => return Err(GroupFatal("OffsetCommit: null partitions"))
      Err(e) => return Err(GroupFatal(e))
    }
    for _p in 0..<part_count {
      let index = match kr_i32(reader) {
        Ok(v) => v
        Err(e) => return Err(GroupFatal(e))
      }
      let error = match kr_i16(reader) {
        Ok(v) => v
        Err(e) => return Err(GroupFatal(e))
      }
      if error != 0 {
        return Err(kafka_group_code_failure(error, "OffsetCommit"))
      }
      if index == partition {
        committed = true
      }
    }
  }
  if committed {
    Ok(())
  } else {
    Err(GroupFatal("OffsetCommit answered nothing for \{topic}[\{partition}]"))
  }
}

///|
/// Joins (or rejoins) and synchronizes once. Leader members compute the
/// assignment from the JoinGroup member list; followers send no assignment
/// and receive the leader's bytes from SyncGroup.
fn kafka_group_join_and_sync(
  target : KafkaUrl,
  group : KafkaGroupState,
) -> Result[Unit, KafkaGroupFailure] {
  let group_id = match target.group {
    Some(group_id) => group_id
    None => return Err(GroupFatal("group is not configured"))
  }
  let join = match
    kafka_join_group(
      group.conn,
      group.transport,
      target,
      group_id,
      group.member_id,
    ) {
    Ok(join) => join
    Err(failure) => return Err(failure)
  }
  group.member_id = join.member_id
  group.generation_id = join.generation_id
  group.leader = join.leader_id == join.member_id
  let assignments = if group.leader {
    Some(kafka_group_assignments(join.members))
  } else {
    None
  }
  let assigned = match
    kafka_sync_group(
      group.conn,
      group.transport,
      target,
      group_id,
      join.generation_id,
      join.member_id,
      assignments,
    ) {
    Ok(assigned) => assigned
    Err(failure) => return Err(failure)
  }
  group.last_heartbeat_ms = kafka_now_ms()
  group.assigned = kafka_group_assignment_contains(
    assigned,
    target.topic,
    target.partition,
  )
  Ok(())
}

///|
/// Rejoin after a rebalance/fence, retrying a bounded number of times. A
/// UNKNOWN_MEMBER_ID response discards the id; other retryable fences keep it
/// so the coordinator can recognize the same member.
fn kafka_group_rejoin(
  target : KafkaUrl,
  group : KafkaGroupState,
) -> Result[Unit, String] {
  let mut last = "group rejoin did not complete"
  for _i in 0..<3 {
    match kafka_group_join_and_sync(target, group) {
      Ok(_) => return Ok(())
      Err(GroupRetry(code, message)) => {
        if code == 25 {
          group.member_id = ""
        }
        last = kafka_group_failure_text(GroupRetry(code, message))
      }
      Err(GroupFatal(message)) => return Err(message)
    }
  }
  Err(last)
}

///|
/// Ensures membership is current and heartbeats when due. Rebalance-fenced
/// heartbeats trigger a bounded rejoin; other failures are returned.
fn kafka_group_ensure(
  target : KafkaUrl,
  group : KafkaGroupState,
) -> Result[Unit, String] {
  if group.member_id == "" {
    return kafka_group_rejoin(target, group)
  }
  let now = kafka_now_ms()
  if now - group.last_heartbeat_ms < target.heartbeat_ms.to_int64() {
    return Ok(())
  }
  let group_id = match target.group {
    Some(group_id) => group_id
    None => return Err("group is not configured")
  }
  match
    kafka_heartbeat(
      group.conn,
      group.transport,
      group_id,
      group.generation_id,
      group.member_id,
    ) {
    Ok(_) => {
      group.last_heartbeat_ms = now
      Ok(())
    }
    Err(GroupRetry(code, _message)) => {
      if code == 25 {
        group.member_id = ""
      }
      kafka_group_rejoin(target, group)
    }
    Err(GroupFatal(message)) => Err(message)
  }
}

///|
fn kafka_group_commit(
  target : KafkaUrl,
  group : KafkaGroupState,
  offset : Int64,
) -> Result[Unit, String] {
  let group_id = match target.group {
    Some(group_id) => group_id
    None => return Err("group is not configured")
  }
  match
    kafka_group_offset_commit(
      group.conn,
      group.transport,
      group_id,
      group.generation_id,
      group.member_id,
      target.topic,
      target.partition,
      offset,
    ) {
    Ok(_) => Ok(())
    Err(failure) => Err(kafka_group_failure_text(failure))
  }
}

// ---------------------------------------------------------------------------
// The connector pair

///|
/// A session that resolves the leader once and keeps the connection. A
/// failed operation drops the session so the next attempt re-resolves
/// metadata — the Kafka way to survive a leader moving is to ask
/// again, not to guess.
priv struct KafkaSession {
  conn : KafkaConn
}

///|
/// Opens a session against the bootstrap broker and converges on the
/// leader for `topic[partition]` (the same broker, in the common case).
fn kafka_open_session(
  target : KafkaUrl,
) -> Result[(KafkaSession, KafkaTransport), String] {
  let conn = KafkaConn::{ correlation: 0, }
  let bootstrap = match kafka_connect(target.host, target.port, target, conn) {
    Ok(transport) => transport
    Err(e) => return Err(e)
  }
  let leader = match
    kafka_leader(conn, bootstrap, target.topic, target.partition) {
    Ok(leader) => leader
    Err(e) => {
      kafka_transport_close(bootstrap)
      return Err(e)
    }
  }
  let want = "\{target.host}:\{target.port}"
  if leader != want {
    let (host, port) = match leader.rev_split_once(":") {
      Some((host, port)) =>
        match (Ok(@string.parse_int(port.to_owned())) catch { e => Err(e) }) {
          Ok(port) => (host.to_owned(), port)
          Err(_) => (leader, if target.tls { 9093 } else { 9092 })
        }
      None => (leader, if target.tls { 9093 } else { 9092 })
    }
    kafka_transport_close(bootstrap)
    let transport = match kafka_connect(host, port, target, conn) {
      Ok(transport) => transport
      Err(e) => return Err(e)
    }
    return Ok((KafkaSession::{ conn, }, transport))
  }
  Ok((KafkaSession::{ conn, }, bootstrap))
}

///|
/// The sink's session state: the connection plus the socket it owns.
/// A `None` transport means the next flush opens (or re-opens) everything.
priv struct KafkaSinkState {
  mut session : KafkaSession?
  mut transport : KafkaTransport?
  /// Idempotent producer identity (initialized=false until InitProducerId).
  mut initialized : Bool
  mut producer_id : Int64
  mut producer_epoch : Int32
  /// Next baseSequence for a new batch of this sink's single partition.
  mut next_sequence : Int32
  /// A failed batch keeps its base sequence across reconnects so a retry is
  /// deduplicated by the broker instead of being assigned a fresh sequence.
  mut pending_sequence : Int32?
  mut pending_count : Int32
  /// C5b: a transactional sink that the broker fenced (error 47) stops
  /// sending until the process (sink instance) is restarted; silently
  /// re-initializing would fence the producer that took the id over.
  mut fenced : Bool
}

///|
fn open_sink_stream(
  state : KafkaSinkState,
  target : KafkaUrl,
) -> Result[KafkaTransport, String] {
  let (session, transport) = match kafka_open_session(target) {
    Ok(parts) => parts
    Err(e) => return Err(e)
  }
  state.session = Some(session)
  state.transport = Some(transport)
  if target.idempotent && !state.initialized {
    let txn_id : String? = if target.transactional {
      target.transactional_id
    } else {
      None
    }
    match kafka_init_producer_id(session.conn, transport, txn_id) {
      Ok((producer_id, producer_epoch)) => {
        state.producer_id = producer_id
        state.producer_epoch = producer_epoch
        state.initialized = true
      }
      Err(e) => {
        kafka_transport_close(transport)
        state.session = None
        state.transport = None
        return Err(e)
      }
    }
  }
  Ok(transport)
}

///|
/// The transactional sink's failure path (C5b). Fenced producers stop until
/// restart. A broker error code ends the open Kafka transaction with an
/// explicit EndTxn(abort) and forgets the producer identity, so the retry
/// re-initializes (new epoch, fresh sequence) and resends the batch as a new
/// transaction. A transport failure also forgets the transactional producer:
/// the retry re-initializes and the broker aborts any incomplete
/// transaction of the old epoch; if the lost message was the commit
/// acknowledgement, the batch is resent, which is at-least-once (documented).
fn kafka_sink_fail(
  state : KafkaSinkState,
  target : KafkaUrl,
  conn : KafkaConn,
  transport : KafkaTransport,
  e : String,
) -> Result[Unit, String] {
  if e.contains("producer fenced") {
    state.fenced = true
    kafka_transport_close(transport)
    state.session = None
    state.transport = None
    return Err(e)
  }
  if target.transactional && kafka_error_is_broker_code(e) {
    match target.transactional_id {
      Some(tid) =>
        match
          kafka_end_txn(
            conn,
            transport,
            tid,
            state.producer_id,
            state.producer_epoch,
            false,
          ) {
          Ok(_) => ()
          Err(_) => ()
        }
      None => ()
    }
  }
  kafka_transport_close(transport)
  state.session = None
  state.transport = None
  kafka_sink_reset_producer(state, target)
  Err(e)
}

///|
/// C5b: forget the transactional producer identity so the retry calls
/// InitProducerId again (which aborts any incomplete transaction of the old
/// epoch and starts a fresh sequence space). Non-transactional idempotent
/// sinks keep their identity and pending sequence across reconnects.
fn kafka_sink_reset_producer(state : KafkaSinkState, target : KafkaUrl) -> Unit {
  if target.transactional {
    state.initialized = false
    state.pending_sequence = None
    state.pending_count = 0
    state.next_sequence = 0
  }
}

///|
/// C5b: commit the open Kafka transaction. A broker error code goes through
/// the shared failure path (47 = fenced stops the sink; other codes abort and
/// reset). A transport failure is ambiguous: the commit may or may not have
/// reached the coordinator. Reconnect WITHOUT InitProducerId (a new epoch
/// would fence this producer and could not tell us the outcome) and repeat
/// EndTxn with the same producer id/epoch: the coordinator's EndTxn is
/// idempotent for the same outcome, so the batch is neither lost nor
/// duplicated. Only a failed reconnect resets the producer (at-least-once).
fn kafka_sink_commit_txn(
  state : KafkaSinkState,
  target : KafkaUrl,
  conn : KafkaConn,
  transport : KafkaTransport,
  transactional_id : String,
) -> Result[Unit, String] {
  match
    kafka_end_txn(
      conn,
      transport,
      transactional_id,
      state.producer_id,
      state.producer_epoch,
      true,
    ) {
    Ok(_) => Ok(())
    Err(e) =>
      if kafka_error_is_broker_code(e) {
        kafka_sink_fail(state, target, conn, transport, e)
      } else {
        kafka_transport_close(transport)
        state.session = None
        state.transport = None
        match kafka_open_session(target) {
          Ok((session, fresh)) => {
            state.session = Some(session)
            state.transport = Some(fresh)
            match
              kafka_end_txn(
                session.conn,
                fresh,
                transactional_id,
                state.producer_id,
                state.producer_epoch,
                true,
              ) {
              Ok(_) => Ok(())
              Err(e2) => kafka_sink_fail(state, target, session.conn, fresh, e2)
            }
          }
          Err(e2) => {
            kafka_sink_reset_producer(state, target)
            Err("EndTxn: \{e}; reconnect failed: \{e2}")
          }
        }
      }
  }
}

///|
/// Kafka sink: publish each batch's records in one v2 record batch to
/// the URL's topic partition, acks=1. Record keys and timestamps are
/// preserved; partition 0 unless the URL says otherwise.
pub fn kafka_sink(url : String) -> Sink {
  let parsed = parse_kafka_url(url)
  let state : KafkaSinkState = KafkaSinkState::{
    session: None,
    transport: None,
    initialized: false,
    producer_id: -1L,
    producer_epoch: -1,
    next_sequence: 0,
    pending_sequence: None,
    pending_count: 0,
    fenced: false,
  }
  Sink::{
    name: "kafka-produce:\{url}",
    flush: fn(records) {
      let target = match parsed {
        Ok(target) => target
        Err(e) => return Err(e)
      }
      if target.partitions.length() > 0 {
        return Err("kafka ?partitions= is only valid for a source, not a sink")
      }
      if target.isolation is Some(_) {
        return Err("kafka ?isolation= is only valid for a source, not a sink")
      }
      if records.length() == 0 {
        return Ok(())
      }
      if state.fenced {
        return Err(
          "produce: producer fenced (error 47): another producer took over the transactional_id; this sink stops until restart",
        )
      }
      let transport = match state.transport {
        Some(transport) => transport
        None =>
          match open_sink_stream(state, target) {
            Ok(transport) => transport
            Err(e) => return Err(e)
          }
      }
      let conn = match state.session {
        Some(session) => session.conn
        None => return Err("kafka session lost")
      }
      let txn_id : String? = if target.transactional {
        target.transactional_id
      } else {
        None
      }
      // C5b: begin (or rejoin, on a retry) the Kafka transaction of this
      // batch before the first Produce. A broker denial is handled by the
      // shared failure path (explicit abort, new producer epoch on retry).
      if target.transactional {
        match txn_id {
          Some(tid) =>
            match
              kafka_add_partitions_to_txn(
                conn,
                transport,
                tid,
                state.producer_id,
                state.producer_epoch,
                target.topic,
                target.partition,
              ) {
              Ok(_) => ()
              Err(e) =>
                return kafka_sink_fail(state, target, conn, transport, e)
            }
          None =>
            return Err("internal: transactional sink without transactional_id")
        }
      }
      let base_sequence = if target.idempotent {
        match state.pending_sequence {
          Some(sequence) => {
            if records.length() != state.pending_count {
              return Err(
                "idempotent kafka sink retry changed the batch size (\{state.pending_count} -> \{records.length()}); refusing to reuse a producer sequence for a different batch",
              )
            }
            sequence
          }
          None => state.next_sequence
        }
      } else {
        -1
      }
      if target.idempotent {
        state.pending_sequence = Some(base_sequence)
        state.pending_count = records.length()
      }
      let producer_id = if target.idempotent { state.producer_id } else { -1L }
      let producer_epoch = if target.idempotent {
        state.producer_epoch
      } else {
        -1
      }
      let batch = build_batch_with_producer(
        records,
        @env.now().reinterpret_as_int64(),
        target.gzip,
        producer_id,
        producer_epoch,
        base_sequence,
        target.transactional,
      )
      match
        kafka_produce(
          conn,
          transport,
          target.topic,
          target.partition,
          batch,
          target.acks,
          txn_id,
        ) {
        Ok(_) =>
          if target.transactional {
            // C5b: the batch is durable in the broker's transaction log,
            // but only EndTxn(commit) makes it visible to read_committed.
            match txn_id {
              Some(tid) =>
                match
                  kafka_sink_commit_txn(state, target, conn, transport, tid) {
                  Ok(_) => {
                    state.next_sequence = base_sequence + records.length()
                    state.pending_sequence = None
                    Ok(())
                  }
                  Err(e) => Err(e)
                }
              None =>
                return Err(
                  "internal: transactional sink without transactional_id",
                )
            }
          } else {
            if target.idempotent {
              state.next_sequence = base_sequence + records.length()
              state.pending_sequence = None
            }
            Ok(())
          }
        Err(e) => kafka_sink_fail(state, target, conn, transport, e)
      }
    },
  }
}

///|
/// A source's session and read position. Without a group the offset is this
/// process's memory (the original P20 behavior); with a group the offset is
/// committed through OffsetCommit after the previous batch was processed.
priv struct KafkaSourceState {
  mut session : KafkaSession?
  mut transport : KafkaTransport?
  mut next_offset : Int64
  mut resolved : Bool
  mut group : KafkaGroupState?
  mut pending_commit : Int64?
}

///|
fn kafka_source_drop_group(state : KafkaSourceState) -> Unit {
  match state.group {
    Some(group) => {
      kafka_group_close(group)
      state.group = None
    }
    None => ()
  }
}

///|
/// One group-mode pull. Membership is ensured first (JoinGroup/SyncGroup on
/// first use, Heartbeat when due, bounded rejoin after a fence). The
/// coordinator alone decides which member owns our partition; an unassigned
/// member stays in the group and returns Quiet. The previous batch's next
/// offset is committed only while we still own the partition, so losing it
/// can cause replay (at-least-once) but never moves a newer owner's offset
/// backwards.
fn kafka_source_group_pull(
  target : KafkaUrl,
  state : KafkaSourceState,
  conn : KafkaConn,
  transport : KafkaTransport,
) -> Result[SourcePull, String] {
  if state.group is None {
    let opened = match kafka_open_group(conn, transport, target) {
      Ok(group) => group
      Err(e) => return Err(e)
    }
    state.group = Some(opened)
    state.resolved = false
  }
  let group = match state.group {
    Some(group) => group
    None => return Err("kafka group lost")
  }
  let previous_generation = group.generation_id
  match kafka_group_ensure(target, group) {
    Ok(_) => ()
    Err(e) => {
      kafka_group_close(group)
      state.group = None
      return Err(e)
    }
  }
  if group.generation_id != previous_generation {
    state.resolved = false
  }
  if !group.assigned {
    // Not our partition (or the link was fenced and another member now owns
    // it). Do not commit: a newer owner may already be ahead.
    state.pending_commit = None
    state.resolved = false
    return Ok(Quiet)
  }
  match state.pending_commit {
    Some(offset) =>
      match kafka_group_commit(target, group, offset) {
        Ok(_) => state.pending_commit = None
        Err(e) => {
          kafka_group_close(group)
          state.group = None
          return Err(e)
        }
      }
    None => ()
  }
  if !state.resolved {
    let group_id = match target.group {
      Some(group_id) => group_id
      None => return Err("group is not configured")
    }
    let committed = match
      kafka_group_offset_fetch(
        group.conn,
        group.transport,
        group_id,
        target.topic,
        target.partition,
      ) {
      Ok(offset) => offset
      Err(failure) => {
        kafka_group_close(group)
        state.group = None
        return Err(kafka_group_failure_text(failure))
      }
    }
    let offset = match committed {
      Some(offset) => offset
      None =>
        match target.from {
          At(offset) => offset
          Earliest | Latest => {
            let timestamp = if target.from is Earliest { -2L } else { -1L }
            match
              kafka_resolve_offset(
                conn,
                transport,
                target.topic,
                target.partition,
                timestamp,
              ) {
              Ok(offset) => offset
              Err(e) => {
                kafka_group_close(group)
                state.group = None
                kafka_transport_close(transport)
                state.session = None
                state.transport = None
                state.resolved = false
                return Err(e)
              }
            }
          }
        }
    }
    state.next_offset = offset
    state.resolved = true
  }
  let records = match
    kafka_fetch(
      conn,
      transport,
      target.topic,
      target.partition,
      state.next_offset,
      target.isolation == Some("read_committed"),
    ) {
    Ok(records) => records
    Err(e) => {
      kafka_group_close(group)
      state.group = None
      kafka_transport_close(transport)
      state.session = None
      state.transport = None
      state.resolved = false
      return Err(e)
    }
  }
  if records.length() == 0 {
    return Ok(Quiet)
  }
  let out : Array[@protocol.Record] = []
  let mut highest = state.next_offset
  for entry in records {
    out.push(entry.record)
    if entry.offset >= highest {
      highest = entry.offset + 1L
    }
  }
  state.next_offset = highest
  state.pending_commit = Some(highest)
  Ok(Records(out))
}

///|
/// Kafka source: resolve the start offset once (`from`) without a group, or
/// join a group and use its committed offset (falling back to `from`) when
/// `?group=` is present. Each pull fetches one window; records keep their
/// Kafka offsets, keys, headers and timestamps. An empty response after the
/// broker's own wait is `Quiet`.
fn kafka_source_single(
  parsed : Result[KafkaUrl, String],
  url : String,
) -> Source {
  let retryable = match parsed {
    Ok(target) => target.group is Some(_)
    Err(_) => false
  }
  let state : KafkaSourceState = KafkaSourceState::{
    session: None,
    transport: None,
    next_offset: 0L,
    resolved: false,
    group: None,
    pending_commit: None,
  }
  Source::{
    name: "kafka:\{url}",
    retryable,
    pull: fn() {
      let target = match parsed {
        Ok(target) => target
        Err(e) => return Err(e)
      }
      let transport = match state.transport {
        Some(transport) => transport
        None => {
          let (session, transport) = match kafka_open_session(target) {
            Ok(parts) => parts
            Err(e) => return Err(e)
          }
          state.session = Some(session)
          state.transport = Some(transport)
          state.resolved = false
          transport
        }
      }
      let conn = match state.session {
        Some(s) => s.conn
        None => return Err("kafka session lost")
      }
      if target.group is Some(_) {
        return kafka_source_group_pull(target, state, conn, transport)
      }
      if !state.resolved {
        match target.from {
          At(offset) => state.next_offset = offset
          Earliest | Latest => {
            let timestamp = if target.from is Earliest { -2L } else { -1L }
            match
              kafka_resolve_offset(
                conn,
                transport,
                target.topic,
                target.partition,
                timestamp,
              ) {
              Ok(offset) => state.next_offset = offset
              Err(e) => {
                kafka_transport_close(transport)
                state.session = None
                state.transport = None
                return Err(e)
              }
            }
          }
        }
        state.resolved = true
      }
      let records = match
        kafka_fetch(
          conn,
          transport,
          target.topic,
          target.partition,
          state.next_offset,
          target.isolation == Some("read_committed"),
        ) {
        Ok(records) => records
        Err(e) => {
          kafka_transport_close(transport)
          state.session = None
          state.transport = None
          state.resolved = false
          return Err(e)
        }
      }
      if records.length() == 0 {
        return Ok(Quiet)
      }
      let out : Array[@protocol.Record] = []
      let mut highest = state.next_offset
      for entry in records {
        out.push(entry.record)
        if entry.offset >= highest {
          highest = entry.offset + 1L
        }
      }
      state.next_offset = highest
      Ok(Records(out))
    },
  }
}

///|
fn kafka_url_with_partition(target : KafkaUrl, partition : Int32) -> KafkaUrl {
  KafkaUrl::{
    host: target.host,
    port: target.port,
    topic: target.topic,
    partition,
    partitions: [],
    from: target.from,
    gzip: target.gzip,
    tls: target.tls,
    ca: target.ca,
    sasl: target.sasl,
    user: target.user,
    password: target.password,
    acks: target.acks,
    idempotent: target.idempotent,
    transactional: target.transactional,
    transactional_id: target.transactional_id,
    isolation: target.isolation,
    group: target.group,
    session_timeout_ms: target.session_timeout_ms,
    rebalance_timeout_ms: target.rebalance_timeout_ms,
    heartbeat_ms: target.heartbeat_ms,
  }
}

///|
priv struct KafkaFanoutState {
  sources : Array[Source]
  mut cursor : Int32
}

///|
/// Kafka source. With `?partitions=0,1,2` the URL expands into one
/// single-partition reader per partition; each pull round-robins one reader,
/// so an idle partition does not multiply the fetch deadline. Each reader is
/// a full source: with `?group=` every partition joins the same group as its
/// own member under the existing custom single-partition protocol, so
/// assignment, generation fences and commits stay per partition. The fanout
/// does not reorder records inside one partition.
pub fn kafka_source(url : String) -> Source {
  let parsed = parse_kafka_url(url)
  let parts : Array[Int32] = match parsed {
    Ok(target) if target.partitions.length() > 0 => target.partitions
    Ok(target) => [target.partition]
    Err(_) => []
  }
  if parts.length() <= 1 {
    return kafka_source_single(parsed, url)
  }
  let sources : Array[Source] = []
  match parsed {
    Ok(target) =>
      for p in parts {
        sources.push(
          kafka_source_single(Ok(kafka_url_with_partition(target, p)), url),
        )
      }
    Err(_) => ()
  }
  let retryable = match parsed {
    Ok(target) => target.group is Some(_)
    Err(_) => false
  }
  let fan = KafkaFanoutState::{ sources, cursor: 0, }
  Source::{
    name: "kafka:\{url}",
    retryable,
    pull: fn() {
      let n = fan.sources.length()
      if n == 0 {
        return Ok(Quiet)
      }
      let idx = fan.cursor % n
      fan.cursor = if idx + 1 >= n { 0 } else { idx + 1 }
      (fan.sources[idx.to_int()].pull)()
    },
  }
}
