// SPDX-License-Identifier: Apache-2.0
// Producer / Consumer: request framing, request-id echo enforcement,
// and the typed command calls. Transport-agnostic.

///|
/// A connected producer session.
pub struct Producer {
  conn : Conn
  mut next_rid : Int32
  session : (Int32, Int32)
  /// Capabilities advertised in WELCOME. A capability is only usable
  /// when both sides advertised it; an old server's WELCOME has no tail
  /// and therefore yields 0.
  caps : Int32
  /// C1 producer identity. `producer_id < 0` means the session is a
  /// plain at-least-once producer and every send stays on v1.
  mut producer_id : Int64
  mut producer_epoch : Int32
  mut next_sequence : Int32
}

///|
/// A connected consumer session.
pub struct Consumer {
  conn : Conn
  mut next_rid : Int32
  session : (Int32, Int32)
  /// Capabilities advertised in WELCOME (0 against an old server). The
  /// opt-in read_committed fetch refuses to send its command unless the
  /// server advertised `HELLO_CAP_READ_COMMITTED`.
  caps : Int32
}

///|
/// Raises a client-side protocol failure.
#derive(Debug, Eq)
pub(all) suberror ClientError {
  /// Transport failure (connect/send/recv/close).
  Transport(String)
  /// The server rejected the handshake or a command: stable code +
  /// message as sent by the server.
  Server(Int32, String)
  /// The reply frame did not match the request (id or command kind).
  Protocol(String)
}

///|
pub impl Show for ClientError with fn output(self, logger) {
  match self {
    Transport(msg) => logger.write_string("Transport(\{msg})")
    Server(code, msg) => logger.write_string("Server(code=\{code}, \{msg})")
    Protocol(msg) => logger.write_string("Protocol(\{msg})")
  }
}

///|
/// Performs the HELLO/WELCOME handshake on a fresh connection, and then
/// the credential exchange when a token is supplied (P12).
///
/// The token is a *parameter*, never read from the environment: the
/// kernel does not know what a credential file or an env var is, and a
/// client library that read one would make every embedding of it a
/// security decision it did not make.
pub fn handshake_with(
  conn : Conn,
  token : String?,
) -> Result[(Int32, Int32), ClientError] {
  match handshake_caps_with(conn, token) {
    Ok((major, minor, _caps)) => Ok((major, minor))
    Err(e) => Err(e)
  }
}

///|
/// The capability-aware handshake used by `Producer`. Sends the
/// idempotent-producer capability request and returns what the server
/// advertised. The default client API never sends v2 data unless the
/// caller explicitly initialized idempotent production and the server
/// advertised the capability.
fn handshake_caps_with(
  conn : Conn,
  token : String?,
) -> Result[(Int32, Int32, Int32), ClientError] {
  let (major, minor, caps) = match hello_exchange(conn) {
    Ok(parts) => parts
    Err(e) => return Err(e)
  }
  match token {
    None => Ok((major, minor, caps))
    Some(token) => {
      match
        conn.send_frame(Frame::{
          cmd: CMD_AUTH,
          rid: 1,
          payload: @utf8.encode(token[0:token.length()]),
        }) {
        Ok(_) => ()
        Err(e) => return Err(Transport(e))
      }
      let reply = match conn.recv_frame() {
        Ok(Some(reply)) => reply
        Ok(None) => return Err(Transport("server closed during authentication"))
        Err(e) => return Err(Transport(e))
      }
      match reply.cmd {
        CMD_OK => Ok((major, minor, caps))
        CMD_ERR => {
          let (code, message) = decode_error(reply.payload)
          Err(Server(code, message))
        }
        other => Err(Protocol("expected OK from AUTH, got cmd \{other}"))
      }
    }
  }
}

///|
/// Performs the HELLO/WELCOME exchange and returns version + server
/// capabilities. HELLO carries the additive capability tail; a server
/// that predates it ignores the tail and answers without one, which
/// decodes as capabilities = 0.
fn hello_exchange(conn : Conn) -> Result[(Int32, Int32, Int32), ClientError] {
  match
    conn.send_frame(Frame::{
      cmd: CMD_HELLO,
      rid: 0,
      payload: encode_hello_caps(
        1,
        0,
        HELLO_CAP_IDEMPOTENT_PRODUCER |
        HELLO_CAP_TRANSACTIONS |
        HELLO_CAP_READ_COMMITTED |
        HELLO_CAP_TXN_PIPELINE,
      ),
    }) {
    Ok(_) => ()
    Err(e) => return Err(Transport(e))
  }
  let reply = match conn.recv_frame() {
    Ok(Some(reply)) => reply
    Ok(None) => return Err(Transport("server closed during handshake"))
    Err(e) => return Err(Transport(e))
  }
  match reply.cmd {
    CMD_WELCOME =>
      match decode_hello_caps(reply.payload) {
        Ok((major, minor, caps)) => Ok((major, minor, caps))
        Err(e) => Err(Protocol(e))
      }
    CMD_ERR => {
      let (code, message) = decode_error(reply.payload)
      Err(Server(code, message))
    }
    _ => Err(Protocol("expected WELCOME, got cmd \{reply.cmd}"))
  }
}

///|
/// Performs the HELLO/WELCOME handshake without advertising
/// capabilities (the shape old clients used, kept for callers that
/// only need the public version pair).
fn handshake(conn : Conn) -> Result[(Int32, Int32), ClientError] {
  match handshake_caps_with(conn, None) {
    Ok((major, minor, _caps)) => Ok((major, minor))
    Err(e) => Err(e)
  }
}

///|
/// Sends one request and validates the echoed request id.
fn request(
  conn : Conn,
  rid : Int32,
  cmd : Int32,
  payload : Bytes,
) -> Result[Frame, ClientError] {
  match conn.send_frame(Frame::{ cmd, rid, payload, }) {
    Ok(_) => ()
    Err(e) => return Err(Transport(e))
  }
  let reply = match conn.recv_frame() {
    Ok(Some(reply)) => reply
    Ok(None) => return Err(Transport("server closed mid-request"))
    Err(e) => return Err(Transport(e))
  }
  if reply.rid != rid {
    return Err(Protocol("reply request id \{reply.rid} does not match \{rid}"))
  }
  Ok(reply)
}

///|
/// Wraps an already-connected pipe (tests, loopback), presenting a
/// credential when one is supplied (P12).
pub fn Producer::from_conn_with(
  conn : Conn,
  token : String?,
) -> Result[Producer, ClientError] {
  let (major, minor, caps) = match handshake_caps_with(conn, token) {
    Ok(parts) => parts
    Err(e) => return Err(e)
  }
  Ok(Producer::{
    conn,
    next_rid: 2,
    session: (major, minor),
    caps,
    producer_id: -1L,
    producer_epoch: 0,
    next_sequence: 0,
  })
}

///|
/// Wraps an already-connected pipe (tests, loopback).
pub fn Producer::from_conn(conn : Conn) -> Result[Producer, ClientError] {
  let (major, minor, caps) = match handshake_caps_with(conn, None) {
    Ok(parts) => parts
    Err(e) => return Err(e)
  }
  Ok(Producer::{
    conn,
    next_rid: 1,
    session: (major, minor),
    caps,
    producer_id: -1L,
    producer_epoch: 0,
    next_sequence: 0,
  })
}

///|
/// The server's advertised protocol version.
pub fn Producer::session_version(self : Producer) -> (Int32, Int32) {
  self.session
}

///|
/// Whether the server advertised the C1 idempotent-producer
/// capability in WELCOME. An old server's WELCOME has no capability
/// tail and this is false.
pub fn Producer::supports_idempotent(self : Producer) -> Bool {
  (self.caps & HELLO_CAP_IDEMPOTENT_PRODUCER) != 0
}

///|
/// The current C1 identity as `(producer_id, epoch, next_sequence)`, or
/// `None` while this session is still a plain producer.
pub fn Producer::producer_identity(self : Producer) -> (Int64, Int32, Int32)? {
  if self.producer_id < 0L {
    None
  } else {
    Some((self.producer_id, self.producer_epoch, self.next_sequence))
  }
}

///|
/// Initializes C1 idempotent production on this session. On the first
/// call the server allocates a fresh `producer_id`; calling it again
/// on the same session re-initializes that id and bumps its epoch,
/// resetting the sequence space to 0. Fails before any write when the
/// server did not advertise the capability — there is no silent
/// downgrade to at-least-once.
pub fn Producer::init_idempotent(
  self : Producer,
) -> Result[(Int64, Int32), ClientError] {
  if !self.supports_idempotent() {
    return Err(
      Protocol(
        "server did not advertise the idempotent-producer capability; a C1-capable serve/sc is required",
      ),
    )
  }
  let rid = self.next_rid
  self.next_rid += 1
  let reply = match
    request(
      self.conn,
      rid,
      CMD_INIT_PRODUCER,
      encode_init_producer(self.producer_id),
    ) {
    Ok(reply) => reply
    Err(e) => return Err(e)
  }
  match reply.cmd {
    CMD_OK =>
      match decode_producer_identity(reply.payload) {
        Ok((producer_id, producer_epoch)) => {
          self.producer_id = producer_id
          self.producer_epoch = producer_epoch
          self.next_sequence = 0
          Ok((producer_id, producer_epoch))
        }
        Err(e) => Err(Protocol(e))
      }
    CMD_ERR => {
      let (code, message) = decode_error(reply.payload)
      Err(Server(code, message))
    }
    _ => Err(Protocol("unexpected reply cmd \{reply.cmd}"))
  }
}

///|
/// Attaches an already-issued C1 identity to a (possibly different)
/// connection. Used when `InitProducerId` is served by the coordinator
/// (`sc`) and data is produced to a partition leader: the leader accepts
/// the identity, and the sequence continues from `next_sequence`.
pub fn Producer::attach_idempotent(
  self : Producer,
  producer_id : Int64,
  producer_epoch : Int32,
  next_sequence : Int32,
) -> Result[Unit, ClientError] {
  if !self.supports_idempotent() {
    return Err(
      Protocol(
        "server did not advertise the idempotent-producer capability; refusing to attach an identity",
      ),
    )
  }
  if producer_id <= 0L || producer_epoch < 0 || next_sequence < 0 {
    return Err(
      Protocol(
        "invalid producer identity: producer_id must be positive, epoch and sequence non-negative",
      ),
    )
  }
  self.producer_id = producer_id
  self.producer_epoch = producer_epoch
  self.next_sequence = next_sequence
  Ok(())
}

///|
/// Sends exactly one idempotent batch and advances the sequence only
/// after the server acknowledges it. A lost ack leaves the sequence
/// unchanged, so retrying the same call is deduplicated by the
/// partition's producer state. Records that would split into multiple
/// frames are refused: chunking is the caller's explicit batch loop,
/// which is what makes each retry's sequence unambiguous.
pub fn Producer::send_idempotent_batch(
  self : Producer,
  topic : String,
  records : Array[@protocol.Record],
) -> Result[(Int64, Int32), ClientError] {
  self.send_idempotent_batch_impl(topic, None, records)
}

///|
pub fn Producer::send_idempotent_batch_partition(
  self : Producer,
  topic : String,
  partition : Int32,
  records : Array[@protocol.Record],
) -> Result[(Int64, Int32), ClientError] {
  self.send_idempotent_batch_impl(topic, Some(partition), records)
}

///|
/// C4: sends one transactional MFB v2 batch (txn_flags=DATA + txn_id) to an
/// explicit partition and advances the producer sequence only after an OK
/// reply. The partition leader validates the coordinator's durable open
/// transaction, the producer identity/epoch and participant membership; the
/// caller owns begin/commit/markers. Records that would split into multiple
/// frames are refused: a transaction batch has one base sequence.
pub fn Producer::send_transactional_batch_partition(
  self : Producer,
  topic : String,
  partition : Int32,
  records : Array[@protocol.Record],
  txn_id : Bytes,
) -> Result[(Int64, Int32), ClientError] {
  if self.producer_id < 0L {
    return Err(
      Protocol(
        "transactional send requires init_idempotent() or attach_idempotent() first",
      ),
    )
  }
  if txn_id.length() == 0 || txn_id.length() > 256 {
    return Err(Protocol("transactional batch needs a txn_id of 1..256 bytes"))
  }
  if records.length() == 0 {
    return Err(Protocol("transactional batch needs at least one record"))
  }
  for record in records {
    match @protocol.record_size_violation(record) {
      Some(reason) => return Err(Protocol(reason))
      None => ()
    }
  }
  if @protocol.split_batches(records, PRODUCE_CHUNK_BYTES).length() > 1 {
    return Err(
      Protocol(
        "transactional send accepts one batch; split the input so one transaction carries one batch",
      ),
    )
  }
  let payload = Buffer::Buffer()
  let topic_bytes = @utf8.encode(topic[0:topic.length()])
  payload.write_leb128(topic_bytes.length())
  payload.write_bytes(topic_bytes[0:topic_bytes.length()])
  payload.write_leb128(partition)
  let batch = @protocol.encode_transactional_frame(
    -1L,
    records,
    self.producer_id,
    self.producer_epoch,
    self.next_sequence,
    txn_id,
  )
  payload.write_bytes(batch[0:batch.length()])
  let rid = self.next_rid
  self.next_rid += 1
  let reply = match
    request(self.conn, rid, CMD_PRODUCE_PARTITION, payload.to_bytes()) {
    Ok(reply) => reply
    Err(e) => return Err(e)
  }
  match reply.cmd {
    CMD_OK => {
      let reader = @codec.Reader::new(reply.payload)
      let base = match reader.read_i64_be() {
        Ok(base) => base
        Err(_) => return Err(Protocol("bad produce reply"))
      }
      let count = match reader.read_u32_be() {
        Ok(count) => count.reinterpret_as_int()
        Err(_) => return Err(Protocol("bad produce reply"))
      }
      if count != records.length() {
        return Err(
          Protocol(
            "transactional produce reply count \{count} does not match the sent batch of \{records.length()} records",
          ),
        )
      }
      self.next_sequence += count
      Ok((base, count))
    }
    CMD_ERR => {
      let (code, message) = decode_error(reply.payload)
      Err(Server(code, message))
    }
    _ => Err(Protocol("unexpected reply cmd \{reply.cmd}"))
  }
}

///|
fn Producer::send_idempotent_batch_impl(
  self : Producer,
  topic : String,
  partition : Int32?,
  records : Array[@protocol.Record],
) -> Result[(Int64, Int32), ClientError] {
  if self.producer_id < 0L {
    return Err(
      Protocol(
        "idempotent send requires init_idempotent() or attach_idempotent() first",
      ),
    )
  }
  for record in records {
    match @protocol.record_size_violation(record) {
      Some(reason) => return Err(Protocol(reason))
      None => ()
    }
  }
  if @protocol.split_batches(records, PRODUCE_CHUNK_BYTES).length() > 1 {
    return Err(
      Protocol(
        "idempotent send accepts one batch; split into consecutive batches so each retry keeps one sequence",
      ),
    )
  }
  self.send_one_idempotent(topic, partition, records)
}

///|
fn Producer::send_one_idempotent(
  self : Producer,
  topic : String,
  partition : Int32?,
  records : Array[@protocol.Record],
) -> Result[(Int64, Int32), ClientError] {
  let payload = Buffer::Buffer()
  let topic_bytes = @utf8.encode(topic[0:topic.length()])
  payload.write_leb128(topic_bytes.length())
  payload.write_bytes(topic_bytes[0:topic_bytes.length()])
  let command = match partition {
    Some(index) => {
      payload.write_leb128(index)
      CMD_PRODUCE_PARTITION
    }
    None => CMD_PRODUCE
  }
  let batch = @protocol.encode_idempotent_frame(
    -1L,
    records,
    self.producer_id,
    self.producer_epoch,
    self.next_sequence,
  )
  payload.write_bytes(batch[0:batch.length()])
  let rid = self.next_rid
  self.next_rid += 1
  let reply = match request(self.conn, rid, command, payload.to_bytes()) {
    Ok(reply) => reply
    Err(e) => return Err(e)
  }
  match reply.cmd {
    CMD_OK => {
      let reader = @codec.Reader::new(reply.payload)
      let base = match reader.read_i64_be() {
        Ok(base) => base
        Err(_) => return Err(Protocol("bad produce reply"))
      }
      let count = match reader.read_u32_be() {
        Ok(count) => count.reinterpret_as_int()
        Err(_) => return Err(Protocol("bad produce reply"))
      }
      if count != records.length() {
        return Err(
          Protocol(
            "idempotent produce reply count \{count} does not match the sent batch of \{records.length()} records",
          ),
        )
      }
      self.next_sequence += count
      Ok((base, count))
    }
    CMD_ERR => {
      let (code, message) = decode_error(reply.payload)
      Err(Server(code, message))
    }
    _ => Err(Protocol("unexpected reply cmd \{reply.cmd}"))
  }
}

///|
/// Sends records; returns (base_offset, record_count) for **all** of
/// them, the way a caller that handed over one array expects.
///
/// Underneath, the records are split into consecutive batches capped
/// at `PRODUCE_CHUNK_BYTES` and sent as separate requests (P15). The
/// broker assigns offsets in arrival order, so the chunks are
/// contiguous and one range describes the whole send — while each
/// request stays small enough that every layer between here and the
/// log can carry it, hold it, and answer for it.
///
/// Two things this deliberately does not promise:
/// - **atomicity**: chunks land one at a time, so a failure on chunk
///   three leaves chunks one and two stored. That is the same
///   at-least-once shape the rest of the platform has, and the
///   committed prefix is where a reader stops; what a caller must not
///   assume is that an error means "nothing was written".
/// - **splitting a record**: a record over `MAX_RECORD_BYTES` is
///   refused *here*, by name, before anything is sent — the decoder
///   would refuse it anyway, and a round trip that ends in
///   `ValueTooLarge` tells a producer less than its own pre-check.
pub fn Producer::send(
  self : Producer,
  topic : String,
  records : Array[@protocol.Record],
) -> Result[(Int64, Int32), ClientError] {
  self.send_batches(topic, None, records)
}

///|
/// The chunking send. `partition` is `None` for "the partition this
/// topic's default request means" (topics without an explicit
/// partition), `Some(n)` for an explicit one.
fn Producer::send_batches(
  self : Producer,
  topic : String,
  partition : Int32?,
  records : Array[@protocol.Record],
) -> Result[(Int64, Int32), ClientError] {
  if self.producer_id >= 0L {
    return Err(
      Protocol(
        "this producer is initialized for idempotent production; call send_idempotent_batch so the sequence is advanced only on acknowledgement",
      ),
    )
  }
  for record in records {
    match @protocol.record_size_violation(record) {
      Some(reason) => return Err(Protocol(reason))
      None => ()
    }
  }
  let batches = @protocol.split_batches(records, PRODUCE_CHUNK_BYTES)
  let mut first : Int64 = -1L
  let mut total = 0
  for batch in batches {
    let (base, count) = match self.send_one(topic, partition, batch) {
      Ok(parts) => parts
      Err(e) => return Err(e)
    }
    if first < 0L {
      first = base
    }
    total += count
  }
  Ok((first, total))
}

///|
/// One produce request: the wire unit the broker answers.
fn Producer::send_one(
  self : Producer,
  topic : String,
  partition : Int32?,
  records : Array[@protocol.Record],
) -> Result[(Int64, Int32), ClientError] {
  let payload = Buffer::Buffer()
  let topic_bytes = @utf8.encode(topic[0:topic.length()])
  payload.write_leb128(topic_bytes.length())
  payload.write_bytes(topic_bytes[0:topic_bytes.length()])
  let command = match partition {
    Some(index) => {
      payload.write_leb128(index)
      CMD_PRODUCE_PARTITION
    }
    None => CMD_PRODUCE
  }
  let batch = @protocol.encode_frame(-1L, records)
  payload.write_bytes(batch[0:batch.length()])
  let rid = self.next_rid
  self.next_rid += 1
  let reply = match request(self.conn, rid, command, payload.to_bytes()) {
    Ok(reply) => reply
    Err(e) => return Err(e)
  }
  match reply.cmd {
    CMD_OK => {
      let reader = @codec.Reader::new(reply.payload)
      let base = match reader.read_i64_be() {
        Ok(base) => base
        Err(_) => return Err(Protocol("bad produce reply"))
      }
      let count = match reader.read_u32_be() {
        Ok(count) => count.reinterpret_as_int()
        Err(_) => return Err(Protocol("bad produce reply"))
      }
      Ok((base, count))
    }
    CMD_ERR => {
      let (code, message) = decode_error(reply.payload)
      Err(Server(code, message))
    }
    _ => Err(Protocol("unexpected reply cmd \{reply.cmd}"))
  }
}

///|
/// Closes the session.
pub fn Producer::close(self : Producer) -> Unit {
  (self.conn.close)()
}

///|

///|
/// Wraps an already-connected pipe (tests, loopback), presenting a
/// credential when one is supplied (P12).
pub fn Consumer::from_conn_with(
  conn : Conn,
  token : String?,
) -> Result[Consumer, ClientError] {
  let (major, minor, caps) = match handshake_caps_with(conn, token) {
    Ok(parts) => parts
    Err(e) => return Err(e)
  }
  Ok(Consumer::{ conn, next_rid: 2, session: (major, minor), caps, })
}

///|
/// Wraps an already-connected pipe (tests, loopback).
pub fn Consumer::from_conn(conn : Conn) -> Result[Consumer, ClientError] {
  let (major, minor, caps) = match handshake_caps_with(conn, None) {
    Ok(parts) => parts
    Err(e) => return Err(e)
  }
  Ok(Consumer::{ conn, next_rid: 1, session: (major, minor), caps, })
}

///|
/// The server's advertised protocol version.
pub fn Consumer::session_version(self : Consumer) -> (Int32, Int32) {
  self.session
}

///|
/// Whether the server advertised the opt-in `read_committed` fetch capability.
pub fn Consumer::supports_read_committed(self : Consumer) -> Bool {
  (self.caps & HELLO_CAP_READ_COMMITTED) != 0
}

///|
/// Fetches up to `max` entries from `from`; entries carry offsets.
pub fn Consumer::fetch(
  self : Consumer,
  topic : String,
  from : Int64,
  max : Int32,
) -> Result[Array[@log.LogEntry], ClientError] {
  match self.fetch_window(topic, from, max) {
    Ok(window) => Ok(window.entries)
    Err(e) => Err(e)
  }
}

///|
/// The same fetch, reporting how far the server's scan reached.
/// A caller that drains a partition in windows wants this one: with
/// `scan_end` it knows whether to ask again, and a caller that only
/// wanted one window (`fetch`) is unchanged (P15).
pub fn Consumer::fetch_window(
  self : Consumer,
  topic : String,
  from : Int64,
  max : Int32,
) -> Result[FetchWindow, ClientError] {
  let payload = Buffer::Buffer()
  let topic_bytes = @utf8.encode(topic[0:topic.length()])
  payload.write_leb128(topic_bytes.length())
  payload.write_bytes(topic_bytes[0:topic_bytes.length()])
  payload.write_int64_be(from)
  payload.write_uint_be(max.reinterpret_as_uint())
  let rid = self.next_rid
  self.next_rid += 1
  let reply = match request(self.conn, rid, CMD_FETCH, payload.to_bytes()) {
    Ok(reply) => reply
    Err(e) => return Err(e)
  }
  match reply.cmd {
    CMD_OK => decode_fetch_reply(reply.payload, from)
    CMD_ERR => {
      let (code, message) = decode_error(reply.payload)
      Err(Server(code, message))
    }
    _ => Err(Protocol("unexpected reply cmd \{reply.cmd}"))
  }
}

///|
/// A committed read: like `fetch`, but the server answers only up to
/// the partition's high watermark (the prefix every replica holds) and
/// reports the watermarks it used. A consumer that cares about
/// durability asks this way; one that wants everything the leader has
/// keeps using `fetch` (Uncommitted, the reference's default).
pub fn Consumer::fetch_committed(
  self : Consumer,
  topic : String,
  from : Int64,
  max : Int32,
) -> Result[(Array[@log.LogEntry], Int64, Int64), ClientError] {
  let payload = Buffer::Buffer()
  let topic_bytes = @utf8.encode(topic[0:topic.length()])
  payload.write_leb128(topic_bytes.length())
  payload.write_bytes(topic_bytes[0:topic_bytes.length()])
  payload.write_int64_be(from)
  payload.write_uint_be(max.reinterpret_as_uint())
  let rid = self.next_rid
  self.next_rid += 1
  let reply = match
    request(self.conn, rid, CMD_FETCH_COMMITTED, payload.to_bytes()) {
    Ok(reply) => reply
    Err(e) => return Err(e)
  }
  match reply.cmd {
    CMD_OK => {
      let response = match decode_sync_response(reply.payload) {
        Ok(response) => response
        Err(e) => return Err(Protocol("bad committed fetch reply: \{e}"))
      }
      let entries = match decode_frames(response.frames, response.base_offset) {
        Ok(entries) => entries
        Err(e) => return Err(e)
      }
      Ok((entries, response.high_watermark, response.log_end_offset))
    }
    CMD_ERR => {
      let (code, message) = decode_error(reply.payload)
      Err(Server(code, message))
    }
    _ => Err(Protocol("unexpected reply cmd \{reply.cmd}"))
  }
}

///|
/// The C3 opt-in committed-visibility read (unpartitioned = partition 0):
/// like `fetch`, but the server returns only records below the last stable
/// offset, skipping open and aborted transactions and returning committed
/// transactions and non-transactional records. Markers are never records.
/// Requires the server's `HELLO_CAP_READ_COMMITTED`; the legacy `fetch` and
/// `fetch_committed` (HW-bounded) paths are unchanged.
pub fn Consumer::fetch_read_committed(
  self : Consumer,
  topic : String,
  from : Int64,
  max : Int32,
) -> Result[Array[@log.LogEntry], ClientError] {
  match self.fetch_read_committed_window(topic, from, max) {
    Ok(window) => Ok(window.entries)
    Err(e) => Err(e)
  }
}

///|
pub fn Consumer::fetch_read_committed_window(
  self : Consumer,
  topic : String,
  from : Int64,
  max : Int32,
) -> Result[FetchWindow, ClientError] {
  if !self.supports_read_committed() {
    return Err(
      Protocol("server does not advertise the read_committed capability"),
    )
  }
  let payload = Buffer::Buffer()
  let topic_bytes = @utf8.encode(topic[0:topic.length()])
  payload.write_leb128(topic_bytes.length())
  payload.write_bytes(topic_bytes[0:topic_bytes.length()])
  payload.write_int64_be(from)
  payload.write_uint_be(max.reinterpret_as_uint())
  let rid = self.next_rid
  self.next_rid += 1
  let reply = match
    request(self.conn, rid, CMD_FETCH_READ_COMMITTED, payload.to_bytes()) {
    Ok(reply) => reply
    Err(e) => return Err(e)
  }
  match reply.cmd {
    CMD_OK => decode_fetch_reply(reply.payload, from)
    CMD_ERR => {
      let (code, message) = decode_error(reply.payload)
      Err(Server(code, message))
    }
    _ => Err(Protocol("unexpected reply cmd \{reply.cmd}"))
  }
}

///|
/// Partitioned form of `fetch_read_committed`.
pub fn Consumer::fetch_partition_read_committed(
  self : Consumer,
  topic : String,
  partition : Int32,
  from : Int64,
  max : Int32,
) -> Result[Array[@log.LogEntry], ClientError] {
  match
    self.fetch_partition_read_committed_window(topic, partition, from, max) {
    Ok(window) => Ok(window.entries)
    Err(e) => Err(e)
  }
}

///|
pub fn Consumer::fetch_partition_read_committed_window(
  self : Consumer,
  topic : String,
  partition : Int32,
  from : Int64,
  max : Int32,
) -> Result[FetchWindow, ClientError] {
  if !self.supports_read_committed() {
    return Err(
      Protocol("server does not advertise the read_committed capability"),
    )
  }
  let payload = Buffer::Buffer()
  let topic_bytes = @utf8.encode(topic[0:topic.length()])
  payload.write_leb128(topic_bytes.length())
  payload.write_bytes(topic_bytes[0:topic_bytes.length()])
  payload.write_leb128(partition)
  payload.write_int64_be(from)
  payload.write_uint_be(max.reinterpret_as_uint())
  let rid = self.next_rid
  self.next_rid += 1
  let reply = match
    request(
      self.conn,
      rid,
      CMD_FETCH_PARTITION_READ_COMMITTED,
      payload.to_bytes(),
    ) {
    Ok(reply) => reply
    Err(e) => return Err(e)
  }
  match reply.cmd {
    CMD_OK => decode_fetch_reply(reply.payload, from)
    CMD_ERR => {
      let (code, message) = decode_error(reply.payload)
      Err(Server(code, message))
    }
    _ => Err(Protocol("unexpected reply cmd \{reply.cmd}"))
  }
}

///|
/// Closes the session.
pub fn Consumer::close(self : Consumer) -> Unit {
  (self.conn.close)()
}

///|
/// Decodes a concatenation of batch frames into offset-carrying
/// entries (shared by the committed reply path).
fn decode_frames(
  frames : Bytes,
  base_offset : Int64,
) -> Result[Array[@log.LogEntry], ClientError] {
  let _ = base_offset
  let reader = @codec.Reader::new(frames)
  let entries : Array[@log.LogEntry] = []
  while reader.remaining() > 0 {
    match @protocol.decode_frame(reader) {
      Ok(batch) => {
        let mut offset = batch.base_offset
        for record in batch.records {
          entries.push(@log.LogEntry::{ offset, record, })
          offset += 1L
        }
      }
      Err(e) => return Err(Protocol("bad replicated frame: \{e}"))
    }
  }
  Ok(entries)
}

///|
/// One fetch answer: the records, plus how far the server's scan went.
///
/// `scan_end` is the offset to ask from next. It is reported by the
/// server rather than inferred from the records, because a window is
/// byte-capped and a rule may filter: "no records in this window" and
/// "no more data in this partition" are different facts, and only the
/// server knows which one a reply carries (P15).
pub(all) struct FetchWindow {
  entries : Array[@log.LogEntry]
  scan_end : Int64
  /// The leader's log end at read time when the server sent the additive
  /// watermark tail; 0 against an older server. Report-only for backlog gauges.
  high_watermark : Int64
}

///|
/// Fetch reply: u32 batch_count, then per batch: u32 frame_len +
/// wire-protocol batch frame. Offsets derive from each frame's base.
/// An optional i64 tail says how far the scan reached; a server that
/// predates it (or a caller decoding an old capture) falls back to
/// "one past the last record returned", which is right whenever the
/// window was not filtered.
fn decode_fetch_reply(
  payload : Bytes,
  from : Int64,
) -> Result[FetchWindow, ClientError] {
  let reader = @codec.Reader::new(payload)
  let batch_count = match reader.read_u32_be() {
    Ok(count) => count.reinterpret_as_int()
    Err(_) => return Err(Protocol("bad fetch reply"))
  }
  let entries : Array[@log.LogEntry] = []
  for _i in 0..<batch_count {
    let frame_len = match reader.read_u32_be() {
      Ok(len) => len.reinterpret_as_int()
      Err(_) => return Err(Protocol("bad fetch reply"))
    }
    let frame = match reader.read_bytes(frame_len) {
      Ok(frame) => frame
      Err(_) => return Err(Protocol("bad fetch reply"))
    }
    match @protocol.decode_frame_strict(frame) {
      Ok(batch) => {
        let mut offset = batch.base_offset
        for record in batch.records {
          entries.push(@log.LogEntry::{ offset, record, })
          offset += 1L
        }
      }
      Err(e) => return Err(Protocol("bad batch in fetch reply: \{e}"))
    }
  }
  let fallback = from + entries.length().to_int64()
  let scan_end = if reader.remaining() >= 8 {
    match reader.read_i64_be() {
      Ok(scan_end) => scan_end
      Err(_) => fallback
    }
  } else {
    fallback
  }
  let high_watermark = if reader.remaining() >= 8 {
    match reader.read_i64_be() {
      Ok(value) => value
      Err(_) => 0L
    }
  } else {
    0L
  }
  Ok(FetchWindow::{ entries, scan_end, high_watermark, })
}

///|
/// A partitioned fetch: reads one partition explicitly (partition 0 is
/// what the unpartitioned `fetch` means). The reply shape is the same.
pub fn Consumer::fetch_partition(
  self : Consumer,
  topic : String,
  partition : Int32,
  from : Int64,
  max : Int32,
) -> Result[Array[@log.LogEntry], ClientError] {
  match self.fetch_partition_window(topic, partition, from, max) {
    Ok(window) => Ok(window.entries)
    Err(e) => Err(e)
  }
}

///|
/// The partitioned fetch that reports its scan end — the shape a
/// windowed drain needs (see `fetch_window`).
pub fn Consumer::fetch_partition_window(
  self : Consumer,
  topic : String,
  partition : Int32,
  from : Int64,
  max : Int32,
) -> Result[FetchWindow, ClientError] {
  let payload = Buffer::Buffer()
  let topic_bytes = @utf8.encode(topic[0:topic.length()])
  payload.write_leb128(topic_bytes.length())
  payload.write_bytes(topic_bytes[0:topic_bytes.length()])
  payload.write_leb128(partition)
  payload.write_int64_be(from)
  payload.write_uint_be(max.reinterpret_as_uint())
  let rid = self.next_rid
  self.next_rid += 1
  let reply = match
    request(self.conn, rid, CMD_FETCH_PARTITION, payload.to_bytes()) {
    Ok(reply) => reply
    Err(e) => return Err(e)
  }
  match reply.cmd {
    CMD_OK => decode_fetch_reply(reply.payload, from)
    CMD_ERR => {
      let (code, message) = decode_error(reply.payload)
      Err(Server(code, message))
    }
    _ => Err(Protocol("unexpected reply cmd \{reply.cmd}"))
  }
}

///|
/// Sends records to an explicit partition, chunked exactly as `send`
/// is. The reply is identical to `send`'s; partition 0 is what `send`
/// already means.
pub fn Producer::send_partition(
  self : Producer,
  topic : String,
  partition : Int32,
  records : Array[@protocol.Record],
) -> Result[(Int64, Int32), ClientError] {
  self.send_batches(topic, Some(partition), records)
}
