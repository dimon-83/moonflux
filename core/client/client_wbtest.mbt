// SPDX-License-Identifier: Apache-2.0
// Whitebox tests for core/client — protocol codec plus full session
// flows over the in-memory transport pair. The scripted server
// pre-seeds replies, so request/response sequences run without
// threads — and, because the transport is memory rather than sockets,
// the same tests run on every backend the kernel compiles for.

///|
fn rec(value : String) -> @protocol.Record {
  @protocol.Record::{
    timestamp: 5L,
    key: b"",
    value: @utf8.encode(value[0:value.length()]),
    headers: [],
  }
}

///|
fn seed_welcome(server : Conn) -> Unit {
  match
    server.send_frame(Frame::{
      cmd: CMD_WELCOME,
      rid: 0,
      payload: encode_hello(1, 0),
    }) {
    Ok(_) => ()
    Err(e) => abort("seed welcome: \{e}")
  }
}

///|
test "frame codec round trip" {
  let frame = Frame::{ cmd: CMD_PRODUCE, rid: 42, payload: b"payload", }
  let encoded = encode_frame(frame)
  match decode_header(encoded[0:13].to_owned()) {
    Ok((cmd, rid, len)) => {
      assert_eq(cmd, CMD_PRODUCE)
      assert_eq(rid, 42)
      assert_eq(len, 7)
    }
    Err(e) => abort("decode: \{e}")
  }
  // error payload round trip
  let (code, msg) = decode_error(encode_error(ERR_TRANSFORM, "boom"))
  assert_eq(code, ERR_TRANSFORM)
  assert_eq(msg, "boom")
  // version and magic are validated
  let bad_magic = flip_byte(encoded, 0, b'X')
  assert_true(decode_header(bad_magic[0:13].to_owned()) is Err(_))
  let bad_version = flip_byte(encoded, 3, b'\x09')
  assert_true(decode_header(bad_version[0:13].to_owned()) is Err(_))
}

///|
test "producer handshake and send over the in-memory transport" {
  let (client_conn, server_conn) = Conn::memory_pair()
  // pre-seed the replies the client will read
  seed_welcome(server_conn)
  let producer = match Producer::from_conn(client_conn) {
    Ok(producer) => producer
    Err(e) => abort("handshake: \{e}")
  }
  assert_eq(producer.session_version(), (1, 0))
  // the server side now sees HELLO (written but not yet read)
  let hello = match server_conn.recv_frame() {
    Ok(Some(frame)) => frame
    _ => abort("missing hello")
  }
  assert_eq(hello.cmd, CMD_HELLO)
  assert_eq(hello.rid, 0)
  assert_eq(decode_hello(hello.payload), Ok((1, 0)))
  // seed the produce reply (rid 1), then have the client send
  let reply_payload = Buffer::Buffer()
  reply_payload.write_int64_be(10L)
  reply_payload.write_uint_be(2U)
  match
    server_conn.send_frame(Frame::{
      cmd: CMD_OK,
      rid: 1,
      payload: reply_payload.to_bytes(),
    }) {
    Ok(_) => ()
    Err(e) => abort("seed produce reply: \{e}")
  }
  match producer.send("events", [rec("a"), rec("b")]) {
    Ok((base, count)) => {
      assert_eq(base, 10L)
      assert_eq(count, 2)
    }
    Err(e) => abort("send: \{e}")
  }
  // the server side sees the produce frame and can decode the batch
  let produce = match server_conn.recv_frame() {
    Ok(Some(frame)) => frame
    _ => abort("missing produce")
  }
  assert_eq(produce.cmd, CMD_PRODUCE)
  assert_eq(produce.rid, 1)
  let reader = @codec.Reader::new(produce.payload)
  let topic_len = match reader.read_uleb128_len() {
    Ok(len) => len
    Err(_) => abort("bad topic")
  }
  let topic = match reader.read_bytes(topic_len) {
    Ok(topic) => @utf8.decode_lossy(topic[0:topic.length()])
    Err(_) => abort("bad topic")
  }
  assert_eq(topic, "events")
  let frame_bytes = match reader.read_bytes(reader.remaining()) {
    Ok(frame_bytes) => frame_bytes
    Err(_) => abort("bad batch")
  }
  match @protocol.decode_frame_strict(frame_bytes) {
    Ok(batch) => assert_eq(batch.records.length(), 2)
    Err(e) => abort("batch: \{e}")
  }
  producer.close()
}

///|
test "idempotent producer negotiates capability, initializes and sends v2 batches" {
  let (client_conn, server_conn) = Conn::memory_pair()
  // WELCOME advertises the C1 capability in its additive tail.
  match
    server_conn.send_frame(Frame::{
      cmd: CMD_WELCOME,
      rid: 0,
      payload: encode_hello_caps(1, 0, HELLO_CAP_IDEMPOTENT_PRODUCER),
    }) {
    Ok(_) => ()
    Err(e) => abort("seed welcome: \{e}")
  }
  let producer = match Producer::from_conn(client_conn) {
    Ok(producer) => producer
    Err(e) => abort("handshake: \{e}")
  }
  assert_true(producer.supports_idempotent())
  let hello = match server_conn.recv_frame() {
    Ok(Some(frame)) => frame
    _ => abort("missing hello")
  }
  match decode_hello_caps(hello.payload) {
    Ok((major, minor, caps)) => {
      assert_eq(major, 1)
      assert_eq(minor, 0)
      assert_eq(
        caps,
        HELLO_CAP_IDEMPOTENT_PRODUCER |
        HELLO_CAP_TRANSACTIONS |
        HELLO_CAP_READ_COMMITTED |
        HELLO_CAP_TXN_PIPELINE,
      )
    }
    Err(e) => abort("hello caps: \{e}")
  }
  // InitProducerId: server allocates producer 9, epoch 0.
  match
    server_conn.send_frame(Frame::{
      cmd: CMD_OK,
      rid: 1,
      payload: encode_producer_identity(9L, 0),
    }) {
    Ok(_) => ()
    Err(e) => abort("seed init reply: \{e}")
  }
  assert_eq(producer.init_idempotent(), Ok((9L, 0)))
  let init_frame = match server_conn.recv_frame() {
    Ok(Some(frame)) => frame
    _ => abort("missing init frame")
  }
  assert_eq(init_frame.cmd, CMD_INIT_PRODUCER)
  assert_eq(init_frame.rid, 1)
  assert_eq(decode_init_producer(init_frame.payload), Ok(-1L))
  assert_eq(producer.producer_identity(), Some((9L, 0, 0)))
  // The initialized producer refuses to fall back to the v1 `send`.
  match producer.send("events", [rec("a")]) {
    Err(Protocol(msg)) => assert_true(msg.contains("send_idempotent_batch"))
    other => abort("expected a Protocol refusal, got \{other}")
  }
  // First idempotent batch: base_sequence 0, two records.
  let reply0 = Buffer::Buffer()
  reply0.write_int64_be(20L)
  reply0.write_uint_be(2U)
  match
    server_conn.send_frame(Frame::{
      cmd: CMD_OK,
      rid: 2,
      payload: reply0.to_bytes(),
    }) {
    Ok(_) => ()
    Err(e) => abort("seed produce reply: \{e}")
  }
  assert_eq(
    producer.send_idempotent_batch("events", [rec("a"), rec("b")]),
    Ok((20L, 2)),
  )
  assert_eq(producer.producer_identity(), Some((9L, 0, 2)))
  let p0 = match server_conn.recv_frame() {
    Ok(Some(frame)) => frame
    _ => abort("missing v2 produce")
  }
  assert_eq(p0.cmd, CMD_PRODUCE)
  let r0 = @codec.Reader::new(p0.payload)
  let tlen = match r0.read_uleb128_len() {
    Ok(len) => len
    Err(_) => abort("bad topic")
  }
  let _ = r0.read_bytes(tlen)
  let frame0 = match r0.read_bytes(r0.remaining()) {
    Ok(bytes) => bytes
    Err(_) => abort("bad batch")
  }
  match @protocol.decode_frame_strict(frame0) {
    Ok(batch) => {
      assert_eq(batch.version, 2)
      assert_eq(batch.producer_id, 9L)
      assert_eq(batch.producer_epoch, 0)
      assert_eq(batch.base_sequence, 0)
      assert_eq(batch.records.length(), 2)
    }
    Err(e) => abort("decode v2 batch: \{e}")
  }
  // Second batch continues the sequence after the acknowledged count.
  let reply1 = Buffer::Buffer()
  reply1.write_int64_be(22L)
  reply1.write_uint_be(1U)
  match
    server_conn.send_frame(Frame::{
      cmd: CMD_OK,
      rid: 3,
      payload: reply1.to_bytes(),
    }) {
    Ok(_) => ()
    Err(e) => abort("seed second reply: \{e}")
  }
  assert_eq(producer.send_idempotent_batch("events", [rec("c")]), Ok((22L, 1)))
  assert_eq(producer.producer_identity(), Some((9L, 0, 3)))
  let p1 = match server_conn.recv_frame() {
    Ok(Some(frame)) => frame
    _ => abort("missing second v2 produce")
  }
  let r1 = @codec.Reader::new(p1.payload)
  let tlen1 = match r1.read_uleb128_len() {
    Ok(len) => len
    Err(_) => abort("bad topic")
  }
  let _ = r1.read_bytes(tlen1)
  let frame1 = match r1.read_bytes(r1.remaining()) {
    Ok(bytes) => bytes
    Err(_) => abort("bad batch")
  }
  match @protocol.decode_frame_strict(frame1) {
    Ok(batch) => assert_eq(batch.base_sequence, 2)
    Err(e) => abort("decode second v2 batch: \{e}")
  }
  producer.close()
}

///|
test "transactional producer sends DATA on an explicit partition and advances the sequence only on OK" {
  let (client_conn, server_conn) = Conn::memory_pair()
  match
    server_conn.send_frame(Frame::{
      cmd: CMD_WELCOME,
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
    Err(e) => abort("seed welcome: \{e}")
  }
  let producer = match Producer::from_conn(client_conn) {
    Ok(producer) => producer
    Err(e) => abort("handshake: \{e}")
  }
  let hello = match server_conn.recv_frame() {
    Ok(Some(frame)) => frame
    _ => abort("missing hello")
  }
  assert_eq(hello.cmd, CMD_HELLO)
  match decode_hello_caps(hello.payload) {
    Ok((_, _, caps)) => assert_eq(caps, 15)
    Err(e) => abort("hello caps: \{e}")
  }
  // without an initialized producer the call refuses by name
  match
    producer.send_transactional_batch_partition("events", 0, [rec("a")], b"t1") {
    Err(Protocol(msg)) => assert_true(msg.contains("init_idempotent"))
    other => abort("expected a Protocol refusal, got \{other}")
  }
  // InitProducerId: server allocates producer 9, epoch 0.
  match
    server_conn.send_frame(Frame::{
      cmd: CMD_OK,
      rid: 1,
      payload: encode_producer_identity(9L, 0),
    }) {
    Ok(_) => ()
    Err(e) => abort("seed init reply: \{e}")
  }
  assert_eq(producer.init_idempotent(), Ok((9L, 0)))
  let init_frame = match server_conn.recv_frame() {
    Ok(Some(frame)) => frame
    _ => abort("missing init frame")
  }
  assert_eq(init_frame.cmd, CMD_INIT_PRODUCER)
  // argument validation happens before a frame is written
  match
    producer.send_transactional_batch_partition("events", 0, [rec("a")], b"") {
    Err(Protocol(msg)) => assert_true(msg.contains("txn_id"))
    other => abort("empty txn_id: expected Protocol refusal, got \{other}")
  }
  match producer.send_transactional_batch_partition("events", 0, [], b"t1") {
    Err(Protocol(msg)) => assert_true(msg.contains("at least one record"))
    other => abort("empty batch: expected Protocol refusal, got \{other}")
  }
  // A server refusal surfaces as Server and leaves the sequence untouched.
  match
    server_conn.send_frame(Frame::{
      cmd: CMD_ERR,
      rid: 2,
      payload: encode_error(ERR_BAD_PAYLOAD, "transaction is not open"),
    }) {
    Ok(_) => ()
    Err(e) => abort("seed error reply: \{e}")
  }
  match
    producer.send_transactional_batch_partition(
      "events",
      0,
      [rec("a"), rec("b")],
      b"t1",
    ) {
    Err(Server(code, msg)) => {
      assert_eq(code, ERR_BAD_PAYLOAD)
      assert_true(msg.contains("not open"))
    }
    other => abort("expected a Server refusal, got \{other}")
  }
  let refused = match server_conn.recv_frame() {
    Ok(Some(frame)) => frame
    _ => abort("missing refused produce")
  }
  assert_eq(refused.cmd, CMD_PRODUCE_PARTITION)
  assert_eq(refused.rid, 2)
  assert_eq(producer.producer_identity(), Some((9L, 0, 0)))
  // First accepted batch: DATA + txn_id, explicit partition 3, sequence 0.
  let reply = Buffer::Buffer()
  reply.write_int64_be(20L)
  reply.write_uint_be(2U)
  match
    server_conn.send_frame(Frame::{
      cmd: CMD_OK,
      rid: 3,
      payload: reply.to_bytes(),
    }) {
    Ok(_) => ()
    Err(e) => abort("seed produce reply: \{e}")
  }
  assert_eq(
    producer.send_transactional_batch_partition(
      "events",
      3,
      [rec("a"), rec("b")],
      b"t1",
    ),
    Ok((20L, 2)),
  )
  assert_eq(producer.producer_identity(), Some((9L, 0, 2)))
  let p0 = match server_conn.recv_frame() {
    Ok(Some(frame)) => frame
    _ => abort("missing transactional produce")
  }
  assert_eq(p0.cmd, CMD_PRODUCE_PARTITION)
  assert_eq(p0.rid, 3)
  let r0 = @codec.Reader::new(p0.payload)
  let tlen = match r0.read_uleb128_len() {
    Ok(len) => len
    Err(_) => abort("bad topic")
  }
  let _ = r0.read_bytes(tlen)
  match r0.read_uleb128_len() {
    Ok(part) => assert_eq(part, 3)
    Err(_) => abort("bad partition")
  }
  let frame0 = match r0.read_bytes(r0.remaining()) {
    Ok(bytes) => bytes
    Err(_) => abort("bad batch")
  }
  match @protocol.decode_frame_strict(frame0) {
    Ok(batch) => {
      assert_eq(batch.version, 2)
      assert_eq(batch.producer_id, 9L)
      assert_eq(batch.producer_epoch, 0)
      assert_eq(batch.base_sequence, 0)
      assert_eq(batch.txn_flags, @protocol.MFB_TXN_FLAG_DATA)
      assert_eq(batch.txn_id, b"t1")
      assert_eq(batch.records.length(), 2)
    }
    Err(e) => abort("decode transactional batch: \{e}")
  }
  // Second batch continues the producer sequence after the acknowledged count
  // and carries the next transaction id.
  let reply1 = Buffer::Buffer()
  reply1.write_int64_be(22L)
  reply1.write_uint_be(1U)
  match
    server_conn.send_frame(Frame::{
      cmd: CMD_OK,
      rid: 4,
      payload: reply1.to_bytes(),
    }) {
    Ok(_) => ()
    Err(e) => abort("seed second reply: \{e}")
  }
  assert_eq(
    producer.send_transactional_batch_partition("events", 3, [rec("c")], b"t2"),
    Ok((22L, 1)),
  )
  assert_eq(producer.producer_identity(), Some((9L, 0, 3)))
  let p1 = match server_conn.recv_frame() {
    Ok(Some(frame)) => frame
    _ => abort("missing second transactional produce")
  }
  let r1 = @codec.Reader::new(p1.payload)
  let tlen1 = match r1.read_uleb128_len() {
    Ok(len) => len
    Err(_) => abort("bad topic")
  }
  let _ = r1.read_bytes(tlen1)
  let _ = r1.read_uleb128_len()
  let frame1 = match r1.read_bytes(r1.remaining()) {
    Ok(bytes) => bytes
    Err(_) => abort("bad batch")
  }
  match @protocol.decode_frame_strict(frame1) {
    Ok(batch) => {
      assert_eq(batch.base_sequence, 2)
      assert_eq(batch.txn_flags, @protocol.MFB_TXN_FLAG_DATA)
      assert_eq(batch.txn_id, b"t2")
    }
    Err(e) => abort("decode second transactional batch: \{e}")
  }
  producer.close()
}

///|
test "idempotent init fails closed against a server without the capability" {
  let (client_conn, server_conn) = Conn::memory_pair()
  seed_welcome(server_conn) // old server: no capability tail
  let producer = match Producer::from_conn(client_conn) {
    Ok(producer) => producer
    Err(e) => abort("handshake: \{e}")
  }
  assert_true(!producer.supports_idempotent())
  match producer.init_idempotent() {
    Err(Protocol(msg)) => assert_true(msg.contains("did not advertise"))
    other => abort("expected a capability refusal, got \{other}")
  }
  producer.close()
}

///|
test "handshake rejection surfaces the server error code" {
  let (client_conn, server_conn) = Conn::memory_pair()
  // server rejects an old client: major version mismatch
  match
    server_conn.send_frame(Frame::{
      cmd: CMD_ERR,
      rid: 0,
      payload: encode_error(ERR_UNSUPPORTED_VERSION, "server speaks major 1"),
    }) {
    Ok(_) => ()
    Err(e) => abort("seed err: \{e}")
  }
  match Producer::from_conn(client_conn) {
    Err(Server(code, msg)) => {
      assert_eq(code, ERR_UNSUPPORTED_VERSION)
      assert_true(msg.contains("major 1"))
    }
    Err(e) => abort("expected Server error, got \{e}")
    Ok(_) => abort("handshake must fail")
  }
}

///|
test "request id echo is enforced" {
  let (client_conn, server_conn) = Conn::memory_pair()
  seed_welcome(server_conn)
  let producer = match Producer::from_conn(client_conn) {
    Ok(producer) => producer
    Err(e) => abort("handshake: \{e}")
  }
  // reply echoes the wrong rid: the client must refuse it
  match
    server_conn.send_frame(Frame::{ cmd: CMD_OK, rid: 99, payload: b"\x00", }) {
    Ok(_) => ()
    Err(e) => abort("seed reply: \{e}")
  }
  match producer.send("t", [rec("x")]) {
    Err(Protocol(msg)) => assert_true(msg.contains("99"))
    Err(e) => abort("expected Protocol error, got \{e}")
    Ok(_) => abort("mismatched rid must fail")
  }
}

///|
test "consumer fetch decodes offsets from batch frames" {
  let (client_conn, server_conn) = Conn::memory_pair()
  seed_welcome(server_conn)
  let consumer = match Consumer::from_conn(client_conn) {
    Ok(consumer) => consumer
    Err(e) => abort("handshake: \{e}")
  }
  // seed a fetch reply: one batch frame at base offset 7 with 2 records
  let batch = @protocol.encode_frame(7L, [rec("m"), rec("n")])
  let payload = Buffer::Buffer()
  payload.write_uint_be(1U)
  payload.write_uint_be(batch.length().reinterpret_as_uint())
  payload.write_bytes(batch[0:batch.length()])
  match
    server_conn.send_frame(Frame::{
      cmd: CMD_OK,
      rid: 1,
      payload: payload.to_bytes(),
    }) {
    Ok(_) => ()
    Err(e) => abort("seed fetch reply: \{e}")
  }
  match consumer.fetch("events", 7L, 100) {
    Ok(entries) => {
      assert_eq(entries.length(), 2)
      assert_eq(entries[0].offset, 7L)
      assert_eq(entries[1].offset, 8L)
      assert_eq(entries[0].record, rec("m"))
      assert_eq(entries[1].record, rec("n"))
    }
    Err(e) => abort("fetch: \{e}")
  }
  consumer.close()
}

///|
test "server-side first read distinguishes v1 peers and garbage" {
  let (peer_conn, server_conn) = Conn::memory_pair()
  // a v1-shaped header (correct magic, old version byte)
  let v1_header = b"MFS\x01\x01\x00\x00\x00\x00\x00\x00\x00\x00\x00"
  match (peer_conn.send)(v1_header) {
    Ok(_) => ()
    Err(e) => abort("send: \{e}")
  }
  match server_conn.recv_first() {
    WrongVersion(v) => assert_eq(v, 1)
    _ => abort("expected WrongVersion(1)")
  }
  // garbage that is not even the right magic
  let (peer2, server2) = Conn::memory_pair()
  match (peer2.send)(b"NOISE............") {
    Ok(_) => ()
    Err(e) => abort("send: \{e}")
  }
  match server2.recv_first() {
    Garbage(msg) => assert_true(msg.contains("magic"))
    _ => abort("expected Garbage")
  }
  // a proper v2 frame passes through untouched
  let (peer3, server3) = Conn::memory_pair()
  match
    peer3.send_frame(Frame::{
      cmd: CMD_HELLO,
      rid: 0,
      payload: encode_hello(1, 0),
    }) {
    Ok(_) => ()
    Err(e) => abort("send: \{e}")
  }
  match server3.recv_first() {
    Got(frame) => assert_eq(frame.cmd, CMD_HELLO)
    _ => abort("expected Got(HELLO)")
  }
}

///|
fn flip_byte(data : Bytes, index : Int32, replacement : Byte) -> Bytes {
  let out = Buffer::Buffer()
  for i in 0..<data.length() {
    out.write_byte(if i == index { replacement } else { data[i] })
  }
  out.to_bytes()
}

///|
test "node record round trips and rejects malformed input" {
  let record = NodeRecord::{
    id: "spu-a",
    role: Spu,
    address: "127.0.0.1:19001",
    leo: 42L,
  }
  let bytes = encode_node(record)
  match decode_node(bytes) {
    Ok(decoded) => assert_eq(decoded, record)
    Err(e) => abort("decode: \{e}")
  }
  // deterministic encoding
  assert_eq(encode_node(record), bytes)
  // an unknown role name is refused, not defaulted to a data node
  // (hand-built: id="x", role="node", address="a:1", leo=0)
  assert_true(decode_node(b"\x01x\x04node\x03a:1\x00") is Err(_))
  let zero_id = NodeRecord::{ id: "", role: Sc, address: "a:1", leo: 0L, }
  assert_true(decode_node(encode_node(zero_id)) is Err(_))
  let empty_addr = NodeRecord::{ id: "x", role: Sc, address: "", leo: 0L, }
  assert_true(decode_node(encode_node(empty_addr)) is Err(_))
  // truncated payloads never yield a partial record
  assert_true(decode_node(b"\x03spu") is Err(_))
  assert_true(decode_node(b"") is Err(_))
}

///|
test "the control plane's node table round trips" {
  let nodes = [
    NodeRecord::{ id: "spu-a", role: Spu, address: "127.0.0.1:19001", leo: 7L, },
    NodeRecord::{ id: "spu-b", role: Spu, address: "127.0.0.1:19002", leo: 0L, },
  ]
  match decode_nodes(encode_nodes(nodes)) {
    Ok(decoded) => assert_eq(decoded, nodes)
    Err(e) => abort("decode nodes: \{e}")
  }
  match decode_nodes(encode_nodes([])) {
    Ok(decoded) => assert_eq(decoded.length(), 0)
    Err(e) => abort("empty table: \{e}")
  }
  // a corrupt entry fails the whole table rather than being skipped
  let truncated = b"\x02\x05\x01a"
  assert_true(decode_nodes(truncated) is Err(_))
}

///|
test "replication payloads round trip and reject malformed input" {
  let ref_ = PartitionRef::{ topic: "events", partition: 0, }
  let request = SyncRequest::{
    partition: ref_,
    from: 12L,
    max_records: 64,
    supports_chain: true,
  }
  match decode_sync_request(encode_sync_request(request)) {
    Ok(decoded) => assert_eq(decoded, request)
    Err(e) => abort("sync request: \{e}")
  }
  // a negative resume offset is refused, not clamped
  assert_true(
    decode_sync_request(
      encode_sync_request(SyncRequest::{
        partition: ref_,
        from: -1L,
        max_records: 8,
        supports_chain: false,
      }),
    )
    is Err(_),
  )
  assert_true(
    decode_sync_request(
      encode_sync_request(SyncRequest::{
        partition: ref_,
        from: 0L,
        max_records: 0,
        supports_chain: false,
      }),
    )
    is Err(_),
  )
  // topic names go through the same whitelist as everywhere else
  assert_true(
    decode_sync_request(
      encode_sync_request(SyncRequest::{
        partition: PartitionRef::{ topic: "Bad Name", partition: 0, },
        from: 0L,
        max_records: 8,
        supports_chain: false,
      }),
    )
    is Err(_),
  )

  let response = SyncResponse::{
    base_offset: 4L,
    record_count: 3,
    high_watermark: 7L,
    log_end_offset: 9L,
    frames: b"\x01\x02\x03",
    supports_chain: true,
  }
  match decode_sync_response(encode_sync_response(response)) {
    Ok(decoded) => assert_eq(decoded, response)
    Err(e) => abort("sync response: \{e}")
  }
  // trailing bytes mean the payload is not what it claims to be
  assert_true(
    decode_sync_response(
      b"\x00\x01\x02\x03\x04\x05\x06\x07\x08\x09\x0a\x0b\x0c\x0d\x0e\x0f\x10\x11\x12\x13\x14\x15\x16\x17\x18\x19\x1a\x1b\x1c\x1d\x1e\x1f\x20\x00",
    )
    is Err(_),
  )

  let ack = SyncAck::{
    partition: ref_,
    from: "127.0.0.1:1",
    leo: 7L,
    has_anchor: true,
    anchor_base: 4L,
    anchor_records: 3L,
    anchor_crc: 0x12345678U,
    has_chain: true,
    chain_first_offset: 0L,
    chain_digest: 0xCAFEBABEU,
    committed_divergence: true,
    has_survivor: false,
    survivor: survivor_proof_empty(),
  }
  match decode_sync_ack(encode_sync_ack(ack)) {
    Ok(decoded) => assert_eq(decoded, ack)
    Err(e) => abort("sync ack: \{e}")
  }
  // old senders (no anchor tail) still decode, with has_anchor = false
  let plain = SyncAck::{
    partition: ref_,
    from: "127.0.0.1:1",
    leo: 7L,
    has_anchor: false,
    anchor_base: 0L,
    anchor_records: 0L,
    anchor_crc: 0U,
    has_chain: false,
    chain_first_offset: 0L,
    chain_digest: 0U,
    committed_divergence: false,
    has_survivor: false,
    survivor: survivor_proof_empty(),
  }
  match decode_sync_ack(encode_sync_ack(plain)) {
    Ok(decoded) => assert_eq(decoded, plain)
    Err(e) => abort("plain sync ack: \{e}")
  }
  // an ack with no sender cannot be attributed to a replica
  assert_true(
    decode_sync_ack(
      encode_sync_ack(SyncAck::{
        partition: ref_,
        from: "",
        leo: 1L,
        has_anchor: false,
        anchor_base: 0L,
        anchor_records: 0L,
        anchor_crc: 0U,
        has_chain: false,
        chain_first_offset: 0L,
        chain_digest: 0U,
        committed_divergence: false,
        has_survivor: false,
        survivor: survivor_proof_empty(),
      }),
    )
    is Err(_),
  )
}

///|
test "partition views carry the leader and the replica set" {
  let view = PartitionView::{
    leader: "127.0.0.1:1",
    replicas: ["127.0.0.1:1", "127.0.0.1:2"],
    nominated: "",
  }
  match decode_partition_view(encode_partition_view(view)) {
    Ok(decoded) => assert_eq(decoded, view)
    Err(e) => abort("partition view: \{e}")
  }
  // "no leader yet" is a state, not an error: the replica set may
  // still be known
  let unassigned = PartitionView::{
    leader: "",
    replicas: ["127.0.0.1:1"],
    nominated: "127.0.0.1:1",
  }
  match decode_partition_view(encode_partition_view(unassigned)) {
    Ok(decoded) => {
      assert_eq(decoded.leader, "")
      assert_eq(decoded.replicas.length(), 1)
      // an offer without a leader is exactly the election state
      assert_eq(decoded.nominated, "127.0.0.1:1")
    }
    Err(e) => abort("unassigned view: \{e}")
  }
  // offsets queries answer with a pair
  assert_eq(decode_offset_info(encode_offset_info(3L, 5L)), Ok((3L, 5L)))
  assert_true(decode_offset_info(b"\x00") is Err(_))
}

///|
test "a committed fetch reply carries watermarks and frames" {
  // the server's reply shape for CMD_FETCH_COMMITTED is the sync
  // response, so the consumer can tell what bounded its window
  let (server, client) = Conn::memory_pair()
  // the handshake happens inside from_conn, so its reply must be
  // waiting in the transport buffer first
  seed_welcome(server)
  let consumer = match Consumer::from_conn(client) {
    Ok(consumer) => consumer
    Err(e) => abort("consumer: \{e}")
  }
  let frame = @protocol.encode_frame(2L, [rec("two"), rec("three")])
  let response = SyncResponse::{
    base_offset: 2L,
    record_count: 2,
    high_watermark: 4L,
    log_end_offset: 6L,
    frames: frame,
    supports_chain: false,
  }
  match
    server.send_frame(Frame::{
      cmd: CMD_OK,
      rid: 1,
      payload: encode_sync_response(response),
    }) {
    Ok(_) => ()
    Err(e) => abort("seed reply: \{e}")
  }
  match consumer.fetch_committed("events", 2L, 100) {
    Ok((entries, hw, leo)) => {
      assert_eq(entries.length(), 2)
      // offsets come from the frames' base, not from the request
      assert_eq(entries[0].offset, 2L)
      assert_eq(entries[1].offset, 3L)
      assert_eq(hw, 4L)
      assert_eq(leo, 6L)
    }
    Err(e) => abort("fetch_committed: \{e}")
  }
  consumer.close()
}

///|
test "a committed fetch surfaces the server's refusal" {
  let (server, client) = Conn::memory_pair()
  seed_welcome(server)
  let consumer = match Consumer::from_conn(client) {
    Ok(consumer) => consumer
    Err(e) => abort("consumer: \{e}")
  }
  // reading past the watermark is refused by the server; the client
  // must report that as a server error, not as an empty read
  match
    server.send_frame(Frame::{
      cmd: CMD_ERR,
      rid: 1,
      payload: encode_error(
        ERR_BAD_PAYLOAD,
        "read at 9 exceeds Committed limit 4",
      ),
    }) {
    Ok(_) => ()
    Err(e) => abort("seed error: \{e}")
  }
  match consumer.fetch_committed("events", 9L, 10) {
    Err(Server(code, msg)) => {
      assert_eq(code, ERR_BAD_PAYLOAD)
      assert_true(msg.contains("exceeds"))
    }
    Err(e) => abort("expected a server error, got \{e}")
    Ok(_) => abort("expected the read to be refused")
  }
  consumer.close()
}

// ---------------------------------------------------------------------
// Per-partition reports and assignments (P7). The report section is an
// append to a payload whose decoder never insisted on draining the
// reader, which is exactly why it could be added without a version
// bump — these tests pin both directions of that claim.

///|
test "a node record carries per-partition reports, and older readers still read it" {
  let record = NodeRecord::{
    id: "spu-a",
    role: Spu,
    address: "127.0.0.1:19001",
    leo: 42L,
  }
  let reports = [
    PartitionReport::{ topic: "events", partition: 0, leo: 42L, },
    PartitionReport::{ topic: "events", partition: 2, leo: 9L, },
  ]
  let bytes = encode_node_full(record, reports)
  // the full decoder sees both halves
  match decode_node_full(bytes) {
    Ok(parts) => {
      let (decoded, decoded_reports) = parts
      assert_eq(decoded, record)
      assert_eq(decoded_reports, reports)
    }
    Err(e) => abort("decode full: \{e}")
  }
  // the sectionless decoder reads the same bytes: the tail is ignored,
  // which is what makes the extension compatible in that direction
  match decode_node(bytes) {
    Ok(decoded) => assert_eq(decoded, record)
    Err(e) => abort("decode: \{e}")
  }
  // and a payload without the section decodes as "no reports" rather
  // than as an error — the other direction
  match decode_node_full(encode_node(record)) {
    Ok(parts) => {
      let (_decoded, decoded_reports) = parts
      assert_eq(decoded_reports.length(), 0)
    }
    Err(e) => abort("decode sectionless: \{e}")
  }
  // a truncated report section is an error, never a partial list
  assert_true(
    decode_node_full(bytes[0:bytes.length() - 1].to_owned()) is Err(_),
  )
}

///|
test "assignments round trip and an empty reply means none" {
  let assignments = [
    AssignmentView::{
      topic: "events",
      partition: 0,
      leader: "127.0.0.1:19001",
      replicas: ["127.0.0.1:19001", "127.0.0.1:19002"],
      nominated: "",
    },
    AssignmentView::{
      topic: "events",
      partition: 1,
      leader: "",
      replicas: ["127.0.0.1:19003"],
      nominated: "127.0.0.1:19003",
    },
  ]
  match decode_assignments(encode_assignments(assignments)) {
    Ok(decoded) => assert_eq(decoded, assignments)
    Err(e) => abort("decode assignments: \{e}")
  }
  // the empty payload a control plane with no placements sends
  match decode_assignments(b"") {
    Ok(decoded) => assert_eq(decoded.length(), 0)
    Err(e) => abort("empty assignments: \{e}")
  }
  let bytes = encode_assignments(assignments)
  assert_true(
    decode_assignments(bytes[0:bytes.length() - 2].to_owned()) is Err(_),
  )
  // cross-version: an older control plane sends only encode_assignments
  // (no floors / pipeline-revision tail). The full decoder must accept it
  // with empty floors and revision 0 — that is the additive-tail contract.
  match decode_assignments_full(encode_assignments(assignments)) {
    Ok((decoded, floors, revision)) => {
      assert_eq(decoded, assignments)
      assert_eq(floors.length(), 0)
      assert_eq(revision, 0L)
    }
    Err(e) => abort("old assignments payload: \{e}")
  }
}

///|
test "compaction reports survive the wire, and a truncated one does not" {
  let entries = [
    WireCompaction::{
      base: 0L,
      frames_before: 4,
      frames_after: 2,
      dropped_records: 7,
      bytes_before: 512,
      bytes_after: 233,
    },
    WireCompaction::{
      base: 40L,
      frames_before: 1,
      frames_after: 0,
      dropped_records: 3,
      bytes_before: 90,
      bytes_after: 0,
    },
  ]
  match decode_wire_compactions(encode_wire_compactions(entries)) {
    Ok(decoded) => assert_eq(decoded, entries)
    Err(e) => abort("decode compactions: \{e}")
  }
  // an empty report is a valid answer: "nothing was superseded"
  match decode_wire_compactions(encode_wire_compactions([])) {
    Ok(decoded) => assert_eq(decoded.length(), 0)
    Err(e) => abort("empty compactions: \{e}")
  }
  let bytes = encode_wire_compactions(entries)
  assert_true(
    decode_wire_compactions(bytes[0:bytes.length() - 2].to_owned()) is Err(_),
  )
  // trailing bytes are not a longer report: the decoder has one shape
  let padded = encode_wire_compactions(entries)
  let with_trailer = @buffer.Buffer()
  with_trailer.write_bytes(padded)
  with_trailer.write_byte(b'\x00')
  assert_true(decode_wire_compactions(with_trailer.to_bytes()) is Err(_))
}

///|
test "node drain request and status survive the wire and reject bad shapes" {
  for op in [NODE_DRAIN_STATUS, NODE_DRAIN_START, NODE_DRAIN_CANCEL] {
    match
      decode_node_drain_request(encode_node_drain_request("127.0.0.1:1", op)) {
      Ok((address, decoded)) => {
        assert_eq(address, "127.0.0.1:1")
        assert_eq(decoded, op)
      }
      Err(e) => abort("decode drain request: \{e}")
    }
  }
  match
    decode_node_drain_request(encode_node_drain_request("", NODE_DRAIN_START)) {
    Ok(_) => abort("an empty drain address was accepted")
    Err(_) => ()
  }
  let bad_op = @buffer.Buffer()
  bad_op.write_bytes(encode_node_drain_request("127.0.0.1:1", NODE_DRAIN_START))
  let bad = bad_op.to_bytes()
  // the last byte is the operation; replace it with 3
  let with_bad_op = @buffer.Buffer()
  with_bad_op.write_bytes(bad[0:bad.length() - 1].to_owned())
  with_bad_op.write_byte(b'\x03')
  assert_true(decode_node_drain_request(with_bad_op.to_bytes()) is Err(_))
  let trailing = @buffer.Buffer()
  trailing.write_bytes(
    encode_node_drain_request("127.0.0.1:1", NODE_DRAIN_START),
  )
  trailing.write_byte(b'\x00')
  assert_true(decode_node_drain_request(trailing.to_bytes()) is Err(_))

  let status = NodeDrainStatus::{ active: true, led: 2, pending: 1, }
  match decode_node_drain_status(encode_node_drain_status(status)) {
    Ok(decoded) => assert_eq(decoded, status)
    Err(e) => abort("decode drain status: \{e}")
  }
  let padded = @buffer.Buffer()
  padded.write_bytes(encode_node_drain_status(status))
  padded.write_byte(b'\x00')
  assert_true(decode_node_drain_status(padded.to_bytes()) is Err(_))
}

///|
test "fetch reply carries an optional high-watermark tail" {
  let modern = match
    decode_fetch_reply(encode_fetch_reply_with_watermark([], 5L, 9L), 0L) {
    Ok(window) => window
    Err(e) => abort("decode fetch reply with watermark: \{e}")
  }
  assert_eq(modern.scan_end, 5L)
  assert_eq(modern.high_watermark, 9L)
  let legacy = match decode_fetch_reply(encode_fetch_reply([], 5L), 0L) {
    Ok(window) => window
    Err(e) => abort("decode legacy fetch reply: \{e}")
  }
  assert_eq(legacy.scan_end, 5L)
  assert_eq(legacy.high_watermark, 0L)
}

///|
test "record-level survivor proof compares sets before content" {
  let base = SurvivorProof::{
    first_offset: 0L,
    count: 3L,
    offsets_digest: 7U,
    content_digest: 11U,
  }
  assert_eq(compare_survivor_proofs(base, base), Proven)
  let other_content = SurvivorProof::{
    first_offset: 0L,
    count: 3L,
    offsets_digest: 7U,
    content_digest: 12U,
  }
  assert_eq(compare_survivor_proofs(base, other_content), Diverged)
  // a different surviving set is never a divergence
  let fewer = SurvivorProof::{
    first_offset: 0L,
    count: 2L,
    offsets_digest: 7U,
    content_digest: 11U,
  }
  assert_eq(compare_survivor_proofs(base, fewer), NotComparable)
  let later = SurvivorProof::{
    first_offset: 4L,
    count: 3L,
    offsets_digest: 7U,
    content_digest: 11U,
  }
  assert_eq(compare_survivor_proofs(base, later), NotComparable)
  let other_offsets = SurvivorProof::{
    first_offset: 0L,
    count: 3L,
    offsets_digest: 8U,
    content_digest: 11U,
  }
  assert_eq(compare_survivor_proofs(base, other_offsets), NotComparable)
}

///|
test "survivor probe and ACK sections round-trip" {
  let ref_ = PartitionRef::{ topic: "t", partition: 0, }
  let proof = SurvivorProof::{
    first_offset: 3L,
    count: 9L,
    offsets_digest: 0xAABBCCDDU,
    content_digest: 0x11223344U,
  }
  let request = encode_sync_survivor_request(ref_, 12L)
  match decode_sync_survivor_request(request) {
    Ok((decoded_ref, offset)) => {
      assert_eq(decoded_ref, ref_)
      assert_eq(offset, 12L)
    }
    Err(e) => abort("survivor request: \{e}")
  }
  let answer = SyncSurvivorResponse::{ available: true, proof, }
  match decode_sync_survivor_response(encode_sync_survivor_response(answer)) {
    Ok(decoded) => assert_eq(decoded, answer)
    Err(e) => abort("survivor response: \{e}")
  }
  let unavailable = SyncSurvivorResponse::{
    available: false,
    proof: survivor_proof_empty(),
  }
  match
    decode_sync_survivor_response(encode_sync_survivor_response(unavailable)) {
    Ok(decoded) => assert_eq(decoded, unavailable)
    Err(e) => abort("unavailable survivor response: \{e}")
  }

  // ACK: anchor + chain + divergence + survivor
  let full = SyncAck::{
    partition: ref_,
    from: "127.0.0.1:1",
    leo: 12L,
    has_anchor: true,
    anchor_base: 10L,
    anchor_records: 2L,
    anchor_crc: 0xCAFEU,
    has_chain: true,
    chain_first_offset: 0L,
    chain_digest: 0xBEEFU,
    committed_divergence: false,
    has_survivor: true,
    survivor: proof,
  }
  match decode_sync_ack(encode_sync_ack(full)) {
    Ok(decoded) => assert_eq(decoded, full)
    Err(e) => abort("ack with survivor: \{e}")
  }
  // ACK: anchor + survivor, no chain (the compaction-hole case)
  let hole = SyncAck::{
    partition: ref_,
    from: "127.0.0.1:1",
    leo: 12L,
    has_anchor: true,
    anchor_base: 10L,
    anchor_records: 2L,
    anchor_crc: 0xCAFEU,
    has_chain: false,
    chain_first_offset: 0L,
    chain_digest: 0U,
    committed_divergence: false,
    has_survivor: true,
    survivor: proof,
  }
  match decode_sync_ack(encode_sync_ack(hole)) {
    Ok(decoded) => assert_eq(decoded, hole)
    Err(e) => abort("ack with survivor and no chain: \{e}")
  }
  // chain + divergence and no survivor still decodes; trailing garbage after
  // the survivor section is refused
  let chain_only = SyncAck::{
    partition: ref_,
    from: "127.0.0.1:1",
    leo: 12L,
    has_anchor: true,
    anchor_base: 10L,
    anchor_records: 2L,
    anchor_crc: 0xCAFEU,
    has_chain: true,
    chain_first_offset: 0L,
    chain_digest: 0xBEEFU,
    committed_divergence: true,
    has_survivor: false,
    survivor: survivor_proof_empty(),
  }
  match decode_sync_ack(encode_sync_ack(chain_only)) {
    Ok(decoded) => assert_eq(decoded, chain_only)
    Err(e) => abort("chain-only ack: \{e}")
  }
  let bad = @buffer.Buffer::Buffer()
  bad.write_bytes(encode_sync_ack(full))
  bad.write_byte(b'\x00')
  assert_true(decode_sync_ack(bad.to_bytes()) is Err(_))
}

///|
test "read_committed fetch requires the advertised capability" {
  let (client_conn, server_conn) = Conn::memory_pair()
  match
    server_conn.send_frame(Frame::{
      cmd: CMD_WELCOME,
      rid: 0,
      payload: encode_hello_caps(
        1,
        0,
        HELLO_CAP_IDEMPOTENT_PRODUCER | HELLO_CAP_TRANSACTIONS,
      ),
    }) {
    Ok(_) => ()
    Err(e) => abort("seed welcome: \{e}")
  }
  let consumer = match Consumer::from_conn(client_conn) {
    Ok(consumer) => consumer
    Err(e) => abort("handshake: \{e}")
  }
  assert_true(!consumer.supports_read_committed())
  match consumer.fetch_read_committed("events", 0L, 10) {
    Err(Protocol(msg)) => assert_true(msg.contains("read_committed"))
    Ok(_) => abort("read_committed must require the server capability")
    Err(e) => abort("unexpected error: \{e}")
  }
  consumer.close()
}

///|
test "read_committed fetch sends the new commands and decodes the fetch reply" {
  let (client_conn, server_conn) = Conn::memory_pair()
  match
    server_conn.send_frame(Frame::{
      cmd: CMD_WELCOME,
      rid: 0,
      payload: encode_hello_caps(
        1,
        0,
        HELLO_CAP_IDEMPOTENT_PRODUCER |
        HELLO_CAP_TRANSACTIONS |
        HELLO_CAP_READ_COMMITTED,
      ),
    }) {
    Ok(_) => ()
    Err(e) => abort("seed welcome: \{e}")
  }
  let consumer = match Consumer::from_conn(client_conn) {
    Ok(consumer) => consumer
    Err(e) => abort("handshake: \{e}")
  }
  assert_true(consumer.supports_read_committed())
  // The memory pair buffers the reply, so seed it before the call and read
  // the request the client wrote afterwards.
  let batch = @protocol.encode_frame(3L, [rec("x"), rec("y")])
  let reply = Buffer::Buffer()
  reply.write_uint_be(1U)
  reply.write_uint_be(batch.length().reinterpret_as_uint())
  reply.write_bytes(batch[0:batch.length()])
  reply.write_int64_be(5L)
  match
    server_conn.send_frame(Frame::{
      cmd: CMD_OK,
      rid: 1,
      payload: reply.to_bytes(),
    }) {
    Ok(_) => ()
    Err(e) => abort("seed reply: \{e}")
  }
  let window = match consumer.fetch_read_committed_window("events", 3L, 10) {
    Ok(window) => window
    Err(e) => abort("read_committed fetch: \{e}")
  }
  assert_eq(window.entries.length(), 2)
  assert_eq(window.entries[0].offset, 3L)
  assert_eq(window.entries[1].offset, 4L)
  assert_eq(window.scan_end, 5L)
  // The handshake and the fetch request are both queued server-side.
  match server_conn.recv_frame() {
    Ok(Some(frame)) => assert_eq(frame.cmd, CMD_HELLO)
    _ => abort("missing hello")
  }
  match server_conn.recv_frame() {
    Ok(Some(frame)) => assert_eq(frame.cmd, CMD_FETCH_READ_COMMITTED)
    _ => abort("missing read_committed request")
  }
  // Partitioned form: same payload shape, its own command.
  let reply2 = Buffer::Buffer()
  reply2.write_uint_be(0U)
  reply2.write_int64_be(0L)
  match
    server_conn.send_frame(Frame::{
      cmd: CMD_OK,
      rid: 2,
      payload: reply2.to_bytes(),
    }) {
    Ok(_) => ()
    Err(e) => abort("seed reply 2: \{e}")
  }
  match consumer.fetch_partition_read_committed_window("events", 2, 0L, 10) {
    Ok(window) => assert_eq(window.scan_end, 0L)
    Err(e) => abort("read_committed partition fetch: \{e}")
  }
  match server_conn.recv_frame() {
    Ok(Some(frame)) => assert_eq(frame.cmd, CMD_FETCH_PARTITION_READ_COMMITTED)
    _ => abort("missing partitioned read_committed request")
  }
  consumer.close()
}
