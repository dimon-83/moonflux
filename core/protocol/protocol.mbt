// SPDX-License-Identifier: Apache-2.0
// core/protocol: moonflux wire protocol — Record and RecordBatch
// framing. Pure computation only (kernel red lines, AGENTS §5).
//
// Frame layout v1 (all integers big-endian):
//   0   3  magic "MFB"
//   3   1  version = 0x01
//   4   4  batch_length: bytes after this field (frame total = 8 + batch_length)
//   8   8  base_offset: i64, -1 = unassigned (producer path). EXCLUDED from CRC
//          so a broker can assign offsets without re-reading the payload.
//  16   4  crc32: over record_count..records_len + records blob
//  20   4  record_count: u32
//  24   4  records_len: u32 (byte length of the records blob)
//  28   N  records blob
//
// Record (inside the blob):
//   uleb128 total_len (bytes after this field)
//   i64    timestamp_ms
//   uleb128 key_len + key bytes (0 = empty; v1 has no distinct null)
//   uleb128 value_len + value bytes
//   uleb128 headers_count, then per header: uleb128 klen + bytes, uleb128 vlen + bytes
//
// Segment files are concatenations of frames: a log file IS a valid
// protocol byte stream. Limits below are checked before allocation.
//
// Frame layout v2 (C1 idempotent production) is explicit, not an
// additive tail on v1:
//   0   3  magic "MFB"
//   3   1  version = 0x02
//   4   4  batch_length: bytes after this field
//   8   8  base_offset: i64, -1 = unassigned; EXCLUDED from CRC
//  16   4  crc32: over bytes 20..end
//  20   4  record_count: u32
//  24   4  records_len: u32
//  28   8  producer_id: i64
//  36   4  producer_epoch: i32
//  40   4  base_sequence: i32
//  44   1  txn_flags: u8 (bit0 transactional data; bit1 commit marker; bit2 abort marker; 0 = non-transactional)
//  45   …  txn_id: uleb128 length + bytes (0 bytes when flags=0)
//  …    N  records blob (same record format as v1)
//
// A v1 decoder sees version 2 and returns UnsupportedVersion(2); a v2
// decoder still reads v1 and maps it to a non-idempotent batch. Old
// nodes never mistake a v2 batch for an ordinary one.

///|
/// C2 transaction attribute bits in the v2 `txn_flags` byte. A v2 batch
/// carrying bit 0 is transactional data (`txn_id` non-empty, producer
/// identity/sequence required); a marker batch carries bit 1 (commit) or
/// bit 2 (abort) and no records. Markers consume no offset: they are
/// zero-record frames at the partition's current end offset, so old read
/// paths skip them naturally and the marker's base offset is the LSO
/// boundary of that transaction.
pub const MFB_TXN_FLAG_DATA : Int32 = 1

///|
pub const MFB_TXN_FLAG_COMMIT : Int32 = 2

///|
pub const MFB_TXN_FLAG_ABORT : Int32 = 4

///|
/// Upper bound for one batch frame, including all headers (16 MiB).
pub const MAX_BATCH_BYTES = 16777216

///|
/// Upper bound for a single record inside the blob (4 MiB).
pub const MAX_RECORD_BYTES = 4194304

///|
/// Upper bound for records in one batch.
pub const MAX_RECORDS_PER_BATCH = 100000

///|
/// Upper bound for headers on one record.
pub const MAX_HEADERS_PER_RECORD = 1024

///|
/// Wire protocol failure modes. Closed set: every malformed input
/// maps onto exactly one case (kernel red line: no panics on
/// untrusted bytes).
#derive(Debug, Eq)
pub(all) suberror ProtocolError {
  /// Fewer bytes than a fixed header (or a frame body) remain.
  Incomplete
  /// Frame does not start with the "MFB" magic.
  BadMagic
  /// Magic matches but the version byte is not 0x01.
  UnsupportedVersion(Int32)
  /// Stored CRC-32 does not match the computed one.
  CrcMismatch
  /// Length fields are mutually inconsistent or the blob did not
  /// decompose into exactly `record_count` records.
  MalformedLength
  /// A varint exceeded its 10-byte width bound.
  InvalidVarint
  /// A length or count exceeds the protocol limits.
  ValueTooLarge
}

///|
pub impl Show for ProtocolError with fn output(self, logger) {
  let s = match self {
    Incomplete => "Incomplete"
    BadMagic => "BadMagic"
    UnsupportedVersion(v) => "UnsupportedVersion(\{v})"
    CrcMismatch => "CrcMismatch"
    MalformedLength => "MalformedLength"
    InvalidVarint => "InvalidVarint"
    ValueTooLarge => "ValueTooLarge"
  }
  logger.write_string(s)
}

///|
/// One log/wire record. `timestamp` is milliseconds since the epoch
/// as supplied by an injected Clock; empty `Bytes` fields denote
/// absent values (v1 has no distinct null).
#derive(Debug, Eq, Show)
pub(all) struct Record {
  timestamp : Int64
  key : Bytes
  value : Bytes
  headers : Array[(Bytes, Bytes)]
}

///|
/// W3C Trace Context version 00: `00-<32 hex trace-id>-<16 hex parent-id>-<2 hex flags>`.
/// Lowercase hex, non-zero trace/parent IDs. This is the one validation used
/// at every boundary that produces or forwards a traceparent.
pub fn valid_traceparent(text : String) -> Bool {
  if text.length() != 55 {
    return false
  }
  if text.unsafe_get(2) != '-' ||
    text.unsafe_get(35) != '-' ||
    text.unsafe_get(52) != '-' {
    return false
  }
  let trace_text = text[3:35].to_owned()
  let parent_text = text[36:52].to_owned()
  let flags_text = text[53:55].to_owned()
  if text[0:2].to_owned() != "00" {
    return false
  }
  let trace = match @codec.hex_decode(trace_text) {
    Ok(bytes) => bytes
    Err(_) => return false
  }
  let parent = match @codec.hex_decode(parent_text) {
    Ok(bytes) => bytes
    Err(_) => return false
  }
  let trace_flags = match @codec.hex_decode(flags_text) {
    Ok(bytes) => bytes
    Err(_) => return false
  }
  if trace.length() != 16 || parent.length() != 8 || trace_flags.length() != 1 {
    return false
  }
  // hex_decode accepts upper case; W3C traceparent is lower-case.
  if @codec.hex_encode(trace) != trace_text ||
    @codec.hex_encode(parent) != parent_text ||
    @codec.hex_encode(trace_flags) != flags_text {
    return false
  }
  let mut trace_nonzero = false
  for i = 0; i < trace.length(); i = i + 1 {
    if trace[i] != b'\x00' {
      trace_nonzero = true
    }
  }
  let mut parent_nonzero = false
  for i = 0; i < parent.length(); i = i + 1 {
    if parent[i] != b'\x00' {
      parent_nonzero = true
    }
  }
  trace_nonzero && parent_nonzero
}

///|
/// A decoded batch frame: the broker-assigned base offset plus the
/// records it carries.
#derive(Debug, Eq, Show)
pub(all) struct DecodedBatch {
  base_offset : Int64
  records : Array[Record]
  /// 1 for a legacy batch, 2 for a C1 idempotent/transaction-capable batch.
  version : Int32
  /// -1 for a v1 batch (or a v2 batch that is not idempotent).
  producer_id : Int64
  producer_epoch : Int32
  /// -1 for a non-idempotent batch.
  base_sequence : Int32
  /// C2 transaction attribute bits (`MFB_TXN_FLAG_*`); 0 for a C1
  /// idempotent or v1 batch. The broker validates which combinations are
  /// accepted where (data on produce, markers through CMD_TXN_MARKER).
  txn_flags : Int32
  /// C2 transaction id bytes; empty when `txn_flags` is 0.
  txn_id : Bytes
}

///|
fn write_len_bytes(buf : @buffer.Buffer, data : Bytes) -> Unit {
  buf.write_leb128(data.length())
  buf.write_bytes(data[0:data.length()])
}

///|
fn encode_record_into(r : Record, buf : @buffer.Buffer) -> Unit {
  let body = @buffer.Buffer::Buffer()
  body.write_int64_be(r.timestamp)
  write_len_bytes(body, r.key)
  write_len_bytes(body, r.value)
  body.write_leb128(r.headers.length())
  for h in r.headers {
    write_len_bytes(body, h.0)
    write_len_bytes(body, h.1)
  }
  buf.write_leb128(body.length())
  buf.write_bytes(body.to_bytes()[0:body.length()])
}

///|
/// Folds one *surviving* record into the compaction-aware prefix proof pair:
/// `content` covers the surviving record offsets and their canonical record
/// bodies, `offsets` covers only the offsets. Two logs that survived
/// compaction differently have different offset sets (NotComparable); two logs
/// with the same surviving set compare `content`. Compaction for a keyed log
/// deletes whole records and keeps the surviving record bytes, so this pair is
/// stable across framing changes in a way a frame-byte chain is not (wave 2).
pub fn survivor_digest_step(
  content : UInt32,
  offsets : UInt32,
  offset : Int64,
  record : Record,
) -> (UInt32, UInt32) {
  let head = @buffer.Buffer::Buffer()
  head.write_int64_be(offset)
  let offset_bytes = head.to_bytes()
  let body = @buffer.Buffer::Buffer()
  encode_record_into(record, body)
  let body_bytes = body.to_bytes()
  let next_offsets = @codec.crc32c_extend(offsets, offset_bytes)
  let next_content = @codec.crc32c_extend(
    @codec.crc32c_extend(content, offset_bytes),
    body_bytes,
  )
  (next_content, next_offsets)
}

///|
/// Encodes one frame carrying `records` with the given base offset.
/// `records` may be empty. Deterministic: same input, same bytes.
pub fn encode_frame(base_offset : Int64, records : Array[Record]) -> Bytes {
  let blob = @buffer.Buffer::Buffer()
  for r in records {
    encode_record_into(r, blob)
  }
  let crc_input = @buffer.Buffer::Buffer()
  crc_input.write_uint_be(records.length().reinterpret_as_uint())
  crc_input.write_uint_be(blob.length().reinterpret_as_uint())
  crc_input.write_bytes(blob.to_bytes()[0:blob.length()])
  let crc = @codec.crc32(crc_input.to_bytes())
  let out = @buffer.Buffer::Buffer()
  out.write_bytes(b"MFB"[0:3])
  out.write_byte(b'\x01')
  let batch_length = 20 + blob.length()
  out.write_uint_be(batch_length.reinterpret_as_uint())
  out.write_int64_be(base_offset)
  out.write_uint_be(crc)
  out.write_bytes(crc_input.to_bytes()[0:crc_input.length()])
  out.to_bytes()
}

///|
/// Encodes a **v2** idempotent batch (the C1 shape): `txn_flags = 0` and an
/// empty `txn_id`. Transactional data and markers use `encode_v2_frame` /
/// `encode_transactional_frame` / `encode_txn_marker_frame`; this helper
/// stays fixed to the non-transactional batch C1 shipped so old producers and
/// tests keep the same bytes. The producer id/epoch/sequence are explicit on
/// the wire; the broker assigns `base_offset` later, exactly as for v1.
pub fn encode_idempotent_frame(
  base_offset : Int64,
  records : Array[Record],
  producer_id : Int64,
  producer_epoch : Int32,
  base_sequence : Int32,
) -> Bytes {
  encode_v2_frame(
    base_offset, records, producer_id, producer_epoch, base_sequence, 0, b"",
  )
}

///|
/// Encodes a v2 frame with explicit transaction attributes. C2 uses this for
/// transactional data (`txn_flags = MFB_TXN_FLAG_DATA`, non-empty `txn_id`)
/// and for zero-record commit/abort markers (`MFB_TXN_FLAG_COMMIT` /
/// `MFB_TXN_FLAG_ABORT`, empty records, producer fields unused). The layout
/// is the C1 v2 frame; only the transaction attributes vary.
pub fn encode_v2_frame(
  base_offset : Int64,
  records : Array[Record],
  producer_id : Int64,
  producer_epoch : Int32,
  base_sequence : Int32,
  txn_flags : Int32,
  txn_id : Bytes,
) -> Bytes {
  let blob = @buffer.Buffer::Buffer()
  for r in records {
    encode_record_into(r, blob)
  }
  let crc_input = @buffer.Buffer::Buffer()
  crc_input.write_uint_be(records.length().reinterpret_as_uint())
  crc_input.write_uint_be(blob.length().reinterpret_as_uint())
  crc_input.write_int64_be(producer_id)
  crc_input.write_uint_be(producer_epoch.reinterpret_as_uint())
  crc_input.write_uint_be(base_sequence.reinterpret_as_uint())
  crc_input.write_byte(txn_flags.to_byte())
  write_len_bytes(crc_input, txn_id)
  crc_input.write_bytes(blob.to_bytes()[0:blob.length()])
  let crc = @codec.crc32(crc_input.to_bytes())
  let out = @buffer.Buffer::Buffer()
  out.write_bytes(b"MFB"[0:3])
  out.write_byte(b'\x02')
  // 8 (base_offset) + 4 (crc) + crc_input (count..records)
  let batch_length = 12 + crc_input.length()
  out.write_uint_be(batch_length.reinterpret_as_uint())
  out.write_int64_be(base_offset)
  out.write_uint_be(crc)
  out.write_bytes(crc_input.to_bytes()[0:crc_input.length()])
  out.to_bytes()
}

///|
/// Encodes a transactional data batch (bit 0 set, non-empty `txn_id`).
pub fn encode_transactional_frame(
  base_offset : Int64,
  records : Array[Record],
  producer_id : Int64,
  producer_epoch : Int32,
  base_sequence : Int32,
  txn_id : Bytes,
) -> Bytes {
  encode_v2_frame(
    base_offset,
    records,
    producer_id,
    producer_epoch,
    base_sequence,
    MFB_TXN_FLAG_DATA,
    txn_id,
  )
}

///|
/// Encodes a zero-record commit or abort marker for `txn_id` at `base_offset`.
/// `commit` selects `MFB_TXN_FLAG_COMMIT`, otherwise `MFB_TXN_FLAG_ABORT`.
pub fn encode_txn_marker_frame(
  base_offset : Int64,
  commit : Bool,
  txn_id : Bytes,
) -> Bytes {
  encode_v2_frame(
    base_offset,
    [],
    -1L,
    0,
    -1,
    if commit {
      MFB_TXN_FLAG_COMMIT
    } else {
      MFB_TXN_FLAG_ABORT
    },
    txn_id,
  )
}

///|
/// The bytes one frame costs regardless of its records: magic +
/// version (4) + batch_length (4) + the fixed body before the blob
/// (base offset 8 + crc 4 + count 4 + blob length 4). Public because
/// a caller that budgets a *frame* (a reader capping a window, a
/// producer sizing a chunk) has to include it, and a second copy of
/// "28" is a second answer waiting to disagree.
pub const FRAME_OVERHEAD_BYTES : Int32 = 28

///|
/// Fixed v2 frame bytes before the records blob with an empty txn_id:
/// magic/version + batch_length + base_offset + crc + count +
/// records_len + producer_id + producer_epoch + base_sequence +
/// txn_flags + txn_id length. A producer budgeting an idempotent frame
/// must use this, not the v1 constant.
pub const IDEMPOTENT_FRAME_OVERHEAD_BYTES : Int32 = 46

///|
/// The identity of the first frame in `frame`: (base offset, record count,
/// frame CRC). It is exactly the content anchor the replication protocol
/// compares — base says where, count says how wide, CRC says which bytes —
/// without decoding every record twice.
pub fn frame_identity(frame : Bytes) -> Result[(Int64, Int64, UInt32), String] {
  let decoded = match decode_frame(@codec.Reader::new(frame)) {
    Ok(batch) => batch
    Err(_) => return Err("content anchor is not a valid MFB frame")
  }
  let reader = @codec.Reader::new(frame)
  let _head = match reader.read_bytes(8) {
    Ok(bytes) => bytes
    Err(_) => return Err("content anchor has no frame header")
  }
  let base = match reader.read_i64_be() {
    Ok(base) => base
    Err(_) => return Err("content anchor has no base offset")
  }
  let crc = match reader.read_u32_be() {
    Ok(crc) => crc
    Err(_) => return Err("content anchor has no frame crc")
  }
  Ok((base, decoded.records.length().to_int64(), crc))
}

///|
/// How many bytes `value` needs as a LEB128 varint (the length prefix
/// `encode_record_into` writes in front of each record body).
fn uleb128_size(value : Int32) -> Int32 {
  let mut remaining = value
  let mut size = 1
  while remaining >= 128 {
    remaining = remaining >> 7
    size += 1
  }
  size
}

///|
/// The encoded size of one record inside a batch blob — its length
/// prefix included. This is the accounting a producer needs to keep a
/// frame inside a budget *before* it encodes it: the limits in this
/// file are checked by the decoder, and a producer that only learns
/// them from a rejection has already put an unshippable frame on the
/// wire (P15).
pub fn record_wire_size(record : Record) -> Int32 {
  let body = @buffer.Buffer::Buffer()
  body.write_int64_be(record.timestamp)
  write_len_bytes(body, record.key)
  write_len_bytes(body, record.value)
  body.write_leb128(record.headers.length())
  for h in record.headers {
    write_len_bytes(body, h.0)
    write_len_bytes(body, h.1)
  }
  let body_len = body.length()
  uleb128_size(body_len) + body_len
}

///|
/// The frame `encode_frame` would produce for `records`, in bytes —
/// the *whole* frame, so a caller can compare it against
/// `MAX_BATCH_BYTES` (which bounds `batch_length`, i.e. everything
/// after the length field) without doing the arithmetic twice.
pub fn batch_wire_size(records : Array[Record]) -> Int32 {
  let mut total = FRAME_OVERHEAD_BYTES
  for record in records {
    total += record_wire_size(record)
  }
  total
}

///|
/// How many leading records fit in one frame of at most `max_bytes`.
///
/// Two rules, both deliberate:
/// - at least one record is returned for a non-empty input, however
///   large it is: refusing to *carry* the first record would turn a
///   producer's oversize payload into a stall that never reports why,
///   and the decoder's own `ValueTooLarge` is the honest refusal;
/// - `max_bytes <= 0` means "no budget": every record fits, which is
///   what callers that are not sizing a wire frame (tests, whole-log
///   tooling) mean.
pub fn batch_fit(records : Array[Record], max_bytes : Int32) -> Int32 {
  if records.length() == 0 {
    return 0
  }
  let mut bytes = FRAME_OVERHEAD_BYTES
  let mut taken = 0
  for record in records {
    let size = record_wire_size(record)
    if taken > 0 && max_bytes > 0 && bytes + size > max_bytes {
      break
    }
    bytes += size
    taken += 1
  }
  taken
}

///|
/// Splits records into consecutive batches, each within `max_bytes`
/// of encoded frame. Order is preserved, so batch k's offsets are
/// contiguous with batch k+1's and a producer can report one range
/// for the whole send.
///
/// An empty input yields one empty batch, not zero: `produce` of
/// nothing still has to answer with the log's end, and a caller that
/// was handed a consequence-free request should not have to special
/// case it.
pub fn split_batches(
  records : Array[Record],
  max_bytes : Int32,
) -> Array[Array[Record]] {
  if records.length() == 0 {
    return [records]
  }
  let out : Array[Array[Record]] = []
  let mut start = 0
  while start < records.length() {
    let take = batch_fit(records[start:records.length()].to_owned(), max_bytes)
    out.push(records[start:start + take].to_owned())
    start += take
  }
  out
}

///|
/// Why one record cannot travel on the wire, or `None` when it can.
/// The per-field bound is the decoder's (`read_len_bytes` refuses a
/// key or value over `MAX_RECORD_BYTES`); checking it here means a
/// producer says "this record is too big, and here is which part" in
/// the caller's own process instead of a round trip that ends in
/// `ValueTooLarge`.
pub fn record_size_violation(record : Record) -> String? {
  if record.key.length() > MAX_RECORD_BYTES {
    return Some(
      "key of \{record.key.length()} bytes exceeds the \{MAX_RECORD_BYTES}-byte per-field limit",
    )
  }
  if record.value.length() > MAX_RECORD_BYTES {
    return Some(
      "value of \{record.value.length()} bytes exceeds the \{MAX_RECORD_BYTES}-byte per-field limit",
    )
  }
  None
}

///|
fn read_len_bytes(reader : @codec.Reader) -> Result[Bytes, ProtocolError] {
  let len = match reader.read_uleb128_len() {
    Ok(len) => len
    Err(other) => return Err(map_decode_error(other))
  }
  if len > MAX_RECORD_BYTES {
    return Err(ValueTooLarge)
  }
  match reader.read_bytes(len) {
    Ok(data) => Ok(data)
    Err(UnexpectedEof) => Err(Incomplete)
    Err(other) => Err(map_decode_error(other))
  }
}

///|
fn map_decode_error(e : @codec.DecodeError) -> ProtocolError {
  match e {
    UnexpectedEof => Incomplete
    VarintTooLong => InvalidVarint
    LengthOutOfRange => ValueTooLarge
    InvalidHex => MalformedLength // unreachable from byte decoding
  }
}

///|
fn decode_record(reader : @codec.Reader) -> Result[Record, ProtocolError] {
  let total_len = match reader.read_uleb128_len() {
    Ok(len) => len
    Err(other) => return Err(map_decode_error(other))
  }
  if total_len > MAX_RECORD_BYTES {
    return Err(ValueTooLarge)
  }
  let body = match reader.read_bytes(total_len) {
    Ok(body) => body
    Err(UnexpectedEof) => return Err(Incomplete)
    Err(other) => return Err(map_decode_error(other))
  }
  let br = @codec.Reader::new(body)
  let timestamp = match br.read_i64_be() {
    Ok(ts) => ts
    Err(_) => return Err(Incomplete)
  }
  let key = match read_len_bytes(br) {
    Ok(data) => data
    Err(e) => return Err(e)
  }
  let value = match read_len_bytes(br) {
    Ok(data) => data
    Err(e) => return Err(e)
  }
  let header_count = match br.read_uleb128_len() {
    Ok(count) => count
    Err(other) => return Err(map_decode_error(other))
  }
  if header_count > MAX_HEADERS_PER_RECORD {
    return Err(ValueTooLarge)
  }
  let headers : Array[(Bytes, Bytes)] = []
  for _i in 0..<header_count {
    let k = match read_len_bytes(br) {
      Ok(data) => data
      Err(e) => return Err(e)
    }
    let v = match read_len_bytes(br) {
      Ok(data) => data
      Err(e) => return Err(e)
    }
    headers.push((k, v))
  }
  if br.remaining() != 0 {
    return Err(MalformedLength)
  }
  Ok(Record::{ timestamp, key, value, headers, })
}

///|
/// Decodes exactly one frame from the reader, consuming its bytes.
/// A short input maps to `Incomplete` — the log recovery path treats
/// a trailing `Incomplete` as a torn tail and truncates there.
pub fn decode_frame(
  reader : @codec.Reader,
) -> Result[DecodedBatch, ProtocolError] {
  decode_frame_impl(reader, true)
}

///|
/// The v1-only decoder, kept as the explicit mixed-version probe: a
/// frame with `version = 2` must be refused with `UnsupportedVersion(2)`
/// before any v2 field is interpreted. New nodes call `decode_frame`;
/// this exists so the gate can assert what an old node does instead of
/// only asserting what the new one accepts.
pub fn decode_frame_legacy(
  reader : @codec.Reader,
) -> Result[DecodedBatch, ProtocolError] {
  decode_frame_impl(reader, false)
}

///|
fn decode_frame_impl(
  reader : @codec.Reader,
  allow_v2 : Bool,
) -> Result[DecodedBatch, ProtocolError] {
  if reader.remaining() < 28 {
    return Err(Incomplete)
  }
  let head = match reader.read_bytes(4) {
    Ok(head) => head
    Err(_) => return Err(Incomplete)
  }
  if head[0] != b'M' || head[1] != b'F' || head[2] != b'B' {
    return Err(BadMagic)
  }
  let version = head[3].to_int()
  if version != 1 && !(allow_v2 && version == 2) {
    return Err(UnsupportedVersion(version))
  }
  let batch_length = match reader.read_u32_be() {
    Ok(len) => len.reinterpret_as_int()
    Err(_) => return Err(Incomplete)
  }
  if batch_length < 20 || (version == 2 && batch_length < 38) {
    return Err(MalformedLength)
  }
  if batch_length > MAX_BATCH_BYTES {
    return Err(ValueTooLarge)
  }
  let body = match reader.read_bytes(batch_length) {
    Ok(body) => body
    Err(UnexpectedEof) => return Err(Incomplete)
    Err(other) => return Err(map_decode_error(other))
  }
  let br = @codec.Reader::new(body)
  let base_offset = match br.read_i64_be() {
    Ok(offset) => offset
    Err(_) => return Err(Incomplete)
  }
  let stored_crc = match br.read_u32_be() {
    Ok(crc) => crc
    Err(_) => return Err(Incomplete)
  }
  let count = match br.read_u32_be() {
    Ok(count) => count.reinterpret_as_int()
    Err(_) => return Err(Incomplete)
  }
  let records_len = match br.read_u32_be() {
    Ok(len) => len.reinterpret_as_int()
    Err(_) => return Err(Incomplete)
  }
  let mut producer_id : Int64 = -1L
  let mut producer_epoch = 0
  let mut base_sequence = -1
  let mut txn_flags = 0
  let mut txn_id : Bytes = b""
  if version == 2 {
    producer_id = match br.read_i64_be() {
      Ok(value) => value
      Err(_) => return Err(Incomplete)
    }
    producer_epoch = match br.read_u32_be() {
      Ok(value) => value.reinterpret_as_int()
      Err(_) => return Err(Incomplete)
    }
    base_sequence = match br.read_u32_be() {
      Ok(value) => value.reinterpret_as_int()
      Err(_) => return Err(Incomplete)
    }
    txn_flags = match br.read_byte() {
      Ok(value) => value.to_int()
      Err(_) => return Err(Incomplete)
    }
    txn_id = match read_len_bytes(br) {
      Ok(value) => value
      Err(e) => return Err(e)
    }
  }
  if records_len != br.remaining() {
    return Err(MalformedLength)
  }
  if count > MAX_RECORDS_PER_BATCH {
    return Err(ValueTooLarge)
  }
  // CRC covers count + records_len + records blob, i.e. everything
  // in the body after base_offset and the stored crc field.
  let crc_actual = @codec.crc32_view(body[12:body.length()])
  if crc_actual != stored_crc {
    return Err(CrcMismatch)
  }
  let records : Array[Record] = []
  for _i in 0..<count {
    match decode_record(br) {
      Ok(record) => records.push(record)
      Err(e) => return Err(e)
    }
  }
  if br.remaining() != 0 {
    return Err(MalformedLength)
  }
  Ok(DecodedBatch::{
    base_offset,
    records,
    version,
    producer_id,
    producer_epoch,
    base_sequence,
    txn_flags,
    txn_id,
  })
}

///|
/// Decodes one frame spanning the whole input; trailing bytes that
/// do not belong to the frame are rejected. Convenience for
/// single-frame payloads (tests, fixtures, session frames).
pub fn decode_frame_strict(
  bytes : Bytes,
) -> Result[DecodedBatch, ProtocolError] {
  let reader = @codec.Reader::new(bytes)
  match decode_frame(reader) {
    Ok(batch) =>
      if reader.remaining() != 0 {
        Err(MalformedLength)
      } else {
        Ok(batch)
      }
    Err(e) => Err(e)
  }
}
