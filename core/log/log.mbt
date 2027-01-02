// SPDX-License-Identifier: Apache-2.0
// core/log: single-partition commit log over an injected segment
// handle. Pure computation (kernel red lines, AGENTS §5): the host
// supplies IO through `SegmentFile` function fields; the kernel owns
// offset assignment, framing, and crash-recovery semantics.
//
// P0 scope: one segment per partition. Segment indexes and multi-
// segment rolling arrive with the P3 storage milestone; reads scan
// frames from the segment start (documented limitation).

///|

///|
/// Host-reported failure or log-semantic violation.
#derive(Debug, Eq)
pub(all) suberror LogError {
  /// The injected storage reported an IO failure.
  Storage(String)
  /// A frame in the middle of the segment failed integrity checks
  /// (CRC mismatch, bad magic, malformed lengths). Recovery refuses
  /// to guess past silent corruption.
  CorruptFrame
  /// `read` started at an offset that was never written.
  OffsetOutOfRange
  /// The encoded batch exceeds the protocol batch limit.
  BatchTooLarge
}

///|
pub impl Show for LogError with fn output(self, logger) {
  match self {
    Storage(msg) => logger.write_string("Storage(\{msg})")
    CorruptFrame => logger.write_string("CorruptFrame")
    OffsetOutOfRange => logger.write_string("OffsetOutOfRange")
    BatchTooLarge => logger.write_string("BatchTooLarge")
  }
}

///|
/// How many recent idempotent batches per producer are retained for
/// exact-retry deduplication. Fixed for C1; a sequence older than the
/// window is refused by name rather than silently appended again.
pub const PRODUCER_DEDUP_WINDOW : Int32 = 5

///|
/// One accepted idempotent batch in the dedup window.
#derive(Debug, Eq, Show)
pub(all) struct ProducerBatchState {
  producer_id : Int64
  producer_epoch : Int32
  base_sequence : Int32
  base_offset : Int64
  count : Int32
}

///|
/// Result of an idempotent append: a newly assigned base offset, or the
/// original offset/count for a retry inside the dedup window.
#derive(Debug, Eq, Show)
pub(all) enum IdempotentAppend {
  Appended(Int64)
  Duplicate(Int64, Int32)
}

///|
/// One transaction marker observed in a partition log. `commit` true is a
/// commit marker, false an abort marker. Markers are zero-record C2 frames;
/// `offset` is the partition end offset at which the marker was written.
#derive(Debug, Eq)
pub(all) struct TxnMarkerInfo {
  txn_id : Bytes
  commit : Bool
  offset : Int64
}

///|
/// One open transaction observed in a partition log, with the offsets of its
/// data frames and the producer identity carried by them.
#derive(Debug, Eq)
pub(all) struct TxnOpenInfo {
  txn_id : Bytes
  first_offset : Int64
  mut last_offset : Int64
  mut producer_id : Int64
  mut producer_epoch : Int32
}

///|
/// The transaction view of one partition log, derived purely from its frames:
/// the log end, the last stable offset (the first open transaction's first
/// offset, or LEO when none is open), the markers in log order, and the open
/// transactions in first-appearance order. C3's read_committed path builds on
/// this; C2 exposes it for inspection and gate evidence.
#derive(Debug, Eq)
pub(all) struct TxnLogState {
  leo : Int64
  lso : Int64
  markers : Array[TxnMarkerInfo]
  open : Array[TxnOpenInfo]
}

///|
/// Why an idempotent batch was refused. Every case is named so a
/// producer learns which identity/sequence rule it violated; none of
/// these silently rewrite or append.
#derive(Debug, Eq)
pub(all) suberror ProducerError {
  /// The underlying log IO failed.
  StorageFailure(String)
  /// The batch fields are not a valid C1 idempotent batch.
  Invalid(String)
  /// A newer epoch is already recorded on this partition.
  OldEpoch(Int64, Int32, Int32)
  /// The sequence is behind the expected next sequence and not in the
  /// dedup window.
  OutOfOrder(Int64, Int32, Int32)
  /// The sequence skips ahead of the expected next sequence.
  Gap(Int64, Int32, Int32)
}

///|
pub impl Show for ProducerError with fn output(self, logger) {
  match self {
    StorageFailure(msg) => logger.write_string("StorageFailure(\{msg})")
    Invalid(msg) => logger.write_string("Invalid(\{msg})")
    OldEpoch(producer, sent, current) =>
      logger.write_string(
        "OldEpoch(producer=\{producer}, sent=\{sent}, current=\{current})",
      )
    OutOfOrder(producer, sent, expected) =>
      logger.write_string(
        "OutOfOrder(producer=\{producer}, sent=\{sent}, expected=\{expected})",
      )
    Gap(producer, sent, expected) =>
      logger.write_string(
        "Gap(producer=\{producer}, sent=\{sent}, expected=\{expected})",
      )
  }
}

///|
/// Recovered per-producer state: the highest epoch ever seen on the
/// partition and the recent batches of that epoch. Lower-epoch frames
/// in the log are ignored (they are evidence of an older producer, not
/// of the current one).
#derive(Debug)
struct ProducerState {
  producer_id : Int64
  mut max_epoch : Int32
  batches : Array[ProducerBatchState]
}

///|
/// Host-injected handle for one segment file. Function fields keep
/// the kernel IO-free while letting the native adapter supply real
/// files and tests supply memory.
#derive(Debug)
pub(all) struct SegmentFile {
  /// Reads `length` bytes at absolute `position`.
  read : (Int32, Int32) -> Result[Bytes, LogError]
  /// Appends bytes; returns the new total size.
  append : (Bytes) -> Result[Int32, LogError]
  /// Current file size in bytes.
  size : () -> Result[Int32, LogError]
  /// Durably persists appended bytes (may be a no-op for memory).
  flush : () -> Result[Unit, LogError]
  /// Cuts the file to `new_size` bytes (crash recovery truncates
  /// torn tails).
  truncate : (Int32) -> Result[Unit, LogError]
}

///|
/// In-memory segment for tests and WASM backends.
pub struct MemorySegment {
  data : @buffer.Buffer
}

///|
pub fn MemorySegment::new() -> MemorySegment {
  MemorySegment::{ data: @buffer.Buffer::Buffer(), }
}

///|
/// The bytes written so far (test/debug observation).
pub fn MemorySegment::contents(self : MemorySegment) -> Bytes {
  self.data.to_bytes()
}

///|
/// Swaps the buffer's contents for `bytes` (compaction's rewrite path:
/// the host replaces the whole file where the real adapter renames a
/// temporary one into place).
pub fn MemorySegment::replace(self : MemorySegment, bytes : Bytes) -> Unit {
  self.data.reset()
  self.data.write_bytes(bytes[0:bytes.length()])
}

///|
/// A `SegmentFile` handle backed by this memory buffer.
pub fn MemorySegment::handle(self : MemorySegment) -> SegmentFile {
  SegmentFile::{
    read: fn(position, length) {
      let total = self.data.length()
      if position < 0 || length < 0 || position + length > total {
        return Err(Storage("read out of bounds"))
      }
      Ok(self.data.to_bytes()[position:position + length].to_owned())
    },
    append: fn(bytes) {
      self.data.write_bytes(bytes[0:bytes.length()])
      Ok(self.data.length())
    },
    size: fn() { Ok(self.data.length()) },
    flush: fn() { Ok(()) },
    truncate: fn(new_size) {
      if new_size > self.data.length() {
        return Err(Storage("truncate beyond size"))
      }
      let kept = self.data.to_bytes()[0:new_size].to_owned()
      self.data.reset()
      self.data.write_bytes(kept[0:kept.length()])
      Ok(())
    },
  }
}

///|
/// One stored segment, as the host reports it. `created_ms` is the
/// host's wall clock at creation: the kernel compares it against a
/// `now` the caller supplies, because the kernel never reads a clock
/// itself (AGENTS §5).
#derive(Debug, Eq, Show)
pub(all) struct SegmentInfo {
  base : Int64
  size : Int32
  created_ms : Int64
}

///|
/// Host-injected storage for one partition's segments. The kernel owns
/// *what* a segment means (frames, offsets, boundaries); the host owns
/// where the bytes live. Listing is the source of truth for what
/// exists: a store that cannot list its segments cannot be recovered.
#derive(Debug)
pub(all) struct SegmentStore {
  /// Opens (creating if needed) the segment whose first record is
  /// `base`.
  open_segment : (Int64) -> Result[SegmentFile, LogError]
  /// Every existing segment, in any order (the kernel sorts).
  list : () -> Result[Array[SegmentInfo], LogError]
  /// Opens (creating if needed) the *index* file of a segment. The
  /// index is an accelerator, never truth: a missing or unreadable one
  /// costs a scan, and the kernel rebuilds it.
  open_index : (Int64) -> Result[SegmentFile, LogError]
  /// Removes a whole segment **and its index**. Only retention and
  /// truncation call this, and only for segments the kernel has
  /// decided to drop.
  remove : (Int64) -> Result[Unit, LogError]
  /// Replaces a segment's bytes wholesale and hands back a fresh
  /// handle to them. Only compaction calls this: it rewrites a sealed
  /// segment in place-of-record, and a crash in the middle must not
  /// leave a half-written log — so the host writes a temporary file
  /// and renames it over the old one where the platform allows.
  replace : (Int64, Bytes) -> Result[SegmentFile, LogError]
}

///|
/// A memory-backed store: tests and non-IO backends. Segments are
/// created on demand, and the creation stamp is settable so age-based
/// policy can be exercised without a clock.
pub struct MemorySegmentStore {
  bases : Array[Int64]
  segments : Array[MemorySegment]
  indexes : Array[MemorySegment]
  created : Array[Int64]
}

///|
pub fn MemorySegmentStore::new() -> MemorySegmentStore {
  MemorySegmentStore::{ bases: [], segments: [], indexes: [], created: [], }
}

///|
/// The handle the kernel talks to.
pub fn MemorySegmentStore::store(self : MemorySegmentStore) -> SegmentStore {
  SegmentStore::{
    open_segment: fn(base) {
      match self.index_of(base) {
        Some(i) => Ok(self.segments[i].handle())
        None => {
          self.bases.push(base)
          self.segments.push(MemorySegment::new())
          self.indexes.push(MemorySegment::new())
          self.created.push(0L)
          Ok(self.segments[self.segments.length() - 1].handle())
        }
      }
    },
    open_index: fn(base) {
      match self.index_of(base) {
        Some(i) => Ok(self.indexes[i].handle())
        None => {
          self.bases.push(base)
          self.segments.push(MemorySegment::new())
          self.indexes.push(MemorySegment::new())
          self.created.push(0L)
          Ok(self.indexes[self.indexes.length() - 1].handle())
        }
      }
    },
    list: fn() {
      let out : Array[SegmentInfo] = []
      for i, base in self.bases {
        out.push(SegmentInfo::{
          base,
          size: self.segments[i].contents().length(),
          created_ms: self.created[i],
        })
      }
      Ok(out)
    },
    remove: fn(base) {
      match self.index_of(base) {
        Some(i) => {
          let _ = self.bases.remove(i)
          let _ = self.segments.remove(i)
          let _ = self.indexes.remove(i)
          let _ = self.created.remove(i)
          Ok(())
        }
        None => Err(Storage("no such segment \{base}"))
      }
    },
    replace: fn(base, bytes) {
      match self.index_of(base) {
        Some(i) => {
          self.segments[i].replace(bytes)
          // a rewritten segment invalidates its index: the anchors
          // point at byte positions that no longer exist
          self.indexes[i].replace(b"")
          self.created[i] = 0L
          Ok(self.segments[i].handle())
        }
        None => Err(Storage("no such segment \{base}"))
      }
    },
  }
}

///|
fn MemorySegmentStore::index_of(
  self : MemorySegmentStore,
  base : Int64,
) -> Int32? {
  for i, existing in self.bases {
    if existing == base {
      return Some(i)
    }
  }
  None
}

///|
/// The segment bases this store holds, ascending (test observation).
pub fn MemorySegmentStore::bases(self : MemorySegmentStore) -> Array[Int64] {
  let out = self.bases.copy()
  out.sort()
  out
}

///|
/// The bytes of one segment (test observation).
pub fn MemorySegmentStore::contents(
  self : MemorySegmentStore,
  base : Int64,
) -> Bytes {
  match self.index_of(base) {
    Some(i) => self.segments[i].contents()
    None => b""
  }
}

///|
/// The bytes of one segment's index (test observation).
pub fn MemorySegmentStore::index_contents(
  self : MemorySegmentStore,
  base : Int64,
) -> Bytes {
  match self.index_of(base) {
    Some(i) => self.indexes[i].contents()
    None => b""
  }
}

///|
/// Sets a segment's creation stamp (age-policy tests).
pub fn MemorySegmentStore::set_created_ms(
  self : MemorySegmentStore,
  base : Int64,
  created_ms : Int64,
) -> Unit {
  match self.index_of(base) {
    Some(i) => self.created[i] = created_ms
    None => ()
  }
}

///|
/// One segment as an operator sees it: which offsets it covers and how
/// many bytes it costs.
#derive(Debug, Eq, Show)
pub(all) struct SegmentSummary {
  base : Int64
  records : Int64
  bytes : Int32
}

///|
/// One log entry as returned by `read`: the assigned offset plus the
/// record stored under it.
#derive(Debug, Eq, Show)
pub(all) struct LogEntry {
  offset : Int64
  record : @protocol.Record
}

///|
/// Why recovery cut bytes off the segment end.
#derive(Debug, Eq, Show)
pub(all) enum RecoveryReason {
  /// Every byte decoded as complete frames.
  Clean
  /// The last frame ran past the end of the file (crash mid-append).
  TornTail
  /// A frame failed integrity checks; everything from it on was
  /// discarded (crash-recovery semantics: ignore torn/corrupt
  /// batches, expose the confirmed watermark).
  CorruptFrame
}

///|
/// Outcome of the recovery scan performed by `open`.
#derive(Debug, Eq, Show)
pub(all) struct RecoveryReport {
  reason : RecoveryReason
  /// Bytes kept: the end of the last complete, valid frame.
  valid_size : Int32
  /// Bytes removed from the tail by recovery.
  discarded_bytes : Int32
}

///|
/// One sparse index anchor: the offset of the record that starts at
/// byte `position` within its segment. Anchors always sit on frame
/// boundaries, which is what lets a reader start there without
/// resynchronising.
#derive(Debug, Eq, Show)
pub(all) struct IndexAnchor {
  offset : Int64
  position : Int32
}

///|
/// Every Nth record (and at least every M bytes) becomes an anchor.
/// The two bounds together keep both the index small and the scan
/// short; the values are policy, so they are configuration, not
/// constants of the format.
const DEFAULT_INDEX_EVERY_RECORDS : Int32 = 64

///|
const INDEX_EVERY_BYTES : Int32 = 4096

///|
/// The index file format, version 1:
///   `MFI1` | segment base (8, big endian) | count (4, big endian) |
///   (offset 8 BE, position 4 BE) × count | crc32 (4 BE)
/// The CRC covers everything before it, so a plausible-looking but
/// damaged index is *detected* rather than trusted — the fallback is a
/// scan, and a scan is always right.
const INDEX_MAGIC : Bytes = b"MFI1"

///|
fn encode_index(base : Int64, anchors : Array[IndexAnchor]) -> Bytes {
  let buf = @buffer.Buffer::Buffer()
  buf.write_bytes(INDEX_MAGIC[0:4])
  buf.write_int64_be(base)
  buf.write_uint_be(anchors.length().reinterpret_as_uint())
  for anchor in anchors {
    buf.write_int64_be(anchor.offset)
    buf.write_uint_be(anchor.position.reinterpret_as_uint())
  }
  let body = buf.to_bytes()
  let out = @buffer.Buffer::Buffer()
  out.write_bytes(body[0:body.length()])
  out.write_uint_be(@codec.crc32(body))
  out.to_bytes()
}

///|
/// Decodes and validates an index. Every failure mode returns None:
/// the caller's answer to "the index is not usable" is a scan, so
/// being strict here costs nothing and being lenient would risk
/// answering from a stale index.
fn decode_index(
  bytes : Bytes,
  base : Int64,
  segment_size : Int32,
) -> Array[IndexAnchor]? {
  if bytes.length() < 20 {
    return None
  }
  if bytes[0:4].to_owned() != INDEX_MAGIC {
    return None
  }
  let count = ((bytes[12].to_uint() << 24) |
  (bytes[13].to_uint() << 16) |
  (bytes[14].to_uint() << 8) |
  bytes[15].to_uint()).to_int()
  if count <= 0 || count > 1000000 {
    return None
  }
  let expected = 16 + count * 12 + 4
  if bytes.length() != expected {
    return None
  }
  let body = bytes[0:expected - 4].to_owned()
  let stored_crc = (bytes[expected - 4].to_uint() << 24) |
    (bytes[expected - 3].to_uint() << 16) |
    (bytes[expected - 2].to_uint() << 8) |
    bytes[expected - 1].to_uint()
  if @codec.crc32(body) != stored_crc {
    return None
  }
  let stored_base = read_i64_be(bytes, 4)
  if stored_base != base {
    return None
  }
  let anchors : Array[IndexAnchor] = []
  let mut previous_offset = -1L
  let mut previous_position = -1
  for i = 0; i < count; i = i + 1 {
    let at = 16 + i * 12
    let offset = read_i64_be(bytes, at)
    let position = ((bytes[at + 8].to_uint() << 24) |
    (bytes[at + 9].to_uint() << 16) |
    (bytes[at + 10].to_uint() << 8) |
    bytes[at + 11].to_uint()).to_int()
    // anchors must describe a walk forward through this segment
    if offset <= previous_offset || position <= previous_position {
      return None
    }
    if position >= segment_size {
      return None
    }
    anchors.push(IndexAnchor::{ offset, position, })
    previous_offset = offset
    previous_position = position
  }
  if anchors[0].offset != base || anchors[0].position < 0 {
    return None
  }
  Some(anchors)
}

///|
fn read_i64_be(bytes : Bytes, at : Int32) -> Int64 {
  let mut value : Int64 = 0L
  for i = 0; i < 8; i = i + 1 {
    value = (value << 8) | bytes[at + i].to_int64()
  }
  value
}

///|
/// A commit log over a **sequence of segments**: assigns offsets,
/// frames batches with the wire protocol, rolls to a new segment when
/// the active one reaches `roll_bytes` (0 = never), and recovers a
/// consistent prefix on open.
///
/// The invariants that make segmentation invisible to every reader:
/// a segment boundary is always a *frame* boundary, bases are strictly
/// increasing with no holes in the chain (appends only ever go to the
/// active segment, so a hole cannot arise there; retention and
/// truncation only remove whole segments), and only the last segment
/// can carry a torn tail. One thing compaction does change: a sealed
/// segment it rewrites may hold **holes in its offset space** — frames
/// whose records were superseded and deleted. Offsets inside a
/// segment are therefore not contiguous after compaction, which is
/// why every reader trusts each frame's own `base_offset` instead of
/// counting frames.
#derive(Debug)
pub struct SegmentedLog {
  store : SegmentStore
  /// ascending by base; the last one is active
  segments : Array[LogSegment]
  mut next_offset : Int64
  recovery : RecoveryReport
  /// 0 disables rolling (the pre-P8 single-segment behavior)
  roll_bytes : Int32
  /// how many records may pass between index anchors (size bounds the
  /// scan, record count bounds the index)
  index_every_records : Int32
  /// C1 idempotent producer state, recovered lazily from v2 frames in
  /// the log. The log itself is the authority (a leader failover or
  /// restart recomputes it); these fields are only a cache for this
  /// handle and are invalidated by transcript-changing operations.
  mut producer_state : Array[ProducerState]
  mut producer_loaded : Bool
}

///|
/// One open segment: the file, its byte size, and when it was created
/// (the store's stamp, for age-based policy).
#derive(Debug)
struct LogSegment {
  base : Int64
  /// the handle to the segment's bytes; compaction swaps it when it
  /// replaces the file
  mut file : SegmentFile
  mut size : Int32
  mut created_ms : Int64
  /// sparse anchors, ascending; [0] is always (base, 0)
  mut anchors : Array[IndexAnchor]
  /// whether the on-disk index matches `anchors`
  mut index_saved : Bool
}

///|
/// Opens the log over a single file — the pre-P8 shape, kept because
/// it is exactly a one-segment store with rolling disabled, and every
/// existing caller and test means that.
pub fn SegmentedLog::open(file : SegmentFile) -> Result[SegmentedLog, LogError] {
  let size = match (file.size)() {
    Ok(size) => size
    Err(e) => return Err(e)
  }
  let store = SegmentStore::{
    open_segment: fn(base) {
      if base == 0L {
        Ok(file)
      } else {
        Err(Storage("this store holds a single segment"))
      }
    },
    list: fn() { Ok([SegmentInfo::{ base: 0L, size, created_ms: 0L, }]) },
    open_index: fn(_base) { Err(Storage("this store holds a single segment")) },
    remove: fn(_base) { Err(Storage("this store holds a single segment")) },
    replace: fn(_base, _bytes) {
      Err(Storage("this store holds a single segment"))
    },
  }
  SegmentedLog::open_store(store, 0)
}

///|
/// Opens (or recovers) the log held by `store`. Only the **last**
/// segment is scanned: it is the only one that can carry a torn or
/// corrupt tail, because appends go nowhere else and a roll happens
/// after a successful flush. Trailing *empty* segments are dropped —
/// that is the crash-during-roll case, and an empty segment is not a
/// segment.
pub fn SegmentedLog::open_store(
  store : SegmentStore,
  roll_bytes : Int32,
) -> Result[SegmentedLog, LogError] {
  SegmentedLog::open_store_configured(
    store,
    roll_bytes,
    DEFAULT_INDEX_EVERY_RECORDS,
  )
}

///|
/// `open_store` with the anchor interval spelled out. One anchor every
/// `index_every_records` records (and at least every INDEX_EVERY_BYTES
/// bytes) is the trade the index makes; tests drive it small so a few
/// records produce several anchors.
pub fn SegmentedLog::open_store_configured(
  store : SegmentStore,
  roll_bytes : Int32,
  index_every_records : Int32,
) -> Result[SegmentedLog, LogError] {
  if roll_bytes < 0 {
    return Err(Storage("roll_bytes must not be negative"))
  }
  if index_every_records <= 0 {
    return Err(Storage("index_every_records must be positive"))
  }
  let infos_raw = match (store.list)() {
    Ok(infos) => infos
    Err(e) => return Err(e)
  }
  let infos = infos_raw.copy()
  infos.sort_by(fn(a, b) {
    if a.base < b.base {
      -1
    } else if a.base > b.base {
      1
    } else {
      0
    }
  })
  // no segments yet: a fresh log starts at offset 0
  if infos.length() == 0 {
    let file = match (store.open_segment)(0L) {
      Ok(file) => file
      Err(e) => return Err(e)
    }
    return Ok(SegmentedLog::{
      store,
      segments: [
        LogSegment::{
          base: 0L,
          file,
          size: 0,
          created_ms: 0L,
          anchors: [IndexAnchor::{ offset: 0L, position: 0, }],
          // nothing has been written to disk yet: `index_saved` means
          // "the stored index matches `anchors`", and a fresh segment
          // has no stored index at all. Marking it saved was invisible
          // while every request reopened the log (the recovery scan
          // reset the flag), and the moment P16 made the handle
          // long-lived it stopped writing indexes entirely.
          index_saved: false,
        },
      ],
      next_offset: 0L,
      recovery: RecoveryReport::{
        reason: Clean,
        valid_size: 0,
        discarded_bytes: 0,
      },
      roll_bytes,
      index_every_records: DEFAULT_INDEX_EVERY_RECORDS,
      producer_state: [],
      producer_loaded: false,
    })
  }
  // the bases must be strictly increasing: a hole or a repeat means the
  // store is not describing one log, and guessing would silently break
  // the offset contract every reader depends on
  for i = 1; i < infos.length(); i = i + 1 {
    if infos[i].base <= infos[i - 1].base {
      return Err(
        Storage(
          "segment bases must increase strictly: \{infos[i - 1].base} then \{infos[i].base}",
        ),
      )
    }
  }
  let segments : Array[LogSegment] = []
  for info in infos {
    let file = match (store.open_segment)(info.base) {
      Ok(file) => file
      Err(e) => return Err(e)
    }
    let size = match (file.size)() {
      Ok(size) => size
      Err(e) => return Err(e)
    }
    segments.push(LogSegment::{
      base: info.base,
      file,
      size,
      created_ms: info.created_ms,
      anchors: [],
      index_saved: false,
    })
  }
  // drop empty trailing segments (crash between create and first append)
  while segments.length() > 1 && segments[segments.length() - 1].size == 0 {
    let last = segments[segments.length() - 1]
    match (store.remove)(last.base) {
      Ok(_) => ()
      Err(e) => return Err(e)
    }
    let kept : Array[LogSegment] = []
    for i = 0; i < segments.length() - 1; i = i + 1 {
      kept.push(segments[i])
    }
    segments.clear()
    for seg in kept {
      segments.push(seg)
    }
  }
  // an empty segment in the *middle* is a hole: appends only ever go to
  // the active segment, so an empty non-trailing segment means the
  // store is not describing one continuous log — refuse rather than
  // pretend the offsets line up
  if segments.length() > 1 {
    for i = 0; i < segments.length() - 1; i = i + 1 {
      if segments[i].size == 0 {
        return Err(
          Storage(
            "segment \{segments[i].base} is empty but not the last: the log has a hole",
          ),
        )
      }
    }
  }
  // every segment gets anchors: from its stored index when that is
  // present and consistent, by scanning when it is not. The last
  // segment is scanned for recovery anyway, so its rebuild is free.
  for i = 0; i < segments.length(); i = i + 1 {
    let seg = segments[i]
    let loaded = if i + 1 < segments.length() {
      self_index_or_none(store, seg)
    } else {
      None
    }
    match loaded {
      Some(anchors) => {
        seg.anchors = anchors
        seg.index_saved = true
      }
      None =>
        // rebuilt below, once the last segment's size is known: for
        // sealed segments the size is already final
        if i + 1 < segments.length() {
          match rebuild_index_static(seg, index_every_records) {
            Ok(_) => ()
            Err(e) => return Err(e)
          }
        }
    }
  }
  // recover the last segment: a torn or corrupt tail is cut there, and
  // the record count of every earlier segment is implied by the base
  // chain (their bytes were flushed whole when they were sealed)
  let last = segments[segments.length() - 1]
  let size = last.size
  let bytes = match (last.file.read)(0, size) {
    Ok(bytes) => bytes
    Err(e) => return Err(e)
  }
  let reader = @codec.Reader::new(bytes)
  let mut consumed = 0
  // the log's end is the last frame's own end, not the sum of the
  // counts: a compacted segment holds holes, and counting frames
  // would place the end before offsets that still exist (P14)
  let mut next_offset = last.base
  let mut reason = Clean
  while reader.remaining() > 0 {
    match @protocol.decode_frame(reader) {
      Ok(batch) => {
        next_offset = batch.base_offset + batch.records.length().to_int64()
        consumed = size - reader.remaining()
      }
      Err(Incomplete) => {
        reason = TornTail
        break
      }
      Err(_) => {
        reason = CorruptFrame
        break
      }
    }
  }
  if consumed < size {
    match (last.file.truncate)(consumed) {
      Ok(_) => ()
      Err(e) => return Err(e)
    }
  }
  last.size = consumed
  let recovery = RecoveryReport::{
    reason,
    valid_size: consumed,
    discarded_bytes: size - consumed,
  }
  // the last segment was just scanned, so its anchors are known: write
  // them out (best effort) and reuse that scan instead of a second one
  match rebuild_index_static(last, index_every_records) {
    Ok(_) => ()
    Err(e) => return Err(e)
  }
  Ok(SegmentedLog::{
    store,
    segments,
    next_offset,
    recovery,
    roll_bytes,
    index_every_records: DEFAULT_INDEX_EVERY_RECORDS,
    producer_state: [],
    producer_loaded: false,
  })
}

///|
/// The exclusive upper bound of assigned offsets: the offset the
/// next appended record will receive.
pub fn SegmentedLog::high_watermark(self : SegmentedLog) -> Int64 {
  self.next_offset
}

///|
/// The oldest offset still stored. Zero until retention deletes
/// anything; afterwards it is the base of the oldest surviving
/// segment, and reads below it are refused rather than quietly empty.
pub fn SegmentedLog::first_offset(self : SegmentedLog) -> Int64 {
  if self.segments.length() == 0 {
    return 0L
  }
  self.segments[0].base
}

///|
/// The segments as an operator sees them, ascending.
pub fn SegmentedLog::segment_summaries(
  self : SegmentedLog,
) -> Array[SegmentSummary] {
  let out : Array[SegmentSummary] = []
  for i, seg in self.segments {
    let next_base = if i + 1 < self.segments.length() {
      self.segments[i + 1].base
    } else {
      self.next_offset
    }
    out.push(SegmentSummary::{
      base: seg.base,
      records: next_base - seg.base,
      bytes: seg.size,
    })
  }
  out
}

///|
/// The active segment: the last one, which is where appends land.
fn SegmentedLog::active(self : SegmentedLog) -> LogSegment {
  self.segments[self.segments.length() - 1]
}

///|
/// The index of the segment that contains `offset` (the last segment
/// whose base is at or below it), or None when the offset is below the
/// oldest surviving segment.
fn SegmentedLog::segment_index_for(
  self : SegmentedLog,
  offset : Int64,
) -> Int32? {
  let mut found : Int32? = None
  for i, seg in self.segments {
    if seg.base <= offset {
      found = Some(i)
    }
  }
  found
}

///|
/// Rolls to a fresh segment when the active one has reached the
/// threshold — checked **before** a frame is written, which is both the
/// standard formulation ("this segment is full, start the next") and
/// the only one that survives a log that is reopened per request: a
/// roll *after* the last append leaves an empty trailing segment, and
/// the next open drops it as a crash artifact, so the next batch would
/// land back in the old segment and the threshold would never take
/// effect. Rolling before the write keeps the old segment exactly as
/// full as it was.
fn SegmentedLog::roll_if_full(self : SegmentedLog) -> Result[Unit, LogError] {
  if self.roll_bytes <= 0 {
    return Ok(())
  }
  if self.active().size < self.roll_bytes {
    return Ok(())
  }
  // sealing is the moment an index is worth writing: the segment will
  // not change again, so what lands on disk stays true
  self.save_index(self.active())
  let file = match (self.store.open_segment)(self.next_offset) {
    Ok(file) => file
    Err(e) => return Err(e)
  }
  self.segments.push(LogSegment::{
    base: self.next_offset,
    file,
    size: 0,
    created_ms: 0L,
    anchors: [IndexAnchor::{ offset: self.next_offset, position: 0, }],
    // same as above: this segment's index is written when *it* is
    // sealed, which is exactly the "index is worth writing only once
    // the segment cannot change" rule the file comments claim
    index_saved: false,
  })
  Ok(())
}

///|
/// The stored index for a segment, or None when it is absent, stale or
/// unreadable. Used during open, where no SegmentedLog exists yet.
fn self_index_or_none(
  store : SegmentStore,
  seg : LogSegment,
) -> Array[IndexAnchor]? {
  let file = match (store.open_index)(seg.base) {
    Ok(file) => file
    Err(_) => return None
  }
  let size = match (file.size)() {
    Ok(size) => size
    Err(_) => return None
  }
  if size == 0 {
    return None
  }
  let bytes = match (file.read)(0, size) {
    Ok(bytes) => bytes
    Err(_) => return None
  }
  decode_index(bytes, seg.base, seg.size)
}

///|
/// Scans a segment and rebuilds its anchors in place (the form open
/// uses, before the log object exists).
fn rebuild_index_static(
  seg : LogSegment,
  index_every_records : Int32,
) -> Result[Unit, LogError] {
  let anchors : Array[IndexAnchor] = [
    IndexAnchor::{ offset: seg.base, position: 0, },
  ]
  if seg.size > 0 {
    let bytes = match (seg.file.read)(0, seg.size) {
      Ok(bytes) => bytes
      Err(e) => return Err(e)
    }
    let reader = @codec.Reader::new(bytes)
    let mut take = 0
    while reader.remaining() > 0 {
      let before = reader.position()
      match @protocol.decode_frame(reader) {
        Ok(batch) => {
          let count = batch.records.length()
          if take >= index_every_records && before > 0 {
            // the frame's own base: after compaction a segment's
            // offsets are not contiguous, and a counted value would
            // name an offset no frame starts at
            anchors.push(IndexAnchor::{
              offset: batch.base_offset,
              position: before,
            })
            take = 0
          }
          take += count
        }
        Err(_) => return Err(CorruptFrame)
      }
    }
  }
  seg.anchors = anchors
  seg.index_saved = false
  Ok(())
}

///|
/// The stored index for a segment, or None when it is absent, stale or
/// unreadable. Validation lives in `decode_index`; this only fetches.
fn SegmentedLog::load_index(
  self : SegmentedLog,
  seg : LogSegment,
) -> Array[IndexAnchor]? {
  let file = match (self.store.open_index)(seg.base) {
    Ok(file) => file
    Err(_) => return None
  }
  let size = match (file.size)() {
    Ok(size) => size
    Err(_) => return None
  }
  if size == 0 {
    return None
  }
  let bytes = match (file.read)(0, size) {
    Ok(bytes) => bytes
    Err(_) => return None
  }
  decode_index(bytes, seg.base, seg.size)
}

///|
/// Writes the segment's anchors out. Best effort by design: the index
/// is an accelerator, and failing to persist one must never fail an
/// append or an open — the next reader just scans.
fn SegmentedLog::save_index(self : SegmentedLog, seg : LogSegment) -> Unit {
  if seg.index_saved {
    return
  }
  let file = match (self.store.open_index)(seg.base) {
    Ok(file) => file
    Err(_) => return
  }
  let bytes = encode_index(seg.base, seg.anchors)
  match (file.truncate)(0) {
    Ok(_) => ()
    Err(_) => return
  }
  match (file.append)(bytes) {
    Ok(_) => ()
    Err(_) => return
  }
  match (file.flush)() {
    Ok(_) => ()
    Err(_) => return
  }
  seg.index_saved = true
}

///|
/// Rebuilds a segment's anchors by scanning it. This is the fallback
/// the whole design leans on: any doubt about the stored index is
/// answered by reading the segment, which is always right.
fn SegmentedLog::rebuild_index(
  self : SegmentedLog,
  seg : LogSegment,
) -> Result[Unit, LogError] {
  let anchors : Array[IndexAnchor] = [
    IndexAnchor::{ offset: seg.base, position: 0, },
  ]
  let bytes = match (seg.file.read)(0, seg.size) {
    Ok(bytes) => bytes
    Err(e) => return Err(e)
  }
  let reader = @codec.Reader::new(bytes)
  let mut take = 0
  while reader.remaining() > 0 {
    let before = reader.position()
    match @protocol.decode_frame(reader) {
      Ok(batch) => {
        let count = batch.records.length()
        if take >= self.index_every_records && before > 0 {
          anchors.push(IndexAnchor::{
            offset: batch.base_offset,
            position: before,
          })
          take = 0
        }
        take += count
      }
      Err(_) => return Err(CorruptFrame)
    }
  }
  seg.anchors = anchors
  seg.index_saved = false
  Ok(())
}

///|
/// The anchor to start reading `from` at: the last anchor at or before
/// it. Never returns None for a segment that exists (anchor [0] is the
/// segment base), so readers cannot end up anchorless.
fn anchor_for(seg : LogSegment, from : Int64) -> IndexAnchor {
  let mut best = IndexAnchor::{ offset: seg.base, position: 0, }
  for anchor in seg.anchors {
    if anchor.offset <= from {
      best = anchor
    }
  }
  best
}

///|
/// Records an anchor for the frame about to be written, when the
/// previous one has drifted far enough. Called *before* the append, so
/// the anchor points at a frame boundary by construction.
fn SegmentedLog::maybe_anchor(self : SegmentedLog) -> Unit {
  let seg = self.active()
  if seg.anchors.length() == 0 {
    seg.anchors.push(IndexAnchor::{ offset: seg.base, position: 0, })
  }
  let last = seg.anchors[seg.anchors.length() - 1]
  if seg.size - last.position >= INDEX_EVERY_BYTES {
    seg.anchors.push(IndexAnchor::{
      offset: self.next_offset,
      position: seg.size,
    })
    seg.index_saved = false
  }
}

///|
/// Appends one batch; every record receives a consecutive offset.
/// Returns the offset assigned to the first record. Appending zero
/// records writes nothing and returns the next offset unchanged.
pub fn SegmentedLog::append(
  self : SegmentedLog,
  records : Array[@protocol.Record],
) -> Result[Int64, LogError] {
  if records.length() == 0 {
    return Ok(self.next_offset)
  }
  if records.length() > @protocol.MAX_RECORDS_PER_BATCH {
    return Err(BatchTooLarge)
  }
  let frame = @protocol.encode_frame(self.next_offset, records)
  if frame.length() > @protocol.MAX_BATCH_BYTES {
    return Err(BatchTooLarge)
  }
  match self.roll_if_full() {
    Ok(_) => ()
    Err(e) => return Err(e)
  }
  let seg = self.active()
  self.maybe_anchor()
  let new_size = match (seg.file.append)(frame) {
    Ok(size) => size
    Err(e) => return Err(e)
  }
  seg.size = new_size
  let base = self.next_offset
  self.next_offset += records.length().to_int64()
  match (seg.file.flush)() {
    Ok(_) => ()
    Err(e) => return Err(e)
  }
  Ok(base)
}

///|
fn find_producer_state(
  states : Array[ProducerState],
  producer_id : Int64,
) -> Int32? {
  for i, state in states {
    if state.producer_id == producer_id {
      return Some(i)
    }
  }
  None
}

///|
/// Applies one recovered v2 batch to the in-memory producer state.
/// Only the highest epoch's last `PRODUCER_DEDUP_WINDOW` batches are
/// retained; lower-epoch frames are historical evidence and do not
/// re-enter the window.
fn record_producer_batch(
  states : Array[ProducerState],
  entry : ProducerBatchState,
) -> Unit {
  match find_producer_state(states, entry.producer_id) {
    None =>
      states.push(ProducerState::{
        producer_id: entry.producer_id,
        max_epoch: entry.producer_epoch,
        batches: [entry],
      })
    Some(i) => {
      let state = states[i]
      if entry.producer_epoch > state.max_epoch {
        state.max_epoch = entry.producer_epoch
        state.batches.clear()
        state.batches.push(entry)
      } else if entry.producer_epoch == state.max_epoch {
        state.batches.push(entry)
        while state.batches.length() > PRODUCER_DEDUP_WINDOW {
          let _ = state.batches.remove(0)
        }
      }
      states[i] = state
    }
  }
}

///|
/// Rebuilds the producer window from the surviving log frames. Called
/// lazily on the first idempotent operation or after the log is
/// truncated/replaced by replication; a v1-only workload never pays
/// for this scan.
fn SegmentedLog::ensure_producer_state(
  self : SegmentedLog,
) -> Result[Unit, ProducerError] {
  if self.producer_loaded {
    return Ok(())
  }
  let states : Array[ProducerState] = []
  for seg in self.segments {
    let bytes = match (seg.file.read)(0, seg.size) {
      Ok(bytes) => bytes
      Err(e) =>
        return Err(
          StorageFailure("producer state recovery could not read segment: \{e}"),
        )
    }
    let reader = @codec.Reader::new(bytes)
    while reader.remaining() > 0 {
      let batch = match @protocol.decode_frame(reader) {
        Ok(batch) => batch
        Err(e) =>
          return Err(
            StorageFailure("producer state recovery met a corrupt frame: \{e}"),
          )
      }
      if batch.version == 2 &&
        batch.producer_id >= 0L &&
        batch.producer_epoch >= 0 &&
        batch.base_sequence >= 0 &&
        batch.records.length() > 0 {
        record_producer_batch(states, ProducerBatchState::{
          producer_id: batch.producer_id,
          producer_epoch: batch.producer_epoch,
          base_sequence: batch.base_sequence,
          base_offset: batch.base_offset,
          count: batch.records.length(),
        })
      }
    }
  }
  self.producer_state = states
  self.producer_loaded = true
  Ok(())
}

///|
/// Appends one **v2 idempotent** batch, enforcing the per-partition
/// producer epoch and sequence rules.
///
/// - An exact retry of a batch in the window (`base_sequence` and
///   record count both match) returns the original base offset without
///   writing anything.
/// - A sequence at the expected next value appends; a sequence ahead
///   is a gap; one behind is out of order; one older than the window
///   is refused rather than re-appended.
/// - A higher epoch starts a new sequence space at 0; a lower epoch is
///   refused once the partition has observed the higher one.
///
/// The state is recovered from v2 frames on this log, so a restart or
/// leader change sees the same window as long as the frames survive.
/// Retention and compaction are guarded to keep that evidence (C1).
pub fn SegmentedLog::append_idempotent(
  self : SegmentedLog,
  records : Array[@protocol.Record],
  producer_id : Int64,
  producer_epoch : Int32,
  base_sequence : Int32,
) -> Result[IdempotentAppend, ProducerError] {
  self.append_v2_frame_inner(
    records, producer_id, producer_epoch, base_sequence, 0, b"",
  )
}

///|
/// Appends one **transactional** data batch (MFB v2 with bit 0 set and a
/// non-empty `txn_id`). Producer epoch/sequence rules and the dedup window are
/// the same as C1 idempotent batches: the producer/sequence space is shared,
/// and a retry of the same batch returns the original base offset. The
/// coordinator's open-transaction/participant checks and the marker writes
/// live on the host side; this is the log's durable data primitive.
pub fn SegmentedLog::append_transactional(
  self : SegmentedLog,
  records : Array[@protocol.Record],
  producer_id : Int64,
  producer_epoch : Int32,
  base_sequence : Int32,
  txn_id : Bytes,
) -> Result[IdempotentAppend, ProducerError] {
  self.append_v2_frame_inner(
    records,
    producer_id,
    producer_epoch,
    base_sequence,
    @protocol.MFB_TXN_FLAG_DATA,
    txn_id,
  )
}

///|
fn SegmentedLog::append_v2_frame_inner(
  self : SegmentedLog,
  records : Array[@protocol.Record],
  producer_id : Int64,
  producer_epoch : Int32,
  base_sequence : Int32,
  txn_flags : Int32,
  txn_id : Bytes,
) -> Result[IdempotentAppend, ProducerError] {
  if txn_flags == 0 {
    if txn_id.length() > 0 {
      return Err(
        Invalid("non-transactional idempotent batch must not carry a txn_id"),
      )
    }
  } else if txn_flags == @protocol.MFB_TXN_FLAG_DATA {
    if txn_id.length() == 0 {
      return Err(Invalid("transactional batch requires a non-empty txn_id"))
    }
    if records.length() == 0 {
      return Err(Invalid("transactional batch must carry at least one record"))
    }
    if txn_id.length() > 256 {
      return Err(Invalid("txn_id is longer than 256 bytes"))
    }
  } else {
    return Err(
      Invalid(
        "unsupported v2 transaction flags \{txn_flags}; markers are written through append_txn_marker",
      ),
    )
  }
  if producer_id <= 0L {
    return Err(
      Invalid(
        "producer_id must be positive; -1 is reserved for non-idempotent batches",
      ),
    )
  }
  if producer_epoch < 0 {
    return Err(Invalid("producer_epoch must be a non-negative integer"))
  }
  if base_sequence < 0 {
    return Err(Invalid("base_sequence must be a non-negative integer"))
  }
  if records.length() > @protocol.MAX_RECORDS_PER_BATCH {
    return Err(
      Invalid(
        "idempotent batch has \{records.length()} records, over the \{@protocol.MAX_RECORDS_PER_BATCH}-record batch limit",
      ),
    )
  }
  let base = self.next_offset
  if records.length() == 0 {
    // An empty batch has no sequence footprint and no data to dedupe;
    // it answers the same way a legacy empty append does.
    return Ok(Appended(base))
  }
  match self.ensure_producer_state() {
    Ok(_) => ()
    Err(e) => return Err(e)
  }
  let state_index = find_producer_state(self.producer_state, producer_id)
  match state_index {
    None =>
      if base_sequence != 0 {
        return Err(Gap(producer_id, base_sequence, 0))
      }
    Some(i) => {
      let state = self.producer_state[i]
      if producer_epoch < state.max_epoch {
        return Err(OldEpoch(producer_id, producer_epoch, state.max_epoch))
      }
      if producer_epoch > state.max_epoch {
        if base_sequence != 0 {
          return Err(Gap(producer_id, base_sequence, 0))
        }
      } else {
        let last = state.batches[state.batches.length() - 1]
        let expected = last.base_sequence + last.count
        // Exact retries come first: an older batch in the window is a
        // duplicate, not an out-of-order new batch.
        for entry in state.batches {
          if entry.base_sequence == base_sequence {
            if entry.count == records.length() {
              return Ok(Duplicate(entry.base_offset, entry.count))
            }
            return Err(
              Invalid(
                "producer \{producer_id} epoch \{producer_epoch} base_sequence \{base_sequence} was recorded with \{entry.count} records, not \{records.length()}",
              ),
            )
          }
        }
        if base_sequence > expected {
          return Err(Gap(producer_id, base_sequence, expected))
        }
        if base_sequence < expected {
          return Err(OutOfOrder(producer_id, base_sequence, expected))
        }
      }
    }
  }
  let frame = @protocol.encode_v2_frame(
    base, records, producer_id, producer_epoch, base_sequence, txn_flags, txn_id,
  )
  if frame.length() > @protocol.MAX_BATCH_BYTES {
    return Err(
      Invalid(
        "idempotent batch frame is \{frame.length()} bytes, over the \{@protocol.MAX_BATCH_BYTES}-byte batch budget",
      ),
    )
  }
  match self.roll_if_full() {
    Ok(_) => ()
    Err(e) => return Err(StorageFailure("roll: \{e}"))
  }
  let seg = self.active()
  self.maybe_anchor()
  let new_size = match (seg.file.append)(frame) {
    Ok(size) => size
    Err(e) => {
      // The append may have written a prefix. Do not trust the cached
      // window until it is rebuilt from what is actually on disk.
      self.producer_loaded = false
      return Err(StorageFailure("append: \{e}"))
    }
  }
  seg.size = new_size
  self.next_offset = base + records.length().to_int64()
  match (seg.file.flush)() {
    Ok(_) => ()
    Err(e) => {
      self.producer_loaded = false
      return Err(StorageFailure("flush: \{e}"))
    }
  }
  let entry = ProducerBatchState::{
    producer_id,
    producer_epoch,
    base_sequence,
    base_offset: base,
    count: records.length(),
  }
  match state_index {
    None =>
      self.producer_state.push(ProducerState::{
        producer_id,
        max_epoch: producer_epoch,
        batches: [entry],
      })
    Some(i) => {
      let state = self.producer_state[i]
      if producer_epoch > state.max_epoch {
        state.max_epoch = producer_epoch
        state.batches.clear()
      }
      state.batches.push(entry)
      while state.batches.length() > PRODUCER_DEDUP_WINDOW {
        let _ = state.batches.remove(0)
      }
      self.producer_state[i] = state
    }
  }
  Ok(Appended(base))
}

///|
/// Appends a commit or abort marker for `txn_id` at the partition's current
/// end offset. Markers consume no offset: the frame is a zero-record v2 batch
/// with the commit/abort flag. Writing the same kind twice is idempotent and
/// returns the original offset without appending; a conflicting marker for the
/// same transaction is refused by name. Markers are v2 frames, so the C1
/// retention/compaction guards protect them together with producer state.
pub fn SegmentedLog::append_txn_marker(
  self : SegmentedLog,
  txn_id : Bytes,
  commit : Bool,
) -> Result[Int64, ProducerError] {
  if txn_id.length() == 0 {
    return Err(Invalid("transaction marker requires a non-empty txn_id"))
  }
  if txn_id.length() > 256 {
    return Err(Invalid("txn_id is longer than 256 bytes"))
  }
  for seg in self.segments {
    let bytes = match (seg.file.read)(0, seg.size) {
      Ok(bytes) => bytes
      Err(e) =>
        return Err(StorageFailure("marker scan could not read a segment: \{e}"))
    }
    let reader = @codec.Reader::new(bytes)
    while reader.remaining() > 0 {
      let batch = match @protocol.decode_frame(reader) {
        Ok(batch) => batch
        Err(e) =>
          return Err(StorageFailure("marker scan met a corrupt frame: \{e}"))
      }
      if batch.version == 2 &&
        (
          batch.txn_flags == @protocol.MFB_TXN_FLAG_COMMIT ||
          batch.txn_flags == @protocol.MFB_TXN_FLAG_ABORT
        ) &&
        batch.txn_id == txn_id {
        let existing_commit = batch.txn_flags == @protocol.MFB_TXN_FLAG_COMMIT
        if existing_commit == commit {
          return Ok(batch.base_offset)
        }
        let existing = if existing_commit { "commit" } else { "abort" }
        let requested = if commit { "commit" } else { "abort" }
        return Err(
          Invalid(
            "transaction already has a \{existing} marker at offset \{batch.base_offset}; a \{requested} marker was refused",
          ),
        )
      }
    }
  }
  let base = self.next_offset
  let frame = @protocol.encode_txn_marker_frame(base, commit, txn_id)
  match self.roll_if_full() {
    Ok(_) => ()
    Err(e) => return Err(StorageFailure("roll: \{e}"))
  }
  let seg = self.active()
  let new_size = match (seg.file.append)(frame) {
    Ok(size) => size
    Err(e) => return Err(StorageFailure("append: \{e}"))
  }
  seg.size = new_size
  // A marker consumes no offset and has no producer sequence footprint:
  // next_offset and the producer window stay exactly where they were.
  match (seg.file.flush)() {
    Ok(_) => Ok(base)
    Err(e) => Err(StorageFailure("flush: \{e}"))
  }
}

///|
/// Derives the transaction view of this partition log from its frames: open
/// transactions and their data offsets, markers in log order, and the last
/// stable offset (min first offset of open transactions, else LEO). Zero-
/// record markers do not enter `read_bounded` at all, so existing read paths
/// and offsets are unchanged by C2.
pub fn SegmentedLog::txn_log_state(
  self : SegmentedLog,
) -> Result[TxnLogState, LogError] {
  let markers : Array[TxnMarkerInfo] = []
  let open : Array[TxnOpenInfo] = []
  for seg in self.segments {
    let bytes = match (seg.file.read)(0, seg.size) {
      Ok(bytes) => bytes
      Err(e) => return Err(e)
    }
    let reader = @codec.Reader::new(bytes)
    while reader.remaining() > 0 {
      let batch = match @protocol.decode_frame(reader) {
        Ok(batch) => batch
        Err(_) => return Err(CorruptFrame)
      }
      if batch.version != 2 {
        continue
      }
      let flags = batch.txn_flags
      if flags == @protocol.MFB_TXN_FLAG_DATA {
        if batch.txn_id.length() == 0 || batch.records.length() == 0 {
          return Err(CorruptFrame)
        }
        let mut found = false
        for entry in open {
          if entry.txn_id == batch.txn_id {
            entry.last_offset = batch.base_offset +
              batch.records.length().to_int64()
            entry.producer_id = batch.producer_id
            entry.producer_epoch = batch.producer_epoch
            found = true
          }
        }
        if !found {
          open.push(TxnOpenInfo::{
            txn_id: batch.txn_id,
            first_offset: batch.base_offset,
            last_offset: batch.base_offset + batch.records.length().to_int64(),
            producer_id: batch.producer_id,
            producer_epoch: batch.producer_epoch,
          })
        }
      } else if flags == @protocol.MFB_TXN_FLAG_COMMIT ||
        flags == @protocol.MFB_TXN_FLAG_ABORT {
        if batch.txn_id.length() == 0 || batch.records.length() != 0 {
          return Err(CorruptFrame)
        }
        markers.push(TxnMarkerInfo::{
          txn_id: batch.txn_id,
          commit: flags == @protocol.MFB_TXN_FLAG_COMMIT,
          offset: batch.base_offset,
        })
        let kept : Array[TxnOpenInfo] = []
        for entry in open {
          if entry.txn_id != batch.txn_id {
            kept.push(entry)
          }
        }
        open.clear()
        for entry in kept {
          open.push(entry)
        }
      } else if flags != 0 {
        return Err(CorruptFrame)
      }
    }
  }
  let mut lso = self.next_offset
  for entry in open {
    if entry.first_offset < lso {
      lso = entry.first_offset
    }
  }
  Ok(TxnLogState::{ leo: self.next_offset, lso, markers, open, })
}

///|
/// Reads at most `max_records` entries starting at absolute offset
/// `from`, crossing segment boundaries as needed, with **no byte
/// budget** — the convenience for whole-log tooling and tests. Every
/// path that answers a remote peer must call `read_bounded`: a window
/// is materialised and then encoded into one frame, so a window
/// nobody budgeted is a frame nobody can carry (P15).
pub fn SegmentedLog::read(
  self : SegmentedLog,
  from : Int64,
  max_records : Int32,
) -> Result[Array[LogEntry], LogError] {
  self.read_bounded(from, max_records, 0)
}

///|
/// Reads at most `max_records` entries starting at absolute offset
/// `from`, crossing segment boundaries as needed, stopping once one
/// more record would push the batch frame these entries will be
/// encoded into past `max_bytes`. Each segment is scanned from the
/// nearest position the caller can cheaply reach (the whole segment
/// today; the sparse index narrows that).
///
/// `max_bytes <= 0` means no budget. The first record always fits: a
/// window that cannot carry its own first record would stall instead
/// of failing, and refusing an oversize *record* is the decoder's job
/// (`MAX_RECORD_BYTES`), not a reader's.
pub fn SegmentedLog::read_bounded(
  self : SegmentedLog,
  from : Int64,
  max_records : Int32,
  max_bytes : Int32,
) -> Result[Array[LogEntry], LogError] {
  if from < 0L || from > self.next_offset || max_records < 0 {
    return Err(OffsetOutOfRange)
  }
  if from < self.first_offset() {
    // the data was retained away: "it is gone" and "it is empty" are
    // different answers
    return Err(OffsetOutOfRange)
  }
  let out : Array[LogEntry] = []
  if from == self.next_offset || max_records == 0 {
    return Ok(out)
  }
  let start = match self.segment_index_for(from) {
    Some(i) => i
    None => return Err(OffsetOutOfRange)
  }
  let mut used = @protocol.FRAME_OVERHEAD_BYTES
  let mut full = false
  for i = start; i < self.segments.length(); i = i + 1 {
    if out.length() >= max_records || full {
      break
    }
    let seg = self.segments[i]
    // start at the last anchor at or before `from`: the index turns a
    // whole-segment read into a bounded forward scan
    let anchor = anchor_for(seg, from)
    let bytes = match
      (seg.file.read)(anchor.position, seg.size - anchor.position) {
      Ok(bytes) => bytes
      Err(e) => return Err(e)
    }
    let reader = @codec.Reader::new(bytes)
    // offsets come from each frame's own base: after compaction a
    // segment holds holes, and counting frames would renumber every
    // record after the first one that was deleted
    let mut expected = anchor.offset
    while reader.remaining() > 0 && out.length() < max_records {
      match @protocol.decode_frame(reader) {
        Ok(batch) => {
          let count = batch.records.length()
          let base = batch.base_offset
          if base < expected {
            // frames are read in order and their bases never go
            // backwards; a frame that does is corruption, not a hole
            return Err(CorruptFrame)
          }
          let batch_end = base + count.to_int64()
          if batch_end > from {
            let raw_skip = (from - base).to_int()
            let skip = if raw_skip < 0 { 0 } else { raw_skip }
            let mut j = skip
            while j < count && out.length() < max_records {
              let size = @protocol.record_wire_size(batch.records[j])
              if !fits_one_more(out.length(), used, size, max_bytes) {
                full = true
                break
              }
              used += size
              out.push(LogEntry::{
                offset: base + j.to_int64(),
                record: batch.records[j],
              })
              j += 1
            }
          }
          if full {
            break
          }
          expected = batch_end
        }
        Err(_) => return Err(CorruptFrame)
      }
    }
  }
  Ok(out)
}

///|
/// The batch budget as a predicate: does one more record of `size`
/// bytes fit? The first record always does (see `read_bounded`), and
/// `max_bytes <= 0` means no budget.
fn fits_one_more(
  taken : Int32,
  used : Int32,
  size : Int32,
  max_bytes : Int32,
) -> Bool {
  if max_bytes <= 0 || taken == 0 {
    return true
  }
  used + size <= max_bytes
}

///|
/// One C3 committed-visibility window: the visible entries plus the offset the
/// scan reached. `scan_end` advances across hidden (open/aborted) records and
/// never passes the LSO, so a caller draining at the stable boundary makes
/// progress without ever skipping an unexamined record.
#derive(Debug, Eq, Show)
pub(all) struct CommittedWindow {
  entries : Array[LogEntry]
  scan_end : Int64
}

///|
/// Reads at most `max_records` raw records starting at absolute offset `from`
/// and returns only the transaction-visible ones: non-transactional records
/// and records of committed transactions below the last stable offset (LSO).
/// Records of open transactions, aborted transactions, and records at or
/// above LSO are skipped; markers are zero-record frames and never entries.
///
/// Visibility is derived from the log itself (C2 markers + first appearance of
/// open transactions), so the answer survives restarts and leader changes.
/// `max_records` bounds the raw records examined (not just returned) and
/// `max_bytes` bounds the encoded reply; a window may therefore return no
/// entries while still advancing `scan_end`, which is what lets a consumer
/// move past an aborted prefix without treating "nothing visible yet" as "end
/// of partition". `read_committed` is opt-in: `read_bounded` above keeps the
/// old uncommitted view unchanged.
pub fn SegmentedLog::read_committed_bounded(
  self : SegmentedLog,
  from : Int64,
  max_records : Int32,
  max_bytes : Int32,
) -> Result[CommittedWindow, LogError] {
  if from < 0L || from > self.next_offset || max_records < 0 {
    return Err(OffsetOutOfRange)
  }
  if from < self.first_offset() {
    return Err(OffsetOutOfRange)
  }
  let state = match self.txn_log_state() {
    Ok(state) => state
    Err(e) => return Err(e)
  }
  let lso = state.lso
  if from >= lso || from == self.next_offset || max_records == 0 {
    return Ok(CommittedWindow::{ entries: [], scan_end: from, })
  }
  // Visibility per transaction id: a commit marker makes the transaction
  // visible, an abort marker hides it. A hand-written log with both markers
  // is treated as hidden (never expose a transaction that has an abort).
  let committed : Map[Bytes, Bool] = Map::new()
  let aborted : Map[Bytes, Bool] = Map::new()
  for marker in state.markers {
    if marker.commit {
      committed[marker.txn_id] = true
    } else {
      aborted[marker.txn_id] = true
    }
  }
  let out : Array[LogEntry] = []
  let start = match self.segment_index_for(from) {
    Some(i) => i
    None => return Err(OffsetOutOfRange)
  }
  let mut used = @protocol.FRAME_OVERHEAD_BYTES
  let mut examined = 0
  let mut scanned = from
  let mut stopped = false
  let mut budget_stopped = false
  for i = start; i < self.segments.length(); i = i + 1 {
    if stopped || examined >= max_records || budget_stopped {
      break
    }
    let seg = self.segments[i]
    let anchor = anchor_for(seg, from)
    let bytes = match
      (seg.file.read)(anchor.position, seg.size - anchor.position) {
      Ok(bytes) => bytes
      Err(e) => return Err(e)
    }
    let reader = @codec.Reader::new(bytes)
    let mut expected = anchor.offset
    while reader.remaining() > 0 &&
          examined < max_records &&
          !stopped &&
          !budget_stopped {
      let batch = match @protocol.decode_frame(reader) {
        Ok(batch) => batch
        Err(_) => return Err(CorruptFrame)
      }
      let count = batch.records.length()
      let base = batch.base_offset
      if base < expected {
        return Err(CorruptFrame)
      }
      let batch_end = base + count.to_int64()
      if base >= lso {
        // Frames are ordered: everything from here is at or past LSO.
        stopped = true
        break
      }
      if batch_end > from {
        let visible = if batch.version == 2 {
          let flags = batch.txn_flags
          if flags == 0 {
            true
          } else if flags == @protocol.MFB_TXN_FLAG_DATA {
            committed.contains(batch.txn_id) && !aborted.contains(batch.txn_id)
          } else {
            // marker frames carry zero records (txn_log_state already
            // validated their shape), so there is nothing to emit
            false
          }
        } else {
          true
        }
        let raw_skip = (from - base).to_int()
        let mut j = if raw_skip < 0 { 0 } else { raw_skip }
        while j < count && examined < max_records && !stopped && !budget_stopped {
          let off = base + j.to_int64()
          if off >= lso {
            stopped = true
            break
          }
          if visible {
            let size = @protocol.record_wire_size(batch.records[j])
            if !fits_one_more(out.length(), used, size, max_bytes) {
              budget_stopped = true
              break
            }
            used += size
            out.push(LogEntry::{ offset: off, record: batch.records[j], })
          }
          examined += 1
          scanned = off + 1L
          j += 1
        }
      }
      expected = batch_end
    }
  }
  // If the scan ended naturally (not at LSO, not at a record/byte budget), all
  // holes up to LSO were examined: report LSO so the caller advances past
  // them. A record-limit or byte-limit stop reports the exact next offset.
  let hit_limit = examined >= max_records
  let scan_end = if stopped || (!budget_stopped && !hit_limit) {
    lso
  } else {
    scanned
  }
  Ok(CommittedWindow::{ entries: out, scan_end, })
}

///|
/// What a truncation discarded. Reported rather than silent: dropping
/// an unreplicated tail is a correctness action, and an operator (or
/// a test) must be able to see how much was dropped and why.
#derive(Debug, Eq, Show)
pub(all) struct TruncateReport {
  /// Records removed from the log end.
  dropped_records : Int32
  /// Bytes removed from the segment.
  dropped_bytes : Int32
}

///|
/// A window of raw frame bytes, exactly as stored.
#derive(Debug, Eq, Show)
pub(all) struct RawWindow {
  /// Offset of the first record in the window.
  base_offset : Int64
  /// Records the bytes carry (whole frames only).
  record_count : Int32
  /// Concatenated frames, byte-identical to what the leader stored.
  bytes : Bytes
}

///|
/// Reads whole frames starting at or after `from` up to `max_records`
/// records, crossing segments. Returns the raw bytes so a follower can
/// append them verbatim: replicating re-encoded records would let two
/// nodes hold the same records in different *framing*, and then "the
/// follower's file is a byte-prefix of the leader's" would stop being
/// true — which is the property the replication gates assert, now per
/// segment.
///
/// Two boundaries this call draws deliberately:
/// - `from` inside a frame is refused (slicing a batch would invent a
///   boundary the leader does not have); `from` in a **hole** is not —
///   compaction deletes frames, and the window then starts at the next
///   surviving frame and says so through `base_offset`, which is how a
///   follower learns to adopt the hole.
/// - at least one frame is always taken whole, budget or not: a frame
///   is the unit of replication, and refusing a frame larger than the
///   budget would stall a follower forever.
pub fn SegmentedLog::read_raw(
  self : SegmentedLog,
  from : Int64,
  max_records : Int32,
) -> Result[RawWindow, LogError] {
  self.read_raw_bounded(from, max_records, 0)
}

///|
/// The same window with a byte budget: whole frames are added while
/// they fit in `max_bytes` (at least one always is, see the note
/// above — a frame is the unit of replication). `max_bytes <= 0`
/// means no budget.
///
/// The budget matters because a sync reply is one session frame: a
/// window that overflows the peer's buffer is dropped *after* the
/// bytes were already counted as replicated in the caller's mind. The
/// replication path therefore always passes the protocol's batch
/// budget, and the follower simply asks again for the rest (P15).
pub fn SegmentedLog::read_raw_bounded(
  self : SegmentedLog,
  from : Int64,
  max_records : Int32,
  max_bytes : Int32,
) -> Result[RawWindow, LogError] {
  if from < 0L || from > self.next_offset || max_records < 0 {
    return Err(OffsetOutOfRange)
  }
  if from < self.first_offset() {
    return Err(OffsetOutOfRange)
  }
  let empty = RawWindow::{ base_offset: from, record_count: 0, bytes: b"", }
  if from == self.next_offset || max_records == 0 {
    return Ok(empty)
  }
  let start = match self.segment_index_for(from) {
    Some(i) => i
    None => return Err(OffsetOutOfRange)
  }
  let collected = Buffer::Buffer()
  let mut taken = 0
  let mut window_base = from
  let mut full = false
  // `started` spans segments: the boundary check below is about *where
  // the caller asked to start*, and that question is answered once —
  // applying it to every segment would refuse a legitimate cross-
  // segment read whose later segments simply start past `from` (P8
  // caught exactly that).
  let mut started = false
  for i = start; i < self.segments.length(); i = i + 1 {
    if taken >= max_records || full {
      break
    }
    let seg = self.segments[i]
    let anchor = anchor_for(seg, from)
    let bytes = match
      (seg.file.read)(anchor.position, seg.size - anchor.position) {
      Ok(bytes) => bytes
      Err(e) => return Err(e)
    }
    let reader = @codec.Reader::new(bytes)
    let mut expected = anchor.offset
    // a later segment contributes from its very first frame: `started`
    // was decided in an earlier one
    let mut start_byte : Int32? = if started { Some(0) } else { None }
    let mut end_byte = 0
    while reader.remaining() > 0 {
      let before = reader.position()
      match @protocol.decode_frame(reader) {
        Ok(batch) => {
          let count = batch.records.length()
          let base = batch.base_offset
          if base < expected {
            return Err(CorruptFrame)
          }
          let batch_end = base + count.to_int64()
          if !started && batch_end > from {
            if base < from {
              // strictly inside a frame: refuse rather than slice a
              // batch, which would invent a boundary the leader does
              // not have
              return Err(OffsetOutOfRange)
            }
            // base == from starts on a boundary; base > from means
            // `from` fell in a hole and the window jumps to the next
            // surviving frame (reported through base_offset below)
            started = true
            window_base = base
            start_byte = Some(before)
          }
          if started {
            if taken > 0 && taken + count > max_records {
              break
            }
            let from_this_segment = match start_byte {
              Some(start_at) => collected.length() + end_byte - start_at
              None => collected.length()
            }
            if taken > 0 &&
              max_bytes > 0 &&
              from_this_segment + (reader.position() - before) > max_bytes {
              full = true
              break
            }
            taken += count
            end_byte = reader.position()
          }
          expected = batch_end
        }
        Err(_) => return Err(CorruptFrame)
      }
    }
    match start_byte {
      None => ()
      Some(start_at) =>
        if end_byte > start_at {
          collected.write_bytes(bytes[start_at:end_byte].to_owned())
        }
    }
  }
  Ok(RawWindow::{
    base_offset: window_base,
    record_count: taken,
    bytes: collected.to_bytes(),
  })
}

///|
/// The replication read: like `read_raw_bounded`, but **zero-record
/// transaction markers are part of the window**. A marker does not advance
/// offsets, so a follower caught up at LEO would never see it through the
/// ordinary read (which starts at the next record). This reader includes:
///   * marker frames at `base >= from` (including markers sitting exactly at
///     the current end offset when `from == next_offset`);
///   * normal data frames at/after `from`, as `read_raw_bounded` does;
///   * markers that follow data in the same window.
/// `record_count` counts data records only; `bytes` is the concatenation of
/// whole frames (markers included). `max_records` bounds data records, and
/// `max_bytes` bounds the encoded window once at least one data record is in
/// it (the first frame and leading markers are always taken so progress is
/// possible). The leader's SYNC_FETCH handler uses this window; old followers
/// that only append when `record_count > 0` still ignore marker-only windows,
/// so the wire shape is unchanged and mixed-version safe.
pub fn SegmentedLog::read_replication_window(
  self : SegmentedLog,
  from : Int64,
  max_records : Int32,
  max_bytes : Int32,
) -> Result[RawWindow, LogError] {
  if from < 0L || from > self.next_offset || max_records < 0 {
    return Err(OffsetOutOfRange)
  }
  if from < self.first_offset() {
    return Err(OffsetOutOfRange)
  }
  let empty = RawWindow::{ base_offset: from, record_count: 0, bytes: b"", }
  if max_records == 0 {
    return Ok(empty)
  }
  let start = match self.segment_index_for(from) {
    Some(i) => i
    None => return Err(OffsetOutOfRange)
  }
  let collected = Buffer::Buffer()
  let mut taken = 0
  let mut window_base = from
  let mut full = false
  let mut started = false
  for i = start; i < self.segments.length(); i = i + 1 {
    if taken >= max_records || full {
      break
    }
    let seg = self.segments[i]
    let anchor = anchor_for(seg, from)
    let bytes = match
      (seg.file.read)(anchor.position, seg.size - anchor.position) {
      Ok(bytes) => bytes
      Err(e) => return Err(e)
    }
    let reader = @codec.Reader::new(bytes)
    let mut expected = anchor.offset
    let mut start_byte : Int32? = if started { Some(0) } else { None }
    let mut end_byte = 0
    while reader.remaining() > 0 {
      let before = reader.position()
      let batch = match @protocol.decode_frame(reader) {
        Ok(batch) => batch
        Err(_) => return Err(CorruptFrame)
      }
      let count = batch.records.length()
      let base = batch.base_offset
      if base < expected {
        return Err(CorruptFrame)
      }
      let batch_end = base + count.to_int64()
      if !started {
        if count == 0 {
          // zero-record frame: only markers belong to the replication window,
          // and only when they sit at/after the requested offset
          if base < from {
            expected = batch_end
            continue
          }
          started = true
          window_base = base
          start_byte = Some(before)
        } else {
          if batch_end <= from {
            expected = batch_end
            continue
          }
          if base < from {
            // strictly inside a data frame: never slice a batch
            return Err(OffsetOutOfRange)
          }
          started = true
          window_base = base
          start_byte = Some(before)
        }
      }
      if started {
        if taken > 0 && taken + count > max_records {
          full = true
          break
        }
        let from_this_segment = match start_byte {
          Some(start_at) => collected.length() + end_byte - start_at
          None => collected.length()
        }
        let frame_len = reader.position() - before
        if taken > 0 &&
          max_bytes > 0 &&
          from_this_segment + frame_len > max_bytes {
          full = true
          break
        }
        taken += count
        end_byte = reader.position()
      }
      expected = batch_end
    }
    match start_byte {
      None => ()
      Some(start_at) =>
        if end_byte > start_at {
          collected.write_bytes(bytes[start_at:end_byte].to_owned())
        }
    }
  }
  Ok(RawWindow::{
    base_offset: window_base,
    record_count: taken,
    bytes: collected.to_bytes(),
  })
}

///|
/// Identity of the last record-bearing frame in the log's active (last)
/// segment: (base offset, record count, frame CRC). Zero-record transaction
/// markers are skipped: an anchor must cover records (base + records == LEO),
/// and a marker at the tail must not hide the data frame that proves the
/// prefix. Used by a follower to report the content anchor of the prefix it
/// holds without rescanning earlier segments. `None` for an empty log (or a
/// log that holds only zero-record frames). A torn/garbage tail is not
/// repaired here (open already recovered the tail); scanning stops at the
/// last decodable frame.
pub fn SegmentedLog::tail_anchor(
  self : SegmentedLog,
) -> Result[(Int64, Int64, UInt32)?, LogError] {
  if self.segments.length() == 0 {
    return Ok(None)
  }
  let seg = self.segments[self.segments.length() - 1]
  if seg.size <= 0 {
    return Ok(None)
  }
  let bytes = match (seg.file.read)(0, seg.size) {
    Ok(bytes) => bytes
    Err(e) => return Err(e)
  }
  let reader = @codec.Reader::new(bytes)
  let mut last : (Int64, Int64, UInt32)? = None
  while reader.remaining() > 0 {
    let before = reader.position()
    let batch = match @protocol.decode_frame(reader) {
      Ok(batch) => batch
      Err(_) => break
    }
    // A zero-record transaction marker is not a content anchor: the anchor
    // contract requires records > 0 (base + records == LEO). Keep the last
    // record-bearing frame so a marker at the tail does not freeze the
    // watermark or hide the data prefix from the leader's anchor check.
    if batch.records.length() == 0 {
      continue
    }
    let frame_bytes = bytes[before:reader.position()].to_owned()
    let head = @codec.Reader::new(frame_bytes)
    let _ = match head.read_bytes(8) {
      Ok(_) => ()
      Err(_) => break
    }
    let base = match head.read_i64_be() {
      Ok(base) => base
      Err(_) => break
    }
    let crc = match head.read_u32_be() {
      Ok(crc) => crc
      Err(_) => break
    }
    last = Some((base, batch.records.length().to_int64(), crc))
  }
  Ok(last)
}

///|
/// Appends pre-encoded frame bytes as-is. This is the replication
/// write path: the follower stores what the leader stored.
///
/// The frame offsets must line up exactly with this log's next offset
/// — a hole or an overlap is refused, because either one silently
/// breaks the offset contract every reader depends on.
///
/// Frames are appended **one at a time with the roll check after
/// each**, which is what the leader did when it stored them: the two
/// nodes therefore segment identically, and "the follower's segment is
/// a byte-prefix of the leader's" survives segmentation.
pub fn SegmentedLog::append_raw(
  self : SegmentedLog,
  bytes : Bytes,
  record_count : Int32,
) -> Result[Unit, LogError] {
  // Replication may append v2 frames; the producer window must be
  // recomputed from the new transcript before the next idempotent write.
  self.producer_loaded = false
  if record_count <= 0 {
    return Ok(())
  }
  if bytes.length() == 0 {
    return Err(CorruptFrame)
  }
  let reader = @codec.Reader::new(bytes)
  let mut next = self.next_offset
  let mut seen = 0
  while reader.remaining() > 0 {
    let before = reader.position()
    match @protocol.decode_frame(reader) {
      Ok(batch) => {
        if batch.base_offset != next {
          return Err(OffsetOutOfRange)
        }
        let after = reader.position()
        // roll before each frame, exactly as the leader did when it
        // stored them: the two nodes segment identically
        match self.roll_if_full() {
          Ok(_) => ()
          Err(e) => return Err(e)
        }
        let seg = self.active()
        self.maybe_anchor()
        let new_size = match (seg.file.append)(bytes[before:after].to_owned()) {
          Ok(size) => size
          Err(e) => return Err(e)
        }
        seg.size = new_size
        next += batch.records.length().to_int64()
        seen += batch.records.length()
        // the log's end moves *as frames land*, not once at the end: a
        // roll reads it to name the next segment, and a stale value
        // would name it after the segment that already exists (P8
        // caught this: rolling silently reused base 0)
        self.next_offset = next
        match (seg.file.flush)() {
          Ok(_) => ()
          Err(e) => return Err(e)
        }
      }
      Err(_) => return Err(CorruptFrame)
    }
  }
  if seen != record_count {
    return Err(CorruptFrame)
  }
  Ok(())
}

///|
/// Applies one replication window (from `read_replication_window`). Data
/// frames append byte-identically through `append_raw`. Zero-record
/// transaction markers are applied through `append_txn_marker`, which is
/// idempotent by transaction id: a marker already present is skipped, a
/// missing one is written at the current end offset, and a conflicting kind
/// is refused. Windows may carry data, markers, or both — including
/// marker-only windows at the follower's current LEO (markers do not advance
/// offsets, so being caught up by offset does not mean the marker arrived).
pub fn SegmentedLog::append_replicated_window(
  self : SegmentedLog,
  bytes : Bytes,
  record_count : Int32,
) -> Result[Unit, LogError] {
  if record_count < 0 {
    return Err(CorruptFrame)
  }
  if bytes.length() == 0 {
    return if record_count == 0 { Ok(()) } else { Err(CorruptFrame) }
  }
  let reader = @codec.Reader::new(bytes)
  let mut expected = self.next_offset
  let mut seen = 0
  let mut run_start : Int32? = None
  let mut run_records = 0
  let mut saw_any = false
  while reader.remaining() > 0 {
    let before = reader.position()
    let batch = match @protocol.decode_frame(reader) {
      Ok(batch) => batch
      Err(_) => return Err(CorruptFrame)
    }
    saw_any = true
    let is_marker = batch.version == 2 &&
      batch.records.length() == 0 &&
      (
        batch.txn_flags == @protocol.MFB_TXN_FLAG_COMMIT ||
        batch.txn_flags == @protocol.MFB_TXN_FLAG_ABORT
      )
    if is_marker {
      // Flush the preceding data run first: its frames must line up and are
      // appended as-is.
      match run_start {
        Some(st) =>
          if run_records > 0 {
            match self.append_raw(bytes[st:before].to_owned(), run_records) {
              Ok(_) => ()
              Err(e) => return Err(e)
            }
          }
        None => ()
      }
      run_start = None
      run_records = 0
      if batch.txn_id.length() == 0 || batch.base_offset != self.next_offset {
        return Err(OffsetOutOfRange)
      }
      let commit = batch.txn_flags == @protocol.MFB_TXN_FLAG_COMMIT
      match self.append_txn_marker(batch.txn_id, commit) {
        Ok(_) => ()
        Err(StorageFailure(msg)) => return Err(Storage(msg))
        Err(_) => return Err(CorruptFrame)
      }
      expected = expected + batch.records.length().to_int64()
    } else {
      if batch.base_offset != expected {
        // A gap before this frame is a compaction hole on the leader. Apply
        // the contiguous prefix first (the same partial application
        // append_raw used to make), so the next replication round starts at
        // the hole's edge and the caller adopts it with skip_to instead of
        // retrying the same window forever.
        match run_start {
          Some(st) =>
            if run_records > 0 {
              match self.append_raw(bytes[st:before].to_owned(), run_records) {
                Ok(_) => ()
                Err(e) => return Err(e)
              }
            }
          None => ()
        }
        return Err(OffsetOutOfRange)
      }
      match run_start {
        None => {
          run_start = Some(before)
          run_records = batch.records.length()
        }
        Some(_) => run_records += batch.records.length()
      }
      seen += batch.records.length()
      expected = expected + batch.records.length().to_int64()
    }
  }
  match run_start {
    Some(st) =>
      if run_records > 0 {
        match
          self.append_raw(bytes[st:bytes.length()].to_owned(), run_records) {
          Ok(_) => ()
          Err(e) => return Err(e)
        }
      }
    None => ()
  }
  if seen != record_count || !saw_any {
    return Err(CorruptFrame)
  }
  Ok(())
}

///|
/// Adopts a forward hole: the log's end moves to `offset` without a
/// byte being written. Only replication calls this, and only after the
/// leader's window said its first surviving frame starts *past* this
/// log's end — the frames in between were compacted away on the leader
/// and exist nowhere any more, so there is nothing left to copy.
///
/// Only forward moves: a backward move is not a hole but divergence,
/// and it must go through truncation (which reports what it drops).
/// Returns how many offsets were skipped.
pub fn SegmentedLog::skip_to(
  self : SegmentedLog,
  offset : Int64,
) -> Result[Int64, LogError] {
  if offset < 0L || offset < self.next_offset {
    return Err(OffsetOutOfRange)
  }
  let skipped = offset - self.next_offset
  self.next_offset = offset
  self.producer_loaded = false
  Ok(skipped)
}

///|
/// Drops every segment above `keep_index`, reporting their bytes. Used
/// by both truncation forms: a truncation that lands in an earlier
/// segment removes the later ones entirely.
fn SegmentedLog::drop_segments_after(
  self : SegmentedLog,
  keep_index : Int32,
) -> Result[Int32, LogError] {
  let mut dropped_bytes = 0
  while self.segments.length() > keep_index + 1 {
    let last = self.segments[self.segments.length() - 1]
    match (self.store.remove)(last.base) {
      Ok(_) => ()
      Err(e) => return Err(e)
    }
    dropped_bytes += last.size
    let kept : Array[LogSegment] = []
    for i = 0; i < self.segments.length() - 1; i = i + 1 {
      kept.push(self.segments[i])
    }
    self.segments.clear()
    for seg in kept {
      self.segments.push(seg)
    }
  }
  Ok(dropped_bytes)
}

///|
/// When the log may drop its oldest data. Both bounds are policy:
/// zero means "no bound", and the caller supplies the clock — the
/// kernel never reads one (AGENTS §5).
#derive(Debug, Eq, Show)
pub(all) struct RetentionPolicy {
  /// Keep at most this many bytes of segments. 0 = unbounded.
  max_bytes : Int32
  /// Drop segments older than this. 0 = unbounded.
  max_age_ms : Int64
}

///|
/// What retention removed. Reported per segment, because "the log got
/// smaller" is not an operable statement — an operator needs to know
/// which offsets left and how much disk that freed.
#derive(Debug, Eq, Show)
pub(all) struct RetainReport {
  removed : Array[SegmentSummary]
  removed_records : Int64
  removed_bytes : Int32
}

///|
/// Whether a segment contains any v2 batch. C1 keeps v2 frames as the
/// durable producer-state evidence: compaction must not rewrite them
/// into v1 (that would erase producer/epoch/sequence), and retention
/// must not remove a sealed segment that carries them.
fn segment_has_v2(seg : LogSegment) -> Result[Bool, LogError] {
  if seg.size <= 0 {
    return Ok(false)
  }
  let bytes = match (seg.file.read)(0, seg.size) {
    Ok(bytes) => bytes
    Err(e) => return Err(e)
  }
  let reader = @codec.Reader::new(bytes)
  while reader.remaining() > 0 {
    let batch = match @protocol.decode_frame(reader) {
      Ok(batch) => batch
      Err(_) => return Err(CorruptFrame)
    }
    if batch.version == 2 {
      return Ok(true)
    }
  }
  Ok(false)
}

///|
/// Applies retention: whole segments whose **end offset is at or below
/// `floor`** may be dropped, oldest first, until the byte bound is met
/// and/or the age bound excludes them. `floor` is the caller's
/// judgement about what nobody needs any more (the committed prefix in
/// this project); the kernel refuses to guess it, because guessing
/// wrong here destroys data.
///
/// The active segment is never dropped: a log whose write target just
/// disappeared is not a smaller log, it is a broken one.
pub fn SegmentedLog::apply_retention(
  self : SegmentedLog,
  floor : Int64,
  now_ms : Int64,
  policy : RetentionPolicy,
) -> Result[RetainReport, LogError] {
  let empty = RetainReport::{
    removed: [],
    removed_records: 0L,
    removed_bytes: 0,
  }
  if policy.max_bytes <= 0 && policy.max_age_ms <= 0 {
    return Ok(empty)
  }
  // the stamps come from the store (mtime), refreshed on this cadence
  // rather than guessed when a segment is created: the kernel has no
  // clock to stamp with
  match self.refresh_created_stamps() {
    Ok(_) => ()
    Err(e) => return Err(e)
  }
  let mut total = 0
  for seg in self.segments {
    total += seg.size
  }
  // Fail before deleting anything if a segment the policy wants to
  // drop carries idempotent producer state: losing it would turn an
  // old retry into a new append after a restart.
  let mut projected_removed_bytes = 0
  for i = 0; i + 1 < self.segments.length(); i = i + 1 {
    let seg = self.segments[i]
    let end = self.segments[i + 1].base
    if end > floor {
      break
    }
    let over_bytes = policy.max_bytes > 0 &&
      total - projected_removed_bytes > policy.max_bytes
    let too_old = policy.max_age_ms > 0 &&
      now_ms - seg.created_ms >= policy.max_age_ms
    if !over_bytes && !too_old {
      break
    }
    match segment_has_v2(seg) {
      Ok(false) => ()
      Ok(true) =>
        return Err(
          Storage(
            "retention refused: segment \{seg.base} contains idempotent producer state; C1 keeps v2 frames until producer state has a durable snapshot",
          ),
        )
      Err(e) => return Err(e)
    }
    projected_removed_bytes += seg.size
  }
  let removed : Array[SegmentSummary] = []
  let mut removed_bytes = 0
  let mut removed_records : Int64 = 0L
  // the active segment is never dropped: a log whose write target just
  // disappeared is not a smaller log, it is a broken one
  while self.segments.length() > 1 {
    let seg = self.segments[0]
    // this segment's end is the next one's base — bases are the chain
    let end = self.segments[1].base
    if end > floor {
      // replication (or the caller's floor) still wants this data
      break
    }
    let over_bytes = policy.max_bytes > 0 &&
      total - removed_bytes > policy.max_bytes
    let too_old = policy.max_age_ms > 0 &&
      now_ms - seg.created_ms >= policy.max_age_ms
    if !over_bytes && !too_old {
      break
    }
    match (self.store.remove)(seg.base) {
      Ok(_) => ()
      Err(e) => return Err(e)
    }
    removed.push(SegmentSummary::{
      base: seg.base,
      records: end - seg.base,
      bytes: seg.size,
    })
    removed_bytes += seg.size
    removed_records += end - seg.base
    let kept : Array[LogSegment] = []
    for i = 1; i < self.segments.length(); i = i + 1 {
      kept.push(self.segments[i])
    }
    self.segments.clear()
    for kept_seg in kept {
      self.segments.push(kept_seg)
    }
  }
  Ok(RetainReport::{ removed, removed_records, removed_bytes, })
}

///|
/// When compaction may rewrite a segment: `min_dirty_bytes` is the
/// smallest amount of droppable payload that justifies a rewrite
/// (0 = rewrite as soon as anything is droppable). Rewriting is IO, and
/// a segment holding nothing superseded must never be touched — that
/// is also what makes a second pass a no-op.
#derive(Debug, Eq, Show)
pub(all) struct CompactionPolicy {
  min_dirty_bytes : Int32
}

///|
/// One rewritten segment, before and after.
#derive(Debug, Eq, Show)
pub(all) struct SegmentCompaction {
  base : Int64
  frames_before : Int32
  frames_after : Int32
  dropped_records : Int32
  bytes_before : Int32
  bytes_after : Int32
}

///|
/// What one compaction pass rewrote. Empty means "nothing below the
/// floor was superseded" — which is exactly what a second consecutive
/// pass reports, because compaction settles.
#derive(Debug, Eq, Show)
pub(all) struct CompactionReport {
  rewritten : Array[SegmentCompaction]
}

///|
/// Records dropped across all rewritten segments.
pub fn CompactionReport::dropped_records(self : CompactionReport) -> Int32 {
  let mut total = 0
  for seg in self.rewritten {
    total += seg.dropped_records
  }
  total
}

///|
/// Bytes freed across all rewritten segments.
pub fn CompactionReport::freed_bytes(self : CompactionReport) -> Int32 {
  let mut total = 0
  for seg in self.rewritten {
    total += seg.bytes_before - seg.bytes_after
  }
  total
}

///|
/// Whether `key`'s latest occurrence inside the compacted prefix is
/// `offset`. A key that is *not* in the table would be one pass 1 never
/// saw — impossible for a record below the floor — and the answer is
/// then "keep": never drop a record that cannot be proven superseded.
fn is_latest(latest : Map[Bytes, Int64], key : Bytes, offset : Int64) -> Bool {
  match latest.get(key) {
    Some(latest_offset) => latest_offset == offset
    None => true
  }
}

///|
/// Compacted the keyed prefix: every record **below `floor`** whose key
/// occurs again below `floor` is dropped, and every surviving record
/// keeps its original offset — compaction re-frames survivors in runs
/// of consecutive offsets, it never renumbers them. Offsets are a
/// record's identity (committed consumer offsets, watermarks and
/// truncation all speak them), so "dropped" must mean "gone", not
/// "moved".
///
/// `floor` is the caller's judgement, exactly as in retention: the
/// compacted prefix is the part of the log every replica has, which is
/// what makes the decision deterministic — two replicas compacting the
/// same prefix produce the same bytes.
///
/// Boundaries, deliberately:
/// - only sealed segments whose end is at or below `floor` are
///   rewritten; the active segment and the frame straddling the floor
///   are left for a later pass;
/// - records with an empty key are never dropped (there is no later
///   occurrence that could supersede them);
/// - a frame whose records all survive is copied **verbatim**, so an
///   idempotent pass leaves every byte where it was.
pub fn SegmentedLog::apply_compaction(
  self : SegmentedLog,
  floor : Int64,
  now_ms : Int64,
  policy : CompactionPolicy,
) -> Result[CompactionReport, LogError] {
  let report = CompactionReport::{ rewritten: [], }
  if floor <= 0L {
    return Ok(report)
  }
  // segments whose every frame was superseded: they are removed at the
  // end, not left as empty files (a hole the store refuses)
  let emptied : Array[Int64] = []
  // pass 1: the latest occurrence of each key inside the prefix. This
  // is the whole decision table — everything below the floor that is
  // not in it was superseded and may go.
  let latest : Map[Bytes, Int64] = Map::new()
  for seg in self.segments {
    if seg.base >= floor {
      break
    }
    let bytes = match (seg.file.read)(0, seg.size) {
      Ok(bytes) => bytes
      Err(e) => return Err(e)
    }
    let reader = @codec.Reader::new(bytes)
    let mut expected = seg.base
    while reader.remaining() > 0 {
      let batch = match @protocol.decode_frame(reader) {
        Ok(batch) => batch
        Err(_) => return Err(CorruptFrame)
      }
      let base = batch.base_offset
      if base < expected {
        return Err(CorruptFrame)
      }
      expected = base + batch.records.length().to_int64()
      let mut i = 0
      while i < batch.records.length() {
        let offset = base + i.to_int64()
        if offset >= floor {
          break
        }
        let record = batch.records[i]
        if record.key.length() > 0 {
          latest.set(record.key, offset)
        }
        i += 1
      }
    }
  }
  // pass 2: rewrite the sealed segments that end at or below the floor
  for i = 0; i + 1 < self.segments.length(); i = i + 1 {
    let seg = self.segments[i]
    let end = self.segments[i + 1].base
    if end > floor {
      break
    }
    // C1: a v2 frame carries producer identity/sequence, so a
    // compaction rewrite cannot preserve it record-by-record. Leave
    // such a segment untouched; its superseded records cost space
    // until producer state gets a durable snapshot.
    match segment_has_v2(seg) {
      Ok(true) => continue
      Ok(false) => ()
      Err(e) => return Err(e)
    }
    let bytes = match (seg.file.read)(0, seg.size) {
      Ok(bytes) => bytes
      Err(e) => return Err(e)
    }
    let reader = @codec.Reader::new(bytes)
    let rebuilt = @buffer.Buffer::Buffer()
    // anchors stay frame starts; [0] keeps the segment's base even when
    // the frames that used to sit there were compacted away, because
    // the base is the chain link (the previous segment's end), not a
    // promise that a record exists at that offset
    let anchors : Array[IndexAnchor] = [
      IndexAnchor::{ offset: seg.base, position: 0, },
    ]
    let mut expected = seg.base
    let mut frames_before = 0
    let mut frames_after = 0
    let mut dropped = 0
    let mut changed = false
    while reader.remaining() > 0 {
      let before = reader.position()
      let batch = match @protocol.decode_frame(reader) {
        Ok(batch) => batch
        Err(_) => return Err(CorruptFrame)
      }
      let after = reader.position()
      let base = batch.base_offset
      if base < expected {
        return Err(CorruptFrame)
      }
      expected = base + batch.records.length().to_int64()
      frames_before += 1
      let count = batch.records.length()
      let survivors : Array[Bool] = []
      let mut all_survive = true
      let mut j = 0
      while j < count {
        let record = batch.records[j]
        let offset = base + j.to_int64()
        let survives = record.key.length() == 0 ||
          is_latest(latest, record.key, offset)
        survivors.push(survives)
        if !survives {
          all_survive = false
          changed = true
        }
        j += 1
      }
      if all_survive {
        // verbatim: an untouched frame is the same bytes it always was
        if rebuilt.length() > 0 &&
          rebuilt.length() - anchors[anchors.length() - 1].position >=
          INDEX_EVERY_BYTES {
          anchors.push(IndexAnchor::{
            offset: base,
            position: rebuilt.length(),
          })
        }
        rebuilt.write_bytes(bytes[before:after].to_owned())
        frames_after += 1
      } else {
        // runs of consecutive surviving offsets, one frame each: the
        // records inside a frame are positional (base + index), so a
        // run is exactly the set of survivors that can share one
        let runs : Array[(Int64, Array[@protocol.Record])] = []
        let mut current : Array[@protocol.Record] = []
        let mut current_base = 0L
        let mut k = 0
        while k < count {
          let offset = base + k.to_int64()
          if survivors[k] {
            if current.length() == 0 {
              current_base = offset
            }
            current.push(batch.records[k])
          } else {
            dropped += 1
            if current.length() > 0 {
              runs.push((current_base, current))
              current = []
            }
          }
          k += 1
        }
        if current.length() > 0 {
          runs.push((current_base, current))
        }
        for run in runs {
          let (run_base, records) = run
          if rebuilt.length() > 0 &&
            rebuilt.length() - anchors[anchors.length() - 1].position >=
            INDEX_EVERY_BYTES {
            anchors.push(IndexAnchor::{
              offset: run_base,
              position: rebuilt.length(),
            })
          }
          rebuilt.write_bytes(@protocol.encode_frame(run_base, records))
          frames_after += 1
        }
      }
    }
    if !changed {
      continue
    }
    let contents = rebuilt.to_bytes()
    let freed = bytes.length() - contents.length()
    if freed < policy.min_dirty_bytes {
      continue
    }
    if contents.length() == 0 {
      // every frame went: an empty segment is not a segment — it is a
      // hole the store refuses — so it is removed, exactly as
      // retention removes one. The chain stays intact: the next
      // segment's base was already the end of this one.
      match (self.store.remove)(seg.base) {
        Ok(_) => ()
        Err(e) => return Err(e)
      }
      emptied.push(seg.base)
      report.rewritten.push(SegmentCompaction::{
        base: seg.base,
        frames_before,
        frames_after: 0,
        dropped_records: dropped,
        bytes_before: bytes.length(),
        bytes_after: 0,
      })
      continue
    }
    let file = match (self.store.replace)(seg.base, contents) {
      Ok(file) => file
      Err(e) => return Err(e)
    }
    seg.file = file
    seg.size = contents.length()
    seg.anchors = anchors
    seg.index_saved = false
    // the rewrite restamped the file: age-based retention must measure
    // from when the bytes on disk were written
    seg.created_ms = now_ms
    self.save_index(seg)
    report.rewritten.push(SegmentCompaction::{
      base: seg.base,
      frames_before,
      frames_after,
      dropped_records: dropped,
      bytes_before: bytes.length(),
      bytes_after: contents.length(),
    })
  }
  if emptied.length() > 0 {
    let kept : Array[LogSegment] = []
    for seg in self.segments {
      let mut gone = false
      for base in emptied {
        if seg.base == base {
          gone = true
        }
      }
      if !gone {
        kept.push(seg)
      }
    }
    self.segments.clear()
    for seg in kept {
      self.segments.push(seg)
    }
  }
  Ok(report)
}

///|
/// Re-reads the creation stamps from the store. Called on the retention
/// cadence: the store owns the wall clock (file mtime), and a segment
/// created inline by a roll has no stamp of its own until this runs.
fn SegmentedLog::refresh_created_stamps(
  self : SegmentedLog,
) -> Result[Unit, LogError] {
  let infos = match (self.store.list)() {
    Ok(infos) => infos
    Err(e) => return Err(e)
  }
  for info in infos {
    for i = 0; i < self.segments.length(); i = i + 1 {
      if self.segments[i].base == info.base {
        self.segments[i].created_ms = info.created_ms
      }
    }
  }
  Ok(())
}

///|
/// Rolls when the active segment is older than `max_age_ms` and has
/// content. Called from housekeeping, so the clock is the caller's.
pub fn SegmentedLog::roll_due(
  self : SegmentedLog,
  now_ms : Int64,
  max_age_ms : Int64,
) -> Result[Bool, LogError] {
  if max_age_ms <= 0 {
    return Ok(false)
  }
  match self.refresh_created_stamps() {
    Ok(_) => ()
    Err(e) => return Err(e)
  }
  let active = self.active()
  if active.size == 0 {
    return Ok(false)
  }
  if now_ms - active.created_ms < max_age_ms {
    return Ok(false)
  }
  let file = match (self.store.open_segment)(self.next_offset) {
    Ok(file) => file
    Err(e) => return Err(e)
  }
  self.save_index(active)
  self.segments.push(LogSegment::{
    base: self.next_offset,
    file,
    size: 0,
    created_ms: now_ms,
    anchors: [IndexAnchor::{ offset: self.next_offset, position: 0, }],
    index_saved: true,
  })
  Ok(true)
}

///|
/// Cuts the log back to `offset`, which must be a frame boundary:
/// segments above the target segment go away entirely, and the target
/// segment is cut inside. This is the *voluntary* counterpart of crash
/// recovery: a replica whose tail was never replicated drops it here,
/// and the discard is reported (AGENTS §5: never silent).
pub fn SegmentedLog::truncate_to(
  self : SegmentedLog,
  offset : Int64,
) -> Result[TruncateReport, LogError] {
  match self.drop_segments_after_checked(offset, false) {
    Ok(report) => Ok(report)
    Err(e) => Err(e)
  }
}

///|
/// The boundary variant of `truncate_to`: when `offset` lands inside a
/// frame, the cut goes to the frame's start and replication re-appends
/// the tail. The leader's log end need not fall on one of *this* log's
/// boundaries — the batches differ, that is what divergence means —
/// and storing half a batch is not a thing this log does.
pub fn SegmentedLog::truncate_to_boundary(
  self : SegmentedLog,
  offset : Int64,
) -> Result[TruncateReport, LogError] {
  match self.drop_segments_after_checked(offset, true) {
    Ok(report) => Ok(report)
    Err(e) => Err(e)
  }
}

///|
/// The shared implementation of both truncation forms.
fn SegmentedLog::drop_segments_after_checked(
  self : SegmentedLog,
  offset : Int64,
  to_boundary : Bool,
) -> Result[TruncateReport, LogError] {
  if offset < 0L || offset > self.next_offset {
    return Err(OffsetOutOfRange)
  }
  if offset < self.first_offset() {
    // data below the oldest segment was retained away: a truncation
    // cannot reach into it
    return Err(OffsetOutOfRange)
  }
  if offset == self.next_offset {
    return Ok(TruncateReport::{ dropped_records: 0, dropped_bytes: 0, })
  }
  let target = match self.segment_index_for(offset) {
    Some(i) => i
    None => return Err(OffsetOutOfRange)
  }
  let removed_bytes = match self.drop_segments_after(target) {
    Ok(bytes) => bytes
    Err(e) => return Err(e)
  }
  let seg = self.segments[target]
  let bytes = match (seg.file.read)(0, seg.size) {
    Ok(bytes) => bytes
    Err(e) => return Err(e)
  }
  let reader = @codec.Reader::new(bytes)
  // like every reader here, offsets come from the frame's own base: a
  // compacted segment holds holes, and counting would put the cut in
  // the wrong place
  let mut next = seg.base
  let mut cut : Int32? = None
  while reader.remaining() > 0 {
    let before = reader.position()
    match @protocol.decode_frame(reader) {
      Ok(batch) => {
        let count = batch.records.length().to_int64()
        let base = batch.base_offset
        let end = base + count
        if base == offset {
          // exact cut. `next` is deliberately left where it is: the
          // log ends at the last frame it kept, never at a hole above
          // it — a trailing hole is not recoverable (recovery derives
          // the end from the frames themselves), so it is not a state
          // this log can be in
          cut = Some(before)
          break
        }
        if end > offset {
          // this frame covers `offset` (or, after compaction, starts
          // past it in a hole): cut at its start. The boundary form
          // lets replication re-append a tail from here; the exact
          // form refuses to slice a frame but has nothing to lose in a
          // hole.
          if !to_boundary && base < offset {
            // inside a frame and this form refuses to slice
            return Err(OffsetOutOfRange)
          }
          // base > offset: `offset` lies in a hole, so cutting here
          // drops nothing that exists — it is still an exact cut in
          // record terms
          cut = Some(before)
          break
        }
        next = end
      }
      Err(_) => return Err(CorruptFrame)
    }
  }
  let cut_at = match cut {
    Some(cut) => cut
    None =>
      // the target segment has no frame at or before the target: the
      // cut is at its end, and `next` is where the log now ends
      seg.size
  }
  if cut_at < seg.size {
    match (seg.file.truncate)(cut_at) {
      Ok(_) => ()
      Err(e) => return Err(e)
    }
  }
  let dropped_records = (self.next_offset - next).to_int()
  let in_segment_bytes = seg.size - cut_at
  seg.size = cut_at
  self.next_offset = next
  // an emptied *trailing* segment is not a segment: keep the log
  // ending on a segment that has content, unless it is the only one
  if seg.size == 0 && self.segments.length() > 1 {
    match (self.store.remove)(seg.base) {
      Ok(_) => ()
      Err(e) => return Err(e)
    }
    let kept : Array[LogSegment] = []
    for i = 0; i < self.segments.length() - 1; i = i + 1 {
      kept.push(self.segments[i])
    }
    self.segments.clear()
    for s in kept {
      self.segments.push(s)
    }
  }
  self.producer_loaded = false
  Ok(TruncateReport::{
    dropped_records,
    dropped_bytes: in_segment_bytes + removed_bytes,
  })
}
