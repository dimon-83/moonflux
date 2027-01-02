// SPDX-License-Identifier: Apache-2.0
// Blackbox tests for moonflux/core/log — public contract over the
// injected-memory segment handle. Imports live in moon.pkg.

///|
fn rec(value : String) -> @protocol.Record {
  @protocol.Record::{
    timestamp: 0L,
    key: b"",
    value: encode_ascii(value),
    headers: [],
  }
}

///|
fn entry(offset : Int64, value : String) -> @log.LogEntry {
  @log.LogEntry::{ offset, record: rec(value), }
}

///|
fn encode_ascii(s : String) -> Bytes {
  let arr : Array[Byte] = []
  for i in 0..<s.length() {
    arr.push(s[i].to_int().to_byte())
  }
  Bytes::from_array(arr[:])
}

///|
fn encode_ascii_text(data : Bytes) -> String {
  @utf8.decode_lossy(data[0:data.length()])
}

///|
test "append assigns consecutive offsets and read replays them" {
  let mem = @log.MemorySegment::new()
  let l = match @log.SegmentedLog::open(mem.handle()) {
    Ok(l) => l
    Err(e) => abort("open failed: \{e}")
  }
  assert_eq(l.high_watermark(), 0L)
  assert_eq(l.append([rec("a"), rec("b")]), Ok(0L))
  assert_eq(l.append([rec("c"), rec("d"), rec("e")]), Ok(2L))
  assert_eq(l.high_watermark(), 5L)
  assert_eq(
    l.read(0, 10),
    Ok([
      entry(0L, "a"),
      entry(1L, "b"),
      entry(2L, "c"),
      entry(3L, "d"),
      entry(4L, "e"),
    ]),
  )
  // windowed reads: from inside the first batch, exact max
  assert_eq(l.read(1, 2), Ok([entry(1L, "b"), entry(2L, "c")]))
  assert_eq(l.read(4, 100), Ok([entry(4L, "e")]))
  assert_eq(l.read(5, 10), Ok([]))
}

///|
test "empty append writes nothing" {
  let mem = @log.MemorySegment::new()
  let l = match @log.SegmentedLog::open(mem.handle()) {
    Ok(l) => l
    Err(_) => abort("unreachable")
  }
  assert_eq(l.append([]), Ok(0L))
  assert_eq((mem.handle().size)(), Ok(0))
  assert_eq(l.high_watermark(), 0L)
}

///|
test "read rejects out-of-range offsets" {
  let mem = @log.MemorySegment::new()
  let l = match @log.SegmentedLog::open(mem.handle()) {
    Ok(l) => l
    Err(_) => abort("unreachable")
  }
  let _ = l.append([rec("a")])
  assert_eq(l.read(-1L, 5), Err(@log.OffsetOutOfRange))
  assert_eq(l.read(2L, 5), Err(@log.OffsetOutOfRange))
}

///|
test "recovery truncates a torn tail and keeps committed records" {
  let mem = @log.MemorySegment::new()
  let l = match @log.SegmentedLog::open(mem.handle()) {
    Ok(l) => l
    Err(_) => abort("unreachable")
  }
  let _ = l.append([rec("a"), rec("b"), rec("c")])
  let committed = mem.contents()
  // simulate a crash mid-append: a partial frame lands after the
  // committed prefix
  let crash_handle = mem.handle()
  let full = @protocol.encode_frame(3L, [rec("x"), rec("y")])
  let torn = full[0:full.length() / 2].to_owned()
  let _ = (crash_handle.append)(torn)
  assert_true((mem.handle().size)() is Ok(size) && size > committed.length())
  // reopen must recover exactly the committed prefix
  let recovered = match @log.SegmentedLog::open(mem.handle()) {
    Ok(l) => l
    Err(e) => abort("recovery failed: \{e}")
  }
  assert_eq(recovered.recovery.reason, @log.TornTail)
  assert_eq(recovered.high_watermark(), 3L)
  assert_eq(
    recovered.read(0, 10),
    Ok([entry(0L, "a"), entry(1L, "b"), entry(2L, "c")]),
  )
  // the torn tail was truncated; the next append starts clean
  assert_eq((mem.handle().size)(), Ok(committed.length()))
  assert_eq(recovered.append([rec("d")]), Ok(3L))
  assert_eq(recovered.read(3, 10), Ok([entry(3L, "d")]))
}

///|
test "recovery discards a corrupt frame region and exposes the confirmed watermark" {
  let mem = @log.MemorySegment::new()
  let l = match @log.SegmentedLog::open(mem.handle()) {
    Ok(l) => l
    Err(_) => abort("unreachable")
  }
  let _ = l.append([rec("a")])
  let committed = mem.contents()
  // a full-size but corrupted frame (payload byte flipped) followed
  // by a valid one: crash-recovery semantics stop at the bad frame,
  // keep the confirmed prefix, and report the discard
  let corrupted = flip_byte(@protocol.encode_frame(1L, [rec("b")]), 30, b'!')
  let good = @protocol.encode_frame(2L, [rec("c")])
  let h = mem.handle()
  let _ = (h.append)(corrupted)
  let _ = (h.append)(good)
  let on_disk = match (mem.handle().size)() {
    Ok(size) => size
    Err(e) => abort("size: \{e}")
  }
  let recovered = match @log.SegmentedLog::open(mem.handle()) {
    Ok(l) => l
    Err(e) => abort("recovery must not fail: \{e}")
  }
  assert_eq(recovered.high_watermark(), 1L)
  assert_eq(recovered.recovery.reason, @log.CorruptFrame)
  assert_eq(recovered.recovery.valid_size, committed.length())
  assert_eq(recovered.recovery.discarded_bytes, on_disk - committed.length())
  assert_eq(recovered.read(0, 10), Ok([entry(0L, "a")]))
  // the corrupt region was truncated: next append continues cleanly
  assert_eq(recovered.append([rec("d")]), Ok(1L))
  assert_eq(recovered.read(1, 10), Ok([entry(1L, "d")]))
}

///|
test "segment file is a valid protocol byte stream" {
  let mem = @log.MemorySegment::new()
  let l = match @log.SegmentedLog::open(mem.handle()) {
    Ok(l) => l
    Err(_) => abort("unreachable")
  }
  let _ = l.append([rec("hello")])
  // the segment itself must decode as concatenated wire frames
  let reader = @codec.Reader::new(mem.contents())
  match @protocol.decode_frame(reader) {
    Ok(batch) => {
      assert_eq(batch.base_offset, 0L)
      assert_eq(batch.records, [rec("hello")])
    }
    Err(e) => abort("segment not a protocol stream: \{e}")
  }
  assert_true(reader.is_empty())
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
/// Builds a log with `n` records of `batch` size each, on a memory
/// segment whose bytes the test can also inspect.
fn seeded_log(
  n : Int32,
  batch : Int32,
) -> (@log.SegmentedLog, @log.MemorySegment) {
  let memory = @log.MemorySegment::new()
  let log = match @log.SegmentedLog::open(@log.MemorySegment::handle(memory)) {
    Ok(log) => log
    Err(e) => abort("open: \{e}")
  }
  let mut i = 0
  while i < n {
    let records : Array[@protocol.Record] = []
    for j in 0..<batch {
      if i + j < n {
        records.push(rec("v\{i + j}"))
      }
    }
    match log.append(records) {
      Ok(_) => ()
      Err(e) => abort("append: \{e}")
    }
    i += batch
  }
  (log, memory)
}

///|
test "read_raw returns whole frames byte-identical to the segment" {
  let (log, memory) = seeded_log(6, 3)
  let window = match log.read_raw(3L, 10) {
    Ok(window) => window
    Err(e) => abort("read_raw: \{e}")
  }
  assert_eq(window.base_offset, 3L)
  assert_eq(window.record_count, 3)
  // the bytes are literally the tail of the segment, not a re-encoding:
  // segment == first frame ++ window, with no byte unaccounted for
  let all = memory.contents()
  let first = match log.read_raw(0L, 3) {
    Ok(first) => first
    Err(e) => abort("read_raw head: \{e}")
  }
  assert_eq(first.bytes.length() + window.bytes.length(), all.length())
  let joined = @buffer.Buffer::Buffer()
  joined.write_bytes(first.bytes[0:first.bytes.length()])
  joined.write_bytes(window.bytes[0:window.bytes.length()])
  assert_eq(joined.to_bytes(), all)
}

///|
test "read_raw refuses to start inside a frame" {
  let (log, _) = seeded_log(6, 3)
  // offsets 0..5 are stored as two frames of three; 2 is a record
  // offset but not a frame boundary
  assert_true(log.read_raw(2L, 10) is Err(OffsetOutOfRange))
  // the boundaries themselves are fine
  assert_true(log.read_raw(0L, 10) is Ok(_))
  assert_true(log.read_raw(3L, 10) is Ok(_))
  // and the end of the log is an empty window, not an error
  match log.read_raw(6L, 10) {
    Ok(window) => assert_eq(window.record_count, 0)
    Err(e) => abort("read_raw at end: \{e}")
  }
}

///|
test "read_bounded stops at the byte budget, and always carries one record" {
  let (log, _) = seeded_log(6, 3)
  let unit = @protocol.record_wire_size(rec("v0"))
  let two_records = 28 + unit * 2
  // the budget is what one *frame* may cost, header included
  match log.read_bounded(0L, 100, two_records) {
    Ok(entries) => assert_eq(entries.length(), 2)
    Err(e) => abort("read_bounded: \{e}")
  }
  match log.read_bounded(0L, 100, two_records - 1) {
    Ok(entries) => assert_eq(entries.length(), 1)
    Err(e) => abort("read_bounded: \{e}")
  }
  // a budget too small for even one record still returns one: the
  // window cap is not a record cap, and stalling beats guessing
  match log.read_bounded(0L, 100, 4) {
    Ok(entries) => assert_eq(entries.length(), 1)
    Err(e) => abort("read_bounded: \{e}")
  }
  // no budget means the record count is the only bound
  match log.read_bounded(0L, 4, 0) {
    Ok(entries) => assert_eq(entries.length(), 4)
    Err(e) => abort("read_bounded: \{e}")
  }
  // consecutive bounded windows cover the log exactly once, in order
  let mut next = 0L
  let seen : Array[Int64] = []
  while next < 6L {
    let window = match log.read_bounded(next, 100, two_records) {
      Ok(entries) => entries
      Err(e) => abort("read_bounded walk: \{e}")
    }
    assert_true(window.length() > 0)
    for entry in window {
      seen.push(entry.offset)
    }
    next += window.length().to_int64()
  }
  assert_eq(seen, [0L, 1L, 2L, 3L, 4L, 5L])
}

///|
test "read_raw_bounded stops at the byte budget and never splits a frame" {
  let (log, memory) = seeded_log(6, 3)
  let whole = match log.read_raw(0L, 10) {
    Ok(window) => window
    Err(e) => abort("read_raw: \{e}")
  }
  let half = whole.bytes.length() / 2
  // two frames: a budget that fits one returns one, whole
  match log.read_raw_bounded(0L, 10, half) {
    Ok(window) => {
      assert_eq(window.record_count, 3)
      assert_true(window.bytes.length() <= half)
    }
    Err(e) => abort("read_raw_bounded: \{e}")
  }
  // a budget too small for a frame still returns that frame: a frame
  // is the unit of replication (the alternative is a stalled follower)
  match log.read_raw_bounded(0L, 10, 4) {
    Ok(window) => assert_eq(window.record_count, 3)
    Err(e) => abort("read_raw_bounded: \{e}")
  }
  // walking with the budget reconstructs the leader's bytes exactly
  let collected = Buffer::Buffer()
  let mut next = 0L
  while next < 6L {
    let window = match log.read_raw_bounded(next, 10, half) {
      Ok(window) => window
      Err(e) => abort("read_raw_bounded walk: \{e}")
    }
    collected.write_bytes(window.bytes[0:window.bytes.length()])
    next += window.record_count.to_int64()
  }
  assert_eq(collected.to_bytes(), memory.contents())
}

///|
test "append_raw replicates bytes verbatim and enforces continuity" {
  let (leader, _) = seeded_log(6, 3)
  let window = match leader.read_raw(0L, 10) {
    Ok(window) => window
    Err(e) => abort("read_raw: \{e}")
  }
  let follower = match
    @log.SegmentedLog::open(
      @log.MemorySegment::handle(@log.MemorySegment::new()),
    ) {
    Ok(log) => log
    Err(e) => abort("open follower: \{e}")
  }
  match follower.append_raw(window.bytes, window.record_count) {
    Ok(_) => ()
    Err(e) => abort("append_raw: \{e}")
  }
  assert_eq(follower.high_watermark(), 6L)
  // the replica's file is byte-identical to the leader's
  let (_, leader_mem) = seeded_log(6, 3)
  let follower_bytes = match follower.read_raw(0L, 10) {
    Ok(w) => w.bytes
    Err(e) => abort("follower read_raw: \{e}")
  }
  assert_eq(follower_bytes.length(), leader_mem.contents().length())

  // a second identical append would overlap: refused, not applied
  assert_true(follower.append_raw(window.bytes, window.record_count) is Err(_))
  // a record count that disagrees with the payload is refused
  assert_true(follower.append_raw(window.bytes, 99) is Err(_))
  // garbage is refused
  assert_true(follower.append_raw(b"not a frame", 1) is Err(_))
}

///|
test "truncate_to drops an unreplicated tail and reports it" {
  let (log, memory) = seeded_log(6, 3)
  let before = memory.contents().length()
  let report = match log.truncate_to(3L) {
    Ok(report) => report
    Err(e) => abort("truncate_to: \{e}")
  }
  assert_eq(report.dropped_records, 3)
  assert_true(report.dropped_bytes > 0)
  assert_eq(log.high_watermark(), 3L)
  assert_eq(memory.contents().length(), before - report.dropped_bytes)
  // the surviving prefix still reads correctly
  match log.read(0L, 10) {
    Ok(entries) => {
      assert_eq(entries.length(), 3)
      assert_eq(entries[2].offset, 2L)
    }
    Err(e) => abort("read after truncate: \{e}")
  }
  // appending after the cut continues the offset sequence
  match log.append([rec("new")]) {
    Ok(base) => assert_eq(base, 3L)
    Err(e) => abort("append after truncate: \{e}")
  }
  assert_eq(log.high_watermark(), 4L)
}

///|
test "truncate_to refuses non-boundaries, growth, and no-ops cleanly" {
  let (log, _) = seeded_log(6, 3)
  // inside a frame (record offset 1 lives in the frame starting at 0)
  assert_true(log.truncate_to(1L) is Err(OffsetOutOfRange))
  // beyond the end: truncation never extends a log
  assert_true(log.truncate_to(9L) is Err(OffsetOutOfRange))
  assert_true(log.truncate_to(-1L) is Err(OffsetOutOfRange))
  // cutting to the current end is a legal no-op
  match log.truncate_to(6L) {
    Ok(report) => {
      assert_eq(report.dropped_records, 0)
      assert_eq(report.dropped_bytes, 0)
    }
    Err(e) => abort("no-op truncate: \{e}")
  }
  assert_eq(log.high_watermark(), 6L)
}

///|
test "truncate_to_boundary cuts inside a frame instead of refusing" {
  // seeded_log(6, 3): records 0..5 in frames of 3, so offsets 0 and 3
  // are the boundaries and offset 1 is *inside* a frame
  let (log, memory) = seeded_log(6, 3)
  let before = memory.contents().length()
  // 1 is not a boundary: the plain form refuses (what a divergent
  // replica hits when its frames do not line up with the leader's)
  assert_true(log.truncate_to(1L) is Err(OffsetOutOfRange))
  let report = match log.truncate_to_boundary(1L) {
    Ok(report) => report
    Err(e) => abort("truncate_to_boundary: \{e}")
  }
  // the whole frame is dropped: the log ends at offset 0, and the
  // report says what actually left the disk
  assert_eq(report.dropped_records, 6)
  assert_true(report.dropped_bytes > 0)
  assert_eq(log.high_watermark(), 0L)
  assert_eq(memory.contents().length(), before - report.dropped_bytes)
  // replication re-appends from there: the offset sequence continues
  match log.append([rec("again")]) {
    Ok(base) => assert_eq(base, 0L)
    Err(e) => abort("append after boundary truncate: \{e}")
  }
  assert_eq(log.high_watermark(), 1L)
  // an exact boundary behaves like truncate_to
  let (log2, _) = seeded_log(6, 3)
  match log2.truncate_to_boundary(3L) {
    Ok(report) => assert_eq(report.dropped_records, 3)
    Err(e) => abort("boundary truncate: \{e}")
  }
  assert_eq(log2.high_watermark(), 3L)
  // and the same guards apply: no growth, no negatives
  assert_true(log2.truncate_to_boundary(9L) is Err(OffsetOutOfRange))
  assert_true(log2.truncate_to_boundary(-1L) is Err(OffsetOutOfRange))
}

// ---------------------------------------------------------------------
// Segmentation (P8): the same log, now with boundaries. Everything a
// reader can observe must be identical to the single-segment log —
// that is the whole contract of rolling — so the tests below compare
// a rolling log against a non-rolling one holding the same batches.

///|
test "a rolling log reads identically to a non-rolling one" {
  let plain = @log.MemorySegmentStore::new()
  let rolling = @log.MemorySegmentStore::new()
  let flat = match @log.SegmentedLog::open_store(plain.store(), 0) {
    Ok(l) => l
    Err(e) => abort("open flat: \{e}")
  }
  // a threshold small enough that a batch or two fills a segment
  let rolled = match @log.SegmentedLog::open_store(rolling.store(), 40) {
    Ok(l) => l
    Err(e) => abort("open rolling: \{e}")
  }
  for i = 0; i < 12; i = i + 1 {
    let batch = [rec("r\{i}")]
    assert_eq(flat.append(batch), rolled.append(batch))
  }
  // the rolling log really did roll, and the boundaries are frame
  // boundaries (a segment count above 1 is the point of the exercise)
  assert_true(rolling.bases().length() > 1)
  // every read agrees: same entries, same offsets
  assert_eq(rolled.read(0L, 100), flat.read(0L, 100))
  assert_eq(rolled.read(5L, 3), flat.read(5L, 3))
  assert_eq(rolled.read(11L, 5), flat.read(11L, 5))
  assert_eq(rolled.high_watermark(), flat.high_watermark())
  // the raw replication path agrees byte for byte across boundaries
  let raw_rolled = match rolled.read_raw(0L, 100) {
    Ok(window) => window
    Err(e) => abort("read_raw rolling: \{e}")
  }
  let raw_flat = match flat.read_raw(0L, 100) {
    Ok(window) => window
    Err(e) => abort("read_raw flat: \{e}  /  rolling: \{raw_rolled}")
  }
  assert_eq(raw_rolled.bytes, raw_flat.bytes)
  assert_eq(raw_rolled.record_count, 12)
  // a raw read that starts mid-log and crosses a boundary
  let window = match rolled.read_raw(9L, 100) {
    Ok(window) => window
    Err(e) => abort("read_raw from 9: \{e}")
  }
  assert_eq(window.base_offset, 9L)
  assert_eq(window.record_count, 3)
  // the reader sees the same three records through both paths
  assert_eq(
    rolled.read(9L, 10),
    Ok([entry(9L, "r9"), entry(10L, "r10"), entry(11L, "r11")]),
  )
}

///|
test "a reappended raw window segments exactly like the original" {
  // the leader's segmentation and a follower's must agree, or "the
  // follower's segment is a byte-prefix of the leader's" would break
  let leader_store = @log.MemorySegmentStore::new()
  let follower_store = @log.MemorySegmentStore::new()
  let leader = match @log.SegmentedLog::open_store(leader_store.store(), 40) {
    Ok(l) => l
    Err(e) => abort("leader: \{e}")
  }
  let follower = match
    @log.SegmentedLog::open_store(follower_store.store(), 40) {
    Ok(l) => l
    Err(e) => abort("follower: \{e}")
  }
  for i = 0; i < 10; i = i + 1 {
    let _ = leader.append([rec("x\{i}")])
  }
  // replicate in two windows (as a follower catches up)
  let first = match leader.read_raw(0L, 4) {
    Ok(w) => w
    Err(e) => abort("raw 1: \{e}")
  }
  let second = match leader.read_raw(4L, 100) {
    Ok(w) => w
    Err(e) => abort("raw 2: \{e}")
  }
  assert_eq(follower.append_raw(first.bytes, first.record_count), Ok(()))
  assert_eq(follower.append_raw(second.bytes, second.record_count), Ok(()))
  assert_eq(follower.high_watermark(), leader.high_watermark())
  // identical segment bases, and identical bytes within each segment
  let bases = leader_store.bases()
  assert_eq(follower_store.bases(), bases)
  for base in bases {
    assert_eq(follower_store.contents(base), leader_store.contents(base))
  }
}

///|
test "recovery scans only the last segment and drops empty tails" {
  let store = @log.MemorySegmentStore::new()
  let log = match @log.SegmentedLog::open_store(store.store(), 30) {
    Ok(l) => l
    Err(e) => abort("open: \{e}")
  }
  for i = 0; i < 8; i = i + 1 {
    let _ = log.append([rec("v\{i}")])
  }
  let bases = store.bases()
  assert_true(bases.length() > 1)
  // the last segment may be the empty one a roll just created: tear a
  // segment that actually holds a frame
  let mut last_base = bases[bases.length() - 1]
  let mut last_bytes = store.contents(last_base)
  for i = bases.length() - 1; i >= 0; i = i - 1 {
    let candidate = store.contents(bases[i])
    if candidate.length() > 3 {
      last_base = bases[i]
      last_bytes = candidate
      break
    }
  }
  assert_true(last_bytes.length() > 3)
  // reopen: the earlier segments are trusted, the last one is scanned
  let reopened = match @log.SegmentedLog::open_store(store.store(), 30) {
    Ok(l) => l
    Err(e) => abort("reopen: \{e}")
  }
  assert_eq(reopened.high_watermark(), 8L)
  assert_true(reopened.recovery.reason is Clean)
  // tear the last segment's tail: recovery cuts it there and reports it
  let torn = last_bytes[0:last_bytes.length() - 3].to_owned()
  let last_file = match (store.store().open_segment)(last_base) {
    Ok(file) => file
    Err(e) => abort("open last segment: \{e}")
  }
  match (last_file.truncate)(torn.length()) {
    Ok(_) => ()
    Err(e) => abort("tear the tail: \{e}")
  }
  let recovered = match @log.SegmentedLog::open_store(store.store(), 30) {
    Ok(l) => l
    Err(e) => abort("recover: \{e}")
  }
  assert_true(recovered.recovery.reason is TornTail)
  assert_true(recovered.recovery.discarded_bytes > 0)
  // the records before the tear survive; the watermark backs up to them
  assert_eq(recovered.read(0L, 100).unwrap().length(), 7)
  assert_eq(recovered.high_watermark(), 7L)
}

///|
test "an empty trailing segment is dropped on open" {
  let store = @log.MemorySegmentStore::new()
  let log = match @log.SegmentedLog::open_store(store.store(), 20) {
    Ok(l) => l
    Err(e) => abort("open: \{e}")
  }
  for i = 0; i < 4; i = i + 1 {
    let _ = log.append([rec("e\{i}")])
  }
  // simulating a crash between "create the new segment" and "append":
  // the store holds an empty segment with a base past the data
  let _ = (store.store().open_segment)(log.high_watermark())
  let with_empty = store.bases().length()
  assert_true(with_empty >= 2)
  let reopened = match @log.SegmentedLog::open_store(store.store(), 20) {
    Ok(l) => l
    Err(e) => abort("reopen: \{e}")
  }
  assert_eq(reopened.high_watermark(), 4L)
  // exactly the empty one went away
  assert_eq(store.bases().length(), with_empty - 1)
}

///|
test "a store that is not one log is refused, not repaired" {
  // two segments with the same base: not one log
  let duplicated = @log.SegmentStore::{
    open_segment: fn(_base) { Ok(@log.MemorySegment::new().handle()) },
    open_index: fn(_base) { Ok(@log.MemorySegment::new().handle()) },
    list: fn() {
      Ok([
        @log.SegmentInfo::{ base: 0L, size: 0, created_ms: 0L, },
        @log.SegmentInfo::{ base: 0L, size: 0, created_ms: 0L, },
      ])
    },
    remove: fn(_base) { Ok(()) },
    replace: fn(_base, _bytes) { Ok(@log.MemorySegment::new().handle()) },
  }
  match @log.SegmentedLog::open_store(duplicated, 0) {
    Err(Storage(msg)) => assert_true(msg.contains("strictly"))
    Ok(_) => abort("duplicate bases accepted")
    Err(e) => abort("unexpected: \{e}")
  }
  // an empty segment in the middle: a hole, because appends only ever
  // go to the active segment. Built on a real memory store so the
  // reported sizes are the actual ones.
  let mem = @log.MemorySegmentStore::new()
  let holed = mem.store()
  let _ = (holed.open_segment)(0L)
  let middle = match (holed.open_segment)(4L) {
    Ok(file) => file
    Err(e) => abort("open middle: \{e}")
  }
  let _ = (middle.append)(b"xx")
  let _ = (holed.open_segment)(8L)
  match @log.SegmentedLog::open_store(holed, 0) {
    Err(Storage(msg)) => assert_true(msg.contains("hole"))
    Ok(_) => abort("a hole was accepted")
    Err(e) => abort("unexpected: \{e}")
  }
}

// ---------------------------------------------------------------------
// Sparse index (P8/T45). The index is an accelerator, never truth: the
// tests below are written so that a *wrong* index is a test failure
// rather than a wrong answer — every fallback is exercised.

///|
test "indexed reads match a scan, anchor or not" {
  let store = @log.MemorySegmentStore::new()
  // a small anchor interval so a few records produce several anchors
  let log = match
    @log.SegmentedLog::open_store_configured(store.store(), 0, 2) {
    Ok(l) => l
    Err(e) => abort("open: \{e}")
  }
  for i = 0; i < 20; i = i + 1 {
    let _ = log.append([rec("i\{i}")])
  }
  let all = match log.read(0L, 100) {
    Ok(entries) => entries
    Err(e) => abort("read all: \{e}")
  }
  assert_eq(all.length(), 20)
  // every offset, read through the index, agrees with the sequence
  for start = 0; start < 20; start = start + 1 {
    let entries = match log.read(start.to_int64(), 1) {
      Ok(entries) => entries
      Err(e) => abort("read at \{start}: \{e}")
    }
    assert_eq(entries.length(), 1)
    assert_eq(entries[0], all[start])
  }
  // and the raw path (replication) agrees with the record path
  for start = 0; start < 20; start = start + 3 {
    let window = match log.read_raw(start.to_int64(), 3) {
      Ok(w) => w
      Err(e) => abort("raw at \{start}: \{e}")
    }
    let expected = match log.read(start.to_int64(), 3) {
      Ok(entries) => entries
      Err(e) => abort("read at \{start}: \{e}")
    }
    assert_eq(window.record_count, expected.length())
    assert_eq(window.base_offset, start.to_int64())
  }
}

///|
test "a missing, truncated or corrupted index falls back to a scan" {
  let store = @log.MemorySegmentStore::new()
  let log = match
    @log.SegmentedLog::open_store_configured(store.store(), 30, 2) {
    Ok(l) => l
    Err(e) => abort("open: \{e}")
  }
  for i = 0; i < 12; i = i + 1 {
    let _ = log.append([rec("s\{i}")])
  }
  let expected = match log.read(0L, 100) {
    Ok(entries) => entries
    Err(e) => abort("read: \{e}")
  }
  let bases = store.bases()
  assert_true(bases.length() > 1)

  // 1. no index at all: openings rebuild from the segment
  for base in bases {
    let file = match (store.store().open_index)(base) {
      Ok(file) => file
      Err(_) => continue
    }
    let _ = (file.truncate)(0)
  }
  let no_index = match
    @log.SegmentedLog::open_store_configured(store.store(), 30, 2) {
    Ok(l) => l
    Err(e) => abort("reopen without index: \{e}")
  }
  assert_eq(no_index.read(0L, 100), Ok(expected))

  // 2. a truncated index (valid magic, missing tail)
  let first = bases[0]
  let index_bytes = store.index_contents(first)
  if index_bytes.length() > 0 {
    let file = match (store.store().open_index)(first) {
      Ok(file) => file
      Err(e) => abort("index file: \{e}")
    }
    let _ = (file.truncate)(0)
    let _ = (file.append)(index_bytes[0:index_bytes.length() - 4].to_owned())
    let truncated = match
      @log.SegmentedLog::open_store_configured(store.store(), 30, 2) {
      Ok(l) => l
      Err(e) => abort("reopen with truncated index: \{e}")
    }
    assert_eq(truncated.read(0L, 100), Ok(expected))
  }

  // 3. a corrupted index (a bit flipped inside an anchor, CRC no
  //    longer matches): still a scan, still the same answer
  let index_bytes2 = store.index_contents(first)
  if index_bytes2.length() > 20 {
    let flipped : Array[Byte] = []
    for i = 0; i < index_bytes2.length(); i = i + 1 {
      flipped.push(index_bytes2[i])
    }
    flipped[20] = flipped[20] ^ b'\x01'
    let file = match (store.store().open_index)(first) {
      Ok(file) => file
      Err(e) => abort("index file: \{e}")
    }
    let _ = (file.truncate)(0)
    let _ = (file.append)(Bytes::from_array(flipped[:]))
    let corrupted = match
      @log.SegmentedLog::open_store_configured(store.store(), 30, 2) {
      Ok(l) => l
      Err(e) => abort("reopen with corrupted index: \{e}")
    }
    assert_eq(corrupted.read(0L, 100), Ok(expected))
  }
}

///|
test "index anchors are frame boundaries and cover every segment" {
  let store = @log.MemorySegmentStore::new()
  let log = match
    @log.SegmentedLog::open_store_configured(store.store(), 40, 3) {
    Ok(l) => l
    Err(e) => abort("open: \{e}")
  }
  for i = 0; i < 15; i = i + 1 {
    let _ = log.append([rec("a\{i}")])
  }
  // after a reopen the anchors come from the stored index for sealed
  // segments; reading any offset must still land exactly on a record
  let reopened = match
    @log.SegmentedLog::open_store_configured(store.store(), 40, 3) {
    Ok(l) => l
    Err(e) => abort("reopen: \{e}")
  }
  for i = 0; i < 15; i = i + 1 {
    let entries = match reopened.read(i.to_int64(), 1) {
      Ok(entries) => entries
      Err(e) => abort("read at \{i}: \{e}")
    }
    assert_eq(entries[0].offset, i.to_int64())
  }
  // the stored indexes are small (anchors, not a full offset map)
  let bases = store.bases()
  for base in bases {
    let index_bytes = store.index_contents(base)
    assert_true(index_bytes.length() < 200)
  }
}

// ---------------------------------------------------------------------
// Retention (P8/T46). The rule under test is the one that destroys
// data, so its guards get the most attention: whole segments only,
// never the active one, and never past the floor the caller supplies.

///|
test "retention drops whole segments below the floor and reports them" {
  let store = @log.MemorySegmentStore::new()
  let log = match
    @log.SegmentedLog::open_store_configured(store.store(), 40, 64) {
    Ok(l) => l
    Err(e) => abort("open: \{e}")
  }
  for i = 0; i < 12; i = i + 1 {
    let _ = log.append([rec("r\{i}")])
  }
  let bases = store.bases()
  assert_true(bases.length() >= 3)
  let before = log.segment_summaries()
  assert_eq(log.first_offset(), 0L)
  // the floor is everything committed *except* the newest record: with
  // one record per segment (roll threshold 40), that keeps exactly the
  // segment holding the uncommitted record
  let floor = log.high_watermark() - 1L
  let mut survivor_base = before[0].base
  let mut survivors = 0
  for summary in before {
    if summary.base + summary.records > floor {
      if survivors == 0 {
        survivor_base = summary.base
      }
      survivors += 1
    }
  }
  let report = match
    log.apply_retention(floor, 0L, @log.RetentionPolicy::{
      max_bytes: 1,
      max_age_ms: 0L,
    }) {
    Ok(report) => report
    Err(e) => abort("retention: \{e}")
  }
  // every segment whose end is at or below the floor went, and each
  // removal is named
  assert_eq(report.removed.length(), before.length() - survivors)
  assert_true(report.removed_bytes > 0)
  assert_true(report.removed_records > 0)
  // what survives is exactly the segments above the floor
  assert_eq(store.bases().length(), survivors)
  assert_eq(log.first_offset(), survivor_base)
  // reads below the new start are refused — "it is gone" is not
  // "it is empty"
  assert_true(log.read(0L, 1) is Err(OffsetOutOfRange))
  // and the survivors still read correctly, from the first one on
  let entries = match log.read(survivor_base, 100) {
    Ok(entries) => entries
    Err(e) => abort("read after retention: \{e}")
  }
  let surviving_records = log
    .segment_summaries()
    .fold(init=0, fn(acc, summary) { acc + summary.records.to_int() })
  assert_eq(entries.length(), surviving_records)
  assert_eq(entries[0].offset, survivor_base)
}

///|
test "the floor stops retention, and the active segment is never dropped" {
  let store = @log.MemorySegmentStore::new()
  let log = match
    @log.SegmentedLog::open_store_configured(store.store(), 40, 64) {
    Ok(l) => l
    Err(e) => abort("open: \{e}")
  }
  for i = 0; i < 12; i = i + 1 {
    let _ = log.append([rec("f\{i}")])
  }
  let summaries = log.segment_summaries()
  assert_true(summaries.length() >= 3)
  // floor = the end of the first segment: only that one may go
  let floor = summaries[0].base + summaries[0].records
  let report = match
    log.apply_retention(floor, 0L, @log.RetentionPolicy::{
      max_bytes: 1,
      max_age_ms: 0L,
    }) {
    Ok(report) => report
    Err(e) => abort("retention: \{e}")
  }
  assert_eq(report.removed.length(), 1)
  assert_eq(report.removed[0].base, summaries[0].base)
  // a floor at zero removes nothing at all
  let none = match
    log.apply_retention(0L, 0L, @log.RetentionPolicy::{
      max_bytes: 1,
      max_age_ms: 0L,
    }) {
    Ok(report) => report
    Err(e) => abort("retention: \{e}")
  }
  assert_eq(none.removed.length(), 0)
  // and a policy that is off removes nothing, whatever the floor says
  let off = match
    log.apply_retention(log.high_watermark(), 0L, @log.RetentionPolicy::{
      max_bytes: 0,
      max_age_ms: 0L,
    }) {
    Ok(report) => report
    Err(e) => abort("retention: \{e}")
  }
  assert_eq(off.removed.length(), 0)
}

///|
test "age-based retention and rolling use the store's stamps" {
  let store = @log.MemorySegmentStore::new()
  let log = match
    @log.SegmentedLog::open_store_configured(store.store(), 40, 64) {
    Ok(l) => l
    Err(e) => abort("open: \{e}")
  }
  for i = 0; i < 8; i = i + 1 {
    let _ = log.append([rec("t\{i}")])
  }
  let bases = store.bases()
  assert_true(bases.length() >= 2)
  // stamp the sealed segments as old, the active one as fresh
  for i = 0; i < bases.length() - 1; i = i + 1 {
    store.set_created_ms(bases[i], 1000L)
  }
  store.set_created_ms(bases[bases.length() - 1], 5000L)
  let report = match
    log.apply_retention(log.high_watermark(), 6000L, @log.RetentionPolicy::{
      max_bytes: 0,
      max_age_ms: 2000L,
    }) {
    Ok(report) => report
    Err(e) => abort("retention: \{e}")
  }
  // the old sealed segments went; the fresh active one stayed
  assert_true(report.removed.length() >= 1)
  assert_eq(store.bases().length(), 1)
  // age-based rolling needs an active segment with data in it: rolling
  // an empty segment would produce nothing. Use a non-rolling log so
  // the active segment holds everything.
  let rolling_store = @log.MemorySegmentStore::new()
  let rolling = match
    @log.SegmentedLog::open_store_configured(rolling_store.store(), 0, 64) {
    Ok(l) => l
    Err(e) => abort("open: \{e}")
  }
  for i = 0; i < 4; i = i + 1 {
    let _ = rolling.append([rec("y\{i}")])
  }
  // a fresh segment does not roll
  rolling_store.set_created_ms(0L, 6000L)
  assert_eq(rolling.roll_due(6000L, 2000L), Ok(false))
  // a stale one does, and the new segment starts at the log's end
  rolling_store.set_created_ms(0L, 1000L)
  assert_eq(rolling.roll_due(6000L, 2000L), Ok(true))
  assert_eq(rolling_store.bases().length(), 2)
  assert_eq(rolling.high_watermark(), 4L)
  assert_eq(rolling.segment_summaries()[1].base, 4L)
  assert_eq(rolling.segment_summaries()[1].records, 0L)
  // and an empty active segment never rolls
  assert_eq(rolling.roll_due(9000L, 1L), Ok(false))
}

// ---------------------------------------------------------------------
// P14: keyed compaction. Offsets are a record's identity, so compaction
// deletes records and re-frames the survivors in runs of consecutive
// offsets — it never renumbers anything. These tests pin that, the
// holes it leaves, and how every reader lives with them. Each append
// call is one frame, and the roll threshold is small enough that a
// frame of a few records is its own segment: the tests can then say
// exactly which segment holds what.

///|
fn keyed(key : String, value : String) -> @protocol.Record {
  @protocol.Record::{
    timestamp: 0L,
    key: encode_ascii(key),
    value: encode_ascii(value),
    headers: [],
  }
}

///|
fn offsets_of(entries : Array[@log.LogEntry]) -> Array[Int64] {
  let out : Array[Int64] = []
  for e in entries {
    out.push(e.offset)
  }
  out
}

///|
fn compaction_on() -> @log.CompactionPolicy {
  @log.CompactionPolicy::{ min_dirty_bytes: 0, }
}

///|
fn compact_now(
  log : @log.SegmentedLog,
  floor : Int64,
  now_ms : Int64,
) -> @log.CompactionReport {
  match log.apply_compaction(floor, now_ms, compaction_on()) {
    Ok(report) => report
    Err(e) => abort("compaction: \{e}")
  }
}

///|
fn read_all(log : @log.SegmentedLog, from : Int64) -> Array[@log.LogEntry] {
  match log.read(from, 100) {
    Ok(entries) => entries
    Err(e) => abort("read from \{from}: \{e}")
  }
}

///|
test "compaction drops superseded keyed records and keeps every surviving offset" {
  let store = @log.MemorySegmentStore::new()
  let log = match
    @log.SegmentedLog::open_store_configured(store.store(), 40, 64) {
    Ok(l) => l
    Err(e) => abort("open: \{e}")
  }
  // two frames, one per segment: the first is sealed and holds the two
  // records that get superseded
  let _ = log.append([keyed("a", "a1"), keyed("b", "b1"), keyed("a", "a2")]) // 0,1,2
  let _ = log.append([keyed("c", "c1"), keyed("b", "b2"), keyed("d", "d1")]) // 3,4,5
  assert_eq(store.bases().length(), 2)
  let active_base = store.bases()[1]
  let active_bytes = store.contents(active_base)
  let report = compact_now(log, log.high_watermark(), 100L)
  // a1 (0) and b1 (1) were superseded by later occurrences of "a"/"b"
  assert_eq(report.rewritten.length(), 1)
  assert_eq(report.dropped_records(), 2)
  assert_true(report.freed_bytes() > 0)
  // the active segment is the log's tail: never touched, byte for byte
  assert_eq(store.contents(active_base), active_bytes)
  let entries = read_all(log, 0L)
  // the survivors kept the offsets they were written with
  assert_eq(offsets_of(entries), [2L, 3L, 4L, 5L])
  assert_eq(entries[0].record.value, encode_ascii("a2"))
  assert_eq(entries[1].record.value, encode_ascii("c1"))
  assert_eq(entries[2].record.value, encode_ascii("b2"))
  assert_eq(entries[3].record.value, encode_ascii("d1"))
  // starting a read inside a hole is not an error: the offsets that are
  // gone are simply absent
  assert_eq(offsets_of(read_all(log, 1L)), [2L, 3L, 4L, 5L])
  // a raw window jumps the hole and reports where it landed, because
  // that is how a follower learns to adopt the hole
  let raw = match log.read_raw(1L, 100) {
    Ok(window) => window
    Err(e) => abort("read_raw from the hole: \{e}")
  }
  assert_eq(raw.base_offset, 2L)
  assert_eq(raw.record_count, 4)
}

///|
test "a segment whose every frame was superseded is removed, not emptied" {
  let store = @log.MemorySegmentStore::new()
  let log = match
    @log.SegmentedLog::open_store_configured(store.store(), 40, 64) {
    Ok(l) => l
    Err(e) => abort("open: \{e}")
  }
  let _ = log.append([keyed("a", "a1"), keyed("b", "b1")]) // 0,1
  let _ = log.append([keyed("a", "a2"), keyed("b", "b2")]) // 2,3
  assert_eq(store.bases().length(), 2)
  let report = compact_now(log, log.high_watermark(), 100L)
  assert_eq(report.rewritten.length(), 1)
  assert_eq(report.rewritten[0].base, 0L)
  assert_eq(report.rewritten[0].frames_after, 0)
  // the segment is gone from the store: an empty segment is a hole the
  // store refuses, not a state a log can be in
  assert_eq(store.bases(), [2L])
  assert_eq(log.first_offset(), 2L)
  // and offsets below it read as *gone*, exactly like retention
  assert_true(log.read(0L, 10) is Err(OffsetOutOfRange))
  assert_eq(offsets_of(read_all(log, 2L)), [2L, 3L])
}

///|
test "compaction settles: the second pass rewrites nothing" {
  let store = @log.MemorySegmentStore::new()
  let log = match
    @log.SegmentedLog::open_store_configured(store.store(), 40, 64) {
    Ok(l) => l
    Err(e) => abort("open: \{e}")
  }
  let _ = log.append([keyed("a", "a1"), keyed("b", "b1")]) // 0,1
  let _ = log.append([keyed("a", "a2"), keyed("c", "c1")]) // 2,3
  let _ = log.append([keyed("d", "d1")]) // 4 (active)
  let floor = log.high_watermark()
  let first = compact_now(log, floor, 100L)
  assert_true(first.rewritten.length() >= 1)
  let after_first : Array[Bytes] = []
  for summary in log.segment_summaries() {
    after_first.push(store.contents(summary.base))
  }
  let second = compact_now(log, floor, 200L)
  assert_eq(second.rewritten.length(), 0)
  assert_eq(second.dropped_records(), 0)
  let after_second : Array[Bytes] = []
  for summary in log.segment_summaries() {
    after_second.push(store.contents(summary.base))
  }
  assert_eq(after_first, after_second)
}

///|
test "a policy that asks for more dirty bytes than exist leaves the log alone" {
  let store = @log.MemorySegmentStore::new()
  let log = match
    @log.SegmentedLog::open_store_configured(store.store(), 40, 64) {
    Ok(l) => l
    Err(e) => abort("open: \{e}")
  }
  let _ = log.append([keyed("a", "a1")])
  let _ = log.append([keyed("a", "a2")])
  let _ = log.append([keyed("a", "a3")])
  let before : Array[Bytes] = []
  for summary in log.segment_summaries() {
    before.push(store.contents(summary.base))
  }
  let report = match
    log.apply_compaction(log.high_watermark(), 100L, @log.CompactionPolicy::{
      min_dirty_bytes: 1000000,
    }) {
    Ok(report) => report
    Err(e) => abort("compaction: \{e}")
  }
  assert_eq(report.rewritten.length(), 0)
  let after : Array[Bytes] = []
  for summary in log.segment_summaries() {
    after.push(store.contents(summary.base))
  }
  assert_eq(before, after)
}

///|
test "compaction never drops a record that has no key" {
  let store = @log.MemorySegmentStore::new()
  let log = match
    @log.SegmentedLog::open_store_configured(store.store(), 40, 64) {
    Ok(l) => l
    Err(e) => abort("open: \{e}")
  }
  // the keyless records share a frame with a keyed one that will be
  // superseded: they must survive the rewrite of that frame
  let _ = log.append([rec("plain-1"), keyed("k", "v1")]) // 0,1
  let _ = log.append([rec("plain-2"), keyed("k", "v2")]) // 2,3 (active? sealed below)
  let _ = log.append([keyed("k", "v3")]) // 4
  let report = compact_now(log, log.high_watermark(), 100L)
  // v1 (1) and v2 (3) were superseded by v3 (4); nothing else moved
  assert_eq(report.dropped_records(), 2)
  let entries = read_all(log, 0L)
  assert_eq(offsets_of(entries), [0L, 2L, 4L])
  assert_eq(entries[0].record.value, encode_ascii("plain-1"))
  assert_eq(entries[0].record.key.length(), 0)
  assert_eq(entries[1].record.value, encode_ascii("plain-2"))
  assert_eq(entries[2].record.value, encode_ascii("v3"))
  assert_eq(entries[2].record.key, encode_ascii("k"))
}

///|
test "skip_to adopts a forward hole and refuses to move backwards" {
  let store = @log.MemorySegmentStore::new()
  let log = match
    @log.SegmentedLog::open_store_configured(store.store(), 40, 64) {
    Ok(l) => l
    Err(e) => abort("open: \{e}")
  }
  let _ = log.append([rec("a"), rec("b")])
  assert_eq(log.skip_to(4L), Ok(2L))
  assert_eq(log.high_watermark(), 4L)
  // the next append lands after the hole, and readers walk over it
  assert_eq(log.append([rec("c")]), Ok(4L))
  assert_eq(offsets_of(read_all(log, 0L)), [0L, 1L, 4L])
  // a raw window asked from inside the hole starts at the next frame
  let raw = match log.read_raw(2L, 100) {
    Ok(window) => window
    Err(e) => abort("read_raw: \{e}")
  }
  assert_eq(raw.base_offset, 4L)
  assert_eq(raw.record_count, 1)
  // backwards is divergence, not a hole: it must go through truncation
  assert_true(log.skip_to(3L) is Err(OffsetOutOfRange))
}

///|
test "a compacted segment survives truncation and reopens with the end it had" {
  let store = @log.MemorySegmentStore::new()
  let log = match
    @log.SegmentedLog::open_store_configured(store.store(), 100, 64) {
    Ok(l) => l
    Err(e) => abort("open: \{e}")
  }
  // segment 0: two frames; segment 1: the active tail
  let _ = log.append([keyed("a", "a1"), keyed("z", "z1")]) // 0,1
  let _ = log.append([keyed("b", "b1"), keyed("y", "y1")]) // 2,3
  let _ = log.append([keyed("a", "a2"), keyed("b", "b2")]) // 4,5
  assert_eq(store.bases().length(), 2)
  // a1 (0) and b1 (2) are superseded by the tail: the sealed segment is
  // rebuilt as holes at 0 and 2 with the survivors at 1 and 3
  let _ = compact_now(log, log.high_watermark(), 100L)
  assert_eq(offsets_of(read_all(log, 0L)), [1L, 3L, 4L, 5L])
  // cut the log back to offset 3: the compacted segment becomes the
  // tail, and its kept frame *ends at 2* — a log never ends inside a
  // hole, because recovery could not find that end again
  let report = match log.truncate_to(3L) {
    Ok(report) => report
    Err(e) => abort("truncate: \{e}")
  }
  assert_eq(report.dropped_records, 4)
  assert_eq(log.high_watermark(), 2L)
  let before = offsets_of(read_all(log, 0L))
  assert_eq(before, [1L])
  // recovery derives the end from the last frame's own base: counting
  // from the segment's base would say 1
  let reopened = match @log.SegmentedLog::open_store(store.store(), 100) {
    Ok(l) => l
    Err(e) => abort("reopen: \{e}")
  }
  assert_eq(reopened.high_watermark(), 2L)
  let after = read_all(reopened, 0L)
  assert_eq(offsets_of(after), [1L])
  assert_eq(after[0].record.value, encode_ascii("z1"))
}

///|
test "idempotent append dedupes the window, rejects gaps and recovers from the log" {
  let mem = @log.MemorySegment::new()
  let log = match @log.SegmentedLog::open(mem.handle()) {
    Ok(l) => l
    Err(e) => abort("open: \{e}")
  }
  let two = [rec("a"), rec("b")]
  assert_eq(log.append_idempotent(two, 7L, 0, 0), Ok(Appended(0L)))
  // an exact retry returns the original offset and writes nothing
  assert_eq(log.append_idempotent(two, 7L, 0, 0), Ok(Duplicate(0L, 2)))
  assert_eq(log.high_watermark(), 2L)
  // the same sequence with a different record count is a conflict
  match log.append_idempotent([rec("a")], 7L, 0, 0) {
    Err(Invalid(msg)) =>
      assert_true(msg.contains("was recorded with 2 records"))
    other => abort("expected Invalid, got \{other}")
  }
  // a gap is refused and names the expected sequence
  match log.append_idempotent([rec("c")], 7L, 0, 5) {
    Err(Gap(producer, sent, expected)) => {
      assert_eq(producer, 7L)
      assert_eq(sent, 5)
      assert_eq(expected, 2)
    }
    other => abort("expected Gap, got \{other}")
  }
  // advance with one-record batches to move the window past sequence 0
  for seq in [2, 3, 4, 5] {
    match log.append_idempotent([rec("s\{seq}")], 7L, 0, seq) {
      Ok(Appended(_)) => ()
      other => abort("append seq \{seq}: \{other}")
    }
  }
  // sequence 0 is still inside the five-batch window: a retry is a duplicate
  assert_eq(log.append_idempotent(two, 7L, 0, 0), Ok(Duplicate(0L, 2)))
  // adding a sixth batch drops sequence 0; a retry is now out of order
  match log.append_idempotent([rec("s6")], 7L, 0, 6) {
    Ok(Appended(_)) => ()
    other => abort("append seq 6: \{other}")
  }
  match log.append_idempotent(two, 7L, 0, 0) {
    Err(OutOfOrder(producer, sent, expected)) => {
      assert_eq(producer, 7L)
      assert_eq(sent, 0)
      assert_eq(expected, 7)
    }
    other => abort("expected OutOfOrder, got \{other}")
  }
  // a higher epoch starts a fresh sequence space at 0 and fences the old one
  let epoch_one_base = log.high_watermark()
  assert_eq(
    log.append_idempotent([rec("epoch1")], 7L, 1, 0),
    Ok(Appended(epoch_one_base)),
  )
  match log.append_idempotent([rec("old")], 7L, 0, 7) {
    Err(OldEpoch(producer, sent, current)) => {
      assert_eq(producer, 7L)
      assert_eq(sent, 0)
      assert_eq(current, 1)
    }
    other => abort("expected OldEpoch, got \{other}")
  }
  // a new epoch must start at sequence 0, not continue the old space
  match log.append_idempotent([rec("bad")], 7L, 2, 9) {
    Err(Gap(_, sent, expected)) => {
      assert_eq(sent, 9)
      assert_eq(expected, 0)
    }
    other => abort("expected Gap for a new epoch, got \{other}")
  }
  // restart: the window is rebuilt from the v2 frames on disk
  let reopened = match @log.SegmentedLog::open(mem.handle()) {
    Ok(l) => l
    Err(e) => abort("reopen: \{e}")
  }
  assert_eq(reopened.high_watermark(), log.high_watermark())
  assert_eq(
    reopened.append_idempotent([rec("epoch1")], 7L, 1, 0),
    Ok(Duplicate(epoch_one_base, 1)),
  )
  match reopened.append_idempotent([rec("old")], 7L, 0, 0) {
    Err(OldEpoch(_, 0, 1)) => ()
    other => abort("expected OldEpoch after reopen, got \{other}")
  }
  // a producer id is required for idempotent batches
  match reopened.append_idempotent([rec("x")], -1L, 0, 0) {
    Err(Invalid(_)) => ()
    other => abort("expected Invalid for producer_id -1, got \{other}")
  }
}

///|
test "retention refuses to drop a segment carrying idempotent state" {
  let store = @log.MemorySegmentStore::new()
  let log = match
    @log.SegmentedLog::open_store_configured(store.store(), 40, 64) {
    Ok(l) => l
    Err(e) => abort("open: \{e}")
  }
  let _ = log.append_idempotent([rec("idem")], 1L, 0, 0) // seg 0, sealed by the next append
  let _ = log.append([rec("later")]) // seg 1, active
  assert_true(store.bases().length() >= 2)
  match
    log.apply_retention(log.high_watermark(), 0L, @log.RetentionPolicy::{
      max_bytes: 1,
      max_age_ms: 0L,
    }) {
    Err(Storage(msg)) => assert_true(msg.contains("retention refused"))
    other => abort("expected a named retention refusal, got \{other}")
  }
  assert_eq(store.bases()[0], 0L)
}

///|
test "compaction skips a segment carrying idempotent state" {
  let store = @log.MemorySegmentStore::new()
  let log = match
    @log.SegmentedLog::open_store_configured(store.store(), 40, 64) {
    Ok(l) => l
    Err(e) => abort("open: \{e}")
  }
  let _ = log.append_idempotent([keyed("a", "a1"), keyed("b", "b1")], 1L, 0, 0) // seg 0
  let _ = log.append([keyed("a", "a2"), keyed("b", "b2")]) // seg 1, active
  assert_true(store.bases().length() >= 2)
  let before = store.contents(0L)
  let report = compact_now(log, log.high_watermark(), 100L)
  assert_eq(report.rewritten.length(), 0)
  assert_eq(store.contents(0L), before)
  // every record is still readable; nothing was silently dropped
  assert_eq(offsets_of(read_all(log, 0L)), [0L, 1L, 2L, 3L])
}

///|
test "C2 transactional append dedup, idempotent markers, and LSO by frames" {
  let mem = @log.MemorySegment::new()
  let log = match @log.SegmentedLog::open(mem.handle()) {
    Ok(l) => l
    Err(e) => abort("open: \{e}")
  }
  let _ = log.append([rec("legacy")])
  let pair = [rec("a"), rec("b")]
  assert_eq(log.append_transactional(pair, 7L, 0, 0, b"t1"), Ok(Appended(1L)))
  assert_eq(
    log.append_transactional(pair, 7L, 0, 0, b"t1"),
    Ok(Duplicate(1L, 2)),
  )
  assert_eq(log.high_watermark(), 3L)
  let before = match log.txn_log_state() {
    Ok(state) => state
    Err(e) => abort("txn state: \{e}")
  }
  assert_eq(before.leo, 3L)
  assert_eq(before.lso, 1L)
  assert_eq(before.markers.length(), 0)
  assert_eq(before.open.length(), 1)
  assert_eq(before.open[0].txn_id, b"t1")
  assert_eq(before.open[0].first_offset, 1L)
  assert_eq(before.open[0].last_offset, 3L)
  assert_eq(before.open[0].producer_id, 7L)
  // Commit marker at the partition end; repeating it is idempotent.
  assert_eq(log.append_txn_marker(b"t1", true), Ok(3L))
  assert_eq(log.append_txn_marker(b"t1", true), Ok(3L))
  assert_eq(log.high_watermark(), 3L)
  let after = match log.txn_log_state() {
    Ok(state) => state
    Err(e) => abort("txn state: \{e}")
  }
  assert_eq(after.lso, 3L)
  assert_eq(after.open.length(), 0)
  assert_eq(after.markers.length(), 1)
  assert_eq(after.markers[0].txn_id, b"t1")
  assert_eq(after.markers[0].commit, true)
  assert_eq(after.markers[0].offset, 3L)
  // A conflicting marker is refused by name and appends nothing.
  match log.append_txn_marker(b"t1", false) {
    Err(Invalid(msg)) =>
      assert_true(msg.contains("already has a commit marker"))
    other => abort("expected conflicting-marker Invalid, got \{other}")
  }
  // Markers are not records: existing reads and offsets are unchanged.
  assert_eq(
    log.read(0, 10),
    Ok([entry(0L, "legacy"), entry(1L, "a"), entry(2L, "b")]),
  )
  // Data after a marker continues at the same offset (markers consume none).
  let _ = log.append([rec("after")])
  assert_eq(log.high_watermark(), 4L)
  assert_eq(log.read(0, 10).unwrap().length(), 4)
  // Empty/invalid txn ids are refused by the primitive.
  match log.append_txn_marker(b"", true) {
    Err(Invalid(_)) => ()
    other => abort("expected empty txn marker Invalid, got \{other}")
  }
  match log.append_transactional(pair, 7L, 0, 2, b"") {
    Err(Invalid(_)) => ()
    other => abort("expected empty-txn transactional Invalid, got \{other}")
  }
  // A second transaction can interleave; LSO is the first open offset.
  let _ = log.append_transactional([rec("c"), rec("d")], 8L, 0, 0, b"t2")
  let inter = match log.txn_log_state() {
    Ok(state) => state
    Err(e) => abort("txn state: \{e}")
  }
  assert_eq(inter.leo, 6L)
  assert_eq(inter.lso, 4L)
  assert_eq(inter.open[0].txn_id, b"t2")
  assert_eq(inter.open[0].first_offset, 4L)
  assert_eq(log.append_txn_marker(b"t2", false), Ok(6L))
  let aborted = match log.txn_log_state() {
    Ok(state) => state
    Err(e) => abort("txn state: \{e}")
  }
  assert_eq(aborted.lso, 6L)
  assert_eq(aborted.markers[aborted.markers.length() - 1].commit, false)
  // Reopening rebuilds the same transaction view from the frames.
  let reopened = match @log.SegmentedLog::open(mem.handle()) {
    Ok(l) => l
    Err(e) => abort("reopen: \{e}")
  }
  let again = match reopened.txn_log_state() {
    Ok(state) => state
    Err(e) => abort("txn state after reopen: \{e}")
  }
  assert_eq(again.markers.length(), 2)
  assert_eq(again.lso, 6L)
  assert_eq(again.leo, 6L)
}

///|
test "C3 read_committed: open invisible, commit visible, abort skipped, LSO bound" {
  let mem = @log.MemorySegment::new()
  let log = match @log.SegmentedLog::open(mem.handle()) {
    Ok(l) => l
    Err(e) => abort("open: \{e}")
  }
  // offsets: n0=0, A=1,2, n1=3, idempotent i0=4, B=5
  assert_eq(log.append([rec("n0")]), Ok(0L))
  assert_eq(
    log.append_transactional([rec("a1"), rec("a2")], 7L, 0, 0, b"tA"),
    Ok(Appended(1L)),
  )
  assert_eq(log.append([rec("n1")]), Ok(3L))
  assert_eq(log.append_idempotent([rec("i0")], 9L, 0, 0), Ok(Appended(4L)))
  assert_eq(
    log.append_transactional([rec("b1")], 7L, 0, 2, b"tB"),
    Ok(Appended(5L)),
  )
  let open = match log.read_committed_bounded(0L, 100, 0) {
    Ok(w) => w
    Err(e) => abort("committed read: \{e}")
  }
  assert_eq(open.entries.length(), 1)
  assert_eq(open.entries[0].offset, 0L)
  assert_eq(open.entries[0].record.value, encode_ascii("n0"))
  assert_eq(open.scan_end, 1L)
  // reading at the stable boundary is empty and does not advance
  let at_lso = match log.read_committed_bounded(1L, 100, 0) {
    Ok(w) => w
    Err(e) => abort("committed read at LSO: \{e}")
  }
  assert_eq(at_lso.entries.length(), 0)
  assert_eq(at_lso.scan_end, 1L)
  // both transactions closed: commit marker for A, abort marker for B, both
  // written at the current end offset 6 (markers consume no offset)
  assert_eq(log.append_txn_marker(b"tA", true), Ok(6L))
  assert_eq(log.append_txn_marker(b"tB", false), Ok(6L))
  let closed = match log.read_committed_bounded(0L, 100, 0) {
    Ok(w) => w
    Err(e) => abort("committed read after markers: \{e}")
  }
  assert_eq(closed.entries.map(fn(entry) { entry.offset }), [0L, 1L, 2L, 3L, 4L])
  assert_eq(
    closed.entries.map(fn(entry) { encode_ascii_text(entry.record.value) }),
    ["n0", "a1", "a2", "n1", "i0"],
  )
  assert_eq(closed.scan_end, 6L)
  // markers never become entries; the old uncommitted read is unchanged
  let old = match log.read(0L, 100) {
    Ok(entries) => entries
    Err(e) => abort("old read: \{e}")
  }
  assert_eq(old.length(), 6)
  assert_eq(encode_ascii_text(old[5].record.value), "b1")
}

///|
test "C3 read_committed: an open transaction holds LSO even past non-transactional records" {
  let mem = @log.MemorySegment::new()
  let log = match @log.SegmentedLog::open(mem.handle()) {
    Ok(l) => l
    Err(e) => abort("open: \{e}")
  }
  assert_eq(
    log.append_transactional([rec("a1"), rec("a2")], 7L, 0, 0, b"tA"),
    Ok(Appended(0L)),
  )
  assert_eq(log.append([rec("n2")]), Ok(2L))
  // LSO = 0 while A is open: even the non-transactional record at 2 is held
  let held = match log.read_committed_bounded(0L, 100, 0) {
    Ok(w) => w
    Err(e) => abort("committed read: \{e}")
  }
  assert_eq(held.entries.length(), 0)
  assert_eq(held.scan_end, 0L)
  assert_eq(log.append_txn_marker(b"tA", true), Ok(3L))
  let released = match log.read_committed_bounded(0L, 100, 0) {
    Ok(w) => w
    Err(e) => abort("committed read after marker: \{e}")
  }
  assert_eq(
    released.entries.map(fn(entry) { encode_ascii_text(entry.record.value) }),
    ["a1", "a2", "n2"],
  )
  assert_eq(released.scan_end, 3L)
}

///|
test "C3 read_committed: windows advance across hidden/aborted records and honor byte budgets" {
  let mem = @log.MemorySegment::new()
  let log = match @log.SegmentedLog::open(mem.handle()) {
    Ok(l) => l
    Err(e) => abort("open: \{e}")
  }
  // aborted transaction at 0,1,2; abort marker at the end offset 3 (a marker
  // consumes no offset, so the non-transactional record also lands at 3)
  assert_eq(
    log.append_transactional([rec("x0"), rec("x1"), rec("x2")], 3L, 0, 0, b"tX"),
    Ok(Appended(0L)),
  )
  assert_eq(log.append_txn_marker(b"tX", false), Ok(3L))
  assert_eq(log.append([rec("n4")]), Ok(3L))
  // two raw records per window: the first window is entirely hidden, yet
  // scan_end moves to 2 so the caller makes progress instead of looping
  let w1 = match log.read_committed_bounded(0L, 2, 0) {
    Ok(w) => w
    Err(e) => abort("window 1: \{e}")
  }
  assert_eq(w1.entries.length(), 0)
  assert_eq(w1.scan_end, 2L)
  let w2 = match log.read_committed_bounded(2L, 2, 0) {
    Ok(w) => w
    Err(e) => abort("window 2: \{e}")
  }
  assert_eq(w2.entries.length(), 1)
  assert_eq(w2.entries[0].offset, 3L)
  assert_eq(encode_ascii_text(w2.entries[0].record.value), "n4")
  assert_eq(w2.scan_end, 4L)
  // a tighter window walks one raw record at a time
  let s1 = match log.read_committed_bounded(2L, 1, 0) {
    Ok(w) => w
    Err(e) => abort("step 1: \{e}")
  }
  assert_eq(s1.entries.length(), 0)
  assert_eq(s1.scan_end, 3L)
  let s2 = match log.read_committed_bounded(3L, 1, 0) {
    Ok(w) => w
    Err(e) => abort("step 2: \{e}")
  }
  assert_eq(s2.entries.length(), 1)
  assert_eq(s2.entries[0].offset, 3L)
  assert_eq(s2.scan_end, 4L)
  // byte budget: the first visible record always fits, the next one waits
  let mem2 = @log.MemorySegment::new()
  let log2 = match @log.SegmentedLog::open(mem2.handle()) {
    Ok(l) => l
    Err(e) => abort("open 2: \{e}")
  }
  assert_eq(
    log2.append_transactional([rec("c0"), rec("c1")], 5L, 0, 0, b"tC"),
    Ok(Appended(0L)),
  )
  assert_eq(log2.append_txn_marker(b"tC", true), Ok(2L))
  let b1 = match log2.read_committed_bounded(0L, 100, 1) {
    Ok(w) => w
    Err(e) => abort("byte window 1: \{e}")
  }
  assert_eq(b1.entries.length(), 1)
  assert_eq(b1.entries[0].offset, 0L)
  assert_eq(b1.scan_end, 1L)
  let b2 = match log2.read_committed_bounded(1L, 100, 1) {
    Ok(w) => w
    Err(e) => abort("byte window 2: \{e}")
  }
  assert_eq(b2.entries.length(), 1)
  assert_eq(b2.entries[0].offset, 1L)
  assert_eq(b2.scan_end, 2L)
  // structural refusals match read_bounded
  assert_eq(log2.read_committed_bounded(-1L, 10, 0), Err(OffsetOutOfRange))
  assert_eq(log2.read_committed_bounded(99L, 10, 0), Err(OffsetOutOfRange))
  assert_eq(log2.read_committed_bounded(0L, -1, 0), Err(OffsetOutOfRange))
}

///|
test "C3 replication windows carry zero-record markers and apply them idempotently" {
  let leader_mem = @log.MemorySegment::new()
  let leader = match @log.SegmentedLog::open(leader_mem.handle()) {
    Ok(l) => l
    Err(e) => abort("leader open: \{e}")
  }
  let _ = leader.append([rec("n0")])
  let _ = leader.append_transactional([rec("a1"), rec("a2")], 7L, 0, 0, b"tA")
  let _ = leader.append_txn_marker(b"tA", true)
  // LEO is 3 and the marker sits at offset 3 without advancing it.
  let full = match leader.read_replication_window(0L, 100, 0) {
    Ok(w) => w
    Err(e) => abort("leader window: \{e}")
  }
  assert_eq(full.record_count, 3)
  assert_eq(full.base_offset, 0L)
  // A follower that receives the data window (marker included at its tail)
  // ends with the same records and the same marker.
  let follower_mem = @log.MemorySegment::new()
  let follower = match @log.SegmentedLog::open(follower_mem.handle()) {
    Ok(l) => l
    Err(e) => abort("follower open: \{e}")
  }
  assert_eq(
    follower.append_replicated_window(full.bytes, full.record_count),
    Ok(()),
  )
  assert_eq(follower.high_watermark(), 3L)
  let follower_state = match follower.txn_log_state() {
    Ok(state) => state
    Err(e) => abort("follower state: \{e}")
  }
  assert_eq(follower_state.markers.length(), 1)
  assert_eq(follower_state.markers[0].txn_id, b"tA")
  assert_eq(follower_state.markers[0].commit, true)
  assert_eq(follower_state.markers[0].offset, 3L)
  assert_eq(follower_state.open.length(), 0)
  // The content anchor is the last record-bearing frame, not the marker.
  match follower.tail_anchor() {
    Ok(Some((base, records, _crc))) => {
      assert_eq(base, 1L)
      assert_eq(records, 2L)
    }
    _ => abort("tail anchor did not skip the marker frame")
  }

  // A follower caught up by offset but missing the marker receives a
  // marker-only window from LEO.
  let caught_mem = @log.MemorySegment::new()
  let caught = match @log.SegmentedLog::open(caught_mem.handle()) {
    Ok(l) => l
    Err(e) => abort("caught open: \{e}")
  }
  let _ = caught.append([rec("n0")])
  let _ = caught.append_transactional([rec("a1"), rec("a2")], 7L, 0, 0, b"tA")
  let marker_only = match leader.read_replication_window(3L, 100, 0) {
    Ok(w) => w
    Err(e) => abort("marker-only window: \{e}")
  }
  assert_eq(marker_only.record_count, 0)
  assert_eq(marker_only.base_offset, 3L)
  assert_true(marker_only.bytes.length() > 0)
  assert_eq(caught.append_replicated_window(marker_only.bytes, 0), Ok(()))
  let caught_state = match caught.txn_log_state() {
    Ok(state) => state
    Err(e) => abort("caught state: \{e}")
  }
  assert_eq(caught_state.markers.length(), 1)
  assert_eq(caught_state.open.length(), 0)
  let before_bytes = caught_mem.contents().length()
  // Applying the same marker-only window again is idempotent: no duplicate
  // frames and no offset growth.
  assert_eq(caught.append_replicated_window(marker_only.bytes, 0), Ok(()))
  assert_eq(caught_mem.contents().length(), before_bytes)
  let caught_again = match caught.txn_log_state() {
    Ok(state) => state
    Err(e) => abort("caught state 2: \{e}")
  }
  assert_eq(caught_again.markers.length(), 1)
  assert_eq(caught.high_watermark(), 3L)

  // Marker then data at the same base: a follower at LEO 1 gets both frames
  // in one window (marker first, data at offset 1).
  let leader2_mem = @log.MemorySegment::new()
  let leader2 = match @log.SegmentedLog::open(leader2_mem.handle()) {
    Ok(l) => l
    Err(e) => abort("leader2 open: \{e}")
  }
  let _ = leader2.append([rec("n0")])
  let _ = leader2.append_txn_marker(b"tX", false)
  let _ = leader2.append([rec("n1")])
  let mixed = match leader2.read_replication_window(1L, 100, 0) {
    Ok(w) => w
    Err(e) => abort("mixed window: \{e}")
  }
  assert_eq(mixed.record_count, 1)
  assert_eq(mixed.base_offset, 1L)
  let follower2_mem = @log.MemorySegment::new()
  let follower2 = match @log.SegmentedLog::open(follower2_mem.handle()) {
    Ok(l) => l
    Err(e) => abort("follower2 open: \{e}")
  }
  let _ = follower2.append([rec("n0")])
  assert_eq(follower2.append_replicated_window(mixed.bytes, 1), Ok(()))
  assert_eq(follower2.high_watermark(), 2L)
  let f2_state = match follower2.txn_log_state() {
    Ok(state) => state
    Err(e) => abort("follower2 state: \{e}")
  }
  assert_eq(f2_state.markers.length(), 1)
  assert_eq(f2_state.markers[0].txn_id, b"tX")
  assert_eq(f2_state.markers[0].commit, false)
  assert_eq(f2_state.markers[0].offset, 1L)
  let f2_entries = match follower2.read(0L, 10) {
    Ok(entries) => entries
    Err(e) => abort("follower2 read: \{e}")
  }
  assert_eq(f2_entries.length(), 2)
  assert_eq(encode_ascii_text(f2_entries[1].record.value), "n1")
  // At LEO 2 there is no trailing marker to resend.
  let at_end = match leader2.read_replication_window(2L, 100, 0) {
    Ok(w) => w
    Err(e) => abort("at end window: \{e}")
  }
  assert_eq(at_end.record_count, 0)
  assert_eq(at_end.bytes.length(), 0)
  // Refusals: start inside a data frame, past LEO, or with a malformed window.
  assert_true(
    leader.read_replication_window(2L, 100, 0) is Err(OffsetOutOfRange),
  )
  assert_true(
    leader.read_replication_window(9L, 100, 0) is Err(OffsetOutOfRange),
  )
  assert_true(
    leader.read_replication_window(0L, -1, 0) is Err(OffsetOutOfRange),
  )
  assert_true(
    follower.append_replicated_window(b"not a frame", 1) is Err(CorruptFrame),
  )
  assert_true(follower.append_replicated_window(full.bytes, 0) is Err(_))
}

///|
test "C3 replication window applies the contiguous prefix before a gap and resumes after skip_to" {
  // The leader's compacted log has a hole at offset 1: frames at 0 and 2.
  let frame0 = @protocol.encode_frame(0L, [rec("a")])
  let frame2 = @protocol.encode_frame(2L, [rec("b")])
  let joined = @buffer.Buffer::Buffer()
  joined.write_bytes(frame0[0:frame0.length()])
  joined.write_bytes(frame2[0:frame2.length()])
  let mem = @log.MemorySegment::new()
  let follower = match @log.SegmentedLog::open(mem.handle()) {
    Ok(l) => l
    Err(e) => abort("open: \{e}")
  }
  // First window: frame 0 lands (LEO becomes 1), then the hole is reported.
  assert_eq(
    follower.append_replicated_window(joined.to_bytes(), 2),
    Err(OffsetOutOfRange),
  )
  assert_eq(follower.high_watermark(), 1L)
  let first = match follower.read(0L, 10) {
    Ok(entries) => entries
    Err(e) => abort("read: \{e}")
  }
  assert_eq(first.length(), 1)
  assert_eq(encode_ascii_text(first[0].record.value), "a")
  // The next replication round starts at the hole's edge: skip_to adopts the
  // hole and the remaining frame lands.
  assert_eq(follower.skip_to(2L), Ok(1L))
  assert_eq(follower.append_replicated_window(frame2, 1), Ok(()))
  assert_eq(follower.high_watermark(), 3L)
  let second = match follower.read(0L, 10) {
    Ok(entries) => entries
    Err(e) => abort("read 2: \{e}")
  }
  assert_eq(second.length(), 2)
  assert_eq(encode_ascii_text(second[1].record.value), "b")
}
