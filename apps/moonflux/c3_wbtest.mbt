// SPDX-License-Identifier: Apache-2.0
// White-box tests for the C3 read_committed slice: the storage floor clamp
// (retention/compaction must not pass LSO) and the reply scan-end rule that
// lets a filtered window advance past hidden records without skipping an
// unframed visible entry. The wire-level visibility proof lives in e2e-p230.

///|
fn c3_rec(value : String) -> @protocol.Record {
  let arr : Array[Byte] = []
  for i in 0..<value.length() {
    arr.push(value[i].to_int().to_byte())
  }
  @protocol.Record::{
    timestamp: 0L,
    key: b"",
    value: Bytes::from_array(arr[:]),
    headers: [],
  }
}

///|
test "C3 storage floor: an open transaction clamps retention/compaction to LSO" {
  let mem = @log.MemorySegment::new()
  let log = match @log.SegmentedLog::open(mem.handle()) {
    Ok(log) => log
    Err(e) => abort("open: \{e}")
  }
  let _ = log.append([c3_rec("n0")])
  let _ = log.append_transactional(
    [c3_rec("a1"), c3_rec("a2")],
    7L,
    0,
    0,
    b"tA",
  )
  // LSO is 1 while tA is open: a floor of 2 must be lowered to 1.
  assert_eq(read_committed_storage_floor(log, "t", 0, 2L, "retention"), 1L)
  // A floor below LSO is already safe and stays unchanged.
  assert_eq(read_committed_storage_floor(log, "t", 0, 0L, "retention"), 0L)
  // Once the commit marker closes the transaction LSO = LEO = 3 and the
  // caller's floor (2 <= LEO) applies again.
  let _ = log.append_txn_marker(b"tA", true)
  assert_eq(read_committed_storage_floor(log, "t", 0, 2L, "retention"), 2L)
  // Aborted transactions do not hold visibility: a committed/aborted-only
  // log does not clamp a floor.
  let mem2 = @log.MemorySegment::new()
  let log2 = match @log.SegmentedLog::open(mem2.handle()) {
    Ok(log) => log
    Err(e) => abort("open 2: \{e}")
  }
  let _ = log2.append_transactional([c3_rec("x")], 9L, 0, 0, b"tX")
  let _ = log2.append_txn_marker(b"tX", false)
  assert_eq(read_committed_storage_floor(log2, "t", 0, 1L, "compaction"), 1L)
}

///|
test "C3 scan end: filtered entries advance by raw scan, framed subsets stay put" {
  let entries : Array[@log.LogEntry] = [
    @log.LogEntry::{ offset: 0L, record: c3_rec("a"), },
    @log.LogEntry::{ offset: 3L, record: c3_rec("b"), },
  ]
  // Every visible entry was framed; trailing hidden records mean the raw
  // committed scan ended at 7, so report 7 (no extra round trip).
  assert_eq(committed_scan_end(entries, 4L, 7L), 7L)
  // The frame window stopped at entry 0 (byte budget): report 1, never 7,
  // or the unframed entry at 3 would be skipped.
  assert_eq(committed_scan_end(entries, 1L, 7L), 1L)
  // No visible entries: the raw scan end is the only progress the caller has.
  assert_eq(committed_scan_end([], 0L, 4L), 4L)
}
