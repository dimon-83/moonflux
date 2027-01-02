// SPDX-License-Identifier: Apache-2.0
// Topic log storage helpers: one directory per topic, one segment
// file per partition (P0: partition 0 only).

///|
/// True when this partition has stored bytes — the pre-P8 single file
/// or at least one segment. Read-only on purpose: a heartbeat must not
/// create a log for a topic this node was never given.
fn partition_has_bytes(
  data_dir : String,
  topic : String,
  partition : Int32,
) -> Bool {
  match @fs.exists(topic_log_path(data_dir, topic, partition)) {
    Ok(true) => return true
    _ => ()
  }
  let dir = "\{data_dir}/topics/\{topic}/partition-\{partition}"
  match @fs.list_dir(dir) {
    Ok(names) => names.length() > 0
    Err(_) => false
  }
}

///|
/// A partition's segment file. The layout is one file per partition
/// under the topic's directory; partition 0 predates multi-partition
/// storage, which is why every pre-P5 caller passes 0.
fn topic_log_path(
  data_dir : String,
  topic : String,
  partition : Int32,
) -> String {
  "\{data_dir}/topics/\{topic}/partition-\{partition}.log"
}

///|
fn open_topic_log(
  data_dir : String,
  topic : String,
) -> Result[@log.SegmentedLog, String] {
  open_partition_log(data_dir, topic, 0)
}

///|
/// Opens a topic log for a FOLLOWER — a pipeline whose source is a topic some
/// other process writes (P31/T116).
///
/// It deliberately does not use the cache, because the cache's safety rests
/// on a premise that does not hold here: `apps/moonflux/logcache.mbt` states it as
/// "one process, one writer … nothing can change a log behind the cache's
/// back, so nothing needs to invalidate it". A follower's writer IS another
/// process, so its cached handle would report the end it saw at open and never
/// see a single appended record (measured: service B read 11 records and then
/// sat at "caught up" while service A appended four more).
///
/// So a follower opens afresh — `open_partition_log_uncached` re-runs recovery,
/// which is how a log finds its confirmed prefix — and the handle is owned by
/// the caller for the read that follows. The cost is one tail scan per idle
/// poll; the poll interval (MOONFLUX_TOPIC_POLL_MS) is the knob.
fn open_topic_log_shared(
  data_dir : String,
  topic : String,
) -> Result[@log.SegmentedLog, String] {
  open_partition_log_uncached(data_dir, topic, 0)
}

///|
/// How many bytes a segment may hold before the log rolls to a new one
/// (P8). Configurable because the value is a policy, not a fact: the
/// storage gate sets it small to exercise rolling with a few records.
fn roll_bytes() -> Int32 {
  match @env.get_env_var("MOONFLUX_ROLL_BYTES") {
    Some(text) =>
      match
        (Ok(@string.parse_int(text[0:text.length()])) catch { e => Err(e) }) {
        Ok(n) if n > 0 => n
        _ => DEFAULT_ROLL_BYTES
      }
    None => DEFAULT_ROLL_BYTES
  }
}

///|
const DEFAULT_ROLL_BYTES : Int32 = 1048576

///|
/// The retention policy in force (P8/T46). Both bounds default to 0 =
/// off, because deletion is never a default: an operator asks for it.
fn retention_policy() -> @log.RetentionPolicy {
  let max_bytes = match @env.get_env_var("MOONFLUX_RETAIN_BYTES") {
    Some(text) =>
      match
        (Ok(@string.parse_int(text[0:text.length()])) catch { e => Err(e) }) {
        Ok(n) if n > 0 => n
        _ => 0
      }
    None => 0
  }
  let max_age_ms = match @env.get_env_var("MOONFLUX_RETAIN_MS") {
    Some(text) =>
      match
        (Ok(@string.parse_int64(text[0:text.length()])) catch { e => Err(e) }) {
        Ok(n) if n > 0L => n
        _ => 0L
      }
    None => 0L
  }
  @log.RetentionPolicy::{ max_bytes, max_age_ms, }
}

///|
/// Age-based rolling (P8/T46): 0 = size-based rolling only.
fn roll_after_ms() -> Int64 {
  match @env.get_env_var("MOONFLUX_ROLL_MS") {
    Some(text) =>
      match
        (Ok(@string.parse_int64(text[0:text.length()])) catch { e => Err(e) }) {
        Ok(n) if n > 0L => n
        _ => 0L
      }
    None => 0L
  }
}

// ---------------------------------------------------------------------
// Background compaction (P28). Rewriting sealed segments is deletion's
// cousin, so like retention the policy is opt-in — and here the cadence
// knob is also the switch: `MOONFLUX_COMPACT_MS` > 0 enables the pass
// and is the minimum interval between attempts. The rewrite lever is
// the kernel's own `min_dirty_bytes` (the one threshold
// `apply_compaction` has always had), so the background path adds no
// second policy semantics; it only rides the maintenance cadences
// retention already runs on.

///|
/// Parses `MOONFLUX_COMPACT_MS`: a positive millisecond count enables
/// the pass; anything else (absent, zero, negative, junk) is off —
/// 0 must mean "never", not "fire every tick".
fn parse_compact_interval_ms(text : String?) -> Int64 {
  match text {
    Some(text) =>
      match
        (Ok(@string.parse_int64(text[0:text.length()])) catch { e => Err(e) }) {
        Ok(n) if n > 0L => n
        _ => 0L
      }
    None => 0L
  }
}

///|
/// Parses `MOONFLUX_COMPACT_MIN_DIRTY_BYTES`: the smallest rewrite the
/// background pass will pay for. Absent/junk = 0 = rewrite as soon as
/// anything is droppable, which is exactly the manual command's
/// semantics.
fn parse_min_dirty_bytes(text : String?) -> Int32 {
  match text {
    Some(text) =>
      match
        (Ok(@string.parse_int(text[0:text.length()])) catch { e => Err(e) }) {
        Ok(n) if n > 0 => n
        _ => 0
      }
    None => 0
  }
}

///|
fn compact_interval_ms() -> Int64 {
  parse_compact_interval_ms(@env.get_env_var("MOONFLUX_COMPACT_MS"))
}

///|
fn compaction_min_dirty_bytes() -> Int32 {
  parse_min_dirty_bytes(@env.get_env_var("MOONFLUX_COMPACT_MIN_DIRTY_BYTES"))
}

///|
/// Whether a maintenance pass is due: an interval of 0 never fires (the
/// switch), a pass that never ran (`last < 0`) is immediately due, and
/// otherwise the clock must have covered the interval.
fn maintenance_due(last : Int64, now : Int64, interval : Int64) -> Bool {
  if interval <= 0L {
    return false
  }
  last < 0L || now - last >= interval
}

///|
/// C3 storage boundary: retention and compaction floors must not pass the
/// last stable offset. An open transaction's first offset (LSO) is the
/// earliest record whose visibility is still being decided; deleting above it
/// would destroy data a later commit marker would make visible (and would
/// move LSO past records that were never resolved). When the transaction
/// state cannot be read the floor fails closed to 0 — delete nothing.
fn read_committed_storage_floor(
  log : @log.SegmentedLog,
  topic : String,
  partition : Int32,
  floor : Int64,
  operation : String,
) -> Int64 {
  match log.txn_log_state() {
    Ok(state) =>
      if state.lso < floor {
        note(
          "\{operation} \{topic}[\{partition}] floor \{floor} lowered to LSO \{state.lso}: an open transaction holds visibility",
        )
        state.lso
      } else {
        floor
      }
    Err(e) => {
      note(
        "warning: \{operation} \{topic}[\{partition}] cannot read transaction state (\{e}); keeping floor at 0",
      )
      0L
    }
  }
}

///|
/// One retention pass over a partition's log: roll if the active
/// segment has aged out, then drop whole segments that are both below
/// `floor` and outside the policy. Returns the number of segments
/// dropped, so a caller can log it — deletion is never silent.
///
/// `floor` is the caller's judgement, and the caller in this codebase
/// passes the committed prefix: data no replica needs any more. A
/// consumer reading below the resulting start gets a structured
/// `OffsetOutOfRange`, not an empty window (README 决策 31).
fn retain_partition(
  data_dir : String,
  topic : String,
  partition : Int32,
  floor : Int64,
  now_ms : Int64,
) -> Result[Int32, String] {
  let log = match open_partition_log(data_dir, topic, partition) {
    Ok(log) => log
    Err(e) => return Err(e)
  }
  match log.roll_due(now_ms, roll_after_ms()) {
    Ok(true) =>
      note(
        "rolled \{topic}[\{partition}] at offset \{log.high_watermark()} (segment age policy)",
      )
    Ok(false) => ()
    Err(e) => note("warning: cannot roll \{topic}[\{partition}]: \{e}")
  }
  let policy = retention_policy()
  // Only pay for the transaction-state scan when retention can actually
  // delete something; with both bounds off the pass is a no-op and the old
  // path stays as cheap as it was.
  let safe_floor = if policy.max_bytes > 0 || policy.max_age_ms > 0 {
    read_committed_storage_floor(log, topic, partition, floor, "retention")
  } else {
    floor
  }
  let report = match log.apply_retention(safe_floor, now_ms, policy) {
    Ok(report) => report
    Err(e) => return Err("retention \{topic}[\{partition}]: \{e}")
  }
  for summary in report.removed {
    note(
      "retained away \{topic}[\{partition}] segment at \{summary.base} (\{summary.records} records, \{summary.bytes} bytes); earliest readable offset is now \{log.first_offset()}",
    )
  }
  Ok(report.removed.length())
}

///|
/// One compaction pass over a partition's log (P14): records below
/// `floor` whose key occurs again below `floor` are dropped, survivors
/// keep their offsets. `floor` is the caller's judgement in the same
/// sense retention uses it — the committed prefix, lowered by whatever
/// consumers still need — because the decision has to be a function of
/// data every replica holds, or two replicas would compact differently.
///
/// Deletion is never silent: every rewritten segment is reported, and
/// the total follows.
fn compact_partition(
  data_dir : String,
  topic : String,
  partition : Int32,
  floor : Int64,
  now_ms : Int64,
  policy : @log.CompactionPolicy,
) -> Result[@log.CompactionReport, String] {
  let log = match open_partition_log(data_dir, topic, partition) {
    Ok(log) => log
    Err(e) => return Err(e)
  }
  // Compaction is deletion's cousin: the same LSO floor applies. With no
  // sealed segment there is nothing to rewrite, so skip the txn-state scan.
  let safe_floor = if log.segment_summaries().length() > 1 {
    read_committed_storage_floor(log, topic, partition, floor, "compaction")
  } else {
    floor
  }
  let report = match log.apply_compaction(safe_floor, now_ms, policy) {
    Ok(report) => report
    Err(e) => return Err("compaction \{topic}[\{partition}]: \{e}")
  }
  for seg in report.rewritten {
    note(
      "compacted \{topic}[\{partition}] segment at \{seg.base}: \{seg.frames_before} -> \{seg.frames_after} frames, \{seg.dropped_records} records dropped, \{seg.bytes_before} -> \{seg.bytes_after} bytes",
    )
  }
  if report.rewritten.length() > 0 {
    note(
      "compaction \{topic}[\{partition}] (floor \{safe_floor}): \{report.rewritten.length()} segment(s) rewritten, \{report.dropped_records()} records dropped, \{report.freed_bytes()} bytes freed",
    )
  }
  Ok(report)
}

///|
/// How many records may pass between index anchors (P8/T45). Same
/// reasoning as the roll threshold: policy, so it is configurable, and
/// the storage gate sets it small to exercise the index.
fn index_every_records() -> Int32 {
  match @env.get_env_var("MOONFLUX_INDEX_EVERY") {
    Some(text) =>
      match
        (Ok(@string.parse_int(text[0:text.length()])) catch { e => Err(e) }) {
        Ok(n) if n > 0 => n
        _ => 64
      }
    None => 64
  }
}

///|
/// Opens (or recovers) one partition's log — **once per process** (P16).
///
/// Callers keep asking by name, which is what makes the cache cheap to
/// use and safe to evict: nothing holds a handle across calls, so the
/// cache can always be the only owner (see `logcache.mbt` for why that
/// invariant is the whole design). The recovery scan below is the
/// expensive part, and paying it per *request* is what made a node miss
/// its heartbeat window under load.
fn open_partition_log(
  data_dir : String,
  topic : String,
  partition : Int32,
) -> Result[@log.SegmentedLog, String] {
  match log_cache.get(data_dir, topic, partition) {
    Some(log) => return Ok(log)
    None => ()
  }
  let log = match open_partition_log_uncached(data_dir, topic, partition) {
    Ok(log) => log
    Err(e) => return Err(e)
  }
  log_cache.put(data_dir, topic, partition, log)
  // One line per open, and an open is now a rare event: this is the
  // counter that says whether the cache is doing its job (a regression
  // to per-request opens shows up here as a line per request).
  //
  // On *stderr*, like every other diagnostic: a CLI data command's
  // stdout is its record stream, and a log line mixed into it is
  // indistinguishable from a record (`consume | cut -f4` is a thing
  // people do).
  warn(
    "opened \{topic}[\{partition}] (log end \{log.high_watermark()}, \{log.segment_summaries().length()} segment(s))\n",
  )
  Ok(log)
}

///|
/// The actual open: migrate a pre-P8 single file, recover the tail,
/// rebuild the active segment's anchors. Recovery semantics are
/// identical across partitions: a torn or corrupt tail truncates to the
/// confirmed prefix, never silently.
///
/// Layout (P8): `topics/<topic>/partition-<N>/<base>.log`, one file per
/// segment, named by the offset of its first record. A pre-P8 install
/// has a single `partition-<N>.log`; it is migrated once by rename
/// (atomic) and becomes segment 0 — the same log, now with boundaries.
fn open_partition_log_uncached(
  data_dir : String,
  topic : String,
  partition : Int32,
) -> Result[@log.SegmentedLog, String] {
  if not(valid_topic(topic)) {
    return Err("invalid topic name '\{topic}'")
  }
  let topic_dir = "\{data_dir}/topics/\{topic}"
  match @fs.mkdirs(topic_dir) {
    Ok(_) => ()
    Err(e) => return Err("mkdir \{topic_dir}: \{e}")
  }
  let dir = "\{topic_dir}/partition-\{partition}"
  match @fs.mkdirs(dir) {
    Ok(_) => ()
    Err(e) => return Err("mkdir \{dir}: \{e}")
  }
  let legacy = topic_log_path(data_dir, topic, partition)
  match @fs.exists(legacy) {
    Ok(true) => {
      let target = "\{dir}/\{@fs.segment_file_name(0L)}"
      match @fs.rename(legacy, target) {
        Ok(_) =>
          note(
            "migrated \{legacy} to the segmented layout (\{target}); offsets are unchanged",
          )
        Err(e) => return Err("migrate \{legacy} -> \{target}: \{e}")
      }
    }
    _ => ()
  }
  let store = match @fs.open_segment_store(dir) {
    Ok(store) => store
    Err(e) => return Err("open segment store \{dir}: \{e}")
  }
  match
    @log.SegmentedLog::open_store_configured(
      store,
      roll_bytes(),
      index_every_records(),
    ) {
    Ok(log) => {
      // never silent: recovery that discarded bytes is surfaced — and
      // through `note`, which flushes, because a warning a running
      // process never writes to its log is a warning nobody sees
      if !(log.recovery.reason is Clean) {
        note(
          "warning: topic \{topic}[\{partition}] recovery discarded \{log.recovery.discarded_bytes} bytes (\{log.recovery.reason}); watermark restored to \{log.high_watermark()}",
        )
      }
      Ok(log)
    }
    Err(e) => Err("recover log: \{e}")
  }
}
