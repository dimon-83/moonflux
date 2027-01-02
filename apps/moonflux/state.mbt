// SPDX-License-Identifier: Apache-2.0
// The host half of keyed state (P30/T114). The state topic is the durable
// truth — a keyed log the block cache opens like any other, which
// compaction collapses to one record per key — and the view below is a
// cache rebuilt by replay at process start. Nothing survives in memory
// between runs on purpose: "the log is the only durable truth" is the
// whole design (docs/operator-abi-v3-state.md).
//
// Keys are text by contract. The platform's keys are byte strings, but a
// state view is a map, and a map needs a hashable key; refusing a
// non-UTF-8 state key by name is the honest version of that boundary,
// rather than a lossy decode that could silently merge two keys.

///|
/// How many keys a view may hold. A stateful pipeline with more live keys
/// than this is asking the host to keep a database in a cache, and the
/// answer is a refusal that names the limit — never a silent eviction
/// loop that quietly forgets state.
const DEFAULT_STATE_VIEW_KEYS : Int32 = 100000

///|
/// Keys under this prefix are host-owned (durable join buffers, source cursors,
/// etc.). Guests may read their own business keys only and must never forge or
/// delete host state.
const HOST_STATE_PREFIX : String = "__moonflux_host__/"

///|
/// Per-operator state namespace prefix. Guest state is stored under
/// `<OP_STATE_PREFIX><pipeline>/<node-index>/<guest-key>` so two stateful
/// nodes sharing a state topic (or a node whose key space overlaps another's)
/// no longer read or overwrite each other's rows. The guest still sees its
/// own business keys unchanged — the host adds and strips this prefix.
const OP_STATE_PREFIX : String = "__moonflux_op__/"

///|
/// The namespace for one stateful node: pipeline (task) name + chain index.
/// Stable for a given applied chain; reordering stateful nodes is a state
/// migration, not a silent reinterpretation.
fn op_state_prefix(pipeline_name : String, node_index : Int32) -> String {
  "\{OP_STATE_PREFIX}\{pipeline_name}/\{node_index}/"
}

///|
fn state_view_cap() -> Int32 {
  match @env.get_env_var("MOONFLUX_STATE_KEYS") {
    Some(text) =>
      match
        (Ok(@string.parse_int(text[0:text.length()])) catch { e => Err(e) }) {
        Ok(n) => if n > 0 { n } else { DEFAULT_STATE_VIEW_KEYS }
        Err(_) => DEFAULT_STATE_VIEW_KEYS
      }
    None => DEFAULT_STATE_VIEW_KEYS
  }
}

///|
/// One pipeline run's view of its state topic.
struct StateContext {
  data_dir : String
  topic : String
  view : Map[String, Bytes]
  /// Number of partitions replayed from this state topic (1 for local state;
  /// remote cluster state reads all declared partitions).
  partitions : Int32
  /// When set, state writes go to the CLUSTER (the leader of the state topic)
  /// instead of the local log. That is not a preference: a node's data dir has
  /// exactly one writer per partition (P16), and a pipeline process writing
  /// the same log the node replicates would be a second writer — the node's
  /// cached end would go stale and the topic would never replicate (measured:
  /// the follower pulled "caught up to 0" while the leader held five entries).
  remote_write : ((Array[@protocol.Record]) -> Result[Unit, String])?
}

///|
/// Opens a view by replaying the state topic from its first readable
/// offset (the topic's floor, which compaction may have moved). An empty
/// value is a tombstone: it removes the key, and compaction keeps the
/// latest tombstone exactly as it keeps the latest value.
fn StateContext::open(
  data_dir : String,
  topic : String,
  remote_write : ((Array[@protocol.Record]) -> Result[Unit, String])?,
) -> Result[StateContext, String] {
  // the replay opens FRESH (never the process cache): a state topic may be
  // written by this node's own process or by another one, and a cached handle
  // sees only the bytes it saw at open (decision 72's lesson, applied to the
  // reader a stateful pipeline starts with)
  let log = match open_topic_log_shared(data_dir, topic) {
    Ok(log) => log
    Err(e) => return Err(e)
  }
  let view : Map[String, Bytes] = {}
  let cap = state_view_cap()
  let mut next = log.first_offset()
  let watermark = log.high_watermark()
  while next < watermark {
    // State replay reads the C3 committed view: an open or aborted
    // transactional state record must not be loaded, while every
    // non-transactional state record keeps replaying exactly as before.
    let window = match log.read_committed_bounded(next, 100000, 0) {
      Ok(window) => window
      Err(e) => return Err("replay: \{e}")
    }
    for entry in window.entries {
      let key = match
        (Ok(@utf8.decode(entry.record.key[0:entry.record.key.length()])) catch {
          e => Err(e)
        }) {
        Ok(text) => text
        Err(_) =>
          return Err(
            "the state topic holds a non-UTF-8 key at offset \{entry.offset}; state keys are text by contract",
          )
      }
      if entry.record.value.length() == 0 {
        let _ = view.remove(key)
      } else {
        view[key] = entry.record.value
      }
      if view.length() > cap {
        return Err(
          "state view is full (\{cap} keys; raise MOONFLUX_STATE_KEYS or rethink the key space) — refusing rather than evicting",
        )
      }
    }
    // advance by the scan end, not by count: a compacted log has holes, and
    // hidden (open/aborted) records still move the scan end so replay does
    // not re-read the same prefix forever
    if window.scan_end <= next {
      break
    }
    next = window.scan_end
  }
  Ok(StateContext::{ data_dir, topic, view, partitions: 1, remote_write, })
}

///|
/// Opens a state view from the CLUSTER's state topic (cluster-data mode has
/// no local data dir). Replay reads partition 0 from its leader through a
/// fresh consumer; writes go through `write_state_to_cluster`, so the node
/// remains the only writer of its log and the state replicates normally.
fn state_topic_partitions(
  sc : String,
  topic : String,
  link : PeerLink,
) -> Result[Int32, String] {
  let payload = match
    control_call_secure(sc, @client.CMD_TOPIC_LIST, b"", link) {
    Ok(payload) => payload
    Err(e) => return Err("state \{topic}: \{e}")
  }
  let topics = match @client.decode_wire_topics(payload) {
    Ok(topics) => topics
    Err(e) => return Err("state \{topic}: \{e}")
  }
  for entry in topics {
    if entry.name == topic && entry.partitions > 0 {
      return Ok(entry.partitions)
    }
  }
  Err(
    "state \{topic}: no data node hosts it yet — declare it and start a data node",
  )
}

///|
/// Deterministic state-key shard: FNV-1a over the UTF-8 key bytes, modulo the
/// declared partition count. The same key always maps to the same partition,
/// so all writers and every replay agree without a coordinator.
fn state_shard_of(key : Bytes, partitions : Int32) -> Int32 {
  if partitions <= 1 {
    return 0
  }
  let mut h : UInt64 = 14695981039346656037UL
  for b in key {
    h = (h ^ b.to_int().to_uint64()) * 1099511628211UL
  }
  (h % partitions.to_uint64()).to_int()
}

///|
/// The shard a state record is written to. Ordinary operator state is hashed by
/// its complete physical key. Host-reserved state (the source progress marker
/// and every `__moonflux_host__/*` key: extra-source cursors, join buffers and
/// the outbox) shares ONE metadata shard, whose shard is appended last. Those
/// records are commit coordinates, not a key space to spread: a cursor or
/// outbox sequence must never become durable before the regular state shards it
/// depends on.
fn state_record_shard(key : Bytes, partitions : Int32) -> Int32 {
  if partitions <= 1 {
    return 0
  }
  let text = @utf8.decode_lossy(key)
  if text == STATE_PROGRESS_KEY || text.has_prefix(HOST_STATE_PREFIX) {
    state_shard_of(@utf8.encode(STATE_PROGRESS_KEY), partitions)
  } else {
    state_shard_of(key, partitions)
  }
}

///|
/// Replays one partition of a remote state topic into the shared view.
fn replay_state_partition(
  sc : String,
  topic : String,
  partition : Int32,
  link : PeerLink,
  view : Map[String, Bytes],
  cap : Int32,
) -> Result[Unit, String] {
  let leader = match leader_address(sc, topic, partition, link) {
    Ok(addr) => addr
    Err(e) => return Err("state \{topic}: \{e}")
  }
  if leader.length() == 0 {
    return Err(
      "state \{topic}: no data node hosts it yet — declare it and start a data node",
    )
  }
  let (host, port) = parse_listen_addr(leader)
  let consumer = match
    connect_consumer_transport(host, port, link.token, link.tls) {
    Ok(consumer) => consumer
    Err(e) => return Err("state \{topic}: connect \{leader}: \{e}")
  }
  let mut cursor = 0L
  while true {
    // C3: state replay uses the committed view so a state record written by
    // an open or aborted transaction is not loaded. Non-transactional state
    // records are returned exactly as before.
    let window = match
      consumer.fetch_partition_read_committed_window(
        topic, partition, cursor, 100000,
      ) {
      Ok(window) => window
      Err(e) => {
        consumer.close()
        return Err("state \{topic}: replay: \{e}")
      }
    }
    for entry in window.entries {
      let key = match
        (Ok(@utf8.decode(entry.record.key[0:entry.record.key.length()])) catch {
          e => Err(e)
        }) {
        Ok(text) => text
        Err(_) => {
          consumer.close()
          return Err(
            "the state topic holds a non-UTF-8 key at offset \{entry.offset}; state keys are text by contract",
          )
        }
      }
      if entry.record.value.length() == 0 {
        let _ = view.remove(key)
      } else {
        view[key] = entry.record.value
      }
      if view.length() > cap {
        consumer.close()
        return Err(
          "state view is full (\{cap} keys; raise MOONFLUX_STATE_KEYS or rethink the key space) — refusing rather than evicting",
        )
      }
    }
    if window.scan_end <= cursor {
      break
    }
    cursor = window.scan_end
  }
  consumer.close()
  Ok(())
}

///|
fn StateContext::open_remote(
  sc : String,
  topic : String,
  link : PeerLink,
) -> Result[StateContext, String] {
  let partitions = match state_topic_partitions(sc, topic, link) {
    Ok(n) => n
    Err(e) => return Err(e)
  }
  let view : Map[String, Bytes] = {}
  let cap = state_view_cap()
  for partition in 0..<partitions {
    match replay_state_partition(sc, topic, partition, link, view, cap) {
      Ok(_) => ()
      Err(e) => return Err(e)
    }
  }
  let wlink = link
  let wtopic = topic
  let wsc = sc
  Ok(StateContext::{
    data_dir: "",
    topic,
    view,
    partitions,
    remote_write: Some(fn(records) {
      write_state_to_cluster(wsc, wtopic, records, wlink, partitions)
    }),
  })
}

///|
/// The state entries for the keys this batch touches — the input half of
/// the v3 payload. Keys the view has never seen are simply absent.
fn StateContext::entries_for(
  self : StateContext,
  keys : Array[String],
) -> Array[@operator.StateEntry] {
  let out : Array[@operator.StateEntry] = []
  for k in keys {
    match self.view.get(k) {
      Some(value) =>
        out.push(@operator.StateEntry::{ key: @utf8.encode(k), value, })
      None => ()
    }
  }
  out
}

///|
/// Scoped variants for a stateful node: the guest sees/returns raw keys, the
/// view and the state topic hold prefixed physical keys. Lookup never falls
/// back to unprefixed legacy keys — a namespace that silently shares old rows
/// would be the bug this exists to prevent.
fn StateContext::entries_for_scoped(
  self : StateContext,
  keys : Array[String],
  prefix : String,
) -> Array[@operator.StateEntry] {
  let out : Array[@operator.StateEntry] = []
  for k in keys {
    match self.view.get("\{prefix}\{k}") {
      Some(value) =>
        out.push(@operator.StateEntry::{ key: @utf8.encode(k), value, })
      None => ()
    }
  }
  out
}

///|
/// One host-owned state value by key (used to restore extra topic cursors).
fn StateContext::value(self : StateContext, key : String) -> Bytes? {
  self.view.get(key)
}

///|
/// How many physical state keys the view holds (operator namespaces and
/// host-owned keys alike). A report-only telemetry gauge; the view is the
/// compacted state topic replayed at open plus committed updates.
fn StateContext::key_count(self : StateContext) -> Int32 {
  let mut n = 0
  for _key, _value in self.view {
    n = n + 1
  }
  n
}

///|
/// Total bytes of state values in the view (keys excluded). Report-only.
fn StateContext::byte_size(self : StateContext) -> Int64 {
  let mut n = 0L
  for _key, value in self.view {
    n = n + value.length().to_int64()
  }
  n
}

///|
/// Host-owned state entries under a prefix, sorted by key (deterministic
/// restore). Used by durable join buffers and other host state; the view is
/// already the compacted state topic replayed at open.
fn StateContext::entries_with_prefix(
  self : StateContext,
  prefix : String,
) -> Array[(String, Bytes)] {
  let out : Array[(String, Bytes)] = []
  for key, value in self.view {
    if key.has_prefix(prefix) {
      out.push((key, value))
    }
  }
  out.sort_by(fn(a, b) { a.0.compare(b.0) })
  out
}

///|
/// All non-host state entries, sorted by key, for delivering an explicit
/// watermark to a watermark-capable stateful node (the node needs the state of
/// every window key it may close). Host-reserved keys and the progress marker
/// are excluded; they are not operator state.
fn StateContext::watermark_entries(
  self : StateContext,
) -> Array[@operator.StateEntry] {
  let pairs : Array[(String, Bytes)] = []
  for key, value in self.view {
    if !key.has_prefix(HOST_STATE_PREFIX) && key != STATE_PROGRESS_KEY {
      pairs.push((key, value))
    }
  }
  pairs.sort_by(fn(a, b) { a.0.compare(b.0) })
  let out : Array[@operator.StateEntry] = []
  for pair in pairs {
    let (key, value) = pair
    out.push(@operator.StateEntry::{ key: @utf8.encode(key), value, })
  }
  out
}

///|
/// The watermark entries for ONE stateful node: only keys in its namespace,
/// with the prefix stripped (the guest's keys). Fixes the previous behaviour
/// where an explicit watermark handed every non-host state key in the shared
/// topic to each watermark-capable aggregate node.
fn StateContext::watermark_entries_scoped(
  self : StateContext,
  prefix : String,
) -> Array[@operator.StateEntry] {
  let pairs : Array[(String, Bytes)] = []
  for key, value in self.view {
    if key.has_prefix(prefix) {
      pairs.push((key[prefix.length():].to_owned(), value))
    }
  }
  pairs.sort_by(fn(a, b) { a.0.compare(b.0) })
  let out : Array[@operator.StateEntry] = []
  for pair in pairs {
    let (key, value) = pair
    out.push(@operator.StateEntry::{ key: @utf8.encode(key), value, })
  }
  out
}

///|
/// The key a RUNNER reserves to record how far its input has been folded into
/// this state (P36). The state topic is the durable truth about the state; a
/// restart that wants to continue rather than replay needs one more durable
/// fact — "which input offset does this state already reflect" — and putting
/// it in the same topic, in the same append as the state it describes, is what
/// makes the pair atomic.
///
/// The name is reserved, not magic: an operator that returns a state entry for
/// this key is refused by name (see `stage`), because a state key that means
/// two things means nothing.
const STATE_PROGRESS_KEY : String = "__moonflux_progress__"

///|
/// The input offset this state has already absorbed, or None on a state topic
/// that has never recorded one (the first run).
fn StateContext::progress(self : StateContext) -> Int64? {
  match self.view.get(STATE_PROGRESS_KEY) {
    Some(value) => {
      let text = @utf8.decode_lossy(value)
      match
        (Ok(@string.parse_int(text[0:text.length()])) catch { e => Err(e) }) {
        Ok(n) => Some(n.to_int64())
        Err(_) => None
      }
    }
    None => None
  }
}

///|
/// Stages the guest's state in the VIEW (so a later node in the same batch
/// sees it) and returns the entries to append. Nothing is durable until
/// `commit`.
///
/// Staging exists because of what this used to do: each stateful node
/// appended on its own, so a chain with two of them had two appends per
/// batch and a crash between them left half a batch's state written — which
/// contradicts the documented "one batch is one transaction" (decision 60).
/// One append per batch keeps that promise on the local and single-partition
/// paths. A remote state topic with several partitions is dispatched per shard
/// (decision 245), which is not one atomic append across shards; see
/// `StateContext::commit`.
fn StateContext::stage(
  self : StateContext,
  updates : Array[@operator.StateEntry],
) -> Result[Array[@operator.StateEntry], String] {
  // the cap is checked BEFORE anything is staged or written: a run that would
  // grow the view past its limit must leave no half-applied state behind
  let cap = state_view_cap()
  let mut live = self.view.length()
  for u in updates {
    let key = match
      (Ok(@utf8.decode(u.key[0:u.key.length()])) catch { e => Err(e) }) {
      Ok(text) => text
      Err(_) => return Err("the operator returned a non-UTF-8 state key")
    }
    if key == STATE_PROGRESS_KEY {
      return Err(
        "the operator returned a state entry for \{STATE_PROGRESS_KEY}, which this runner reserves for its own progress",
      )
    }
    if key.has_prefix(HOST_STATE_PREFIX) {
      return Err(
        "the operator returned host-reserved state key '\{key}'; guests cannot write \{HOST_STATE_PREFIX}* state",
      )
    }
    // a tombstone for a key we never held does not add a live key
    if !self.view.contains(key) && u.value.length() > 0 {
      live = live + 1
    }
  }
  if live > cap {
    return Err(
      "state view is full (\{live} keys would exceed \{cap}; raise MOONFLUX_STATE_KEYS or rethink the key space) — no state was written",
    )
  }
  for u in updates {
    let key = @utf8.decode_lossy(u.key[0:u.key.length()])
    if u.value.length() == 0 {
      let _ = self.view.remove(key)
    } else {
      self.view[key] = u.value
    }
  }
  Ok(updates)
}

///|
/// Stages a guest's state updates under its node namespace. Reserved keys are
/// checked on the GUEST key before prefixing (otherwise `stage` would only see
/// the prefixed form and let a guest forge host state under its namespace).
fn StateContext::stage_scoped(
  self : StateContext,
  updates : Array[@operator.StateEntry],
  prefix : String,
) -> Result[Array[@operator.StateEntry], String] {
  let scoped : Array[@operator.StateEntry] = []
  for u in updates {
    let key = match
      (Ok(@utf8.decode(u.key[0:u.key.length()])) catch { e => Err(e) }) {
      Ok(text) => text
      Err(_) => return Err("the operator returned a non-UTF-8 state key")
    }
    if key.length() == 0 {
      return Err("the operator returned an empty state key")
    }
    if key == STATE_PROGRESS_KEY {
      return Err(
        "the operator returned a state entry for \{STATE_PROGRESS_KEY}, which this runner reserves for its own progress",
      )
    }
    if key.has_prefix(HOST_STATE_PREFIX) {
      return Err(
        "the operator returned host-reserved state key '\{key}'; guests cannot write \{HOST_STATE_PREFIX}* state",
      )
    }
    if key.has_prefix(OP_STATE_PREFIX) {
      return Err(
        "the operator returned reserved state key '\{key}'; guests cannot write \{OP_STATE_PREFIX}* state",
      )
    }
    scoped.push(@operator.StateEntry::{
      key: @utf8.encode("\{prefix}\{key}"),
      value: u.value,
    })
  }
  self.stage(scoped)
}

///|
/// Stages host-owned state (keys under `HOST_STATE_PREFIX`) in the view and
/// returns the entries to append after the sink flush. Host features such as
/// the graph barrier merge bypass the guest reservation rules but keep the
/// same cap check and one-append-per-batch staging: no half-applied state,
/// and a later node in the same batch sees the staged rows.
fn StateContext::stage_host(
  self : StateContext,
  updates : Array[@operator.StateEntry],
) -> Result[Array[@operator.StateEntry], String] {
  let cap = state_view_cap()
  let mut live = self.view.length()
  for u in updates {
    let key = match
      (Ok(@utf8.decode(u.key[0:u.key.length()])) catch { e => Err(e) }) {
      Ok(text) => text
      Err(_) => return Err("the host returned a non-UTF-8 state key")
    }
    if key.length() == 0 || !key.has_prefix(HOST_STATE_PREFIX) {
      return Err("host state key '\{key}' must start with \{HOST_STATE_PREFIX}")
    }
    if !self.view.contains(key) && u.value.length() > 0 {
      live = live + 1
    }
  }
  if live > cap {
    return Err(
      "state view is full (\{live} keys would exceed \{cap}; raise MOONFLUX_STATE_KEYS or rethink the key space) — no state was written",
    )
  }
  for u in updates {
    let key = @utf8.decode_lossy(u.key[0:u.key.length()])
    if u.value.length() == 0 {
      let _ = self.view.remove(key)
    } else {
      self.view[key] = u.value
    }
  }
  Ok(updates)
}

///|
/// Makes a batch's state durable: the entries every stateful node in the chain
/// staged, plus the runner's progress marker when there is one (a topic source
/// has offsets; a file has none). The local and single-partition paths use ONE
/// append. A remote state topic with several partitions appends one frame per
/// shard (decision 245): this is NOT atomic across shards. All host-reserved
/// state (the marker, extra-source cursors, join state and the outbox) shares
/// one metadata shard appended last, after every operator-state shard is
/// durable, so no cursor or outbox sequence advances past unwritten state; a
/// failure before that can still leave earlier operator shards written, and a
/// retry may re-apply them.
///
/// Commit happens only AFTER the sink flush succeeded (sink-first, at-least-once,
/// README decision 145). The marker is written last, in the same frame as the
/// state it describes on the single-append paths. A crash before the append
/// replays the batch and may duplicate output; a crash after it has output and
/// state both durable. That is the boundary this feature can honestly claim,
/// not exactly-once.
fn StateContext::commit(
  self : StateContext,
  entries : Array[@operator.StateEntry],
  progress : Int64?,
) -> Result[Unit, String] {
  let to_write : Array[@operator.StateEntry] = []
  for e in entries {
    to_write.push(e)
  }
  match progress {
    Some(next_offset) =>
      to_write.push(@operator.StateEntry::{
        key: @utf8.encode(STATE_PROGRESS_KEY),
        value: @utf8.encode(next_offset.to_string()),
      })
    None => ()
  }
  if to_write.length() == 0 {
    return Ok(())
  }
  let now = @env.now().reinterpret_as_int64()
  let records : Array[@protocol.Record] = []
  for u in to_write {
    records.push(@protocol.Record::{
      timestamp: now,
      key: u.key,
      value: u.value,
      headers: [],
    })
  }
  match self.remote_write {
    Some(write) =>
      // one call; the single-partition/local path appends it as one frame. A
      // sharded remote state topic splits the call per partition (decision 245)
      write(records)
    None => {
      let log = match open_topic_log(self.data_dir, self.topic) {
        Ok(log) => log
        Err(e) => return Err(e)
      }
      match log.append(records) {
        Ok(_) => Ok(())
        Err(e) => Err("state append: \{e}")
      }
    }
  }
}

///|
fn state_batch_keys(
  records : Array[@protocol.Record],
) -> Result[Array[String], String] {
  let keys : Array[String] = []
  for r in records {
    if r.key.length() == 0 {
      return Err(
        "a stateful operator needs a key on every record (produce --key or a key-setting operator)",
      )
    }
    let k = match
      (Ok(@utf8.decode(r.key[0:r.key.length()])) catch { e => Err(e) }) {
      Ok(text) => text
      Err(_) => return Err("record key is not UTF-8 text")
    }
    if !keys.contains(k) {
      keys.push(k)
    }
  }
  Ok(keys)
}
