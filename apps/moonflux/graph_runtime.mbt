// SPDX-License-Identifier: Apache-2.0
// B2: the graph runtime for non-atomic DAGs. It reuses the existing
// compiled transform nodes, StateContext, watermark control channel and
// connectors; only routing, branch ordering and per-node state scopes are
// new. The legacy linear BatchDelivery path is untouched.
//
// Semantics in this slice:
//   * nodes execute in topological order; a record entering a node is the
//     union of the incoming edges' records in edge-declaration order;
//   * merge nodes have three modes: `union` (the B3 default), `keyed`
//     (records grouped by key, no waiting) and `barrier` (per-key wait until
//     every incoming edge has at least one record; held records are durable
//     host state and release together when the barrier completes);
//   * first-match routes a record to the first matching outgoing edge and
//     drops it (and counts it) when none matches; all routes it to every
//     matching edge;
//   * each transform node has its own state namespace, derived from the
//     pipeline's state scope + "/dag/" + node id, so branches cannot share
//     or overwrite each other's operator state;
//   * every transform node sees the same batch watermark/finish control,
//     even when it received no records, so TTL/window/absent state still
//     advances on a busy branch;
//   * default delivery remains at-least-once and cross-branch writes are
//     not atomic (that is C5).

///|
/// Maximum records a barrier merge holds for one key before failing closed.
/// A key whose inputs never arrive would otherwise grow without bound.
const GRAPH_BARRIER_MAX_RECORDS_PER_KEY : Int32 = 1024

///|
priv enum GraphRuntimeNode {
  GSource
  GTransform(Int32)
  GMergeUnion
  GMergeKeyed
  GMergeBarrier
  GSink(Int32)
}

///|
/// One record dropped because no outgoing edge matched, kept for the optional
/// dead-letter policy. It carries the routing node and its branch scope so
/// the DLQ envelope can identify the branch.
priv struct GraphDroppedRecord {
  node_index : Int32
  node_id : String
  node_scope : String
  record : @protocol.Record
}

///|
priv struct GraphAppliedBatch {
  /// One record array per graph sink node, in graph-node declaration order.
  sink_records : Array[Array[@protocol.Record]]
  /// All transform nodes' staged state, committed after every sink flush.
  staged : Array[@operator.StateEntry]
  dead_letters : Array[@protocol.Record]
  node_ms : Array[Int64]
  /// Records dropped because no outgoing edge matched (first-match or all).
  dropped : Int64
  /// The same drops grouped by the node that routed them, in graph-node
  /// declaration order; nodes with no drops are omitted. The tuple is
  /// (node index, node id, count).
  dropped_by_node : Array[(Int32, String, Int64)]
  /// The dropped records themselves when on_no_match=dead_letter (empty
  /// otherwise: the default drop mode keeps no extra copies).
  dropped_records : Array[GraphDroppedRecord]
  /// Per-edge routing counters, aligned with graph.edges: conditions that
  /// matched, conditions evaluated false, and (for no-hit records only)
  /// each outgoing edge that failed to select the record.
  edge_matches : Array[Int64]
  edge_rejections : Array[Int64]
  edge_drops : Array[Int64]
  /// Barrier buffers still held after this batch, per barrier merge node:
  /// (node index, node id, buffered key count, buffered record count).
  barrier_pending : Array[(Int32, String, Int64, Int64)]
}

///|
priv struct GraphLaneRuntime {
  /// This lane's compiled chain. Stateful nodes (join/as-of and instantiated
  /// guest/builtin operators) are lane-exclusive instances, never shared
  /// across lanes.
  chain : Array[CompiledNode]
  /// Per-node state namespace passed as both pipeline name and state scope
  /// to the existing singleton-chain application path: for a partitioned graph
  /// this is `{base_scope}/part/{lane}/dag/{node}`.
  scopes : Array[String]
  /// Per-barrier-node held records, indexed by graph node index:
  /// record key -> one record array per incoming edge (edge order). Empty
  /// maps for non-barrier nodes.
  barrier_buffers : Array[Map[String, Array[Array[@protocol.Record]]]]
}

///|
priv struct GraphRuntime {
  graph : @pipeline.Graph
  nodes : Array[GraphRuntimeNode]
  /// Compiled edge conditions, aligned with graph.edges (None = always).
  filters : Array[@transform.RecordTransform?]
  incoming : Array[Array[Int32]]
  outgoing : Array[Array[Int32]]
  order : Array[Int32]
  sink_count : Int32
  transform_count : Int32
  eof_flush : Bool
  /// Pipeline/state scope used to derive `{base_scope}/dag/{node}` for every
  /// node (same string as transform state scopes, and the graph DLQ scope).
  base_scope : String
  partitions : Int32
  /// Compiled `partition_by` expression; None selects lanes from record key
  /// bytes. Only set when partitions > 1.
  partition_by : @transform.RecordTransform?
  /// True when the graph has a join/as-of node, so extra-source records must
  /// be partitioned too (the same lane rule as primary records).
  uses_rights : Bool
  /// One independent graph instance per lane. An unpartitioned graph has one
  /// lane whose base scope is `base_scope` (the historical state layout).
  lanes : Array[GraphLaneRuntime]
}

///|
/// Base scope for one lane: the unpartitioned graph keeps `base_scope`
/// verbatim (existing state keys and DLQ scopes do not move); partitioned
/// graphs namespace every lane under `{base_scope}/part/{lane}`.
fn graph_lane_base_scope(
  base_scope : String,
  partitions : Int32,
  lane : Int32,
) -> String {
  if partitions <= 1 {
    base_scope
  } else {
    "\{base_scope}/part/\{lane}"
  }
}

///|
fn barrier_state_prefix(base_scope : String, node_index : Int32) -> String {
  "\{HOST_STATE_PREFIX}graph_merge/\{base_scope}/\{node_index}/"
}

///|
fn barrier_state_key(prefix : String, key : String) -> String {
  "\{prefix}\{base64_encode(@utf8.encode(key))}"
}

///|
fn barrier_key_from_state_key(
  prefix : String,
  state_key : String,
) -> Result[String, String] {
  if !state_key.has_prefix(prefix) {
    return Err("barrier state key is outside its merge prefix")
  }
  let suffix = state_key[prefix.length():state_key.length()].to_owned()
  let bytes = match decode_base64_ws(suffix) {
    Ok(bytes) => bytes
    Err(_) => return Err("barrier state key is not valid base64")
  }
  match (Ok(@utf8.decode(bytes[0:bytes.length()])) catch { e => Err(e) }) {
    Ok(text) => Ok(text)
    Err(_) => Err("barrier state key is not UTF-8 text")
  }
}

///|
/// The keyed/barrier record key contract: non-empty UTF-8 text, the same
/// key shape the state topic requires. The error names the merge node and
/// mode; it never silently groups a missing key with other missing keys.
fn barrier_record_key(
  record : @protocol.Record,
  node_id : String,
  mode : String,
) -> Result[String, String] {
  if record.key.length() == 0 {
    return Err(
      "merge node '\{node_id}': \{mode} merge requires a non-empty UTF-8 record key",
    )
  }
  match
    (Ok(@utf8.decode(record.key[0:record.key.length()])) catch { e => Err(e) }) {
    Ok(text) => Ok(text)
    Err(_) =>
      Err(
        "merge node '\{node_id}': \{mode} merge requires a non-empty UTF-8 record key",
      )
  }
}

///|
fn barrier_record_to_json(record : @protocol.Record) -> Json {
  let map : Map[String, Json] = {}
  map["k"] = Json::string(base64_encode(record.key))
  map["v"] = Json::string(base64_encode(record.value))
  map["t"] = Json::string(record.timestamp.to_string())
  let headers : Array[Json] = []
  for pair in record.headers {
    let item : Array[Json] = [
      Json::string(base64_encode(pair.0)),
      Json::string(base64_encode(pair.1)),
    ]
    headers.push(Json::array(item))
  }
  map["h"] = Json::array(headers)
  Json::object(map)
}

///|
fn barrier_json_field(
  obj : Map[String, Json],
  field : String,
) -> Result[String, String] {
  match obj.get(field) {
    Some(String(text)) => Ok(text)
    Some(_) => Err("barrier state record field '\{field}' must be a string")
    None => Err("barrier state record is missing '\{field}'")
  }
}

///|
fn barrier_record_from_json(value : Json) -> Result[@protocol.Record, String] {
  let obj = match value {
    Object(obj) => obj
    _ => return Err("barrier state record must be an object")
  }
  let key_text = match barrier_json_field(obj, "k") {
    Ok(text) => text
    Err(e) => return Err(e)
  }
  let key = match decode_base64_ws(key_text) {
    Ok(bytes) => bytes
    Err(_) => return Err("barrier state holds invalid base64 in a record field")
  }
  let value_text = match barrier_json_field(obj, "v") {
    Ok(text) => text
    Err(e) => return Err(e)
  }
  let payload = match decode_base64_ws(value_text) {
    Ok(bytes) => bytes
    Err(_) => return Err("barrier state holds invalid base64 in a record field")
  }
  let ts_text = match barrier_json_field(obj, "t") {
    Ok(text) => text
    Err(e) => return Err(e)
  }
  let timestamp = match
    (Ok(@string.parse_int64(ts_text[0:ts_text.length()])) catch { e => Err(e) }) {
    Ok(n) => n
    Err(_) => return Err("barrier state record timestamp is not an integer")
  }
  let headers : Array[(Bytes, Bytes)] = []
  match obj.get("h") {
    Some(Array(items)) =>
      for item in items {
        match item {
          Array(pair) =>
            if pair.length() != 2 {
              return Err("barrier state record header must be a pair")
            } else {
              let name = match pair[0] {
                String(text) => text
                _ =>
                  return Err(
                    "barrier state record header name must be a string",
                  )
              }
              let header_value = match pair[1] {
                String(text) => text
                _ =>
                  return Err(
                    "barrier state record header value must be a string",
                  )
              }
              let name_bytes = match decode_base64_ws(name) {
                Ok(bytes) => bytes
                Err(_) =>
                  return Err(
                    "barrier state holds invalid base64 in a record field",
                  )
              }
              let value_bytes = match decode_base64_ws(header_value) {
                Ok(bytes) => bytes
                Err(_) =>
                  return Err(
                    "barrier state holds invalid base64 in a record field",
                  )
              }
              headers.push((name_bytes, value_bytes))
            }
          _ => return Err("barrier state record header must be a pair")
        }
      }
    Some(_) => return Err("barrier state record headers must be an array")
    None => ()
  }
  Ok(@protocol.Record::{ timestamp, key, value: payload, headers, })
}

///|
fn encode_barrier_round(round : Array[Array[@protocol.Record]]) -> String {
  let edges : Array[Json] = []
  for records in round {
    let items : Array[Json] = []
    for record in records {
      items.push(barrier_record_to_json(record))
    }
    edges.push(Json::array(items))
  }
  Json::array(edges).stringify()
}

///|
fn decode_barrier_round(
  value : Bytes,
  edge_count : Int32,
) -> Result[Array[Array[@protocol.Record]], String] {
  let text = @utf8.decode_lossy(value)
  let parsed = match
    (Ok(@json.parse(text[0:text.length()])) catch { e => Err(e) }) {
    Ok(json) => json
    Err(_) => return Err("barrier state is not valid JSON")
  }
  let edges = match parsed {
    Array(items) => items
    _ => return Err("barrier state must be an edge-bucket array")
  }
  if edges.length() != edge_count {
    return Err(
      "barrier state has \{edges.length()} edge bucket(s) but the graph has \{edge_count} incoming edge(s)",
    )
  }
  let round : Array[Array[@protocol.Record]] = []
  for edge in edges {
    let items = match edge {
      Array(items) => items
      _ => return Err("barrier state edge bucket must be an array")
    }
    let records : Array[@protocol.Record] = []
    for item in items {
      match barrier_record_from_json(item) {
        Ok(record) => records.push(record)
        Err(e) => return Err(e)
      }
    }
    round.push(records)
  }
  Ok(round)
}

///|
fn keyed_merge_output(
  node_id : String,
  input : Array[@protocol.Record],
) -> Result[Array[@protocol.Record], String] {
  let order : Array[String] = []
  let groups : Map[String, Array[@protocol.Record]] = Map([])
  for record in input {
    let key = match barrier_record_key(record, node_id, "keyed") {
      Ok(key) => key
      Err(e) => return Err(e)
    }
    match groups.get(key) {
      Some(group) => group.push(record)
      None => {
        let group : Array[@protocol.Record] = [record]
        groups[key] = group
        order.push(key)
      }
    }
  }
  let out : Array[@protocol.Record] = []
  for key in order {
    match groups.get(key) {
      Some(group) =>
        for record in group {
          out.push(record)
        }
      None => ()
    }
  }
  Ok(out)
}

///|
/// One batch through a barrier merge: append this batch's records to each
/// key's per-edge round, release fully satisfied keys (all incoming edges
/// have at least one record) in edge-declaration order, and stage the
/// remaining rounds as host state. A key with no record on some incoming
/// edge keeps its whole round buffered across batches/runs; records arriving
/// after a release start the next round.
fn barrier_merge_batch(
  node_id : String,
  prefix : String,
  incoming_edges : Array[Int32],
  edge_records : Array[Array[@protocol.Record]],
  buffer : Map[String, Array[Array[@protocol.Record]]],
  state : StateContext?,
  staged : Array[@operator.StateEntry],
) -> Result[Array[@protocol.Record], String] {
  let edge_count = incoming_edges.length()
  let touched_order : Array[String] = []
  let rounds : Map[String, Array[Array[@protocol.Record]]] = Map([])
  for pos, edge_index in incoming_edges {
    for record in edge_records[edge_index] {
      let key = match barrier_record_key(record, node_id, "barrier") {
        Ok(key) => key
        Err(e) => return Err(e)
      }
      let round = match rounds.get(key) {
        Some(round) => round
        None => {
          let start : Array[Array[@protocol.Record]] = match buffer.get(key) {
            Some(previous) => previous
            None => {
              let fresh : Array[Array[@protocol.Record]] = []
              for _ in 0..<edge_count {
                fresh.push([])
              }
              fresh
            }
          }
          if start.length() != edge_count {
            return Err(
              "merge node '\{node_id}': barrier state has \{start.length()} edge bucket(s) but the graph has \{edge_count} incoming edge(s)",
            )
          }
          rounds[key] = start
          touched_order.push(key)
          start
        }
      }
      round[pos].push(record)
    }
  }
  let out : Array[@protocol.Record] = []
  let updates : Array[@operator.StateEntry] = []
  for key in touched_order {
    let round = match rounds.get(key) {
      Some(round) => round
      None =>
        return Err("merge node '\{node_id}': internal barrier buffer error")
    }
    let mut complete = true
    let mut held = 0
    for pos in 0..<edge_count {
      if round[pos].length() == 0 {
        complete = false
      }
      held += round[pos].length()
    }
    let state_key = barrier_state_key(prefix, key)
    if complete {
      for pos in 0..<edge_count {
        for record in round[pos] {
          out.push(record)
        }
      }
      let was_buffered = buffer.contains(key)
      let _ = buffer.remove(key)
      if was_buffered {
        updates.push(@operator.StateEntry::{
          key: @utf8.encode(state_key),
          value: b"",
        })
      }
    } else {
      if held > GRAPH_BARRIER_MAX_RECORDS_PER_KEY {
        return Err(
          "merge node '\{node_id}': barrier buffer for one key holds more than \{GRAPH_BARRIER_MAX_RECORDS_PER_KEY} record(s); no output was written",
        )
      }
      buffer[key] = round
      updates.push(@operator.StateEntry::{
        key: @utf8.encode(state_key),
        value: @utf8.encode(encode_barrier_round(round)),
      })
    }
  }
  if updates.length() > 0 {
    match state {
      Some(ctx) =>
        match ctx.stage_host(updates) {
          Ok(entries) =>
            for entry in entries {
              staged.push(entry)
            }
          Err(e) => return Err("merge node '\{node_id}': \{e}")
        }
      None =>
        return Err(
          "merge node '\{node_id}': barrier merge requires a state topic",
        )
    }
  }
  Ok(out)
}

///|
fn GraphRuntime::build(
  graph : @pipeline.Graph,
  chains : Array[Array[CompiledNode]],
  state : StateContext?,
  base_scope : String,
  eof_flush : Bool,
) -> Result[GraphRuntime, String] {
  let partitions = if graph.partitions < 1 {
    return Err("graph partitions must be at least 1")
  } else if graph.partitions > @pipeline.GRAPH_MAX_PARTITIONS {
    return Err(
      "graph declares \{graph.partitions} partitions; at most \{@pipeline.GRAPH_MAX_PARTITIONS} are allowed",
    )
  } else {
    graph.partitions
  }
  if chains.length() != partitions {
    return Err(
      "graph declares \{partitions} partition lane(s) but the run compiled \{chains.length()} chain(s)",
    )
  }
  let partition_by = match graph.partition_by {
    None => None
    Some(expr) =>
      if partitions <= 1 {
        return Err("partition_by requires partitions >= 2")
      } else {
        match @transform.compile_partition_by(expr) {
          Ok(compiled) => Some(compiled)
          Err(e) => return Err(e)
        }
      }
  }
  let n = graph.nodes.length()
  let nodes : Array[GraphRuntimeNode] = []
  let mut transform_count = 0
  let mut sink_count = 0
  let mut uses_rights = false
  for i, node in graph.nodes {
    let kind = match node.kind {
      Source =>
        if i != 0 {
          return Err("graph source node must be at index 0")
        } else {
          GSource
        }
      Transform(_) => {
        if transform_count >= chains[0].length() {
          return Err(
            "graph transform count exceeds compiled chain (internal mismatch)",
          )
        }
        let index = transform_count
        transform_count += 1
        match chains[0][index] {
          Join(_, _, _) | AsOf(_, _) => uses_rights = true
          _ => ()
        }
        GTransform(index)
      }
      Merge(mode) =>
        match mode {
          "union" => GMergeUnion
          "keyed" => GMergeKeyed
          "barrier" => GMergeBarrier
          _ =>
            return Err(
              "merge node '\{node.id}': unsupported merge mode '\{mode}'",
            )
        }
      Sink(_) => {
        let index = sink_count
        sink_count += 1
        GSink(index)
      }
    }
    nodes.push(kind)
  }
  for chain in chains {
    if chain.length() != transform_count {
      return Err(
        "compiled chain has \{chain.length()} transform(s), graph has \{transform_count} (internal mismatch)",
      )
    }
  }
  let filters : Array[@transform.RecordTransform?] = []
  for i, edge in graph.edges {
    match edge.when {
      None => filters.push(None)
      Some(expression) =>
        match @transform.compile_record(Some(expression), [], None, None, []) {
          Ok(filter) => filters.push(Some(filter))
          Err(e) => return Err("edge \{edge.from} -> \{edge.to} (#\{i}): \{e}")
        }
    }
  }
  let incoming : Array[Array[Int32]] = []
  let outgoing : Array[Array[Int32]] = []
  for _ in 0..<n {
    incoming.push([])
    outgoing.push([])
  }
  let index_of : Map[String, Int32] = {}
  for i, node in graph.nodes {
    index_of[node.id] = i
  }
  let edge_from : Array[Int32] = []
  let edge_to : Array[Int32] = []
  for i, edge in graph.edges {
    let from = match index_of.get(edge.from) {
      Some(index) => index
      None => return Err("edge #\{i} names unknown source '\{edge.from}'")
    }
    let to = match index_of.get(edge.to) {
      Some(index) => index
      None => return Err("edge #\{i} names unknown target '\{edge.to}'")
    }
    edge_from.push(from)
    edge_to.push(to)
    outgoing[from].push(i)
    incoming[to].push(i)
  }
  // Deterministic topological order (Kahn): node declaration order breaks
  // ties; edges are considered in declaration order.
  let indeg = Array::make(n, 0)
  for to in edge_to {
    indeg[to] = indeg[to] + 1
  }
  let queue : Array[Int32] = []
  for i, degree in indeg {
    if degree == 0 {
      queue.push(i)
    }
  }
  let order : Array[Int32] = []
  let mut head = 0
  while head < queue.length() {
    let current = queue[head]
    head += 1
    order.push(current)
    for edge_index in outgoing[current] {
      let next = edge_to[edge_index]
      let remaining = indeg[next] - 1
      indeg[next] = remaining
      if remaining == 0 {
        queue.push(next)
      }
    }
  }
  if order.length() != n {
    return Err("graph contains a directed cycle")
  }
  // Build one independent instance per lane. Join/as-of state is restored
  // from the state topic under the lane's own node scope; barrier rounds are
  // loaded under the lane's own host-state prefix. An unpartitioned graph has
  // exactly one lane with the historical scope layout (and its errors keep
  // the historical text without a lane prefix).
  let lanes : Array[GraphLaneRuntime] = []
  for lane in 0..<partitions {
    let lane_base = graph_lane_base_scope(base_scope, partitions, lane)
    let lane_label = if partitions > 1 { "lane \{lane}: " } else { "" }
    let scopes : Array[String] = []
    for _i, node in graph.nodes {
      match node.kind {
        Transform(_) => scopes.push("\{lane_base}/dag/\{node.id}")
        _ => scopes.push("")
      }
    }
    for i, node in graph.nodes {
      match node.kind {
        Transform(_) => {
          let chain_index = match nodes[i] {
            GTransform(index) => index
            _ => 0
          }
          let singleton : Array[CompiledNode] = [chains[lane][chain_index]]
          match load_join_states(singleton, state, scopes[i]) {
            Ok(_) => ()
            Err(e) => return Err("\{lane_label}\{e}")
          }
          match load_asof_states(singleton, state, scopes[i]) {
            Ok(_) => ()
            Err(e) => return Err("\{lane_label}\{e}")
          }
          chains[lane][chain_index] = singleton[0]
        }
        _ => ()
      }
    }
    let barrier_buffers : Array[Map[String, Array[Array[@protocol.Record]]]] = []
    for _ in 0..<n {
      let empty : Map[String, Array[Array[@protocol.Record]]] = Map([])
      barrier_buffers.push(empty)
    }
    for i, _node in graph.nodes {
      match nodes[i] {
        GMergeBarrier => {
          let prefix = barrier_state_prefix(lane_base, i)
          let entries : Array[(String, Bytes)] = match state {
            Some(ctx) => ctx.entries_with_prefix(prefix)
            None =>
              return Err(
                "\{lane_label}merge node '\{graph.nodes[i].id}': barrier merge requires a state topic",
              )
          }
          let edge_count = incoming[i].length()
          for entry in entries {
            let (state_key, value) = entry
            let key = match barrier_key_from_state_key(prefix, state_key) {
              Ok(key) => key
              Err(e) =>
                return Err(
                  "\{lane_label}merge node '\{graph.nodes[i].id}': \{e}",
                )
            }
            let round = match decode_barrier_round(value, edge_count) {
              Ok(round) => round
              Err(e) =>
                return Err(
                  "\{lane_label}merge node '\{graph.nodes[i].id}': \{e}",
                )
            }
            let mut held = 0
            for bucket in round {
              held += bucket.length()
            }
            if held > GRAPH_BARRIER_MAX_RECORDS_PER_KEY {
              return Err(
                "\{lane_label}merge node '\{graph.nodes[i].id}': barrier state holds more than \{GRAPH_BARRIER_MAX_RECORDS_PER_KEY} record(s) for one key",
              )
            }
            barrier_buffers[i][key] = round
          }
        }
        _ => ()
      }
    }
    lanes.push(GraphLaneRuntime::{
      chain: chains[lane],
      scopes,
      barrier_buffers,
    })
  }
  Ok(GraphRuntime::{
    graph,
    nodes,
    filters,
    incoming,
    outgoing,
    order,
    sink_count,
    transform_count,
    eof_flush,
    base_scope,
    partitions,
    partition_by,
    uses_rights,
    lanes,
  })
}

///|
fn edge_matches(
  filter : @transform.RecordTransform?,
  record : @protocol.Record,
) -> Result[Bool, String] {
  match filter {
    None => Ok(true)
    Some(rt) =>
      match @transform.apply_record(rt, record) {
        Ok(rows) => Ok(rows.length() > 0)
        Err(e) => Err(e)
      }
  }
}

///|
/// Applies one batch to one lane's full graph instance. The graph structure
/// (nodes, edges, compiled edge conditions, order) is shared read-only; the
/// lane owns its compiled chain (join/as-of and guest/builtin state), its
/// node scopes and its barrier buffers. `lane_base_scope` is the parent of
/// every node scope and DLQ scope for this lane (the historical `base_scope`
/// for an unpartitioned graph).
fn apply_graph_lane(
  graph : @pipeline.Graph,
  nodes : Array[GraphRuntimeNode],
  filters : Array[@transform.RecordTransform?],
  incoming : Array[Array[Int32]],
  outgoing : Array[Array[Int32]],
  order : Array[Int32],
  sink_count : Int32,
  eof_flush : Bool,
  lane : GraphLaneRuntime,
  lane_base_scope : String,
  pulled : Array[@protocol.Record],
  rights : Map[String, Array[@protocol.Record]],
  finish : Bool,
  timed : Bool,
  watermark : Int64?,
  state : StateContext?,
) -> Result[GraphAppliedBatch, String] {
  let n = graph.nodes.length()
  let sink_records : Array[Array[@protocol.Record]] = []
  for _ in 0..<sink_count {
    sink_records.push([])
  }
  let edge_records : Array[Array[@protocol.Record]] = []
  for _ in 0..<graph.edges.length() {
    edge_records.push([])
  }
  let staged : Array[@operator.StateEntry] = []
  let dead_letters : Array[@protocol.Record] = []
  let node_ms : Array[Int64] = []
  let mut dropped = 0L
  let dropped_counts : Array[Int64] = Array::make(n, 0L)
  let dropped_records : Array[GraphDroppedRecord] = []
  let edge_match_counts : Array[Int64] = Array::make(graph.edges.length(), 0L)
  let edge_rejection_counts : Array[Int64] = Array::make(
    graph.edges.length(),
    0L,
  )
  let edge_drop_counts : Array[Int64] = Array::make(graph.edges.length(), 0L)
  let finish_windows = finish && eof_flush
  for current in order {
    let input : Array[@protocol.Record] = []
    if current == 0 {
      for record in pulled {
        input.push(record)
      }
    } else {
      for edge_index in incoming[current] {
        for record in edge_records[edge_index] {
          input.push(record)
        }
      }
    }
    let mut output : Array[@protocol.Record] = []
    match nodes[current] {
      GSource => output = input
      GMergeUnion => output = input
      GMergeKeyed =>
        match keyed_merge_output(graph.nodes[current].id, input) {
          Ok(records) => output = records
          Err(e) => return Err(e)
        }
      GMergeBarrier =>
        match
          barrier_merge_batch(
            graph.nodes[current].id,
            barrier_state_prefix(lane_base_scope, current),
            incoming[current],
            edge_records,
            lane.barrier_buffers[current],
            state,
            staged,
          ) {
          Ok(records) => output = records
          Err(e) => return Err(e)
        }
      GSink(index) => sink_records[index] = input
      GTransform(chain_index) => {
        let singleton : Array[CompiledNode] = [lane.chain[chain_index]]
        let node_scope = lane.scopes[current]
        let node_name = graph.nodes[current].id
        let applied = match
          apply_nodes_watermark(
            singleton,
            input,
            state,
            Some(rights),
            finish,
            node_scope,
            node_scope,
            watermark,
            finish_windows,
            timed,
          ) {
          Ok(batch) => batch
          Err(e) => return Err("node '\{node_name}': \{e}")
        }
        lane.chain[chain_index] = singleton[0]
        output = applied.records
        for entry in applied.staged {
          staged.push(entry)
        }
        for record in applied.dead_letters {
          dead_letters.push(record)
        }
        for elapsed in applied.node_ms {
          node_ms.push(elapsed)
        }
      }
    }
    // Route this node's output along its outgoing edges. A record that
    // matches no edge is dropped and counted; first-match stops at the
    // first true edge, all delivers to every true edge.
    for record in output {
      let mut matched = false
      for edge_index in outgoing[current] {
        let matches = match edge_matches(filters[edge_index], record) {
          Ok(value) => value
          Err(e) =>
            return Err(
              "edge '\{graph.nodes[current].id}' outgoing condition: \{e}",
            )
        }
        if matches {
          matched = true
          edge_match_counts[edge_index] = edge_match_counts[edge_index] + 1L
          edge_records[edge_index].push(record)
          if graph.routing is FirstMatch {
            break
          }
        } else {
          edge_rejection_counts[edge_index] = edge_rejection_counts[edge_index] +
            1L
        }
      }
      if !matched {
        dropped += 1L
        dropped_counts[current] = dropped_counts[current] + 1L
        for edge_index in outgoing[current] {
          edge_drop_counts[edge_index] = edge_drop_counts[edge_index] + 1L
        }
        if graph.on_no_match is DeadLetter {
          let node_id = graph.nodes[current].id
          dropped_records.push(GraphDroppedRecord::{
            node_index: current,
            node_id,
            node_scope: "\{lane_base_scope}/dag/\{node_id}",
            record,
          })
        }
      }
    }
  }
  let dropped_by_node : Array[(Int32, String, Int64)] = []
  for i, count in dropped_counts {
    if count > 0L {
      dropped_by_node.push((i, graph.nodes[i].id, count))
    }
  }
  let barrier_pending : Array[(Int32, String, Int64, Int64)] = []
  for i, node in graph.nodes {
    match nodes[i] {
      GMergeBarrier => {
        let mut keys = 0L
        let mut records = 0L
        for _key, round in lane.barrier_buffers[i] {
          keys += 1L
          for bucket in round {
            records += bucket.length().to_int64()
          }
        }
        if keys > 0L {
          barrier_pending.push((i, node.id, keys, records))
        }
      }
      _ => ()
    }
  }
  Ok(GraphAppliedBatch::{
    sink_records,
    staged,
    dead_letters,
    node_ms,
    dropped,
    dropped_by_node,
    dropped_records,
    edge_matches: edge_match_counts,
    edge_rejections: edge_rejection_counts,
    edge_drops: edge_drop_counts,
    barrier_pending,
  })
}

///|
/// Selects the lane for one record. Without `partition_by`, lane 0 is the
/// empty-key lane and non-empty keys hash by raw bytes; with a compiled
/// expression, the JSON text of its value is hashed. Any evaluation error or
/// null result is fail-closed (the batch aborts before sinks or state commit).
fn GraphRuntime::partition_lane(
  self : GraphRuntime,
  record : @protocol.Record,
) -> Result[Int32, String] {
  match self.partition_by {
    None => Ok(@pipeline.graph_partition_of(record.key, self.partitions))
    Some(expression) =>
      match @transform.partition_by_text(expression, record) {
        Ok(text) =>
          Ok(@pipeline.graph_partition_of(@utf8.encode(text), self.partitions))
        Err(e) => Err(e)
      }
  }
}

///|
/// Applies one source batch to the whole graph. State entries from every
/// lane/branch are returned together; the caller commits them only after all
/// sinks have flushed (at-least-once, no cross-branch atomicity claim). For a
/// partitioned graph each lane runs its own full graph instance on its subset;
/// sinks are concatenated in lane order (0..N-1), while all counters, drops,
/// `node_ms` (summed per transform) and barrier-pending figures are aggregated
/// across lanes so the telemetry/metrics shape stays one batch.
fn GraphRuntime::apply(
  self : GraphRuntime,
  pulled : Array[@protocol.Record],
  rights : Map[String, Array[@protocol.Record]],
  finish : Bool,
  timed : Bool,
  watermark : Int64?,
  state : StateContext?,
) -> Result[GraphAppliedBatch, String] {
  if self.partitions <= 1 {
    return apply_graph_lane(
      self.graph,
      self.nodes,
      self.filters,
      self.incoming,
      self.outgoing,
      self.order,
      self.sink_count,
      self.eof_flush,
      self.lanes[0],
      self.base_scope,
      pulled,
      rights,
      finish,
      timed,
      watermark,
      state,
    )
  }
  let partitions = self.partitions
  let buckets : Array[Array[@protocol.Record]] = []
  for _ in 0..<partitions {
    buckets.push([])
  }
  for record in pulled {
    let lane = match self.partition_lane(record) {
      Ok(lane) => lane
      Err(e) => return Err(e)
    }
    buckets[lane].push(record)
  }
  let rights_buckets : Array[Map[String, Array[@protocol.Record]]] = []
  let rights_nonempty : Array[Bool] = []
  for _ in 0..<partitions {
    let empty : Map[String, Array[@protocol.Record]] = Map([])
    rights_buckets.push(empty)
    rights_nonempty.push(false)
  }
  if self.uses_rights {
    for name, records in rights {
      for record in records {
        let lane = match self.partition_lane(record) {
          Ok(lane) => lane
          Err(e) => return Err(e)
        }
        rights_nonempty[lane] = true
        match rights_buckets[lane].get(name) {
          Some(existing) => existing.push(record)
          None => rights_buckets[lane][name] = [record]
        }
      }
    }
  }
  // A batch with a watermark or finish control must reach EVERY lane so TTL /
  // windows / barrier pending state advance even on lanes with no records.
  // Without a control, lanes with neither primary nor right-side records are
  // a no-op and are skipped.
  let run_all = finish || watermark is Some(_)
  let node_count = self.graph.nodes.length()
  let sink_records : Array[Array[@protocol.Record]] = []
  for _ in 0..<self.sink_count {
    sink_records.push([])
  }
  let edge_count = self.graph.edges.length()
  let edge_matches : Array[Int64] = Array::make(edge_count, 0L)
  let edge_rejections : Array[Int64] = Array::make(edge_count, 0L)
  let edge_drops : Array[Int64] = Array::make(edge_count, 0L)
  let dropped_counts : Array[Int64] = Array::make(node_count, 0L)
  let pending_keys : Array[Int64] = Array::make(node_count, 0L)
  let pending_records : Array[Int64] = Array::make(node_count, 0L)
  let staged : Array[@operator.StateEntry] = []
  let dead_letters : Array[@protocol.Record] = []
  let dropped_records : Array[GraphDroppedRecord] = []
  let node_ms : Array[Int64] = if timed {
    Array::make(self.transform_count, 0L)
  } else {
    []
  }
  let mut dropped = 0L
  for lane in 0..<partitions {
    if !run_all && buckets[lane].length() == 0 && !rights_nonempty[lane] {
      continue
    }
    let lane_base = graph_lane_base_scope(self.base_scope, partitions, lane)
    let batch = match
      apply_graph_lane(
        self.graph,
        self.nodes,
        self.filters,
        self.incoming,
        self.outgoing,
        self.order,
        self.sink_count,
        self.eof_flush,
        self.lanes[lane],
        lane_base,
        buckets[lane],
        rights_buckets[lane],
        finish,
        timed,
        watermark,
        state,
      ) {
      Ok(batch) => batch
      Err(e) => return Err("partition lane \{lane}: \{e}")
    }
    for s in 0..<self.sink_count {
      for record in batch.sink_records[s] {
        sink_records[s].push(record)
      }
    }
    for entry in batch.staged {
      staged.push(entry)
    }
    for record in batch.dead_letters {
      dead_letters.push(record)
    }
    for record in batch.dropped_records {
      dropped_records.push(record)
    }
    if timed {
      for i, elapsed in batch.node_ms {
        node_ms[i] = node_ms[i] + elapsed
      }
    }
    dropped += batch.dropped
    for item in batch.dropped_by_node {
      let (node_index, _node_id, count) = item
      dropped_counts[node_index] = dropped_counts[node_index] + count
    }
    for item in batch.barrier_pending {
      let (node_index, _node_id, keys, records) = item
      pending_keys[node_index] = pending_keys[node_index] + keys
      pending_records[node_index] = pending_records[node_index] + records
    }
    for i, count in batch.edge_matches {
      edge_matches[i] = edge_matches[i] + count
    }
    for i, count in batch.edge_rejections {
      edge_rejections[i] = edge_rejections[i] + count
    }
    for i, count in batch.edge_drops {
      edge_drops[i] = edge_drops[i] + count
    }
  }
  let dropped_by_node : Array[(Int32, String, Int64)] = []
  for i, count in dropped_counts {
    if count > 0L {
      dropped_by_node.push((i, self.graph.nodes[i].id, count))
    }
  }
  let barrier_pending : Array[(Int32, String, Int64, Int64)] = []
  for i, keys in pending_keys {
    if keys > 0L || pending_records[i] > 0L {
      barrier_pending.push(
        (i, self.graph.nodes[i].id, keys, pending_records[i]),
      )
    }
  }
  Ok(GraphAppliedBatch::{
    sink_records,
    staged,
    dead_letters,
    node_ms,
    dropped,
    dropped_by_node,
    dropped_records,
    edge_matches,
    edge_rejections,
    edge_drops,
    barrier_pending,
  })
}
