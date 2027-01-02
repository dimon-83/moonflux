// SPDX-License-Identifier: Apache-2.0
// B2: the graph runtime for non-atomic DAGs. It reuses the existing
// compiled transform nodes, StateContext, watermark control channel and
// connectors; only routing, branch ordering and per-node state scopes are
// new. The legacy linear BatchDelivery path is untouched.
//
// Semantics in this slice:
//   * nodes execute in topological order; a record entering a node is the
//     union of the incoming edges' records in edge-declaration order;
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
priv enum GraphRuntimeNode {
  GSource
  GTransform(Int32)
  GMerge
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
}

///|
priv struct GraphRuntime {
  graph : @pipeline.Graph
  /// The same compiled-node array the delivery owns; join/as-of state
  /// restoration writes back into it.
  chain : Array[CompiledNode]
  nodes : Array[GraphRuntimeNode]
  /// Per-node state namespace passed as both pipeline name and state scope
  /// to the existing singleton-chain application path.
  scopes : Array[String]
  /// Compiled edge conditions, aligned with graph.edges (None = always).
  filters : Array[@transform.RecordTransform?]
  incoming : Array[Array[Int32]]
  outgoing : Array[Array[Int32]]
  order : Array[Int32]
  sink_count : Int32
  eof_flush : Bool
  /// Pipeline/state scope used to derive `{base_scope}/dag/{node}` for every
  /// node (same string as transform state scopes, and the graph DLQ scope).
  base_scope : String
}

///|
fn GraphRuntime::build(
  graph : @pipeline.Graph,
  chain : Array[CompiledNode],
  state : StateContext?,
  base_scope : String,
  eof_flush : Bool,
) -> Result[GraphRuntime, String] {
  let n = graph.nodes.length()
  let nodes : Array[GraphRuntimeNode] = []
  let scopes : Array[String] = []
  let mut transform_count = 0
  let mut sink_count = 0
  for i, node in graph.nodes {
    let (kind, scope) = match node.kind {
      Source =>
        if i != 0 {
          return Err("graph source node must be at index 0")
        } else {
          (GSource, "")
        }
      Transform(_) => {
        if transform_count >= chain.length() {
          return Err(
            "graph transform count exceeds compiled chain (internal mismatch)",
          )
        }
        let scope = "\{base_scope}/dag/\{node.id}"
        transform_count += 1
        (GTransform(transform_count - 1), scope)
      }
      Merge(_) => (GMerge, "")
      Sink(_) => {
        let index = sink_count
        sink_count += 1
        (GSink(index), "")
      }
    }
    nodes.push(kind)
    scopes.push(scope)
  }
  if transform_count != chain.length() {
    return Err(
      "compiled chain has \{chain.length()} transform(s), graph has \{transform_count} (internal mismatch)",
    )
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
  // Restore join/as-of host state for each transform node under its own
  // branch namespace. The shared compiled array is updated in place so the
  // restored state is the one the first batch uses.
  for i, node in graph.nodes {
    match node.kind {
      Transform(_) => {
        let chain_index = match nodes[i] {
          GTransform(index) => index
          _ => 0
        }
        let singleton : Array[CompiledNode] = [chain[chain_index]]
        match load_join_states(singleton, state, scopes[i]) {
          Ok(_) => ()
          Err(e) => return Err(e)
        }
        match load_asof_states(singleton, state, scopes[i]) {
          Ok(_) => ()
          Err(e) => return Err(e)
        }
        chain[chain_index] = singleton[0]
      }
      _ => ()
    }
  }
  Ok(GraphRuntime::{
    graph,
    chain,
    nodes,
    scopes,
    filters,
    incoming,
    outgoing,
    order,
    sink_count,
    eof_flush,
    base_scope,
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
/// Applies one source batch to the whole graph. State entries from every
/// branch are returned together; the caller commits them only after all
/// sinks have flushed (at-least-once, no cross-branch atomicity claim).
fn GraphRuntime::apply(
  self : GraphRuntime,
  pulled : Array[@protocol.Record],
  rights : Map[String, Array[@protocol.Record]],
  finish : Bool,
  timed : Bool,
  watermark : Int64?,
  state : StateContext?,
) -> Result[GraphAppliedBatch, String] {
  let n = self.graph.nodes.length()
  let sink_records : Array[Array[@protocol.Record]] = []
  for _ in 0..<self.sink_count {
    sink_records.push([])
  }
  let edge_records : Array[Array[@protocol.Record]] = []
  for _ in 0..<self.graph.edges.length() {
    edge_records.push([])
  }
  let staged : Array[@operator.StateEntry] = []
  let dead_letters : Array[@protocol.Record] = []
  let node_ms : Array[Int64] = []
  let mut dropped = 0L
  let dropped_counts : Array[Int64] = Array::make(n, 0L)
  let dropped_records : Array[GraphDroppedRecord] = []
  let edge_match_counts : Array[Int64] = Array::make(
    self.graph.edges.length(),
    0L,
  )
  let edge_rejection_counts : Array[Int64] = Array::make(
    self.graph.edges.length(),
    0L,
  )
  let edge_drop_counts : Array[Int64] = Array::make(
    self.graph.edges.length(),
    0L,
  )
  let finish_windows = finish && self.eof_flush
  for current in self.order {
    let input : Array[@protocol.Record] = []
    if current == 0 {
      for record in pulled {
        input.push(record)
      }
    } else {
      for edge_index in self.incoming[current] {
        for record in edge_records[edge_index] {
          input.push(record)
        }
      }
    }
    let mut output : Array[@protocol.Record] = []
    match self.nodes[current] {
      GSource => output = input
      GMerge => output = input
      GSink(index) => sink_records[index] = input
      GTransform(chain_index) => {
        let singleton : Array[CompiledNode] = [self.chain[chain_index]]
        let node_scope = self.scopes[current]
        let node_name = self.graph.nodes[current].id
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
        self.chain[chain_index] = singleton[0]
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
      for edge_index in self.outgoing[current] {
        let matches = match edge_matches(self.filters[edge_index], record) {
          Ok(value) => value
          Err(e) =>
            return Err(
              "edge '\{self.graph.nodes[current].id}' outgoing condition: \{e}",
            )
        }
        if matches {
          matched = true
          edge_match_counts[edge_index] = edge_match_counts[edge_index] + 1L
          edge_records[edge_index].push(record)
          if self.graph.routing is FirstMatch {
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
        for edge_index in self.outgoing[current] {
          edge_drop_counts[edge_index] = edge_drop_counts[edge_index] + 1L
        }
        if self.graph.on_no_match is DeadLetter {
          let node_id = self.graph.nodes[current].id
          dropped_records.push(GraphDroppedRecord::{
            node_index: current,
            node_id,
            node_scope: "\{self.base_scope}/dag/\{node_id}",
            record,
          })
        }
      }
    }
  }
  let dropped_by_node : Array[(Int32, String, Int64)] = []
  for i, count in dropped_counts {
    if count > 0L {
      dropped_by_node.push((i, self.graph.nodes[i].id, count))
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
  })
}
