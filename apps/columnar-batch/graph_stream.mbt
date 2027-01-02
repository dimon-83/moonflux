// SPDX-License-Identifier: Apache-2.0
// Columnar graph fast path for `pipeline run` on an opt-in `spec.graph`.
//
// The row graph runtime stays the semantic authority. This executor covers a
// documented subset of the static DAG:
//
//   * stateless mbel-record transforms and the same stateful builtins the
//     linear columnar path supports (std.analytic lag/acc_sum, std.timeseries
//     epoch_ms EWMA, count-window std.aggregate rolling/stats-free configs);
//   * edge_routing first-match and all, with mbel boolean edge conditions
//     evaluated over typed columns;
//   * merge union and keyed (keyed grouping is a row reorder); barrier merge
//     uses durable host state and stays on the row engine;
//   * multiple sinks and the on_no_match drop/dead_letter policy (dropped
//     records are returned so the host writes the same DLQ envelope).
//
// Everything else is refused by `plan_graph_stream`: auto mode falls back to
// the row engine for the whole batch before any state is staged, and an
// explicit `--engine columnar` run reports the refusal by name.

///|
pub(all) struct GraphStreamBatch {
  sink_records : Array[Array[@protocol.Record]]
  state_updates : Array[StreamStateUpdate]
  node_ms : Array[Int64]
  dropped : Int64
  dropped_by_node : Array[(Int32, String, Int64)]
  edge_matches : Array[Int64]
  edge_rejections : Array[Int64]
  edge_drops : Array[Int64]
}

///|
priv enum GraphPlanNode {
  GSource
  GTransform(StreamNode)
  GMergeUnion
  GMergeKeyed
  GSink(Int32)
}

///|
priv enum GraphEdgePlan {
  GAlways
  GCondition(String)
}

///|
pub struct GraphStreamPlan {
  priv nodes : Array[GraphPlanNode]
  priv node_ids : Array[String]
  priv edges : Array[GraphEdgePlan]
  priv incoming : Array[Array[Int32]]
  priv outgoing : Array[Array[Int32]]
  priv order : Array[Int32]
  priv sink_count : Int32
  priv transform_count : Int32
  priv first_match : Bool
}

///|
fn graph_plan_stream_transform(
  node_id : String,
  tr : @spec.TransformSpec,
) -> Result[StreamNode, String] {
  match tr {
    @spec.RecordTransform(rs) => {
      if rs.on_error != "fail" {
        return Err(
          "graph node '\{node_id}': mbel-record on_error='\{rs.on_error}' is not supported by columnar graph execution (only on_error='fail')",
        )
      }
      if rs.functions != "" {
        return Err(
          "graph node '\{node_id}': function set '\{rs.functions}' is not supported by columnar graph execution",
        )
      }
      if rs.unnest is Some(_) {
        return Err(
          "graph node '\{node_id}': unnest is not supported by columnar graph execution",
        )
      }
      match validate_record_exprs(0, rs, false) {
        Ok(_) => ()
        Err(e) =>
          return Err(
            "graph node '\{node_id}': columnar graph expression rejected: \{e}",
          )
      }
      Ok(StreamNode::Record(rs))
    }
    @spec.BuiltinTransform(op, config) => {
      let base = match base_operator(op) {
        Ok(b) => b
        Err(e) => return Err("graph node '\{node_id}': \{e}")
      }
      match validate_builtin(op, config) {
        Ok(_) => ()
        Err(e) => return Err("graph node '\{node_id}': \{e}")
      }
      let bytes = @utf8.encode(config)
      match base {
        "std.analytic" => {
          let cfg = match @an_logic.analytic_parse_config(bytes) {
            Ok(c) => c
            Err(e) => return Err("graph node '\{node_id}': \{e}")
          }
          if cfg.key_ttl_ms > 0L {
            return Err(
              "graph node '\{node_id}': std.analytic key_ttl_ms needs watermark expiry; the row engine owns it",
            )
          }
          Ok(StreamNode::Analytic(cfg))
        }
        "std.timeseries" => {
          let cfg = match @ts_logic.timeseries_parse_config(bytes) {
            Ok(c) => c
            Err(e) => return Err("graph node '\{node_id}': \{e}")
          }
          if cfg.time_format != "epoch_ms" {
            return Err(
              "graph node '\{node_id}': columnar graph timeseries supports time_format='epoch_ms' only",
            )
          }
          Ok(StreamNode::Timeseries(cfg))
        }
        "std.aggregate" => {
          let cfg = match @agg_logic.aggregate_parse_config(bytes) {
            Ok(c) => c
            Err(e) => return Err("graph node '\{node_id}': \{e}")
          }
          if !stream_agg_uses_rolling(cfg) && !stream_agg_stats_free(cfg) {
            return Err(
              "graph node '\{node_id}': columnar graph aggregate supports count-window rolling aggregates and the stats-free collect/last_value/count path; other stats-based count configs use the row engine",
            )
          }
          Ok(StreamNode::Aggregate(cfg))
        }
        other =>
          return Err(
            "graph node '\{node_id}': operator '\{other}' is not supported by columnar graph execution",
          )
      }
    }
    _ =>
      return Err(
        "graph node '\{node_id}': this transform type is not supported by columnar graph execution (only mbel-record and std.aggregate/std.analytic/std.timeseries builtins)",
      )
  }
}

///|
/// Builds a columnar graph plan, or names why this graph stays on the row
/// engine. The graph is already validated by the parser; this plan only
/// decides the execution subset, so a refusal is not a spec error.
pub fn plan_graph_stream(
  spec : @spec.PipelineSpec,
  graph : @pipeline.Graph,
) -> Result[GraphStreamPlan, String] {
  if graph.partitions > 1 {
    return Err(
      "partitioned graph execution (partitions > 1) is only available on the row graph engine; auto falls back to row and --engine columnar refuses it",
    )
  }
  if spec.watermark_idle_ms is Some(_) ||
    spec.watermark_eof_flush ||
    spec.watermark_event_time is Some(_) {
    return Err(
      "columnar graph execution does not implement the host watermark / EOF / event-time watermark control channel (watermark.idle_ms, watermark.eof_flush or watermark.event_time)",
    )
  }
  let nodes : Array[GraphPlanNode] = []
  let node_ids : Array[String] = []
  let reconstructing : Array[Bool] = []
  let mut transform_count = 0
  let mut sink_count = 0
  let mut stateful = false
  for i, node in graph.nodes {
    match node.kind {
      @pipeline.Source =>
        if i != 0 {
          return Err("graph source node must be at index 0")
        } else {
          reconstructing.push(false)
          nodes.push(GSource)
        }
      @pipeline.Transform(tr) => {
        let sn = match graph_plan_stream_transform(node.id, tr) {
          Ok(sn) => sn
          Err(e) => return Err(e)
        }
        match sn {
          StreamNode::Record(rs) =>
            if rs.project.length() > 0 {
              reconstructing.push(true)
            } else {
              reconstructing.push(false)
            }
          _ => {
            stateful = true
            reconstructing.push(true)
          }
        }
        nodes.push(GTransform(sn))
        transform_count += 1
      }
      @pipeline.Merge(mode) =>
        match mode {
          "union" => {
            reconstructing.push(false)
            nodes.push(GMergeUnion)
          }
          "keyed" => {
            reconstructing.push(false)
            nodes.push(GMergeKeyed)
          }
          "barrier" =>
            return Err(
              "graph node '\{node.id}': barrier merge uses durable host state and is not supported by columnar graph execution; use the row engine",
            )
          other =>
            return Err(
              "graph node '\{node.id}': unsupported merge mode '\{other}'",
            )
        }
      @pipeline.Sink(_) => {
        reconstructing.push(false)
        nodes.push(GSink(sink_count))
        sink_count += 1
      }
    }
    node_ids.push(node.id)
  }
  if transform_count == 0 {
    return Err(
      "columnar graph execution needs at least one transform node (source-to-sink graphs use the row engine)",
    )
  }
  if stateful && spec.state is None {
    return Err(
      "columnar graph execution stateful nodes need a state topic (spec.state)",
    )
  }
  let first_match = match graph.routing {
    @pipeline.FirstMatch => true
    @pipeline.All => false
  }
  // The DLQ envelope preserves the routing node's original record bytes;
  // reconstructing rows from typed columns is not byte-identical, so
  // dead_letter graphs stay on the row engine (auto falls back per batch).
  match graph.on_no_match {
    @pipeline.DeadLetter =>
      return Err(
        "graph uses on_no_match=dead_letter: the DLQ envelope preserves original record bytes, so this graph stays on the row engine",
      )
    @pipeline.Drop => ()
  }
  let index_of : Map[String, Int32] = Map([])
  for i, node in graph.nodes {
    index_of[node.id] = i
  }
  let edge_plans : Array[GraphEdgePlan] = []
  let edge_from : Array[Int32] = []
  let edge_to : Array[Int32] = []
  for i, edge in graph.edges {
    match edge.when {
      None => edge_plans.push(GAlways)
      Some(source) => {
        let ast = match parse_ast(source) {
          Ok(ast) => ast
          Err(e) =>
            return Err(
              "graph edge '\{edge.from}' -> '\{edge.to}' (#\{i}): \{e}",
            )
        }
        if !expr_is_boolean(ast) {
          return Err(
            "graph edge '\{edge.from}' -> '\{edge.to}' (#\{i}): columnar graph execution requires a boolean comparison/ternary edge condition",
          )
        }
        edge_plans.push(GCondition(source))
      }
    }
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
  }
  let n = nodes.length()
  let incoming : Array[Array[Int32]] = []
  let outgoing : Array[Array[Int32]] = []
  for _ in 0..<n {
    incoming.push([])
    outgoing.push([])
  }
  for i, _edge in graph.edges {
    let from = edge_from[i]
    let to = edge_to[i]
    outgoing[from].push(i)
    incoming[to].push(i)
  }
  // Deterministic Kahn order, matching the row graph runtime (node
  // declaration order breaks ties, edges are considered in declaration order).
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
  // Columnar output is reconstructed from typed columns. The row engine keeps
  // the original value bytes for a filter/key-only mbel-record (or a merge of
  // such branches), so a graph whose sink can receive an unreconstructed path
  // must stay on the row engine to preserve byte-identical output. Every
  // source-to-sink path therefore needs a value-reconstructing transform
  // (mbel-record with project, or a stateful builtin).
  let unreconstructed = Array::make(n, false)
  unreconstructed[0] = true
  for current in order {
    let out_unreconstructed = if reconstructing[current] {
      false
    } else {
      unreconstructed[current]
    }
    if out_unreconstructed {
      for edge_index in outgoing[current] {
        let child = edge_to[edge_index]
        unreconstructed[child] = true
      }
    }
  }
  for i, _node in nodes {
    match nodes[i] {
      GSink(_) =>
        if unreconstructed[i] {
          return Err(
            "columnar graph execution needs a value-reconstructing transform (mbel-record with project, or a stateful builtin) on every path to every sink; pass-through filters/key-only branches keep original record bytes in the row engine",
          )
        }
      _ => ()
    }
  }
  Ok(GraphStreamPlan::{
    nodes,
    node_ids,
    edges: edge_plans,
    incoming,
    outgoing,
    order,
    sink_count,
    transform_count,
    first_match,
  })
}

///|
fn empty_graph_table() -> Table {
  Table::{
    n: 0,
    names: [],
    cols: [],
    keys: [],
    key_bytes: [],
    ts: [],
    headers: [],
  }
}

///|
/// Concatenates the tables arriving on a node's incoming edges, in edge
/// declaration order. Empty inputs contribute no rows. Converging branches
/// must have the same column names and kinds; a mismatch refuses the columnar
/// batch so auto mode can re-run it on the row engine.
fn concat_graph_tables(
  tables : Array[Table],
  node_id : String,
) -> Result[Table, String] {
  let nonempty : Array[Table] = []
  for t in tables {
    if t.n > 0 {
      nonempty.push(t)
    }
  }
  if nonempty.length() == 0 {
    return Ok(empty_graph_table())
  }
  if nonempty.length() == 1 {
    return Ok(nonempty[0])
  }
  let first = nonempty[0]
  let mismatch = "graph node '\{node_id}': columnar graph execution requires identical column schemas across incoming branches; use the row engine"
  for t in nonempty {
    if t.names.length() != first.names.length() {
      return Err(mismatch)
    }
    for j, name in first.names {
      if t.names[j] != name {
        return Err(mismatch)
      }
    }
  }
  let mut total = 0
  for t in nonempty {
    total += t.n
  }
  let cols : Array[Col] = []
  for j, _name in first.names {
    match first.cols[j] {
      Col::Num(_fv, _fok) => {
        let v : Array[Double] = Array::make(total, 0.0)
        let ok : Array[Bool] = Array::make(total, false)
        let mut pos = 0
        for t in nonempty {
          match t.cols[j] {
            Col::Num(tv, tok) =>
              for i in 0..<t.n {
                v[pos] = tv[i]
                ok[pos] = tok[i]
                pos += 1
              }
            _ => return Err(mismatch)
          }
        }
        cols.push(Col::Num(v, ok))
      }
      Col::Str(_fs) => {
        let values : Array[String] = Array::make(total, "")
        let mut pos = 0
        for t in nonempty {
          match t.cols[j] {
            Col::Str(ts) =>
              for i in 0..<t.n {
                values[pos] = ts[i]
                pos += 1
              }
            _ => return Err(mismatch)
          }
        }
        cols.push(Col::Str(values))
      }
      Col::Arr(_fa) => {
        let values : Array[Array[Double]] = Array::make(total, [])
        let mut pos = 0
        for t in nonempty {
          match t.cols[j] {
            Col::Arr(ta) =>
              for i in 0..<t.n {
                values[pos] = ta[i]
                pos += 1
              }
            _ => return Err(mismatch)
          }
        }
        cols.push(Col::Arr(values))
      }
    }
  }
  let keys : Array[String] = []
  let key_bytes : Array[Bytes] = []
  let ts : Array[Int64] = []
  let headers : Array[Array[(Bytes, Bytes)]] = []
  for t in nonempty {
    for i in 0..<t.n {
      keys.push(t.keys[i])
      key_bytes.push(t.key_bytes[i])
      ts.push(t.ts[i])
      headers.push(t.headers[i])
    }
  }
  Ok(Table::{
    n: total,
    names: first.names,
    cols,
    keys,
    key_bytes,
    ts,
    headers,
  })
}

///|
/// Evaluates one edge condition over a typed table. The same boolean subset
/// as the columnar filter kernel; unsupported shapes return an error and the
/// host falls back to the row engine.
fn columnar_edge_mask(
  table : Table,
  source : String,
) -> Result[Array[Bool], String] {
  let ast = match parse_ast(source) {
    Ok(ast) => ast
    Err(e) => return Err(e)
  }
  if !expr_is_boolean(ast) {
    return Err(
      "columnar graph execution requires a boolean comparison/ternary edge condition",
    )
  }
  let prog = match compile_numeric_ast(table, ast) {
    Ok(prog) => prog
    Err(e) => return Err(e)
  }
  let (values, ok) = match eval_program_all(prog, table) {
    Ok(pair) => pair
    Err(e) => return Err(e)
  }
  let mask : Array[Bool] = Array::make(table.n, false)
  for i in 0..<table.n {
    mask[i] = ok[i] && values[i] != 0.0
  }
  Ok(mask)
}

///|
/// `merge(keyed)` on a columnar table: reorder rows so keys are grouped in
/// first-seen order, preserving edge and record order inside a key. The key
/// contract matches the row merge (non-empty UTF-8 record key).
fn columnar_keyed_merge(
  table : Table,
  node_id : String,
) -> Result[Table, String] {
  if table.n == 0 {
    return Ok(table)
  }
  let order : Array[String] = []
  let groups : Map[String, Array[Int32]] = Map([])
  for i in 0..<table.n {
    let raw = table.key_bytes[i]
    if raw.length() == 0 {
      return Err(
        "merge node '\{node_id}': keyed merge requires a non-empty UTF-8 record key",
      )
    }
    match (Ok(@utf8.decode(raw[0:raw.length()])) catch { e => Err(e) }) {
      Ok(_) => ()
      Err(_) =>
        return Err(
          "merge node '\{node_id}': keyed merge requires a non-empty UTF-8 record key",
        )
    }
    let key = table.keys[i]
    match groups.get(key) {
      Some(group) => group.push(i)
      None => {
        let group : Array[Int32] = [i]
        groups[key] = group
        order.push(key)
      }
    }
  }
  let keep : Array[Int32] = []
  for key in order {
    match groups.get(key) {
      Some(group) =>
        for i in group {
          keep.push(i)
        }
      None => ()
    }
  }
  Ok(compact_table(table, keep))
}

///|
/// Routes one node's table along its outgoing edges. Mirrors the row graph
/// runtime's counters exactly: first-match stops at the first true edge, only
/// evaluated conditions count as matches/rejections, and a record matching no
/// edge is a drop for the node (and for each outgoing edge's edge_dropped
/// counter). on_no_match=dead_letter is refused by the plan.
fn columnar_graph_route(
  plan : GraphStreamPlan,
  node_index : Int32,
  table : Table,
  edge_tables : Array[Table],
  edge_matches : Array[Int64],
  edge_rejections : Array[Int64],
  edge_drops : Array[Int64],
  dropped_counts : Array[Int64],
) -> Result[Unit, String] {
  let outgoing = plan.outgoing[node_index]
  let node_id = plan.node_ids[node_index]
  if outgoing.length() == 0 || table.n == 0 {
    return Ok(())
  }
  let masks : Array[Array[Bool]] = []
  for edge_index in outgoing {
    match plan.edges[edge_index] {
      GAlways => masks.push(Array::make(table.n, true))
      GCondition(source) =>
        match columnar_edge_mask(table, source) {
          Ok(mask) => masks.push(mask)
          Err(e) => return Err("edge '\{node_id}' outgoing condition: \{e}")
        }
    }
  }
  let keeps : Array[Array[Int32]] = []
  for _ in outgoing {
    keeps.push([])
  }
  let mut dropped_here = 0L
  for row in 0..<table.n {
    let mut matched = false
    for k, edge_index in outgoing {
      if masks[k][row] {
        matched = true
        edge_matches[edge_index] += 1L
        keeps[k].push(row)
        if plan.first_match {
          break
        }
      } else {
        edge_rejections[edge_index] += 1L
      }
    }
    if !matched {
      dropped_here += 1L
      for edge_index in outgoing {
        edge_drops[edge_index] += 1L
      }
    }
  }
  if dropped_here > 0L {
    dropped_counts[node_index] += dropped_here
  }
  for k, edge_index in outgoing {
    if keeps[k].length() > 0 {
      edge_tables[edge_index] = compact_table(table, keeps[k])
    }
  }
  Ok(())
}

///|
fn apply_graph_stream_node(
  node_id : String,
  sn : StreamNode,
  input : Table,
  node_index : Int32,
  env : StreamEnv,
) -> Result[(Table, Array[@operator.StateEntry]), String] {
  match sn {
    StreamNode::Record(rs) =>
      match apply_record_transform(input, rs) {
        Ok(t) => Ok((t, []))
        Err(e) => Err("node '\{node_id}': \{e}")
      }
    StreamNode::Analytic(cfg) =>
      match stream_analytic(input, cfg, node_index, env) {
        Ok(pair) => Ok(pair)
        Err(e) => Err("node '\{node_id}': \{e}")
      }
    StreamNode::Timeseries(cfg) =>
      match stream_timeseries(input, cfg, node_index, env) {
        Ok(pair) => Ok(pair)
        Err(e) => Err("node '\{node_id}': \{e}")
      }
    StreamNode::Aggregate(cfg) =>
      match stream_aggregate(input, cfg, node_index, env) {
        Ok(pair) => Ok(pair)
        Err(e) => Err("node '\{node_id}': \{e}")
      }
  }
}

///|
/// Runs one source batch through the planned graph in topological order. The
/// function is side-effect free: state updates are returned for the host to
/// stage only after the whole graph succeeded (so auto mode can re-run the
/// batch on the row engine without having changed the view).
pub fn run_graph_stream(
  plan : GraphStreamPlan,
  records : Array[@protocol.Record],
  env : StreamEnv,
  timed : Bool,
) -> Result[GraphStreamBatch, String] {
  let sink_records : Array[Array[@protocol.Record]] = []
  for _ in 0..<plan.sink_count {
    sink_records.push([])
  }
  let edge_matches : Array[Int64] = Array::make(plan.edges.length(), 0L)
  let edge_rejections : Array[Int64] = Array::make(plan.edges.length(), 0L)
  let edge_drops : Array[Int64] = Array::make(plan.edges.length(), 0L)
  let node_ms : Array[Int64] = []
  if records.length() == 0 {
    if timed {
      for _ in 0..<plan.transform_count {
        node_ms.push(0L)
      }
    }
    return Ok(GraphStreamBatch::{
      sink_records,
      state_updates: [],
      node_ms,
      dropped: 0L,
      dropped_by_node: [],
      edge_matches,
      edge_rejections,
      edge_drops,
    })
  }
  let base = match table_of_records(records) {
    Ok(t) => t
    Err(e) => return Err(e)
  }
  let edge_tables : Array[Table] = []
  for _ in 0..<plan.edges.length() {
    edge_tables.push(empty_graph_table())
  }
  let state_updates : Array[StreamStateUpdate] = []
  let dropped_counts = Array::make(plan.nodes.length(), 0L)
  for current in plan.order {
    let node_id = plan.node_ids[current]
    let node = plan.nodes[current]
    let input = if current == 0 {
      base
    } else {
      let parts : Array[Table] = []
      for edge_index in plan.incoming[current] {
        parts.push(edge_tables[edge_index])
      }
      match concat_graph_tables(parts, node_id) {
        Ok(t) => t
        Err(e) => return Err(e)
      }
    }
    let mut output = input
    match node {
      GSource => ()
      GMergeUnion => ()
      GMergeKeyed =>
        match columnar_keyed_merge(input, node_id) {
          Ok(t) => output = t
          Err(e) => return Err(e)
        }
      GSink(index) => {
        let out = match table_to_records(input) {
          Ok(records) => records
          Err(e) => return Err("sink node '\{node_id}': \{e}")
        }
        sink_records[index] = out
      }
      GTransform(sn) => {
        let started = if timed { stream_now_ms() } else { 0L }
        if input.n == 0 {
          output = empty_graph_table()
          if timed {
            node_ms.push(0L)
          }
        } else {
          match apply_graph_stream_node(node_id, sn, input, current, env) {
            Ok((t, updates)) => {
              output = t
              if updates.length() > 0 {
                state_updates.push(StreamStateUpdate::{
                  node_index: current,
                  entries: updates,
                })
              }
              if timed {
                node_ms.push(stream_now_ms() - started)
              }
            }
            Err(e) => return Err(e)
          }
        }
      }
    }
    match node {
      GSink(_) => ()
      _ =>
        match
          columnar_graph_route(
            plan, current, output, edge_tables, edge_matches, edge_rejections, edge_drops,
            dropped_counts,
          ) {
          Ok(_) => ()
          Err(e) => return Err(e)
        }
    }
  }
  let dropped_by_node : Array[(Int32, String, Int64)] = []
  let mut dropped = 0L
  for i, count in dropped_counts {
    if count > 0L {
      dropped += count
      dropped_by_node.push((i, plan.node_ids[i], count))
    }
  }
  Ok(GraphStreamBatch::{
    sink_records,
    state_updates,
    node_ms,
    dropped,
    dropped_by_node,
    edge_matches,
    edge_rejections,
    edge_drops,
  })
}
