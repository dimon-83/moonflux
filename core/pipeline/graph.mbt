// SPDX-License-Identifier: Apache-2.0
// B1: the static DAG IR and compiler. Pure computation; no clock, no IO.
//
// B1 is a compiler/IR capability, not a runtime capability. `graph`
// is NOT accepted by `@spec.parse_spec` (the apply/run surface) yet;
// `parse_graph_document` is the dedicated B1 entry point and B2/B4
// decide when the runtime consumes the IR. The linear PipelineSpec is
// sugar for the same IR: `graph_from_legacy` produces the equivalent
// chain and sink fanout.

///|
/// Upper bounds fixed by B1. They are explicit limits, not tuning
/// knobs: a graph over either bound is refused by name at compile time.
pub const GRAPH_MAX_NODES : Int32 = 128

///|
pub const GRAPH_MAX_EDGES : Int32 = 512

///|
/// Maximum edge-condition length in characters (mbel source text).
pub const GRAPH_MAX_WHEN_CHARS : Int32 = 1024

///|
/// Upper bound on partitioned graph lanes. Each lane is an independent graph
/// instance (its own state namespace and stateful node copies), so the limit
/// is a resource bound, not a tuning knob.
pub const GRAPH_MAX_PARTITIONS : Int32 = 16

///|
/// Maximum `partition_by` expression length in characters (mbel source text).
pub const GRAPH_MAX_PARTITION_BY_CHARS : Int32 = 1024

///|
/// The virtual primary-source node id. Explicit nodes may not use it.
pub const GRAPH_SOURCE_ID : String = "$source"

///|
/// Edge routing semantics. `FirstMatch` (the default) delivers a record
/// to the first edge whose condition holds; `All` delivers it to every
/// edge whose condition holds.
#derive(Debug, Eq, Show)
pub(all) enum GraphRouting {
  FirstMatch
  All
}

///|
/// What happens to a record that matches no outgoing edge of a routing node.
/// `Drop` (the default) keeps the B2 behaviour (count + stderr report).
/// `DeadLetter` writes it to `spec.dead_letter.topic` with the original bytes.
#derive(Debug, Eq, Show)
pub(all) enum GraphNoMatchPolicy {
  Drop
  DeadLetter
}

///|
/// One graph node: the virtual source, a transform, a merge (union, keyed
/// or barrier), or a sink. Node order is declaration order; ids are stable
/// lookups.
#derive(Debug, Eq, Show)
pub(all) enum GraphNodeKind {
  Source
  Transform(@spec.TransformSpec)
  Merge(String)
  Sink(@spec.SinkSpec)
}

///|
#derive(Debug, Eq, Show)
pub(all) struct GraphNode {
  id : String
  kind : GraphNodeKind
}

///|
/// One directed edge. `when` is raw mbel source; B1 validates its
/// structure, and the host validates the expression with the same mbel
/// front end used for every other rule asset.
#derive(Debug, Eq, Show)
pub(all) struct GraphEdge {
  from : String
  to : String
  when : String?
}

///|
/// The canonical B1 graph IR.
#derive(Debug, Eq, Show)
pub(all) struct Graph {
  routing : GraphRouting
  nodes : Array[GraphNode]
  edges : Array[GraphEdge]
  on_no_match : GraphNoMatchPolicy
  /// Number of independent execution lanes. `1` is the unpartitioned graph
  /// (the historical behaviour and state layout).
  partitions : Int32
  /// mbel record expression selecting a lane (its JSON text is hashed); None
  /// means the record key bytes select the lane. Only set when partitions > 1.
  partition_by : String?
}

///|
/// Deterministic lane for a partition key: FNV-1a 64 over the raw bytes,
/// modulo the lane count. An empty key always lands in lane 0 so keyless
/// records do not scatter across lanes by accident. The same function runs in
/// the row and columnar executors and in tests.
pub fn graph_partition_of(key : Bytes, partitions : Int32) -> Int32 {
  if partitions <= 1 {
    return 0
  }
  if key.length() == 0 {
    return 0
  }
  let mut h : UInt64 = 14695981039346656037UL
  for b in key {
    h = (h ^ b.to_int().to_uint64()) * 1099511628211UL
  }
  (h % partitions.to_uint64()).to_int()
}

///|
/// A parsed graph document: the legacy/base spec (source, sources,
/// topic, state, watermark, delivery, transforms, sinks) plus the graph
/// IR. B1 does not put this on the apply/run path.
#derive(Debug, Eq, Show)
pub(all) struct GraphDocument {
  pipeline : @spec.PipelineSpec
  graph : Graph
}

///|
/// Converts a validated linear PipelineSpec into the same graph IR.
/// Transforms keep their source order; every sink becomes a sink node.
/// Legacy sink fanout is unconditional, so the conversion uses `All`
/// when a fanout is present and `FirstMatch` otherwise. The chain itself
/// has at most one outgoing edge per node, where the two modes agree.
pub fn graph_from_legacy(spec : @spec.PipelineSpec) -> Graph {
  let nodes : Array[GraphNode] = [
    GraphNode::{ id: GRAPH_SOURCE_ID, kind: Source, },
  ]
  for i, transform in spec.transforms {
    nodes.push(GraphNode::{ id: "transform-\{i}", kind: Transform(transform), })
  }
  for i, sink in spec.sinks {
    nodes.push(GraphNode::{ id: "sink-\{i}", kind: Sink(sink), })
  }
  let edges : Array[GraphEdge] = []
  if spec.transforms.length() == 0 {
    for i, _ in spec.sinks {
      edges.push(GraphEdge::{
        from: GRAPH_SOURCE_ID,
        to: "sink-\{i}",
        when: None,
      })
    }
  } else {
    edges.push(GraphEdge::{
      from: GRAPH_SOURCE_ID,
      to: "transform-0",
      when: None,
    })
    for i = 1; i < spec.transforms.length(); i = i + 1 {
      edges.push(GraphEdge::{
        from: "transform-\{i - 1}",
        to: "transform-\{i}",
        when: None,
      })
    }
    let last = "transform-\{spec.transforms.length() - 1}"
    for i, _ in spec.sinks {
      edges.push(GraphEdge::{ from: last, to: "sink-\{i}", when: None, })
    }
  }
  let routing = if spec.sinks.length() > 1 { All } else { FirstMatch }
  Graph::{
    routing,
    nodes,
    edges,
    on_no_match: Drop,
    partitions: 1,
    partition_by: None,
  }
}

///|
fn graph_error(
  path : String,
  code : String,
  message : String,
) -> @spec.SpecError {
  @spec.SpecError::{ path, code, message, }
}

///|
fn reject_graph_keys(
  path : String,
  obj : Map[String, Json],
  allowed : Array[String],
  errors : Array[@spec.SpecError],
) -> Unit {
  for key, _ in obj {
    let mut ok = false
    for name in allowed {
      if key == name {
        ok = true
      }
    }
    if !ok {
      errors.push(
        graph_error(
          "\{path}.\{key}",
          "unknown-field",
          "unknown field \"\{key}\" (allowed: \{allowed.join(", ")})",
        ),
      )
    }
  }
}

///|
fn valid_graph_id(s : String) -> Bool {
  if s.length() == 0 || s.length() > 64 {
    return false
  }
  for i in 0..<s.length() {
    let c = s[i]
    let ok = (c >= 97 && c <= 122) ||
      (c >= 48 && c <= 57) ||
      c == 45 ||
      c == 46 ||
      c == 95
    if !ok {
      return false
    }
  }
  true
}

///|
enum RawGraphNodeKind {
  RawTransform(Json)
  RawMerge(String)
  RawSink(Json)
}

///|
struct RawGraphNode {
  id : String
  index : Int32
  kind : RawGraphNodeKind
}

///|
fn parse_raw_graph_node(
  index : Int32,
  item : Json,
  errors : Array[@spec.SpecError],
) -> RawGraphNode? {
  let path = "$.spec.graph.nodes[\{index}]"
  let obj = match item {
    Object(obj) => obj
    _ => {
      errors.push(graph_error(path, "bad-type", "graph node must be an object"))
      return None
    }
  }
  let id = match obj.get("id") {
    Some(String(value)) => value
    Some(_) => {
      errors.push(graph_error("\{path}.id", "bad-type", "id must be a string"))
      return None
    }
    None => {
      errors.push(graph_error("\{path}.id", "missing-field", "required string"))
      return None
    }
  }
  if id == GRAPH_SOURCE_ID {
    errors.push(
      graph_error(
        "\{path}.id",
        "bad-value",
        "id '$source' is reserved for the virtual primary source",
      ),
    )
    return None
  }
  if !valid_graph_id(id) {
    errors.push(
      graph_error(
        "\{path}.id",
        "bad-name",
        "id must be 1..64 of [a-z0-9._-] (ASCII)",
      ),
    )
    return None
  }
  let kind = match obj.get("kind") {
    Some(String(value)) => value
    Some(_) => {
      errors.push(
        graph_error("\{path}.kind", "bad-type", "kind must be a string"),
      )
      return None
    }
    None => {
      errors.push(
        graph_error("\{path}.kind", "missing-field", "required string"),
      )
      return None
    }
  }
  match kind {
    "transform" => {
      reject_graph_keys(path, obj, ["id", "kind", "transform"], errors)
      let transform = match obj.get("transform") {
        Some(Object(value)) => Json::object(value)
        Some(_) => {
          errors.push(
            graph_error(
              "\{path}.transform",
              "bad-type",
              "transform must be an object",
            ),
          )
          return None
        }
        None => {
          errors.push(
            graph_error(
              "\{path}.transform",
              "missing-field",
              "transform node requires a transform object",
            ),
          )
          return None
        }
      }
      Some(RawGraphNode::{ id, index, kind: RawTransform(transform), })
    }
    "merge" => {
      reject_graph_keys(path, obj, ["id", "kind", "mode"], errors)
      let mode = match obj.get("mode") {
        Some(String("union")) => "union"
        Some(String("keyed")) => "keyed"
        Some(String("barrier")) => "barrier"
        Some(String(other)) => {
          errors.push(
            graph_error(
              "\{path}.mode",
              "bad-value",
              "unsupported merge mode '\{other}' (supported: union, keyed, barrier)",
            ),
          )
          return None
        }
        Some(_) => {
          errors.push(
            graph_error(
              "\{path}.mode",
              "bad-type",
              "mode must be a string (union, keyed or barrier)",
            ),
          )
          return None
        }
        None => {
          errors.push(
            graph_error(
              "\{path}.mode",
              "missing-field",
              "merge requires mode (union, keyed or barrier)",
            ),
          )
          return None
        }
      }
      Some(RawGraphNode::{ id, index, kind: RawMerge(mode), })
    }
    "sink" => {
      reject_graph_keys(path, obj, ["id", "kind", "sink"], errors)
      let sink = match obj.get("sink") {
        Some(Object(value)) => Json::object(value)
        Some(_) => {
          errors.push(
            graph_error("\{path}.sink", "bad-type", "sink must be an object"),
          )
          return None
        }
        None => {
          errors.push(
            graph_error(
              "\{path}.sink",
              "missing-field",
              "sink node requires a sink object",
            ),
          )
          return None
        }
      }
      Some(RawGraphNode::{ id, index, kind: RawSink(sink), })
    }
    other => {
      errors.push(
        graph_error(
          "\{path}.kind",
          "bad-value",
          "unsupported node kind '\{other}' (supported: transform, merge, sink)",
        ),
      )
      None
    }
  }
}

///|
fn graph_node_index(graph : Graph, id : String) -> Int32? {
  for i, node in graph.nodes {
    if node.id == id {
      return Some(i)
    }
  }
  None
}

///|
fn map_parse_error(
  error : @spec.SpecError,
  transform_nodes : Array[Int32],
  sink_nodes : Array[Int32],
) -> @spec.SpecError {
  for i, node_index in transform_nodes {
    let prefix = "$.spec.transforms[\{i}]"
    if error.path.has_prefix(prefix) {
      return @spec.SpecError::{
        path: "$.spec.graph.nodes[\{node_index}]" +
        error.path[prefix.length():].to_owned(),
        code: error.code,
        message: error.message,
      }
    }
  }
  for i, node_index in sink_nodes {
    let prefix = "$.spec.sinks[\{i}]"
    if error.path.has_prefix(prefix) {
      return @spec.SpecError::{
        path: "$.spec.graph.nodes[\{node_index}]" +
        error.path[prefix.length():].to_owned(),
        code: error.code,
        message: error.message,
      }
    }
  }
  error
}

///|
/// Parses a full Pipeline document whose `spec.graph` declares a static
/// DAG. This is the B1 compiler entry point; it is deliberately separate
/// from `@spec.parse_spec`, so `pipeline plan`/`apply` still refuse
/// `graph` as an unknown field during B1.
///
/// Node/transform/sink structural validation is delegated to the
/// existing `@spec.parse_spec` by compiling a synthetic linear document:
/// the same transform and sink validators, topic/state ring checks,
/// join/as-of/state requirements and dead-letter rules apply. Errors are
/// remapped back to the graph node paths. Graph-only checks (ids, edges,
/// cycles, reachability, merge schema) run here.
pub fn parse_graph_document(
  text : String,
) -> Result[GraphDocument, Array[@spec.SpecError]] {
  let errors : Array[@spec.SpecError] = []
  let json = @json.parse(text[0:text.length()]) catch {
    e =>
      return Err([
        graph_error("$", "invalid-json", "document is not valid JSON: \{e}"),
      ])
  }
  let root = match json {
    Object(root) => root
    _ =>
      return Err([
        graph_error("$", "bad-type", "document must be a JSON object"),
      ])
  }
  let body = match root.get("spec") {
    Some(Object(body)) => body
    _ =>
      return Err([
        graph_error("$.spec", "missing-field", "required object with a graph"),
      ])
  }
  for key in ["transforms", "sink", "sinks"] {
    if body.contains(key) {
      errors.push(
        graph_error(
          "$.spec.\{key}",
          "bad-value",
          "a graph pipeline must omit spec.\{key}; declare the topology in spec.graph instead",
        ),
      )
    }
  }
  if !errors.is_empty() {
    return Err(errors)
  }
  let graph_obj = match body.get("graph") {
    Some(Object(graph)) => graph
    Some(_) =>
      return Err([
        graph_error("$.spec.graph", "bad-type", "graph must be an object"),
      ])
    None =>
      return Err([
        graph_error(
          "$.spec.graph", "missing-field", "a graph pipeline requires spec.graph",
        ),
      ])
  }
  reject_graph_keys(
    "$.spec.graph",
    graph_obj,
    [
      "edge_routing", "on_no_match", "partitions", "partition_by", "nodes", "edges",
    ],
    errors,
  )
  let routing = match graph_obj.get("edge_routing") {
    None => FirstMatch
    Some(String("first-match")) => FirstMatch
    Some(String("all")) => All
    Some(String(other)) => {
      errors.push(
        graph_error(
          "$.spec.graph.edge_routing",
          "bad-value",
          "unsupported edge_routing '\{other}' (supported: first-match, all)",
        ),
      )
      FirstMatch
    }
    Some(_) => {
      errors.push(
        graph_error(
          "$.spec.graph.edge_routing", "bad-type", "edge_routing must be a string (first-match or all)",
        ),
      )
      FirstMatch
    }
  }
  let on_no_match = match graph_obj.get("on_no_match") {
    None => Drop
    Some(String("drop")) => Drop
    Some(String("dead_letter")) => DeadLetter
    Some(String(other)) => {
      errors.push(
        graph_error(
          "$.spec.graph.on_no_match",
          "bad-value",
          "unsupported on_no_match '\{other}' (supported: drop, dead_letter)",
        ),
      )
      Drop
    }
    Some(_) => {
      errors.push(
        graph_error(
          "$.spec.graph.on_no_match", "bad-type", "on_no_match must be a string (drop or dead_letter)",
        ),
      )
      Drop
    }
  }
  let partitions = match graph_obj.get("partitions") {
    None => 1
    Some(Number(n)) => {
      let value = n.to_int()
      if value < 1 || value > GRAPH_MAX_PARTITIONS || value.to_double() != n {
        errors.push(
          graph_error(
            "$.spec.graph.partitions",
            "bad-value",
            "partitions must be an integer between 1 and \{GRAPH_MAX_PARTITIONS}",
          ),
        )
        1
      } else {
        value
      }
    }
    Some(_) => {
      errors.push(
        graph_error(
          "$.spec.graph.partitions",
          "bad-type",
          "partitions must be a number (an integer between 1 and \{GRAPH_MAX_PARTITIONS})",
        ),
      )
      1
    }
  }
  let partition_by = match graph_obj.get("partition_by") {
    None => None
    Some(String(value)) =>
      if value.length() == 0 {
        errors.push(
          graph_error(
            "$.spec.graph.partition_by", "bad-value", "partition_by must not be empty; omit it to partition by record key",
          ),
        )
        None
      } else if value.length() > GRAPH_MAX_PARTITION_BY_CHARS {
        errors.push(
          graph_error(
            "$.spec.graph.partition_by",
            "bad-value",
            "partition_by has \{value.length()} characters; at most \{GRAPH_MAX_PARTITION_BY_CHARS} are allowed",
          ),
        )
        None
      } else {
        Some(value)
      }
    Some(_) => {
      errors.push(
        graph_error(
          "$.spec.graph.partition_by", "bad-type", "partition_by must be a string (an mbel record expression)",
        ),
      )
      None
    }
  }
  if partition_by is Some(_) && partitions <= 1 {
    errors.push(
      graph_error(
        "$.spec.graph.partition_by", "bad-value", "partition_by requires partitions >= 2",
      ),
    )
  }
  let raw_nodes : Array[RawGraphNode] = []
  match graph_obj.get("nodes") {
    Some(Array(items)) => {
      if items.length() == 0 {
        errors.push(
          graph_error(
            "$.spec.graph.nodes", "bad-value", "nodes must contain at least one explicit node",
          ),
        )
      }
      if items.length() > GRAPH_MAX_NODES {
        errors.push(
          graph_error(
            "$.spec.graph.nodes",
            "bad-value",
            "graph has \{items.length()} nodes; at most \{GRAPH_MAX_NODES} explicit nodes are allowed",
          ),
        )
      }
      for i, item in items {
        match parse_raw_graph_node(i, item, errors) {
          Some(node) => raw_nodes.push(node)
          None => ()
        }
      }
    }
    Some(_) =>
      errors.push(
        graph_error("$.spec.graph.nodes", "bad-type", "nodes must be an array"),
      )
    None =>
      errors.push(
        graph_error(
          "$.spec.graph.nodes", "missing-field", "graph requires a nodes array",
        ),
      )
  }
  let edges : Array[GraphEdge] = []
  match graph_obj.get("edges") {
    Some(Array(items)) => {
      if items.length() > GRAPH_MAX_EDGES {
        errors.push(
          graph_error(
            "$.spec.graph.edges",
            "bad-value",
            "graph has \{items.length()} edges; at most \{GRAPH_MAX_EDGES} edges are allowed",
          ),
        )
      }
      for i, item in items {
        let path = "$.spec.graph.edges[\{i}]"
        let obj = match item {
          Object(obj) => obj
          _ => {
            errors.push(graph_error(path, "bad-type", "edge must be an object"))
            continue
          }
        }
        reject_graph_keys(path, obj, ["from", "to", "when"], errors)
        let from = match obj.get("from") {
          Some(String(value)) => value
          Some(_) => {
            errors.push(
              graph_error("\{path}.from", "bad-type", "from must be a node id"),
            )
            continue
          }
          None => {
            errors.push(
              graph_error("\{path}.from", "missing-field", "required string"),
            )
            continue
          }
        }
        let to = match obj.get("to") {
          Some(String(value)) => value
          Some(_) => {
            errors.push(
              graph_error("\{path}.to", "bad-type", "to must be a node id"),
            )
            continue
          }
          None => {
            errors.push(
              graph_error("\{path}.to", "missing-field", "required string"),
            )
            continue
          }
        }
        let when = match obj.get("when") {
          None => None
          Some(String(value)) =>
            if value.length() == 0 {
              errors.push(
                graph_error(
                  "\{path}.when",
                  "bad-value",
                  "when must not be empty; omit it for an unconditional edge",
                ),
              )
              None
            } else if value.length() > GRAPH_MAX_WHEN_CHARS {
              errors.push(
                graph_error(
                  "\{path}.when",
                  "bad-value",
                  "when has \{value.length()} characters; at most \{GRAPH_MAX_WHEN_CHARS} are allowed",
                ),
              )
              None
            } else {
              Some(value)
            }
          Some(_) => {
            errors.push(
              graph_error("\{path}.when", "bad-type", "when must be a string"),
            )
            None
          }
        }
        edges.push(GraphEdge::{ from, to, when, })
      }
    }
    Some(_) =>
      errors.push(
        graph_error("$.spec.graph.edges", "bad-type", "edges must be an array"),
      )
    None =>
      errors.push(
        graph_error(
          "$.spec.graph.edges", "missing-field", "graph requires an edges array",
        ),
      )
  }
  if !errors.is_empty() {
    return Err(errors)
  }
  for i, node in raw_nodes {
    for j in 0..<i {
      if raw_nodes[j].id == node.id {
        errors.push(
          graph_error(
            "$.spec.graph.nodes[\{node.index}].id",
            "bad-value",
            "duplicate node id '\{node.id}' (first at nodes[\{raw_nodes[j].index}])",
          ),
        )
      }
    }
  }
  let mut has_sink = false
  for node in raw_nodes {
    if node.kind is RawSink(_) {
      has_sink = true
    }
  }
  if !has_sink {
    errors.push(
      graph_error(
        "$.spec.graph.nodes", "bad-value", "graph must contain at least one sink node",
      ),
    )
  }
  if !errors.is_empty() {
    return Err(errors)
  }
  // Build a synthetic linear spec with the same base fields and the
  // graph's transform/sink objects in declaration order, then reuse the
  // existing strict validators (paths are remapped below).
  let transforms_json : Array[Json] = []
  let sinks_json : Array[Json] = []
  let transform_nodes : Array[Int32] = []
  let sink_nodes : Array[Int32] = []
  for node in raw_nodes {
    match node.kind {
      RawTransform(value) => {
        transforms_json.push(value)
        transform_nodes.push(node.index)
      }
      RawSink(value) => {
        sinks_json.push(value)
        sink_nodes.push(node.index)
      }
      RawMerge(_) => ()
    }
  }
  let synthetic_body : Map[String, Json] = {}
  for key, value in body {
    if key != "graph" && key != "transforms" && key != "sink" && key != "sinks" {
      synthetic_body[key] = value
    }
  }
  synthetic_body["transforms"] = Json::array(transforms_json)
  synthetic_body["sinks"] = Json::array(sinks_json)
  let synthetic_root : Map[String, Json] = {}
  for key, value in root {
    if key != "spec" {
      synthetic_root[key] = value
    }
  }
  synthetic_root["spec"] = Json::object(synthetic_body)
  let synthetic_text = Json::object(synthetic_root).stringify()
  let base_spec = match @spec.parse_spec(synthetic_text) {
    Ok(spec) => spec
    Err(spec_errors) => {
      let mapped : Array[@spec.SpecError] = []
      for error in spec_errors {
        mapped.push(map_parse_error(error, transform_nodes, sink_nodes))
      }
      return Err(mapped)
    }
  }
  if base_spec.transactional {
    // C5a: transactional mode accepts a graph inside the same closed loop:
    // row graph runtime, internal topic sinks, no dead letters and no
    // partition lanes. The linear closure in parse_spec already refused
    // extra sources/joins, external sinks, callouts, DLQ, outbox, watermark
    // and cursors; these are the graph-only shapes left.
    if on_no_match is DeadLetter {
      errors.push(
        graph_error(
          "$.spec.graph.on_no_match", "unsupported-transactional", "transactional mode does not write dead letters; graph on_no_match must be drop",
        ),
      )
    }
    if partitions > 1 {
      errors.push(
        graph_error(
          "$.spec.graph.partitions", "unsupported-transactional", "transactional mode supports single-lane graphs only; graph.partitions must be 1",
        ),
      )
    }
    let mut barrier_merge = false
    for raw in raw_nodes {
      match raw.kind {
        RawMerge("barrier") => barrier_merge = true
        _ => ()
      }
    }
    if barrier_merge {
      errors.push(
        graph_error(
          "$.spec.graph.nodes", "unsupported-transactional", "transactional mode does not include persistent barrier merges; use union or keyed merge",
        ),
      )
    }
  }
  if on_no_match is DeadLetter && base_spec.dead_letter is None {
    errors.push(
      graph_error(
        "$.spec.graph.on_no_match", "bad-value", "on_no_match 'dead_letter' requires spec.dead_letter.topic",
      ),
    )
  }
  if !errors.is_empty() {
    return Err(errors)
  }
  let nodes : Array[GraphNode] = [
    GraphNode::{ id: GRAPH_SOURCE_ID, kind: Source, },
  ]
  let mut transform_index = 0
  let mut sink_index = 0
  for raw in raw_nodes {
    let kind = match raw.kind {
      RawTransform(_) => {
        let value = base_spec.transforms[transform_index]
        transform_index += 1
        Transform(value)
      }
      RawMerge(mode) => Merge(mode)
      RawSink(_) => {
        let value = base_spec.sinks[sink_index]
        sink_index += 1
        Sink(value)
      }
    }
    nodes.push(GraphNode::{ id: raw.id, kind, })
  }
  let graph = Graph::{
    routing,
    nodes,
    edges,
    on_no_match,
    partitions,
    partition_by: if partitions <= 1 {
      None
    } else {
      partition_by
    },
  }
  let graph_errors = validate_graph(graph)
  if !graph_errors.is_empty() {
    return Err(graph_errors)
  }
  // Barrier buffers are durable per-key host state; without a state topic
  // there is nowhere to persist a partially filled barrier between batches
  // (the same rule as join/as-of).
  let mut barrier_merge = false
  for node in graph.nodes {
    match node.kind {
      Merge("barrier") => barrier_merge = true
      _ => ()
    }
  }
  if barrier_merge && base_spec.state is None {
    return Err([
      graph_error(
        "$.spec.state", "missing-field", "barrier merge requires a state topic (barrier buffers are persisted there)",
      ),
    ])
  }
  Ok(GraphDocument::{ pipeline: base_spec, graph, })
}

///|
struct ResolvedEdge {
  from_idx : Int32
  to_idx : Int32
}

///|
fn graph_node_path(index : Int32) -> String {
  if index == 0 {
    "$.spec.graph"
  } else {
    "$.spec.graph.nodes[\{index - 1}]"
  }
}

///|
fn unique_sorted_fields(fields : Array[String]) -> Array[String] {
  let seen : Map[String, Bool] = {}
  let out : Array[String] = []
  for field in fields {
    if !seen.contains(field) {
      seen[field] = true
      out.push(field)
    }
  }
  out.sort_by(fn(a, b) { a.compare(b) })
  out
}

///|
/// Conservative B1 schema inference for merge compatibility. A
/// `mbel-record` projection has a statically known object shape; join
/// and as-of have fixed payload shapes. Anything else (including a
/// record transform that preserves an input object) is unknown, and a
/// merge with an unknown input is accepted until B2's runtime schema
/// check. This catches the clear incompatible case without inventing a
/// second type system.
fn schema_of_transform(t : @spec.TransformSpec) -> Array[String]? {
  match t {
    RecordTransform(r) =>
      if r.project.length() > 0 {
        let fields : Array[String] = []
        for pair in r.project {
          fields.push(pair.0)
        }
        Some(unique_sorted_fields(fields))
      } else {
        None
      }
    JoinTransform(_) => Some(["left", "right"])
    AsOfTransform(_) => Some(["as_of", "probe", "table"])
    _ => None
  }
}

///|
/// Validates graph-only invariants: ids/edges, incoming/outgoing rules,
/// reachability, acyclicity and conservative merge schema compatibility.
/// Structural node/transform/sink validation has already run through
/// `@spec.parse_spec` in `parse_graph_document`.
fn validate_graph(graph : Graph) -> Array[@spec.SpecError] {
  let errors : Array[@spec.SpecError] = []
  if graph.partitions < 1 || graph.partitions > GRAPH_MAX_PARTITIONS {
    errors.push(
      graph_error(
        "$.spec.graph.partitions",
        "bad-value",
        "partitions must be an integer between 1 and \{GRAPH_MAX_PARTITIONS}",
      ),
    )
  }
  if graph.partition_by is Some(_) && graph.partitions <= 1 {
    errors.push(
      graph_error(
        "$.spec.graph.partition_by", "bad-value", "partition_by requires partitions >= 2",
      ),
    )
  }
  let resolved : Array[ResolvedEdge] = []
  for i, edge in graph.edges {
    let path = "$.spec.graph.edges[\{i}]"
    let from_idx = graph_node_index(graph, edge.from)
    let to_idx = graph_node_index(graph, edge.to)
    let from = match from_idx {
      Some(index) => index
      None => {
        errors.push(
          graph_error(
            "\{path}.from",
            "bad-value",
            "edge source '\{edge.from}' is not a node id",
          ),
        )
        continue
      }
    }
    let to = match to_idx {
      Some(index) => index
      None => {
        errors.push(
          graph_error(
            "\{path}.to",
            "bad-value",
            "edge target '\{edge.to}' is not a node id",
          ),
        )
        continue
      }
    }
    if from == to {
      errors.push(
        graph_error(
          path,
          "bad-value",
          "self-loop on node '\{edge.from}' is not allowed",
        ),
      )
      continue
    }
    if to == 0 {
      errors.push(
        graph_error(
          "\{path}.to",
          "bad-value",
          "the virtual '\{GRAPH_SOURCE_ID}' node cannot have incoming edges",
        ),
      )
      continue
    }
    match graph.nodes[from].kind {
      Sink(_) => {
        errors.push(
          graph_error(
            "\{path}.from",
            "bad-value",
            "sink node '\{edge.from}' cannot have outgoing edges",
          ),
        )
        continue
      }
      _ => ()
    }
    let mut duplicate = false
    for j in 0..<i {
      let earlier = graph.edges[j]
      if earlier.from == edge.from && earlier.to == edge.to {
        duplicate = true
      }
    }
    if duplicate {
      errors.push(
        graph_error(
          path,
          "bad-value",
          "duplicate edge \{edge.from} -> \{edge.to}",
        ),
      )
      continue
    }
    resolved.push(ResolvedEdge::{ from_idx: from, to_idx: to, })
  }
  if !errors.is_empty() {
    return errors
  }
  let n = graph.nodes.length()
  let in_count = Array::make(n, 0)
  let out_count = Array::make(n, 0)
  for edge in resolved {
    in_count[edge.to_idx] = in_count[edge.to_idx] + 1
    out_count[edge.from_idx] = out_count[edge.from_idx] + 1
  }
  for i in 1..<n {
    if in_count[i] == 0 {
      errors.push(
        graph_error(
          graph_node_path(i),
          "bad-value",
          "node '\{graph.nodes[i].id}' has no incoming edge",
        ),
      )
    }
  }
  // Barrier merge waits for one record from every incoming edge; one input
  // has nothing to wait for and would silently behave like a keyed pass.
  for i, node in graph.nodes {
    match node.kind {
      Merge(mode) =>
        if mode == "barrier" && in_count[i] < 2 {
          errors.push(
            graph_error(
              "\{graph_node_path(i)}.mode",
              "bad-value",
              "barrier merge requires at least 2 incoming edges",
            ),
          )
        }
      _ => ()
    }
  }
  // Kahn topological order: a leftover node means a directed cycle.
  let indeg = in_count.copy()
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
    for edge in resolved {
      if edge.from_idx == current {
        let next = indeg[edge.to_idx] - 1
        indeg[edge.to_idx] = next
        if next == 0 {
          queue.push(edge.to_idx)
        }
      }
    }
  }
  let acyclic = order.length() == n
  if !acyclic {
    errors.push(
      graph_error(
        "$.spec.graph.edges", "bad-value", "graph contains a directed cycle; B1 only accepts acyclic graphs",
      ),
    )
  }
  // Reachability from the virtual source.
  let reachable = Array::make(n, false)
  reachable[0] = true
  let reach_queue : Array[Int32] = [0]
  let mut reach_head = 0
  while reach_head < reach_queue.length() {
    let current = reach_queue[reach_head]
    reach_head += 1
    for edge in resolved {
      if edge.from_idx == current && !reachable[edge.to_idx] {
        reachable[edge.to_idx] = true
        reach_queue.push(edge.to_idx)
      }
    }
  }
  for i in 1..<n {
    if !reachable[i] {
      errors.push(
        graph_error(
          graph_node_path(i),
          "bad-value",
          "node '\{graph.nodes[i].id}' is not reachable from \{GRAPH_SOURCE_ID}",
        ),
      )
    }
  }
  // Every node must have a path to a sink (no dead-end transform/merge).
  let can_reach_sink = Array::make(n, false)
  let sink_queue : Array[Int32] = []
  for i, node in graph.nodes {
    if node.kind is Sink(_) {
      can_reach_sink[i] = true
      sink_queue.push(i)
    }
  }
  let mut sink_head = 0
  while sink_head < sink_queue.length() {
    let current = sink_queue[sink_head]
    sink_head += 1
    for edge in resolved {
      if edge.to_idx == current && !can_reach_sink[edge.from_idx] {
        can_reach_sink[edge.from_idx] = true
        sink_queue.push(edge.from_idx)
      }
    }
  }
  for i in 0..<n {
    if !can_reach_sink[i] {
      let path = if i == 0 { "$.spec.graph" } else { graph_node_path(i) }
      let label = if i == 0 { GRAPH_SOURCE_ID } else { graph.nodes[i].id }
      errors.push(
        graph_error(path, "bad-value", "node '\{label}' has no path to a sink"),
      )
    }
  }
  // Conservative merge schema compatibility, in topological order.
  if acyclic {
    let schemas : Array[Array[String]?] = Array::make(n, None)
    for current in order {
      match graph.nodes[current].kind {
        Transform(transform) =>
          schemas[current] = schema_of_transform(transform)
        Merge(_) => {
          let inputs : Array[Array[String]] = []
          let mut unknown = false
          for edge in resolved {
            if edge.to_idx == current {
              match schemas[edge.from_idx] {
                Some(schema) => inputs.push(schema)
                None => unknown = true
              }
            }
          }
          if !unknown && inputs.length() > 0 {
            let first = inputs[0]
            let mut same = true
            for schema in inputs {
              if schema != first {
                same = false
              }
            }
            if same {
              schemas[current] = Some(first)
            } else {
              let parts : Array[String] = []
              for schema in inputs {
                parts.push("[\{schema.join(", ")}]")
              }
              errors.push(
                graph_error(
                  graph_node_path(current),
                  "bad-value",
                  "merge node '\{graph.nodes[current].id}' has incompatible input schemas: \{parts.join(" vs ")}",
                ),
              )
            }
          }
        }
        _ => ()
      }
    }
  }
  errors
}

///|
/// Validates every edge condition with the caller's expression front end.
/// Keeping the callback in the host is deliberate: `core/pipeline` has
/// no mbel dependency, while B2/B4's apply path must use the same mbel
/// parser as every other rule asset. Returns one error per bad edge.
pub fn validate_graph_conditions(
  graph : Graph,
  validate : (String) -> Result[Unit, String],
) -> Array[@spec.SpecError] {
  let errors : Array[@spec.SpecError] = []
  for i, edge in graph.edges {
    match edge.when {
      None => ()
      Some(expression) =>
        match validate(expression) {
          Ok(_) => ()
          Err(message) =>
            errors.push(
              graph_error(
                "$.spec.graph.edges[\{i}].when",
                "bad-value",
                "invalid edge condition: \{message}",
              ),
            )
        }
    }
  }
  errors
}
