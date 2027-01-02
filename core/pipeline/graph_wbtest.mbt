// SPDX-License-Identifier: Apache-2.0
// B1 whitebox tests: legacy sugar, graph parsing, validation and the
// host-expression hook. The parser delegates node validation to
// @spec.parse_spec (through a synthetic linear document) and owns the
// graph-only invariants.

///|
fn graph_doc(body : String) -> String {
  "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"dag-b1\"},\"spec\":{\"source\":{\"type\":\"file\",\"path\":\"in.jsonl\"},\"topic\":{\"name\":\"events\"}," +
  body +
  "}}"
}

///|
fn graph_doc_state(body : String) -> String {
  "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"dag-b1\"},\"spec\":{\"source\":{\"type\":\"file\",\"path\":\"in.jsonl\"},\"sources\":{\"lookup\":{\"type\":\"file\",\"path\":\"lookup.jsonl\"}},\"state\":{\"topic\":\"dag-state\"},\"topic\":{\"name\":\"events\"}," +
  body +
  "}}"
}

///|
fn valid_branch_graph() -> String {
  graph_doc(
    "\"graph\":{\"edge_routing\":\"first-match\",\"nodes\":[" +
    "{\"id\":\"high\",\"kind\":\"transform\",\"transform\":{\"type\":\"mbel-record\",\"filter\":\"payload.score >= 80\",\"project\":{\"score\":\"payload.score\"}}}," +
    "{\"id\":\"low\",\"kind\":\"transform\",\"transform\":{\"type\":\"mbel-record\",\"filter\":\"payload.score < 80\",\"project\":{\"score\":\"payload.score\"}}}," +
    "{\"id\":\"merge\",\"kind\":\"merge\",\"mode\":\"union\"}," +
    "{\"id\":\"out\",\"kind\":\"sink\",\"sink\":{\"type\":\"stdout\"}}]," +
    "\"edges\":[{\"from\":\"$source\",\"to\":\"high\",\"when\":\"payload.score >= 80\"}," +
    "{\"from\":\"$source\",\"to\":\"low\",\"when\":\"payload.score < 80\"}," +
    "{\"from\":\"high\",\"to\":\"merge\"},{\"from\":\"low\",\"to\":\"merge\"}," +
    "{\"from\":\"merge\",\"to\":\"out\"}]}",
  )
}

///|
fn expect_graph_error(text : String, path : String, fragment : String) -> Unit {
  match parse_graph_document(text) {
    Ok(_) => abort("graph unexpectedly accepted (wanted \{path}: \{fragment})")
    Err(errors) => {
      let matched = errors
        .iter()
        .any(fn(error) {
          error.path == path && error.message.contains(fragment)
        })
      if !matched {
        abort("no error at \{path} mentioning '\{fragment}'; got \{errors}")
      }
    }
  }
}

///|
fn legacy_spec() -> @spec.PipelineSpec {
  match
    @spec.parse_spec(
      "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"dag-b1\"},\"spec\":{\"source\":{\"type\":\"file\",\"path\":\"in.jsonl\"},\"transforms\":[{\"type\":\"mbel-record\",\"filter\":\"payload.x > 1\"}],\"topic\":{\"name\":\"events\"},\"sink\":{\"type\":\"stdout\"}}}",
    ) {
    Ok(spec) => spec
    Err(errors) => abort("legacy fixture invalid: \{errors}")
  }
}

///|
test "legacy linear spec compiles to the equivalent chain IR" {
  let graph = graph_from_legacy(legacy_spec())
  assert_eq(graph.routing, FirstMatch)
  assert_eq(graph.nodes.length(), 3)
  assert_eq(graph.nodes[0].id, "$source")
  assert_true(graph.nodes[0].kind is Source)
  assert_eq(graph.nodes[1].id, "transform-0")
  assert_true(graph.nodes[1].kind is Transform(_))
  assert_eq(graph.nodes[2].id, "sink-0")
  assert_true(graph.nodes[2].kind is Sink(_))
  assert_eq(graph.edges.length(), 2)
  assert_eq(graph.edges[0], GraphEdge::{
    from: "$source",
    to: "transform-0",
    when: None,
  })
  assert_eq(graph.edges[1], GraphEdge::{
    from: "transform-0",
    to: "sink-0",
    when: None,
  })
}

///|
test "legacy sink fanout becomes unconditional edges with All routing" {
  let spec = match
    @spec.parse_spec(
      "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"dag-b1\"},\"spec\":{\"source\":{\"type\":\"file\",\"path\":\"in.jsonl\"},\"transforms\":[{\"type\":\"mbel-record\",\"filter\":\"payload.x > 1\"}],\"topic\":{\"name\":\"events\"},\"sinks\":[{\"type\":\"stdout\"},{\"type\":\"file\",\"path\":\"out.jsonl\"}]}}",
    ) {
    Ok(spec) => spec
    Err(errors) => abort("fanout fixture invalid: \{errors}")
  }
  let graph = graph_from_legacy(spec)
  assert_eq(graph.routing, All)
  assert_eq(graph.nodes.length(), 4)
  assert_eq(graph.edges, [
    GraphEdge::{ from: "$source", to: "transform-0", when: None, },
    GraphEdge::{ from: "transform-0", to: "sink-0", when: None, },
    GraphEdge::{ from: "transform-0", to: "sink-1", when: None, },
  ])
}

///|
test "B1 does not expose graph through the apply/run spec parser" {
  match @spec.parse_spec(valid_branch_graph()) {
    Ok(_) => abort("parse_spec accepted graph during B1")
    Err(errors) => {
      let rejected = errors
        .iter()
        .any(fn(error) {
          error.path == "$.spec.graph" && error.code == "unknown-field"
        })
      assert_true(rejected)
    }
  }
  // The legacy compile path is untouched during B1.
  let spec = legacy_spec()
  let topology = compile(spec)
  assert_eq(topology.processes.length(), 4)
  assert_eq(topology.processes[0].name, "broker")
  assert_eq(topology.processes[1].name, "source-runner")
  assert_eq(topology.processes[2].name, "transform-0")
  assert_eq(topology.processes[3].name, "sink-runner")
}

///|
test "graph document compiles to source + branches + union merge + sink" {
  let document = match parse_graph_document(valid_branch_graph()) {
    Ok(document) => document
    Err(errors) => abort("valid graph rejected: \{errors}")
  }
  assert_eq(document.graph.routing, FirstMatch)
  assert_eq(document.graph.nodes.length(), 5)
  assert_eq(document.graph.nodes[0].id, "$source")
  assert_eq(document.graph.nodes[1].id, "high")
  assert_eq(document.graph.nodes[2].id, "low")
  assert_eq(document.graph.nodes[3].id, "merge")
  assert_true(document.graph.nodes[3].kind is Merge("union"))
  assert_eq(document.graph.nodes[4].id, "out")
  assert_true(document.graph.nodes[4].kind is Sink(_))
  assert_eq(document.graph.edges.length(), 5)
  assert_eq(document.graph.edges[0].when, Some("payload.score >= 80"))
  // The base spec fields came through the same strict parser.
  assert_eq(document.pipeline.metadata_name, "dag-b1")
  assert_eq(document.pipeline.topic.name, "events")
  assert_eq(document.pipeline.transforms.length(), 2)
  assert_eq(document.pipeline.sinks.length(), 1)
  // The graph's own conditions are validated through the host hook.
  let errors = validate_graph_conditions(document.graph, fn(expr) {
    if expr.contains("payload") {
      Ok(())
    } else {
      Err("unknown field")
    }
  })
  assert_eq(errors.length(), 0)
}

///|
test "a graph with direct source-to-sink is valid and merge accepts one input" {
  let direct = graph_doc(
    "\"graph\":{\"nodes\":[{\"id\":\"out\",\"kind\":\"sink\",\"sink\":{\"type\":\"stdout\"}}],\"edges\":[{\"from\":\"$source\",\"to\":\"out\"}]}",
  )
  match parse_graph_document(direct) {
    Ok(document) => {
      assert_eq(document.graph.routing, FirstMatch)
      assert_eq(document.graph.nodes.length(), 2)
    }
    Err(errors) => abort("direct graph rejected: \{errors}")
  }
  let one_input = graph_doc(
    "\"graph\":{\"nodes\":[{\"id\":\"t\",\"kind\":\"transform\",\"transform\":{\"type\":\"mbel-record\",\"filter\":\"payload.x > 1\"}}," +
    "{\"id\":\"m\",\"kind\":\"merge\",\"mode\":\"union\"},{\"id\":\"out\",\"kind\":\"sink\",\"sink\":{\"type\":\"stdout\"}}]," +
    "\"edges\":[{\"from\":\"$source\",\"to\":\"t\"},{\"from\":\"t\",\"to\":\"m\"},{\"from\":\"m\",\"to\":\"out\"}]}",
  )
  match parse_graph_document(one_input) {
    Ok(_) => ()
    Err(errors) => abort("single-input merge rejected: \{errors}")
  }
}

///|
test "graph rejects unknown fields, bad ids, unknown kinds and bad merge modes" {
  expect_graph_error(
    graph_doc(
      "\"graph\":{\"bogus\":1,\"nodes\":[{\"id\":\"out\",\"kind\":\"sink\",\"sink\":{\"type\":\"stdout\"}}],\"edges\":[{\"from\":\"$source\",\"to\":\"out\"}]}",
    ),
    "$.spec.graph.bogus",
    "unknown field",
  )
  expect_graph_error(
    graph_doc(
      "\"graph\":{\"nodes\":[{\"id\":\"Out\",\"kind\":\"sink\",\"sink\":{\"type\":\"stdout\"}}],\"edges\":[{\"from\":\"$source\",\"to\":\"Out\"}]}",
    ),
    "$.spec.graph.nodes[0].id",
    "1..64",
  )
  expect_graph_error(
    graph_doc(
      "\"graph\":{\"nodes\":[{\"id\":\"$source\",\"kind\":\"sink\",\"sink\":{\"type\":\"stdout\"}}],\"edges\":[]}",
    ),
    "$.spec.graph.nodes[0].id",
    "reserved",
  )
  expect_graph_error(
    graph_doc(
      "\"graph\":{\"nodes\":[{\"id\":\"x\",\"kind\":\"route\"}],\"edges\":[]}",
    ),
    "$.spec.graph.nodes[0].kind",
    "unsupported node kind",
  )
  expect_graph_error(
    graph_doc(
      "\"graph\":{\"nodes\":[{\"id\":\"m\",\"kind\":\"merge\",\"mode\":\"join\"}],\"edges\":[]}",
    ),
    "$.spec.graph.nodes[0].mode",
    "unsupported merge mode 'join'",
  )
  expect_graph_error(
    graph_doc(
      "\"graph\":{\"nodes\":[{\"id\":\"t\",\"kind\":\"transform\",\"transform\":{\"type\":\"mbel-record\",\"filter\":\"payload.x > 1\"},\"when\":\"x\"}],\"edges\":[]}",
    ),
    "$.spec.graph.nodes[0].when",
    "unknown field",
  )
  expect_graph_error(
    graph_doc(
      "\"graph\":{\"edge_routing\":\"round-robin\",\"nodes\":[{\"id\":\"out\",\"kind\":\"sink\",\"sink\":{\"type\":\"stdout\"}}],\"edges\":[{\"from\":\"$source\",\"to\":\"out\"}]}",
    ),
    "$.spec.graph.edge_routing",
    "unsupported edge_routing",
  )
  expect_graph_error(
    graph_doc(
      "\"graph\":{\"nodes\":[{\"id\":\"out\",\"kind\":\"sink\",\"sink\":{\"type\":\"stdout\"}}],\"edges\":[{\"from\":\"$source\",\"to\":\"out\",\"bogus\":1}]}",
    ),
    "$.spec.graph.edges[0].bogus",
    "unknown field",
  )
}

///|
test "graph accepts nested multi-level chains and explicit all routing" {
  let nested = graph_doc(
    "\"graph\":{\"edge_routing\":\"all\",\"nodes\":[" +
    "{\"id\":\"a\",\"kind\":\"transform\",\"transform\":{\"type\":\"mbel-record\",\"filter\":\"payload.x > 1\"}}," +
    "{\"id\":\"b\",\"kind\":\"transform\",\"transform\":{\"type\":\"mbel-record\",\"filter\":\"payload.x > 2\"}}," +
    "{\"id\":\"out\",\"kind\":\"sink\",\"sink\":{\"type\":\"stdout\"}}]," +
    "\"edges\":[{\"from\":\"$source\",\"to\":\"a\"},{\"from\":\"a\",\"to\":\"b\"},{\"from\":\"b\",\"to\":\"out\"}]}",
  )
  match parse_graph_document(nested) {
    Ok(document) => {
      assert_eq(document.graph.routing, All)
      assert_eq(document.graph.nodes.length(), 4)
      assert_eq(document.graph.edges.length(), 3)
    }
    Err(errors) => abort("nested chain rejected: \{errors}")
  }
}

///|
test "graph rejects mixing graph with transforms/sink and unknown top-level graph fields" {
  expect_graph_error(
    "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"dag-b1\"},\"spec\":{\"source\":{\"type\":\"file\",\"path\":\"in.jsonl\"},\"topic\":{\"name\":\"events\"},\"transforms\":[],\"sink\":{\"type\":\"stdout\"},\"graph\":{\"nodes\":[{\"id\":\"out\",\"kind\":\"sink\",\"sink\":{\"type\":\"stdout\"}}],\"edges\":[{\"from\":\"$source\",\"to\":\"out\"}]}}}",
    "$.spec.transforms", "must omit",
  )
  expect_graph_error(
    "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"dag-b1\"},\"spec\":{\"source\":{\"type\":\"file\",\"path\":\"in.jsonl\"},\"topic\":{\"name\":\"events\"}}}",
    "$.spec.graph", "requires spec.graph",
  )
}

///|
test "graph rejects duplicate ids, dangling edges, self-loops, sink fanout as source and duplicate edges" {
  expect_graph_error(
    graph_doc(
      "\"graph\":{\"nodes\":[{\"id\":\"a\",\"kind\":\"transform\",\"transform\":{\"type\":\"mbel-record\",\"filter\":\"payload.x > 1\"}},{\"id\":\"a\",\"kind\":\"sink\",\"sink\":{\"type\":\"stdout\"}}],\"edges\":[{\"from\":\"$source\",\"to\":\"a\"},{\"from\":\"a\",\"to\":\"a\"}]}",
    ),
    "$.spec.graph.nodes[1].id",
    "duplicate node id",
  )
  expect_graph_error(
    graph_doc(
      "\"graph\":{\"nodes\":[{\"id\":\"out\",\"kind\":\"sink\",\"sink\":{\"type\":\"stdout\"}}],\"edges\":[{\"from\":\"$source\",\"to\":\"missing\"}]}",
    ),
    "$.spec.graph.edges[0].to",
    "not a node id",
  )
  expect_graph_error(
    graph_doc(
      "\"graph\":{\"nodes\":[{\"id\":\"a\",\"kind\":\"transform\",\"transform\":{\"type\":\"mbel-record\",\"filter\":\"payload.x > 1\"}},{\"id\":\"out\",\"kind\":\"sink\",\"sink\":{\"type\":\"stdout\"}}],\"edges\":[{\"from\":\"$source\",\"to\":\"a\"},{\"from\":\"a\",\"to\":\"a\"},{\"from\":\"a\",\"to\":\"out\"}]}",
    ),
    "$.spec.graph.edges[1]",
    "self-loop",
  )
  expect_graph_error(
    graph_doc(
      "\"graph\":{\"nodes\":[{\"id\":\"out\",\"kind\":\"sink\",\"sink\":{\"type\":\"stdout\"}},{\"id\":\"t\",\"kind\":\"transform\",\"transform\":{\"type\":\"mbel-record\",\"filter\":\"payload.x > 1\"}}],\"edges\":[{\"from\":\"$source\",\"to\":\"out\"},{\"from\":\"out\",\"to\":\"t\"},{\"from\":\"t\",\"to\":\"out\"}]}",
    ),
    "$.spec.graph.edges[1].from",
    "cannot have outgoing",
  )
  expect_graph_error(
    graph_doc(
      "\"graph\":{\"nodes\":[{\"id\":\"a\",\"kind\":\"transform\",\"transform\":{\"type\":\"mbel-record\",\"filter\":\"payload.x > 1\"}},{\"id\":\"out\",\"kind\":\"sink\",\"sink\":{\"type\":\"stdout\"}}],\"edges\":[{\"from\":\"$source\",\"to\":\"a\"},{\"from\":\"$source\",\"to\":\"a\"},{\"from\":\"a\",\"to\":\"out\"}]}",
    ),
    "$.spec.graph.edges[1]",
    "duplicate edge",
  )
  expect_graph_error(
    graph_doc(
      "\"graph\":{\"nodes\":[{\"id\":\"a\",\"kind\":\"transform\",\"transform\":{\"type\":\"mbel-record\",\"filter\":\"payload.x > 1\"}},{\"id\":\"out\",\"kind\":\"sink\",\"sink\":{\"type\":\"stdout\"}}],\"edges\":[{\"from\":\"$source\",\"to\":\"a\"},{\"from\":\"a\",\"to\":\"$source\"},{\"from\":\"a\",\"to\":\"out\"}]}",
    ),
    "$.spec.graph.edges[1].to",
    "cannot have incoming",
  )
}

///|
test "graph rejects cycles, unreachable nodes, no-sink and dead ends" {
  expect_graph_error(
    graph_doc(
      "\"graph\":{\"nodes\":[{\"id\":\"a\",\"kind\":\"transform\",\"transform\":{\"type\":\"mbel-record\",\"filter\":\"payload.x > 1\"}},{\"id\":\"b\",\"kind\":\"transform\",\"transform\":{\"type\":\"mbel-record\",\"filter\":\"payload.x < 1\"}},{\"id\":\"out\",\"kind\":\"sink\",\"sink\":{\"type\":\"stdout\"}}],\"edges\":[{\"from\":\"$source\",\"to\":\"a\"},{\"from\":\"a\",\"to\":\"b\"},{\"from\":\"b\",\"to\":\"a\"},{\"from\":\"b\",\"to\":\"out\"}]}",
    ),
    "$.spec.graph.edges",
    "directed cycle",
  )
  expect_graph_error(
    graph_doc(
      "\"graph\":{\"nodes\":[{\"id\":\"a\",\"kind\":\"transform\",\"transform\":{\"type\":\"mbel-record\",\"filter\":\"payload.x > 1\"}},{\"id\":\"orphan\",\"kind\":\"transform\",\"transform\":{\"type\":\"mbel-record\",\"filter\":\"payload.x < 1\"}},{\"id\":\"out\",\"kind\":\"sink\",\"sink\":{\"type\":\"stdout\"}}],\"edges\":[{\"from\":\"$source\",\"to\":\"a\"},{\"from\":\"a\",\"to\":\"out\"},{\"from\":\"orphan\",\"to\":\"out\"}]}",
    ),
    "$.spec.graph.nodes[1]",
    "not reachable",
  )
  expect_graph_error(
    graph_doc(
      "\"graph\":{\"nodes\":[{\"id\":\"a\",\"kind\":\"transform\",\"transform\":{\"type\":\"mbel-record\",\"filter\":\"payload.x > 1\"}}],\"edges\":[{\"from\":\"$source\",\"to\":\"a\"}]}",
    ),
    "$.spec.graph.nodes",
    "at least one sink",
  )
  expect_graph_error(
    graph_doc(
      "\"graph\":{\"nodes\":[{\"id\":\"a\",\"kind\":\"transform\",\"transform\":{\"type\":\"mbel-record\",\"filter\":\"payload.x > 1\"}},{\"id\":\"b\",\"kind\":\"transform\",\"transform\":{\"type\":\"mbel-record\",\"filter\":\"payload.x < 1\"}},{\"id\":\"out\",\"kind\":\"sink\",\"sink\":{\"type\":\"stdout\"}}],\"edges\":[{\"from\":\"$source\",\"to\":\"a\"},{\"from\":\"a\",\"to\":\"b\"},{\"from\":\"a\",\"to\":\"out\"}]}",
    ),
    "$.spec.graph.nodes[1]",
    "no path to a sink",
  )
}

///|
test "graph rejects a sink with no incoming edge" {
  expect_graph_error(
    graph_doc(
      "\"graph\":{\"nodes\":[{\"id\":\"out\",\"kind\":\"sink\",\"sink\":{\"type\":\"stdout\"}}],\"edges\":[]}",
    ),
    "$.spec.graph.nodes[0]",
    "no incoming edge",
  )
}

///|
test "graph rejects incompatible merge schemas but accepts equal projected shapes" {
  let incompatible = graph_doc(
    "\"graph\":{\"nodes\":[" +
    "{\"id\":\"high\",\"kind\":\"transform\",\"transform\":{\"type\":\"mbel-record\",\"filter\":\"payload.score >= 80\",\"project\":{\"score\":\"payload.score\"}}}," +
    "{\"id\":\"low\",\"kind\":\"transform\",\"transform\":{\"type\":\"mbel-record\",\"filter\":\"payload.score < 80\",\"project\":{\"level\":\"payload.level\"}}}," +
    "{\"id\":\"merge\",\"kind\":\"merge\",\"mode\":\"union\"}," +
    "{\"id\":\"out\",\"kind\":\"sink\",\"sink\":{\"type\":\"stdout\"}}]," +
    "\"edges\":[{\"from\":\"$source\",\"to\":\"high\"},{\"from\":\"$source\",\"to\":\"low\"}," +
    "{\"from\":\"high\",\"to\":\"merge\"},{\"from\":\"low\",\"to\":\"merge\"},{\"from\":\"merge\",\"to\":\"out\"}]}",
  )
  expect_graph_error(
    incompatible, "$.spec.graph.nodes[2]", "incompatible input schemas",
  )
  match parse_graph_document(valid_branch_graph()) {
    Ok(_) => ()
    Err(errors) => abort("equal projected schemas rejected: \{errors}")
  }
}

///|
test "graph node transform errors are remapped from the synthetic linear path" {
  expect_graph_error(
    graph_doc(
      "\"graph\":{\"nodes\":[{\"id\":\"t\",\"kind\":\"transform\",\"transform\":{\"type\":\"mbel-record\",\"filter\":\"payload.x > 1\",\"bogus\":1}},{\"id\":\"out\",\"kind\":\"sink\",\"sink\":{\"type\":\"stdout\"}}],\"edges\":[{\"from\":\"$source\",\"to\":\"t\"},{\"from\":\"t\",\"to\":\"out\"}]}",
    ),
    "$.spec.graph.nodes[0].bogus",
    "not allowed here",
  )
}

///|
test "graph merges join and as-of fixed schemas and rejects a mismatch" {
  let join_vs_asof = graph_doc_state(
    "\"graph\":{\"nodes\":[" +
    "{\"id\":\"j\",\"kind\":\"transform\",\"transform\":{\"type\":\"join\",\"right\":\"lookup\",\"how\":\"inner\",\"on\":\"left.payload.id == right.payload.id\",\"window_ms\":1000}}," +
    "{\"id\":\"m\",\"kind\":\"merge\",\"mode\":\"union\"},{\"id\":\"out\",\"kind\":\"sink\",\"sink\":{\"type\":\"stdout\"}}]," +
    "\"edges\":[{\"from\":\"$source\",\"to\":\"j\"},{\"from\":\"j\",\"to\":\"m\"},{\"from\":\"m\",\"to\":\"out\"}]}",
  )
  // A one-input merge inherits the join's known schema, so this is valid.
  match parse_graph_document(join_vs_asof) {
    Ok(_) => ()
    Err(errors) => abort("one-input join merge rejected: \{errors}")
  }
  // Join {left,right} vs AsOf {probe,table,as_of} through a two-input merge
  // is a clear mismatch.
  let real_mismatch = graph_doc_state(
    "\"graph\":{\"nodes\":[" +
    "{\"id\":\"j\",\"kind\":\"transform\",\"transform\":{\"type\":\"join\",\"right\":\"lookup\",\"how\":\"inner\",\"on\":\"left.payload.id == right.payload.id\",\"window_ms\":1000}}," +
    "{\"id\":\"a\",\"kind\":\"transform\",\"transform\":{\"type\":\"as-of\",\"id\":\"a1\",\"table\":\"lookup\",\"probe_key\":\"payload.id\",\"table_key\":\"payload.id\"}}," +
    "{\"id\":\"m\",\"kind\":\"merge\",\"mode\":\"union\"},{\"id\":\"out\",\"kind\":\"sink\",\"sink\":{\"type\":\"stdout\"}}]," +
    "\"edges\":[{\"from\":\"$source\",\"to\":\"j\"},{\"from\":\"$source\",\"to\":\"a\"}," +
    "{\"from\":\"j\",\"to\":\"m\"},{\"from\":\"a\",\"to\":\"m\"},{\"from\":\"m\",\"to\":\"out\"}]}",
  )
  expect_graph_error(
    real_mismatch, "$.spec.graph.nodes[2]", "incompatible input schemas",
  )
}

///|
test "host expression hook reports each invalid edge condition at its graph path" {
  let document = match parse_graph_document(valid_branch_graph()) {
    Ok(document) => document
    Err(errors) => abort("valid graph rejected: \{errors}")
  }
  let errors = validate_graph_conditions(document.graph, fn(expr) {
    if expr.contains("$source") || expr.contains("bad") {
      Err("unknown identifier")
    } else {
      Ok(())
    }
  })
  // None of the valid graph's conditions contains "$source"/"bad".
  assert_eq(errors.length(), 0)
  let graph = document.graph
  let broken = Graph::{
    routing: graph.routing,
    nodes: graph.nodes,
    on_no_match: graph.on_no_match,
    partitions: graph.partitions,
    partition_by: graph.partition_by,
    edges: [
      GraphEdge::{ from: "$source", to: "high", when: Some("bad syntax"), },
      GraphEdge::{
        from: "$source",
        to: "low",
        when: Some("payload.score < 80"),
      },
      GraphEdge::{ from: "high", to: "merge", when: None, },
      GraphEdge::{ from: "low", to: "merge", when: None, },
      GraphEdge::{ from: "merge", to: "out", when: None, },
    ],
  }
  let bad = validate_graph_conditions(broken, fn(expr) {
    if expr.contains("bad") {
      Err("unknown identifier")
    } else {
      Ok(())
    }
  })
  assert_eq(bad.length(), 1)
  assert_eq(bad[0].path, "$.spec.graph.edges[0].when")
  assert_true(bad[0].message.contains("unknown identifier"))
}

///|
test "graph on_no_match defaults to drop and dead_letter requires a DLQ topic" {
  let document = match parse_graph_document(valid_branch_graph()) {
    Ok(document) => document
    Err(errors) => abort("valid graph rejected: \{errors}")
  }
  assert_eq(document.graph.on_no_match, Drop)
  assert_eq(graph_from_legacy(legacy_spec()).on_no_match, Drop)
  let with_dlq = graph_doc(
    "\"dead_letter\":{\"topic\":\"events.dlq\"},\"graph\":{\"on_no_match\":\"dead_letter\",\"nodes\":[{\"id\":\"out\",\"kind\":\"sink\",\"sink\":{\"type\":\"stdout\"}}],\"edges\":[{\"from\":\"$source\",\"to\":\"out\"}]}",
  )
  match parse_graph_document(with_dlq) {
    Ok(document) => assert_eq(document.graph.on_no_match, DeadLetter)
    Err(errors) =>
      abort("dead_letter policy with a DLQ topic rejected: \{errors}")
  }
  expect_graph_error(
    graph_doc(
      "\"graph\":{\"on_no_match\":\"dead_letter\",\"nodes\":[{\"id\":\"out\",\"kind\":\"sink\",\"sink\":{\"type\":\"stdout\"}}],\"edges\":[{\"from\":\"$source\",\"to\":\"out\"}]}",
    ),
    "$.spec.graph.on_no_match",
    "requires spec.dead_letter.topic",
  )
  expect_graph_error(
    graph_doc(
      "\"dead_letter\":{\"topic\":\"events.dlq\"},\"graph\":{\"on_no_match\":\"park\",\"nodes\":[{\"id\":\"out\",\"kind\":\"sink\",\"sink\":{\"type\":\"stdout\"}}],\"edges\":[{\"from\":\"$source\",\"to\":\"out\"}]}",
    ),
    "$.spec.graph.on_no_match",
    "unsupported on_no_match",
  )
}

///|
test "merge accepts keyed and barrier modes; barrier needs two inputs and a state topic" {
  let keyed = graph_doc(
    "\"graph\":{\"nodes\":[{\"id\":\"a\",\"kind\":\"transform\",\"transform\":{\"type\":\"mbel-record\",\"filter\":\"true\"}}," +
    "{\"id\":\"b\",\"kind\":\"transform\",\"transform\":{\"type\":\"mbel-record\",\"filter\":\"true\"}}," +
    "{\"id\":\"m\",\"kind\":\"merge\",\"mode\":\"keyed\"},{\"id\":\"out\",\"kind\":\"sink\",\"sink\":{\"type\":\"stdout\"}}]," +
    "\"edges\":[{\"from\":\"$source\",\"to\":\"a\"},{\"from\":\"$source\",\"to\":\"b\"},{\"from\":\"a\",\"to\":\"m\"},{\"from\":\"b\",\"to\":\"m\"},{\"from\":\"m\",\"to\":\"out\"}]}",
  )
  match parse_graph_document(keyed) {
    Ok(document) =>
      match document.graph.nodes[3].kind {
        Merge(mode) => assert_eq(mode, "keyed")
        _ => abort("keyed merge did not keep its mode")
      }
    Err(errors) => abort("keyed merge rejected: \{errors}")
  }
  let barrier = graph_doc_state(
    "\"graph\":{\"nodes\":[{\"id\":\"a\",\"kind\":\"transform\",\"transform\":{\"type\":\"mbel-record\",\"filter\":\"true\"}}," +
    "{\"id\":\"b\",\"kind\":\"transform\",\"transform\":{\"type\":\"mbel-record\",\"filter\":\"true\"}}," +
    "{\"id\":\"m\",\"kind\":\"merge\",\"mode\":\"barrier\"},{\"id\":\"out\",\"kind\":\"sink\",\"sink\":{\"type\":\"stdout\"}}]," +
    "\"edges\":[{\"from\":\"$source\",\"to\":\"a\"},{\"from\":\"$source\",\"to\":\"b\"},{\"from\":\"a\",\"to\":\"m\"},{\"from\":\"b\",\"to\":\"m\"},{\"from\":\"m\",\"to\":\"out\"}]}",
  )
  match parse_graph_document(barrier) {
    Ok(document) =>
      match document.graph.nodes[3].kind {
        Merge(mode) => assert_eq(mode, "barrier")
        _ => abort("barrier merge did not keep its mode")
      }
    Err(errors) => abort("barrier merge rejected: \{errors}")
  }
  // barrier with only one incoming edge is refused by name at the node path.
  expect_graph_error(
    graph_doc_state(
      "\"graph\":{\"nodes\":[{\"id\":\"a\",\"kind\":\"transform\",\"transform\":{\"type\":\"mbel-record\",\"filter\":\"true\"}}," +
      "{\"id\":\"m\",\"kind\":\"merge\",\"mode\":\"barrier\"},{\"id\":\"out\",\"kind\":\"sink\",\"sink\":{\"type\":\"stdout\"}}]," +
      "\"edges\":[{\"from\":\"$source\",\"to\":\"a\"},{\"from\":\"a\",\"to\":\"m\"},{\"from\":\"m\",\"to\":\"out\"}]}",
    ),
    "$.spec.graph.nodes[1].mode",
    "barrier merge requires at least 2 incoming edges",
  )
  // barrier buffers live in the state topic (same rule as join/as-of).
  expect_graph_error(
    graph_doc(
      "\"graph\":{\"nodes\":[{\"id\":\"a\",\"kind\":\"transform\",\"transform\":{\"type\":\"mbel-record\",\"filter\":\"true\"}}," +
      "{\"id\":\"b\",\"kind\":\"transform\",\"transform\":{\"type\":\"mbel-record\",\"filter\":\"true\"}}," +
      "{\"id\":\"m\",\"kind\":\"merge\",\"mode\":\"barrier\"},{\"id\":\"out\",\"kind\":\"sink\",\"sink\":{\"type\":\"stdout\"}}]," +
      "\"edges\":[{\"from\":\"$source\",\"to\":\"a\"},{\"from\":\"$source\",\"to\":\"b\"},{\"from\":\"a\",\"to\":\"m\"},{\"from\":\"b\",\"to\":\"m\"},{\"from\":\"m\",\"to\":\"out\"}]}",
    ),
    "$.spec.state",
    "barrier merge requires a state topic",
  )
}

///|
test "graph partitions default to 1 and parse keyed lane configuration" {
  match parse_graph_document(valid_branch_graph()) {
    Ok(document) => {
      assert_eq(document.graph.partitions, 1)
      assert_eq(document.graph.partition_by, None)
    }
    Err(errors) => abort("default graph rejected: \{errors}")
  }
  let keyed = graph_doc(
    "\"graph\":{\"partitions\":4,\"partition_by\":\"payload.user_id\",\"nodes\":[{\"id\":\"out\",\"kind\":\"sink\",\"sink\":{\"type\":\"stdout\"}}],\"edges\":[{\"from\":\"$source\",\"to\":\"out\"}]}",
  )
  match parse_graph_document(keyed) {
    Ok(document) => {
      assert_eq(document.graph.partitions, 4)
      assert_eq(document.graph.partition_by, Some("payload.user_id"))
    }
    Err(errors) => abort("partitioned graph rejected: \{errors}")
  }
  let by_key = graph_doc(
    "\"graph\":{\"partitions\":2,\"nodes\":[{\"id\":\"out\",\"kind\":\"sink\",\"sink\":{\"type\":\"stdout\"}}],\"edges\":[{\"from\":\"$source\",\"to\":\"out\"}]}",
  )
  match parse_graph_document(by_key) {
    Ok(document) => {
      assert_eq(document.graph.partitions, 2)
      assert_eq(document.graph.partition_by, None)
    }
    Err(errors) => abort("record-key partitioned graph rejected: \{errors}")
  }
  // The legacy sugar is always the unpartitioned graph.
  let legacy = graph_from_legacy(legacy_spec())
  assert_eq(legacy.partitions, 1)
  assert_eq(legacy.partition_by, None)
}

///|
test "graph partition bounds and partition_by without lanes are refused by name" {
  expect_graph_error(
    graph_doc(
      "\"graph\":{\"partitions\":0,\"nodes\":[{\"id\":\"out\",\"kind\":\"sink\",\"sink\":{\"type\":\"stdout\"}}],\"edges\":[{\"from\":\"$source\",\"to\":\"out\"}]}",
    ),
    "$.spec.graph.partitions",
    "between 1 and 16",
  )
  expect_graph_error(
    graph_doc(
      "\"graph\":{\"partitions\":17,\"nodes\":[{\"id\":\"out\",\"kind\":\"sink\",\"sink\":{\"type\":\"stdout\"}}],\"edges\":[{\"from\":\"$source\",\"to\":\"out\"}]}",
    ),
    "$.spec.graph.partitions",
    "between 1 and 16",
  )
  expect_graph_error(
    graph_doc(
      "\"graph\":{\"partitions\":2.5,\"nodes\":[{\"id\":\"out\",\"kind\":\"sink\",\"sink\":{\"type\":\"stdout\"}}],\"edges\":[{\"from\":\"$source\",\"to\":\"out\"}]}",
    ),
    "$.spec.graph.partitions",
    "between 1 and 16",
  )
  expect_graph_error(
    graph_doc(
      "\"graph\":{\"partitions\":\"2\",\"nodes\":[{\"id\":\"out\",\"kind\":\"sink\",\"sink\":{\"type\":\"stdout\"}}],\"edges\":[{\"from\":\"$source\",\"to\":\"out\"}]}",
    ),
    "$.spec.graph.partitions",
    "must be a number",
  )
  expect_graph_error(
    graph_doc(
      "\"graph\":{\"partition_by\":\"payload.k\",\"nodes\":[{\"id\":\"out\",\"kind\":\"sink\",\"sink\":{\"type\":\"stdout\"}}],\"edges\":[{\"from\":\"$source\",\"to\":\"out\"}]}",
    ),
    "$.spec.graph.partition_by",
    "requires partitions >= 2",
  )
  expect_graph_error(
    graph_doc(
      "\"graph\":{\"partitions\":2,\"partition_by\":\"\",\"nodes\":[{\"id\":\"out\",\"kind\":\"sink\",\"sink\":{\"type\":\"stdout\"}}],\"edges\":[{\"from\":\"$source\",\"to\":\"out\"}]}",
    ),
    "$.spec.graph.partition_by",
    "must not be empty",
  )
  expect_graph_error(
    graph_doc(
      "\"graph\":{\"partitions\":2,\"partition_by\":7,\"nodes\":[{\"id\":\"out\",\"kind\":\"sink\",\"sink\":{\"type\":\"stdout\"}}],\"edges\":[{\"from\":\"$source\",\"to\":\"out\"}]}",
    ),
    "$.spec.graph.partition_by",
    "must be a string",
  )
  // Unknown graph keys stay refused.
  expect_graph_error(
    graph_doc(
      "\"graph\":{\"partition_keys\":4,\"nodes\":[{\"id\":\"out\",\"kind\":\"sink\",\"sink\":{\"type\":\"stdout\"}}],\"edges\":[{\"from\":\"$source\",\"to\":\"out\"}]}",
    ),
    "$.spec.graph.partition_keys",
    "unknown field",
  )
}

///|
test "graph_partition_of is deterministic FNV-1a modulo lanes and pins the empty key to lane 0" {
  assert_eq(graph_partition_of(b"", 4), 0)
  assert_eq(graph_partition_of(b"a", 1), 0)
  // Pinned vectors: FNV-1a 64 over the raw bytes, modulo the lane count.
  assert_eq(graph_partition_of(b"a", 2), 0)
  assert_eq(graph_partition_of(b"b", 2), 1)
  assert_eq(graph_partition_of(b"a", 16), 12)
  assert_eq(graph_partition_of(b"b", 16), 5)
  assert_eq(graph_partition_of(b"c", 16), 2)
  assert_eq(graph_partition_of(b"user-1", 16), 4)
  assert_eq(graph_partition_of(b"user-2", 16), 13)
}

///|
test "C5a: a graph document carrying delivery.transactional parses inside the closed loop" {
  let one = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"dag-txn\"},\"spec\":{\"source\":{\"type\":\"topic\",\"name\":\"events\",\"from\":\"beginning\"},\"topic\":{\"name\":\"events\"},\"state\":{\"topic\":\"dag-state\"},\"delivery\":{\"transactional\":true},\"graph\":{\"edge_routing\":\"first-match\",\"nodes\":[{\"id\":\"out\",\"kind\":\"sink\",\"sink\":{\"type\":\"topic\",\"name\":\"out-topic\"}}],\"edges\":[{\"from\":\"$source\",\"to\":\"out\"}]}}}"
  match parse_graph_document(one) {
    Ok(document) => {
      assert_true(document.pipeline.transactional)
      assert_eq(document.pipeline.sinks.length(), 1)
      assert_true(document.graph.routing is FirstMatch)
    }
    Err(errors) => abort("valid transactional graph rejected: \{errors}")
  }
  // C5a: several internal topic sinks on one graph (fan-out branches + merge).
  let multi = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"dag-txn-multi\"},\"spec\":{\"source\":{\"type\":\"topic\",\"name\":\"events\",\"from\":\"beginning\"},\"topic\":{\"name\":\"events\"},\"state\":{\"topic\":\"dag-state\"},\"delivery\":{\"transactional\":true},\"graph\":{\"edge_routing\":\"all\",\"nodes\":[{\"id\":\"hi\",\"kind\":\"transform\",\"transform\":{\"type\":\"mbel-record\",\"filter\":\"payload.x >= 2\"}},{\"id\":\"merge\",\"kind\":\"merge\",\"mode\":\"union\"},{\"id\":\"sink-a\",\"kind\":\"sink\",\"sink\":{\"type\":\"topic\",\"name\":\"out-a\"}},{\"id\":\"sink-b\",\"kind\":\"sink\",\"sink\":{\"type\":\"topic\",\"name\":\"out-b\"}}],\"edges\":[{\"from\":\"$source\",\"to\":\"hi\",\"when\":\"payload.x >= 2\"},{\"from\":\"hi\",\"to\":\"sink-a\"},{\"from\":\"hi\",\"to\":\"merge\"},{\"from\":\"merge\",\"to\":\"sink-b\"}]}}}"
  match parse_graph_document(multi) {
    Ok(document) => {
      assert_true(document.pipeline.transactional)
      assert_eq(document.pipeline.sinks.length(), 2)
      assert_true(document.graph.routing is All)
    }
    Err(errors) =>
      abort("valid multi-sink transactional graph rejected: \{errors}")
  }
  // graph-only shapes outside the closure are refused by name
  let dlq = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"dag-txn-dlq\"},\"spec\":{\"source\":{\"type\":\"topic\",\"name\":\"events\",\"from\":\"beginning\"},\"topic\":{\"name\":\"events\"},\"state\":{\"topic\":\"dag-state\"},\"delivery\":{\"transactional\":true},\"graph\":{\"edge_routing\":\"all\",\"on_no_match\":\"dead_letter\",\"nodes\":[{\"id\":\"out\",\"kind\":\"sink\",\"sink\":{\"type\":\"topic\",\"name\":\"out-topic\"}}],\"edges\":[{\"from\":\"$source\",\"to\":\"out\"}]}}}"
  expect_graph_error(
    dlq, "$.spec.graph.on_no_match", "does not write dead letters",
  )
  // with a declared DLQ topic the linear closure refuses the dead-letter
  // write first, still by name
  let dlq_topic = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"dag-txn-dlq2\"},\"spec\":{\"source\":{\"type\":\"topic\",\"name\":\"events\",\"from\":\"beginning\"},\"topic\":{\"name\":\"events\"},\"state\":{\"topic\":\"dag-state\"},\"dead_letter\":{\"topic\":\"dlq\"},\"delivery\":{\"transactional\":true},\"graph\":{\"edge_routing\":\"all\",\"on_no_match\":\"dead_letter\",\"nodes\":[{\"id\":\"out\",\"kind\":\"sink\",\"sink\":{\"type\":\"topic\",\"name\":\"out-topic\"}}],\"edges\":[{\"from\":\"$source\",\"to\":\"out\"}]}}}"
  expect_graph_error(
    dlq_topic, "$.spec.delivery.transactional", "does not include dead-letter writes",
  )
  let lanes = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"dag-txn-lanes\"},\"spec\":{\"source\":{\"type\":\"topic\",\"name\":\"events\",\"from\":\"beginning\"},\"topic\":{\"name\":\"events\"},\"state\":{\"topic\":\"dag-state\"},\"delivery\":{\"transactional\":true},\"graph\":{\"edge_routing\":\"all\",\"partitions\":2,\"nodes\":[{\"id\":\"out\",\"kind\":\"sink\",\"sink\":{\"type\":\"topic\",\"name\":\"out-topic\"}}],\"edges\":[{\"from\":\"$source\",\"to\":\"out\"}]}}}"
  expect_graph_error(
    lanes, "$.spec.graph.partitions", "single-lane graphs only",
  )
  // external sinks and joins stay outside the transactional closure
  let stdout = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"dag-txn-stdout\"},\"spec\":{\"source\":{\"type\":\"topic\",\"name\":\"events\",\"from\":\"beginning\"},\"topic\":{\"name\":\"events\"},\"state\":{\"topic\":\"dag-state\"},\"delivery\":{\"transactional\":true},\"graph\":{\"edge_routing\":\"all\",\"nodes\":[{\"id\":\"out\",\"kind\":\"sink\",\"sink\":{\"type\":\"stdout\"}}],\"edges\":[{\"from\":\"$source\",\"to\":\"out\"}]}}}"
  expect_graph_error(
    stdout, "$.spec.delivery.transactional", "supports only internal topic sinks",
  )
  let joined = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"dag-txn-join\"},\"spec\":{\"source\":{\"type\":\"topic\",\"name\":\"events\",\"from\":\"beginning\"},\"sources\":{\"lookup\":{\"type\":\"topic\",\"name\":\"lookup-topic\",\"from\":\"beginning\"}},\"topic\":{\"name\":\"events\"},\"state\":{\"topic\":\"dag-state\"},\"delivery\":{\"transactional\":true},\"graph\":{\"edge_routing\":\"all\",\"nodes\":[{\"id\":\"join\",\"kind\":\"transform\",\"transform\":{\"type\":\"join\",\"right\":\"lookup\",\"how\":\"inner\",\"on\":\"left.payload.id == right.payload.id\",\"window_ms\":1000,\"left_key\":\"payload.id\",\"right_key\":\"payload.id\",\"left_time_field\":\"ts\",\"right_time_field\":\"ts\",\"time_format\":\"epoch_ms\"}},{\"id\":\"out\",\"kind\":\"sink\",\"sink\":{\"type\":\"topic\",\"name\":\"out-topic\"}}],\"edges\":[{\"from\":\"$source\",\"to\":\"join\"},{\"from\":\"join\",\"to\":\"out\"}]}}}"
  expect_graph_error(
    joined, "$.spec.delivery.transactional", "does not support extra sources/joins",
  )
  // persistent barrier merges stay outside the transactional closure (union
  // and keyed merges are allowed; a barrier keeps pending rounds across runs)
  let barrier = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"dag-txn-barrier\"},\"spec\":{\"source\":{\"type\":\"topic\",\"name\":\"events\",\"from\":\"beginning\"},\"topic\":{\"name\":\"events\"},\"state\":{\"topic\":\"dag-state\"},\"delivery\":{\"transactional\":true},\"graph\":{\"edge_routing\":\"all\",\"nodes\":[{\"id\":\"a\",\"kind\":\"transform\",\"transform\":{\"type\":\"mbel-record\",\"filter\":\"payload.x >= 0\"}},{\"id\":\"b\",\"kind\":\"transform\",\"transform\":{\"type\":\"mbel-record\",\"filter\":\"payload.x < 0\"}},{\"id\":\"merge\",\"kind\":\"merge\",\"mode\":\"barrier\"},{\"id\":\"out\",\"kind\":\"sink\",\"sink\":{\"type\":\"topic\",\"name\":\"out-topic\"}}],\"edges\":[{\"from\":\"$source\",\"to\":\"a\"},{\"from\":\"$source\",\"to\":\"b\"},{\"from\":\"a\",\"to\":\"merge\"},{\"from\":\"b\",\"to\":\"merge\"},{\"from\":\"merge\",\"to\":\"out\"}]}}}"
  expect_graph_error(barrier, "$.spec.graph.nodes", "persistent barrier merges")
}
