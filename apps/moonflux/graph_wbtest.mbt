// SPDX-License-Identifier: Apache-2.0
// B1 host-side check: edge `when` expressions are validated by the same
// mbel record front end as every other rule asset. The pure compiler
// owns graph structure; the host owns expression syntax/type checking.

///|
fn edge_graph(when_text : String) -> String {
  "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"dag-b1\"},\"spec\":{\"source\":{\"type\":\"file\",\"path\":\"in.jsonl\"},\"topic\":{\"name\":\"events\"},\"graph\":{\"nodes\":[{\"id\":\"t\",\"kind\":\"transform\",\"transform\":{\"type\":\"mbel-record\",\"filter\":\"payload.score >= 80\"}},{\"id\":\"out\",\"kind\":\"sink\",\"sink\":{\"type\":\"stdout\"}}],\"edges\":[{\"from\":\"$source\",\"to\":\"t\",\"when\":" +
  when_text +
  "},{\"from\":\"t\",\"to\":\"out\"}]}}}"
}

///|
fn check_edge_expression(expression : String) -> Result[Unit, String] {
  match @transform.compile_record(Some(expression), [], None, None, []) {
    Ok(_) => Ok(())
    Err(e) => Err(e)
  }
}

///|
test "graph edge conditions validate through the host mbel front end" {
  let good = edge_graph("\"payload.score >= 80\"")
  let document = match @pipeline.parse_graph_document(good) {
    Ok(document) => document
    Err(errors) => abort("valid graph rejected: \{errors}")
  }
  assert_eq(
    @pipeline.validate_graph_conditions(document.graph, check_edge_expression).length(),
    0,
  )
  let bad = edge_graph("\"payload.score >=\"")
  let bad_document = match @pipeline.parse_graph_document(bad) {
    Ok(document) => document
    Err(errors) => abort("structurally valid graph rejected: \{errors}")
  }
  let errors = @pipeline.validate_graph_conditions(
    bad_document.graph,
    check_edge_expression,
  )
  assert_eq(errors.length(), 1)
  assert_eq(errors[0].path, "$.spec.graph.edges[0].when")
  assert_true(errors[0].message.contains("static check"))
}

///|
test "partition_by compiles with the mbel record front end and fails closed on null" {
  let expression = match @transform.compile_partition_by("payload.k") {
    Ok(expression) => expression
    Err(e) => abort("valid partition_by rejected: \{e}")
  }
  let record = @protocol.Record::{
    timestamp: 0L,
    key: b"",
    value: @utf8.encode("{\"k\":\"a\"}"),
    headers: [],
  }
  match @transform.partition_by_text(expression, record) {
    Ok(text) => assert_eq(text, "\"a\"")
    Err(e) => abort("partition_by evaluation failed: \{e}")
  }
  let missing = match @transform.compile_partition_by("payload.missing") {
    Ok(expression) => expression
    Err(e) => abort("missing-field partition_by rejected: \{e}")
  }
  match @transform.partition_by_text(missing, record) {
    Ok(_) => abort("null partition_by unexpectedly produced a key")
    Err(e) => assert_true(e.contains("evaluated to null"))
  }
  match @transform.compile_partition_by("payload.k >>> 1") {
    Ok(_) => abort("invalid partition_by unexpectedly compiled")
    Err(e) => assert_true(e.contains("partition_by:"))
  }
  // Host validation surfaces the same refusal at the graph path.
  let bad = edge_graph("\"payload.score >= 80\"").replace(
    old="\"nodes\":[",
    new="\"partitions\":2,\"partition_by\":\"payload.k >>> 1\",\"nodes\":[",
  )
  let document = match @pipeline.parse_graph_document(bad) {
    Ok(document) => document
    Err(errors) =>
      abort("structurally valid partitioned graph rejected: \{errors}")
  }
  match validate_graph_partition_host(document.graph) {
    Ok(_) => abort("invalid partition_by passed host validation")
    Err(e) => assert_true(e.contains("$.spec.graph.partition_by"))
  }
  let good = edge_graph("\"payload.score >= 80\"").replace(
    old="\"nodes\":[",
    new="\"partitions\":2,\"partition_by\":\"payload.score\",\"nodes\":[",
  )
  let good_document = match @pipeline.parse_graph_document(good) {
    Ok(document) => document
    Err(errors) => abort("valid partitioned graph rejected: \{errors}")
  }
  assert_eq(validate_graph_partition_host(good_document.graph), Ok(()))
}
