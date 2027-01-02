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
