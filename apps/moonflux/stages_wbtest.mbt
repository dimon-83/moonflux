// SPDX-License-Identifier: Apache-2.0
// Whitebox tests for the linear stage compiler: stage split shape, generated
// topic/group/state names, plan/set rendering, and refusals by name.

///|
fn stage_wb_fixture(source : String, sink : String, extra : String) -> String {
  "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"stage-wb\"},\"spec\":{\"source\":" +
  source +
  ",\"topic\":{\"name\":\"stage-wb-in\"},\"transforms\":[" +
  "{\"type\":\"mbel-record\",\"filter\":\"true\"}," +
  "{\"type\":\"mbel-record\",\"filter\":\"true\"}," +
  "{\"type\":\"mbel-record\",\"filter\":\"true\"}," +
  "{\"type\":\"mbel-record\",\"filter\":\"true\"}]," +
  "\"sink\":" +
  sink +
  extra +
  "}}"
}

///|
test "stage plan splits a linear pipeline into local stage tasks" {
  let text = stage_wb_fixture(
    "{\"type\":\"file\",\"path\":\"in.jsonl\"}", "{\"type\":\"file\",\"path\":\"out.jsonl\"}",
    ",\"state\":{\"topic\":\"stage-wb-state\"}",
  )
  let plan = match
    compile_stage_plan(text, "spec.json", 2, ["worker-a", "worker-b"], "local") {
    Ok(plan) => plan
    Err(e) => abort("valid local stage split rejected: \{e}")
  }
  assert_eq(plan.tasks.length(), 2)
  assert_eq(plan.tasks[0].name, "stage-wb-stage-0")
  assert_eq(plan.tasks[1].name, "stage-wb-stage-1")
  assert_eq(plan.tasks[0].target, Some("worker-a"))
  assert_eq(plan.tasks[1].target, Some("worker-b"))
  assert_eq(plan.tasks[0].start, 0)
  assert_eq(plan.tasks[0].end, 2)
  assert_eq(plan.tasks[1].start, 2)
  assert_eq(plan.tasks[1].end, 4)
  assert_eq(plan.generated_topics, [
    "stage-wb-stage-0-in", "stage-wb-stage-0-out", "stage-wb-stage-0-state", "stage-wb-stage-1-state",
  ])
  assert_eq(plan.groups.length(), 0)
  let rendered = stage_plan_text(plan)
  assert_true(
    rendered.contains(
      "stage 0: task=stage-wb-stage-0 target=worker-a transforms=0..1 source=file data_topic=stage-wb-stage-0-in sink=topic:stage-wb-stage-0-out state=stage-wb-stage-0-state",
    ),
  )
  assert_true(
    rendered.contains(
      "stage 1: task=stage-wb-stage-1 target=worker-b transforms=2..3 source=topic:stage-wb-stage-0-out",
    ),
  )
  let set = stage_plan_set_json(plan).stringify()
  assert_true(set.contains("stage-wb-stage-0"))
  assert_true(set.contains("stage-wb-stage-1"))
}

///|
test "cluster stage plan uses a group source and reports groups and required topics" {
  let text = stage_wb_fixture(
    "{\"type\":\"topic\",\"name\":\"stage-wb-in\",\"from\":\"beginning\"}", "{\"type\":\"topic\",\"name\":\"stage-wb-out\"}",
    ",\"state\":{\"topic\":\"stage-wb-state\"}",
  )
  // cluster mode requires one target per stage; an untargeted split is refused.
  match compile_stage_plan(text, "spec.json", 2, [], "cluster") {
    Ok(_) => abort("cluster split without targets unexpectedly succeeded")
    Err(e) => assert_true(e.contains("requires --targets"))
  }
  let plan = match
    compile_stage_plan(
      text,
      "spec.json",
      2,
      ["worker-a", "worker-b"],
      "cluster",
    ) {
    Ok(plan) => plan
    Err(e) => abort("valid cluster stage split rejected: \{e}")
  }
  assert_eq(plan.groups, ["stage-wb-stage-1-group"])
  assert_true(plan.tasks[1].source_text.contains("group:stage-wb-stage-0-out@"))
  let rendered = stage_plan_text(plan)
  assert_true(rendered.contains("data plane: cluster "))
  assert_true(
    rendered.contains("do not publish this set to the cluster task set"),
  )
  assert_true(rendered.contains("stage groups: stage-wb-stage-1-group"))
  let set = stage_plan_set_json(plan).stringify()
  assert_true(set.contains("\"type\":\"group\""))
  assert_true(set.contains("stage-wb-stage-1-group"))
}

///|
test "stage compiler refuses unsupported shapes and bad counts by name" {
  let local = stage_wb_fixture(
    "{\"type\":\"file\",\"path\":\"in.jsonl\"}", "{\"type\":\"file\",\"path\":\"out.jsonl\"}",
    "",
  )
  match compile_stage_plan(local, "spec.json", 1, [], "local") {
    Ok(_) => abort("single stage unexpectedly accepted")
    Err(e) => assert_true(e.contains("at least 2"))
  }
  match compile_stage_plan(local, "spec.json", 5, [], "local") {
    Ok(_) => abort("too many stages unexpectedly accepted")
    Err(e) => assert_true(e.contains("exceeds"))
  }
  let graph = "{\"apiVersion\":\"moonflux.io/v1alpha1\",\"kind\":\"Pipeline\",\"metadata\":{\"name\":\"stage-g\"},\"spec\":{\"source\":{\"type\":\"file\",\"path\":\"in.jsonl\"},\"topic\":{\"name\":\"stage-g-in\"},\"graph\":{\"nodes\":[{\"id\":\"out\",\"kind\":\"sink\",\"sink\":{\"type\":\"stdout\"}}],\"edges\":[{\"from\":\"$source\",\"to\":\"out\"}]}}}"
  match compile_stage_plan(graph, "spec.json", 2, [], "local") {
    Ok(_) => abort("graph spec unexpectedly accepted")
    Err(e) => assert_true(e.contains("graph specs are not supported"))
  }
  let dlq = stage_wb_fixture(
    "{\"type\":\"file\",\"path\":\"in.jsonl\"}", "{\"type\":\"file\",\"path\":\"out.jsonl\"}",
    ",\"dead_letter\":{\"topic\":\"dlq\"}",
  )
  match compile_stage_plan(dlq, "spec.json", 2, [], "local") {
    Ok(_) => abort("dead_letter stage split unexpectedly accepted")
    Err(e) => assert_true(e.contains("dead_letter is not supported"))
  }
  match compile_stage_plan(local, "spec.json", 2, [], "cluster") {
    Ok(_) => abort("cluster split of a file source unexpectedly accepted")
    Err(e) => assert_true(e.contains("requires a topic source"))
  }
}
