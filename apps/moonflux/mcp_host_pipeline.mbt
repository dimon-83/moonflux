// SPDX-License-Identifier: Apache-2.0
// Structured pipeline plan/apply for MCP (and the parity reference for the
// CLI). The pure work is the same @spec parse, @pipeline compile/diff and
// publish-time checks the CLI uses; this layer only adds stable error codes,
// the canonical plan_id, and a no-print contract.

///|
priv struct PipelinePlanInfo {
  data : Json
  plan_id : String
  spec : @spec.PipelineSpec
  state : Json
  set : TaskSet
  pipeline : String
  existing : TaskDoc?
}

///|
fn process_json(p : @pipeline.Process) -> Json {
  let map : Map[String, Json] = {}
  map["name"] = Json::string(p.name)
  map["role"] = Json::string(p.role)
  map["capability"] = Json::string(p.capability)
  map["detail"] = Json::string(p.detail)
  Json::object(map)
}

///|
fn diff_json(ops : Array[@pipeline.DiffOp]) -> Json {
  let adds : Array[Json] = []
  let updates : Array[Json] = []
  let removes : Array[String] = []
  for op in ops {
    match op {
      Add(p) => adds.push(process_json(p))
      Update(name, before, after) => {
        let item : Map[String, Json] = {}
        item["name"] = Json::string(name)
        item["before"] = Json::string(before)
        item["after"] = Json::string(after)
        updates.push(Json::object(item))
      }
      Remove(name) => removes.push(name)
    }
  }
  // stable naming order; the diff is a set of process names
  let add_sorted : Array[Json] = adds.copy()
  add_sorted.sort_by(fn(a, b) {
    let na = match a.value("name") {
      Some(String(s)) => s
      _ => ""
    }
    let nb = match b.value("name") {
      Some(String(s)) => s
      _ => ""
    }
    na.compare(nb)
  })
  let update_sorted : Array[Json] = updates.copy()
  update_sorted.sort_by(fn(a, b) {
    let na = match a.value("name") {
      Some(String(s)) => s
      _ => ""
    }
    let nb = match b.value("name") {
      Some(String(s)) => s
      _ => ""
    }
    na.compare(nb)
  })
  removes.sort()
  let remove_json : Array[Json] = []
  for name in removes {
    remove_json.push(Json::string(name))
  }
  let map : Map[String, Json] = {}
  map["add"] = Json::array(add_sorted)
  map["update"] = Json::array(update_sorted)
  map["remove"] = Json::array(remove_json)
  Json::object(map)
}

///|
fn pipeline_semantics_json(spec : @spec.PipelineSpec) -> Json {
  let map : Map[String, Json] = {}
  map["delivery"] = Json::string("at-least-once")
  map["exactly_once"] = Json::string("unsupported")
  map["transactions"] = Json::string("unsupported")
  map["leader_epoch"] = Json::string("absent")
  map["topology"] = Json::string("linear-chain-with-fanout")
  map["branching"] = Json::string("sink-fanout-only")
  map["general_dag"] = Json::string("unsupported")
  map["extra_sources"] = Json::number(spec.sources.length().to_double())
  map["sinks"] = Json::number(spec.sinks.length().to_double())
  map["outbox"] = Json::boolean(spec.outbox)
  map["text"] = Json::string(pipeline_semantics_text(spec))
  Json::object(map)
}

///|
/// Canonical state a pipeline plan was computed against: the whole applied
/// task set (all siblings, not only the target task) so an edit to a sibling
/// that could affect validation invalidates the plan too.
fn pipeline_plan_state(set : TaskSet) -> Json {
  let tasks : Array[Json] = []
  for task in set.tasks {
    tasks.push(task.json)
  }
  let map : Map[String, Json] = {}
  map["tasks"] = Json::array(tasks)
  match set.revision {
    Some(revision) => map["revision"] = Json::number(revision.to_double())
    None => map["revision"] = Json::null()
  }
  Json::object(map)
}

///|
fn parse_pipeline_spec(
  spec_json : Json,
) -> Result[@spec.PipelineSpec, HostError] {
  match spec_json {
    Object(_) => ()
    _ =>
      return Err(
        host_error_at("bad_type", "spec must be a JSON object", "$.spec"),
      )
  }
  let text = spec_json.stringify()
  match @spec.parse_spec(text) {
    Ok(spec) => Ok(spec)
    Err(errors) => Err(host_errors_from_spec(errors))
  }
}

///|
fn pipeline_plan_info(
  spec_json : Json,
  data_dir : String,
) -> Result[PipelinePlanInfo, HostError] {
  let spec = match parse_pipeline_spec(spec_json) {
    Ok(spec) => spec
    Err(e) => return Err(e)
  }
  let new_topology = @pipeline.compile(spec)
  let set = match try_load_task_set(data_dir) {
    Ok(set) => set
    Err(e) =>
      return Err(host_error("internal", "cannot read applied state: \{e}"))
  }
  let existing = set.find(new_topology.pipeline)
  let old : @pipeline.Topology? = match existing {
    Some(doc) => Some(@pipeline.compile(doc.spec))
    None => None
  }
  let ops = @pipeline.diff(old, new_topology)
  let state = pipeline_plan_state(set)
  let plan = @mcp.plan_id("pipeline", spec_json, state, data_dir)
  let data : Map[String, Json] = {}
  data["pipeline"] = Json::string(new_topology.pipeline)
  let processes : Array[Json] = []
  for p in new_topology.processes {
    processes.push(process_json(p))
  }
  data["processes"] = Json::array(processes)
  data["diff"] = diff_json(ops)
  data["semantics"] = pipeline_semantics_json(spec)
  data["plan_id"] = Json::string(plan)
  match existing {
    Some(doc) => {
      let applied : Map[String, Json] = {}
      applied["state"] = Json::string("update")
      match doc.json.value("applied_at") {
        Some(Number(n, ..)) => applied["applied_at"] = Json::number(n)
        _ => ()
      }
      data["applied"] = Json::object(applied)
    }
    None => {
      let applied : Map[String, Json] = {}
      applied["state"] = Json::string("create")
      data["applied"] = Json::object(applied)
    }
  }
  let warnings : Array[Json] = []
  for warning in @spec.replay_warnings(spec) {
    warnings.push(Json::string(warning))
  }
  data["warnings"] = Json::array(warnings)
  Ok(PipelinePlanInfo::{
    data: Json::object(data),
    plan_id: plan,
    spec,
    state,
    set,
    pipeline: new_topology.pipeline,
    existing,
  })
}

///|
/// `moonflux_pipeline_plan` data: processes, diff, semantics and plan_id.
/// Strictly read-only: it compiles and diffs, never writes the task set.
pub fn host_pipeline_plan(
  spec_json : Json,
  data_dir : String,
) -> Result[Json, HostError] {
  let info = match pipeline_plan_info(spec_json, data_dir) {
    Ok(info) => info
    Err(e) => return Err(e)
  }
  Ok(info.data)
}

///|
/// Publish-time checks, returned instead of calling fail(). This mirrors
/// prepare_task (same compile_node + resolved_function_sets + task_json
/// steps) so a rejected transform never reaches the stored task set.
fn host_prepare_pipeline_task(
  store : MetadataStore,
  data_dir : String,
  name : String,
  spec : @spec.PipelineSpec,
  spec_json : Json,
  now : Int64,
) -> Result[TaskDoc, HostError] {
  for t in spec.transforms {
    match compile_node(store, data_dir, t) {
      Ok(_) => ()
      Err(e) =>
        return Err(
          host_error("rejected", "task \{name}: transform rejected: \{e}"),
        )
    }
  }
  let function_sets = match resolved_function_sets(spec, store) {
    Ok(sets) => sets
    Err(e) =>
      return Err(
        host_error("rejected", "task \{name}: transform rejected: \{e}"),
      )
  }
  Ok(TaskDoc::{
    name,
    spec,
    graph: None,
    json: task_json(
      name,
      spec_json,
      function_sets,
      now,
      "on-failure",
      None,
      true,
      None,
      None,
      None,
      None,
      0,
    ),
    restart: "on-failure",
    target: None,
    enabled: true,
    schedule: None,
    timeout_ms: None,
    overlap: None,
    max_concurrent: None,
  })
}

///|
/// `moonflux_pipeline_apply`: requires confirm=true and the exact plan_id
/// recomputed from the current state. A mismatch is stale_plan and writes
/// nothing. On success it upserts one task (CLI's default single-spec
/// behavior) and returns the same summary facts the CLI prints.
pub fn host_pipeline_apply(
  spec_json : Json,
  data_dir : String,
  plan_id : String,
  confirm : Bool,
) -> Result[Json, HostError] {
  if !confirm {
    return Err(
      host_error_at(
        "rejected", "confirm must be true; review the plan diff with the user before applying",
        "$.confirm",
      ),
    )
  }
  if plan_id.length() == 0 {
    return Err(
      host_error_at(
        "stale_plan", "plan_id is required; call moonflux_pipeline_plan first", "$.plan_id",
      ),
    )
  }
  let info = match pipeline_plan_info(spec_json, data_dir) {
    Ok(info) => info
    Err(e) => return Err(e)
  }
  if info.plan_id != plan_id {
    return Err(
      host_error(
        "stale_plan", "plan is stale: the spec or applied state changed since this plan_id was issued; call moonflux_pipeline_plan again",
      ),
    )
  }
  let store = file_metadata_store(data_dir)
  let now = @env.now().reinterpret_as_int64()
  let task = match
    host_prepare_pipeline_task(
      store,
      data_dir,
      info.pipeline,
      info.spec,
      spec_json,
      now,
    ) {
    Ok(task) => task
    Err(e) => return Err(e)
  }
  let merged : Array[TaskDoc] = []
  let mut replaced = false
  for t in info.set.tasks {
    if t.name == task.name {
      merged.push(task)
      replaced = true
    } else {
      merged.push(t)
    }
  }
  if !replaced {
    merged.push(task)
  }
  match validate_tasks(merged, data_dir) {
    Ok(_) => ()
    Err(e) => return Err(host_error("rejected", e))
  }
  let jsons : Array[Json] = []
  for t in merged {
    jsons.push(t.json)
  }
  match write_task_set(data_dir, jsons, None) {
    Ok(_) => ()
    Err(e) => return Err(host_error("internal", "write task set: \{e}"))
  }
  let diff = match info.data.value("diff") {
    Some(diff) => diff
    None => Json::empty_object()
  }
  let warnings = match info.data.value("warnings") {
    Some(w) => w
    None => Json::array([])
  }
  let summary : Map[String, Json] = {}
  summary["pipeline"] = Json::string(info.pipeline)
  summary["action"] = Json::string(if replaced { "updated" } else { "added" })
  let process_count = match info.data.value("processes") {
    Some(Array(ps)) => ps.length().to_double()
    _ => 0.0
  }
  summary["processes"] = Json::number(process_count)
  summary["total_tasks"] = Json::number(merged.length().to_double())
  summary["applied_at"] = Json::number(now.to_double())
  summary["plan_id"] = Json::string(info.plan_id)
  summary["spec_sha"] = Json::string(@mcp.spec_sha(spec_json))
  summary["diff"] = diff
  summary["warnings"] = warnings
  Ok(Json::object(summary))
}
