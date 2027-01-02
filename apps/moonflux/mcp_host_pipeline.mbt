// SPDX-License-Identifier: Apache-2.0
// Structured pipeline plan/apply for MCP (and the parity reference for the
// CLI). The pure work is the same @spec/@pipeline parse, @pipeline
// compile/diff, shared plan renderer (planning.mbt) and publish-time checks
// the CLI uses; this layer only adds stable error codes, the canonical
// plan_id, and a no-print contract.

///|
priv struct PipelinePlanInfo {
  data : Json
  plan_id : String
  spec : @spec.PipelineSpec
  graph : @pipeline.Graph?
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
  // C4: the machine-readable fields must agree with pipeline_semantics_text;
  // an opt-in transactional spec declares delivery=transactional and
  // exactly_once/transactions=supported. The default stays at-least-once.
  if spec.transactional {
    map["delivery"] = Json::string("transactional")
    map["exactly_once"] = Json::string("supported")
    map["transactions"] = Json::string("supported")
  } else {
    map["delivery"] = Json::string("at-least-once")
    map["exactly_once"] = Json::string("unsupported")
    map["transactions"] = Json::string("unsupported")
  }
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
fn pipeline_semantics_graph_json(
  spec : @spec.PipelineSpec,
  graph : @pipeline.Graph,
) -> Json {
  let map : Map[String, Json] = {}
  let transactional = spec.transactional
  map["delivery"] = Json::string(
    if transactional {
      "transactional"
    } else {
      "at-least-once"
    },
  )
  map["exactly_once"] = Json::string(
    if transactional {
      "supported"
    } else {
      "unsupported"
    },
  )
  map["transactions"] = Json::string(
    if transactional {
      "supported"
    } else {
      "unsupported"
    },
  )
  map["leader_epoch"] = Json::string("absent")
  map["topology"] = Json::string("general-dag")
  map["branching"] = Json::string("edge-routing")
  map["edge_routing"] = Json::string(graph_routing_text(graph))
  map["general_dag"] = Json::string("supported")
  map["dag_atomicity"] = Json::string(
    if transactional {
      "supported"
    } else {
      "unsupported"
    },
  )
  map["extra_sources"] = Json::number(spec.sources.length().to_double())
  map["sinks"] = Json::number(spec.sinks.length().to_double())
  map["outbox"] = Json::boolean(spec.outbox)
  map["text"] = Json::string(pipeline_semantics_text_graph(spec, graph))
  Json::object(map)
}

///|
fn graph_node_json(node : @pipeline.GraphNode) -> Json {
  let map : Map[String, Json] = {}
  map["id"] = Json::string(node.id)
  map["kind"] = Json::string(graph_node_kind_text(node))
  Json::object(map)
}

///|
fn graph_edge_json(edge : @pipeline.GraphEdge) -> Json {
  let map : Map[String, Json] = {}
  map["from"] = Json::string(edge.from)
  map["to"] = Json::string(edge.to)
  match edge.when {
    Some(condition) => map["when"] = Json::string(condition)
    None => ()
  }
  Json::object(map)
}

///|
fn graph_json(graph : @pipeline.Graph) -> Json {
  let nodes : Array[Json] = []
  for node in graph.nodes {
    nodes.push(graph_node_json(node))
  }
  let edges : Array[Json] = []
  for edge in graph.edges {
    edges.push(graph_edge_json(edge))
  }
  let map : Map[String, Json] = {}
  map["routing"] = Json::string(graph_routing_text(graph))
  map["on_no_match"] = Json::string(graph_no_match_text(graph.on_no_match))
  if graph.partitions > 1 {
    map["partitioning"] = graph_partitioning_json(graph)
  }
  map["nodes"] = Json::array(nodes)
  map["edges"] = Json::array(edges)
  Json::object(map)
}

///|
fn empty_graph_diff_json() -> Json {
  let nodes : Map[String, Json] = {}
  nodes["add"] = Json::array([])
  nodes["update"] = Json::array([])
  nodes["remove"] = Json::array([])
  let edges : Map[String, Json] = {}
  edges["add"] = Json::array([])
  edges["update"] = Json::array([])
  edges["remove"] = Json::array([])
  let map : Map[String, Json] = {}
  map["nodes"] = Json::object(nodes)
  map["edges"] = Json::object(edges)
  Json::object(map)
}

///|
/// Structured counterpart of graph_diff_lines: same comparisons and ordering
/// (declaration order for adds/changes, old order for removes), and the same
/// policy delta. An absent old graph is a full create, so the diff is empty
/// just like the text plan.
fn graph_diff_json(
  old_graph : @pipeline.Graph?,
  new_graph : @pipeline.Graph,
) -> Json {
  match old_graph {
    None => empty_graph_diff_json()
    Some(old) => {
      let node_adds : Array[Json] = []
      let node_updates : Array[Json] = []
      let node_removes : Array[Json] = []
      for node in new_graph.nodes {
        match find_graph_node(old, node.id) {
          None => node_adds.push(graph_node_json(node))
          Some(previous) =>
            if previous != node {
              let item : Map[String, Json] = {}
              item["id"] = Json::string(node.id)
              item["before"] = Json::string(graph_node_kind_text(previous))
              item["after"] = Json::string(graph_node_kind_text(node))
              node_updates.push(Json::object(item))
            }
        }
      }
      for node in old.nodes {
        match find_graph_node(new_graph, node.id) {
          None => node_removes.push(graph_node_json(node))
          Some(_) => ()
        }
      }
      let edge_adds : Array[Json] = []
      let edge_updates : Array[Json] = []
      let edge_removes : Array[Json] = []
      for edge in new_graph.edges {
        match find_graph_edge(old, edge.from, edge.to) {
          None => edge_adds.push(graph_edge_json(edge))
          Some(previous) =>
            if previous.when != edge.when {
              let item : Map[String, Json] = {}
              item["from"] = Json::string(edge.from)
              item["to"] = Json::string(edge.to)
              item["before"] = Json::string(
                match previous.when {
                  Some(w) => w
                  None => "(none)"
                },
              )
              item["after"] = Json::string(
                match edge.when {
                  Some(w) => w
                  None => "(none)"
                },
              )
              edge_updates.push(Json::object(item))
            }
        }
      }
      for edge in old.edges {
        match find_graph_edge(new_graph, edge.from, edge.to) {
          None => edge_removes.push(graph_edge_json(edge))
          Some(_) => ()
        }
      }
      let nodes : Map[String, Json] = {}
      nodes["add"] = Json::array(node_adds)
      nodes["update"] = Json::array(node_updates)
      nodes["remove"] = Json::array(node_removes)
      let edges : Map[String, Json] = {}
      edges["add"] = Json::array(edge_adds)
      edges["update"] = Json::array(edge_updates)
      edges["remove"] = Json::array(edge_removes)
      let map : Map[String, Json] = {}
      map["nodes"] = Json::object(nodes)
      map["edges"] = Json::object(edges)
      if old.on_no_match != new_graph.on_no_match {
        let policy : Map[String, Json] = {}
        policy["before"] = Json::string(graph_no_match_text(old.on_no_match))
        policy["after"] = Json::string(
          graph_no_match_text(new_graph.on_no_match),
        )
        map["policy"] = Json::object(policy)
      }
      if old.partitions != new_graph.partitions ||
        old.partition_by != new_graph.partition_by {
        let partitioning : Map[String, Json] = {}
        partitioning["before"] = Json::string(graph_partitioning_text(old))
        partitioning["after"] = Json::string(graph_partitioning_text(new_graph))
        map["partitioning"] = Json::object(partitioning)
      }
      Json::object(map)
    }
  }
}

///|
/// The cross-kind switch, as structured data beside the shared
/// `topology switch: ... (full replace)` plan line. Absent for same-kind plans.
fn topology_switch_pair(
  graph : @pipeline.Graph?,
  existing : TaskDoc?,
) -> (String, String)? {
  match graph {
    Some(_) =>
      match existing {
        Some(doc) =>
          match doc.graph {
            None => Some(("linear-chain-with-fanout", "general-dag"))
            Some(_) => None
          }
        None => None
      }
    None =>
      match existing {
        Some(doc) =>
          match doc.graph {
            Some(_) => Some(("general-dag", "linear-chain-with-fanout"))
            None => None
          }
        None => None
      }
  }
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
/// Accepts both pipeline shapes the CLI accepts: a linear PipelineSpec
/// (`@spec.parse_spec`) and an opt-in `spec.graph` static DAG
/// (`@pipeline.parse_graph_document`). The detection matches
/// `parse_task_spec`, so plan and apply agree with the stored task reader.
fn parse_pipeline_doc(
  spec_json : Json,
) -> Result[(@spec.PipelineSpec, @pipeline.Graph?), HostError] {
  match spec_json {
    Object(obj) => {
      let is_graph = match obj.get("spec") {
        Some(Object(body)) => body.contains("graph")
        Some(_) => false
        None => obj.contains("graph")
      }
      if is_graph {
        let text = spec_json.stringify()
        match @pipeline.parse_graph_document(text) {
          Ok(document) => Ok((document.pipeline, Some(document.graph)))
          Err(errors) => Err(host_errors_from_spec(errors))
        }
      } else {
        match parse_pipeline_spec(spec_json) {
          Ok(spec) => Ok((spec, None))
          Err(e) => Err(e)
        }
      }
    }
    _ => Err(host_error_at("bad_type", "spec must be a JSON object", "$.spec"))
  }
}

///|
/// Host validation for graph edge conditions at plan/apply time, using the
/// same mbel front end as CLI validate_graph_edges_host. The first error's
/// path/code are exposed structurally and the message carries the CLI's
/// `task <name>: graph edge rejected: <path>: <message>` wording.
fn validate_graph_edges_mcp(
  name : String,
  graph : @pipeline.Graph,
) -> Result[Unit, HostError] {
  let errors = @pipeline.validate_graph_conditions(graph, fn(expr) {
    match @transform.compile_record(Some(expr), [], None, None, []) {
      Ok(_) => Ok(())
      Err(e) => Err(e)
    }
  })
  if !errors.is_empty() {
    let first = errors[0]
    let details : Array[Json] = []
    for e in errors {
      let item : Map[String, Json] = {}
      item["path"] = Json::string(e.path)
      item["code"] = Json::string(e.code)
      item["message"] = Json::string(e.message)
      details.push(Json::object(item))
    }
    Err(HostError::{
      code: first.code,
      message: "task \{name}: graph edge rejected: \{first.path}: \{first.message}",
      path: Some(first.path),
      details: Some(Json::array(details)),
    })
  } else {
    match validate_graph_partition_host(graph) {
      Ok(_) => Ok(())
      Err(e) =>
        Err(HostError::{
          code: "bad-value",
          message: "task \{name}: graph partition rejected: \{e}",
          path: Some("$.spec.graph.partition_by"),
          details: None,
        })
    }
  }
}

///|
fn pipeline_plan_info(
  spec_json : Json,
  data_dir : String,
) -> Result[PipelinePlanInfo, HostError] {
  let (spec, graph) = match parse_pipeline_doc(spec_json) {
    Ok(parsed) => parsed
    Err(e) => return Err(e)
  }
  let name = spec.metadata_name
  match graph {
    Some(graph) =>
      match validate_graph_edges_mcp(name, graph) {
        Ok(_) => ()
        Err(e) => return Err(e)
      }
    None => ()
  }
  let set = match try_load_task_set(data_dir) {
    Ok(set) => set
    Err(e) =>
      return Err(host_error("internal", "cannot read applied state: \{e}"))
  }
  let existing = set.find(name)
  let state = pipeline_plan_state(set)
  let plan = @mcp.plan_id("pipeline", spec_json, state, data_dir)
  let switch = topology_switch_pair(graph, existing)
  let data : Map[String, Json] = {}
  data["pipeline"] = Json::string(name)
  data["plan_id"] = Json::string(plan)
  data["topology"] = Json::string(
    match graph {
      Some(_) => "general-dag"
      None => "linear-chain-with-fanout"
    },
  )
  match graph {
    Some(graph) => {
      data["semantics"] = pipeline_semantics_graph_json(spec, graph)
      data["graph"] = graph_json(graph)
      let old_graph : @pipeline.Graph? = match existing {
        Some(doc) => doc.graph
        None => None
      }
      data["diff"] = match switch {
        Some(_) => empty_graph_diff_json()
        None => graph_diff_json(old_graph, graph)
      }
    }
    None => {
      let new_topology = @pipeline.compile(spec)
      let processes : Array[Json] = []
      for p in new_topology.processes {
        processes.push(process_json(p))
      }
      data["processes"] = Json::array(processes)
      data["semantics"] = pipeline_semantics_json(spec)
      let ops = match switch {
        Some(_) => []
        None => {
          let old : @pipeline.Topology? = match existing {
            Some(doc) =>
              match doc.graph {
                None => Some(@pipeline.compile(doc.spec))
                Some(_) => None
              }
            None => None
          }
          @pipeline.diff(old, new_topology)
        }
      }
      data["diff"] = diff_json(ops)
    }
  }
  match switch {
    Some((from, to)) => {
      let item : Map[String, Json] = {}
      item["from"] = Json::string(from)
      item["to"] = Json::string(to)
      item["full_replace"] = Json::boolean(true)
      data["topology_switch"] = Json::object(item)
    }
    None => ()
  }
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
  let lines_json : Array[Json] = []
  for
    line in task_plan_lines(
      name,
      spec,
      graph,
      existing,
      "pipeline \{name} (mcp)",
    ) {
    lines_json.push(Json::string(line))
  }
  data["plan"] = Json::array(lines_json)
  Ok(PipelinePlanInfo::{
    data: Json::object(data),
    plan_id: plan,
    spec,
    graph,
    state,
    set,
    pipeline: name,
    existing,
  })
}

///|
/// `moonflux_pipeline_plan` data: processes (linear) or graph nodes/edges
/// (opt-in spec.graph), the diff against the applied task set, semantics,
/// warnings, a human-readable `plan` and the plan_id. Strictly read-only: it
/// compiles and diffs, never writes the task set.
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
/// prepare_task (same compile_node + graph edge + resolved_function_sets +
/// task_json steps) so a rejected transform or graph edge never reaches the
/// stored task set. Graph edge conditions are re-checked here because apply
/// must not trust the earlier plan call.
fn host_prepare_pipeline_task(
  store : MetadataStore,
  data_dir : String,
  name : String,
  spec : @spec.PipelineSpec,
  graph : @pipeline.Graph?,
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
  match graph {
    Some(graph) =>
      match validate_graph_edges_mcp(name, graph) {
        Ok(_) => ()
        Err(e) => return Err(e)
      }
    None => ()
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
    graph,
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
/// behavior, linear or opt-in graph) and returns the same summary facts the
/// CLI prints.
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
      info.graph,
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
  summary["topology"] = Json::string(
    match info.graph {
      Some(_) => "general-dag"
      None => "linear-chain-with-fanout"
    },
  )
  match info.graph {
    Some(graph) => {
      summary["nodes"] = Json::number(graph.nodes.length().to_double())
      summary["edges"] = Json::number(graph.edges.length().to_double())
    }
    None => {
      let process_count = match info.data.value("processes") {
        Some(Array(ps)) => ps.length().to_double()
        _ => 0.0
      }
      summary["processes"] = Json::number(process_count)
    }
  }
  summary["total_tasks"] = Json::number(merged.length().to_double())
  summary["applied_at"] = Json::number(now.to_double())
  summary["plan_id"] = Json::string(info.plan_id)
  summary["spec_sha"] = Json::string(@mcp.spec_sha(spec_json))
  summary["diff"] = diff
  summary["warnings"] = warnings
  Ok(Json::object(summary))
}
