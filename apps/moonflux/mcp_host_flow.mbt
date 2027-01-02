// SPDX-License-Identifier: Apache-2.0
// Structured FlowSpec plan/apply for MCP. FlowSpec compilation is the pure
// @flow compiler; the host side resolves operators, builds the same runtime
// task set the CLI `flow apply` writes, and keeps the flow record/revision
// semantics identical. Failures are returned as HostError (never fail()).

///|
priv struct FlowPlanInfo {
  data : Json
  plan_id : String
  tasks : Array[@flow.CompiledFlow]
  flow : @flow.CompiledFlow
  state : Json
}

///|
fn flow_record_read_checked(
  data_dir : String,
  id : String,
) -> Result[Json?, HostError] {
  let path = flow_record_path(data_dir, id)
  match @fs.exists(path) {
    Ok(true) => ()
    _ => return Ok(None)
  }
  let bytes = match @fs.read_file(path) {
    Ok(bytes) => bytes
    Err(e) => return Err(host_error("internal", "read flow record: \{e}"))
  }
  let text = @utf8.decode_lossy(bytes[0:bytes.length()])
  let parsed = @json.parse(text) catch {
    e =>
      return Err(
        host_error("internal", "corrupt flow record \{id}: invalid JSON: \{e}"),
      )
  }
  Ok(Some(parsed))
}

///|
fn flow_record_write_checked(
  data_dir : String,
  json : Json,
) -> Result[Unit, HostError] {
  let dir = flow_records_dir(data_dir)
  let id = match json.value("id") {
    Some(String(id)) => id
    _ => return Err(host_error("internal", "flow record has no id"))
  }
  match @fs.mkdirs(dir) {
    Ok(_) => ()
    Err(e) => return Err(host_error("internal", "mkdir \{dir}: \{e}"))
  }
  let path = flow_record_path(data_dir, id)
  let tmp = "\{path}.tmp"
  let text = json.stringify(indent=2)
  match @fs.write_file(tmp, @utf8.encode(text[0:text.length()])) {
    Ok(_) => ()
    Err(e) => return Err(host_error("internal", "write \{tmp}: \{e}"))
  }
  match @fs.rename(tmp, path) {
    Ok(_) => Ok(())
    Err(e) => Err(host_error("internal", "rename \{tmp} -> \{path}: \{e}"))
  }
}

///|
fn flow_plan_state(
  data_dir : String,
  set : TaskSet,
  flow_record : Json?,
) -> Json {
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
  match flow_record {
    Some(record) => map["flow_record"] = record
    None => map["flow_record"] = Json::null()
  }
  Json::object(map)
}

///|
/// Check every path that would make flow_build call fail(), so the structured
/// path can return an error instead of aborting the server. For result_bus,
/// projections are built here too (same builder flow_apply uses).
fn flow_precheck(
  tasks : Array[@flow.CompiledFlow],
  expand_headers : Bool,
) -> Result[Unit, HostError] {
  let mut dispatch_base = 0
  let mut projection_base = 0
  for flow in tasks {
    match flow_operator_rules_error(flow) {
      Some(e) => return Err(host_error("rejected", e))
      None => ()
    }
    match flow.dag {
      Some(_) =>
        match flow_dag_document_text(flow) {
          Ok(_) => ()
          Err(e) => return Err(host_error("rejected", e))
        }
      None => ()
    }
    for t in flow.transforms {
      let spec = "\{t.operator_id}@\{t.version}"
      let entry = match operator_catalog_find(spec) {
        Ok(entry) => entry
        Err(e) => return Err(host_error("rejected", e))
      }
      if !operator_native_available(entry) {
        match operator_wasm_path(entry) {
          Ok(_) => ()
          Err(e) => return Err(host_error("rejected", e))
        }
      }
    }
    match flow.result_bus {
      Some(rb) => {
        if flow.outputs.length() != 1 {
          return Err(
            host_error(
              "rejected",
              "result_bus requires exactly one result output per rule task (rule '\{flow.rule_name}' has \{flow.outputs.length()} result outputs)",
            ),
          )
        }
        let name = flow_projection_name(flow.id, projection_base)
        match
          flow_build_projection_task(flow, rb, name, flow.outputs[0].topic) {
          Ok(_) => ()
          Err(e) => return Err(host_error("rejected", e))
        }
      }
      None => ()
    }
    if expand_headers {
      for out in flow.outputs {
        for sub in out.subscriptions {
          match sub.headers {
            Object(headers) =>
              for header_name, value in headers {
                match value {
                  String(text) =>
                    match
                      expand_env(
                        text,
                        "flow subscription header \{header_name}",
                      ) {
                      Ok(_) => ()
                      Err(e) => return Err(host_error("rejected", e))
                    }
                  _ => ()
                }
              }
            _ => ()
          }
        }
      }
    }
    let mut subs = 0
    for out in flow.outputs {
      subs += out.subscriptions.length()
    }
    dispatch_base += subs
    match flow.result_bus {
      Some(_) => projection_base += 1
      None => ()
    }
  }
  Ok(())
}

///|
fn flow_transforms_json(
  flow : @flow.CompiledFlow,
) -> Result[Array[Json], HostError] {
  let out : Array[Json] = []
  for t in flow.transforms {
    let spec = "\{t.operator_id}@\{t.version}"
    let entry = match operator_catalog_find(spec) {
      Ok(entry) => entry
      Err(e) => return Err(host_error("rejected", e))
    }
    let item : Map[String, Json] = {}
    item["operator_id"] = Json::string(t.operator_id)
    item["version"] = Json::string(t.version)
    if operator_native_available(entry) {
      item["runtime"] = Json::string("builtin")
      item["module"] = Json::string("builtin")
    } else {
      item["runtime"] = Json::string("wasm")
      item["module"] = Json::string(operator_catalog_string(entry, "artifact"))
    }
    item["config"] = t.config
    out.push(Json::object(item))
  }
  Ok(out)
}

///|
fn flow_plan_tasks_json(
  tasks : Array[@flow.CompiledFlow],
) -> Result[Array[Json], HostError] {
  let out : Array[Json] = []
  let mut dispatch_base = 0
  let mut projection_base = 0
  for flow in tasks {
    let task : Map[String, Json] = {}
    task["name"] = Json::string(flow.task_name)
    task["source"] = flow.source
    task["data_topic"] = Json::string(flow.data_topic)
    task["state_topic"] = Json::string(flow.state_topic)
    match flow.dead_letter {
      Some(topic) => task["dead_letter"] = Json::string(topic)
      None => ()
    }
    task["pre_transforms"] = Json::array(flow.pre_transforms)
    let transforms = match flow_transforms_json(flow) {
      Ok(transforms) => transforms
      Err(e) => return Err(e)
    }
    task["transforms"] = Json::array(transforms)
    task["post_transforms"] = Json::array(flow.post_transforms)
    match flow.dag {
      Some(dag) => {
        let dmap : Map[String, Json] = {}
        dmap["routing"] = Json::string(dag.routing)
        dmap["on_no_match"] = Json::string(dag.on_no_match)
        let nodes_json : Array[Json] = []
        for node in dag.nodes {
          let nm : Map[String, Json] = {}
          nm["id"] = Json::string(node.id)
          match node.kind {
            DagOperator(t) => {
              let rt = match flow_transform_runtime_json(t) {
                Ok(rt) => rt
                Err(e) => return Err(host_error("rejected", e))
              }
              nm["kind"] = Json::string("transform")
              nm["transform"] = rt
            }
            DagRaw(raw) => {
              nm["kind"] = Json::string("transform")
              nm["transform"] = raw
            }
            DagSink(sink) => {
              nm["kind"] = Json::string("sink")
              nm["sink"] = sink
            }
          }
          nodes_json.push(Json::object(nm))
        }
        dmap["nodes"] = Json::array(nodes_json)
        let edges_json : Array[Json] = []
        for edge in dag.edges {
          let em : Map[String, Json] = {}
          em["from"] = Json::string(edge.from)
          em["to"] = Json::string(edge.to)
          match edge.when {
            Some(when) => em["when"] = Json::string(when)
            None => ()
          }
          edges_json.push(Json::object(em))
        }
        dmap["edges"] = Json::array(edges_json)
        let rules_json : Array[Json] = []
        for rule in dag.rules {
          let rm : Map[String, Json] = {}
          rm["name"] = Json::string(rule.name)
          rm["first_node"] = Json::string(rule.first_node)
          rm["tail_node"] = Json::string(rule.tail_node)
          rules_json.push(Json::object(rm))
        }
        dmap["rules"] = Json::array(rules_json)
        task["dag"] = Json::object(dmap)
      }
      None => ()
    }
    let result_topics : Array[Json] = []
    for result in flow.outputs {
      result_topics.push(Json::string(result.topic))
    }
    task["result_topics"] = Json::array(result_topics)
    let dispatches : Array[Json] = []
    let mut local = 0
    for result in flow.outputs {
      for sub in result.subscriptions {
        let item : Map[String, Json] = {}
        item["name"] = Json::string(
          flow_dispatch_name(flow.id, dispatch_base + local),
        )
        item["url"] = Json::string(sub.url)
        dispatches.push(Json::object(item))
        local += 1
      }
    }
    task["dispatches"] = Json::array(dispatches)
    let projections : Array[Json] = []
    match flow.result_bus {
      Some(rb) => {
        let name = flow_projection_name(flow.id, projection_base)
        match flow_projection_info(flow, rb, name, flow.outputs[0].topic) {
          Ok((pname, mqtt_topic, policy_version, ledger_topic)) => {
            let item : Map[String, Json] = {}
            item["name"] = Json::string(pname)
            item["mqtt_topic"] = Json::string(mqtt_topic)
            item["policy_version"] = Json::string(policy_version)
            item["ledger_topic"] = Json::string(ledger_topic)
            projections.push(Json::object(item))
          }
          Err(e) => return Err(host_error("rejected", e))
        }
      }
      None => ()
    }
    task["projections"] = Json::array(projections)
    out.push(Json::object(task))
    dispatch_base += local
    match flow.result_bus {
      Some(_) => projection_base += 1
      None => ()
    }
  }
  Ok(out)
}

///|
fn flow_plan_info(
  flow_json : Json,
  data_dir : String,
) -> Result[FlowPlanInfo, HostError] {
  match flow_json {
    Object(_) => ()
    _ =>
      return Err(
        host_error_at("bad_type", "flow must be a JSON object", "$.flow"),
      )
  }
  let text = flow_json.stringify()
  let tasks = match @flow.compile_flow_tasks(text) {
    Ok(tasks) => tasks
    Err(errors) => return Err(host_errors_from_flow(errors))
  }
  if tasks.length() == 0 {
    return Err(host_error("rejected", "flow has no compute tasks"))
  }
  match flow_precheck(tasks, false) {
    Ok(_) => ()
    Err(e) => return Err(e)
  }
  let flow = tasks[0]
  let set = match try_load_task_set(data_dir) {
    Ok(set) => set
    Err(e) =>
      return Err(host_error("internal", "cannot read applied state: \{e}"))
  }
  let record = match flow_record_read_checked(data_dir, flow.id) {
    Ok(record) => record
    Err(e) => return Err(e)
  }
  let state = flow_plan_state(data_dir, set, record)
  let plan = @mcp.plan_id("flow", flow_json, state, data_dir)
  let task_jsons = match flow_plan_tasks_json(tasks) {
    Ok(task_jsons) => task_jsons
    Err(e) => return Err(e)
  }
  let data : Map[String, Json] = {}
  data["id"] = Json::string(flow.id)
  data["title"] = Json::string(flow.title)
  data["mode"] = Json::string("stream")
  data["tasks"] = Json::array(task_jsons)
  data["plan_id"] = Json::string(plan)
  match record {
    Some(record) => {
      let applied : Map[String, Json] = {}
      applied["state"] = Json::string("update")
      match record.value("revision") {
        Some(Number(n, ..)) => applied["revision"] = Json::number(n)
        _ => applied["revision"] = Json::number(0.0)
      }
      data["applied"] = Json::object(applied)
    }
    None => {
      let applied : Map[String, Json] = {}
      applied["state"] = Json::string("create")
      data["applied"] = Json::object(applied)
    }
  }
  Ok(FlowPlanInfo::{
    data: Json::object(data),
    plan_id: plan,
    tasks,
    flow,
    state,
  })
}

///|
/// `moonflux_flow_plan` data: the compiled tasks, dispatches, projections and
/// plan_id. Strictly read-only.
pub fn host_flow_plan(
  flow_json : Json,
  data_dir : String,
) -> Result[Json, HostError] {
  let info = match flow_plan_info(flow_json, data_dir) {
    Ok(info) => info
    Err(e) => return Err(e)
  }
  Ok(info.data)
}

///|
fn flow_task_from_json_checked(
  store : MetadataStore,
  data_dir : String,
  name : String,
  text : String,
  now : Int64,
) -> Result[TaskDoc, HostError] {
  let json = @json.parse(text) catch {
    e =>
      return Err(
        host_error("internal", "generated pipeline '\{name}' is not JSON: \{e}"),
      )
  }
  let has_graph = match json {
    Object(doc) =>
      match doc.get("spec") {
        Some(Object(body)) => body.contains("graph")
        _ => false
      }
    _ => false
  }
  if has_graph {
    let (spec, graph) = match parse_task_spec(json) {
      Ok(pair) => pair
      Err(e) =>
        return Err(
          host_error("rejected", "generated pipeline '\{name}' rejected: \{e}"),
        )
    }
    return host_prepare_pipeline_task(
      store, data_dir, name, spec, graph, json, now,
    )
  }
  let spec = match @spec.parse_spec(text) {
    Ok(spec) => spec
    Err(errors) => {
      let e = host_errors_from_spec(errors)
      return Err(
        host_error(
          e.code,
          "generated pipeline '\{name}' rejected: \{e.message}",
        ),
      )
    }
  }
  host_prepare_pipeline_task(store, data_dir, name, spec, None, json, now)
}

///|
/// Parse a stored name list for a flow record (`computes`/`dispatches`/
/// `projections`), falling back to `compute`/the flow id for older records.
fn flow_record_names(
  record : Json?,
  key : String,
  flow_id : String,
) -> Array[String] {
  let names : Array[String] = []
  match record {
    None => if key == "computes" { names.push(flow_id) }
    Some(record) => {
      let parsed = match record.value(key) {
        Some(Array(items)) => {
          for item in items {
            match item {
              String(name) => names.push(name)
              _ => ()
            }
          }
          true
        }
        _ => false
      }
      if !parsed && key == "computes" {
        match record.value("compute") {
          Some(String(name)) => names.push(name)
          _ => names.push(flow_id)
        }
      }
    }
  }
  names
}

///|
/// `moonflux_flow_apply`: confirm + matching plan_id, then the same steps as
/// `flow apply` (build tasks, merge by name, validate the whole set, write the
/// task set and the flow record with revision+1).
pub fn host_flow_apply(
  flow_json : Json,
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
        "stale_plan", "plan_id is required; call moonflux_flow_plan first", "$.plan_id",
      ),
    )
  }
  let info = match flow_plan_info(flow_json, data_dir) {
    Ok(info) => info
    Err(e) => return Err(e)
  }
  if info.plan_id != plan_id {
    return Err(
      host_error(
        "stale_plan", "plan is stale: the flow or applied state changed since this plan_id was issued; call moonflux_flow_plan again",
      ),
    )
  }
  let flow = info.flow
  let tasks = info.tasks
  // Apply expands ${VAR} in subscription headers; check that before any write.
  match flow_precheck(tasks, true) {
    Ok(_) => ()
    Err(e) => return Err(e)
  }
  let built = flow_build(tasks, true)
  let store = file_metadata_store(data_dir)
  let existing = match try_load_task_set(data_dir) {
    Ok(set) => set
    Err(e) =>
      return Err(host_error("internal", "cannot read applied state: \{e}"))
  }
  let now = @env.now().reinterpret_as_int64()
  let old = match flow_record_read_checked(data_dir, flow.id) {
    Ok(old) => old
    Err(e) => return Err(e)
  }
  let old_computes = flow_record_names(old, "computes", flow.id)
  let old_dispatches = flow_record_names(old, "dispatches", flow.id)
  let old_projections = flow_record_names(old, "projections", flow.id)
  let new_names : Array[String] = []
  for pair in built.computes {
    new_names.push(pair.0)
  }
  for pair in built.dispatches {
    new_names.push(pair.0)
  }
  for pair in built.projections {
    new_names.push(pair.0)
  }
  let removed : Array[String] = []
  for name in old_computes {
    removed.push(name)
  }
  for name in old_dispatches {
    removed.push(name)
  }
  for name in old_projections {
    removed.push(name)
  }
  let merged : Array[TaskDoc] = []
  for t in existing.tasks {
    if removed.contains(t.name) || new_names.contains(t.name) {
      continue
    }
    merged.push(t)
  }
  for pair in built.computes {
    let doc = match
      flow_task_from_json_checked(store, data_dir, pair.0, pair.1, now) {
      Ok(doc) => doc
      Err(e) => return Err(e)
    }
    merged.push(doc)
  }
  for pair in built.dispatches {
    let doc = match
      flow_task_from_json_checked(store, data_dir, pair.0, pair.1, now) {
      Ok(doc) => doc
      Err(e) => return Err(e)
    }
    merged.push(doc)
  }
  for pair in built.projections {
    let doc = match
      flow_task_from_json_checked(store, data_dir, pair.0, pair.1, now) {
      Ok(doc) => doc
      Err(e) => return Err(e)
    }
    merged.push(doc)
  }
  match validate_tasks(merged, data_dir) {
    Ok(_) => ()
    Err(e) => return Err(host_error("rejected", "flow apply: \{e}"))
  }
  let jsons : Array[Json] = []
  for t in merged {
    jsons.push(t.json)
  }
  match write_task_set(data_dir, jsons, None) {
    Ok(_) => ()
    Err(e) => return Err(host_error("internal", "write task set: \{e}"))
  }
  let old_revision = match old {
    None => 0L
    Some(record) =>
      match record.value("revision") {
        Some(Number(n, ..)) => n.to_int64()
        _ => 0L
      }
  }
  let revision = old_revision + 1L
  let dispatch_jsons : Array[Json] = []
  for pair in built.dispatches {
    dispatch_jsons.push(Json::string(pair.0))
  }
  let projection_jsons : Array[Json] = []
  for pair in built.projections {
    projection_jsons.push(Json::string(pair.0))
  }
  let compute_jsons : Array[Json] = []
  for pair in built.computes {
    compute_jsons.push(Json::string(pair.0))
  }
  let record : Map[String, Json] = {}
  record["version"] = Json::number(1.0)
  record["id"] = Json::string(flow.id)
  record["title"] = Json::string(flow.title)
  record["revision"] = Json::number(revision.to_double())
  record["compute"] = Json::string(flow.id)
  record["computes"] = Json::array(compute_jsons)
  record["dispatches"] = Json::array(dispatch_jsons)
  record["projections"] = Json::array(projection_jsons)
  record["data_topic"] = Json::string(flow.data_topic)
  record["state_topic"] = Json::string(flow.state_topic)
  record["result_topic"] = Json::string(flow.result_topic)
  record["operators"] = Json::array(built.operators)
  match flow_record_write_checked(data_dir, Json::object(record)) {
    Ok(_) => ()
    Err(e) => return Err(e)
  }
  let summary : Map[String, Json] = {}
  summary["id"] = Json::string(flow.id)
  summary["revision"] = Json::number(revision.to_double())
  summary["compute_tasks"] = Json::number(built.computes.length().to_double())
  summary["dispatch_tasks"] = Json::number(
    built.dispatches.length().to_double(),
  )
  summary["projection_tasks"] = Json::number(
    built.projections.length().to_double(),
  )
  summary["total_tasks"] = Json::number(merged.length().to_double())
  summary["plan_id"] = Json::string(info.plan_id)
  summary["spec_sha"] = Json::string(@mcp.spec_sha(flow_json))
  Ok(Json::object(summary))
}
