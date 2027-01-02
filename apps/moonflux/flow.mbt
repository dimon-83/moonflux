// SPDX-License-Identifier: Apache-2.0
// flow: FlowSpec v1 (M1) host CLI.
//
// `flow plan` compiles rules to catalog operators, resolves their wasm
// artifacts and prints the plan. `flow apply` stores the generated runtime
// tasks (one compute task + one dispatch task per webhook subscription) in
// the normal task set and records the flow revision under <data-dir>/flows/.
// `flow run` supervises those tasks with the same executable (the existing
// `pipeline run` does the actual execution; there is no second runtime).

///|
fn cmd_flow(argv : Array[String]) -> Unit {
  if argv.length() == 0 {
    fail("flow: missing verb (plan, apply, list, run)")
  }
  let verb = argv[0]
  let rest = if argv.length() > 1 {
    argv[1:argv.length()].to_owned()
  } else {
    []
  }
  match verb {
    "plan" => flow_plan(rest)
    "apply" => flow_apply(rest)
    "list" => flow_list(rest)
    "run" => flow_run(rest)
    _ => fail("flow: unknown verb '\{verb}' (known: plan, apply, list, run)")
  }
}

///|
fn flow_read_compiled(path : String) -> @flow.CompiledFlow {
  let bytes = match @fs.read_file(path) {
    Ok(bytes) => bytes
    Err(e) => fail("flow: read \{path}: \{e}")
  }
  let text = @utf8.decode_lossy(bytes[0:bytes.length()])
  match @flow.compile_flow(text) {
    Ok(flow) => flow
    Err(issues) => {
      let sb = StringBuilder::new()
      sb.write_string("flow: \{path}: \{issues.length()} issue(s):\n")
      for issue in issues {
        sb.write_string("  \{issue.path}: [\{issue.code}] \{issue.message}\n")
      }
      fail(sb.to_string())
    }
  }
}

///|
fn flow_read_tasks(path : String) -> Array[@flow.CompiledFlow] {
  let bytes = match @fs.read_file(path) {
    Ok(bytes) => bytes
    Err(e) => fail("flow: read \{path}: \{e}")
  }
  let text = @utf8.decode_lossy(bytes[0:bytes.length()])
  match @flow.compile_flow_tasks(text) {
    Ok(tasks) => tasks
    Err(issues) => {
      let sb = StringBuilder::new()
      sb.write_string("flow: \{path}: \{issues.length()} issue(s):\n")
      for issue in issues {
        sb.write_string("  \{issue.path}: [\{issue.code}] \{issue.message}\n")
      }
      fail(sb.to_string())
    }
  }
}

///|
priv struct BuiltFlow {
  computes : Array[(String, String)]
  dispatches : Array[(String, String)]
  projections : Array[(String, String)]
  operators : Array[Json]
}

///|
priv struct BuiltTask {
  task_name : String
  compute_json : String
  dispatches : Array[(String, String)]
  projections : Array[(String, String)]
  operators : Array[Json]
}

///|
fn flow_dispatch_name(flow_id : String, index : Int32) -> String {
  "\{flow_id}-d\{index}"
}

///|
fn operator_catalog_state_bool(entry : Json, key : String) -> Bool {
  match entry.value("state") {
    Some(Object(state)) =>
      match state.get(key) {
        Some(True) => true
        _ => false
      }
    _ => false
  }
}

///|
/// E2: every `kind:"operator"` rule must name a catalog entry that is keyed
/// stateful and declares TTL support (`state.ttl`). The client-side check is
/// the authority for FlowSpec: the catalog is embedded, so plan and apply
/// refuse unknown / non-keyed / non-TTL operators before anything is written.
fn flow_operator_rules_error(flow : @flow.CompiledFlow) -> String? {
  for req in flow.operator_rules {
    let entry = match operator_catalog_find(req.spec) {
      Ok(entry) => entry
      Err(e) => return Some("rule '\{req.rule_name}': \{e}")
    }
    if !operator_catalog_state_bool(entry, "keyed") {
      return Some(
        "rule '\{req.rule_name}': operator '\{req.spec}' is not a keyed stateful catalog operator (state.keyed=true); FlowSpec operator rules require a keyed stateful catalog operator",
      )
    }
    if !operator_catalog_state_bool(entry, "ttl") {
      return Some(
        "rule '\{req.rule_name}': operator '\{req.spec}' does not declare TTL support (state.ttl=true); FlowSpec operator rules require a TTL-capable catalog operator",
      )
    }
  }
  None
}

///|
/// Resolves one compiled operator (`id@version`) to the runtime transform
/// JSON the task document carries, exactly as the linear flow path does.
fn flow_transform_runtime_json(
  t : @flow.CompiledTransform,
) -> Result[Json, String] {
  let spec = "\{t.operator_id}@\{t.version}"
  let entry = match operator_catalog_find(spec) {
    Ok(entry) => entry
    Err(e) => return Err(e)
  }
  let tm : Map[String, Json] = {}
  if operator_native_available(entry) {
    tm["type"] = Json::string("builtin")
    tm["operator"] = Json::string(spec)
  } else {
    let path = match operator_wasm_path(entry) {
      Ok(path) => path
      Err(e) => return Err(e)
    }
    tm["type"] = Json::string("wasm")
    tm["module"] = Json::string(path)
  }
  tm["config"] = t.config
  Ok(Json::object(tm))
}

///|
fn flow_operator_metadata(t : @flow.CompiledTransform) -> Result[Json, String] {
  let spec = "\{t.operator_id}@\{t.version}"
  let entry = match operator_catalog_find(spec) {
    Ok(entry) => entry
    Err(e) => return Err(e)
  }
  let om : Map[String, Json] = {}
  om["id"] = Json::string(t.operator_id)
  om["version"] = Json::string(t.version)
  if operator_native_available(entry) {
    om["runtime"] = Json::string("builtin")
  } else {
    let path = match operator_wasm_path(entry) {
      Ok(path) => path
      Err(e) => return Err(e)
    }
    om["module"] = Json::string(path)
  }
  Ok(Json::object(om))
}

///|
fn flow_graph_errors_text(errors : Array[@spec.SpecError]) -> String {
  let sb = StringBuilder::new()
  for e in errors {
    sb.write_string("\{e.path}: [\{e.code}] \{e.message}; ")
  }
  sb.to_string()
}

///|
/// Builds the runtime Pipeline document for a FlowSpec `dag`: one graph task
/// with `spec.graph` (transforms/sinks inside the graph), then validates it
/// with the same graph parser and host edge-condition checks every other graph
/// task passes.
fn flow_dag_document_text(flow : @flow.CompiledFlow) -> Result[String, String] {
  match flow_operator_rules_error(flow) {
    Some(e) => return Err(e)
    None => ()
  }
  let dag = match flow.dag {
    Some(dag) => dag
    None => return Err("flow has no dag to build")
  }
  let node_jsons : Array[Json] = []
  for node in dag.nodes {
    let m : Map[String, Json] = {}
    m["id"] = Json::string(node.id)
    match node.kind {
      DagOperator(t) => {
        let rt = match flow_transform_runtime_json(t) {
          Ok(rt) => rt
          Err(e) => return Err(e)
        }
        m["kind"] = Json::string("transform")
        m["transform"] = rt
      }
      DagRaw(raw) => {
        m["kind"] = Json::string("transform")
        m["transform"] = raw
      }
      DagSink(sink) => {
        m["kind"] = Json::string("sink")
        m["sink"] = sink
      }
    }
    node_jsons.push(Json::object(m))
  }
  let edge_jsons : Array[Json] = []
  for edge in dag.edges {
    let em : Map[String, Json] = {}
    em["from"] = Json::string(edge.from)
    em["to"] = Json::string(edge.to)
    match edge.when {
      Some(when) => em["when"] = Json::string(when)
      None => ()
    }
    edge_jsons.push(Json::object(em))
  }
  let graph : Map[String, Json] = {}
  graph["edge_routing"] = Json::string(dag.routing)
  graph["on_no_match"] = Json::string(dag.on_no_match)
  graph["nodes"] = Json::array(node_jsons)
  graph["edges"] = Json::array(edge_jsons)
  let spec : Map[String, Json] = {}
  spec["source"] = flow.source
  match flow.extra_sources {
    Object(m) => if m.length() > 0 { spec["sources"] = flow.extra_sources }
    _ => ()
  }
  let topic : Map[String, Json] = {}
  topic["name"] = Json::string(flow.data_topic)
  spec["topic"] = Json::object(topic)
  spec["graph"] = Json::object(graph)
  let state : Map[String, Json] = {}
  state["topic"] = Json::string(flow.state_topic)
  spec["state"] = Json::object(state)
  match flow.watermark {
    Some(w) => spec["watermark"] = w
    None => ()
  }
  if flow.outbox {
    let delivery : Map[String, Json] = {}
    delivery["outbox"] = Json::boolean(true)
    spec["delivery"] = Json::object(delivery)
  }
  match flow.dead_letter {
    Some(topic) => {
      let dead : Map[String, Json] = {}
      dead["topic"] = Json::string(topic)
      spec["dead_letter"] = Json::object(dead)
    }
    None => ()
  }
  let meta : Map[String, Json] = {}
  meta["name"] = Json::string(flow.task_name)
  let doc : Map[String, Json] = {}
  doc["apiVersion"] = Json::string("moonflux.io/v1alpha1")
  doc["kind"] = Json::string("Pipeline")
  doc["metadata"] = Json::object(meta)
  doc["spec"] = Json::object(spec)
  let text = Json::object(doc).stringify()
  match @pipeline.parse_graph_document(text) {
    Ok(document) => {
      match validate_graph_edges_host(document.graph) {
        Ok(_) => ()
        Err(e) => return Err("dag edge rejected: \{e}")
      }
      match validate_graph_partition_host(document.graph) {
        Ok(_) => ()
        Err(e) => return Err("dag partition rejected: \{e}")
      }
    }
    Err(errors) =>
      return Err(
        "generated dag graph rejected: \{flow_graph_errors_text(errors)}",
      )
  }
  Ok(text)
}

///|
fn flow_build_one(
  flow : @flow.CompiledFlow,
  expand_headers : Bool,
  dispatch_base : Int32,
  projection_base : Int32,
) -> BuiltTask {
  match flow_operator_rules_error(flow) {
    Some(e) => fail("flow: \{e}")
    None => ()
  }
  let operators : Array[Json] = []
  let compute_json : String = match flow.dag {
    Some(dag) => {
      for node in dag.nodes {
        match node.kind {
          DagOperator(t) =>
            operators.push(
              match flow_operator_metadata(t) {
                Ok(om) => om
                Err(e) => fail("flow: \{e}")
              },
            )
          _ => ()
        }
      }
      match flow_dag_document_text(flow) {
        Ok(text) => text
        Err(e) => fail("flow: \{e}")
      }
    }
    None => {
      let transforms : Array[Json] = []
      // FlowSpec-level mbel-record/join transforms run before the compiled
      // rule operators, in document order (same objects PipelineSpec parses).
      for t in flow.pre_transforms {
        transforms.push(t)
      }
      for t in flow.transforms {
        let spec = "\{t.operator_id}@\{t.version}"
        let entry = match operator_catalog_find(spec) {
          Ok(entry) => entry
          Err(e) => fail("flow: \{e}")
        }
        let om : Map[String, Json] = {}
        om["id"] = Json::string(t.operator_id)
        om["version"] = Json::string(t.version)
        if operator_native_available(entry) {
          // The operator is compiled into this binary: no wasm artifact is
          // resolved and no path is recorded. The spec carries the same
          // catalog id a user would write by hand; its config is unchanged.
          let tm : Map[String, Json] = {}
          tm["type"] = Json::string("builtin")
          tm["operator"] = Json::string("\{t.operator_id}@\{t.version}")
          tm["config"] = t.config
          transforms.push(Json::object(tm))
          om["runtime"] = Json::string("builtin")
        } else {
          let path = match operator_wasm_path(entry) {
            Ok(path) => path
            Err(e) => fail("flow: \{e}")
          }
          let tm : Map[String, Json] = {}
          tm["type"] = Json::string("wasm")
          tm["module"] = Json::string(path)
          tm["config"] = t.config
          transforms.push(Json::object(tm))
          om["module"] = Json::string(path)
        }
        operators.push(Json::object(om))
      }
      for t in flow.post_transforms {
        transforms.push(t)
      }
      // Result Bus: when result_bus is declared, the compute chain ends with
      // the result-event transform, so the result log stores Result Event v1
      // envelopes (all results; the gate runs later, in the projection task).
      match flow.result_bus {
        Some(rb) => {
          if flow.outputs.length() != 1 {
            fail(
              "flow: result_bus requires exactly one result output per rule task (rule '\{flow.rule_name}' has \{flow.outputs.length()} result outputs); split the results into separate flows or drop result_bus",
            )
          }
          transforms.push(flow_event_transform_json(flow, rb, flow.task_name))
        }
        None => ()
      }
      // ---- the compute task ----
      let spec : Map[String, Json] = {}
      spec["source"] = flow.source
      match flow.extra_sources {
        Object(m) => if m.length() > 0 { spec["sources"] = flow.extra_sources }
        _ => ()
      }
      let topic : Map[String, Json] = {}
      topic["name"] = Json::string(flow.data_topic)
      spec["topic"] = Json::object(topic)
      spec["transforms"] = Json::array(transforms)
      let sink_list : Array[Json] = []
      for out in flow.outputs {
        let sink : Map[String, Json] = {}
        sink["type"] = Json::string("topic")
        sink["name"] = Json::string(out.topic)
        sink_list.push(Json::object(sink))
      }
      if sink_list.length() == 1 {
        spec["sink"] = sink_list[0]
      } else {
        spec["sinks"] = Json::array(sink_list)
      }
      let state : Map[String, Json] = {}
      state["topic"] = Json::string(flow.state_topic)
      spec["state"] = Json::object(state)
      match flow.watermark {
        Some(w) => spec["watermark"] = w
        None => ()
      }
      if flow.outbox {
        let delivery : Map[String, Json] = {}
        delivery["outbox"] = Json::boolean(true)
        spec["delivery"] = Json::object(delivery)
      }
      match flow.dead_letter {
        Some(topic) => {
          let dead : Map[String, Json] = {}
          dead["topic"] = Json::string(topic)
          spec["dead_letter"] = Json::object(dead)
        }
        None => ()
      }
      let meta : Map[String, Json] = {}
      meta["name"] = Json::string(flow.task_name)
      let doc : Map[String, Json] = {}
      doc["apiVersion"] = Json::string("moonflux.io/v1alpha1")
      doc["kind"] = Json::string("Pipeline")
      doc["metadata"] = Json::object(meta)
      doc["spec"] = Json::object(spec)
      Json::object(doc).stringify()
    }
  }
  // ---- one dispatch task per webhook subscription of every output ----
  let dispatches : Array[(String, String)] = []
  let mut dispatch_counter = 0
  for out in flow.outputs {
    for i, sub in out.subscriptions {
      let name = flow_dispatch_name(flow.id, dispatch_base + dispatch_counter)
      dispatch_counter = dispatch_counter + 1
      let dspec : Map[String, Json] = {}
      let dsource : Map[String, Json] = {}
      dsource["type"] = Json::string("topic")
      dsource["name"] = Json::string(out.topic)
      dsource["from"] = Json::string("beginning")
      dspec["source"] = Json::object(dsource)
      let dtopic : Map[String, Json] = {}
      dtopic["name"] = Json::string(out.topic)
      dspec["topic"] = Json::object(dtopic)
      let dstate : Map[String, Json] = {}
      dstate["topic"] = Json::string("\{name}-state")
      dspec["state"] = Json::object(dstate)
      let dsink : Map[String, Json] = {}
      dsink["type"] = Json::string("http")
      dsink["url"] = Json::string(sub.url)
      let expanded_headers : Map[String, Json] = {}
      match sub.headers {
        Object(headers) =>
          for header_name, value in headers {
            match value {
              String(text) =>
                if expand_headers {
                  match
                    expand_env(text, "flow subscription header \{header_name}") {
                    Ok(expanded) =>
                      expanded_headers[header_name] = Json::string(expanded)
                    Err(e) => fail("flow: \{e}")
                  }
                } else {
                  expanded_headers[header_name] = Json::string(text)
                }
              _ => ()
            }
          }
        _ => ()
      }
      dsink["headers"] = Json::object(expanded_headers)
      if sub.ca.length() > 0 {
        dsink["ca"] = Json::string(sub.ca)
      }
      dspec["sink"] = Json::object(dsink)
      let dmeta : Map[String, Json] = {}
      dmeta["name"] = Json::string(name)
      let ddoc : Map[String, Json] = {}
      ddoc["apiVersion"] = Json::string("moonflux.io/v1alpha1")
      ddoc["kind"] = Json::string("Pipeline")
      ddoc["metadata"] = Json::object(dmeta)
      ddoc["spec"] = Json::object(dspec)
      dispatches.push((name, Json::object(ddoc).stringify()))
    }
  }
  // ---- one projection task per result output when result_bus is declared ----
  let projections : Array[(String, String)] = []
  match flow.result_bus {
    Some(rb) => {
      // The result_bus single-output rule above guarantees one output.
      let out = flow.outputs[0]
      let name = flow_projection_name(
        flow.id,
        projection_base + projections.length(),
      )
      match flow_build_projection_task(flow, rb, name, out.topic) {
        Ok(pair) => projections.push(pair)
        Err(e) => fail("flow: \{e}")
      }
    }
    None => ()
  }
  BuiltTask::{
    task_name: flow.task_name,
    compute_json,
    dispatches,
    projections,
    operators,
  }
}

///|
fn flow_build(
  tasks : Array[@flow.CompiledFlow],
  expand_headers : Bool,
) -> BuiltFlow {
  let computes : Array[(String, String)] = []
  let dispatches : Array[(String, String)] = []
  let projections : Array[(String, String)] = []
  let operators : Array[Json] = []
  let mut dispatch_base = 0
  let mut projection_base = 0
  for flow in tasks {
    let one = flow_build_one(
      flow, expand_headers, dispatch_base, projection_base,
    )
    computes.push((one.task_name, one.compute_json))
    for d in one.dispatches {
      dispatches.push(d)
    }
    for p in one.projections {
      projections.push(p)
    }
    for o in one.operators {
      operators.push(o)
    }
    dispatch_base = dispatch_base + one.dispatches.length()
    projection_base = projection_base + one.projections.length()
  }
  BuiltFlow::{ computes, dispatches, projections, operators, }
}

///|
fn flow_plan(argv : Array[String]) -> Unit {
  let flags = parse_flags(argv)
  let path = flags.require("file")
  let tasks = flow_read_tasks(path)
  let built = flow_build(tasks, false)
  let first = tasks[0]
  println("flow        \{first.id} (\{first.title})  mode=stream")
  let mut dispatch_base = 0
  let mut projection_base = 0
  for task in tasks {
    if tasks.length() > 1 {
      println("task        \{task.task_name}")
    }
    println(
      "source      \{task.source.stringify()} -> topic \{task.data_topic}",
    )
    match task.extra_sources {
      Object(m) =>
        for name, connector in m {
          println("extra       \{name}: \{connector.stringify()}")
        }
      _ => ()
    }
    match task.dag {
      Some(dag) => {
        println(
          "dag         routing=\{dag.routing}; on_no_match=\{dag.on_no_match}; nodes=\{dag.nodes.length()}; edges=\{dag.edges.length()}",
        )
        for rule in dag.rules {
          println(
            "dag rule    \{rule.name}: \{rule.first_node}..\{rule.tail_node}",
          )
        }
        for node in dag.nodes {
          match node.kind {
            DagOperator(t) => {
              let entry = match
                operator_catalog_find("\{t.operator_id}@\{t.version}") {
                Ok(entry) => entry
                Err(e) => fail("flow: \{e}")
              }
              if operator_native_available(entry) {
                println(
                  "node        \{node.id} [transform] \{t.operator_id}@\{t.version} -> builtin (compiled into this binary)\n              config=\{t.config.stringify()}",
                )
              } else {
                let module = match operator_wasm_path(entry) {
                  Ok(module) => module
                  Err(e) => fail("flow: \{e}")
                }
                println(
                  "node        \{node.id} [transform] \{t.operator_id}@\{t.version} -> \{module}\n              config=\{t.config.stringify()}",
                )
              }
            }
            DagRaw(raw) =>
              println("node        \{node.id} [transform] \{raw.stringify()}")
            DagSink(sink) =>
              println("node        \{node.id} [sink] \{sink.stringify()}")
          }
        }
        for edge in dag.edges {
          match edge.when {
            Some(when) =>
              println("edge        \{edge.from} -> \{edge.to} when \{when}")
            None => println("edge        \{edge.from} -> \{edge.to}")
          }
        }
      }
      None => ()
    }
    for t in task.pre_transforms {
      println("pre         \{t.stringify()}")
    }
    for t in task.transforms {
      let entry = match operator_catalog_find("\{t.operator_id}@\{t.version}") {
        Ok(entry) => entry
        Err(e) => fail("flow: \{e}")
      }
      if operator_native_available(entry) {
        println(
          "            \{t.operator_id}@\{t.version} -> builtin (compiled into this binary)\n              config=\{t.config.stringify()}",
        )
      } else {
        let module = match operator_wasm_path(entry) {
          Ok(module) => module
          Err(e) => fail("flow: \{e}")
        }
        println(
          "            \{t.operator_id}@\{t.version} -> \{module}\n              config=\{t.config.stringify()}",
        )
      }
    }
    for t in task.post_transforms {
      println("post        \{t.stringify()}")
    }
    println("state       \{task.state_topic} (compacted keyed state)")
    for out in task.outputs {
      println(
        "result      \{out.key} -> topic \{out.topic} (append-only result log)",
      )
    }
    match task.result_bus {
      Some(rb) =>
        println(
          "event       result-event -> env=\{rb.env} tenant=\{rb.tenant} pipeline=\{task.task_name} (moonflux.result.v1)",
        )
      None => ()
    }
    let mut task_dispatches = 0
    for out in task.outputs {
      for sub in out.subscriptions {
        println(
          "dispatch    \{flow_dispatch_name(task.id, dispatch_base + task_dispatches)} -> webhook \{sub.url}",
        )
        task_dispatches = task_dispatches + 1
      }
    }
    if task_dispatches == 0 {
      println("dispatch    (none)")
    }
    dispatch_base = dispatch_base + task_dispatches
    match task.result_bus {
      Some(rb) =>
        if task.outputs.length() == 1 {
          let out = task.outputs[0]
          let name = flow_projection_name(task.id, projection_base)
          match flow_projection_info(task, rb, name, out.topic) {
            Ok(info) =>
              println(
                "projection  \{info.0} -> mqtt \{info.1} (policy \{info.2}, ledger \{info.3})",
              )
            Err(e) => fail("flow: \{e}")
          }
          projection_base = projection_base + 1
        }
      None => ()
    }
  }
  for op in built.operators {
    let _ = operator_catalog_string(op, "id")
  }
  cli_exit(0)
}

///|
fn flow_records_dir(data_dir : String) -> String {
  "\{data_dir}/flows"
}

///|
fn flow_record_path(data_dir : String, id : String) -> String {
  "\{flow_records_dir(data_dir)}/\{id}.json"
}

///|
fn flow_record_read(data_dir : String, id : String) -> Json? {
  let path = flow_record_path(data_dir, id)
  match @fs.exists(path) {
    Ok(true) => ()
    _ => return None
  }
  let bytes = match @fs.read_file(path) {
    Ok(bytes) => bytes
    Err(e) => fail("flow: read \{path}: \{e}")
  }
  let text = @utf8.decode_lossy(bytes[0:bytes.length()])
  let parsed = @json.parse(text) catch {
    e => fail("flow: \{path}: invalid JSON: \{e}")
  }
  Some(parsed)
}

///|
fn flow_record_write(data_dir : String, json : Json) -> Unit {
  let dir = flow_records_dir(data_dir)
  let id = match json.value("id") {
    Some(String(id)) => id
    _ => fail("flow: record has no id")
  }
  match @fs.mkdirs(dir) {
    Ok(_) => ()
    Err(e) => fail("flow: mkdir \{dir}: \{e}")
  }
  let path = flow_record_path(data_dir, id)
  let tmp = "\{path}.tmp"
  let text = json.stringify(indent=2)
  match @fs.write_file(tmp, @utf8.encode(text[0:text.length()])) {
    Ok(_) => ()
    Err(e) => fail("flow: write \{tmp}: \{e}")
  }
  match @fs.rename(tmp, path) {
    Ok(_) => ()
    Err(e) => fail("flow: rename \{tmp} -> \{path}: \{e}")
  }
}

///|
fn flow_task_from_json(
  store : MetadataStore,
  data_dir : String,
  name : String,
  text : String,
  now : Int64,
) -> TaskDoc {
  let json = @json.parse(text) catch {
    e => fail("flow: generated pipeline '\{name}' is not JSON: \{e}")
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
      Err(e) => fail("flow: generated pipeline '\{name}' rejected: \{e}")
    }
    return prepare_task(store, data_dir, name, spec, graph, json, now)
  }
  let spec = match @spec.parse_spec(text) {
    Ok(spec) => spec
    Err(errors) => {
      let sb = StringBuilder::new()
      sb.write_string("flow: generated pipeline '\{name}' rejected:\n")
      for e in errors {
        sb.write_string("  \{e.path}: [\{e.code}] \{e.message}\n")
      }
      fail(sb.to_string())
    }
  }
  prepare_task(store, data_dir, name, spec, None, json, now)
}

///|
fn flow_apply(argv : Array[String]) -> Unit {
  let flags = parse_flags(argv)
  let path = flags.require("file")
  let flags_data_dir = flags.get("data-dir") |> unwrap_or(".moonflux-data")
  let tasks = flow_read_tasks(path)
  let flow = tasks[0]
  let built = flow_build(tasks, true)
  let store = file_metadata_store(flags_data_dir)
  let existing = load_task_set(flags_data_dir)
  let now = @env.now().reinterpret_as_int64()
  let old = flow_record_read(flags_data_dir, flow.id)
  let old_dispatches : Array[String] = match old {
    None => []
    Some(record) =>
      match record.value("dispatches") {
        Some(Array(items)) => {
          let names : Array[String] = []
          for item in items {
            match item {
              String(name) => names.push(name)
              _ => ()
            }
          }
          names
        }
        _ => []
      }
  }
  let old_projections : Array[String] = match old {
    None => []
    Some(record) =>
      match record.value("projections") {
        Some(Array(items)) => {
          let names : Array[String] = []
          for item in items {
            match item {
              String(name) => names.push(name)
              _ => ()
            }
          }
          names
        }
        _ => []
      }
  }
  let old_computes : Array[String] = match old {
    None => [flow.id]
    Some(record) =>
      match record.value("computes") {
        Some(Array(items)) => {
          let names : Array[String] = []
          for item in items {
            match item {
              String(name) => names.push(name)
              _ => ()
            }
          }
          if names.length() == 0 {
            [flow.id]
          } else {
            names
          }
        }
        _ =>
          match record.value("compute") {
            Some(String(name)) => [name]
            _ => [flow.id]
          }
      }
  }
  let new_names : Array[String] = []
  for c in built.computes {
    new_names.push(c.0)
  }
  for d in built.dispatches {
    new_names.push(d.0)
  }
  for p in built.projections {
    new_names.push(p.0)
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
  for c in built.computes {
    merged.push(flow_task_from_json(store, flags_data_dir, c.0, c.1, now))
  }
  for d in built.dispatches {
    merged.push(flow_task_from_json(store, flags_data_dir, d.0, d.1, now))
  }
  for p in built.projections {
    merged.push(flow_task_from_json(store, flags_data_dir, p.0, p.1, now))
  }
  match validate_tasks(merged, flags_data_dir) {
    Ok(_) => ()
    Err(e) => fail("flow apply: \{e}")
  }
  let jsons : Array[Json] = []
  for t in merged {
    jsons.push(t.json)
  }
  match write_task_set(flags_data_dir, jsons, None) {
    Ok(_) => ()
    Err(e) => fail("flow apply: \{e}")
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
  for d in built.dispatches {
    dispatch_jsons.push(Json::string(d.0))
  }
  let projection_jsons : Array[Json] = []
  for p in built.projections {
    projection_jsons.push(Json::string(p.0))
  }
  let record : Map[String, Json] = {}
  record["version"] = Json::number(1.0)
  record["id"] = Json::string(flow.id)
  record["title"] = Json::string(flow.title)
  record["revision"] = Json::number(revision.to_double())
  let compute_names : Array[Json] = []
  for c in built.computes {
    compute_names.push(Json::string(c.0))
  }
  record["compute"] = Json::string(flow.id)
  record["computes"] = Json::array(compute_names)
  record["dispatches"] = Json::array(dispatch_jsons)
  record["projections"] = Json::array(projection_jsons)
  record["data_topic"] = Json::string(flow.data_topic)
  record["state_topic"] = Json::string(flow.state_topic)
  record["result_topic"] = Json::string(flow.result_topic)
  record["operators"] = Json::array(built.operators)
  flow_record_write(flags_data_dir, Json::object(record))
  let compute_text = if built.computes.length() == 1 {
    built.computes[0].0
  } else {
    "\{built.computes.length()} compute tasks"
  }
  println(
    "applied flow \{flow.id} revision \{revision}: compute task \{compute_text}, \{built.dispatches.length()} dispatch task(s), \{built.projections.length()} projection task(s), \{merged.length()} task(s) in the set -> \{topology_path(flags_data_dir)}",
  )
  cli_exit(0)
}

///|
fn flow_list(argv : Array[String]) -> Unit {
  let flags = parse_flags(argv)
  let data_dir = flags.get("data-dir") |> unwrap_or(".moonflux-data")
  let dir = flow_records_dir(data_dir)
  let entries = match @fs.list_dir(dir) {
    Ok(entries) => entries
    Err(_) => {
      println("(no flows under \{dir})")
      cli_exit(0)
      abort("unreachable")
    }
  }
  let mut count = 0
  let names : Array[String] = entries
  names.sort()
  for entry in names {
    if !entry.has_suffix(".json") {
      continue
    }
    let id = entry[0:entry.length() - 5].to_owned()
    match flow_record_read(data_dir, id) {
      Some(record) => {
        let title = match record.value("title") {
          Some(String(text)) => text
          _ => ""
        }
        let revision = match record.value("revision") {
          Some(Number(n, ..)) => n.to_int64().to_string()
          _ => "?"
        }
        let result = match record.value("result_topic") {
          Some(String(text)) => text
          _ => "?"
        }
        println("\{id}\trevision \{revision}\t\{title}\tresult topic \{result}")
        count += 1
      }
      None => ()
    }
  }
  if count == 0 {
    println("(no flows under \{dir})")
  }
  cli_exit(0)
}

///|
/// Spawns one `pipeline run` child and returns its pid.
fn flow_spawn_task(
  cli : String,
  name : String,
  data_dir : String,
  resume : Bool,
  log_dir : String,
  extra : Array[String],
) -> Int32 {
  let parts : Array[String] = [
    "pipeline", "run", "--name", name, "--data-dir", data_dir,
  ]
  if resume {
    parts.push("--resume")
  }
  for arg in extra {
    parts.push(arg)
  }
  let log_path = "\{log_dir}/\{name}.stderr"
  let pid = cli_spawn_to(
    @utf8.encode(cli),
    flat_argv(parts),
    @utf8.encode(log_path),
  )
  if pid < 0 {
    fail("flow run: could not spawn task \{name}")
  }
  pid
}

///|
fn flow_run(argv : Array[String]) -> Unit {
  let flags = parse_flags(argv)
  let data_dir = flags.get("data-dir") |> unwrap_or(".moonflux-data")
  let name = flags.require("name")
  let record = match flow_record_read(data_dir, name) {
    Some(record) => record
    None =>
      fail(
        "flow run: no applied flow '\{name}' under \{data_dir}; run: moonflux flow apply -f <flow.json>",
      )
  }
  let computes : Array[String] = match record.value("computes") {
    Some(Array(items)) => {
      let names : Array[String] = []
      for item in items {
        match item {
          String(text) => names.push(text)
          _ => ()
        }
      }
      if names.length() == 0 {
        [name]
      } else {
        names
      }
    }
    _ =>
      match record.value("compute") {
        Some(String(text)) => [text]
        _ => [name]
      }
  }
  let dispatches : Array[String] = match record.value("dispatches") {
    Some(Array(items)) => {
      let names : Array[String] = []
      for item in items {
        match item {
          String(text) => names.push(text)
          _ => ()
        }
      }
      names
    }
    _ => []
  }
  let projections : Array[String] = match record.value("projections") {
    Some(Array(items)) => {
      let names : Array[String] = []
      for item in items {
        match item {
          String(text) => names.push(text)
          _ => ()
        }
      }
      names
    }
    _ => []
  }
  let cli = match flags.get("cli") {
    Some(path) => path
    None =>
      match @env.get_env_var("MOONFLUX_EXE") {
        Some(path) => path
        None =>
          fail("flow run: pass --cli <path-to-moonflux> (or set MOONFLUX_EXE)")
      }
  }
  let log_dir = "\{data_dir}/logs"
  match @fs.mkdirs(log_dir) {
    Ok(_) => ()
    Err(e) => fail("flow run: mkdir \{log_dir}: \{e}")
  }
  // Pass the control-plane/auth flags the user gave `flow run` to every compute
  // child. A group source needs --control (its coordinator lives there); a
  // pipeline without group sources simply ignores the extra flag's effects
  // beyond run registration. Dispatch children keep their existing local-only
  // invocation.
  let control_args : Array[String] = []
  for flag in ["control", "token", "tls-ca", "tls-cert", "tls-key"] {
    match flags.get(flag) {
      Some(value) => {
        control_args.push("--\{flag}")
        control_args.push(value)
      }
      None => ()
    }
  }
  if flags.get("control") is None {
    let task_set = load_task_set(data_dir)
    for c in computes {
      match task_set.find(c) {
        Some(task) => {
          let mut needs_control = false
          match task.spec.source {
            @spec.GroupSource(_, _) => needs_control = true
            _ => ()
          }
          for _, pair in task.spec.sources {
            let (_, src) = pair
            match src {
              @spec.GroupSource(_, _) => needs_control = true
              _ => ()
            }
          }
          if needs_control {
            fail(
              "flow run: task \{c} uses a group source, which needs a coordinator: pass --control <sc>",
            )
          }
        }
        None => ()
      }
    }
  }
  cli_install_term_handler()
  let pids : Array[Int32] = []
  let live : Array[Bool] = []
  for c in computes {
    pids.push(flow_spawn_task(cli, c, data_dir, false, log_dir, control_args))
    live.push(true)
  }
  for d in dispatches {
    pids.push(flow_spawn_task(cli, d, data_dir, true, log_dir, []))
    live.push(true)
  }
  for p in projections {
    pids.push(flow_spawn_task(cli, p, data_dir, true, log_dir, []))
    live.push(true)
  }
  let mut live_count = pids.length()
  let mut failed = false
  let mut signalled = false
  while live_count > 0 {
    let term = cli_term_requested() != 0
    if (term || failed) && !signalled {
      signalled = true
      for i in 0..<pids.length() {
        if live[i] {
          let _ = cli_kill(pids[i], 15)
        }
      }
    }
    for i in 0..<pids.length() {
      if !live[i] {
        continue
      }
      let reap = cli_reap(pids[i])
      if reap > 0L {
        let code = reap - 1L
        live[i] = false
        live_count -= 1
        if code != 0L && !term {
          failed = true
          warn("flow run: task child pid \{pids[i]} exited with code \{code}\n")
        }
      } else if reap < 0L {
        live[i] = false
        live_count -= 1
        if !term {
          failed = true
        }
      }
    }
    if live_count > 0 {
      cli_sleep_ms(50)
    }
  }
  if failed {
    cli_exit(1)
  }
  cli_exit(0)
}
