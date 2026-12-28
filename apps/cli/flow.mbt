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
priv struct BuiltFlow {
  compute_json : String
  dispatches : Array[(String, String)]
  operators : Array[Json]
}

///|
fn flow_dispatch_name(flow_id : String, index : Int32) -> String {
  "\{flow_id}-d\{index}"
}

///|
fn flow_build(flow : @flow.CompiledFlow, expand_headers : Bool) -> BuiltFlow {
  let transforms : Array[Json] = []
  let operators : Array[Json] = []
  // FlowSpec-level mbel-record/join transforms run before the compiled rule
  // operators, in document order (same objects PipelineSpec parses).
  for t in flow.pre_transforms {
    transforms.push(t)
  }
  for t in flow.transforms {
    let spec = "\{t.operator_id}@\{t.version}"
    let entry = match operator_catalog_find(spec) {
      Ok(entry) => entry
      Err(e) => fail("flow: \{e}")
    }
    let path = match operator_wasm_path(entry) {
      Ok(path) => path
      Err(e) => fail("flow: \{e}")
    }
    let tm : Map[String, Json] = {}
    tm["type"] = Json::string("wasm")
    tm["module"] = Json::string(path)
    tm["config"] = t.config
    transforms.push(Json::object(tm))
    let om : Map[String, Json] = {}
    om["id"] = Json::string(t.operator_id)
    om["version"] = Json::string(t.version)
    om["module"] = Json::string(path)
    operators.push(Json::object(om))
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
  let sink : Map[String, Json] = {}
  sink["type"] = Json::string("topic")
  sink["name"] = Json::string(flow.result_topic)
  spec["sink"] = Json::object(sink)
  let state : Map[String, Json] = {}
  state["topic"] = Json::string(flow.state_topic)
  spec["state"] = Json::object(state)
  let meta : Map[String, Json] = {}
  meta["name"] = Json::string(flow.id)
  let doc : Map[String, Json] = {}
  doc["apiVersion"] = Json::string("moonflux.io/v1alpha1")
  doc["kind"] = Json::string("Pipeline")
  doc["metadata"] = Json::object(meta)
  doc["spec"] = Json::object(spec)
  let compute_json = Json::object(doc).stringify()
  // ---- one dispatch task per webhook subscription ----
  let dispatches : Array[(String, String)] = []
  for i, sub in flow.subscriptions {
    let name = flow_dispatch_name(flow.id, i)
    let dspec : Map[String, Json] = {}
    let dsource : Map[String, Json] = {}
    dsource["type"] = Json::string("topic")
    dsource["name"] = Json::string(flow.result_topic)
    dsource["from"] = Json::string("beginning")
    dspec["source"] = Json::object(dsource)
    let dtopic : Map[String, Json] = {}
    dtopic["name"] = Json::string(flow.result_topic)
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
        for name, value in headers {
          match value {
            String(text) =>
              if expand_headers {
                match expand_env(text, "flow subscription header \{name}") {
                  Ok(expanded) =>
                    expanded_headers[name] = Json::string(expanded)
                  Err(e) => fail("flow: \{e}")
                }
              } else {
                expanded_headers[name] = Json::string(text)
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
  BuiltFlow::{ compute_json, dispatches, operators, }
}

///|
fn flow_plan(argv : Array[String]) -> Unit {
  let flags = parse_flags(argv)
  let path = flags.require("file")
  let flow = flow_read_compiled(path)
  let built = flow_build(flow, false)
  println("flow        \{flow.id} (\{flow.title})  mode=stream")
  println("source      \{flow.source.stringify()} -> topic \{flow.data_topic}")
  match flow.extra_sources {
    Object(m) =>
      for name, connector in m {
        println("extra       \{name}: \{connector.stringify()}")
      }
    _ => ()
  }
  for t in flow.pre_transforms {
    println("pre         \{t.stringify()}")
  }
  for op in built.operators {
    println("transform   \{operator_catalog_string(op, "id")}")
  }
  // Resolve again for module paths in the human-readable plan.
  for t in flow.transforms {
    let entry = match operator_catalog_find("\{t.operator_id}@\{t.version}") {
      Ok(entry) => entry
      Err(e) => fail("flow: \{e}")
    }
    let module = match operator_wasm_path(entry) {
      Ok(module) => module
      Err(e) => fail("flow: \{e}")
    }
    println(
      "            \{t.operator_id}@\{t.version} -> \{module}\n              config=\{t.config.stringify()}",
    )
  }
  println("state       \{flow.state_topic} (compacted keyed state)")
  println(
    "result      \{flow.result_key} -> topic \{flow.result_topic} (append-only result log)",
  )
  for i, sub in flow.subscriptions {
    println(
      "dispatch    \{flow_dispatch_name(flow.id, i)} -> webhook \{sub.url}",
    )
  }
  if flow.subscriptions.length() == 0 {
    println("dispatch    (none)")
  }
  let _ = built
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
  let json = @json.parse(text) catch {
    e => fail("flow: generated pipeline '\{name}' is not JSON: \{e}")
  }
  prepare_task(store, data_dir, name, spec, json, now)
}

///|
fn flow_apply(argv : Array[String]) -> Unit {
  let flags = parse_flags(argv)
  let path = flags.require("file")
  let flags_data_dir = flags.get("data-dir") |> unwrap_or(".moonflux-data")
  let flow = flow_read_compiled(path)
  let built = flow_build(flow, true)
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
  let new_names : Array[String] = [flow.id]
  for d in built.dispatches {
    new_names.push(d.0)
  }
  let removed : Array[String] = [flow.id]
  for name in old_dispatches {
    removed.push(name)
  }
  let merged : Array[TaskDoc] = []
  for t in existing.tasks {
    if removed.contains(t.name) || new_names.contains(t.name) {
      continue
    }
    merged.push(t)
  }
  merged.push(
    flow_task_from_json(store, flags_data_dir, flow.id, built.compute_json, now),
  )
  for d in built.dispatches {
    merged.push(flow_task_from_json(store, flags_data_dir, d.0, d.1, now))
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
  let record : Map[String, Json] = {}
  record["version"] = Json::number(1.0)
  record["id"] = Json::string(flow.id)
  record["title"] = Json::string(flow.title)
  record["revision"] = Json::number(revision.to_double())
  record["compute"] = Json::string(flow.id)
  record["dispatches"] = Json::array(dispatch_jsons)
  record["data_topic"] = Json::string(flow.data_topic)
  record["state_topic"] = Json::string(flow.state_topic)
  record["result_topic"] = Json::string(flow.result_topic)
  record["operators"] = Json::array(built.operators)
  flow_record_write(flags_data_dir, Json::object(record))
  println(
    "applied flow \{flow.id} revision \{revision}: compute task \{flow.id}, \{built.dispatches.length()} dispatch task(s), \{merged.length()} task(s) in the set -> \{topology_path(flags_data_dir)}",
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
) -> Int32 {
  let parts : Array[String] = [
    "pipeline", "run", "--name", name, "--data-dir", data_dir,
  ]
  if resume {
    parts.push("--resume")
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
  cli_install_term_handler()
  let pids : Array[Int32] = []
  let live : Array[Bool] = []
  pids.push(flow_spawn_task(cli, name, data_dir, false, log_dir))
  live.push(true)
  for d in dispatches {
    pids.push(flow_spawn_task(cli, d, data_dir, true, log_dir))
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
