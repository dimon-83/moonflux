// SPDX-License-Identifier: Apache-2.0
// Distributed stage compilation for a linear pipeline.
//
// `pipeline stages -f spec.json --stages N` turns ONE linear PipelineSpec into
// N ordinary pipeline tasks connected by internal topics:
//
//   source -> [stage 0 transforms] -> topic T0 -> [stage 1 transforms] -> ...
//          -> T{N-2} -> [stage N-1 transforms] -> original sinks
//
// Each stage is a normal task in a task set (so `pipeline plan --set` /
// `apply --set` / cluster publish / runner placement all apply unchanged), and
// stage boundaries are explicit topic relays. Stateful transforms stay whole
// inside one stage; when the original spec declares a state topic every stage
// gets its own derived state topic, so no two processes write one state log.
//
// Data-plane shapes:
//   * local   — stage tasks share one data dir; stage 0 keeps the original
//               source, the last stage keeps the original sinks, and the
//               intermediate stages use topic sources (`from: beginning`) and
//               topic sinks in that local data dir. Any original source/sink
//               accepted by a linear pipeline is allowed.
//   * cluster — requires a topic source and topic final sinks. Stage 0 keeps
//               the original topic source; later stages use a consumer group
//               (`from` is not used; committed offsets resume after restart)
//               on the previous stage's topic. Workers must run with
//               `--cluster-data`, and generated internal/state topics must be
//               declared on the cluster.
//
// This slice deliberately refuses named extra sources (join/as-of), group
// primary sources, dead_letter, cursors, watermark policies, outbox, and graph
// specs: those need stage-aware semantics beyond a topic relay. It also does
// not split a stage across workers or add cross-stage transactions; stage
// boundaries remain at-least-once.

///|
priv struct StageTask {
  name : String
  target : String?
  start : Int32
  end : Int32
  data_topic : String
  source_text : String
  sink_text : String
  state_topic : String?
  doc : Json
}

///|
priv struct StagePlan {
  original : String
  data_plane : String
  tasks : Array[StageTask]
  generated_topics : Array[String]
  groups : Array[String]
}

///|
fn stage_spec_errors_text(errors : Array[@spec.SpecError]) -> String {
  let sb = StringBuilder::new()
  sb.write_string("spec rejected:")
  for e in errors {
    sb.write_string("\n  \{e.path}: [\{e.code}] \{e.message}")
  }
  sb.to_string()
}

///|
fn stage_dns_label_ok(s : String) -> Bool {
  if s.length() == 0 || s.length() > 63 {
    return false
  }
  for i in 0..<s.length() {
    let c = s[i]
    let ok = (c >= 97 && c <= 122) ||
      (c >= 48 && c <= 57) ||
      (c == 45 && i > 0 && i < s.length() - 1)
    if !ok {
      return false
    }
  }
  true
}

///|
fn stage_clone_map(m : Map[String, Json]) -> Map[String, Json] {
  let out : Map[String, Json] = Map([])
  for key, value in m {
    out[key] = value
  }
  out
}

///|
fn stage_contains(arr : Array[String], want : String) -> Bool {
  for item in arr {
    if item == want {
      return true
    }
  }
  false
}

///|
fn stage_topic_obj(name : String) -> Json {
  let map : Map[String, Json] = Map([])
  map["name"] = Json::string(name)
  Json::object(map)
}

///|
fn stage_topic_source(name : String, from : String) -> Json {
  let map : Map[String, Json] = Map([])
  map["type"] = Json::string("topic")
  map["name"] = Json::string(name)
  map["from"] = Json::string(from)
  Json::object(map)
}

///|
fn stage_group_source(name : String, group : String) -> Json {
  let map : Map[String, Json] = Map([])
  map["type"] = Json::string("group")
  map["name"] = Json::string(name)
  map["group"] = Json::string(group)
  Json::object(map)
}

///|
fn stage_topic_sink(name : String) -> Json {
  let map : Map[String, Json] = Map([])
  map["type"] = Json::string("topic")
  map["name"] = Json::string(name)
  Json::object(map)
}

///|
fn stage_state_obj(topic : String, scope : String?) -> Json {
  let map : Map[String, Json] = Map([])
  map["topic"] = Json::string(topic)
  match scope {
    Some(s) => map["scope"] = Json::string(s)
    None => ()
  }
  Json::object(map)
}

///|
fn stage_sink_desc(sinks : Array[@spec.SinkSpec]) -> String {
  if sinks.length() == 1 {
    match sinks[0] {
      TopicSink(name) => "topic:\{name}"
      FileSink(_) => "file"
      StdoutSink => "stdout"
      ResultProjection(_) => "result-projection"
      _ => "sink"
    }
  } else {
    "\{sinks.length()} sink(s)"
  }
}

///|
fn compile_stage_plan(
  text : String,
  spec_path : String,
  stages : Int32,
  targets : Array[String],
  data_plane : String,
) -> Result[StagePlan, String] {
  if stages < 2 {
    return Err(
      "--stages must be at least 2 (a single stage is just the task itself)",
    )
  }
  if stages > 16 {
    return Err("--stages must be at most 16")
  }
  let json = @json.parse(text[0:text.length()]) catch {
    e => return Err("read \{spec_path}: invalid json: \{e}")
  }
  let root = match json {
    Object(root) => root
    _ => return Err("read \{spec_path}: document must be a JSON object")
  }
  let meta = match root.get("metadata") {
    Some(Object(meta)) => meta
    _ => return Err("read \{spec_path}: missing metadata object")
  }
  let spec_obj = match root.get("spec") {
    Some(Object(spec)) => spec
    _ => return Err("read \{spec_path}: missing spec object")
  }
  if spec_obj.contains("graph") {
    return Err(
      "pipeline stages: graph specs are not supported; stage split is for linear pipeline specs",
    )
  }
  let spec = match @spec.parse_spec(text) {
    Ok(spec) => spec
    Err(errors) => return Err(stage_spec_errors_text(errors))
  }
  let name = spec.metadata_name
  let transforms_json : Array[Json] = match spec_obj.get("transforms") {
    Some(Array(items)) => items
    None => []
    Some(_) => return Err("read \{spec_path}: transforms must be an array")
  }
  if transforms_json.length() != spec.transforms.length() {
    return Err("read \{spec_path}: transforms changed while parsing")
  }
  let transform_count = transforms_json.length()
  if transform_count < stages {
    return Err(
      "--stages \{stages} exceeds the pipeline's \{transform_count} transform(s); every stage needs at least one transform",
    )
  }
  // This slice's refusals are deliberately by name: each would need semantics
  // beyond a plain topic relay between stages.
  if spec.sources.length() > 0 {
    return Err(
      "pipeline stages: named extra sources (join/as-of) are not supported; stage split is for linear transform chains",
    )
  }
  if spec.dead_letter is Some(_) {
    return Err(
      "pipeline stages: dead_letter is not supported (several stage processes cannot share one DLQ log safely)",
    )
  }
  if spec.cursors.length() > 0 {
    return Err(
      "pipeline stages: cursor declarations are not supported (a cursor belongs to one task, not to a stage split)",
    )
  }
  if spec.watermark_idle_ms is Some(_) ||
    spec.watermark_eof_flush ||
    spec.watermark_event_time is Some(_) {
    return Err(
      "pipeline stages: watermark idle/eof/event_time policies are not supported across stage boundaries",
    )
  }
  if spec.outbox {
    return Err(
      "pipeline stages: delivery.outbox is not supported across stage boundaries",
    )
  }
  let is_cluster = data_plane == "cluster"
  match spec.source {
    GroupSource(_, _) =>
      return Err(
        "pipeline stages: group primary sources are not supported; use a topic source with --data-plane cluster or a local source",
      )
    TopicSource(_, _) => ()
    _ =>
      if is_cluster {
        return Err(
          "--data-plane cluster requires a topic source (stage 0 must read from the cluster); use --data-plane local for a shared data dir",
        )
      }
  }
  if is_cluster {
    if targets.length() != stages {
      return Err(
        "--data-plane cluster requires --targets with one worker id per stage (targets are the static local placement; an untargeted stage would run on every worker)",
      )
    }
    for sink in spec.sinks {
      match sink {
        TopicSink(_) => ()
        _ =>
          return Err(
            "--data-plane cluster requires topic sinks for the final stage (the output must stay on the cluster)",
          )
      }
    }
  }
  // Collect user-declared topics so generated names cannot silently collide
  // with the source/sink/state topics of the original document.
  let used_topics : Array[String] = []
  match spec.source {
    TopicSource(topic, _) => used_topics.push(topic)
    _ => ()
  }
  for sink in spec.sinks {
    match sink {
      TopicSink(topic) => used_topics.push(topic)
      _ => ()
    }
  }
  match spec.state {
    Some(topic) => used_topics.push(topic)
    None => ()
  }
  let generated : Array[String] = []
  let register = fn(topic : String) -> Result[Unit, String] {
    if !@spec.valid_topic_name(topic) {
      return Err("generated stage topic '\{topic}' is not a valid topic name")
    }
    if stage_contains(used_topics, topic) || stage_contains(generated, topic) {
      return Err(
        "generated stage topic '\{topic}' collides with a source/sink/state topic; rename the pipeline or its topics",
      )
    }
    generated.push(topic)
    Ok(())
  }
  // Stage 0's data topic: the original topic source keeps its topic; a local
  // connector source uses a generated input topic (the broker log for raw
  // source records), which is distinct from stage 0's output relay topic.
  let stage0_data_topic = match spec.source {
    TopicSource(topic, _) => topic
    _ => {
      let topic = "\{name}-stage-0-in"
      match register(topic) {
        Ok(_) => ()
        Err(e) => return Err(e)
      }
      topic
    }
  }
  let out_topics : Array[String] = []
  for i in 0..<(stages - 1) {
    let topic = "\{name}-stage-\{i}-out"
    match register(topic) {
      Ok(_) => ()
      Err(e) => return Err(e)
    }
    out_topics.push(topic)
  }
  let state_topics : Array[String] = []
  match spec.state {
    Some(_) =>
      for i in 0..<stages {
        let topic = "\{name}-stage-\{i}-state"
        match register(topic) {
          Ok(_) => ()
          Err(e) => return Err(e)
        }
        state_topics.push(topic)
      }
    None => ()
  }
  let group_names : Array[String] = []
  if is_cluster {
    for i in 1..<stages {
      let group = "\{name}-stage-\{i}-group"
      if !@spec.valid_topic_name(group) || stage_contains(group_names, group) {
        return Err(
          "generated stage group '\{group}' is not valid; use a shorter pipeline name",
        )
      }
      group_names.push(group)
    }
  }
  // Deterministic contiguous split: earlier stages take the remainder.
  let base = transform_count / stages
  let rem = transform_count % stages
  let tasks : Array[StageTask] = []
  let mut start = 0
  for i in 0..<stages {
    let count = base + (if i < rem { 1 } else { 0 })
    let end = start + count
    let stage_name = "\{name}-stage-\{i}"
    if !stage_dns_label_ok(stage_name) {
      return Err(
        "stage task name '\{stage_name}' is not a valid DNS-1123 label (max 63); use a shorter pipeline name",
      )
    }
    let is_last = i == stages - 1
    let stage_spec = stage_clone_map(spec_obj)
    for
      key in [
        "source", "topic", "transforms", "sink", "sinks", "state", "sources", "cursors",
        "dead_letter", "watermark",
      ] {
      let _ = stage_spec.remove(key)
    }
    let source_json : Json = if i == 0 {
      match spec_obj.get("source") {
        Some(source) => source
        None => return Err("read \{spec_path}: source missing after parsing")
      }
    } else if is_cluster {
      stage_group_source(out_topics[i - 1], group_names[i - 1])
    } else {
      stage_topic_source(out_topics[i - 1], "beginning")
    }
    let source_text : String = if i == 0 {
      match spec.source {
        TopicSource(topic, _) => "topic:\{topic}"
        other => source_kind_text(other)
      }
    } else if is_cluster {
      "group:\{out_topics[i - 1]}@\{group_names[i - 1]}"
    } else {
      "topic:\{out_topics[i - 1]}"
    }
    let data_topic = if i == 0 {
      stage0_data_topic
    } else if is_cluster {
      out_topics[i - 1]
    } else {
      out_topics[i - 1]
    }
    let sink_json : Json? = if is_last {
      None
    } else {
      Some(stage_topic_sink(out_topics[i]))
    }
    let sink_text = if is_last {
      stage_sink_desc(spec.sinks)
    } else {
      "topic:\{out_topics[i]}"
    }
    let state_topic : String? = match spec.state {
      Some(_) => Some(state_topics[i])
      None => None
    }
    let slice : Array[Json] = []
    for j in start..<end {
      slice.push(transforms_json[j])
    }
    stage_spec["source"] = source_json
    stage_spec["topic"] = stage_topic_obj(data_topic)
    stage_spec["transforms"] = Json::array(slice)
    match sink_json {
      Some(sink) => stage_spec["sink"] = sink
      None => {
        match spec_obj.get("sink") {
          Some(sink) => stage_spec["sink"] = sink
          None => ()
        }
        match spec_obj.get("sinks") {
          Some(sinks) => stage_spec["sinks"] = sinks
          None => ()
        }
      }
    }
    match state_topic {
      Some(topic) =>
        stage_spec["state"] = stage_state_obj(topic, spec.state_scope)
      None => ()
    }
    // Keep the generated document self-consistent before it can become a task.
    let stage_root = stage_clone_map(root)
    let stage_meta = stage_clone_map(meta)
    stage_meta["name"] = Json::string(stage_name)
    stage_root["metadata"] = Json::object(stage_meta)
    stage_root["spec"] = Json::object(stage_spec)
    let doc = Json::object(stage_root)
    match @spec.parse_spec(doc.stringify()) {
      Ok(_) => ()
      Err(errors) =>
        return Err(
          "stage \{i} ('\{stage_name}') generated an invalid spec: \{stage_spec_errors_text(errors)}",
        )
    }
    let target : String? = if targets.length() > 0 {
      Some(targets[i])
    } else {
      None
    }
    tasks.push(StageTask::{
      name: stage_name,
      target,
      start,
      end,
      data_topic,
      source_text,
      sink_text,
      state_topic,
      doc,
    })
    start = end
  }
  Ok(StagePlan::{
    original: name,
    data_plane,
    tasks,
    generated_topics: generated,
    groups: group_names,
  })
}

///|
fn stage_plan_text(plan : StagePlan) -> String {
  let lines : Array[String] = []
  lines.push(
    "pipeline stages: \{plan.original} -> \{plan.tasks.length()} stage(s)",
  )
  if plan.data_plane == "cluster" {
    lines.push(
      "data plane: cluster (apply this set to each stage worker's local data dir and run workers with --cluster-data; targets are static local placement; declare generated topics on the cluster; intermediate stages use consumer groups; do not publish this set to the cluster task set — data nodes adopt published chains for read-path transforms)",
    )
  } else {
    lines.push(
      "data plane: local (apply this set to the shared data dir and run local workers; targets are static local placement; generated stage topics are local)",
    )
  }
  for i, task in plan.tasks {
    let target = match task.target {
      Some(t) => t
      None => "any"
    }
    let state = match task.state_topic {
      Some(topic) => topic
      None => "-"
    }
    lines.push(
      "stage \{i}: task=\{task.name} target=\{target} transforms=\{task.start}..\{task.end - 1} source=\{task.source_text} data_topic=\{task.data_topic} sink=\{task.sink_text} state=\{state}",
    )
  }
  let topics = if plan.generated_topics.length() == 0 {
    "none"
  } else {
    plan.generated_topics.join(", ")
  }
  lines.push("generated topics: \{topics}")
  if plan.groups.length() > 0 {
    lines.push("stage groups: \{plan.groups.join(", ")}")
  }
  lines.join("\n")
}

///|
fn stage_plan_set_json(plan : StagePlan) -> Json {
  let items : Array[Json] = []
  for task in plan.tasks {
    let item : Map[String, Json] = Map([])
    item["pipeline"] = Json::string(task.name)
    match task.target {
      Some(target) => item["target"] = Json::string(target)
      None => ()
    }
    item["spec"] = task.doc
    items.push(Json::object(item))
  }
  let root : Map[String, Json] = Map([])
  root["pipelines"] = Json::array(items)
  Json::object(root)
}

///|
/// `pipeline stages -f spec.json --stages N [--targets a,b] [--data-plane
/// local|cluster] [--format plan|set]`: compile a linear pipeline into stage
/// tasks and print either the stage plan or the task-set document to apply.
fn pipeline_stages(argv : Array[String]) -> Unit {
  let flags = parse_flags(argv)
  for
    name in [
      "data-dir", "remote", "control", "state-remote", "apply", "set", "replace",
      "plan-id", "name", "resume", "engine", "points", "drain",
    ] {
    if flags.get(name) is Some(_) {
      fail(
        "--\{name} is not accepted by pipeline stages: it only compiles a stage task set; apply it with pipeline apply --set",
      )
    }
  }
  let spec_path = flags.require("file")
  let stages_text = flags.require("stages")
  let stages = match
    (Ok(@string.parse_int(stages_text)) catch { e => Err(e) }) {
    Ok(n) => n
    Err(_) => fail("--stages expects an integer, got '\{stages_text}'")
  }
  let data_plane = match flags.get("data-plane") {
    None => "local"
    Some("local") => "local"
    Some("cluster") => "cluster"
    Some(other) =>
      fail("--data-plane must be local or cluster (got '\{other}')")
  }
  let format = match flags.get("format") {
    None => "plan"
    Some("plan") => "plan"
    Some("set") => "set"
    Some(other) => fail("--format must be plan or set (got '\{other}')")
  }
  let targets : Array[String] = match flags.get("targets") {
    None => []
    Some(text) => {
      let out : Array[String] = []
      for raw in text.split(",") {
        let target = raw.trim().to_owned()
        if target.length() == 0 {
          fail("--targets contains an empty worker id")
        }
        out.push(target)
      }
      out
    }
  }
  if targets.length() > 0 && targets.length() != stages {
    fail(
      "--targets has \{targets.length()} worker id(s), but --stages is \{stages}: pass exactly one target per stage (or no --targets)",
    )
  }
  let text = match @fs.read_file(spec_path) {
    Ok(bytes) => @utf8.decode_lossy(bytes[0:bytes.length()])
    Err(e) => fail("read \{spec_path}: \{e}")
  }
  let plan = match
    compile_stage_plan(text, spec_path, stages, targets, data_plane) {
    Ok(plan) => plan
    Err(e) => fail(e)
  }
  match format {
    "set" => println(stage_plan_set_json(plan).stringify(indent=2))
    "plan" => println(stage_plan_text(plan))
    _ => ()
  }
}
