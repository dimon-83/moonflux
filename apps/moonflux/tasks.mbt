// SPDX-License-Identifier: Apache-2.0
// The task SET: what used to be "the applied pipeline" is now a collection.
//
// P37 (README decision 79): one node used to hold exactly one applied
// pipeline ({pipeline, spec} in topology.json), which is why "manage tasks"
// could not exist. The document is a set now, with ONE document-level
// revision — a node adopts the whole set or none of it (P11's discipline,
// unchanged: a half-adopted set would mean one node running yesterday's task
// list and another running today's).
//
// Two shapes are read, one is written:
//
//   v2  { "schema": 2, "cluster_revision": N?,
//         "pipelines": [ {pipeline, applied_at, functions[], spec}, ... ] }
//   v1  { "pipeline": name, "applied_at": ..., "functions": [...], "spec": {...},
//         "cluster_revision": N? }                       <- migrated in memory
//
// A v1 document is a one-task set. Migration happens on READ and is never
// written back implicitly: a node that has not been asked to change anything
// should not rewrite its own state file (and a mixed-version cluster keeps
// working: an old reader sees a set document it cannot parse as a spec,
// refuses it, and keeps running what it has — noisy, never silent).
//
// The per-task JSON object is preserved VERBATIM across rewrites: upserting
// task A must not restamp task B's applied_at or drop a field this version
// does not know about.

///|
/// One task as stored: its name, its parsed spec (the thing callers need),
/// and the stored JSON object it came from (so a rewrite can preserve the
/// siblings byte-for-byte in meaning).
struct TaskDoc {
  name : String
  spec : @spec.PipelineSpec
  /// B4: a stored graph task's IR. The raw spec document (with `spec.graph`)
  /// remains in `json`; `spec` is the parsed base (transforms/sinks in graph
  /// declaration order). Legacy tasks have None.
  graph : @pipeline.Graph?
  json : Json
  /// Restart policy for this task (never|on-failure|always). Lives in the task
  /// set document — the deployment concern — not in the PipelineSpec, which is
  /// the dataflow. The runner reads it; `--restart` overrides it per run.
  restart : String
  /// Which node should run this task, or None for "any". The scheduling half of
  /// the deployment concern (restart is the other half): the runner with
  /// `--worker <id>` runs the tasks whose target is that id (or absent/"any").
  target : String?
  /// Whether the task should run. `task stop` flips it false and the runner
  /// stops the child; `task start` flips it true and the runner picks it up.
  /// Default true — a task in the document is desired-running until said
  /// otherwise.
  enabled : Bool
  /// Optional 5-field UTC cron expression (the task document's `schedule`).
  /// A scheduled task is a BOUNDED batch: the runner starts it only on a
  /// matching minute, handles overlapping ticks per `overlap`, does not catch
  /// up missed minutes, and never applies `restart` to it. None = a normal
  /// resident task, unchanged.
  schedule : String?
  /// Per-run wall-clock timeout in ms for a scheduled run. None = the runner's
  /// default (24h); Some(0) = explicitly no timeout; positive = override.
  timeout_ms : Int64?
  /// What to do when a matching minute arrives while a run is still active:
  /// "skip" (default, coalescing), "queue" (one pending run after the active
  /// one exits) or "parallel" (start another run up to `max_concurrent`).
  overlap : String?
  /// Maximum simultaneously running children for overlap="parallel".
  /// Default 2 when overlap is parallel; must be >= 1.
  max_concurrent : Int64?
}

///|
/// The task set, sorted by name for determinism (a list that reorders itself
/// between runs is a list nobody can diff).
struct TaskSet {
  tasks : Array[TaskDoc]
  /// The control plane's revision this set was adopted from, if any.
  revision : Int64?
}

///|
const TASK_SET_SCHEMA : Int32 = 2

///|
/// The restart policy a stored task document declares, or the default. Reading
/// is lenient here because the set-document path (task_docs_from_pipelines)
/// validates before storing; the runner validates again at spawn time.
fn restart_of(json : Json) -> String {
  match json.value("restart") {
    Some(String(s)) => s
    _ => "on-failure"
  }
}

///|
/// The node a stored task document is pinned to, or None for "any".
fn target_of(json : Json) -> String? {
  match json.value("target") {
    Some(String(s)) => Some(s)
    _ => None
  }
}

///|
/// The task's cron schedule expression, when it declares one. Lenient read;
/// the write paths validate with `validate_schedule_field` first.
fn schedule_of(json : Json) -> String? {
  match json.value("schedule") {
    Some(String(s)) => Some(s)
    _ => None
  }
}

///|
fn timeout_ms_of(json : Json) -> Int64? {
  match json.value("timeout_ms") {
    Some(Number(n)) => {
      let v = n.to_int64()
      if n >= 0.0 && v.to_double() == n {
        Some(v)
      } else {
        None
      }
    }
    _ => None
  }
}

///|
fn overlap_of(json : Json) -> String? {
  match json.value("overlap") {
    Some(String(s)) => Some(s)
    _ => None
  }
}

///|
fn max_concurrent_of(json : Json) -> Int64? {
  match json.value("max_concurrent") {
    Some(Number(n)) => {
      let v = n.to_int64()
      if n >= 1.0 && v.to_double() == n {
        Some(v)
      } else {
        None
      }
    }
    _ => None
  }
}

///|
/// Validates the optional scheduling knobs that sit next to `schedule` in the
/// task document: timeout_ms, overlap, max_concurrent. Unknown/ill-typed
/// values are refused by name at apply time; knobs without a schedule are
/// refused instead of silently ignored.
fn parse_schedule_knobs(
  json : Json,
  schedule : String?,
) -> Result[(Int64?, String?, Int64?), String] {
  let timeout_ms = match json.value("timeout_ms") {
    None => None
    Some(Number(n)) => {
      let v = n.to_int64()
      if n < 0.0 || v.to_double() != n {
        return Err(
          "timeout_ms must be a non-negative integer (0 disables the timeout)",
        )
      }
      Some(v)
    }
    Some(_) => return Err("timeout_ms must be a non-negative integer")
  }
  let overlap = match json.value("overlap") {
    None => None
    Some(String(s)) =>
      if s == "skip" || s == "queue" || s == "parallel" {
        Some(s)
      } else {
        return Err("overlap must be skip|queue|parallel (got \"\{s}\")")
      }
    Some(_) => return Err("overlap must be a string: skip|queue|parallel")
  }
  let max_concurrent = match json.value("max_concurrent") {
    None => None
    Some(Number(n)) => {
      let v = n.to_int64()
      if n < 1.0 || v.to_double() != n {
        return Err("max_concurrent must be a positive integer")
      }
      Some(v)
    }
    Some(_) => return Err("max_concurrent must be a positive integer")
  }
  if schedule is None &&
    (timeout_ms is Some(_) || overlap is Some(_) || max_concurrent is Some(_)) {
    return Err("timeout_ms/overlap/max_concurrent require schedule")
  }
  if max_concurrent is Some(_) && overlap != Some("parallel") {
    return Err("max_concurrent requires overlap=\"parallel\"")
  }
  Ok((timeout_ms, overlap, max_concurrent))
}

///|
/// Whether a stored task document says the task should run. Absent = true.
fn enabled_of(json : Json) -> Bool {
  match json.value("enabled") {
    Some(v) => v == Json::boolean(true)
    _ => true
  }
}

///|
/// Strict `priority` field: absent = 0, an integer 0..100. Higher values are
/// scheduled first when capacity or a tenant quota must choose between tasks.
fn priority_field_of(
  item : Json,
  name : String,
  label : String,
) -> Result[Int32, String] {
  match item.value("priority") {
    None => Ok(0)
    Some(Number(n)) => {
      let value = n.to_int()
      if value.to_double() != n || value < 0 || value > 100 {
        Err("corrupt \{label}: task \{name} priority must be an integer 0..100")
      } else {
        Ok(value)
      }
    }
    Some(_) => Err("corrupt \{label}: task \{name} priority must be a number")
  }
}

///|
/// Lenient read of a task's priority (0 when absent or malformed; the write
/// paths above validate it strictly).
fn task_priority(task : TaskDoc) -> Int32 {
  match task.json.value("priority") {
    Some(Number(n)) => n.to_int()
    _ => 0
  }
}

///|
fn priority_of_json(json : Json) -> Int32 {
  match json.value("priority") {
    Some(Number(n)) => n.to_int()
    _ => 0
  }
}

///|
/// Parses one task's stored spec document, accepting either the legacy
/// linear shape or a B4 `spec.graph` document. The task set stores the raw
/// document in `json`; this helper is the single reader for both.
fn parse_task_spec(
  spec_json : Json,
) -> Result[(@spec.PipelineSpec, @pipeline.Graph?), String] {
  let text = spec_json.stringify()
  let is_graph = match spec_json {
    Object(obj) =>
      match obj.get("spec") {
        Some(Object(body)) => body.contains("graph")
        _ => obj.contains("graph")
      }
    _ => false
  }
  if is_graph {
    match @pipeline.parse_graph_document(text) {
      Ok(document) => Ok((document.pipeline, Some(document.graph)))
      Err(errors) => {
        let sb = StringBuilder::new()
        sb.write_string("graph spec error(s): ")
        for e in errors {
          sb.write_string("\{e.path}: [\{e.code}] \{e.message}; ")
        }
        Err(sb.to_string())
      }
    }
  } else {
    match @spec.parse_spec(text) {
      Ok(spec) => Ok((spec, None))
      Err(errors) => {
        let sb = StringBuilder::new()
        sb.write_string("spec error(s): ")
        for e in errors {
          sb.write_string("\{e.code} at \{e.path}; ")
        }
        Err(sb.to_string())
      }
    }
  }
}

///|
/// Parses a task-set document. Shared by the file loader and by
/// `pipeline list --remote` (the control plane serves the same document), so
/// both read a set the same way.
fn parse_task_set_text(
  text : String,
  label : String,
) -> Result[TaskSet, String] {
  let doc = @json.parse(text[0:text.length()]) catch {
    e => return Err("corrupt \{label}: \{e}")
  }
  let revision = match doc.value("cluster_revision") {
    Some(Number(n)) => Some(n.to_int64())
    _ => None
  }
  // v2 when the document names its pipelines; v1 otherwise (one task)
  let items : Array[Json] = match doc.value("pipelines") {
    Some(Array(items)) => items
    _ =>
      match doc.value("spec") {
        Some(_) => [doc]
        None =>
          return Err("corrupt \{label}: neither \"pipelines\" nor \"spec\"")
      }
  }
  let tasks : Array[TaskDoc] = []
  for item in items {
    let name = match item.value("pipeline") {
      Some(String(name)) => name
      _ => return Err("corrupt \{label}: a task without a pipeline name")
    }
    let spec_json = match item.value("spec") {
      Some(spec_json) => spec_json
      _ => return Err("corrupt \{label}: task \{name} has no spec")
    }
    let (spec, graph) = match parse_task_spec(spec_json) {
      Ok(parsed) => parsed
      Err(e) =>
        return Err(
          "corrupt \{label}: stored spec for \{name} no longer valid: \{e}",
        )
    }
    let _ = match priority_field_of(item, name, label) {
      Ok(_) => ()
      Err(e) => return Err(e)
    }
    let schedule = match validate_schedule_field(item.value("schedule")) {
      Ok(s) => s
      Err(e) => return Err("corrupt \{label}: task \{name}: \{e}")
    }
    let (timeout_ms, overlap, max_concurrent) = match
      parse_schedule_knobs(item, schedule) {
      Ok(v) => v
      Err(e) => return Err("corrupt \{label}: task \{name}: \{e}")
    }
    tasks.push(TaskDoc::{
      name,
      spec,
      graph,
      json: item,
      restart: restart_of(item),
      target: target_of(item),
      enabled: enabled_of(item),
      schedule,
      timeout_ms,
      overlap,
      max_concurrent,
    })
  }
  Ok(TaskSet::{ tasks: sort_tasks(tasks), revision, })
}

///|
/// Reads the task set from a data dir. Missing file = an empty set (never
/// applied).
fn try_load_task_set(data_dir : String) -> Result[TaskSet, String] {
  let path = topology_path(data_dir)
  match @fs.exists(path) {
    Ok(true) => ()
    Ok(false) => return Ok(TaskSet::{ tasks: [], revision: None, })
    Err(e) => return Err("stat \{path}: \{e}")
  }
  let bytes = match @fs.read_file(path) {
    Ok(bytes) => bytes
    Err(e) => return Err("read \{path}: \{e}")
  }
  parse_task_set_text(@utf8.decode_lossy(bytes[0:bytes.length()]), path)
}

///|
/// The task set, or a fatal error. Host code fails loudly on corrupt state
/// (a broker that cannot read its own task list must not pretend it has
/// none).
fn load_task_set(data_dir : String) -> TaskSet {
  match try_load_task_set(data_dir) {
    Ok(set) => set
    Err(e) => fail(e)
  }
}

///|
/// The task whose spec declares `topic` as its state topic, or None.
/// State-topic partition growth is not an in-place operation: changing P
/// rehashes keys while old rows remain in their old partitions.
fn state_topic_owner(tasks : Array[TaskDoc], topic : String) -> String? {
  for task in tasks {
    match task.spec.state {
      Some(state_topic) => if state_topic == topic { return Some(task.name) }
      None => ()
    }
  }
  None
}

///|
/// One refusal text for both hosts (SC and standalone serve). The guard must
/// tell the operator what to do instead, not only say "no": stop writers,
/// migrate offline to a new state topic, then point spec.state.topic at it.
fn state_topic_growth_refusal(topic : String, task : String) -> String {
  "cannot alter partitions of state topic '\{topic}' used by task '\{task}': existing keys would be rehashed while old rows stay in the old partitions; stop writers and migrate offline to a new state topic (cluster: state migrate --from-topic \{topic} --to-topic <new-topic> --remote <SC>), then point spec.state.topic at it"
}

///|
/// State-topic lookup for a standalone serve data dir. A corrupt task set
/// fails the guard closed instead of pretending the topic is ordinary.
fn state_topic_owner_in_dir(
  data_dir : String,
  topic : String,
) -> Result[String?, String] {
  match try_load_task_set(data_dir) {
    Ok(set) => Ok(state_topic_owner(set.tasks, topic))
    Err(e) => Err(e)
  }
}

///|
/// State-topic lookup for the control plane's cluster task-set document.
/// An empty document means no tasks; a corrupt document fails closed.
fn state_topic_owner_in_set_text(
  document : String,
  label : String,
  topic : String,
) -> Result[String?, String] {
  if document.length() == 0 {
    return Ok(None)
  }
  match parse_task_set_text(document, label) {
    Ok(set) => Ok(state_topic_owner(set.tasks, topic))
    Err(e) => Err(e)
  }
}

///|
/// Name order, so every reader of this list sees the same order.
fn sort_tasks(tasks : Array[TaskDoc]) -> Array[TaskDoc] {
  let sorted = tasks.copy()
  // insertion sort: task sets are small (one entry per pipeline a cluster
  // runs), and this keeps the ordering rule visible
  for i = 1; i < sorted.length(); i = i + 1 {
    let mut j = i
    while j > 0 && sorted[j - 1].name > sorted[j].name {
      let tmp = sorted[j - 1]
      sorted[j - 1] = sorted[j]
      sorted[j] = tmp
      j = j - 1
    }
  }
  sorted
}

///|
/// The tasks' names, in order.
fn task_names(set : TaskSet) -> Array[String] {
  let out : Array[String] = []
  for task in set.tasks {
    out.push(task.name)
  }
  out
}

///|
/// Finds a task by name.
fn TaskSet::find(self : TaskSet, name : String) -> TaskDoc? {
  for task in self.tasks {
    if task.name == name {
      return Some(task)
    }
  }
  None
}

///|
/// The per-task JSON object as it is stored. Callers pass what apply knows
/// (the raw spec document, the function-set revisions it resolved, when it
/// applied); the shape is in one place so v1/v2 cannot drift.
fn task_json(
  name : String,
  spec_json : Json,
  function_sets : Array[(String, Int64)],
  applied_at : Int64,
  restart : String,
  target : String?,
  enabled : Bool,
  schedule : String?,
  timeout_ms : Int64?,
  overlap : String?,
  max_concurrent : Int64?,
  priority : Int32,
) -> Json {
  let doc : Map[String, Json] = {}
  doc["pipeline"] = Json::string(name)
  doc["applied_at"] = Json::number(applied_at.to_double())
  doc["restart"] = Json::string(restart)
  doc["enabled"] = Json::boolean(enabled)
  if priority > 0 {
    doc["priority"] = Json::number(priority.to_double())
  }
  match target {
    Some(t) => doc["target"] = Json::string(t)
    None => ()
  }
  match schedule {
    Some(s) => doc["schedule"] = Json::string(s)
    None => ()
  }
  match timeout_ms {
    Some(v) => doc["timeout_ms"] = Json::number(v.to_double())
    None => ()
  }
  match overlap {
    Some(v) => doc["overlap"] = Json::string(v)
    None => ()
  }
  match max_concurrent {
    Some(v) => doc["max_concurrent"] = Json::number(v.to_double())
    None => ()
  }
  let set_items : Array[Json] = []
  for pair in function_sets {
    let (set_name, revision) = pair
    let item : Map[String, Json] = {}
    item["name"] = Json::string(set_name)
    item["revision"] = Json::number(revision.to_double())
    set_items.push(Json::object(item))
  }
  doc["functions"] = Json::array(set_items)
  doc["spec"] = spec_json
  Json::object(doc)
}

///|
/// Rebuilds a stored task object with `enabled` flipped, preserving the spec,
/// applied_at, functions, restart and target that task_json wrote. The stdlib
/// Json has no in-place field mutation, so "toggle one field" is "rebuild the
/// object from what it already says" — and task_json is the single place that
/// knows the stored shape.
fn task_json_with_enabled(
  task : TaskDoc,
  enabled : Bool,
) -> Result[Json, String] {
  let spec = match task.json.value("spec") {
    Some(spec) => spec
    None => return Err("no spec stored for \{task.name}")
  }
  let applied_at = match task.json.value("applied_at") {
    Some(Number(n)) => n.to_int64()
    _ => 0L
  }
  let functions : Array[(String, Int64)] = match task.json.value("functions") {
    Some(Array(items)) => {
      let fs : Array[(String, Int64)] = []
      for item in items {
        match (item.value("name"), item.value("revision")) {
          (Some(String(nm)), Some(Number(rev))) => fs.push((nm, rev.to_int64()))
          _ => ()
        }
      }
      fs
    }
    _ => []
  }
  Ok(
    task_json(
      task.name,
      spec,
      functions,
      applied_at,
      task.restart,
      task.target,
      enabled,
      task.schedule,
      task.timeout_ms,
      task.overlap,
      task.max_concurrent,
      task_priority(task),
    ),
  )
}

///|
/// `task start` / `task stop`: flip a task's `enabled` bit. Two 口径, one
/// verb: `--remote <sc>` flips the CLUSTER's document (the write half of the
/// scheduling loop — the reconciliation stops or starts the child; P37-5b),
/// `--data-dir` flips the LOCAL document the runner reconciles against
/// (decision 98, unchanged). The two are mutually exclusive by name —
/// "which truth am I writing" is not a question to guess at.
fn task_set_enabled(argv : Array[String], enabled : Bool) -> Unit {
  let flags = parse_flags(argv)
  let name = flags.require("name")
  match flags.get("remote") {
    Some(addr) => {
      if flags.get("data-dir") is Some(_) {
        fail(
          "--remote and --data-dir are mutually exclusive: one flips the cluster's task set, the other a data dir's",
        )
      }
      let payload = @client.encode_task_enabled(name, enabled)
      let reply = match
        control_call_secure(
          addr,
          @client.CMD_TASK_ENABLED,
          payload,
          peer_link(flags),
        ) {
        Ok(reply) => reply
        Err(e) => fail("task \{name}: \{e}")
      }
      match @client.decode_cluster_pipeline(reply) {
        Ok(pipeline) =>
          println(
            "task \{name}: enabled=\{enabled} (cluster task set revision \{pipeline.revision})",
          )
        Err(e) => fail("task \{name}: unreadable reply: \{e}")
      }
      cli_exit(0)
    }
    None => ()
  }
  let data_dir = flags.get("data-dir") |> unwrap_or(".moonflux-data")
  let set = load_task_set(data_dir)
  let out : Array[Json] = []
  let mut found = false
  for task in set.tasks {
    if task.name == name {
      found = true
      match task_json_with_enabled(task, enabled) {
        Ok(json) => out.push(json)
        Err(e) => fail("task \{name}: \{e}")
      }
    } else {
      out.push(task.json)
    }
  }
  if !found {
    fail("no task named \{name} under \{data_dir}")
  }
  match write_task_set(data_dir, out, set.revision) {
    Ok(_) => println("task \{name}: enabled=\{enabled}")
    Err(e) => fail("task \{name}: \{e}")
  }
}

///|
/// Writes the task set, atomically and always as v2. The caller owns
/// validation (see `validate_tasks`): this function is about the file, not
/// about whether the set makes sense.
fn write_task_set(
  data_dir : String,
  tasks : Array[Json],
  revision : Int64?,
) -> Result[Unit, String] {
  let root : Map[String, Json] = {}
  root["schema"] = Json::number(TASK_SET_SCHEMA.to_double())
  match revision {
    Some(revision) =>
      root["cluster_revision"] = Json::number(revision.to_double())
    None => ()
  }
  root["pipelines"] = Json::array(tasks)
  let text = Json::object(root).stringify(indent=2)
  match @fs.mkdirs(data_dir) {
    Ok(_) => ()
    Err(e) => return Err("mkdir \{data_dir}: \{e}")
  }
  let path = topology_path(data_dir)
  let tmp = "\{path}.tmp"
  match @fs.write_file(tmp, @utf8.encode(text[0:text.length()])) {
    Ok(_) => ()
    Err(e) => return Err("write \{tmp}: \{e}")
  }
  match @fs.rename(tmp, path) {
    Ok(_) => Ok(())
    Err(e) => Err("rename \{tmp} -> \{path}: \{e}")
  }
}

///|
/// The two rules a task set must satisfy before it is stored:
///
///  1. names are unique (a name is how a task is addressed: apply, delete,
///     run --name);
///  2. **transform-bearing data topics are unique** — the read path picks the
///     transform chain BY TOPIC (`RuleState::chain_for_topic`), so two tasks
///     with transforms claiming one topic is not a preference, it is an
///     ambiguity. Refused by name, naming both tasks. A task with no
///     transforms contributes an empty chain for its topic; several such
///     readers may share a topic (e.g. a webhook dispatch and a Result Bus
///     projector both reading one result log) because the read path's answer
///     is the same empty chain either way.
///
/// Transform compilation stays a publish-time check (AGENTS §8) and is done
/// by the caller, which has the metadata store.
fn validate_tasks(
  tasks : Array[TaskDoc],
  data_dir : String,
) -> Result[Unit, String] {
  let seen : Map[String, String] = {}
  for task in tasks {
    match seen.get(task.name) {
      Some(_) =>
        return Err("two tasks are named \{task.name}; a name must be unique")
      None => seen[task.name] = task.name
    }
  }
  // topic -> first task that claimed it, and whether any claimant carries
  // transforms (the fact the read path's chain selection depends on)
  let topics : Map[String, (String, Bool)] = {}
  for task in tasks {
    let topic = task.spec.topic.name
    let has_transforms = task.spec.transforms.length() > 0
    if topic.length() == 0 {
      // the degenerate self-hosting case (P7): a pipeline with no
      // declaration at all. Two of them would both want (topic 0 of "")
      // — refuse rather than guess.
      match topics.get("") {
        Some((other, other_has)) =>
          if has_transforms || other_has {
            return Err(
              "tasks \{other} and \{task.name} both declare no topic; the read path could not tell them apart",
            )
          }
        None => topics[""] = (task.name, has_transforms)
      }
      continue
    }
    match topics.get(topic) {
      Some((other, other_has)) =>
        if has_transforms || other_has {
          return Err(
            "tasks \{other} and \{task.name} both declare topic \{topic}; the read path picks the chain by topic, so a topic with transforms belongs to exactly one task",
          )
        }
      None => topics[topic] = (task.name, has_transforms)
    }
  }
  let _ = data_dir
  Ok(())
}

///|
/// The task set as it should be listed: one line per task, tab separated
/// (the shape `topic list` uses, so `cut -f1` works in a gate).
fn task_list_lines(set : TaskSet) -> Array[String] {
  let out : Array[String] = []
  for task in set.tasks {
    let applied_at = match task.json.value("applied_at") {
      Some(Number(n)) => n.to_int64().to_string()
      _ => "-"
    }
    let functions = match task.json.value("functions") {
      Some(Array(items)) => {
        let parts : Array[String] = []
        for item in items {
          let name = match item.value("name") {
            Some(String(name)) => name
            _ => "?"
          }
          let revision = match item.value("revision") {
            Some(Number(n)) => n.to_int64().to_string()
            _ => "?"
          }
          parts.push("\{name}@\{revision}")
        }
        if parts.length() == 0 {
          "-"
        } else {
          parts.join(",")
        }
      }
      _ => "-"
    }
    let target = match task.target {
      Some(t) => t
      None => "any"
    }
    out.push(
      "\{task.name}\ttopic=\{task.spec.topic.name}\ttransforms=\{task.spec.transforms.length()}\tfunctions=\{functions}\ttarget=\{target}\tapplied_at=\{applied_at}",
    )
  }
  out
}

///|
/// How many tasks a data dir holds right now. Used by the compat readers
/// (`applied_topic`, the health check) that only need to know whether the
/// node is cluster-managed or locally applied at all.
fn task_count(data_dir : String) -> Int32 {
  match try_load_task_set(data_dir) {
    Ok(set) => set.tasks.length()
    Err(_) => 0
  }
}

///|
/// Parses a SET document's `pipelines` array into task documents. Each element
/// is either a stored task object (`{pipeline, spec, ...}`) or a bare spec
/// document; both are accepted because that is what makes a catalog
/// round-trip, and because the control plane and the CLI must not disagree
/// about what a set document is.
///
/// `write_task_set` is the inverse for the CLI's `--set`; the control plane
/// uses this to accept one.
fn task_docs_from_pipelines(
  items : Array[Json],
) -> Result[Array[TaskDoc], String] {
  let out : Array[TaskDoc] = []
  for item in items {
    // Two shapes, and the difference is exactly where the document lives:
    //   a stored task object: {pipeline, spec: <whole document>, ...}
    //   a bare spec document: {apiVersion, kind, metadata, spec: <body>}
    // Reading `item["spec"]` for both would hand the parser the BODY of a bare
    // spec (its source/topic/transforms live one level up), which the parser
    // refuses — measured, and the reason this comment exists.
    let (name, spec_json, spec, graph) = match item.value("pipeline") {
      Some(String(name)) =>
        match item.value("spec") {
          Some(spec_json) =>
            match parse_task_spec(spec_json) {
              Ok((spec, graph)) => (name, spec_json, spec, graph)
              Err(e) =>
                return Err("the spec for task \{name} did not parse: \{e}")
            }
          None => return Err("task \{name} has no spec")
        }
      _ =>
        match parse_task_spec(item) {
          Ok((spec, graph)) => (spec.metadata_name, item, spec, graph)
          Err(e) => return Err("a spec in the set did not parse: \{e}")
        }
    }
    // Always store the canonical task object: a bare spec element becomes
    // {pipeline, applied_at, functions, spec}. Leaving it bare would make the
    // stored document depend on how it arrived, and a later reader that wants
    // applied_at/functions would find neither.
    let priority = match priority_field_of(item, name, "task set") {
      Ok(p) => p
      Err(e) => return Err(e)
    }
    let restart = restart_of(item)
    let target = target_of(item)
    let enabled = enabled_of(item)
    let schedule = match validate_schedule_field(item.value("schedule")) {
      Ok(s) => s
      Err(e) => return Err("task \{name}: \{e}")
    }
    let (timeout_ms, overlap, max_concurrent) = match
      parse_schedule_knobs(item, schedule) {
      Ok(v) => v
      Err(e) => return Err("task \{name}: \{e}")
    }
    match validate_schedule_source(name, spec, schedule) {
      Ok(_) => ()
      Err(e) => return Err("task \{name}: \{e}")
    }
    out.push(TaskDoc::{
      name,
      spec,
      graph,
      json: task_json(
        name,
        spec_json,
        [],
        @env.now().reinterpret_as_int64(),
        restart,
        target,
        enabled,
        schedule,
        timeout_ms,
        overlap,
        max_concurrent,
        priority,
      ),
      restart,
      target,
      enabled,
      schedule,
      timeout_ms,
      overlap,
      max_concurrent,
    })
  }
  Ok(out)
}

///|
/// Parses a document that is meant to be a SET: `{"pipelines": [...]}`. Used
/// by `apply --set` and by the control plane's set verb.
fn task_docs_from_set_text(
  text : String,
  label : String,
) -> Result[Array[TaskDoc], String] {
  let doc = @json.parse(text[0:text.length()]) catch {
    e => return Err("\{label}: invalid json: \{e}")
  }
  match doc.value("pipelines") {
    Some(Array(items)) => task_docs_from_pipelines(items)
    _ => Err("\{label}: expected a set document (\"pipelines\": [...])")
  }
}
