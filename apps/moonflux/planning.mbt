// SPDX-License-Identifier: Apache-2.0
// Shared task-set planning: the task/graph diff vocabulary and plan_id used by
// local plan, the control plane's read-only plan command, and later MCP.
// Nothing here writes a task set or touches a data dir.

///|
fn publish_mode_text(mode : PublishMode) -> String {
  match mode {
    Upsert => "upsert"
    Replace => "replace"
    Set => "set"
  }
}

///|
/// Human-readable partitioning description used by `graph partitioning:`
/// plan lines and `~ partitioning:` diffs. The unpartitioned graph prints
/// just `partitions=1`; a partitioned graph names the lane count and either
/// the record-key default or the `partition_by` expression.
fn graph_partitioning_text(graph : @pipeline.Graph) -> String {
  if graph.partitions <= 1 {
    "partitions=1"
  } else {
    let by = match graph.partition_by {
      Some(expr) => expr
      None => "record-key"
    }
    "partitions=\{graph.partitions}; by=\{by}"
  }
}

///|
/// Structured partitioning description for view/MCP models. Only emitted for
/// partitioned graphs so unpartitioned plan/view/MCP payloads stay unchanged.
fn graph_partitioning_json(graph : @pipeline.Graph) -> Json {
  let map : Map[String, Json] = {}
  map["partitions"] = Json::number(graph.partitions.to_double())
  map["by"] = Json::string(
    match graph.partition_by {
      Some(expr) => expr
      None => "record-key"
    },
  )
  Json::object(map)
}

///|
/// Renders one task's plan block: header, semantics, nodes/processes, applied
/// state and the graph/process diff (or the honest cross-kind switch).
/// Returns (changed, lines). `header` is caller-owned so local plan can keep
/// its `pipeline <name> (spec <path>)` line while a cluster plan says
/// `pipeline <name> (cluster; <action>)`.
fn task_plan_body(
  name : String,
  spec : @spec.PipelineSpec,
  graph : @pipeline.Graph?,
  old : TaskDoc?,
  header : String,
) -> (Bool, Array[String]) {
  let lines : Array[String] = []
  lines.push(header)
  match graph {
    Some(graph) => {
      lines.push(pipeline_semantics_text_graph(spec, graph))
      lines.push(
        "graph: routing=\{graph_routing_text(graph)}; nodes=\{graph.nodes.length()}; edges=\{graph.edges.length()}",
      )
      if graph.partitions > 1 {
        lines.push("graph partitioning: \{graph_partitioning_text(graph)}")
      }
      if graph.on_no_match is DeadLetter {
        lines.push("graph policy: on_no_match=dead_letter")
      }
      lines.push("nodes:")
      for node in graph.nodes {
        lines.push(graph_node_text(node))
      }
      lines.push("edges:")
      for edge in graph.edges {
        lines.push(graph_edge_text(edge))
      }
      let old_graph : @pipeline.Graph? = match old {
        Some(task) => task.graph
        None => None
      }
      match old {
        None => lines.push("applied state: none (full create)")
        Some(_) => lines.push("applied state: \{name}")
      }
      let replaces_linear = match old {
        Some(task) =>
          match task.graph {
            None => true
            Some(_) => false
          }
        None => false
      }
      let mut changed = match old {
        None => true
        Some(_) => false
      }
      if replaces_linear {
        lines.push(
          "topology switch: linear-chain-with-fanout -> general-dag (full replace)",
        )
        changed = true
      } else {
        let diff = graph_diff_lines(old_graph, graph)
        if diff.length() > 0 {
          lines.push("graph diff:")
          for line in diff {
            lines.push(line)
          }
          changed = true
        }
      }
      (changed, lines)
    }
    None => {
      let new_topology = @pipeline.compile(spec)
      lines.push(pipeline_semantics_text(spec))
      if spec.transactional {
        let source_text = match spec.source {
          @spec.TopicSource(name, _) =>
            "topic:\{name} (resume progress in the state topic)"
          @spec.GroupSource(name, group) =>
            "group \{group} on topic:\{name} (offsets in the transaction coordinator)"
          _ => "unsupported"
        }
        let sink_text = match spec.sink {
          @spec.TopicSink(name) => "topic:\{name}"
          _ => "unsupported"
        }
        let state_text = match spec.state {
          Some(topic) => "topic:\{topic} (1 partition)"
          None => "(none)"
        }
        lines.push(
          "transactional: opt-in; source=\{source_text}; sink=\{sink_text}; state=\{state_text}; engine=row; outcome visible only at the commit marker (read_committed); progress/state/sink committed in one transaction",
        )
      }
      lines.push("processes:")
      for process in new_topology.processes {
        lines.push(
          "  \{process.name} [\{process.capability}] (\{process.role}): \{process.detail}",
        )
      }
      let old_topology : @pipeline.Topology? = match old {
        Some(task) =>
          match task.graph {
            None => Some(@pipeline.compile(task.spec))
            Some(_) => None
          }
        None => None
      }
      let replaces_graph = match old {
        Some(task) =>
          match task.graph {
            Some(_) => true
            None => false
          }
        None => false
      }
      match old {
        None => lines.push("applied state: none (full create)")
        Some(_) => lines.push("applied state: \{new_topology.pipeline}")
      }
      let mut changed = match old {
        None => true
        Some(_) => false
      }
      if replaces_graph {
        lines.push(
          "topology switch: general-dag -> linear-chain-with-fanout (full replace)",
        )
        changed = true
      } else {
        let ops = @pipeline.diff(old_topology, new_topology)
        if ops.length() > 0 {
          changed = true
        }
        lines.push(@pipeline.render_diff(ops))
      }
      (changed, lines)
    }
  }
}

///|
/// Flattened shared plan lines for structured consumers (MCP): the same task
/// block local plan prints, with embedded trailing newlines normalized into
/// separate lines and the caller-supplied header first. Empty lines are
/// dropped; the CLI keeps its own println loop and byte-for-byte output.
fn task_plan_lines(
  name : String,
  spec : @spec.PipelineSpec,
  graph : @pipeline.Graph?,
  old : TaskDoc?,
  header : String,
) -> Array[String] {
  let (_, raw) = task_plan_body(name, spec, graph, old, header)
  let out : Array[String] = []
  for line in raw.join("\n").split("\n") {
    if line.length() > 0 {
      out.push(line.to_owned())
    }
  }
  out
}

///|
/// One planned task action. `new_task` is None only for a removal entry (the
/// removed tasks are kept separately, so entries always carry the incoming
/// task).
priv struct TaskPlanEntry {
  name : String
  /// add | update | replace | unchanged
  action : String
  old_task : TaskDoc?
  new_task : TaskDoc?
}

///|
priv struct TaskSetPlan {
  mode : PublishMode
  base_revision : Int64
  entries : Array[TaskPlanEntry]
  removed : Array[TaskDoc]
}

///|
fn task_doc_find(tasks : Array[TaskDoc], name : String) -> TaskDoc? {
  for task in tasks {
    if task.name == name {
      return Some(task)
    }
  }
  None
}

///|
fn task_doc_exists(tasks : Array[TaskDoc], name : String) -> Bool {
  task_doc_find(tasks, name) is Some(_)
}

///|
fn task_doc_changed(old : TaskDoc?, new_task : TaskDoc) -> Bool {
  match old {
    None => true
    Some(old) => {
      let (changed, _) = task_plan_body(
        old.name,
        new_task.spec,
        new_task.graph,
        Some(old),
        "",
      )
      changed
    }
  }
}

///|
/// Pure task-set plan. `current` is the set the plan is computed against;
/// `incoming` is what the document adds/replaces (the caller has already
/// validated both and built the resulting set when needed).
fn plan_task_set(
  base_revision : Int64,
  current : Array[TaskDoc],
  incoming : Array[TaskDoc],
  mode : PublishMode,
) -> TaskSetPlan {
  let entries : Array[TaskPlanEntry] = []
  let removed : Array[TaskDoc] = []
  match mode {
    Upsert =>
      for task in incoming {
        let old = task_doc_find(current, task.name)
        let action = match old {
          None => "add"
          Some(old) =>
            if task_doc_changed(Some(old), task) {
              "update"
            } else {
              "unchanged"
            }
        }
        entries.push(TaskPlanEntry::{
          name: task.name,
          action,
          old_task: old,
          new_task: Some(task),
        })
      }
    // siblings are preserved by upsert and are not listed as changes
    Replace => {
      for task in incoming {
        let old = task_doc_find(current, task.name)
        let action = match old {
          None => "add"
          Some(_) => "replace"
        }
        entries.push(TaskPlanEntry::{
          name: task.name,
          action,
          old_task: old,
          new_task: Some(task),
        })
      }
      for old in current {
        if !task_doc_exists(incoming, old.name) {
          removed.push(old)
        }
      }
    }
    Set => {
      for task in incoming {
        let old = task_doc_find(current, task.name)
        let action = match old {
          None => "add"
          Some(old) =>
            if task_doc_changed(Some(old), task) {
              "update"
            } else {
              "unchanged"
            }
        }
        entries.push(TaskPlanEntry::{
          name: task.name,
          action,
          old_task: old,
          new_task: Some(task),
        })
      }
      for old in current {
        if !task_doc_exists(incoming, old.name) {
          removed.push(old)
        }
      }
    }
  }
  TaskSetPlan::{ mode, base_revision, entries, removed, }
}

///|
/// Renders a TaskSetPlan as the text carried by ClusterPlan.text. Unchanged
/// tasks are listed by name only; changed tasks use the same task block as
/// local plan; removed tasks get their own line; a summary closes the plan.
fn render_task_set_plan(plan : TaskSetPlan) -> String {
  let lines : Array[String] = []
  lines.push(
    "cluster task set plan (base revision \{plan.base_revision}; mode \{publish_mode_text(plan.mode)})",
  )
  let mut adds = 0
  let mut updates = 0
  let mut replaces = 0
  let mut unchanged = 0
  for entry in plan.entries {
    match entry.new_task {
      Some(task) =>
        if entry.action == "unchanged" {
          lines.push("pipeline \{entry.name} (cluster; unchanged)")
          unchanged += 1
        } else {
          let (_, body) = task_plan_body(
            entry.name,
            task.spec,
            task.graph,
            entry.old_task,
            "pipeline \{entry.name} (cluster; \{entry.action})",
          )
          for line in body {
            lines.push(line)
          }
          if entry.action == "add" {
            adds += 1
          } else if entry.action == "replace" {
            replaces += 1
          } else {
            updates += 1
          }
        }
      None => ()
    }
  }
  let removes = plan.removed.length()
  for old in plan.removed {
    lines.push("pipeline \{old.name} (cluster; remove)")
  }
  lines.push(
    "summary: add=\{adds} update=\{updates} replace=\{replaces} unchanged=\{unchanged} remove=\{removes}",
  )
  lines.join("\n")
}

///|
/// Content-hash of a cluster plan: mode, base revision, current cluster task
/// set document and the incoming document. `apply --remote --plan-id` requires
/// this exact value, so any revision/document change makes an old plan stale.
fn cluster_plan_id(
  mode : PublishMode,
  revision : Int64,
  current_document : String,
  incoming_document : String,
) -> String {
  let doc : Map[String, Json] = {}
  doc["kind"] = Json::string("cluster-plan")
  doc["mode"] = Json::string(publish_mode_text(mode))
  doc["base_revision"] = Json::number(revision.to_double())
  doc["current"] = Json::string(current_document)
  doc["incoming"] = Json::string(incoming_document)
  "sha256:\{@mcp.canonical_sha256(Json::object(doc))}"
}
