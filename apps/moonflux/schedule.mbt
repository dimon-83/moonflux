// SPDX-License-Identifier: Apache-2.0
// The control plane's SCHEDULING loop (P37-5b, decision 100).
//
// `target` (decision 97) is a task saying where it wants to run. This file is
// the other half: the control plane that READS those declarations, decides who
// actually gets each task, and says what it decided — including when it could
// not decide anything at all.
//
// Three facts this file keeps, and the order matters:
//
//   1. DESIRED  — the cluster's task set document (what should run, and where
//      it asked to run). The control plane already owns this (P11/P37).
//   2. ACTUAL   — the run table (what IS running). Also already owned.
//   3. CAPACITY — which workers exist at all. This was the missing one, and it
//      is why a runner now beats: a worker with nothing assigned to it has no
//      run to report, so without a beat the control plane cannot tell "no
//      worker" from "a worker that is idle on purpose".
//
// The loop is a RECONCILIATION, not a command: every tick recomputes the whole
// table from those three facts. Nothing here dials a worker (decision 20: the
// control plane never calls a data node) — the placement rides the worker's own
// beat, which is the same channel partition placement has always used.
//
// The rule that makes it honest: a task the control plane cannot place is
// PENDING and says WHY, in the table, forever. A scheduler that silently drops
// an unplaceable task is indistinguishable from one that never saw it.

///|
/// One worker as the control plane sees it. Only its id and its clock: the
/// address and data dir a beat carries are kept as the worker's announced host
/// so a scheduled task's run report can be checked against it (decision 230);
/// nothing here dials a worker (decision 20).
struct WorkerEntry {
  id : String
  mut last_seen_ms : Int64
  mut address : String
  mut data_dir : String
  /// Task slots this worker offers (0 = unlimited). A beat advertises it with
  /// --max-tasks; the scheduler never places more than this many tasks on the
  /// worker. It is a capacity credit, not a quota: the worker can raise or
  /// lower it on its next beat.
  mut max_tasks : Int32
}

///|
/// Who is available to take work. Liveness is DERIVED from beats and the same
/// window the node table uses: "silent" means one thing across this whole
/// control plane (P37-2's rule, applied to capacity).
struct WorkerRegistry {
  mut entries : Array[WorkerEntry]
  timeout_ms : Int64
}

///|
fn WorkerRegistry::new(timeout_ms : Int64) -> WorkerRegistry {
  WorkerRegistry::{ entries: [], timeout_ms, }
}

///|
/// A beat: the first one registers, every later one refreshes the clock.
/// Returns true when this is a worker the registry had not seen.
fn WorkerRegistry::observe(
  self : WorkerRegistry,
  id : String,
  now : Int64,
) -> Bool {
  for entry in self.entries {
    if entry.id == id {
      entry.last_seen_ms = now
      return false
    }
  }
  self.entries.push(WorkerEntry::{
    id,
    last_seen_ms: now,
    max_tasks: 0,
    address: "",
    data_dir: "",
  })
  true
}

///|
/// A beat that carries a capacity (`--max-tasks`). Same registration/liveness
/// rule as `observe`; a later beat replaces the advertised capacity (an
/// operator restarting the worker with a different limit is the source of
/// truth for its own capacity). 0 keeps the old unlimited behaviour.
fn WorkerRegistry::observe_with_capacity(
  self : WorkerRegistry,
  id : String,
  now : Int64,
  max_tasks : Int32,
) -> Bool {
  for entry in self.entries {
    if entry.id == id {
      entry.last_seen_ms = now
      entry.max_tasks = max_tasks
      return false
    }
  }
  self.entries.push(WorkerEntry::{
    id,
    last_seen_ms: now,
    max_tasks,
    address: "",
    data_dir: "",
  })
  true
}

///|
/// A worker heartbeat with its announced host. Like `observe_with_capacity`,
/// but the address and data dir are kept for the scheduled-run host check.
fn WorkerRegistry::observe_beat(
  self : WorkerRegistry,
  id : String,
  address : String,
  data_dir : String,
  now : Int64,
  max_tasks : Int32,
) -> Bool {
  for entry in self.entries {
    if entry.id == id {
      entry.last_seen_ms = now
      entry.max_tasks = max_tasks
      entry.address = address
      entry.data_dir = data_dir
      return false
    }
  }
  self.entries.push(WorkerEntry::{
    id,
    last_seen_ms: now,
    max_tasks,
    address,
    data_dir,
  })
  true
}

///|
/// The host a worker last announced: (address, data directory). None when
/// the worker was never registered through a heartbeat or is unknown.
fn WorkerRegistry::host_of(
  self : WorkerRegistry,
  id : String,
) -> (String, String)? {
  for entry in self.entries {
    if entry.id == id {
      return Some((entry.address, entry.data_dir))
    }
  }
  None
}

///|
/// The capacity a live worker advertised, or 0 (unlimited) when it never sent
/// one or is not in the table.
fn WorkerRegistry::capacity_of(self : WorkerRegistry, id : String) -> Int32 {
  for entry in self.entries {
    if entry.id == id {
      return entry.max_tasks
    }
  }
  0
}

///|
/// Ages out silent workers. Dropping them is what makes their tasks
/// REASSIGNABLE: the next reconciliation cannot place work on a worker that is
/// no longer in the table, so "its owner died" needs no special case.
fn WorkerRegistry::sweep(self : WorkerRegistry, now : Int64) -> Array[String] {
  let kept : Array[WorkerEntry] = []
  let gone : Array[String] = []
  for entry in self.entries {
    if now - entry.last_seen_ms >= self.timeout_ms {
      gone.push(entry.id)
    } else {
      kept.push(entry)
    }
  }
  self.entries = kept
  gone
}

///|
/// The live workers' ids, in id order. The ORDER is part of the contract: the
/// placement rule breaks ties by "lowest id", so a placement is a pure
/// function of (live worker set, task list) — the same inputs always give the
/// same answer, which is what keeps a task from flapping between two workers
/// on consecutive ticks.
fn WorkerRegistry::live_ids(self : WorkerRegistry) -> Array[String] {
  let out : Array[String] = []
  for entry in self.entries {
    out.push(entry.id)
  }
  insert_sorted_strings(out)
  out
}

///|
/// Insertion sort in place: worker sets are small (one entry per runner a
/// cluster runs).
fn insert_sorted_strings(items : Array[String]) -> Unit {
  for i = 1; i < items.length(); i = i + 1 {
    let mut j = i
    while j > 0 && items[j - 1] > items[j] {
      let tmp = items[j - 1]
      items[j - 1] = items[j]
      items[j] = tmp
      j = j - 1
    }
  }
}

///|
/// The reconciliation table, and the memory it needs to tell an EVENT from a
/// STATE: "worker A is gone, this task moved to B" is a sentence, while "B owns
/// it" is just the current answer. Only the first deserves a log line.
struct Scheduler {
  mut rows : Array[@client.ScheduleRow]
  /// task -> owner as of the last tick, so a change is noticed once.
  owners : Map[String, String]
  /// Set once the control plane has a task set at all, so a worker can tell
  /// "run nothing" from "I have no opinion" (see WorkerPlacement).
  mut has_set : Bool
  /// The task set's revision at the last tick, echoed to every worker in its
  /// placement reply. The runner keys its document adoption on this number —
  /// the same pull-on-revision-change contract a data node has (P11).
  mut revision : Int64
}

///|
fn Scheduler::new() -> Scheduler {
  Scheduler::{ rows: [], owners: {}, has_set: false, revision: 0L, }
}

///|
/// The worker that owns a task in the last reconciliation, or None when the
/// task is unowned/unknown. Used to bind a scheduled task's run report to the
/// host its owner announced.
fn Scheduler::owner_of(self : Scheduler, task : String) -> String? {
  for row in self.rows {
    if row.task == task {
      if row.owner.length() > 0 {
        return Some(row.owner)
      }
      return None
    }
  }
  None
}

///|
/// The host check for a run report: a task the scheduler has placed on a live
/// worker must report the address and data directory that worker announced.
/// Local/unscheduled runs have no owner and are left as before; an owner with
/// no host on record (tests, older observations) is also not compared. The
/// check is equality, not a name prefix: a worker may still announce any host
/// for itself, so this closes the report binding, not worker trust.
fn authorize_run_host(
  workers : WorkerRegistry,
  scheduler : Scheduler,
  record : @client.RunRecord,
) -> Result[Unit, String] {
  match scheduler.owner_of(record.task) {
    None => Ok(())
    Some(owner) =>
      match workers.host_of(owner) {
        None => Ok(())
        Some(pair) => {
          let (address, data_dir) = pair
          if address.length() == 0 && data_dir.length() == 0 {
            return Ok(())
          }
          if record.address == address && record.data_dir == data_dir {
            Ok(())
          } else {
            Err(
              "run \{record.id} (task \{record.task}) reports address '\{record.address}' and data dir '\{record.data_dir}', but its worker \{owner} announced '\{address}' and '\{data_dir}'",
            )
          }
        }
      }
  }
}

///|
/// Recomputes the whole table from the three facts. Cheap on purpose (one
/// entry per task a cluster runs) because it runs on the housekeeping tick AND
/// before every placement reply — a worker's beat must not have to wait for
/// the next tick to learn what it should be running.
fn Scheduler::tick(
  self : Scheduler,
  document : String,
  revision : Int64,
  workers : WorkerRegistry,
  running : Array[String],
  crash_loops : Array[(String, Int64)],
  tenant_caps : Array[(String, String, Int32)],
) -> Unit {
  self.has_set = document.length() > 0
  self.revision = revision
  // No document is absence of an opinion, not a corrupt document. A fresh
  // control plane (including one taking over an older data dir that never
  // had a task set) used to log "Unexpected end of file" every tick.
  if document.length() == 0 {
    self.rows = []
    return
  }
  let live = workers.live_ids()
  let tasks = match parse_task_set_text(document, "the cluster's task set") {
    Ok(set) => set.tasks
    // A set nobody can read reconciles to nothing, and says so: the publish
    // path already refused such a document, so reaching here means the file
    // was changed underneath the control plane (P37-1b's故障注入 shape).
    Err(e) => {
      self.rows = []
      note("warning: cannot reconcile the cluster task set: \{e}")
      return
    }
  }
  let load : Map[String, Int32] = {}
  for id in live {
    load[id] = 0
  }
  // Priority order: higher priority tasks are placed first when a worker's
  // capacity credit or a tenant task quota is scarce; ties keep the stable
  // name order (sort_tasks). The table itself is still reported sorted.
  let ordered : Array[TaskDoc] = tasks.copy()
  ordered.sort_by(fn(a, b) {
    let pa = task_priority(a)
    let pb = task_priority(b)
    if pa != pb {
      pb.compare(pa)
    } else {
      a.name.compare(b.name)
    }
  })
  let capacities : Map[String, Int32] = {}
  for id in live {
    capacities[id] = workers.capacity_of(id)
  }
  let used_quota : Map[String, Int32] = {}
  let rows : Array[@client.ScheduleRow] = []
  // Pinned tasks are placed FIRST: a pin is a declaration, and it must not
  // lose its worker to a floating task that happened to be sorted earlier.
  for task in ordered {
    match task.target {
      None | Some("any") => ()
      Some(_) =>
        rows.push(
          place_with_quota(
            task, live, load, capacities, running, crash_loops, tenant_caps, used_quota,
          ),
        )
    }
  }
  for task in ordered {
    match task.target {
      Some(t) if t != "any" => ()
      _ =>
        rows.push(
          place_with_quota(
            task, live, load, capacities, running, crash_loops, tenant_caps, used_quota,
          ),
        )
    }
  }
  self.rows = rows
  self.report_changes(rows)
}

///|
/// The tenant a task name belongs to by the LONGEST matching non-empty
/// run_prefix, with that tenant's max_tasks (0 = unlimited). None means the
/// task matched no tenant prefix and is unscoped/global. A more specific
/// unlimited tenant wins over a less specific quota tenant, mirroring the
/// run_prefix boundary used when a tenant-bound root names its tasks.
fn tenant_quota_for_task(
  name : String,
  caps : Array[(String, String, Int32)],
) -> (String, Int32)? {
  let mut best : (String, Int32)? = None
  let mut best_len = 0
  for cap in caps {
    if cap.1.length() > 0 &&
      name.starts_with(cap.1) &&
      cap.1.length() > best_len {
      best = Some((cap.0, cap.2))
      best_len = cap.1.length()
    }
  }
  best
}

///|
/// Places one task under both the worker capacity and the tenant task quota.
/// A disabled task is classified by `place` (it consumes no quota). A task
/// whose tenant already has max_tasks tasks assigned this tick stays pending
/// with a named reason instead of being handed to a worker.
fn place_with_quota(
  task : TaskDoc,
  live : Array[String],
  load : Map[String, Int32],
  capacities : Map[String, Int32],
  running : Array[String],
  crash_loops : Array[(String, Int64)],
  caps : Array[(String, String, Int32)],
  used : Map[String, Int32],
) -> @client.ScheduleRow {
  if !task.enabled {
    return place(task, live, load, capacities, running, crash_loops)
  }
  match tenant_quota_for_task(task.name, caps) {
    Some((tenant, max_tasks)) =>
      if max_tasks > 0 {
        let n = match used.get(tenant) {
          Some(n) => n
          None => 0
        }
        if n >= max_tasks {
          let target = match task.target {
            Some(t) => t
            None => "any"
          }
          return @client.ScheduleRow::{
            task: task.name,
            target,
            owner: "",
            state: "pending",
            reason: "tenant \{tenant} task quota reached (max_tasks=\{max_tasks})",
          }
        }
      }
    None => ()
  }
  let row = place(task, live, load, capacities, running, crash_loops)
  if row.owner.length() > 0 {
    match tenant_quota_for_task(task.name, caps) {
      Some((tenant, _)) => {
        let n = match used.get(tenant) {
          Some(n) => n
          None => 0
        }
        used[tenant] = n + 1
      }
      None => ()
    }
  }
  row
}

///|
/// Places ONE task: decides its owner (if any) and what is actually happening
/// to it. Returns the row rather than mutating, because the two passes above
/// build the table in placement order and then it is sorted for display. A
/// pure function of its arguments — the same reason placement does not flap.
fn place(
  task : TaskDoc,
  live : Array[String],
  load : Map[String, Int32],
  capacities : Map[String, Int32],
  running : Array[String],
  crash_loops : Array[(String, Int64)],
) -> @client.ScheduleRow {
  let target = match task.target {
    Some(t) => t
    None => "any"
  }
  if !task.enabled {
    return @client.ScheduleRow::{
      task: task.name,
      target,
      owner: "",
      state: "disabled",
      reason: "not desired: the task set says enabled=false",
    }
  }
  let owner = match task.target {
    // A PIN is a declaration, not a preference: the control plane does not
    // move a pinned task to a different worker when its target is gone.
    // Moving it would be the control plane deciding better than the operator
    // who wrote the pin, and it would look identical to a correct placement.
    Some(t) if t != "any" =>
      if contains_string(live, t) {
        let cap = match capacities.get(t) {
          Some(c) => c
          None => 0
        }
        let used = match load.get(t) {
          Some(n) => n
          None => 0
        }
        // A pin is a declaration, not an instruction to overrun capacity: a
        // pinned task waits (with the reason) when its worker's credits are
        // spent. Capacity 0 keeps the old meaning "unlimited".
        if cap > 0 && used >= cap {
          None
        } else {
          Some(t)
        }
      } else {
        None
      }
    // Floating work goes to the least-loaded live worker that still has a
    // capacity credit, ties broken by the lowest id (live is in id order),
    // so the answer is stable.
    _ => least_loaded(live, load, capacities)
  }
  match owner {
    None =>
      @client.ScheduleRow::{
        task: task.name,
        target,
        owner: "",
        state: "pending",
        reason: match task.target {
          Some(t) if t != "any" =>
            if contains_string(live, t) {
              "target worker \{t} is at capacity"
            } else {
              "target worker \{t} has no live runner (a pin is a declaration: not reassigned)"
            }
          _ =>
            if live.length() == 0 {
              "no live worker to run it"
            } else {
              "every live worker is at capacity"
            }
        },
      }
    Some(id) => {
      load[id] = match load.get(id) {
        Some(n) => n + 1
        None => 1
      }
      // A task in a restart storm is UP SOMETIMES and dying constantly, so
      // "crash-loop" OVERRIDES running: reporting occasionally is exactly the
      // state this must not be allowed to hide in (P0-3). `disabled` still wins
      // - an operator who stopped the task has already said what they want.
      let looping = {
        let mut found = -1L
        for pair in crash_loops {
          let (name, count) = pair
          if name == task.name {
            found = count
          }
        }
        found
      }
      let state = if looping >= 0L {
        "crash-loop"
      } else if contains_string(running, task.name) {
        "running"
      } else {
        // desired says it should run, a worker owns it, nothing is reporting
        // yet: that gap is the point of the table, and it is not silence
        "assigned"
      }
      let reason = if looping >= 0L {
        "\{looping} run(s) ended silently within \{CRASH_LOOP_WINDOW_MS / 1000L}s (each under \{CRASH_LOOP_MAX_LIFESPAN_MS / 1000L}s): the task cannot stay up"
      } else {
        ""
      }
      @client.ScheduleRow::{
        task: task.name,
        target,
        owner: id,
        state,
        reason,
      }
    }
  }
}

///|
/// The least-loaded live worker, ties by lowest id (live is already sorted).
fn least_loaded(
  live : Array[String],
  load : Map[String, Int32],
  capacities : Map[String, Int32],
) -> String? {
  let mut best : String? = None
  let mut best_load = 0
  for id in live {
    let current = match load.get(id) {
      Some(n) => n
      None => 0
    }
    let cap = match capacities.get(id) {
      Some(c) => c
      None => 0
    }
    // 0 means "no advertised limit"; a positive capacity is a hard credit
    // bound for this reconcile pass.
    if cap > 0 && current >= cap {
      continue
    }
    match best {
      None => {
        best = Some(id)
        best_load = current
      }
      // strictly less, so the FIRST (lowest id) worker wins a tie
      Some(_) =>
        if current < best_load {
          best = Some(id)
          best_load = current
        }
    }
  }
  best
}

///|
/// Says out loud when a task changed hands — the "its owner died, so it moved"
/// event. A task that only just appeared is not a reassignment and is not
/// logged here; the runner says that when it starts the child.
fn Scheduler::report_changes(
  self : Scheduler,
  rows : Array[@client.ScheduleRow],
) -> Unit {
  for row in rows {
    let previous = self.owners.get(row.task)
    let now_owner = if row.owner.length() == 0 { None } else { Some(row.owner) }
    match (previous, now_owner) {
      (Some(old), Some(new)) =>
        if old != new {
          note(
            "task \{row.task}: worker \{old} no longer holds it; assigned to \{new}",
          )
        }
      (Some(old), None) =>
        note(
          "task \{row.task}: worker \{old} no longer holds it and no live worker can take it (pending)",
        )
      (None, Some(_)) => ()
      (None, None) => ()
    }
    match now_owner {
      Some(id) => self.owners[row.task] = id
      // a task that lost its owner is FORGOTTEN here on purpose: if it comes
      // back later that is a fresh assignment, not a move
      None => self.owners.remove(row.task)
    }
  }
}

///|
/// What one worker should run, for the reply to its beat. The revision rides
/// along so the worker can pull the document exactly when it moved (P11's
/// pull-on-revision-change), not on a timer.
fn Scheduler::placement_for(
  self : Scheduler,
  worker : String,
) -> @client.WorkerPlacement {
  let tasks : Array[String] = []
  for row in self.rows {
    if row.owner == worker && row.state != "disabled" {
      tasks.push(row.task)
    }
  }
  @client.WorkerPlacement::{
    has_set: self.has_set,
    revision: self.revision,
    tasks,
  }
}

///|
/// One tab-separated line per task (the shape `topic list` and `run list` use,
/// so `cut -f1` and `grep` work in a gate).
fn schedule_list_lines(rows : Array[@client.ScheduleRow]) -> Array[String] {
  let out : Array[String] = []
  for row in rows {
    let owner = if row.owner.length() == 0 { "-" } else { row.owner }
    let reason = if row.reason.length() == 0 { "-" } else { row.reason }
    out.push(
      "\{row.task}\ttarget=\{row.target}\towner=\{owner}\tstate=\{row.state}\treason=\{reason}",
    )
  }
  out
}

///|
/// `moonflux task schedule --remote <sc>`: desired against actual, one row per
/// task. Like `run list`, the table lives in a control plane — a data dir has
/// no scheduler, and the message says that instead of printing an empty list
/// that looks like "everything is fine".
fn schedule_list(argv : Array[String]) -> Unit {
  let flags = parse_flags(argv)
  if flags.get("remote") is None {
    match flags.get("data-dir") {
      Some(d) => {
        local_schedule_list(d)
        cli_exit(0)
      }
      None => ()
    }
  }
  let addr = match flags.get("remote") {
    Some(addr) => addr
    None =>
      fail(
        "pass --remote <host:port> for the control-plane placement table, or --data-dir <D> for the local runner's schedule counters and next fire times",
      )
  }
  let payload = match
    control_call_secure(addr, @client.CMD_SCHEDULE_LIST, b"", peer_link(flags)) {
    Ok(payload) => payload
    Err(e) => fail("task schedule: \{e}")
  }
  let rows = match @client.decode_schedule_rows(payload) {
    Ok(rows) => rows
    Err(e) => fail("task schedule: \{e}")
  }
  if rows.length() == 0 {
    println("no task set is applied on \{addr} (nothing to schedule)")
    cli_exit(0)
  }
  for line in schedule_list_lines(rows) {
    println(line)
  }
  cli_exit(0)
}

///|
/// The local runner's scheduler view: one tab-separated line per task with the
/// cron expression, overlap policy, counters (skipped/missed/failed/timeouts)
/// and the next fire instant. It reads the task set plus the durable scheduler
/// state files the runner writes; it does not talk to a control plane.
fn local_schedule_list(data_dir : String) -> Unit {
  let set = load_task_set(data_dir)
  if set.tasks.length() == 0 {
    println("no task set is applied under \{data_dir} (nothing to schedule)")
    return
  }
  let now = @env.now().reinterpret_as_int64()
  for task in set.tasks {
    let st = match load_schedule_state(data_dir, task.name) {
      Ok(s) => s
      Err(e) => fail("task schedule: \{e}")
    }
    let overlap = match task.overlap {
      Some(o) => o
      None => "skip"
    }
    let (schedule_text, next_text, timeout_text) = match task.schedule {
      Some(expr) => {
        let next = match parse_cron(expr) {
          Ok(cron) =>
            match cron_next_after(cron, now) {
              Some(ms) => cron_iso_utc(ms)
              None => "-"
            }
          Err(_) => "-"
        }
        (expr, next, scheduled_timeout_ms(task).to_string())
      }
      None => ("-", "-", "-")
    }
    let state_text = if !task.enabled {
      "disabled"
    } else if task.schedule is None {
      "unscheduled"
    } else if st.pending {
      "pending-queued"
    } else {
      "scheduled"
    }
    let last_fire = match st.last_fire_ms {
      Some(ms) => cron_iso_utc(ms)
      None => "-"
    }
    let last_exit = match st.last_exit_code {
      Some(c) => c.to_string()
      None => "-"
    }
    println(
      "\{task.name}\tschedule=\{schedule_text}\toverlap=\{overlap}\ttimeout_ms=\{timeout_text}\tstate=\{state_text}\tpending=\{st.pending}\tlast_fire=\{last_fire}\tlast_exit=\{last_exit}\tskipped=\{st.skipped}\tmissed=\{st.missed}\tfailed=\{st.failed}\ttimeouts=\{st.timeouts}\tnext_fire=\{next_text}",
    )
  }
}

///|
/// Linear membership: every list this file walks is one entry per task or per
/// worker.
fn contains_string(items : Array[String], needle : String) -> Bool {
  for item in items {
    if item == needle {
      return true
    }
  }
  false
}
