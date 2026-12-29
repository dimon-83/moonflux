// SPDX-License-Identifier: Apache-2.0
// apps/cli runner: a resident supervisor that runs a task set as child
// processes (P37-5a).
//
// The runner is the "kubelet" half of the management plane: it does not decide
// WHAT to run — the applied task set document does — it only makes sure the
// named tasks ARE running, restarts them by policy, and on its own SIGTERM
// stops them gracefully. It reports nothing about runs itself: each child is a
// normal `pipeline run`, which already registers its run with `--control` and
// writes its own run-log, so `run list` and `task logs` see the same facts they
// always have.
//
// Why children are processes, not in-process calls: a task crash must not take
// the supervisor down with it, and a task that runs forever must be stoppable
// by signal without the runner needing a cooperative cancellation point inside
// someone else's loop.

///|
struct Child {
  name : String
  pid : Int32
  restart : String
  /// True once the runner has asked this child to stop (its task is no longer
  /// desired); the reap loop then reaps it WITHOUT restarting, even on a
  /// non-zero exit.
  stopping : Bool
  /// True once this task exited and the restart policy said to leave it stopped.
  /// The reconcile must NOT resurrect it: "restart: never" means the task stays
  /// dead until the DESIRED state changes (the operator starts it, or a new
  /// placement assigns it here). Without this, "desired but not running" and
  /// "died and should stay dead" are the same thing to the reconcile, and
  /// restart: never becomes a no-op — caught by CI on p48's leg 4.
  done : Bool
  /// The task's cron schedule when it has one. Scheduled runs are one bounded
  /// batch each: the runner never applies `restart` to them; the next matching
  /// minute is the retry.
  schedule : String?
}

///|
/// Builds the flattened argv `mf_cli_spawn` expects: strings separated by NUL,
/// the list ending with an empty entry (two consecutive NULs).
fn flat_argv(parts : Array[String]) -> Bytes {
  let buf = Buffer::Buffer()
  for part in parts {
    buf.write_bytes(@utf8.encode(part))
    buf.write_byte((0x00).to_byte())
  }
  buf.write_byte((0x00).to_byte())
  buf.to_bytes()
}

///|
/// Where a supervised task's standard error goes. Per task, under the data dir,
/// so `task logs` can show what the PROCESS said as well as what the run-log
/// recorded — the two are different evidence and the operator wants both.
fn task_stderr_path(data_dir : String, name : String) -> String {
  "\{data_dir}/logs/\{name}.stderr"
}

///|
/// The runner's own per-task log. The run-log topic is written only by the
/// task child (single writer, P16); events the SUPERVISOR observes — notably a
/// skipped cron tick while the previous run is still active — go here instead.
/// `task logs` merges this file with the child stderr and the run-log.
fn task_runner_log_path(data_dir : String, name : String) -> String {
  "\{data_dir}/logs/\{name}.runner.log"
}

///|
/// Appends one line to the runner-owned per-task log. Best effort: a full disk
/// must not kill the supervisor; the failure is still visible on runner stderr.
fn append_runner_log(data_dir : String, name : String, line : String) -> Unit {
  let path = task_runner_log_path(data_dir, name)
  match @fs.File::open_append(path) {
    Ok(file) => {
      let _ = file.write_all(@utf8.encode("\{line}\n"))
      let _ = file.close()
    }
    Err(e) => warn("runner: cannot append \{path}: \{e}\n")
  }
}

///|
/// Whether the cluster currently has a leader for a task's run log. One control
/// call per spawn (not per tick): spawns happen when a task starts or restarts.
fn run_log_hosted(control : String, name : String, link : PeerLink) -> Bool {
  let ref = @client.PartitionRef::{ topic: "\{name}.run-log", partition: 0, }
  match
    control_call_secure(
      control,
      @client.CMD_LEADER,
      @client.encode_partition_ref(ref),
      link,
    ) {
    Ok(payload) =>
      match @client.decode_partition_view(payload) {
        Ok(view) => view.leader.length() > 0
        Err(_) => false
      }
    Err(_) => false
  }
}

///|
fn spawn_task(
  cli : String,
  name : String,
  data_dir : String,
  control : String?,
  link : PeerLink,
  drain : Bool,
) -> Int32 {
  let parts : Array[String] = [
    "pipeline", "run", "--name", name, "--data-dir", data_dir,
  ]
  if drain {
    // a scheduled batch must end at the target's high watermark (group
    // source) instead of staying subscribed forever
    parts.push("--drain")
  }
  let argv_parts = match control {
    None => parts
    Some(c) => {
      let more = parts
      more.push("--control")
      more.push(c)
      // The run log goes to the CLUSTER only when the cluster can actually HOST
      // it. `pipeline run` routes those writes through `--state-remote`, and a
      // run log that cannot be written means no registration at all (see the
      // long note in pipeline.mbt): a task that runs unregistered is worse than a
      // task whose log is local, because the table then shows it as merely
      // `assigned` while it is in fact working.
      //
      // So the runner asks who leads <task>.run-log and passes `--state-remote`
      // only when somebody does. Declaring the topic stays an OPERATOR action
      // (P3/P18: a runner does not change a cluster behind the operator's back);
      // this only decides where a task's own record of itself is written.
      if run_log_hosted(c, name, link) {
        more.push("--state-remote")
        more.push(c)
      } else {
        warn(
          "runner: \{name}: the cluster does not host \{name}.run-log yet, so this run's log stays local (declare it with: topic create --name \{name}.run-log --partitions 1 --replication-factor 1 --remote \{c})\n",
        )
      }
      more
    }
  }
  cli_spawn_to(
    @utf8.encode(cli),
    flat_argv(argv_parts),
    @utf8.encode(task_stderr_path(data_dir, name)),
  )
}

///|
/// The restart policy is the ONLY scheduling the runner does locally (the rest
/// is the control plane's job, P37-5b): `never` leaves an exited task stopped,
/// `on-failure` restarts only non-zero exits (default), `always` restarts any
/// exit. A clean `signal`/`exhausted` stop exits 0, which is why on-failure does
/// not respawn it.
fn should_restart(policy : String, exit_code : Int64) -> Bool {
  match policy {
    "never" => false
    "always" => true
    _ => exit_code != 0L
  }
}

///|
/// Whether a task is desired-running right now: enabled, and (when the runner
/// declares a worker) pinned to it or to "any"/absent. The single source for
/// both the initial selection and the periodic reconciliation.
fn task_desired(task : TaskDoc, worker : String?, want : String?) -> Bool {
  if !task.enabled {
    return false
  }
  let name_match = match want {
    None => true
    Some(w) => task.name == w
  }
  let worker_match = match worker {
    None => true
    Some(id) =>
      match task.target {
        None => true
        Some("any") => true
        Some(t) => t == id
      }
  }
  name_match && worker_match
}

///|
fn child_running(children : Array[Child], name : String) -> Bool {
  for c in children {
    if c.name == name && c.pid > 0 {
      return true
    }
  }
  false
}

///|
/// Whether this task already exited under a policy that says "leave it stopped".
/// The reconcile consults this so a dead task stays dead until its desired state
/// changes (see Child.done).
fn child_done(children : Array[Child], name : String) -> Bool {
  for c in children {
    if c.name == name && c.pid <= 0 && c.done {
      return true
    }
  }
  false
}

///|
/// One beat: announce this worker and take the placement back. One request on
/// the control channel the runner already dials; the reply is the scheduler's
/// decision for THIS worker (decision 20 in reverse — the control plane never
/// dials the worker, the worker asks).
fn send_worker_beat(
  worker : String,
  control : String,
  data_dir : String,
  link : PeerLink,
) -> Result[@client.WorkerPlacement, String] {
  let payload = @client.encode_worker_beat(@client.WorkerBeat::{
    worker,
    address: runner_host(),
    data_dir,
  })
  match
    control_call_secure(control, @client.CMD_WORKER_HEARTBEAT, payload, link) {
    Ok(reply) => @client.decode_worker_placement(reply)
    Err(e) => Err(e)
  }
}

///|
/// The tasks that should be running right now, from one reconcile cycle's
/// inputs. Two shapes reduce to one list so the start/stop machinery below
/// has a single thing to act on:
///
///   * placement = None  — the local shape: the document decides, filtered by
///     `--worker`/`--name` (decisions 97/98, unchanged);
///   * placement = Some  — the scheduled shape: the control plane decided.
///     The names ARE the decision; the document is only consulted for
///     `--name` and as a sanity check on enabled, because the scheduler
///     already excludes disabled tasks and tasks pinned elsewhere.
fn desired_names(
  set : TaskSet,
  placement : @client.WorkerPlacement?,
  worker : String?,
  want : String?,
) -> Array[String] {
  let out : Array[String] = []
  for task in set.tasks {
    let ok = match placement {
      None => task_desired(task, worker, want)
      Some(p) => {
        let name_match = match want {
          None => true
          Some(w) => task.name == w
        }
        name_match && task.enabled && contains_string(p.tasks, task.name)
      }
    }
    if ok {
      out.push(task.name)
    }
  }
  out
}

///|
/// A non-negative integer resource-limit flag for runner children (0 = no
/// limit). Refused by name on bad input rather than silently meaning unlimited.
fn runner_limit_flag(flags : Flags, name : String) -> Int32 {
  match flags.get(name) {
    None => 0
    Some(text) =>
      match
        (Ok(@string.parse_int(text[0:text.length()])) catch { e => Err(e) }) {
        Ok(n) if n >= 0 => n
        _ =>
          fail("runner: --\{name} expects a non-negative integer, got \{text}")
      }
  }
}

///|
fn cmd_runner(argv : Array[String]) -> Unit {
  let flags = parse_flags(argv)
  // Resource limits apply to every spawned task child (in the forked child,
  // before exec), never to the runner process itself. 0 = unlimited.
  let child_cpu_seconds = runner_limit_flag(flags, "max-child-cpu-seconds")
  let child_open_files = runner_limit_flag(flags, "max-child-open-files")
  let child_memory_mb = runner_limit_flag(flags, "max-child-memory-mb")
  cli_set_child_limits(child_cpu_seconds, child_open_files, child_memory_mb)
  if child_cpu_seconds > 0 || child_open_files > 0 || child_memory_mb > 0 {
    warn(
      "runner: task child limits: cpu=\{child_cpu_seconds}s open_files=\{child_open_files} memory=\{child_memory_mb}MB (0 = unlimited)\n",
    )
  }
  let data_dir = flags.require("data-dir")
  let cli = match flags.get("cli") {
    Some(p) => p
    None =>
      match @env.get_env_var("MOONFLUX_EXE") {
        Some(p) => p
        None =>
          fail(
            "runner needs --cli <path> (or MOONFLUX_EXE) so it can spawn task processes",
          )
      }
  }
  // `--restart` is an override for the whole run; without it, each task uses
  // the policy its own task-set document declares (default on-failure)
  let flag_restart = flags.get("restart")
  let control = flags.get("control")
  let want = flags.get("name")
  // `--worker <id>` is the scheduling half: the runner runs the tasks whose
  // `target` is this id (or "any"/absent). Without it, a runner runs everything
  // in its data dir — the single-node shape. A worker with nothing pinned to it
  // is a legitimate idle state, not an error: the scheduler may assign later.
  let worker = flags.get("worker")

  // A runner with BOTH --worker and --control is a SCHEDULED WORKER (P37-5b):
  // the control plane's scheduler decides what it runs, the worker's local
  // document is an adopted copy of the cluster's, and the beat keeps both
  // fresh. `--worker` alone stays the local placement filter (decision 97);
  // `--control` alone stays the single-node shape (decision 98). Neither of
  // those beats.
  let scheduled = match (worker, control) {
    (Some(_), Some(_)) => true
    _ => false
  }
  let link = peer_link(flags)
  // adoption bookkeeping for the cluster document — P11's machinery, reused
  // verbatim: assets first, then validate, then ONE write for the whole set
  let adoption = AdoptionState::{ failed_revision: 0L, reported: false, }
  // transition-only warnings: a warning every 500ms forever is how a log
  // stops being read; the first failure and the recovery are the events
  let mut beat_healthy = true
  // the last placement the scheduler gave this worker. Kept across a failed
  // beat (P11: a failed fetch keeps what runs); cleared when the control
  // plane answers that it has no opinion (no task set), which hands the
  // decision back to the local document.
  let mut placement : @client.WorkerPlacement? = None
  if scheduled {
    let id = match worker {
      Some(id) => id
      None => "" // unreachable: scheduled means worker is Some
    }
    let addr = match control {
      Some(addr) => addr
      None => "" // unreachable: scheduled means control is Some
    }
    match send_worker_beat(id, addr, data_dir, link) {
      Ok(first) => placement = if first.has_set { Some(first) } else { None }
      Err(e) =>
        // startup honesty: a scheduled worker that cannot ask its scheduler
        // must not guess from a possibly-stale local copy
        fail(
          "worker \{id}: the control plane at \{addr} did not answer the first beat (\{e}); not guessing what to run",
        )
    }
  }

  let set = load_task_set(data_dir)
  let chosen : Array[String] = desired_names(set, placement, worker, want)
  if chosen.length() == 0 {
    match worker {
      None =>
        fail(
          "runner: nothing to run under \{data_dir} (apply a task set first, or check --name)",
        )
      Some(id) => warn("runner: no tasks are pinned to worker \{id}; idle\n")
    }
  }

  // a runner is a long-lived process: a SIGTERM must stop its children
  // gracefully, not leave them orphaned
  cli_install_term_handler()
  // per-task stderr files live here; a missing dir would make the redirect in
  // the child silently do nothing, which is worse than failing
  match @fs.mkdirs("\{data_dir}/logs") {
    Ok(_) => ()
    Err(e) => warn("runner: cannot create \{data_dir}/logs: \{e}\n")
  }

  let children : Array[Child] = []
  for task in set.tasks {
    if contains_string(chosen, task.name) {
      let policy = match flag_restart {
        Some(r) => r
        None => task.restart
      }
      if policy != "never" && policy != "on-failure" && policy != "always" {
        fail(
          "task \{task.name}: restart must be never|on-failure|always (got \{policy})",
        )
      }
      if task.schedule is Some(_) {
        // a scheduled task is triggered by its cron minute in the reconcile
        // loop, not spawned eagerly at runner startup
        continue
      }
      let pid = spawn_task(cli, task.name, data_dir, control, link, false)
      if pid <= 0 {
        fail("runner: could not spawn task \{task.name}")
      }
      warn("runner: started \{task.name} (pid \{pid})\n")
      children.push(Child::{
        name: task.name,
        pid,
        restart: policy,
        stopping: false,
        done: false,
        schedule: None,
      })
    }
  }

  let mut last_sync_ms = 0L
  // Last UTC minute in which a scheduled task was fired or skipped. A cron
  // task fires at most once per matching minute; a missed minute (process
  // stopped, no tick observed) is never replayed.
  let fired_minutes : Map[String, Int64] = {}
  while true {
    if cli_term_requested() != 0 {
      warn("runner: signal received, stopping \{children.length()} task(s)\n")
      for c in children {
        // A child that was already reaped is recorded with pid -1. Passing
        // that to kill(2) means kill(-1, SIGTERM): a BROADCAST to every
        // process this user may signal — including the terminal, the CI
        // runner and the desktop client. Signal only a pid that is still a
        // live child of ours.
        if c.pid > 0 {
          let _ = cli_kill(c.pid, 15)
        }
      }
      break
    }
    // reconcile every 500ms: what is desired right now, and what is running.
    // In the scheduled shape the beat asks first — the placement (and the
    // adopted document that backs it) is this cycle's desired state; in the
    // local shape the document alone decides (decision 98, unchanged).
    let now_ms = @env.now().reinterpret_as_int64()
    if now_ms - last_sync_ms >= 500L {
      last_sync_ms = now_ms
      if scheduled {
        let id = match worker {
          Some(id) => id
          None => "" // unreachable
        }
        let addr = match control {
          Some(addr) => addr
          None => "" // unreachable
        }
        match send_worker_beat(id, addr, data_dir, link) {
          Ok(p) => {
            if !beat_healthy {
              warn(
                "runner: the control plane answered again; placement resumes\n",
              )
              beat_healthy = true
            }
            placement = if p.has_set {
              if p.revision > local_cluster_revision(data_dir) {
                // the desired state moved: adopt the whole set, or keep
                // running what we have (P11 — a failed adoption warns once
                // per revision and never half-adopts)
                let _ = adopt_cluster_pipeline(
                  data_dir,
                  addr,
                  file_metadata_store(data_dir),
                  p.revision,
                  adoption,
                  link,
                )
              }
              Some(p)
            } else {
              None
            }
          }
          Err(e) =>
            if beat_healthy {
              warn(
                "runner: beat to \{addr} failed (\{e}); keeping the running tasks\n",
              )
              beat_healthy = false
            }
        }
      }
      let current = load_task_set(data_dir)
      let desired = desired_names(current, placement, worker, want)
      for i in 0..<children.length() {
        let c = children[i]
        if c.pid > 0 && !c.stopping && !contains_string(desired, c.name) {
          warn("runner: \{c.name} is no longer desired; stopping\n")
          let _ = cli_kill(c.pid, 15)
          // clearing `done` here is what keeps restart:never from becoming
          // "never again": a task the operator later re-enables must be able to
          // start (the desired state changed, which is what Child.done waits for)
          children[i] = Child::{
            name: c.name,
            pid: c.pid,
            restart: c.restart,
            stopping: true,
            done: false,
            schedule: c.schedule,
          }
        }
      }
      for task in current.tasks {
        if !contains_string(desired, task.name) {
          continue
        }
        match task.schedule {
          Some(expr) => {
            let minute = cron_minute_of(now_ms)
            if fired_minutes.get(task.name) is Some(last) && last == minute {
              continue
            }
            let cron = match parse_cron(expr) {
              Ok(c) => c
              Err(e) => {
                warn(
                  "runner: task \{task.name}: bad schedule (\{e}); not started\n",
                )
                continue
              }
            }
            if cron_matches(cron, now_ms) {
              fired_minutes[task.name] = minute
              if child_running(children, task.name) {
                let line = "runner: \{task.name} skipped: previous run still active (schedule \{expr})"
                warn("\{line}\n")
                append_runner_log(data_dir, task.name, line)
                continue
              }
              let policy = match flag_restart {
                Some(r) => r
                None => task.restart
              }
              if policy != "never" &&
                policy != "on-failure" &&
                policy != "always" {
                warn(
                  "runner: task \{task.name}: bad restart \{policy}; not started\n",
                )
                continue
              }
              let pid = spawn_task(
                cli,
                task.name,
                data_dir,
                control,
                link,
                true,
              )
              if pid >= 0 {
                warn("runner: started \{task.name} (pid \{pid})\n")
                let mut reused = false
                for i = 0; i < children.length(); i = i + 1 {
                  if !reused &&
                    children[i].name == task.name &&
                    children[i].pid <= 0 {
                    children[i] = Child::{
                      name: task.name,
                      pid,
                      restart: policy,
                      stopping: false,
                      done: false,
                      schedule: Some(expr),
                    }
                    reused = true
                  }
                }
                if !reused {
                  children.push(Child::{
                    name: task.name,
                    pid,
                    restart: policy,
                    stopping: false,
                    done: false,
                    schedule: Some(expr),
                  })
                }
              } else {
                warn("runner: could not spawn \{task.name}\n")
              }
            }
          }
          None =>
            if !child_running(children, task.name) &&
              !child_done(children, task.name) {
              let policy = match flag_restart {
                Some(r) => r
                None => task.restart
              }
              if policy != "never" &&
                policy != "on-failure" &&
                policy != "always" {
                warn(
                  "runner: task \{task.name}: bad restart \{policy}; not started\n",
                )
              } else {
                let pid = spawn_task(
                  cli,
                  task.name,
                  data_dir,
                  control,
                  link,
                  false,
                )
                if pid >= 0 {
                  warn("runner: started \{task.name} (pid \{pid})\n")
                  let mut reused = false
                  for i = 0; i < children.length(); i = i + 1 {
                    if !reused &&
                      children[i].name == task.name &&
                      children[i].pid <= 0 {
                      children[i] = Child::{
                        name: task.name,
                        pid,
                        restart: policy,
                        stopping: false,
                        done: false,
                        schedule: None,
                      }
                      reused = true
                    }
                  }
                  if !reused {
                    children.push(Child::{
                      name: task.name,
                      pid,
                      restart: policy,
                      stopping: false,
                      done: false,
                      schedule: None,
                    })
                  }
                } else {
                  warn("runner: could not spawn \{task.name}\n")
                }
              }
            }
        }
      }
    }
    for i in 0..<children.length() {
      let c = children[i]
      // -1 is the "no live child" sentinel. waitpid(-1, …) would reap ANY
      // child of this process, so it must never be passed back to cli_reap.
      if c.pid <= 0 {
        continue
      }
      let reap = cli_reap(c.pid)
      if reap > 0L {
        let code = reap - 1L
        if c.stopping {
          warn("runner: \{c.name} stopped (pid \{c.pid})\n")
          children[i] = Child::{
            name: c.name,
            pid: -1,
            restart: c.restart,
            stopping: false,
            done: false,
            schedule: c.schedule,
          }
        } else if c.schedule is None && should_restart(c.restart, code) {
          let pid = spawn_task(cli, c.name, data_dir, control, link, false)
          if pid > 0 {
            warn("runner: \{c.name} exited (\{code}), restarted (pid \{pid})\n")
            children[i] = Child::{
              name: c.name,
              pid,
              restart: c.restart,
              stopping: false,
              done: false,
              schedule: c.schedule,
            }
          } else {
            warn("runner: \{c.name} exited (\{code}), respawn failed\n")
          }
        } else {
          match c.schedule {
            Some(_) =>
              warn(
                "runner: \{c.name} exited (\{code}), scheduled task waits for the next matching minute\n",
              )
            None =>
              warn(
                "runner: \{c.name} exited (\{code}), left stopped (restart=\{c.restart})\n",
              )
          }
          children[i] = Child::{
            name: c.name,
            pid: -1,
            restart: c.restart,
            stopping: false,
            done: true,
            schedule: c.schedule,
          }
        }
      }
    }
    cli_sleep_ms(50)
  }

  // drain: give each child a bounded window to finish its graceful stop, then
  // reap; anything still alive gets SIGKILL. The runner never exits with a
  // live child it failed to account for.
  for _ in 0..<40 {
    let mut all_done = true
    for i in 0..<children.length() {
      let c = children[i]
      if c.pid > 0 {
        if cli_reap(c.pid) > 0L {
          children[i] = Child::{
            name: c.name,
            pid: -1,
            restart: c.restart,
            stopping: c.stopping,
            done: c.done,
            schedule: c.schedule,
          }
        } else {
          all_done = false
        }
      }
    }
    if all_done {
      break
    }
    cli_sleep_ms(50)
  }
  for c in children {
    if c.pid > 0 {
      let _ = cli_kill(c.pid, 9)
    }
  }
  cli_exit(0)
}
