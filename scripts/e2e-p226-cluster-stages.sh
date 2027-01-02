#!/bin/bash
# E2E-P226-CLUSTER-STAGES: distributed stages for a linear pipeline.
#
# `pipeline stages -f spec.json --stages N` compiles ONE linear PipelineSpec
# into N ordinary stage tasks connected by internal topic relays:
#
#   source -> [stage 0 transforms] -> T0 -> [stage 1 transforms] -> ... -> sinks
#
# Each stage is a normal task set member with its own derived state topic; the
# generated set is applied with the existing `pipeline apply --set` and run by
# ordinary worker runners. Two data planes:
#
#   * local   — one shared data dir; stage 0 keeps the original source, the last
#               stage keeps the original sinks; intermediate stages use local
#               topic relays. Targets are static local runner placement.
#   * cluster — original source must be a topic and final sinks must be topics;
#               stage 0 keeps the original topic source, later stages consume
#               their predecessor topic through a consumer group (committed
#               offsets resume across restarts), workers run with
#               `--cluster-data`, and generated internal/state topics must be
#               declared on the cluster. Stage workers read their local task-set
#               copies (static target placement); publishing a stage set to the
#               cluster task set is not part of this slice because data nodes
#               adopt published chains for read-path transforms.
#
#   1. local stage plan/set: stage names, targets, transform ranges, derived
#      topics and state topics; the set plans as two normal tasks.
#   2. local multi-process run: two local workers sharing the data dir run stage
#      0 (file source, key+stateful lag) and stage 1 (topic source, project +
#      filter); output matches the single-process pipeline and the derived stage
#      state topic carries the lag state.
#   3. refusals by name: bad stage count/targets, graph specs, join/as-of extra
#      sources, group primary source, dead_letter, cursors, watermark, outbox,
#      cluster mode without a topic source/topic sinks/targets, long names,
#      generated topic collisions and bad flag values.
#   4. cluster stage plan/set: stage 1 consumes via a named group; generated
#      topics/groups and the static-placement data-plane note are printed.
#   5. two cluster workers: stage 0 and stage 1 run in separate runner
#      processes against cluster topics/state; stage 1's group commits offsets;
#      stopping the stage-1 worker, producing one more record and restarting it
#      resumes at the committed offset (exactly one new output, no replayed
#      duplicates). The SC has no task set in this mode (static local
#      placement); data nodes therefore do not apply stage chains on fetch.
#
# Boundaries: linear pipelines only; no join/as-of, group primary source,
# dead_letter, cursors, watermark policies, outbox or graph specs; no
# cross-stage transactions/ordering beyond per-topic order; at-least-once;
# stage 0's topic source has no committed offset (a stage-0 restart may replay);
# no SC task-set scheduling of stage tasks and no automatic topic declaration.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
export MOONFLUX_ROOT="$ROOT"
export MOONFLUX_EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
python3 - <<'PY'
import copy
import json
import os
import pathlib
import shutil
import socket
import subprocess
import sys
import time

ROOT = pathlib.Path(os.environ["MOONFLUX_ROOT"])
sys.path.insert(0, str(ROOT / "scripts"))
import mcp_gate_common as g

exe = g.EXE
gate = g.Gate("e2e-p226-cluster-stages.sh")
tmp = g.mkdtemp("p226-")
procs = []


def spawn(cmd, log_path):
    handle = open(log_path, "w", encoding="utf-8")
    p = subprocess.Popen([str(c) for c in cmd], stdout=handle,
                         stderr=subprocess.STDOUT, text=True)
    procs.append((p, handle))
    return p


def stop_proc(p):
    if p.poll() is None:
        p.terminate()
        try:
            p.wait(timeout=5)
        except subprocess.TimeoutExpired:
            p.kill()
            p.wait(timeout=5)


def wait_until(fn, timeout=15.0, interval=0.1, what="condition"):
    end = time.time() + timeout
    last_error = None
    while time.time() < end:
        try:
            if fn():
                return
        except Exception as e:  # noqa: BLE001 - diagnostics for the timeout
            last_error = e
        time.sleep(interval)
    raise AssertionError(f"timed out waiting for {what}: {last_error}")


def pick_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def wait_port(port, timeout=10.0):
    end = time.time() + timeout
    while time.time() < end:
        with socket.socket() as s:
            s.settimeout(0.2)
            if s.connect_ex(("127.0.0.1", port)) == 0:
                return True
        time.sleep(0.05)
    return False


def write_json(name, doc):
    path = tmp / name
    path.write_text(json.dumps(doc, indent=2), encoding="utf-8")
    return path


def run_cli(args, check=True):
    return g.run([exe, *args], check=check)


def stage_plan(spec_path, *args):
    return run_cli(["pipeline", "stages", "-f", spec_path, *args])


def stage_set(spec_path, *args):
    res = stage_plan(spec_path, *args, "--format", "set")
    return json.loads(res.stdout), res.stdout


def lines_of(path):
    if not path.exists():
        return []
    return [l for l in path.read_text(encoding="utf-8").splitlines() if l.strip()]


def consume_remote(topic, leader, limit=20):
    res = g.run([exe, "consume", "--topic", topic, "--from", "0",
                 "--max", str(limit), "--remote", leader])
    values = []
    for line in res.stdout.splitlines():
        parts = line.split("\t")
        if len(parts) >= 4:
            values.append(parts[3])
    return values


def group_line(group):
    res = run_cli(["group", "list", "--remote", sc_addr])
    for line in res.stdout.splitlines():
        if line.startswith(group + "\t"):
            return line
    return ""


def has_run(task, state):
    res = run_cli(["run", "list", "--remote", sc_addr])
    return any(f"task={task}" in line and f"state={state}" in line
               for line in res.stdout.splitlines())


def transforms():
    return [
        {"type": "mbel-record", "filter": "true", "key": "payload.k"},
        {"type": "builtin", "operator": "std.analytic@1.0.0", "config": {
            "columns": [{"op": "lag", "field": "value", "offset": 1,
                         "default": 0.0, "as": "prev"}]}},
        {"type": "mbel-record", "filter": "true", "project": {
            "k": "payload.k", "value": "payload.value", "prev": "payload.prev"}},
        {"type": "mbel-record", "filter": "payload.prev >= 0"},
    ]


def doc(name, source, sink, state=None, transforms_value=None, **extra_spec):
    spec_body = {
        "source": source,
        "topic": {"name": f"{name}-in"},
        "transforms": transforms_value if transforms_value is not None else transforms(),
        "sink": sink,
    }
    if state is not None:
        spec_body["state"] = {"topic": state}
    spec_body.update(extra_spec)
    return {
        "apiVersion": "moonflux.io/v1alpha1",
        "kind": "Pipeline",
        "metadata": {"name": name},
        "spec": spec_body,
    }


def expect_stage_failure(args, fragments, what):
    res = g.run([exe, "pipeline", "stages", *args], check=False)
    combined = res.stdout + res.stderr
    if res.returncode == 0:
        raise AssertionError(f"{what}: pipeline stages unexpectedly succeeded")
    for fragment in fragments:
        if fragment not in combined:
            raise AssertionError(
                f"{what}: expected {fragment!r} in:\n{combined[-2000:]}")


try:
    # Inputs shared by the fixtures.
    local_in = tmp / "local-in.jsonl"
    local_in.write_text(
        '{"k":"a","value":1}\n{"k":"a","value":2}\n{"k":"b","value":10}\n',
        encoding="utf-8",
    )
    local_out = tmp / "local-out.jsonl"
    local_doc = doc(
        "stage-local",
        {"type": "file", "path": str(local_in)},
        {"type": "file", "path": str(local_out)},
        state="stage-local-state",
    )
    local_spec = write_json("local-spec.json", local_doc)
    want_local = [
        '{"k":"a","value":1,"prev":0}',
        '{"k":"a","value":2,"prev":1}',
        '{"k":"b","value":10,"prev":0}',
    ]

    # ---- 1. local stage plan and set shape --------------------------------
    gate.leg("local stage plan derives names/targets/ranges/topics; the set holds two ordinary stage tasks")
    plan = stage_plan(local_spec, "--stages", "2", "--targets",
                      "worker-a,worker-b").stdout
    gate.ok("pipeline stages: stage-local -> 2 stage(s)" in plan,
            "plan header")
    gate.ok("data plane: local " in plan, "plan says local data plane")
    gate.ok(
        "stage 0: task=stage-local-stage-0 target=worker-a transforms=0..1 "
        "source=file data_topic=stage-local-stage-0-in "
        "sink=topic:stage-local-stage-0-out state=stage-local-stage-0-state"
        in plan, "stage 0 plan line")
    gate.ok(
        "stage 1: task=stage-local-stage-1 target=worker-b transforms=2..3 "
        "source=topic:stage-local-stage-0-out data_topic=stage-local-stage-0-out "
        "sink=file state=stage-local-stage-1-state"
        in plan, "stage 1 plan line")
    gate.ok(
        "generated topics: stage-local-stage-0-in, stage-local-stage-0-out, "
        "stage-local-stage-0-state, stage-local-stage-1-state" in plan,
        "generated topic list")
    gate.ok("stage-local\t" not in plan, "the original task is not emitted as a stage")

    stage_set_json, set_text = stage_set(
        local_spec, "--stages", "2", "--targets", "worker-a,worker-b")
    gate.eq([t["pipeline"] for t in stage_set_json["pipelines"]],
            ["stage-local-stage-0", "stage-local-stage-1"], "stage task names")
    gate.eq([t.get("target") for t in stage_set_json["pipelines"]],
            ["worker-a", "worker-b"], "stage targets")
    s0 = stage_set_json["pipelines"][0]["spec"]
    s1 = stage_set_json["pipelines"][1]["spec"]
    gate.eq(s0["metadata"]["name"], "stage-local-stage-0", "stage 0 metadata")
    gate.eq(s0["spec"]["source"], {"type": "file", "path": str(local_in)},
            "stage 0 keeps the original file source")
    gate.eq(s0["spec"]["topic"], {"name": "stage-local-stage-0-in"},
            "stage 0 data topic")
    gate.eq(len(s0["spec"]["transforms"]), 2, "stage 0 transform count")
    gate.eq(s0["spec"]["sink"], {"type": "topic", "name": "stage-local-stage-0-out"},
            "stage 0 relay sink")
    gate.eq(s0["spec"]["state"], {"topic": "stage-local-stage-0-state"},
            "stage 0 derived state topic")
    gate.eq(s1["metadata"]["name"], "stage-local-stage-1", "stage 1 metadata")
    gate.eq(s1["spec"]["source"],
            {"type": "topic", "name": "stage-local-stage-0-out", "from": "beginning"},
            "stage 1 topic source")
    gate.eq(s1["spec"]["topic"], {"name": "stage-local-stage-0-out"},
            "stage 1 data topic")
    gate.eq(len(s1["spec"]["transforms"]), 2, "stage 1 transform count")
    gate.eq(s1["spec"]["sink"], {"type": "file", "path": str(local_out)},
            "stage 1 keeps the original sink")
    gate.eq(s1["spec"]["state"], {"topic": "stage-local-stage-1-state"},
            "stage 1 derived state topic")
    gate.ok("original" not in s1["spec"]["source"], "source is rewritten, not nested")

    set_file = write_json("local-set.json", stage_set_json)

    # ---- 2. local multi-process stage run ---------------------------------
    gate.leg("two local workers run stage 0 and stage 1 in separate processes over local topic relays")
    local_data = tmp / "d-local"
    run_cli(["pipeline", "apply", "--set", "-f", set_file, "--data-dir", local_data])
    listed = run_cli(["pipeline", "list", "--data-dir", local_data]).stdout
    gate.ok("target=worker-a" in listed and "target=worker-b" in listed,
            "list shows both stage targets")
    ra = spawn([exe, "runner", "--data-dir", local_data, "--worker", "worker-a"],
               tmp / "local-ra.log")
    rb = spawn([exe, "runner", "--data-dir", local_data, "--worker", "worker-b"],
               tmp / "local-rb.log")
    wait_until(lambda: len(lines_of(local_out)) >= 3, 15,
               what="local stage output")
    stop_proc(ra)
    stop_proc(rb)
    gate.eq(lines_of(local_out), want_local,
            "staged output equals the single-process pipeline's output")
    ra_log = (tmp / "local-ra.log").read_text(encoding="utf-8", errors="ignore")
    rb_log = (tmp / "local-rb.log").read_text(encoding="utf-8", errors="ignore")
    gate.ok("started stage-local-stage-0" in ra_log and
            "stage-local-stage-1" not in ra_log,
            "worker-a ran only stage 0")
    gate.ok("started stage-local-stage-1" in rb_log and
            "stage-local-stage-0" not in rb_log,
            "worker-b ran only stage 1")
    gate.ok("stage-local-stage-0 exited (0)" in ra_log and
            "restarted" not in ra_log,
            "one-shot stage 0 exited cleanly and was not restarted")
    state_rows = g.run([exe, "consume", "--topic", "stage-local-stage-0-state",
                        "--data-dir", local_data, "--limit", "20"]).stdout
    gate.ok("__moonflux_op__/stage-local-stage-0/" in state_rows,
            "stage 0 wrote its state under the derived stage state topic")

    # ---- 3. refusals by name ----------------------------------------------
    gate.leg("bad stage counts, targets, unsupported shapes and cluster prerequisites are refused by name")
    expect_stage_failure(
        ["-f", local_spec, "--stages", "1"], ["at least 2"],
        "single stage")
    expect_stage_failure(
        ["-f", local_spec, "--stages", "5"], ["exceeds"],
        "more stages than transforms")
    expect_stage_failure(
        ["-f", local_spec, "--stages", "2", "--targets", "worker-a"],
        ["pass exactly one target per stage"], "target count")
    graph_doc = {
        "apiVersion": "moonflux.io/v1alpha1", "kind": "Pipeline",
        "metadata": {"name": "stage-graph"},
        "spec": {
            "source": {"type": "file", "path": str(local_in)},
            "topic": {"name": "stage-graph-in"},
            "graph": {
                "nodes": [{"id": "out", "kind": "sink", "sink": {"type": "stdout"}}],
                "edges": [{"from": "$source", "to": "out"}],
            },
        },
    }
    expect_stage_failure(["-f", write_json("graph.json", graph_doc), "--stages", "2"],
                         ["graph specs are not supported"], "graph spec")

    def with_spec(change):
        d = copy.deepcopy(local_doc)
        change(d)
        return write_json(f"refuse-{len(list(tmp.glob('refuse-*')))}.json", d)

    extra = {"rights": {"type": "file", "path": str(local_in)}}
    expect_stage_failure(
        ["-f", with_spec(lambda d: d["spec"].__setitem__("sources", extra)),
         "--stages", "2"], ["named extra sources"], "named extra sources")
    expect_stage_failure(
        ["-f", with_spec(lambda d: d["spec"].__setitem__("dead_letter", {"topic": "dlq"})),
         "--stages", "2"], ["dead_letter is not supported"], "dead_letter")
    expect_stage_failure(
        ["-f", with_spec(lambda d: d["spec"].__setitem__("watermark", {"idle_ms": 1000})),
         "--stages", "2"], ["watermark idle/eof/event_time"], "watermark")
    expect_stage_failure(
        ["-f", with_spec(lambda d: d["spec"].__setitem__("delivery", {"outbox": True})),
         "--stages", "2"], ["delivery.outbox is not supported"], "outbox")
    expect_stage_failure(
        ["-f", with_spec(lambda d: d["spec"]["source"].__setitem__(
            "cursor", {"mode": "offset"})),
         "--stages", "2"], ["cursor declarations are not supported"], "cursor")
    group_doc = copy.deepcopy(local_doc)
    group_doc["spec"]["source"] = {"type": "group", "name": "stage-local-in",
                                   "group": "stage-g"}
    expect_stage_failure(
        ["-f", write_json("group.json", group_doc), "--stages", "2"],
        ["group primary sources are not supported"], "group source")

    cluster_doc = doc(
        "stage-cluster",
        {"type": "topic", "name": "stage-cluster-in", "from": "beginning"},
        {"type": "topic", "name": "stage-cluster-out"},
        state="stage-cluster-state",
    )
    cluster_doc["spec"]["source"] = {"type": "topic", "name": "stage-cluster-in",
                                     "from": "beginning"}
    cluster_doc["spec"]["topic"] = {"name": "stage-cluster-in"}
    cluster_spec = write_json("cluster-spec.json", cluster_doc)
    expect_stage_failure(
        ["-f", local_spec, "--stages", "2", "--data-plane", "cluster",
         "--targets", "worker-a,worker-b"],
        ["--data-plane cluster requires a topic source"], "cluster file source")
    non_topic_sink = copy.deepcopy(cluster_doc)
    non_topic_sink["spec"]["sink"] = {"type": "stdout"}
    expect_stage_failure(
        ["-f", write_json("non-topic-sink.json", non_topic_sink), "--stages", "2",
         "--data-plane", "cluster", "--targets", "worker-a,worker-b"],
        ["requires topic sinks"], "cluster non-topic sink")
    expect_stage_failure(
        ["-f", cluster_spec, "--stages", "2", "--data-plane", "cluster"],
        ["requires --targets"], "cluster without targets")
    long_doc = copy.deepcopy(local_doc)
    long_doc["metadata"]["name"] = "a" * 60
    expect_stage_failure(
        ["-f", write_json("long.json", long_doc), "--stages", "2"],
        ["not a valid DNS-1123 label"], "long stage name")
    collide = copy.deepcopy(local_doc)
    collide["metadata"]["name"] = "stage-collide"
    collide["spec"]["sink"] = {"type": "topic", "name": "stage-collide-stage-0-out"}
    collide["spec"]["source"] = {"type": "topic", "name": "stage-collide-in",
                                 "from": "beginning"}
    collide["spec"]["topic"] = {"name": "stage-collide-in"}
    expect_stage_failure(
        ["-f", write_json("collide.json", collide), "--stages", "2"],
        ["collides with a source/sink/state topic"], "generated topic collision")
    expect_stage_failure(
        ["-f", local_spec, "--stages", "2", "--format", "yaml"],
        ["--format must be plan or set"], "bad format")
    expect_stage_failure(
        ["-f", local_spec, "--stages", "2", "--data-plane", "moon"],
        ["--data-plane must be local or cluster"], "bad data plane")

    # ---- 4. cluster stage plan and set ------------------------------------
    gate.leg("cluster stage plan uses a group source for stage 1; the set is two normal tasks with derived topics")
    cluster_plan = stage_plan(
        cluster_spec, "--stages", "2", "--targets", "worker-a,worker-b",
        "--data-plane", "cluster").stdout
    gate.ok("pipeline stages: stage-cluster -> 2 stage(s)" in cluster_plan,
            "cluster plan header")
    gate.ok("data plane: cluster " in cluster_plan, "cluster data plane")
    gate.ok("do not publish this set to the cluster task set" in cluster_plan,
            "cluster plan warns against SC task-set publish")
    gate.ok(
        "stage 0: task=stage-cluster-stage-0 target=worker-a transforms=0..1 "
        "source=topic:stage-cluster-in data_topic=stage-cluster-in "
        "sink=topic:stage-cluster-stage-0-out state=stage-cluster-stage-0-state"
        in cluster_plan, "cluster stage 0 line")
    gate.ok(
        "stage 1: task=stage-cluster-stage-1 target=worker-b transforms=2..3 "
        "source=group:stage-cluster-stage-0-out@stage-cluster-stage-1-group "
        "data_topic=stage-cluster-stage-0-out sink=topic:stage-cluster-out "
        "state=stage-cluster-stage-1-state" in cluster_plan,
        "cluster stage 1 group line")
    gate.ok(
        "generated topics: stage-cluster-stage-0-out, stage-cluster-stage-0-state, "
        "stage-cluster-stage-1-state" in cluster_plan, "cluster generated topics")
    gate.ok("stage groups: stage-cluster-stage-1-group" in cluster_plan,
            "cluster stage group list")
    cset, _ = stage_set(
        cluster_spec, "--stages", "2", "--targets", "worker-a,worker-b",
        "--data-plane", "cluster")
    c0 = cset["pipelines"][0]["spec"]["spec"]
    c1 = cset["pipelines"][1]["spec"]["spec"]
    gate.eq(c0["source"], {"type": "topic", "name": "stage-cluster-in",
                           "from": "beginning"}, "cluster stage 0 source")
    gate.eq(c0["sink"], {"type": "topic", "name": "stage-cluster-stage-0-out"},
            "cluster stage 0 relay sink")
    gate.eq(c1["source"], {"type": "group", "name": "stage-cluster-stage-0-out",
                           "group": "stage-cluster-stage-1-group"},
            "cluster stage 1 group source")
    gate.eq(c1["topic"], {"name": "stage-cluster-stage-0-out"},
            "cluster stage 1 data topic")
    gate.eq(c1["sink"], {"type": "topic", "name": "stage-cluster-out"},
            "cluster stage 1 original sink")
    cluster_set_file = write_json("cluster-set.json", cset)

    # ---- 5. two cluster workers + group resume ----------------------------
    gate.leg("two cluster workers run the stages on cluster topics/state; stage 1 resumes from its committed group offset")
    sc_port = pick_port()
    node_port = pick_port()
    sc_addr = f"127.0.0.1:{sc_port}"
    sc_dir = tmp / "sc"
    sc_dir.mkdir(parents=True, exist_ok=True)
    sc = spawn([exe, "sc", "--listen", sc_addr, "--data-dir", sc_dir], tmp / "sc.log")
    gate.ok(wait_port(sc_port), "control plane started")
    cplan = run_cli(["pipeline", "plan", "--remote", sc_addr, "--set",
                     "-f", cluster_set_file]).stdout
    gate.ok("pipeline stage-cluster-stage-0" in cplan and
            "pipeline stage-cluster-stage-1" in cplan,
            "SC plan --set lists both stage tasks read-only")
    node = spawn([exe, "spu", "--id", "n1", "--listen", f"127.0.0.1:{node_port}",
                  "--data-dir", tmp / "n1", "--sc", sc_addr], tmp / "n1.log")
    gate.ok(wait_port(node_port), "data node started")
    time.sleep(2)
    for topic in ["stage-cluster-in", "stage-cluster-out",
                  "stage-cluster-stage-0-out", "stage-cluster-stage-0-state",
                  "stage-cluster-stage-1-state"]:
        run_cli(["topic", "create", "--name", topic, "--partitions", "1",
                 "--replication-factor", "1", "--remote", sc_addr])
    time.sleep(1)

    def leader_of(topic):
        res = run_cli(["cluster", "leader", "--topic", topic, "--remote", sc_addr],
                      check=False)
        return res.stdout.strip()

    wait_until(lambda: leader_of("stage-cluster-in") != "", 10,
               what="input topic leader")
    wait_until(lambda: leader_of("stage-cluster-out") != "", 10,
               what="output topic leader")
    wait_until(lambda: leader_of("stage-cluster-stage-0-out") != "", 10,
               what="intermediate topic leader")
    in_leader = leader_of("stage-cluster-in")
    out_leader = leader_of("stage-cluster-out")
    mid_leader = leader_of("stage-cluster-stage-0-out")

    # The cluster stage set is applied to each worker's local data dir; the SC
    # task set stays empty (static local placement; data nodes must not adopt
    # the stage chains for their read path).
    wa, wb = tmp / "wa", tmp / "wb"
    for d in (wa, wb):
        d.mkdir(parents=True, exist_ok=True)
        run_cli(["pipeline", "apply", "--set", "-f", cluster_set_file,
                 "--data-dir", d])
    schedule_text = g.run([exe, "task", "schedule", "--remote", sc_addr],
                          check=False).stdout
    gate.ok("no task set is applied" in schedule_text,
            "the SC has no task set in static cluster placement")

    ra = spawn([exe, "runner", "--data-dir", wa, "--control", sc_addr,
                "--worker", "worker-a", "--cluster-data"], tmp / "cluster-ra.log")
    rb = spawn([exe, "runner", "--data-dir", wb, "--control", sc_addr,
                "--worker", "worker-b", "--cluster-data"], tmp / "cluster-rb.log")
    wait_until(lambda: has_run("stage-cluster-stage-0", "running") and
               has_run("stage-cluster-stage-1", "running"), 20,
               what="both stage tasks running")

    local_in.write_text(
        '{"k":"a","value":1}\n{"k":"a","value":2}\n{"k":"b","value":10}\n',
        encoding="utf-8",
    )
    run_cli(["produce", "--topic", "stage-cluster-in", "--file", local_in,
             "--remote", in_leader])
    want_first = want_local
    wait_until(lambda: len(consume_remote("stage-cluster-out", out_leader)) >= 3, 20,
               what="three cluster stage outputs")
    gate.eq(consume_remote("stage-cluster-out", out_leader), want_first,
            "cluster stage output matches the single-process transforms")
    ra_log = (tmp / "cluster-ra.log").read_text(encoding="utf-8", errors="ignore")
    rb_log = (tmp / "cluster-rb.log").read_text(encoding="utf-8", errors="ignore")
    gate.ok("started stage-cluster-stage-0" in ra_log and
            "stage-cluster-stage-1" not in ra_log,
            "cluster worker-a ran only stage 0")
    gate.ok("started stage-cluster-stage-1" in rb_log and
            "stage-cluster-stage-0" not in rb_log,
            "cluster worker-b ran only stage 1")

    group_name = "stage-cluster-stage-1-group"
    wait_until(lambda: group_line(group_name).endswith("commits=1"), 15,
               what="stage 1 group commit")
    gate.ok("members=1" in group_line(group_name),
            "stage 1 group has one member before the restart")

    # Stop stage 1 (worker-b). Stage 0 keeps running. One more input record
    # lands in the intermediate topic while stage 1 is down.
    stop_proc(rb)
    wait_until(lambda: "members=0" in group_line(group_name), 15,
               what="stage 1 group member to leave")
    local_in.write_text('{"k":"b","value":20}\n', encoding="utf-8")
    run_cli(["produce", "--topic", "stage-cluster-in", "--file", local_in,
             "--remote", in_leader])
    wait_until(lambda: len(consume_remote("stage-cluster-stage-0-out", mid_leader)) >= 4, 20,
               what="fourth intermediate record")
    gate.eq(consume_remote("stage-cluster-out", out_leader), want_first,
            "stage 1 is down: output stays at the first three rows")

    rb2 = spawn([exe, "runner", "--data-dir", wb, "--control", sc_addr,
                 "--worker", "worker-b", "--cluster-data"], tmp / "cluster-rb2.log")
    want_all = want_first + ['{"k":"b","value":20,"prev":10}']
    wait_until(lambda: len(consume_remote("stage-cluster-out", out_leader)) >= 4, 25,
               what="fourth output after stage 1 restart")
    gate.eq(consume_remote("stage-cluster-out", out_leader), want_all,
            "restarted stage 1 resumed at its committed group offset: exactly one new row, no replay")

    stop_proc(ra)
    stop_proc(rb2)
    stop_proc(node)
    stop_proc(sc)

    gate.finish()
finally:
    for p, handle in procs:
        try:
            stop_proc(p)
        finally:
            handle.close()
    shutil.rmtree(tmp, ignore_errors=True)
PY
