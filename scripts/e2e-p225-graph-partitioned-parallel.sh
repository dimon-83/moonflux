#!/bin/bash
# E2E-P225-GRAPH-PARTITIONED-PARALLEL: keyed partitioned graph execution.
#
# Opt-in `spec.graph.partitions` (1..16) runs N independent full graph
# instances ("lanes"). Without `partition_by`, a record's key bytes select the
# lane (empty key pins to lane 0); with `partition_by`, the mbel record
# expression's JSON text selects it (FNV-1a 64 modulo N). Every lane has its
# own state namespace `{state_scope}/part/{p}/dag/{node}` and barrier prefix,
# its own compiled stateful-node instances, and its own subset of join/as-of
# right records. Sinks are concatenated in lane order; counters/edge counters/
# `node_ms`/barrier-pending are aggregated across lanes.
#
#   1. CLI vocabulary: plan prints `graph partitioning:`, view exposes
#      `partitioning`, the graph diff reports `~ partitioning:`, apply/run
#      --name execute the partitioned graph; invalid partitions/partition_by
#      are refused by name (plan/apply/run), and the default graph output is
#      unchanged (no partitioning lines).
#   2. partition_by lane assignment: a,c (lane 0) then b,d (lane 1); row and
#      auto outputs are byte-identical; explicit columnar refuses partitioned
#      graphs by name with no output; partitions=1 keeps input order.
#   3. default record-key lanes: keyed topic-source records a,b,c,d come out
#      a,c,b,d; keyless file-source records all land in lane 0 in input order.
#   4. stateful lane isolation/persistence: per-lane analytic state rows under
#      /part/0 and /part/1 survive a second run; telemetry keeps one node_ms
#      entry per transform and aggregated state/counter figures.
#   5. barrier merge per-lane state: a held round under /part/1/3/ survives a
#      run boundary, releases on the next run within that lane, and pending is
#      aggregated across lanes at finish.
#   6. join/as-of extra sources are partitioned by the same rule (a join only
#      sees right records in its lane; join state is lane-scoped), and a
#      no-match DLQ envelope carries the lane scope while dropped/edge counters
#      aggregate across lanes.
#   7. MCP plan exposes `graph.partitioning`, matches CLI plan lines, refuses a
#      bad partition_by with the CLI path/words, applies the graph and runs it.
#   8. cluster plan/apply expose partitioning, refuse a bad partition_by at
#      the control plane without changing the revision, and keep read-only
#      plan semantics (unchanged/update + partitioning diff).
#
# Default unpartitioned graphs keep their old plan/view output, state layout
# and execution path; physical OS-thread/process parallelism and distributed
# stages are NOT part of this gate.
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
gate = g.Gate("e2e-p225-graph-partitioned-parallel.sh")
tmp = g.mkdtemp("p225-")
procs = []


def spawn(cmd, log_path):
    handle = open(log_path, "w", encoding="utf-8")
    p = subprocess.Popen([str(c) for c in cmd], stdout=handle, stderr=subprocess.STDOUT,
                         text=True)
    procs.append((p, handle))
    return p


def stop_proc(p):
    if p.poll() is None:
        p.terminate()
        try:
            p.wait(timeout=3)
        except subprocess.TimeoutExpired:
            p.kill()
            p.wait(timeout=3)


def wait_port(port, timeout=10.0):
    end = time.time() + timeout
    while time.time() < end:
        with socket.socket() as s:
            s.settimeout(0.2)
            if s.connect_ex(("127.0.0.1", port)) == 0:
                return True
        time.sleep(0.05)
    return False


def pick_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def write_doc(name, doc):
    path = tmp / name
    path.write_text(json.dumps(doc, indent=2), encoding="utf-8")
    return path


def write_jsonl(name, rows):
    path = tmp / name
    path.write_text("".join(json.dumps(r, separators=(",", ":")) + "\n" for r in rows),
                    encoding="utf-8")
    return path


def lines(path):
    if not path.exists():
        return []
    return [l for l in path.read_text(encoding="utf-8").splitlines() if l.strip()]


def telemetry(path):
    events = []
    for line in path.read_text(encoding="utf-8", errors="ignore").splitlines():
        try:
            doc = json.loads(line)
        except json.JSONDecodeError:
            continue
        if doc.get("event") == "pipeline_batch":
            events.append(doc)
    return events


def data_event(path, records_in):
    matches = [e for e in telemetry(path) if e.get("records_in") == records_in]
    if not matches:
        raise AssertionError(
            f"no pipeline_batch telemetry with records_in={records_in} in {path}: "
            f"{[e.get('records_in') for e in telemetry(path)]}"
        )
    return matches[0]


def consume(data_dir, topic, limit=80):
    res = g.run([exe, "consume", "--topic", topic, "--data-dir", data_dir,
                 "--limit", str(limit)])
    rows = []
    for line in res.stdout.splitlines():
        if not line.strip():
            continue
        parts = line.split("\t")
        if len(parts) < 4:
            continue
        rows.append((parts[2], parts[3]))
    return rows


def graph_doc(name, out_path, *, partitions=None, partition_by=None,
              source="file", source_path=None, topic=None, state=None,
              nodes=None, edges=None, on_no_match=None, dead_letter=None,
              extra_sources=None):
    if nodes is None:
        nodes = [
            {"id": "t", "kind": "transform", "transform": {
                "type": "mbel-record", "filter": "true",
                "project": {"k": "payload.k", "v": "payload.v"}}},
            {"id": "out", "kind": "sink", "sink": {"type": "file", "path": str(out_path)}},
        ]
    if edges is None:
        edges = [{"from": "$source", "to": "t"}, {"from": "t", "to": "out"}]
    spec = {
        "source": ({"type": "topic", "name": topic, "from": "beginning"}
                   if source == "topic"
                   else {"type": "file", "path": str(source_path)}),
        "topic": {"name": topic},
        "graph": {"edge_routing": "first-match", "nodes": nodes, "edges": edges},
    }
    if partitions is not None:
        spec["graph"]["partitions"] = partitions
    if partition_by is not None:
        spec["graph"]["partition_by"] = partition_by
    if on_no_match is not None:
        spec["graph"]["on_no_match"] = on_no_match
    if dead_letter is not None:
        spec["dead_letter"] = {"topic": dead_letter}
    if state is not None:
        spec["state"] = {"topic": state}
    if extra_sources is not None:
        spec["sources"] = extra_sources
    return {
        "apiVersion": "moonflux.io/v1alpha1",
        "kind": "Pipeline",
        "metadata": {"name": name},
        "spec": spec,
    }


def run_cli(args, check=True, env=None):
    return g.run([exe, *args], check=check, env=env)


def set_env():
    env = dict(os.environ)
    env["MOONFLUX_TELEMETRY"] = "1"
    return env


try:
    in_a = write_jsonl("in-a.jsonl", [
        {"k": "a", "v": 1}, {"k": "b", "v": 2},
        {"k": "c", "v": 3}, {"k": "d", "v": 4},
    ])
    want_order = ['{"k":"a","v":1}', '{"k":"c","v":3}',
                  '{"k":"b","v":2}', '{"k":"d","v":4}']
    want_input = ['{"k":"a","v":1}', '{"k":"b","v":2}',
                  '{"k":"c","v":3}', '{"k":"d","v":4}']

    # ---- 1. CLI vocabulary and validation ---------------------------------
    gate.leg("plan/view/diff/apply/run --name expose partitioning and invalid configs fail by name")
    leg1_data = tmp / "d-leg1"
    leg1_out = tmp / "leg1-out.jsonl"
    part = graph_doc("dag-part", leg1_out, partitions=2,
                     partition_by="payload.k", topic="dag-part-in",
                     source_path=in_a)
    part_file = write_doc("part.json", part)
    plain = graph_doc("dag-plain", tmp / "leg1-plain.jsonl", topic="dag-plain-in",
                      source_path=in_a)
    plain_file = write_doc("plain.json", plain)

    p1 = run_cli(["pipeline", "plan", "--file", part_file, "--data-dir", leg1_data])
    sem = ("semantics: delivery=at-least-once; exactly_once=unsupported; "
           "transactions=unsupported; leader_epoch=absent; topology=general-dag; "
           "branching=edge-routing; edge_routing=first-match; general_dag=supported; "
           "dag_atomicity=unsupported; extra_sources=0; sinks=1; outbox=off")
    gate.ok(sem in p1.stdout, "graph semantics line is unchanged")
    gate.ok("graph: routing=first-match; nodes=3; edges=2" in p1.stdout,
            "graph node/edge summary present")
    gate.ok("graph partitioning: partitions=2; by=payload.k" in p1.stdout,
            "plan prints the partitioning line")
    gate.ok("$.spec.graph.partitions" not in p1.stdout, "valid plan has no spec error")
    gate.ok(not (leg1_data / "topology.json").exists(), "plan writes nothing")

    pplain = run_cli(["pipeline", "plan", "--file", plain_file, "--data-dir", leg1_data])
    gate.ok("graph partitioning:" not in pplain.stdout,
            "unpartitioned plan prints no partitioning line")

    view = json.loads(run_cli(["pipeline", "view", "--file", part_file]).stdout)
    gate.eq(view["topology"], "general-dag", "view topology")
    gate.eq(view["partitioning"], {"partitions": 2, "by": "payload.k"},
            "view partitioning object")
    gate.eq(len(view["nodes"]), 3, "view nodes")
    plain_view = json.loads(run_cli(["pipeline", "view", "--file", plain_file]).stdout)
    gate.ok("partitioning" not in plain_view, "unpartitioned view has no partitioning key")

    applied = run_cli(["pipeline", "apply", "--file", part_file, "--data-dir", leg1_data])
    gate.ok("dag-part" in applied.stdout, "apply reports the task")
    listed = run_cli(["pipeline", "list", "--data-dir", leg1_data]).stdout
    gate.ok("dag-part" in listed, "list shows the partitioned task")
    run_cli(["pipeline", "run", "--name", "dag-part", "--data-dir", leg1_data])
    gate.eq(lines(leg1_out), want_order, "run --name executes lane-grouped output")

    changed = graph_doc("dag-part", tmp / "leg1-changed.jsonl", partitions=4,
                        partition_by="payload.v", topic="dag-part-in",
                        source_path=in_a)
    changed_file = write_doc("part-changed.json", changed)
    p2 = run_cli(["pipeline", "plan", "--file", changed_file, "--data-dir", leg1_data])
    gate.ok("graph partitioning: partitions=4; by=payload.v" in p2.stdout,
            "changed plan prints the new partitioning")
    gate.ok("~ partitioning: partitions=2; by=payload.k -> partitions=4; by=payload.v"
            in p2.stdout, "plan diff reports the partitioning change")

    bad_part = graph_doc("dag-bad-part", tmp / "bad-part.jsonl", partitions=0,
                         partition_by="payload.k", topic="dag-bad-part-in",
                         source_path=in_a)
    bad_part_file = write_doc("bad-part.json", bad_part)
    r = run_cli(["pipeline", "plan", "--file", bad_part_file, "--data-dir",
                 tmp / "d-bad-part"], check=False)
    gate.ok(r.returncode != 0 and "$.spec.graph.partitions" in r.stderr and
            "between 1 and 16" in r.stderr, "partitions=0 is refused with its path")

    only_by = graph_doc("dag-only-by", tmp / "only-by.jsonl", partition_by="payload.k",
                        topic="dag-only-by-in", source_path=in_a)
    only_by_file = write_doc("only-by.json", only_by)
    r = run_cli(["pipeline", "plan", "--file", only_by_file, "--data-dir",
                 tmp / "d-only-by"], check=False)
    gate.ok(r.returncode != 0 and "partition_by requires partitions >= 2" in r.stderr,
            "partition_by without lanes is refused")

    bad_expr = graph_doc("dag-bad-expr", tmp / "bad-expr.jsonl", partitions=2,
                         partition_by="payload.k >>> 1", topic="dag-bad-expr-in",
                         source_path=in_a)
    bad_expr_file = write_doc("bad-expr.json", bad_expr)
    bad_expr_data = tmp / "d-bad-expr"
    r = run_cli(["pipeline", "plan", "--file", bad_expr_file, "--data-dir",
                 bad_expr_data], check=False)
    gate.ok(r.returncode != 0 and "graph partition rejected" in r.stderr and
            "$.spec.graph.partition_by" in r.stderr,
            "plan refuses a bad partition_by expression")
    r = run_cli(["pipeline", "apply", "--file", bad_expr_file, "--data-dir",
                 bad_expr_data], check=False)
    gate.ok(r.returncode != 0 and "graph partition rejected" in r.stderr,
            "apply refuses a bad partition_by expression")
    gate.ok(not (bad_expr_data / "topology.json").exists(),
            "refused partitioned apply writes nothing")
    bad_expr_run_out = tmp / "bad-expr-out.jsonl"
    bad_expr_run = graph_doc("dag-bad-expr-run", bad_expr_run_out, partitions=2,
                             partition_by="payload.k >>> 1",
                             topic="dag-bad-expr-run-in", source_path=in_a)
    r = run_cli(["pipeline", "run", "--spec", write_doc("bad-expr-run.json", bad_expr_run),
                 "--data-dir", tmp / "d-bad-expr-run"], check=False)
    gate.ok(r.returncode != 0 and "partition_by" in r.stderr,
            "run refuses a bad partition_by expression")
    gate.ok(not bad_expr_run_out.exists(), "refused partitioned run writes no output")

    # ---- 2. lane assignment, engines and defaults -------------------------
    gate.leg("partition_by assigns lanes; row/auto match; explicit columnar refuses; partitions=1 is unchanged")
    docs = {}
    for eng, parts, by in [("row", 2, "payload.k"), ("auto", 2, "payload.k"),
                           ("col", 2, "payload.k"), ("one", 1, None)]:
        out = tmp / f"leg2-{eng}.jsonl"
        docs[eng] = graph_doc(f"dag-part2-{eng}", out, partitions=parts,
                              partition_by=by, topic=f"dag-part2-{eng}-in",
                              source_path=in_a)
        write_doc(f"leg2-{eng}.json", docs[eng])
    run_cli(["pipeline", "run", "--spec", tmp / "leg2-row.json", "--data-dir",
             tmp / "d-leg2-row", "--engine", "row"])
    auto = run_cli(["pipeline", "run", "--spec", tmp / "leg2-auto.json", "--data-dir",
                    tmp / "d-leg2-auto", "--engine", "auto"], env=set_env())
    (tmp / "leg2-auto.err").write_text(auto.stderr, encoding="utf-8")
    gate.eq(lines(tmp / "leg2-row.jsonl"), want_order, "row engine lane order")
    gate.eq(lines(tmp / "leg2-auto.jsonl"), want_order, "auto engine lane order")
    gate.eq((tmp / "leg2-row.jsonl").read_bytes(), (tmp / "leg2-auto.jsonl").read_bytes(),
            "row and auto outputs are byte-identical")
    r = run_cli(["pipeline", "run", "--spec", tmp / "leg2-col.json", "--data-dir",
                 tmp / "d-leg2-col", "--engine", "columnar"], check=False)
    gate.ok(r.returncode != 0 and "engine columnar:" in r.stderr and
            "partitioned graph execution" in r.stderr,
            "explicit columnar refuses partitioned graphs by name")
    gate.ok(not (tmp / "leg2-col.jsonl").exists(),
            "refused columnar run writes no output")
    run_cli(["pipeline", "run", "--spec", tmp / "leg2-one.json", "--data-dir",
             tmp / "d-leg2-one", "--engine", "auto"])
    gate.eq(lines(tmp / "leg2-one.jsonl"), want_input,
            "partitions=1 keeps input order")
    ev = data_event(tmp / "leg2-auto.err", 4)
    gate.eq(ev["records_out"], 4, "aggregated records_out")
    gate.eq(ev["dropped"], 0, "aggregated dropped")
    gate.eq(ev["edge_matches"], [4, 4], "aggregated edge_matches")
    gate.eq(ev["dropped_by_node"], [], "no dropped nodes")
    gate.eq(len(ev["node_ms"]), 1, "node_ms stays one entry per transform")

    # ---- 3. default record-key lanes + keyless lane 0 ----------------------
    gate.leg("record-key default lanes order keyed topic records; keyless file records stay in lane 0")
    keyless = graph_doc("dag-keyless", tmp / "leg3-keyless.jsonl", partitions=2,
                        topic="dag-keyless-in", source_path=in_a)
    run_cli(["pipeline", "run", "--spec", write_doc("leg3-keyless.json", keyless),
             "--data-dir", tmp / "d-leg3-keyless"])
    gate.eq(lines(tmp / "leg3-keyless.jsonl"), want_input,
            "empty record keys all land in lane 0 in input order")

    key_data = tmp / "d-leg3-key"
    keys = tmp / "leg3-keys.txt"
    keys.write_text('a:{"v":1}\nb:{"v":2}\nc:{"v":3}\nd:{"v":4}\n', encoding="utf-8")
    run_cli(["produce", "--topic", "dag-part-key-in", "--file", keys,
             "--key-separator", ":", "--data-dir", key_data])
    key_nodes = [
        {"id": "t", "kind": "transform", "transform": {
            "type": "mbel-record", "filter": "true", "project": {"v": "payload.v"}}},
        {"id": "out", "kind": "sink", "sink": {"type": "file", "path": str(tmp / "leg3-key.jsonl")}},
    ]
    key_doc = graph_doc("dag-part-key", tmp / "leg3-key.jsonl", partitions=2,
                        topic="dag-part-key-in", source="topic", nodes=key_nodes,
                        edges=[{"from": "$source", "to": "t"}, {"from": "t", "to": "out"}])
    key_spec = write_doc("leg3-key.json", key_doc)
    key_err = tmp / "leg3-key.err"
    p = spawn([exe, "pipeline", "run", "--spec", key_spec, "--data-dir", key_data], key_err)
    deadline = time.time() + 10
    want_key = ['{"v":1}', '{"v":3}', '{"v":2}', '{"v":4}']
    while time.time() < deadline:
        if len(lines(tmp / "leg3-key.jsonl")) >= 4 or p.poll() is not None:
            break
        time.sleep(0.05)
    stop_proc(p)
    gate.eq(lines(tmp / "leg3-key.jsonl"), want_key,
            "topic record keys select lanes (a,c then b,d)")

    # ---- 4. stateful lane isolation, persistence, telemetry ----------------
    gate.leg("stateful lanes keep isolated state keys across runs; telemetry aggregates per batch")
    leg4_data = tmp / "d-leg4"
    leg4_in = write_jsonl("leg4-in.jsonl", [{"k": "a", "value": 1}, {"k": "b", "value": 10}])
    lag_nodes = [
        {"id": "key", "kind": "transform", "transform": {
            "type": "mbel-record", "filter": "true", "key": "payload.k"}},
        {"id": "lag", "kind": "transform", "transform": {
            "type": "builtin", "operator": "std.analytic@1.0.0",
            "config": {"columns": [{"op": "lag", "field": "value", "offset": 1,
                                     "default": 0.0, "as": "prev"}]}}},
        {"id": "out", "kind": "sink", "sink": {"type": "file", "path": str(tmp / "leg4-out.jsonl")}},
    ]
    leg4_doc = graph_doc("dag-part-an", tmp / "leg4-out.jsonl", partitions=2,
                         partition_by="payload.k", topic="dag-part-an-in",
                         source_path=leg4_in, state="dag-part-an-state",
                         nodes=lag_nodes,
                         edges=[{"from": "$source", "to": "key"},
                                {"from": "key", "to": "lag"},
                                {"from": "lag", "to": "out"}])
    leg4_file = write_doc("leg4.json", leg4_doc)
    r1 = run_cli(["pipeline", "run", "--spec", leg4_file, "--data-dir", leg4_data],
                 env=set_env())
    (tmp / "leg4-r1.err").write_text(r1.stderr, encoding="utf-8")
    write_jsonl("leg4-in.jsonl", [{"k": "a", "value": 2}, {"k": "b", "value": 20}])
    r2 = run_cli(["pipeline", "run", "--spec", leg4_file, "--data-dir", leg4_data],
                 env=set_env())
    (tmp / "leg4-r2.err").write_text(r2.stderr, encoding="utf-8")
    gate.eq(lines(tmp / "leg4-out.jsonl"), [
        '{"k":"a","value":1,"prev":0}', '{"k":"b","value":10,"prev":0}',
        '{"k":"a","value":2,"prev":1}', '{"k":"b","value":20,"prev":10}',
    ], "per-lane state persists across runs and keeps lane order")
    state_rows = consume(leg4_data, "dag-part-an-state")
    state_keys = [k for k, _ in state_rows]
    gate.ok("__moonflux_op__/dag-part-an/part/0/dag/lag/0/a" in state_keys,
            "lane 0 state key for a")
    gate.ok("__moonflux_op__/dag-part-an/part/1/dag/lag/0/b" in state_keys,
            "lane 1 state key for b")
    gate.ok(not any(k.endswith("/a") and "/part/1/" in k for k in state_keys),
            "a never appears under lane 1")
    gate.ok(not any(k.endswith("/b") and "/part/0/" in k for k in state_keys),
            "b never appears under lane 0")
    ev4 = data_event(tmp / "leg4-r2.err", 2)
    gate.eq(ev4["records_out"], 2, "second run records_out")
    gate.eq(ev4["state_keys"], 2, "telemetry state_keys counts lane state")
    gate.ok(ev4["state_bytes"] > 0, "telemetry state_bytes is populated")
    gate.eq(len(ev4["node_ms"]), 2, "node_ms one entry per transform across lanes")
    gate.eq(ev4["edge_matches"], [2, 2, 2], "edge counters aggregate per batch")

    # ---- 5. barrier merge per-lane state -----------------------------------
    gate.leg("barrier merge holds lane-scoped rounds across runs and aggregates pending")
    leg5_data = tmp / "d-leg5"
    leg5_in = write_jsonl("leg5-in.jsonl", [{"k": "x", "kind": "a"}])
    bar_nodes = [
        {"id": "ka", "kind": "transform", "transform": {
            "type": "mbel-record", "filter": "true", "key": "payload.k"}},
        {"id": "kb", "kind": "transform", "transform": {
            "type": "mbel-record", "filter": "true", "key": "payload.k"}},
        {"id": "m", "kind": "merge", "mode": "barrier"},
        {"id": "out", "kind": "sink", "sink": {"type": "file", "path": str(tmp / "leg5-out.jsonl")}},
    ]
    leg5_doc = graph_doc("dag-part-bar2", tmp / "leg5-out.jsonl", partitions=2,
                         partition_by="payload.k", topic="dag-part-bar2-in",
                         source_path=leg5_in, state="dag-part-bar2-state",
                         nodes=bar_nodes,
                         edges=[{"from": "$source", "to": "ka", "when": "payload.kind == \"a\""},
                                {"from": "$source", "to": "kb", "when": "payload.kind == \"b\""},
                                {"from": "ka", "to": "m"}, {"from": "kb", "to": "m"},
                                {"from": "m", "to": "out"}])
    leg5_file = write_doc("leg5.json", leg5_doc)
    r5a = run_cli(["pipeline", "run", "--spec", leg5_file, "--data-dir", leg5_data],
                  env=set_env())
    (tmp / "leg5-r1.err").write_text(r5a.stderr, encoding="utf-8")
    gate.ok("graph: barrier merge pending 1 record(s) in 1 key(s) at finish (nodes: m=1/1)"
            in r5a.stderr, "run 1 reports the lane-held barrier pending")
    gate.eq(lines(tmp / "leg5-out.jsonl"), [], "run 1 releases nothing")
    state5 = [k for k, _ in consume(leg5_data, "dag-part-bar2-state")]
    gate.ok("__moonflux_host__/graph_merge/dag-part-bar2/part/1/3/eA==" in state5,
            "key x's held barrier round is under lane 1 with base64 key")
    ev5a = data_event(tmp / "leg5-r1.err", 1)
    gate.eq(ev5a["barrier_pending"],
            [{"node": "m", "index": 3, "keys": 1, "records": 1}],
            "telemetry reports the aggregated pending round")
    write_jsonl("leg5-in.jsonl", [{"k": "x", "kind": "b"}])
    r5b = run_cli(["pipeline", "run", "--spec", leg5_file, "--data-dir", leg5_data],
                  env=set_env())
    (tmp / "leg5-r2.err").write_text(r5b.stderr, encoding="utf-8")
    gate.eq(lines(tmp / "leg5-out.jsonl"), [
        '{"k":"x","kind":"a"}', '{"k":"x","kind":"b"}',
    ], "run 2 restores the lane 1 round and releases both branches in edge order")
    gate.ok("barrier merge pending" not in r5b.stderr,
            "no pending remains after the lane round completes")
    ev5b = data_event(tmp / "leg5-r2.err", 1)
    gate.eq(ev5b["records_out"], 2, "released round output count")
    gate.eq(ev5b["barrier_pending"], [], "pending clears after release")

    # ---- 6. join rights are partitioned; DLQ carries lane scope -------------
    gate.leg("join right records are partitioned into lanes; no-match DLQ carries lane scope and counters aggregate")
    j_left = write_jsonl("leg6-left.jsonl", [
        {"k": "a", "id": "x", "ts": 1000}, {"k": "b", "id": "y", "ts": 2000},
    ])
    j_right = write_jsonl("leg6-right.jsonl", [
        {"k": "b", "id": "x", "ts": 1500}, {"k": "a", "id": "y", "ts": 2500},
    ])
    join_nodes = [
        {"id": "j", "kind": "transform", "transform": {
            "type": "join", "right": "rights", "how": "inner", "window_ms": 5000,
            "left_time_field": "ts", "right_time_field": "ts",
            "time_format": "epoch_ms", "on": "left.payload.id == right.payload.id"}},
        {"id": "proj", "kind": "transform", "transform": {
            "type": "mbel-record", "project": {
                "l": "payload.left.id", "r": "payload.right.id",
                "lk": "payload.left.k", "rk": "payload.right.k"}}},
        {"id": "out", "kind": "sink", "sink": {"type": "file", "path": str(tmp / "leg6-join.jsonl")}},
    ]
    join_edges = [{"from": "$source", "to": "j"}, {"from": "j", "to": "proj"},
                  {"from": "proj", "to": "out"}]
    join_doc = graph_doc("dag-part-join", tmp / "leg6-join.jsonl", partitions=2,
                         partition_by="payload.k", topic="dag-part-join-in",
                         source_path=j_left, state="dag-part-join-state",
                         extra_sources={"rights": {"type": "file", "path": str(j_right)}},
                         nodes=join_nodes, edges=join_edges)
    join_file = write_doc("leg6-join.json", join_doc)
    run_cli(["pipeline", "run", "--spec", join_file, "--data-dir", tmp / "d-leg6-unaligned"])
    gate.eq(lines(tmp / "leg6-join.jsonl"), [],
            "left a/lane0 cannot see right b/lane1: joins are lane-local")
    join_state = [k for k, _ in consume(tmp / "d-leg6-unaligned", "dag-part-join-state")]
    gate.ok(any("/part/0/dag/j/" in k for k in join_state) and
            any("/part/1/dag/j/" in k for k in join_state),
            "join state is loaded/scoped per lane")

    write_jsonl("leg6-left.jsonl", [
        {"k": "a", "id": "x", "ts": 1000}, {"k": "b", "id": "y", "ts": 2000},
    ])
    write_jsonl("leg6-right.jsonl", [
        {"k": "a", "id": "x", "ts": 1500}, {"k": "b", "id": "y", "ts": 2500},
    ])
    join_out2 = tmp / "leg6-join-aligned.jsonl"
    join_doc2 = graph_doc("dag-part-join2", join_out2, partitions=2,
                          partition_by="payload.k", topic="dag-part-join2-in",
                          source_path=j_left, state="dag-part-join2-state",
                          extra_sources={"rights": {"type": "file", "path": str(j_right)}},
                          nodes=[
                              {"id": "j", "kind": "transform", "transform": {
                                  "type": "join", "right": "rights", "how": "inner",
                                  "window_ms": 5000, "left_time_field": "ts",
                                  "right_time_field": "ts", "time_format": "epoch_ms",
                                  "on": "left.payload.id == right.payload.id"}},
                              {"id": "proj", "kind": "transform", "transform": {
                                  "type": "mbel-record", "project": {
                                      "l": "payload.left.id", "r": "payload.right.id",
                                      "lk": "payload.left.k", "rk": "payload.right.k"}}},
                              {"id": "out", "kind": "sink", "sink": {
                                  "type": "file", "path": str(join_out2)}},
                          ],
                          edges=join_edges)
    run_cli(["pipeline", "run", "--spec", write_doc("leg6-join2.json", join_doc2),
             "--data-dir", tmp / "d-leg6-aligned"])
    gate.eq(lines(join_out2), [
        '{"l":"x","r":"x","lk":"a","rk":"a"}',
        '{"l":"y","r":"y","lk":"b","rk":"b"}',
    ], "aligned left/right records match within their lane in lane order")

    dlq_in = write_jsonl("leg6-dlq-in.jsonl", [
        {"k": "a", "keep": False, "v": 1}, {"k": "b", "keep": True, "v": 2},
    ])
    dlq_nodes = [
        {"id": "t", "kind": "transform", "transform": {
            "type": "mbel-record", "filter": "true",
            "project": {"k": "payload.k", "v": "payload.v"}}},
        {"id": "out", "kind": "sink", "sink": {"type": "file", "path": str(tmp / "leg6-dlq-out.jsonl")}},
    ]
    dlq_doc = graph_doc("dag-part-dlq", tmp / "leg6-dlq-out.jsonl", partitions=2,
                        partition_by="payload.k", topic="dag-part-dlq-in",
                        source_path=dlq_in, dead_letter="dag-part-dlq-dlq",
                        on_no_match="dead_letter", nodes=dlq_nodes,
                        edges=[{"from": "$source", "to": "t", "when": "payload.keep == true"},
                               {"from": "t", "to": "out"}])
    r6 = run_cli(["pipeline", "run", "--spec", write_doc("leg6-dlq.json", dlq_doc),
                  "--data-dir", tmp / "d-leg6-dlq"], env=set_env())
    (tmp / "leg6-dlq.err").write_text(r6.stderr, encoding="utf-8")
    gate.eq(lines(tmp / "leg6-dlq-out.jsonl"), ['{"k":"b","v":2}'],
            "only the lane 1 record matches the route")
    dlq_rows = consume(tmp / "d-leg6-dlq", "dag-part-dlq-dlq")
    gate.eq(len(dlq_rows), 1, "one no-match DLQ record")
    dlq_env = json.loads(dlq_rows[0][1])
    gate.eq(dlq_env["pipeline"], "dag-part-dlq/part/0/dag/$source",
            "no-match DLQ carries the lane-scoped node scope")
    gate.eq(dlq_env["node"], "$source", "DLQ node id")
    gate.eq(dlq_env["reason"], "no_matching_edge", "DLQ reason")
    ev6 = data_event(tmp / "leg6-dlq.err", 2)
    gate.eq(ev6["dropped"], 1, "dropped aggregates across lanes")
    gate.eq(ev6["dropped_by_node"],
            [{"node": "$source", "index": 0, "count": 1}], "per-node dropped count")
    gate.eq(ev6["edge_matches"], [1, 1], "edge matches aggregate across lanes")
    gate.eq(ev6["edge_rejections"], [1, 0], "edge rejections aggregate across lanes")
    gate.eq(ev6["edge_drops"], [1, 0], "edge drops aggregate across lanes")
    gate.eq(ev6["dead_letters"], 1, "DLQ count in telemetry")
    gate.eq(ev6["records_out"], 1, "records_out aggregates across lanes")

    # ---- 7. MCP exposure and validation ------------------------------------
    gate.leg("MCP plan exposes partitioning, equals CLI lines, refuses bad partition_by, applies and runs")
    mcp_data = tmp / "d-mcp"
    mcp_doc = graph_doc("mcp-part", tmp / "mcp-out.jsonl", partitions=2,
                        partition_by="payload.k", topic="mcp-part-in",
                        source_path=in_a)
    mcp_plan = g.probe_stdio(exe, mcp_data, [
        {"id": 1, "method": "tools/call",
         "params": {"name": "moonflux_pipeline_plan", "arguments": {"spec": mcp_doc}}},
    ])[0]
    plan_data = g.result_payload(mcp_plan)["data"]
    gate.eq(plan_data["graph"]["partitioning"], {"partitions": 2, "by": "payload.k"},
            "MCP graph partitioning object")
    gate.ok("graph partitioning: partitions=2; by=payload.k" in plan_data["plan"],
            "MCP plan text carries partitioning")
    cli_out = run_cli(["pipeline", "plan", "--file", write_doc("mcp-part.json", mcp_doc),
                       "--data-dir", mcp_data]).stdout
    gate.eq(plan_data["plan"][1:],
            [l for l in cli_out.splitlines()[1:] if l.strip()],
            "MCP plan lines equal CLI plan lines")
    gate.ok(not (mcp_data / "topology.json").exists(), "MCP plan writes nothing")
    bad_mcp = copy.deepcopy(mcp_doc)
    bad_mcp["metadata"]["name"] = "mcp-part-bad"
    bad_mcp["spec"]["graph"]["partition_by"] = "payload.k >>> 1"
    bad_resp = g.probe_stdio(exe, mcp_data, [
        {"id": 2, "method": "tools/call",
         "params": {"name": "moonflux_pipeline_plan", "arguments": {"spec": bad_mcp}}},
    ])[0]
    bad_err = g.tool_call_error(bad_resp)
    gate.eq(bad_err["code"], "bad-value", "MCP bad partition_by code")
    gate.eq(bad_err["path"], "$.spec.graph.partition_by", "MCP bad partition_by path")
    gate.ok("graph partition rejected" in bad_err["message"] and
            "$.spec.graph.partition_by" in bad_err["message"],
            "MCP bad partition_by message uses CLI words")
    app_resp = g.probe_stdio(exe, mcp_data, [
        {"id": 3, "method": "tools/call",
         "params": {"name": "moonflux_pipeline_apply", "arguments": {
             "spec": mcp_doc, "plan_id": plan_data["plan_id"], "confirm": True}}},
    ], flags=("--allow-write",))[0]
    applied_mcp = g.result_payload(app_resp)["data"]
    gate.eq(applied_mcp["action"], "added", "MCP partitioned apply action")
    gate.eq(applied_mcp["nodes"], 3, "MCP partitioned apply nodes")
    gate.eq(applied_mcp["edges"], 2, "MCP partitioned apply edges")
    stored = json.loads((mcp_data / "topology.json").read_text(encoding="utf-8"))
    stored_graph = stored["pipelines"][0]["spec"]["spec"]["graph"]
    gate.eq(stored_graph["partitions"], 2, "stored graph partitions")
    gate.eq(stored_graph["partition_by"], "payload.k", "stored graph partition_by")
    run_cli(["pipeline", "run", "--name", "mcp-part", "--data-dir", mcp_data])
    gate.eq(lines(tmp / "mcp-out.jsonl"), want_order,
            "MCP-applied partitioned graph runs with lane order")

    # ---- 8. cluster plan/apply exposure and validation ---------------------
    gate.leg("cluster plan/apply expose partitioning and refuse bad partition_by without moving the revision")
    sc_port = pick_port()
    sc_addr = f"127.0.0.1:{sc_port}"
    sc_dir = tmp / "sc"
    sc_dir.mkdir(parents=True, exist_ok=True)
    sc_proc = spawn([exe, "sc", "--listen", sc_addr, "--data-dir", sc_dir],
                    tmp / "sc.log")
    gate.ok(wait_port(sc_port), "control plane started")
    cp_doc = graph_doc("dag-part-cp", tmp / "cp-out.jsonl", partitions=2,
                       partition_by="payload.k", topic="dag-part-cp-in",
                       source_path=in_a)
    cp_file = write_doc("cp.json", cp_doc)
    cp_plan = run_cli(["pipeline", "plan", "--remote", sc_addr, "-f", cp_file])
    gate.ok("graph partitioning: partitions=2; by=payload.k" in cp_plan.stdout,
            "cluster plan prints partitioning")
    gate.ok("pipeline dag-part-cp (cluster; add)" in cp_plan.stdout,
            "cluster plan sees an add")
    gate.ok("cluster_revision=0" in cp_plan.stdout, "cluster plan base revision")
    bad_cp = copy.deepcopy(cp_doc)
    bad_cp["metadata"]["name"] = "dag-part-cp-bad"
    bad_cp["spec"]["topic"]["name"] = "dag-part-cp-bad-in"
    bad_cp["spec"]["graph"]["partition_by"] = "payload.k >>> 1"
    bad_cp_file = write_doc("cp-bad.json", bad_cp)
    bad_plan = run_cli(["pipeline", "plan", "--remote", sc_addr, "-f", bad_cp_file],
                       check=False)
    combined = bad_plan.stdout + bad_plan.stderr
    gate.ok(bad_plan.returncode != 0 and "graph partition rejected" in combined and
            "$.spec.graph.partition_by" in combined,
            "control plane refuses bad partition_by at plan time")
    cp_plan2 = run_cli(["pipeline", "plan", "--remote", sc_addr, "-f", cp_file])
    gate.ok("cluster_revision=0" in cp_plan2.stdout,
            "bad cluster plan did not move the revision")
    run_cli(["pipeline", "apply", "--remote", sc_addr, "-f", cp_file])
    cp_list = run_cli(["pipeline", "list", "--remote", sc_addr]).stdout
    gate.ok("dag-part-cp" in cp_list, "cluster list shows the partitioned task")
    cp_unchanged = run_cli(["pipeline", "plan", "--remote", sc_addr, "-f", cp_file])
    gate.ok("pipeline dag-part-cp (cluster; unchanged)" in cp_unchanged.stdout and
            "cluster_revision=1" in cp_unchanged.stdout,
            "applied partitioned task plans as unchanged at revision 1")
    changed_cp = copy.deepcopy(cp_doc)
    changed_cp["spec"]["graph"]["partitions"] = 4
    changed_cp["spec"]["graph"]["partition_by"] = "payload.v"
    changed_cp_file = write_doc("cp-changed.json", changed_cp)
    cp_changed = run_cli(["pipeline", "plan", "--remote", sc_addr, "-f", changed_cp_file])
    gate.ok("pipeline dag-part-cp (cluster; update)" in cp_changed.stdout and
            "~ partitioning: partitions=2; by=payload.k -> partitions=4; by=payload.v"
            in cp_changed.stdout and "cluster_revision=1" in cp_changed.stdout,
            "changed partitioning plans as an update without writing")
    bad_apply = run_cli(["pipeline", "apply", "--remote", sc_addr, "-f", bad_cp_file],
                        check=False)
    combined = bad_apply.stdout + bad_apply.stderr
    gate.ok(bad_apply.returncode != 0 and "graph partition rejected" in combined,
            "control plane refuses bad partition_by at apply time")
    cp_after = run_cli(["pipeline", "plan", "--remote", sc_addr, "-f", cp_file])
    gate.ok("cluster_revision=1" in cp_after.stdout,
            "refused cluster apply did not move the revision")
    stop_proc(sc_proc)

    gate.finish()
finally:
    for p, handle in procs:
        stop_proc(p)
        handle.close()
    shutil.rmtree(tmp, ignore_errors=True)
PY
