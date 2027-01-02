#!/bin/bash
# E2E-P227-FLOW-DAG-OPERATOR: W3 FlowSpec DAG + E2 operator rules.
#
#   1. E2 operator rules end to end: dedupe/counter/analytic/timeseries each
#      run as a `kind:"operator"` FlowSpec rule with key_ttl (idle watermark),
#      `when` filtering before the operator, TTL tombstones and restart after
#      expiry (dedupe re-emits, counter/analytic restart at 1, timeseries
#      restarts with a null rate), while the result topics stay ordered.
#   2. E2 refusals + capability query: unknown/non-keyed/TTL-less operators,
#      owned config keys, non-object config, emits/schema/key errors, invalid
#      operator/key_ttl/rule fields, source key shape; operator describe and
#      the catalog show `state.ttl`; an invalid operator config is refused at
#      apply (no task stored, no output).
#   3. FlowSpec DAG end to end: one `dagflow` task over a file source; branch
#      from $source, edge `when` routing, rule chains, union merge, result
#      sinks and per-node graph state; `flow plan` shows dag/nodes/edges and
#      `flow apply`/`flow run` execute the single spec.graph task.
#   4. DAG policy: first-match routing to two branches and on_no_match=
#      dead_letter writes unmatched records to dead_letter.topic with the
#      graph no-match envelope.
#   5. DAG refusals: cycles, unknown/duplicate/missing edges, steps+dag,
#      result_bus+dag, partitions, on_no_match without DLQ, rule input
#      mismatch, invalid edge conditions at plan/apply; nothing is written.
#   6. MCP flow plan/apply for a DAG: plan exposes dag nodes/edges/rules and
#      is read-only; plan_id/confirm/stale; apply equals CLI task set and the
#      applied flow runs; bad edge conditions are refused with CLI wording.
#
# Boundaries: E2 accepts only catalog keyed stateful operators with
# state.ttl=true; FlowSpec DAG is one non-atomic spec.graph task (row graph
# runtime, auto falls back, columnar rejects), refuses result_bus/steps/
# partitions/stage distribution, uses execution.state.topic (not -r<i>) with
# per-node {state_scope}/dag/{node} state; no editor rendering, no EOS/atomic
# claims, at-least-once. This gate does not bump the version.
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
import subprocess
import sys
import time

ROOT = pathlib.Path(os.environ["MOONFLUX_ROOT"])
sys.path.insert(0, str(ROOT / "scripts"))
import mcp_gate_common as g

exe = g.EXE
gate = g.Gate("e2e-p227-flow-dag-operator.sh")
tmp = g.mkdtemp("p227-")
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


def wait_until(fn, timeout=25.0, interval=0.1, what="condition"):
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


def run_cli(args, check=True):
    return g.run([exe, *args], timeout=60, check=check)


def write_json(name, obj):
    path = tmp / name
    path.write_text(json.dumps(obj, indent=2) + "\n", encoding="utf-8")
    return path


def combine(p):
    return (p.stdout or "") + (p.stderr or "")


def consume(topic, data_dir):
    p = run_cli(["consume", "--topic", topic, "--data-dir", str(data_dir),
                 "--from", "0"], check=False)
    rows = []
    if p.returncode != 0:
        return rows
    for line in p.stdout.splitlines():
        if not line.strip():
            continue
        parts = line.split("\t")
        if len(parts) < 4:
            continue
        rows.append({"offset": parts[0], "ts": parts[1], "key": parts[2],
                     "value": "\t".join(parts[3:])})
    return rows


def decoded(rows):
    out = []
    for r in rows:
        try:
            out.append(json.loads(r["value"]))
        except Exception:
            out.append(r["value"])
    return out


def plan_and_apply(flow, name, data_dir, expect_plan=None):
    path = write_json(name + ".json", flow)
    plan = run_cli(["flow", "plan", "--file", str(path)])
    if expect_plan is not None:
        gate.ok(expect_plan in plan.stdout, f"plan output missing {expect_plan!r}")
    applied = run_cli(["flow", "apply", "--file", str(path),
                       "--data-dir", str(data_dir)])
    return path, plan.stdout, applied.stdout


def expect_plan_fail(flow, needle, name):
    path = write_json(name + ".json", flow)
    p = run_cli(["flow", "plan", "--file", str(path)], check=False)
    gate.ok(p.returncode != 0, f"{name}: invalid flow was accepted at plan")
    gate.ok(needle in combine(p), f"{name}: refusal does not name {needle!r}: {combine(p)[:600]}")
    ap = run_cli(["flow", "apply", "--file", str(path), "--data-dir", str(tmp / (name + "-d"))],
                 check=False)
    gate.ok(ap.returncode != 0, f"{name}: invalid flow was accepted at apply")
    gate.ok(needle in combine(ap), f"{name}: apply refusal does not name {needle!r}")
    gate.ok(not (tmp / (name + "-d") / "topology.json").exists(),
            f"{name}: refused apply wrote topology.json")
    return p


E2_SCHEMA_SAMPLE = {
    "fields": {"dev": {"type": "string"}, "ts": {"type": "datetime"},
               "value": {"type": "float"}}
}
E2_SCHEMA_OUT = {
    "key": "dev",
    "fields": {"dev": {"type": "string"}, "ts": {"type": "datetime"},
               "value": {"type": "float"}, "prev": {"type": "float"},
               "count": {"type": "int"}, "c": {"type": "int"}, "r": {"type": "float"}},
}


def e2_single_flow(op, config=None, key_ttl="1000ms", when=None, emits="Counted",
                   result_extra=None, source_extra=None, rule_extra=None):
    rule = {"kind": "operator", "input": "samples", "operator": op,
            "config": {} if config is None else config, "emits": {"schema": emits}}
    if key_ttl is not None:
        rule["key_ttl"] = key_ttl
    if when is not None:
        rule["when"] = when
    if rule_extra:
        rule.update(rule_extra)
    source = {"connector": {"type": "file", "path": str(tmp / "e2-in.jsonl")},
              "schema": "Sample", "key": ["dev"], "eventTime": "ts",
              "timeFormat": "epoch_ms"}
    if source_extra:
        source.update(source_extra)
    result = {"schema": emits, "key": "dev",
              "store": [{"type": "topic", "name": "p227-single.out"}]}
    if result_extra:
        result.update(result_extra)
    return {
        "version": 1, "id": "p227-single", "mode": "stream",
        "schemas": {"Sample": E2_SCHEMA_SAMPLE,
                    "Counted": {"key": "dev", "fields": {"dev": {"type": "string"}, "count": {"type": "int"}}},
                    "Out": E2_SCHEMA_OUT},
        "sources": {"samples": source},
        "rules": {"counted": rule},
        "steps": [{"id": "counted-out", "rule": "counted"}],
        "results": {"counted-out": result},
        "execution": {"state": {"topic": "p227-single.state"}},
    }


def e2_topic_flow(flow_id, op, config, when=None):
    rule = {"kind": "operator", "input": "samples", "operator": op,
            "config": config, "key_ttl": "1000ms", "emits": {"schema": "Out"}}
    if when is not None:
        rule["when"] = when
    short = flow_id.removeprefix("p227-e2-")
    return {
        "version": 1, "id": flow_id, "mode": "stream",
        "schemas": {"Sample": E2_SCHEMA_SAMPLE, "Out": E2_SCHEMA_OUT},
        "sources": {"samples": {
            "connector": {"type": "topic", "name": "p227-e2-in", "from": "beginning"},
            "schema": "Sample", "key": ["dev"], "eventTime": "ts",
            "timeFormat": "epoch_ms"}},
        "rules": {"counted": rule},
        "steps": [{"id": "counted-out", "rule": "counted"}],
        "results": {"counted-out": {"schema": "Out", "key": "dev",
                                    "store": [{"type": "topic", "name": f"p227.e2.{short}.out"}]}},
        "watermark": {"idle_ms": 200},
        "execution": {"state": {"topic": f"p227.e2.{short}.state"}},
    }


try:
    # ------------------------------------------------------------------
    # 1. E2 operator rules end to end (four operators with TTL)
    # ------------------------------------------------------------------
    gate.leg("E2 operator rules: dedupe/counter/analytic/timeseries with key_ttl, when, tombstones and restart after expiry")
    op_specs = [
        ("dedupe", "std.dedupe@1.0.0", {"late": "drop"}, "payload.value > 0"),
        ("counter", "std.counter@1.0.0", {"late": "drop"}, None),
        ("analytic", "std.analytic@1.0.0",
         {"columns": [{"op": "acc_count", "field": "value", "as": "c"}]}, None),
        ("timeseries", "std.timeseries@1.0.0",
         {"columns": [{"op": "rate", "field": "value", "as": "r"}]}, None),
    ]
    dirs = {}
    for short, op, config, when in op_specs:
        d = tmp / f"e2d-{short}"
        dirs[short] = d
        flow_id = f"p227-e2-{short}"
        flow = e2_topic_flow(flow_id, op, config, when=when)
        f = write_json(f"e2-{short}.json", flow)
        plan = run_cli(["flow", "plan", "--file", str(f)]).stdout
        gate.ok(f"{op} -> builtin" in plan, f"plan does not resolve {op} as builtin")
        gate.ok('"key_ttl_ms":1000' in plan and '"time_field":"ts"' in plan,
                f"{short}: plan config lacks injected key_ttl_ms/time_field")
        gate.ok(f"state       p227.e2.{short}.state" in plan,
                f"{short}: state topic missing from plan")
        gate.ok("dag         " not in plan, "single-rule flow must not print dag lines")
        gate.ok(not (d / "topology.json").exists(), "flow plan wrote topology.json")
        apply_out = run_cli(["flow", "apply", "--file", str(f), "--data-dir", str(d)]).stdout
        gate.ok("revision 1" in apply_out, f"{short}: flow apply did not report revision 1")
    in1 = tmp / "e2-in1.jsonl"
    in1.write_text("\n".join(json.dumps(x) for x in [
        {"dev": "a", "ts": 1000, "value": 1},
        {"dev": "a", "ts": 1500, "value": 2},
        {"dev": "b", "ts": 1000, "value": 5},
        {"dev": "n", "ts": 1000, "value": -1},
    ]) + "\n", encoding="utf-8")
    in2 = tmp / "e2-in2.jsonl"
    in2.write_text(json.dumps({"dev": "a", "ts": 3000, "value": 3}) + "\n", encoding="utf-8")
    for short in ("dedupe", "counter", "analytic", "timeseries"):
        run_cli(["produce", "--topic", "p227-e2-in", "--file", str(in1),
                 "--data-dir", str(dirs[short])])
    runners = []
    for short, _, _, _ in op_specs:
        log = tmp / f"e2-{short}-run.log"
        runners.append(spawn([exe, "flow", "run", "--name", f"p227-e2-{short}",
                              "--data-dir", dirs[short], "--cli", exe], log))
    try:
        wait_until(lambda: (len(consume("p227.e2.dedupe.out", dirs["dedupe"])) >= 2
                            and len(consume("p227.e2.counter.out", dirs["counter"])) >= 4
                            and len(consume("p227.e2.analytic.out", dirs["analytic"])) >= 4
                            and len(consume("p227.e2.timeseries.out", dirs["timeseries"])) >= 4),
                   what="initial E2 operator outputs")
        state_topics = [(short, f"p227.e2.{short}.state") for short, _, _, _ in op_specs]
        wait_until(lambda: all(
            any(r["value"] == "" for r in consume(t, dirs[short]))
            for short, t in state_topics),
            what="TTL tombstones in all four state topics")
        for short in ("dedupe", "counter", "analytic", "timeseries"):
            run_cli(["produce", "--topic", "p227-e2-in", "--file", str(in2),
                     "--data-dir", str(dirs[short])])
        def post_ready():
            a = consume("p227.e2.dedupe.out", dirs["dedupe"])
            b = consume("p227.e2.counter.out", dirs["counter"])
            c = consume("p227.e2.analytic.out", dirs["analytic"])
            d = consume("p227.e2.timeseries.out", dirs["timeseries"])
            if len(a) < 3 or len(b) < 5 or len(c) < 5 or len(d) < 5:
                return False
            b_a = [r["value"] for r in b if r["key"] == "a"]
            c_a = [x.get("c") for x in decoded(c) if isinstance(x, dict) and x.get("dev") == "a"]
            d_a = [x for x in decoded(d) if isinstance(x, dict) and x.get("dev") == "a"]
            return (b_a == ["1", "2", "1"] and c_a == [1, 2, 1]
                    and len(d_a) == 3 and d_a[-1].get("r") is None)
        wait_until(post_ready, what="post-expiry restarts for all four operators")
        # Final assertions.
        out_a = consume("p227.e2.dedupe.out", dirs["dedupe"])
        gate.eq([r["key"] for r in out_a], ["a", "b", "a"],
                "dedupe: when skipped n, b first, TTL re-emitted a")
        out_a_vals = decoded(out_a)
        gate.eq(out_a_vals[0].get("ts"), 1000, "dedupe first a ts")
        gate.eq(out_a_vals[2].get("ts"), 3000, "dedupe post-expiry a ts")
        out_b = consume("p227.e2.counter.out", dirs["counter"])
        gate.eq([r["value"] for r in out_b if r["key"] == "a"], ["1", "2", "1"],
                "counter: a restarts at 1 after TTL")
        out_c = decoded(consume("p227.e2.analytic.out", dirs["analytic"]))
        gate.eq([x.get("c") for x in out_c if x.get("dev") == "a"], [1, 2, 1],
                "analytic: acc_count restarts at 1 after TTL")
        out_d = [x for x in decoded(consume("p227.e2.timeseries.out", dirs["timeseries"]))
                 if x.get("dev") == "a"]
        gate.eq(len(out_d), 3, "timeseries: a has 3 rows")
        gate.ok(out_d[0].get("r") is None, "timeseries first sample has null rate")
        gate.eq(out_d[1].get("r"), 2, "timeseries second sample rate = 2/s")
        gate.ok(out_d[2].get("r") is None, "timeseries post-expiry sample restarts with null rate")
        for short, t in state_topics:
            rows = consume(t, dirs[short])
            gate.ok(any(r["value"] == "" for r in rows), f"{t}: no tombstone after TTL")
        # Real values are not invented for skipped rows: n never reached dedupe.
        gate.ok(all(x.get("dev") != "n" for x in decoded(out_a)),
                "dedupe saw a `when`-filtered record")
    finally:
        for rp in runners:
            stop_proc(rp)

    # ------------------------------------------------------------------
    # 2. E2 refusals + capability query
    # ------------------------------------------------------------------
    gate.leg("E2 refusals: catalog/TTL capability, owned config, emits/schema/key and source key; describe exposes state.ttl")
    desc = run_cli(["operator", "describe", "--operator", "std.counter@1.0.0"]).stdout
    gate.ok("state       keyed=true; encodingVersion=2; ttl=supported" in desc,
            f"counter describe state line missing: {desc[:400]}")
    desc = run_cli(["operator", "describe", "--operator", "std.balance@1.0.0"]).stdout
    gate.ok("state       keyed=true; encodingVersion=1; ttl=unsupported" in desc,
            f"balance describe state line missing: {desc[:400]}")
    desc = run_cli(["operator", "describe", "--operator", "std.upper@1.0.0"]).stdout
    gate.ok("state       keyed=false; encodingVersion=0; ttl=unsupported" in desc,
            f"upper describe state line missing: {desc[:400]}")
    expect_plan_fail(e2_single_flow("std.counter@9.9.9"), "unknown operator 'std.counter@9.9.9'", "e2-unknown")
    expect_plan_fail(e2_single_flow("std.upper@1.0.0"), "is not a keyed stateful catalog operator", "e2-nonkeyed")
    expect_plan_fail(e2_single_flow("std.balance@1.0.0"), "does not declare TTL support (state.ttl=true)", "e2-nottl")
    expect_plan_fail(e2_single_flow("std.counter"), "operator must be a catalog id@version", "e2-novers")
    expect_plan_fail(e2_single_flow("std.counter@1.0.0", config={"key_ttl_ms": 1000}),
                     "config must not set 'key_ttl_ms'", "e2-cfg-ttl")
    expect_plan_fail(e2_single_flow("std.counter@1.0.0", config={"time_field": "ts"}),
                     "config must not set 'time_field'", "e2-cfg-time")
    expect_plan_fail(e2_single_flow("std.counter@1.0.0", config={"time_format": "epoch_ms"}),
                     "config must not set 'time_format'", "e2-cfg-fmt")
    bad = e2_single_flow("std.counter@1.0.0")
    bad["rules"]["counted"]["config"] = []
    expect_plan_fail(bad, "config must be an object", "e2-cfg-type")
    bad = e2_single_flow("std.counter@1.0.0")
    del bad["rules"]["counted"]["emits"]
    expect_plan_fail(bad, "emits", "e2-no-emits")
    expect_plan_fail(e2_single_flow("std.counter@1.0.0", emits="Nope"),
                     "unknown schema 'Nope'", "e2-bad-schema")
    bad = e2_single_flow("std.counter@1.0.0", emits="Counted")
    bad["results"]["counted-out"]["schema"] = "Sample"
    expect_plan_fail(bad, "must match the schema emitted by rule", "e2-result-schema")
    bad = e2_single_flow("std.counter@1.0.0", emits="Counted")
    bad["results"]["counted-out"]["key"] = "nope"
    expect_plan_fail(bad, "key field 'nope' is not in schema", "e2-result-key")
    expect_plan_fail(e2_single_flow("std.counter@1.0.0", key_ttl="bogus"),
                     "duration must be", "e2-bad-ttl")
    expect_plan_fail(e2_single_flow("std.counter@1.0.0", key_ttl=0),
                     "must be a positive millisecond count", "e2-zero-ttl")
    bad = e2_single_flow("std.counter@1.0.0")
    bad["rules"]["counted"]["late"] = "drop"
    expect_plan_fail(bad, "unknown field late", "e2-rule-field")
    bad = e2_single_flow("std.counter@1.0.0")
    del bad["sources"]["samples"]["key"]
    expect_plan_fail(bad, "sources.samples.key", "e2-no-key")
    bad = e2_single_flow("std.counter@1.0.0")
    bad["sources"]["samples"]["key"] = ["dev", "ts"]
    expect_plan_fail(bad, "M1 supports exactly one key field", "e2-multi-key")
    bad = e2_single_flow("std.counter@1.0.0")
    del bad["sources"]["samples"]["eventTime"]
    expect_plan_fail(bad, "sources.samples.eventTime", "e2-no-eventtime")
    # An invalid operator config is the operator's authority: apply compiles
    # builtins and refuses before anything is stored or run.
    badcfg = e2_single_flow("std.analytic@1.0.0", config={}, emits="Out")
    badcfg["id"] = "p227-badcfg"
    badcfg["execution"]["state"]["topic"] = "p227-badcfg.state"
    badcfg["results"]["counted-out"]["store"][0]["name"] = "p227-badcfg.out"
    pcfg = write_json("e2-badcfg.json", badcfg)
    cp = run_cli(["flow", "apply", "--file", str(pcfg), "--data-dir", str(tmp / "badcfg-d")],
                 check=False)
    gate.ok(cp.returncode != 0, "operator-invalid config was accepted at apply")
    gate.ok("columns is required" in combine(cp), f"apply refusal does not name the operator error: {combine(cp)[:400]}")
    gate.ok(not (tmp / "badcfg-d" / "topology.json").exists(),
            "invalid operator config apply wrote topology.json")
    # An operator rule keeps the existing result_bus / notify shape: plan
    # adds result-event + projection, apply stores the result-event transform.
    opbus = e2_single_flow("std.analytic@1.0.0",
                           config={"columns": [{"op": "acc_count", "field": "value", "as": "c"}]},
                           emits="Out")
    opbus["id"] = "p227-opbus"
    opbus["execution"]["state"]["topic"] = "p227-opbus.state"
    opbus["results"]["counted-out"]["store"][0]["name"] = "p227-opbus.out"
    opbus["rules"]["counted"]["notify"] = {"enabled": True, "reason": "ttl"}
    opbus["result_bus"] = {"env": "prod", "tenant": "stock",
                           "mqtt": {"url": "mqtt://127.0.0.1:1884"}}
    opbus["sources"]["samples"]["connector"]["path"] = str(tmp / "e2-in.jsonl")
    pbus = write_json("e2-opbus.json", opbus)
    plan_bus = run_cli(["flow", "plan", "--file", str(pbus)]).stdout
    gate.ok("event       result-event" in plan_bus, "operator rule result_bus plan lacks result-event")
    gate.ok("projection  p227-opbus-p0 -> mqtt" in plan_bus,
            "operator rule result_bus plan lacks projection")
    run_cli(["flow", "apply", "--file", str(pbus), "--data-dir", str(tmp / "opbus-d")])
    bus_top = json.loads((tmp / "opbus-d" / "topology.json").read_text())
    bus_task = [p for p in bus_top["pipelines"] if p["pipeline"] == "p227-opbus"][0]
    gate.eq([tr["type"] for tr in bus_task["spec"]["spec"]["transforms"]],
            ["builtin", "builtin", "result-event"],
            "operator rule + result_bus compute chain")

    # ------------------------------------------------------------------
    # 3. DAG end to end: branch, when, chain, merge, result sinks
    # ------------------------------------------------------------------
    gate.leg("DAG end to end: one spec.graph task with branch, edge when, rule chains, union merge and result sinks")
    dag = {
        "version": 1, "id": "p227-dag", "mode": "stream",
        "schemas": {"Sample": E2_SCHEMA_SAMPLE, "Out": E2_SCHEMA_OUT},
        "sources": {"samples": {
            "connector": {"type": "file", "path": str(tmp / "dag-in.jsonl")},
            "schema": "Sample", "key": ["dev"], "eventTime": "ts",
            "timeFormat": "epoch_ms"}},
        "rules": {
            "first": {"kind": "operator", "input": "samples", "operator": "std.dedupe@1.0.0",
                      "config": {}, "emits": {"schema": "Out"}},
            "lagged": {"kind": "operator", "input": "samples", "operator": "std.analytic@1.0.0",
                       "config": {"columns": [{"op": "lag", "field": "value", "offset": 1,
                                               "default": 0, "as": "prev"}]},
                       "emits": {"schema": "Out"}},
            "merged": {"kind": "operator", "input": "samples", "operator": "std.counter@1.0.0",
                       "config": {}, "emits": {"schema": "Out"}},
            "big": {"kind": "operator", "input": "samples", "operator": "std.counter@1.0.0",
                    "config": {}, "emits": {"schema": "Out"}},
        },
        "results": {
            "first-out": {"input": "first", "schema": "Out", "key": "dev",
                          "store": [{"type": "topic", "name": "p227.dag.first"}]},
            "lagged-out": {"input": "lagged", "schema": "Out", "key": "dev",
                           "store": [{"type": "topic", "name": "p227.dag.lagged"}]},
            "merged-out": {"input": "merged", "schema": "Out", "key": "dev",
                           "store": [{"type": "topic", "name": "p227.dag.merged"}]},
            "big-out": {"input": "big", "schema": "Out", "key": "dev",
                        "store": [{"type": "topic", "name": "p227.dag.big"}]},
        },
        "dag": {"routing": "all", "edges": [
            {"from": "$source", "to": "first"},
            {"from": "$source", "to": "lagged"},
            {"from": "$source", "to": "big", "when": "payload.value > 10"},
            {"from": "first", "to": "merged"},
            {"from": "lagged", "to": "merged"},
        ]},
        "execution": {"state": {"topic": "p227.dag.state"}},
    }
    (tmp / "dag-in.jsonl").write_text("\n".join(json.dumps(x) for x in [
        {"dev": "a", "ts": 1000, "value": 1},
        {"dev": "a", "ts": 2000, "value": 2},
        {"dev": "b", "ts": 1000, "value": 5},
        {"dev": "c", "ts": 3000, "value": 20},
    ]) + "\n", encoding="utf-8")
    d3 = tmp / "dagd"
    f3 = write_json("dag.json", dag)
    plan3 = run_cli(["flow", "plan", "--file", str(f3)]).stdout
    gate.ok("dag         routing=all; on_no_match=drop; nodes=12; edges=13" in plan3,
            f"dag summary missing/wrong:\n{plan3[:800]}")
    gate.ok("dag rule    big: r0-0..r0-1" in plan3, "dag rule mapping missing")
    gate.ok("dag rule    merged: r3-0..r3-1" in plan3, "dag rule mapping missing")
    gate.ok("edge        $source -> r0-0 when payload.value > 10" in plan3,
            "conditional edge line missing")
    gate.ok("node        o0 [sink]" in plan3 and "node        r0-1 [transform] std.counter@1.0.0 -> builtin" in plan3,
            "dag node lines missing")
    gate.ok(not (d3 / "topology.json").exists(), "dag flow plan wrote topology.json")
    apply_out = run_cli(["flow", "apply", "--file", str(f3), "--data-dir", str(d3)]).stdout
    gate.ok("compute task p227-dag" in apply_out, "dag apply did not report the single compute task")
    topo = json.loads((d3 / "topology.json").read_text())
    gate.eq(len(topo["pipelines"]), 1, "dag apply must store one task")
    task = topo["pipelines"][0]
    gate.eq(task["pipeline"], "p227-dag", "dag task name")
    spec = task["spec"]["spec"]
    gate.ok("graph" in spec and "transforms" not in spec and "sink" not in spec,
            "dag task spec must be a graph document")
    gate.eq(spec["topic"]["name"], "p227-dag-in", "dag data topic")
    gate.eq(spec["state"]["topic"], "p227.dag.state", "dag state topic must be the base topic")
    graph = spec["graph"]
    gate.eq(graph["edge_routing"], "all", "dag edge routing")
    gate.eq(len(graph["nodes"]), 12, "dag graph nodes")
    gate.eq(len(graph["edges"]), 13, "dag graph edges")
    run_log3 = tmp / "dag-run.log"
    runp3 = spawn([exe, "flow", "run", "--name", "p227-dag", "--data-dir", d3, "--cli", exe], run_log3)
    try:
        runp3.wait(timeout=30)
        gate.eq(runp3.returncode, 0, f"dag flow run failed: {run_log3.read_text()[-1500:]}")
    finally:
        stop_proc(runp3)
    first = decoded(consume("p227.dag.first", d3))
    gate.eq([x.get("dev") for x in first], ["a", "b", "c"], "first (dedupe) branch keys")
    lagged = decoded(consume("p227.dag.lagged", d3))
    gate.eq([(x.get("dev"), x.get("prev")) for x in lagged],
            [("a", 0), ("a", 1), ("b", 0), ("c", 0)], "lagged branch prev columns")
    merged = consume("p227.dag.merged", d3)
    gate.eq([(r["key"], r["value"]) for r in merged],
            [("a", "1"), ("b", "1"), ("c", "1"), ("a", "2"), ("a", "3"), ("b", "2"), ("c", "2")],
            "merged branch: union of first+lagged records counted per key")
    big = consume("p227.dag.big", d3)
    gate.eq([(r["key"], r["value"]) for r in big], [("c", "1")],
            "big branch: only payload.value > 10 reached the counter")
    state3 = consume("p227.dag.state", d3)
    gate.ok(any("/dag/" in r["key"] for r in state3),
            "dag state keys must carry the per-node /dag/<node> scope")
    flow_rec = json.loads((d3 / "flows" / "p227-dag.json").read_text())
    gate.eq(flow_rec["computes"], ["p227-dag"], "flow record computes")
    gate.eq(flow_rec["state_topic"], "p227.dag.state", "flow record state topic")
    gate.eq(flow_rec["data_topic"], "p227-dag-in", "flow record data topic")
    # A shared prefix transform runs once before every branch; a rule-level
    # `when` is a filter inside that rule's chain (r0-when), not the prefix.
    (tmp / "dagwhen-in.jsonl").write_text("\n".join(json.dumps(x) for x in [
        {"dev": "a", "ts": 1000, "value": 1},
        {"dev": "b", "ts": 1000, "value": 20},
    ]) + "\n", encoding="utf-8")
    dagwhen = {
        "version": 1, "id": "p227-dagwhen", "mode": "stream",
        "schemas": {"Sample": E2_SCHEMA_SAMPLE, "Out": E2_SCHEMA_OUT},
        "sources": {"samples": {
            "connector": {"type": "file", "path": str(tmp / "dagwhen-in.jsonl")},
            "schema": "Sample", "key": ["dev"], "eventTime": "ts",
            "timeFormat": "epoch_ms"}},
        "transforms": [{"type": "mbel-record", "filter": "payload.value >= 1"}],
        "rules": {
            "big": {"kind": "operator", "input": "samples", "operator": "std.counter@1.0.0",
                    "config": {}, "when": "payload.value > 10", "emits": {"schema": "Out"}},
        },
        "results": {
            "big-out": {"input": "big", "schema": "Out", "key": "dev",
                        "store": [{"type": "topic", "name": "p227.dagwhen.out"}]},
        },
        "dag": {"routing": "all", "edges": [{"from": "$source", "to": "big"}]},
        "execution": {"state": {"topic": "p227.dagwhen.state"}},
    }
    d3b = tmp / "dagwhen-d"
    f3b = write_json("dagwhen.json", dagwhen)
    plan3b = run_cli(["flow", "plan", "--file", str(f3b)]).stdout
    gate.ok("node        p0 [transform]" in plan3b, "prefix node p0 missing")
    gate.ok("node        r0-when [transform]" in plan3b, "rule when node r0-when missing")
    gate.ok("edge        $source -> p0" in plan3b, "prefix edge $source -> p0 missing")
    gate.ok("edge        p0 -> r0-when" in plan3b, "prefix -> rule edge missing")
    gate.ok("dag rule    big: r0-when..r0-1" in plan3b, "rule first node must be r0-when")
    run_cli(["flow", "apply", "--file", str(f3b), "--data-dir", str(d3b)])
    runp3b = spawn([exe, "flow", "run", "--name", "p227-dagwhen", "--data-dir", d3b,
                    "--cli", exe], tmp / "dagwhen-run.log")
    try:
        runp3b.wait(timeout=30)
        gate.eq(runp3b.returncode, 0, f"dag prefix/when run failed: {(tmp / 'dagwhen-run.log').read_text()[-1000:]}")
    finally:
        stop_proc(runp3b)
    gate.eq([(r["key"], r["value"]) for r in consume("p227.dagwhen.out", d3b)],
            [("b", "1")], "rule when filtered a before the operator; prefix ran once")

    # A DAG may also chain the four legacy rule kinds; first-match edge
    # routing sends each record to one consecutive rule in the same graph task.
    (tmp / "daglegacy-in.jsonl").write_text("\n".join(json.dumps(x) for x in [
        {"point": "a", "ts": 1000, "value": 1},
        {"point": "b", "ts": 1000, "value": 20},
    ]) + "\n", encoding="utf-8")
    alert_schema = {"key": "alertId", "fields": {
        "alertId": {"type": "string"}, "type": {"type": "string"},
        "point": {"type": "string"}, "status": {"type": "string"},
        "value": {"type": "float"}, "threshold": {"type": "float"},
        "count": {"type": "int"}, "firstAt": {"type": "datetime"},
        "lastAt": {"type": "datetime"}}}
    def consecutive_rule(op, threshold, event, status, resolved_event, resolved_status):
        return {"kind": "consecutive", "input": "samples",
                "condition": {"field": "value", "op": op, "value": threshold},
                "by": ["point"], "bucket": 1000, "count": 1, "gap": "break",
                "late": "reject",
                "emits": {"firing": {"event": event, "status": status, "schema": "Alert"},
                          "resolved": {"event": resolved_event,
                                       "status": resolved_status, "schema": "Alert"}}}
    daglegacy = {
        "version": 1, "id": "p227-daglegacy", "mode": "stream",
        "schemas": {"Sample": {
            "fields": {"point": {"type": "string"}, "ts": {"type": "datetime"},
                       "value": {"type": "float"}}}, "Alert": alert_schema},
        "sources": {"samples": {
            "connector": {"type": "file", "path": str(tmp / "daglegacy-in.jsonl")},
            "schema": "Sample", "key": ["point"], "eventTime": "ts",
            "timeFormat": "epoch_ms"}},
        "rules": {
            "hi": consecutive_rule("gt", 10, "HI", "FIRING", "LO", "RESOLVED"),
            "lo": consecutive_rule("le", 10, "LO", "FIRING", "HI", "RESOLVED"),
        },
        "results": {
            "out-hi": {"input": "hi", "schema": "Alert", "key": "alertId",
                       "store": [{"type": "topic", "name": "p227.daglegacy.hi"}]},
            "out-lo": {"input": "lo", "schema": "Alert", "key": "alertId",
                       "store": [{"type": "topic", "name": "p227.daglegacy.lo"}]},
        },
        "dag": {"routing": "first-match", "edges": [
            {"from": "$source", "to": "hi", "when": "payload.value > 10"},
            {"from": "$source", "to": "lo", "when": "payload.value <= 10"},
        ]},
        "execution": {"state": {"topic": "p227.daglegacy.state"}},
    }
    d3c = tmp / "daglegacy-d"
    f3c = write_json("daglegacy.json", daglegacy)
    plan3c = run_cli(["flow", "plan", "--file", str(f3c)]).stdout
    gate.ok(plan3c.count("std.threshold-run@1.0.0 -> builtin") == 2,
            "legacy DAG rules should compile to two threshold-run nodes")
    run_cli(["flow", "apply", "--file", str(f3c), "--data-dir", str(d3c)])
    runp3c = spawn([exe, "flow", "run", "--name", "p227-daglegacy", "--data-dir", d3c,
                    "--cli", exe], tmp / "daglegacy-run.log")
    try:
        runp3c.wait(timeout=30)
        gate.eq(runp3c.returncode, 0, f"legacy DAG run failed: {(tmp / 'daglegacy-run.log').read_text()[-1000:]}")
    finally:
        stop_proc(runp3c)
    hi_rows = decoded(consume("p227.daglegacy.hi", d3c))
    lo_rows = decoded(consume("p227.daglegacy.lo", d3c))
    gate.eq([(e.get("point"), e.get("type"), e.get("status")) for e in hi_rows],
            [("b", "HI", "FIRING")], "legacy DAG high consecutive branch")
    gate.eq([(e.get("point"), e.get("type"), e.get("status")) for e in lo_rows],
            [("a", "LO", "FIRING")], "legacy DAG low consecutive branch")

    # ------------------------------------------------------------------
    # 4. DAG policy: first-match routing + on_no_match dead_letter
    # ------------------------------------------------------------------
    gate.leg("DAG policy: first-match routes each record to its branch; unmatched records go to dead_letter.topic")
    (tmp / "policy-in.jsonl").write_text("\n".join(json.dumps(x) for x in [
        {"dev": "a", "ts": 1000, "value": 1},
        {"dev": "b", "ts": 1000, "value": 5},
        {"dev": "c", "ts": 1000, "value": 20},
        {"dev": "d", "ts": 1000, "value": 30},
    ]) + "\n", encoding="utf-8")
    policy = {
        "version": 1, "id": "p227-policy", "mode": "stream",
        "schemas": {"Sample": E2_SCHEMA_SAMPLE, "Out": E2_SCHEMA_OUT},
        "sources": {"samples": {
            "connector": {"type": "file", "path": str(tmp / "policy-in.jsonl")},
            "schema": "Sample", "key": ["dev"], "eventTime": "ts",
            "timeFormat": "epoch_ms"}},
        "rules": {
            "high": {"kind": "operator", "input": "samples", "operator": "std.counter@1.0.0",
                     "config": {}, "emits": {"schema": "Out"}},
            "low": {"kind": "operator", "input": "samples", "operator": "std.counter@1.0.0",
                    "config": {}, "emits": {"schema": "Out"}},
        },
        "results": {
            "out-h": {"input": "high", "schema": "Out", "key": "dev",
                      "store": [{"type": "topic", "name": "p227.policy.high"}]},
            "out-l": {"input": "low", "schema": "Out", "key": "dev",
                      "store": [{"type": "topic", "name": "p227.policy.low"}]},
        },
        "dag": {"routing": "first-match", "edges": [
            {"from": "$source", "to": "high", "when": "payload.value > 10"},
            {"from": "$source", "to": "low", "when": "payload.value <= 10"},
        ]},
        "execution": {"state": {"topic": "p227.policy.state"}},
    }
    d4 = tmp / "policyd"
    f4 = write_json("policy.json", policy)
    apply_out = run_cli(["flow", "apply", "--file", str(f4), "--data-dir", str(d4)]).stdout
    gate.ok("compute task p227-policy" in apply_out, "policy dag apply")
    runp4 = spawn([exe, "flow", "run", "--name", "p227-policy", "--data-dir", d4, "--cli", exe],
                  tmp / "policy-run.log")
    try:
        runp4.wait(timeout=30)
        gate.eq(runp4.returncode, 0, f"policy dag run failed: {(tmp / 'policy-run.log').read_text()[-1200:]}")
    finally:
        stop_proc(runp4)
    high = consume("p227.policy.high", d4)
    low = consume("p227.policy.low", d4)
    gate.eq(sorted((r["key"], r["value"]) for r in high), [("c", "1"), ("d", "1")],
            "first-match high branch")
    gate.eq(sorted((r["key"], r["value"]) for r in low), [("a", "1"), ("b", "1")],
            "first-match low branch")
    # DLQ: only the >10 edge exists, so <=10 records match nothing.
    dlq = {
        "version": 1, "id": "p227-dlq", "mode": "stream",
        "schemas": {"Sample": E2_SCHEMA_SAMPLE, "Out": E2_SCHEMA_OUT},
        "sources": {"samples": {
            "connector": {"type": "file", "path": str(tmp / "policy-in.jsonl")},
            "schema": "Sample", "key": ["dev"], "eventTime": "ts",
            "timeFormat": "epoch_ms"}},
        "rules": {
            "high": {"kind": "operator", "input": "samples", "operator": "std.counter@1.0.0",
                     "config": {}, "emits": {"schema": "Out"}},
        },
        "results": {
            "out-h": {"input": "high", "schema": "Out", "key": "dev",
                      "store": [{"type": "topic", "name": "p227.dlq.high"}]},
        },
        "dag": {"routing": "first-match", "on_no_match": "dead_letter", "edges": [
            {"from": "$source", "to": "high", "when": "payload.value > 10"},
        ]},
        "dead_letter": {"topic": "p227.dlq"},
        "execution": {"state": {"topic": "p227.dlq.state"}},
    }
    d4b = tmp / "dlqd"
    f4b = write_json("dlq.json", dlq)
    run_cli(["flow", "apply", "--file", str(f4b), "--data-dir", str(d4b)])
    runp4b = spawn([exe, "flow", "run", "--name", "p227-dlq", "--data-dir", d4b, "--cli", exe],
                   tmp / "dlq-run.log")
    try:
        runp4b.wait(timeout=30)
        gate.eq(runp4b.returncode, 0, f"dlq dag run failed: {(tmp / 'dlq-run.log').read_text()[-1200:]}")
    finally:
        stop_proc(runp4b)
    gate.eq([(r["key"], r["value"]) for r in consume("p227.dlq.high", d4b)],
            [("c", "1"), ("d", "1")], "dlq flow high branch")
    dlq_rows = decoded(consume("p227.dlq", d4b))
    gate.eq(len(dlq_rows), 2, "two unmatched records must be dead-lettered")
    for e in dlq_rows:
        gate.eq(e.get("reason"), "no_matching_edge", "DLQ reason")
        gate.eq(e.get("node"), "$source", "DLQ node")
        gate.eq(e.get("transform"), "graph-route#0", "DLQ transform")
        gate.ok(e.get("pipeline", "").endswith("/dag/$source"), "DLQ pipeline scope")
        gate.ok("no outgoing edge" in e.get("error", ""), "DLQ error text")

    # ------------------------------------------------------------------
    # 5. DAG refusals
    # ------------------------------------------------------------------
    gate.leg("DAG refusals: cycles, bad/duplicate/missing edges, steps/result_bus, partitions, DLQ requirement, input mismatch, bad edge when")
    def dag_variant():
        return copy.deepcopy(dag)
    v = dag_variant()
    v["dag"]["edges"].append({"from": "merged", "to": "first"})
    expect_plan_fail(v, "dag contains a cycle among rules", "dag-cycle")
    v = dag_variant()
    v["dag"]["edges"][3]["from"] = "nope"
    expect_plan_fail(v, "edge from must be $source or a declared rule", "dag-bad-from")
    v = dag_variant()
    v["dag"]["edges"][3]["to"] = "nope"
    expect_plan_fail(v, "edge to must name a declared rule", "dag-bad-to")
    v = dag_variant()
    v["dag"]["edges"].insert(4, {"from": "first", "to": "merged"})
    expect_plan_fail(v, "duplicate dag edge first -> merged", "dag-dup")
    v = dag_variant()
    v["dag"]["edges"] = [e for e in v["dag"]["edges"]
                         if not (e["from"] == "$source" and e["to"] == "big")]
    expect_plan_fail(v, "rule 'big' has no incoming edge in dag", "dag-orphan")
    v = dag_variant()
    v["dag"]["edges"].append({"from": "first", "to": "first"})
    expect_plan_fail(v, "dag edge cannot target its own source", "dag-self")
    v = dag_variant()
    v["dag"]["routing"] = "first"
    expect_plan_fail(v, "routing must be all or first-match", "dag-routing")
    v = dag_variant()
    v["dag"]["partitions"] = 2
    expect_plan_fail(v, "unknown field partitions", "dag-partitions")
    v = dag_variant()
    v["dag"]["on_no_match"] = "dead_letter"
    expect_plan_fail(v, "on_no_match=dead_letter requires dead_letter.topic", "dag-dlq-req")
    v = dag_variant()
    v["steps"] = [{"id": "first-out", "rule": "first"}]
    expect_plan_fail(v, "dag requires the multi-rule/multi-result shape", "dag-steps")
    v = dag_variant()
    v["result_bus"] = {"env": "prod", "tenant": "stock",
                       "mqtt": {"url": "mqtt://127.0.0.1:1884"}}
    expect_plan_fail(v, "result_bus is not supported with a FlowSpec DAG task", "dag-result-bus")
    v = dag_variant()
    v["sources"]["other"] = copy.deepcopy(v["sources"]["samples"])
    v["sources"]["other"]["connector"]["path"] = str(tmp / "other.jsonl")
    v["rules"]["big"]["input"] = "other"
    expect_plan_fail(v, "a FlowSpec DAG has one primary source", "dag-input-mismatch")
    v = dag_variant()
    v["dag"]["edges"][2]["when"] = "payload.value >"
    p_badwhen = expect_plan_fail(v, "dag edge rejected", "dag-bad-when")
    gate.ok("invalid edge condition" in combine(p_badwhen),
            "bad edge plan error lacks mbel detail")

    # ------------------------------------------------------------------
    # 6. MCP flow plan/apply for a DAG
    # ------------------------------------------------------------------
    gate.leg("MCP flow plan/apply: DAG plan exposes nodes/edges/rules, plan_id/confirm/stale, apply equals CLI and runs")
    mcp_dir = tmp / "mcp-d"
    cli_dir = tmp / "mcp-cli-d"
    (tmp / "mcp-in.jsonl").write_text("\n".join(json.dumps(x) for x in [
        {"dev": "a", "ts": 1000, "value": 1},
        {"dev": "a", "ts": 2000, "value": 2},
        {"dev": "b", "ts": 1000, "value": 5},
        {"dev": "c", "ts": 3000, "value": 20},
    ]) + "\n", encoding="utf-8")
    mcp_flow = dag_variant()
    mcp_flow["id"] = "p227-mcp-dag"
    mcp_flow["sources"]["samples"]["connector"]["path"] = str(tmp / "mcp-in.jsonl")
    mcp_flow["execution"]["state"]["topic"] = "p227.mcp.state"
    for r in mcp_flow["results"].values():
        r["store"][0]["name"] = "p227.mcp." + r["store"][0]["name"].rsplit(".", 1)[-1]
    flags = ["--allow-write"]
    resp = g.probe_stdio(exe, mcp_dir, [
        {"id": 1, "method": "tools/call", "params": {"name": "moonflux_flow_plan",
                                                     "arguments": {"flow": mcp_flow}}},
        {"id": 10, "method": "tools/call", "params": {"name": "moonflux_operator_describe",
                                                      "arguments": {"operator": "std.counter@1.0.0"}}},
        {"id": 11, "method": "tools/call", "params": {"name": "moonflux_operator_describe",
                                                      "arguments": {"operator": "std.balance@1.0.0"}}},
    ], flags=flags)
    info = g.result_payload(resp[0])["data"]
    op_counter = g.result_payload(resp[1])["data"]
    op_balance = g.result_payload(resp[2])["data"]
    gate.ok(op_counter["state"].get("ttl") is True and op_counter["state"].get("keyed") is True,
            "MCP operator describe lacks state.ttl for std.counter")
    gate.ok(op_balance["state"].get("ttl", False) is False and op_balance["state"].get("keyed") is True,
            "MCP operator describe claims ttl for std.balance")
    task0 = info["tasks"][0]
    gate.eq(task0["name"], "p227-mcp-dag", "MCP DAG task name")
    gate.ok("dag" in task0 and task0["dag"]["routing"] == "all", "MCP flow plan lacks dag routing")
    gate.eq(len(task0["dag"]["nodes"]), 12, "MCP flow DAG nodes")
    gate.eq(len(task0["dag"]["edges"]), 13, "MCP flow DAG edges")
    gate.eq([r["name"] for r in task0["dag"]["rules"]], ["big", "first", "lagged", "merged"],
            "MCP flow DAG rule mapping")
    gate.ok(any(e.get("when") == "payload.value > 10" for e in task0["dag"]["edges"]),
            "MCP flow DAG edge condition missing")
    gate.ok(not (mcp_dir / "topology.json").exists() and not (mcp_dir / "flows").exists(),
            "MCP flow plan wrote state")
    plan_id = info["plan_id"]
    resp = g.probe_stdio(exe, mcp_dir, [
        {"id": 2, "method": "tools/call", "params": {"name": "moonflux_flow_apply",
            "arguments": {"flow": mcp_flow, "plan_id": plan_id, "confirm": False}}},
        {"id": 3, "method": "tools/call", "params": {"name": "moonflux_flow_apply",
            "arguments": {"flow": mcp_flow, "plan_id": "sha256:deadbeef", "confirm": True}}},
    ], flags=flags)
    gate.eq(g.tool_call_error(resp[0])["code"], "rejected", "MCP DAG confirm=false")
    gate.eq(g.tool_call_error(resp[1])["code"], "stale_plan", "MCP DAG stale plan")
    gate.ok(not (mcp_dir / "topology.json").exists(), "rejected MCP DAG apply wrote state")
    resp = g.probe_stdio(exe, mcp_dir, [
        {"id": 4, "method": "tools/call", "params": {"name": "moonflux_flow_apply",
            "arguments": {"flow": mcp_flow, "plan_id": plan_id, "confirm": True}}},
    ], flags=flags)
    summary = g.result_payload(resp[0])["data"]
    gate.eq(summary["revision"], 1, "MCP DAG apply revision")
    gate.ok((mcp_dir / "topology.json").exists() and (mcp_dir / "flows" / "p227-mcp-dag.json").exists(),
            "MCP DAG apply did not persist")
    mcp_path = write_json("mcp-dag.json", mcp_flow)
    run_cli(["flow", "apply", "--file", str(mcp_path), "--data-dir", str(cli_dir)])
    mcp_top = json.loads((mcp_dir / "topology.json").read_text())
    cli_top = json.loads((cli_dir / "topology.json").read_text())
    def task_view(topology):
        return [(t["pipeline"], t["spec"], t.get("functions", []), t.get("restart"),
                 t.get("enabled"), t.get("target")) for t in topology["pipelines"]]
    gate.eq(task_view(mcp_top), task_view(cli_top), "MCP DAG apply task set equals CLI")
    mcp_record = json.loads((mcp_dir / "flows" / "p227-mcp-dag.json").read_text())
    cli_record = json.loads((cli_dir / "flows" / "p227-mcp-dag.json").read_text())
    for key in ("id", "revision", "computes", "dispatches", "projections",
                "result_topic", "state_topic", "data_topic", "operators"):
        gate.eq(mcp_record.get(key), cli_record.get(key), f"MCP DAG record {key} equals CLI")
    # The MCP-applied flow runs through the normal CLI flow run path.
    runp6 = spawn([exe, "flow", "run", "--name", "p227-mcp-dag", "--data-dir", mcp_dir, "--cli", exe],
                  tmp / "mcp-run.log")
    try:
        runp6.wait(timeout=30)
        gate.eq(runp6.returncode, 0, f"MCP DAG flow run failed: {(tmp / 'mcp-run.log').read_text()[-1200:]}")
    finally:
        stop_proc(runp6)
    gate.eq([(r["key"], r["value"]) for r in consume("p227.mcp.big", mcp_dir)], [("c", "1")],
            "MCP-applied DAG runs the conditional big branch")
    gate.eq([x.get("dev") for x in decoded(consume("p227.mcp.first", mcp_dir))],
            ["a", "b", "c"], "MCP-applied DAG runs the first branch")
    # MCP plan refuses a bad edge with the CLI wording and writes nothing.
    bad_mcp = copy.deepcopy(mcp_flow)
    bad_mcp["dag"]["edges"][2]["when"] = "payload.value >"
    before = (mcp_dir / "topology.json").read_bytes()
    resp = g.probe_stdio(exe, mcp_dir, [
        {"id": 5, "method": "tools/call", "params": {"name": "moonflux_flow_plan",
                                                     "arguments": {"flow": bad_mcp}}},
    ], flags=flags)
    e = g.tool_call_error(resp[0])
    gate.eq(e["code"], "rejected", "MCP DAG bad edge code")
    gate.ok("dag edge rejected" in e["message"] and "invalid edge condition" in e["message"],
            f"MCP DAG bad edge message: {e['message'][:300]}")
    gate.eq((mcp_dir / "topology.json").read_bytes(), before, "bad MCP DAG plan wrote state")

    gate.finish()
finally:
    for p, handle in procs:
        try:
            stop_proc(p)
        finally:
            handle.close()
    shutil.rmtree(tmp, ignore_errors=True)
PY
