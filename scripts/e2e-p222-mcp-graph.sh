#!/bin/bash
# E2E-P222-MCP-GRAPH: opt-in spec.graph through the MCP plan/apply tools.
#
#   1. a read-only MCP server lists moonflux_pipeline_plan (not the write
#      tool), plans a graph document without writing, and returns the same
#      topology/semantics/nodes/edges/plan block as CLI `pipeline plan`.
#   2. plan_id binds the whole graph document: confirm=false is rejected and
#      a stale (different-graph) plan_id is refused without touching
#      topology.json; a fresh plan_id + confirm=true applies the graph task.
#   3. the MCP-applied graph equals CLI `pipeline apply` on the same document,
#      is visible in `pipeline list`, runs through `pipeline run --name`,
#      and re-applying the same plan_id is stale_plan.
#   4. a changed graph plans as a structured graph diff (node/edge add+update,
#      policy drop->dead_letter) whose plan lines equal the CLI plan; applying
#      it and running the stored graph routes both branches to their sinks.
#   5. invalid graph edge conditions, dangling edges and a missing DLQ topic
#      are rejected by MCP plan and apply with the CLI paths/words, and no
#      state is written.
#   6. graph<->linear same-name switches report topology_switch plus the CLI
#      `topology switch: ... (full replace)` line in both directions; applying
#      the graph over a linear task works and leaves planning read-only.
#
# The MCP server stays local-data-dir only; no remote cluster operation, no
# replace/set/points, no arbitrary graph editing beyond spec.graph.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
export MOONFLUX_ROOT="$ROOT"
export MOONFLUX_EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
python3 - <<'PY'
import copy, json, os, pathlib, shutil, sys
ROOT = pathlib.Path(os.environ["MOONFLUX_ROOT"])
sys.path.insert(0, str(ROOT / "scripts"))
import mcp_gate_common as g

exe = g.EXE
gate = g.Gate("e2e-p222-mcp-graph.sh")
tmp = g.mkdtemp("mcp-p222-")
try:
    in_file = tmp / "in.jsonl"
    in_file.write_text('{"score": 90}\n{"score": 10}\n')

    def graph_doc(name, out_path, low_path=None, routing="first-match", on_no_match=None,
                  dlq=None, transform_filter="payload.score >= 80", edge_when="payload.score >= 80",
                  low_when=None):
        spec = {
            "source": {"type": "file", "path": str(in_file)},
            "topic": {"name": f"{name}-in"},
            "graph": {
                "edge_routing": routing,
                "nodes": [
                    {"id": "pass", "kind": "transform",
                     "transform": {"type": "mbel-record", "filter": transform_filter}},
                    {"id": "out", "kind": "sink", "sink": {"type": "file", "path": str(out_path)}},
                ],
                "edges": [
                    {"from": "$source", "to": "pass", "when": edge_when},
                    {"from": "pass", "to": "out"},
                ],
            },
        }
        if low_path is not None:
            spec["graph"]["nodes"].append(
                {"id": "low", "kind": "sink", "sink": {"type": "file", "path": str(low_path)}})
            spec["graph"]["edges"].append(
                {"from": "$source", "to": "low", "when": low_when})
        if on_no_match is not None:
            spec["graph"]["on_no_match"] = on_no_match
        if dlq is not None:
            spec["dead_letter"] = {"topic": dlq}
        return {
            "apiVersion": "moonflux.io/v1alpha1",
            "kind": "Pipeline",
            "metadata": {"name": name},
            "spec": spec,
        }

    def linear_doc(name):
        return {
            "apiVersion": "moonflux.io/v1alpha1",
            "kind": "Pipeline",
            "metadata": {"name": name},
            "spec": {
                "source": {"type": "file", "path": str(in_file)},
                "topic": {"name": f"{name}-in"},
                "sink": {"type": "stdout"},
            },
        }

    def write_spec(name, doc):
        p = tmp / name
        p.write_text(json.dumps(doc, indent=2))
        return p

    def mcp_plan(data, doc, rid=1, flags=()):
        resp = g.probe_stdio(exe, data, [
            {"id": rid, "method": "tools/call",
             "params": {"name": "moonflux_pipeline_plan", "arguments": {"spec": doc}}},
        ], flags=flags)
        return resp[0]

    def mcp_apply(data, doc, plan_id, confirm=True, rid=2, flags=("--allow-write",)):
        resp = g.probe_stdio(exe, data, [
            {"id": rid, "method": "tools/call",
             "params": {"name": "moonflux_pipeline_apply",
                        "arguments": {"spec": doc, "plan_id": plan_id, "confirm": confirm}}},
        ], flags=flags)
        return resp[0]

    def cli_plan(data, spec_path, check=True):
        return g.run([exe, "pipeline", "plan", "-f", spec_path, "--data-dir", data], check=check)

    def cli_lines(stdout):
        return [l for l in stdout.splitlines()[1:] if l.strip()]

    def task_view(topology):
        return [(t["pipeline"], t["spec"], t.get("functions", []), t.get("restart"),
                 t.get("enabled"), t.get("target")) for t in topology["pipelines"]]

    # 1. read-only graph plan parity
    gate.leg("read-only MCP lists plan (not apply), plans spec.graph with the CLI vocabulary, and writes nothing")
    plan_data = tmp / "plan-data"
    plan_data.mkdir()
    g1 = graph_doc("mcp-graph", tmp / "out.jsonl")
    g1_file = write_spec("g1.json", g1)
    resp = g.probe_stdio(exe, plan_data, [
        {"id": 1, "method": "tools/list"},
        {"id": 2, "method": "tools/call",
         "params": {"name": "moonflux_pipeline_plan", "arguments": {"spec": g1}}},
    ])
    names = [t["name"] for t in resp[0]["result"]["tools"]]
    gate.ok("moonflux_pipeline_plan" in names and "moonflux_pipeline_apply" not in names,
            "read-only tools/list has plan and hides apply")
    plan1 = g.result_payload(resp[1])["data"]
    cli1 = cli_plan(plan_data, g1_file).stdout
    sem_line = next(l for l in cli1.splitlines() if l.startswith("semantics:"))
    gate.eq(plan1["semantics"]["text"], sem_line, "graph semantics text equals CLI semantics line")
    gate.eq(plan1["semantics"]["topology"], "general-dag", "graph semantics topology")
    gate.eq(plan1["semantics"]["branching"], "edge-routing", "graph semantics branching")
    gate.eq(plan1["semantics"]["edge_routing"], "first-match", "graph semantics edge_routing")
    gate.eq(plan1["semantics"]["general_dag"], "supported", "graph semantics general_dag")
    gate.eq(plan1["semantics"]["dag_atomicity"], "unsupported", "graph semantics dag_atomicity")
    gate.eq(plan1["topology"], "general-dag", "plan topology")
    gate.ok("processes" not in plan1, "graph plan has no linear processes list")
    gate.eq(plan1["graph"]["routing"], "first-match", "graph routing")
    gate.eq(plan1["graph"]["on_no_match"], "drop", "graph default on_no_match")
    gate.eq(plan1["graph"]["nodes"], [
        {"id": "$source", "kind": "source"},
        {"id": "pass", "kind": "transform"},
        {"id": "out", "kind": "sink"},
    ], "graph nodes")
    gate.eq(plan1["graph"]["edges"], [
        {"from": "$source", "to": "pass", "when": "payload.score >= 80"},
        {"from": "pass", "to": "out"},
    ], "graph edges")
    gate.ok(plan1["plan"][0] == "pipeline mcp-graph (mcp)", "plan header names mcp scope")
    gate.eq(plan1["plan"][1:], cli_lines(cli1), "MCP plan lines equal CLI plan block")
    gate.ok(all(l in cli1 for l in plan1["plan"][1:]), "every MCP plan line appears in CLI output")
    gate.ok(plan1["plan_id"].startswith("sha256:") and len(plan1["plan_id"]) == 71,
            "graph plan_id is sha256")
    plan1_again = g.result_payload(mcp_plan(plan_data, g1, rid=3))["data"]
    gate.eq(plan1_again["plan_id"], plan1["plan_id"], "identical graph plan_id is stable")
    gate.ok(not (plan_data / "topology.json").exists() and not (plan_data / "topics").exists(),
            "read-only graph plan writes nothing")

    # 2. plan_id binding and confirm/stale safety
    gate.leg("plan_id binds the graph document; confirm=false and a stale plan_id are refused without writing")
    apply_data = tmp / "apply-data"
    apply_data.mkdir()
    g1b = graph_doc("mcp-graph", tmp / "out.jsonl", edge_when="payload.score >= 50",
                    transform_filter="payload.score >= 50")
    g1b_file = write_spec("g1b.json", g1b)
    plan_a = g.result_payload(mcp_plan(apply_data, g1, rid=4))["data"]
    plan_b = g.result_payload(mcp_plan(apply_data, g1b, rid=5))["data"]
    gate.ok(plan_a["plan_id"] != plan1["plan_id"], "plan_id includes the target data dir")
    gate.ok(plan_b["plan_id"] != plan_a["plan_id"], "changed graph yields a different plan_id")
    gate.ok(cli_plan(apply_data, g1b_file).stdout != cli_plan(apply_data, g1_file).stdout,
            "changed graph changes the CLI plan text")
    e_confirm = g.tool_call_error(mcp_apply(apply_data, g1, plan_a["plan_id"], confirm=False, rid=6))
    gate.eq(e_confirm["code"], "rejected", "confirm=false code")
    gate.eq(e_confirm.get("path"), "$.confirm", "confirm=false path")
    gate.ok(not (apply_data / "topology.json").exists(), "confirm=false writes nothing")
    e_stale = g.tool_call_error(mcp_apply(apply_data, g1, plan_b["plan_id"], rid=7))
    gate.eq(e_stale["code"], "stale_plan", "stale graph plan_id code")
    gate.ok(not (apply_data / "topology.json").exists(), "stale graph plan_id writes nothing")
    e_empty = g.tool_call_error(mcp_apply(apply_data, g1, "", rid=8))
    gate.eq(e_empty["code"], "bad_value", "empty plan_id fails the plan_id schema")
    gate.ok(not (apply_data / "topology.json").exists(), "empty plan_id writes nothing")

    # 3. apply graph through MCP, parity with CLI, run --name, re-apply stale
    gate.leg("MCP graph apply matches CLI apply, is listed, runs via run --name, and re-apply is stale")
    applied = g.result_payload(mcp_apply(apply_data, g1, plan_a["plan_id"], rid=9))["data"]
    gate.eq(applied["action"], "added", "graph apply action")
    gate.eq(applied["topology"], "general-dag", "apply summary topology")
    gate.eq(applied["nodes"], 3, "apply summary nodes")
    gate.eq(applied["edges"], 2, "apply summary edges")
    gate.ok("processes" not in applied, "graph apply summary has no process count")
    gate.eq(applied["plan_id"], plan_a["plan_id"], "apply echoes plan_id")
    topo_bytes = (apply_data / "topology.json").read_bytes()
    cli_data = tmp / "cli-data"
    cli_data.mkdir()
    g.run([exe, "pipeline", "apply", "-f", g1_file, "--data-dir", cli_data])
    gate.eq(task_view(json.loads(topo_bytes)), task_view(json.loads((cli_data / "topology.json").read_text())),
            "MCP-applied graph task equals CLI-applied task")
    listed = g.run([exe, "pipeline", "list", "--data-dir", apply_data]).stdout
    gate.ok("mcp-graph" in listed and "mcp-graph-in" in listed, "pipeline list shows the graph task")
    out1 = tmp / "out.jsonl"
    if out1.exists():
        out1.unlink()
    run_res = g.run([exe, "pipeline", "run", "--name", "mcp-graph", "--data-dir", apply_data])
    gate.eq(run_res.stdout, "", "graph run --name writes nothing to stdout")
    gate.eq(out1.read_text().splitlines(), ['{"score": 90}'], "graph run --name routes only the matching record")
    e_re = g.tool_call_error(mcp_apply(apply_data, g1, plan_a["plan_id"], rid=10))
    gate.eq(e_re["code"], "stale_plan", "re-applying the same graph plan is stale")
    gate.eq((apply_data / "topology.json").read_bytes(), topo_bytes, "stale re-apply leaves topology")

    # 4. changed graph diff + policy, apply, and both branches run
    gate.leg("changed graph plans a structured graph diff and CLI-equal block; applying it routes both sinks")
    low1 = tmp / "low.jsonl"
    g2 = graph_doc("mcp-graph", tmp / "out.jsonl", low_path=low1,
                   transform_filter="payload.score >= 50", edge_when="payload.score >= 50",
                   low_when="payload.score < 50", on_no_match="dead_letter", dlq="mcp-graph.dlq")
    g2_file = write_spec("g2.json", g2)
    plan2 = g.result_payload(mcp_plan(apply_data, g2, rid=10))["data"]
    gate.eq(plan2["applied"]["state"], "update", "changed graph applied state is update")
    diff2 = plan2["diff"]
    gate.eq(diff2["nodes"]["add"], [{"id": "low", "kind": "sink"}], "graph diff node add")
    gate.eq(diff2["nodes"]["update"], [
        {"id": "pass", "before": "transform", "after": "transform"}], "graph diff node update")
    gate.eq(diff2["nodes"]["remove"], [], "graph diff node remove")
    gate.eq(diff2["edges"]["add"], [
        {"from": "$source", "to": "low", "when": "payload.score < 50"}], "graph diff edge add")
    gate.eq(diff2["edges"]["update"], [
        {"from": "$source", "to": "pass", "before": "payload.score >= 80", "after": "payload.score >= 50"}],
        "graph diff edge update")
    gate.eq(diff2["edges"]["remove"], [], "graph diff edge remove")
    gate.eq(diff2["policy"], {"before": "drop", "after": "dead_letter"}, "graph diff policy")
    gate.ok("graph policy: on_no_match=dead_letter" in plan2["plan"], "plan carries the policy line")
    gate.ok("~ policy: on_no_match drop -> dead_letter" in plan2["plan"], "plan carries the policy diff")
    cli2 = cli_plan(apply_data, g2_file).stdout
    gate.eq(plan2["plan"][1:], cli_lines(cli2), "changed graph plan block equals CLI")
    gate.eq((apply_data / "topology.json").read_bytes(), topo_bytes, "changed graph plan writes nothing")
    applied2 = g.result_payload(mcp_apply(apply_data, g2, plan2["plan_id"], rid=11))["data"]
    gate.eq(applied2["action"], "updated", "changed graph apply action")
    gate.eq(applied2["nodes"], 4, "changed graph nodes")
    gate.eq(applied2["edges"], 3, "changed graph edges")
    topo2 = (apply_data / "topology.json").read_bytes()
    cli2_data = tmp / "cli2-data"
    cli2_data.mkdir()
    g.run([exe, "pipeline", "apply", "-f", g2_file, "--data-dir", cli2_data])
    gate.eq(task_view(json.loads(topo2)), task_view(json.loads((cli2_data / "topology.json").read_text())),
            "changed MCP graph task equals CLI apply")
    if out1.exists():
        out1.unlink()
    if low1.exists():
        low1.unlink()
    g.run([exe, "pipeline", "run", "--name", "mcp-graph", "--data-dir", apply_data])
    gate.eq(out1.read_text().splitlines(), ['{"score": 90}'], "high branch reaches out sink")
    gate.eq(low1.read_text().splitlines(), ['{"score": 10}'], "low branch reaches low sink")

    # 5. graph errors: bad edge, dangling edge, missing DLQ topic
    gate.leg("bad edge condition, dangling edge and missing DLQ topic are refused with CLI paths and write nothing")
    before = (apply_data / "topology.json").read_bytes()
    bad_edge = copy.deepcopy(g1)
    bad_edge["metadata"]["name"] = "bad-edge"
    bad_edge["spec"]["graph"]["edges"][0]["when"] = "payload.score >>> 80"
    bad_edge_file = write_spec("bad-edge.json", bad_edge)
    e_edge = g.tool_call_error(mcp_plan(apply_data, bad_edge, rid=12))
    gate.eq(e_edge["code"], "bad-value", "bad edge code")
    gate.eq(e_edge["path"], "$.spec.graph.edges[0].when", "bad edge path")
    gate.ok("task bad-edge: graph edge rejected:" in e_edge["message"] and
            "$.spec.graph.edges[0].when" in e_edge["message"], "bad edge message matches CLI wording")
    p_edge = cli_plan(apply_data, bad_edge_file, check=False)
    gate.ok(p_edge.returncode != 0 and "graph edge rejected" in p_edge.stderr and
            "$.spec.graph.edges[0].when" in p_edge.stderr, "CLI plan refuses the same bad edge")
    e_apply = g.tool_call_error(mcp_apply(apply_data, bad_edge, plan_a["plan_id"], rid=15))
    gate.eq(e_apply["code"], "bad-value", "apply refuses bad edge before stale check")
    gate.eq(e_apply["path"], "$.spec.graph.edges[0].when", "apply bad edge path")
    gate.eq((apply_data / "topology.json").read_bytes(), before, "bad edge plan/apply write nothing")

    bad_dangle = copy.deepcopy(g1)
    bad_dangle["metadata"]["name"] = "bad-dangle"
    bad_dangle["spec"]["graph"]["edges"] = [{"from": "$source", "to": "nope"}]
    bad_dangle_file = write_spec("bad-dangle.json", bad_dangle)
    e_dangle = g.tool_call_error(mcp_plan(apply_data, bad_dangle, rid=14))
    gate.eq(e_dangle["path"], "$.spec.graph.edges[0].to", "dangling edge path")
    gate.ok("not a node id" in e_dangle["message"], "dangling edge names the target")
    p_dangle = cli_plan(apply_data, bad_dangle_file, check=False)
    gate.ok(p_dangle.returncode != 0 and "$.spec.graph.edges[0].to" in p_dangle.stderr,
            "CLI plan refuses the same dangling edge")
    gate.eq((apply_data / "topology.json").read_bytes(), before, "dangling edge writes nothing")

    bad_dlq = copy.deepcopy(g1)
    bad_dlq["metadata"]["name"] = "bad-dlq"
    bad_dlq["spec"]["graph"]["on_no_match"] = "dead_letter"
    bad_dlq_file = write_spec("bad-dlq.json", bad_dlq)
    e_dlq = g.tool_call_error(mcp_plan(apply_data, bad_dlq, rid=15))
    gate.eq(e_dlq["path"], "$.spec.graph.on_no_match", "missing DLQ topic path")
    gate.ok("requires spec.dead_letter.topic" in e_dlq["message"], "missing DLQ topic message")
    p_dlq = cli_plan(apply_data, bad_dlq_file, check=False)
    gate.ok(p_dlq.returncode != 0 and "$.spec.graph.on_no_match" in p_dlq.stderr,
            "CLI plan refuses the same missing DLQ topic")
    gate.eq((apply_data / "topology.json").read_bytes(), before, "missing DLQ topic writes nothing")

    # 6. graph<->linear same-name switch in both directions + apply
    gate.leg("graph<->linear same-name switch reports topology_switch and CLI switch line in both directions")
    switch_data = tmp / "switch-data"
    switch_data.mkdir()
    lin = linear_doc("mcp-switch")
    lin_file = write_spec("lin.json", lin)
    g_sw = graph_doc("mcp-switch", tmp / "switch-out.jsonl")
    g_sw_file = write_spec("g-sw.json", g_sw)
    g.run([exe, "pipeline", "apply", "-f", lin_file, "--data-dir", switch_data])
    switch_bytes = (switch_data / "topology.json").read_bytes()
    plan_lin = g.result_payload(mcp_plan(switch_data, lin, rid=20))["data"]
    plan_sw = g.result_payload(mcp_plan(switch_data, g_sw, rid=21))["data"]
    gate.ok(plan_lin["plan_id"] != plan_sw["plan_id"], "linear and graph plan ids differ")
    gate.eq(plan_sw["topology_switch"], {"from": "linear-chain-with-fanout", "to": "general-dag",
                                         "full_replace": True}, "linear->graph switch object")
    gate.ok("topology switch: linear-chain-with-fanout -> general-dag (full replace)" in plan_sw["plan"],
            "linear->graph switch plan line")
    gate.eq(plan_sw["diff"]["nodes"], {"add": [], "update": [], "remove": []},
            "switch plan has no misleading graph node diff")
    gate.eq(plan_sw["diff"]["edges"], {"add": [], "update": [], "remove": []},
            "switch plan has no misleading graph edge diff")
    gate.eq(plan_sw["applied"]["state"], "update", "switch applied state")
    cli_sw = cli_plan(switch_data, g_sw_file).stdout
    gate.eq(plan_sw["plan"][1:], cli_lines(cli_sw), "linear->graph switch plan block equals CLI")
    gate.eq((switch_data / "topology.json").read_bytes(), switch_bytes, "switch plan writes nothing")
    switched = g.result_payload(mcp_apply(switch_data, g_sw, plan_sw["plan_id"], rid=22))["data"]
    gate.eq(switched["action"], "updated", "graph over linear apply action")
    gate.eq(switched["topology"], "general-dag", "graph over linear summary topology")
    gate.eq(switched["nodes"], 3, "graph over linear nodes")
    gate.eq(switched["edges"], 2, "graph over linear edges")
    switch_bytes2 = (switch_data / "topology.json").read_bytes()
    back = g.result_payload(mcp_plan(switch_data, lin, rid=23))["data"]
    gate.eq(back["topology"], "linear-chain-with-fanout", "back plan topology")
    gate.eq(back["topology_switch"], {"from": "general-dag", "to": "linear-chain-with-fanout",
                                      "full_replace": True}, "graph->linear switch object")
    gate.ok("topology switch: general-dag -> linear-chain-with-fanout (full replace)" in back["plan"],
            "graph->linear switch plan line")
    gate.ok("processes" in back and len(back["processes"]) == 3, "linear plan lists its processes")
    gate.eq(back["diff"], {"add": [], "update": [], "remove": []},
            "switch back has no misleading process diff")
    cli_back = cli_plan(switch_data, lin_file).stdout
    gate.eq(back["plan"][1:], cli_lines(cli_back), "graph->linear switch plan block equals CLI")
    gate.eq((switch_data / "topology.json").read_bytes(), switch_bytes2, "switch-back plan writes nothing")

    gate.finish()
finally:
    shutil.rmtree(tmp, ignore_errors=True)
PY
