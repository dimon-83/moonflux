#!/bin/bash
# P191 — MCP stdio server, modern 2026-07-28 envelope + legacy handshake.
#
# Proves: server/discover and per-request metadata; read-only tool whitelist;
# CLI parity for doctor/operator/pipeline plan/flow plan; no writes; protocol
# errors and unsupported version; legacy initialize; stdout carries only
# protocol frames; EOF/SIGTERM lifecycle. Client side is scripts/mcp_probe.py
# (independent stdlib MCP client) plus raw stdlib lines for malformed input.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
export MOONFLUX_ROOT="$ROOT"
export MOONFLUX_EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
python3 - <<'PY'
import json, os, pathlib, subprocess, sys, time
ROOT = pathlib.Path(os.environ["MOONFLUX_ROOT"])
sys.path.insert(0, str(ROOT / "scripts"))
import mcp_gate_common as g

exe = g.EXE
gate = g.Gate("e2e-p191-mcp-stdio.sh")
tmp = g.mkdtemp("mcp-p191-")
data = tmp / "data"
data.mkdir()

readonly_names = [
    "moonflux_doctor",
    "moonflux_flow_plan",
    "moonflux_operator_describe",
    "moonflux_operator_list",
    "moonflux_pipeline_plan",
    "moonflux_skill_describe",
    "moonflux_skill_flow_aggregate_window",
    "moonflux_skill_flow_consecutive_alert",
    "moonflux_skill_list",
    "moonflux_skill_pipeline_builtin_rules",
    "moonflux_topic_list",
]

pipeline_spec = {
    "apiVersion": "moonflux.io/v1alpha1",
    "kind": "Pipeline",
    "metadata": {"name": "mcp-p191"},
    "spec": {
        "source": {"type": "file", "path": "examples/flows/cod-alert/samples.jsonl"},
        "topic": {"name": "mcp-p191"},
        "transforms": [
            {"type": "builtin", "operator": "std.predicate@1.0.0",
             "config": {"field": "cod", "op": "gt", "value": 300}},
            {"type": "builtin", "operator": "std.keyfield@1.0.0",
             "config": {"field": "cod"}},
            {"type": "builtin", "operator": "std.upper@1.0.0", "config": {}},
        ],
        "sink": {"type": "stdout"},
    },
}
flow_spec = json.loads((ROOT / "examples/flows/cod-alert/flow.json").read_text())
spec_path = tmp / "pipeline.json"
spec_path.write_text(json.dumps(pipeline_spec, indent=2))
flow_path = tmp / "flow.json"
flow_path.write_text(json.dumps(flow_spec, indent=2))

# 1. discover + read-only tools list
gate.leg("server/discover advertises versions/capabilities/cache hints; read-only tools/list is exact and sorted")
responses = g.probe_stdio(exe, data, [
    {"id": 10, "method": "server/discover"},
    {"id": 11, "method": "tools/list"},
])
disc = responses[0]
gate.ok("result" in disc, f"discover must succeed: {disc}")
res = disc["result"]
gate.eq(res["resultType"], "complete", "discover resultType")
gate.ok("2026-07-28" in res["supportedVersions"], "discover lists 2026-07-28")
gate.ok("2025-11-25" in res["supportedVersions"], "discover lists legacy versions too")
gate.eq(res["ttlMs"], 3600000, "discover ttlMs")
gate.eq(res["cacheScope"], "public", "discover cacheScope")
gate.ok("tools" in res["capabilities"] and "resources" in res["capabilities"]
        and "prompts" in res["capabilities"], "capabilities include tools/resources/prompts")
gate.eq(res["capabilities"]["tools"]["listChanged"], False, "tools listChanged false")
gate.ok(res["_meta"]["io.modelcontextprotocol/serverInfo"]["name"] == "moonflux", "serverInfo in result _meta")
tools = responses[1]["result"]["tools"]
names = [t["name"] for t in tools]
gate.eq(names, readonly_names, "read-only tool set")
for tool in tools:
    schema = tool["inputSchema"]
    gate.eq(schema.get("type"), "object", f"{tool['name']} inputSchema root type")
    gate.eq(schema.get("additionalProperties"), False, f"{tool['name']} additionalProperties false")
    gate.ok(isinstance(tool.get("description"), str) and tool["description"], f"{tool['name']} description")
    gate.ok(isinstance(tool.get("annotations", {}).get("readOnlyHint"), bool), f"{tool['name']} annotations")
gate.ok(all(n not in names for n in ("moonflux_pipeline_apply", "moonflux_flow_apply", "moonflux_consume_preview")),
        "read-only server registers no write/data tools")

# 2. doctor + operator parity with the CLI
gate.leg("doctor and operator tools return the same facts as the CLI")
resp = g.probe_stdio(exe, data, [
    {"id": 20, "method": "tools/call", "params": {"name": "moonflux_doctor", "arguments": {}}},
])[0]
sc = g.result_payload(resp)
cli_doctor = json.loads(g.run([exe, "doctor", "--json"]).stdout)
gate.eq(sc["data"], cli_doctor, "doctor MCP data equals CLI doctor --json")
gate.eq(sc["truncated"], False, "doctor truncated false")
gate.eq(resp["result"]["resultType"], "complete", "tool result resultType")
gate.eq(json.loads(resp["result"]["content"][0]["text"]), resp["result"]["structuredContent"],
        "text content and structuredContent agree")

resp = g.probe_stdio(exe, data, [
    {"id": 21, "method": "tools/call", "params": {"name": "moonflux_operator_list", "arguments": {}}},
    {"id": 22, "method": "tools/call", "params": {"name": "moonflux_operator_describe", "arguments": {"operator": "std.predicate@1.0.0"}}},
    {"id": 23, "method": "tools/call", "params": {"name": "moonflux_operator_describe", "arguments": {"operator": "std.nope"}}},
])
ops = g.result_payload(resp[0])["data"]["operators"]
by_id = {(o["id"], o["version"]): o for o in ops}
cli_rows = [line.split("\t") for line in g.run([exe, "operator", "list"]).stdout.splitlines() if line.strip()]
gate.ok(len(cli_rows) > 0, "CLI operator list has rows")
for row in cli_rows:
    entry, status, idver, category, runtime = row
    ident, _, version = idver.partition("@")
    gate.ok((ident, version) in by_id, f"CLI operator {idver} present in MCP list")
    mcp_op = by_id[(ident, version)]
    expected_status = "unusable" if status.startswith("unusable") else status
    gate.eq(mcp_op["status"], expected_status, f"status parity for {idver}")
    gate.eq(mcp_op["runtime"], runtime, f"runtime parity for {idver}")
desc = g.result_payload(resp[1])["data"]
gate.eq(desc["id"], "std.predicate", "describe id")
gate.eq(desc["runtime"], "builtin", "std.predicate is a builtin")
gate.eq(desc["module"], "builtin", "builtin module label")
gate.ok("chunk" in desc and "records_per_call" in desc["chunk"], "builtin chunk limit reported")
gate.eq(g.tool_call_error(resp[2])["code"], "not_found", "unknown operator is not_found")

# 3. pipeline_plan: same words as CLI, read-only, invalid spec refused by name
gate.leg("pipeline_plan matches CLI semantics/processes, never writes, and invalid spec names the field")
__import__("shutil").copy(spec_path, tmp / "pipeline-before.json")
resp = g.probe_stdio(exe, data, [
    {"id": 30, "method": "tools/call", "params": {"name": "moonflux_pipeline_plan", "arguments": {"spec": pipeline_spec}}},
])[0]
plan = g.result_payload(resp)["data"]
cli_plan = g.run([exe, "pipeline", "plan", "-f", spec_path, "--data-dir", data]).stdout
sem_line = next(line for line in cli_plan.splitlines() if line.startswith("semantics:"))
gate.eq(plan["semantics"]["text"], sem_line, "MCP semantics text equals CLI semantics line")
gate.eq(plan["semantics"]["delivery"], "at-least-once", "semantics delivery")
for proc in plan["processes"]:
    gate.ok(proc["name"] in cli_plan, f"process {proc['name']} appears in CLI plan")
gate.ok(plan["plan_id"].startswith("sha256:") and len(plan["plan_id"]) == 71, "plan_id is sha256")
gate.ok(len(plan["diff"]["add"]) >= 1, "fresh plan diff adds processes")
gate.ok(not (data / "topology.json").exists() and not (data / "flows").exists()
        and not (data / "topics").exists(), "plan writes nothing to the data dir")
bad_spec = json.loads(json.dumps(pipeline_spec))
bad_spec["spec"]["bogus"] = 1
resp_bad = g.probe_stdio(exe, data, [
    {"id": 31, "method": "tools/call", "params": {"name": "moonflux_pipeline_plan", "arguments": {"spec": bad_spec}}},
])[0]
err = g.tool_call_error(resp_bad)
gate.eq(err["code"], "unknown-field", "invalid pipeline spec code")
gate.ok(err["path"].startswith("$") and "bogus" in err["path"], f"invalid pipeline spec path names the field: {err['path']}")
gate.ok(not (data / "topology.json").exists(), "rejected plan writes nothing")

# 4. flow_plan: real compiler, read-only, invalid flow refused
gate.leg("flow_plan matches CLI task/transforms and never writes; invalid flow names the field")
resp = g.probe_stdio(exe, data, [
    {"id": 40, "method": "tools/call", "params": {"name": "moonflux_flow_plan", "arguments": {"flow": flow_spec}}},
])[0]
fplan = g.result_payload(resp)["data"]
cli_flow = g.run([exe, "flow", "plan", "-f", flow_path, "--data-dir", data]).stdout
gate.eq(fplan["id"], "cod-alert", "flow id")
gate.eq(len(fplan["tasks"]), 1, "flow task count")
task = fplan["tasks"][0]
gate.eq(task["name"], "cod-alert", "flow task name")
gate.eq([t["operator_id"] for t in task["transforms"]], ["std.keyfield", "std.threshold-run"],
        "flow compiled operators")
gate.eq([t["runtime"] for t in task["transforms"]], ["builtin", "builtin"], "flow operators are builtin")
gate.ok(all(t["operator_id"] in cli_flow for t in task["transforms"]), "CLI flow plan shows the same operators")
gate.ok(fplan["plan_id"].startswith("sha256:"), "flow plan_id is sha256")
gate.ok(not (data / "topology.json").exists() and not (data / "flows").exists(),
        "flow plan writes nothing")
bad_flow = dict(flow_spec)
bad_flow["bogus"] = True
resp_bad = g.probe_stdio(exe, data, [
    {"id": 41, "method": "tools/call", "params": {"name": "moonflux_flow_plan", "arguments": {"flow": bad_flow}}},
])[0]
ferr = g.tool_call_error(resp_bad)
gate.eq(ferr["code"], "unknown-field", "invalid flow spec code")
gate.ok("bogus" in ferr["message"], "invalid flow spec message names the unknown field")

# 5. protocol errors: unknown tool/method, unknown argument, raw malformed lines
gate.leg("unknown tool/method/parameter and raw malformed/unsupported-modern requests use the right codes")
resp = g.probe_stdio(exe, data, [
    {"id": 50, "method": "tools/call", "params": {"name": "nope_tool", "arguments": {}}},
    {"id": 51, "method": "bogus/method"},
    {"id": 52, "method": "tools/call", "params": {"name": "moonflux_operator_describe", "arguments": {"operator": "std.upper", "extra": 1}}},
])
gate.eq(resp[0]["error"]["code"], -32602, "unknown tool is -32602")
gate.eq(resp[1]["error"]["code"], -32601, "unknown method is -32601")
perr = g.tool_call_error(resp[2])
gate.eq(perr["code"], "unknown_field", "unknown argument code")
gate.eq(perr["path"], "$.extra", "unknown argument path")

raw_cmd = [str(exe), "mcp", "serve", "--stdio", "--data-dir", str(data)]
lines = [
    # opens modern era
    json.dumps(g.modern_request(60, "server/discover")),
    # modern request missing _meta
    json.dumps({"jsonrpc": "2.0", "id": 61, "method": "tools/list", "params": {}}),
    # unsupported modern version
    json.dumps(g.modern_request(62, "tools/list", version="1900-01-01")),
    # malformed JSON
    "{not json",
    # notification (no response expected)
    json.dumps({"jsonrpc": "2.0", "method": "notifications/initialized"}),
    # valid request after errors
    json.dumps(g.modern_request(63, "tools/list")),
]
raw = subprocess.run(raw_cmd, input="\n".join(lines) + "\n", capture_output=True, text=True,
                     timeout=20)
gate.eq(raw.returncode, 0, "raw stdio session exits 0 on EOF")
out_lines = [line for line in raw.stdout.splitlines() if line.strip()]
gate.ok(len(out_lines) == 5, f"expected 5 response lines (no response to notification), got {len(out_lines)}")
parsed = [json.loads(line) for line in out_lines]
gate.eq([p.get("id") for p in parsed], [60, 61, 62, None, 63], "response ids in order")
gate.eq(parsed[1]["error"]["code"], -32602, "missing modern _meta is -32602")
us = parsed[2]["error"]
gate.eq(us["code"], -32022, "unsupported modern version is -32022")
gate.eq(us["data"]["requested"], "1900-01-01", "unsupported version echoes requested")
gate.ok("2026-07-28" in us["data"]["supported"], "unsupported version lists supported versions")
gate.eq(parsed[3]["error"]["code"], -32700, "malformed JSON is -32700")
gate.ok(parsed[3].get("id") is None, "parse error id is null")
gate.ok("result" in parsed[4] and "tools" in parsed[4]["result"], "session continues after errors")
gate.ok(all(len(line.encode()) <= 65536 for line in out_lines), "stdio response lines stay under 64 KiB")
gate.ok("mcp stdio: ready" in raw.stderr, "stderr carries the lifecycle line")
gate.ok(raw.stderr.strip() != "", "stderr is non-empty for logs")

# 6. legacy handshake over the same stdio server
gate.leg("legacy 2025-11-25 initialize + initialized + ping/tools works and omits resultType")
responses = g.probe_stdio(exe, data, [
    {"id": 70, "method": "ping"},
    {"id": 71, "method": "tools/list"},
    {"id": 72, "method": "tools/call", "params": {"name": "moonflux_doctor", "arguments": {}}},
], mode="2025-11-25", discover=True)
init = responses[0]["result"]
gate.eq(init["protocolVersion"], "2025-11-25", "legacy negotiated version")
gate.ok("resultType" not in init, "legacy initialize result has no resultType")
gate.ok(init["capabilities"]["tools"] is not None, "legacy initialize capabilities")
ping = responses[1]["result"]
gate.eq(ping, {}, "legacy ping returns empty result")
ltools = responses[2]["result"]["tools"]
gate.eq([t["name"] for t in ltools], readonly_names, "legacy tools/list same read-only set")
gate.ok("resultType" not in responses[2]["result"], "legacy tools/list has no resultType")
lcall = responses[3]["result"]
gate.ok("structuredContent" in lcall and lcall["structuredContent"]["ok"] is True, "legacy tool call works")
gate.ok("resultType" not in lcall, "legacy tool result has no resultType")

# 6b. resources + prompts: embedded docs/skills/operators, cache hints, prompt text
gate.leg("resources and prompts: embedded docs/skills/operators are readable, cacheable and unknown URIs refused")
resp = g.probe_stdio(exe, data, [
    {"id": 75, "method": "resources/list"},
    {"id": 76, "method": "resources/read", "params": {"uri": "moonflux://docs/agent-reference"}},
    {"id": 77, "method": "resources/read", "params": {"uri": "moonflux://skills/pipeline_builtin_rules"}},
    {"id": 78, "method": "resources/read", "params": {"uri": "moonflux://operators"}},
    {"id": 79, "method": "resources/read", "params": {"uri": "moonflux://docs/nope"}},
    {"id": 80, "method": "prompts/list"},
    {"id": 81, "method": "prompts/get", "params": {"name": "moonflux_build_alert_flow",
        "arguments": {"requirement": "cod above 300 for 8 hours"}}},
    {"id": 82, "method": "prompts/get", "params": {"name": "moonflux_build_alert_flow", "arguments": {}}},
])
rlist = resp[0]["result"]
gate.eq(rlist["resultType"], "complete", "resources/list resultType")
gate.ok(isinstance(rlist.get("ttlMs"), int) and rlist.get("cacheScope") == "public",
        "resources/list has cache hints")
uris = [r["uri"] for r in rlist["resources"]]
for expected in ("moonflux://docs/agent-reference", "moonflux://docs/flow-spec",
                 "moonflux://docs/user-guide", "moonflux://operators",
                 "moonflux://skills/flow_consecutive_alert", "moonflux://skills/operator_selection_guide"):
    gate.ok(expected in uris, f"resource {expected} listed")
for r in rlist["resources"]:
    gate.ok(not any(bad in r["uri"] for bad in ("topology", "auth", "callout")),
            f"no sensitive resource {r['uri']}")
doc = resp[1]["result"]
gate.eq(doc["resultType"], "complete", "resource read resultType")
gate.ok(doc.get("ttlMs") is not None and doc.get("cacheScope") is not None, "read cache hints")
gate.ok(doc["contents"][0]["mimeType"] == "text/markdown" and "moonflux Agent Reference" in doc["contents"][0]["text"],
        "agent-reference doc text embedded")
skill_doc = resp[2]["result"]["contents"][0]
gate.ok(skill_doc["mimeType"] == "text/markdown" and skill_doc["text"].startswith("---\nname: pipeline_builtin_rules"),
        "skill resource returns SKILL.md")
ops = json.loads(resp[3]["result"]["contents"][0]["text"])
gate.ok("operators" in ops and len(ops["operators"]) > 0, "operators resource is catalog JSON")
gate.eq(resp[4]["error"]["code"], -32602, "unknown resource is -32602")
plist = resp[5]["result"]
gate.eq(plist["resultType"], "complete", "prompts/list resultType")
gate.eq(sorted(p["name"] for p in plist["prompts"]),
        ["moonflux_build_aggregate_flow", "moonflux_build_alert_flow", "moonflux_diagnose_pipeline"],
        "prompt names")
prompt = resp[6]["result"]
text = prompt["messages"][0]["content"]["text"]
gate.ok("moonflux_skill_flow_consecutive_alert" in text and "plan_id" in text and "cod above 300" in text,
        "prompt text points at the Skill and confirmation flow")
gate.eq(resp[7]["error"]["code"], -32602, "prompt missing required argument is -32602")

# 7. lifecycle: EOF and SIGTERM exit cleanly
gate.leg("stdio server exits 0 on stdin EOF and on SIGTERM; no stray stdout lines")
p = subprocess.Popen([str(exe), "mcp", "serve", "--stdio", "--data-dir", str(data)],
                     stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                     text=True)
p.stdin.write(json.dumps(g.modern_request(80, "server/discover")) + "\n")
p.stdin.flush()
line = p.stdout.readline()
gate.ok(json.loads(line)["id"] == 80, "server answers before shutdown")
p.stdin.close()
gate.eq(p.wait(timeout=10), 0, "EOF exit code")
gate.ok(p.stderr.read().strip() != "", "EOF session logged to stderr")

p = subprocess.Popen([str(exe), "mcp", "serve", "--stdio", "--data-dir", str(data)],
                     stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                     text=True)
p.stdin.write(json.dumps(g.modern_request(81, "server/discover")) + "\n")
p.stdin.flush()
p.stdout.readline()
time.sleep(0.1)
p.terminate()
try:
    rc = p.wait(timeout=5)
except subprocess.TimeoutExpired:
    p.kill()
    rc = p.wait()
gate.eq(rc, 0, "SIGTERM exit code")

gate.finish()
PY
