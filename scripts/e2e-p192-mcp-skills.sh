#!/bin/bash
# P192 — Skill catalog + MCP write path + bounded data preview + audit.
#
# Proves: versioned Skill CLI (list/show/render/export) and generated catalog;
# every template example renders through the real parser; read-only skill
# tools never write; two-phase plan_id + confirm apply (flow and pipeline)
# matches CLI apply and rejects stale/rejected calls without touching topology;
# consume_preview is bounded and permission-gated; audit records tool/outcome/
# hashes without argument values or record contents.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
export MOONFLUX_ROOT="$ROOT"
export MOONFLUX_EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
python3 - <<'PY'
import json, os, pathlib, shutil, sys
ROOT = pathlib.Path(os.environ["MOONFLUX_ROOT"])
sys.path.insert(0, str(ROOT / "scripts"))
import mcp_gate_common as g

exe = g.EXE
gate = g.Gate("e2e-p192-mcp-skills.sh")
tmp = g.mkdtemp("mcp-p192-")

# 0. catalog via CLI
gate.leg("skill list/show/export: five skills, sorted ids, complete manifests and SKILL.md files")
listing = json.loads(g.run([exe, "skill", "list", "--json"]).stdout)
ids = [s["id"] for s in listing["skills"]]
expected_ids = ["flow_aggregate_window", "flow_consecutive_alert", "operator_selection_guide",
                "pipeline_builtin_rules", "pipeline_troubleshooting"]
gate.eq(ids, expected_ids, "skill ids sorted")
gate.eq(listing["count"], 5, "skill count")
manifests = {}
for sid in ids:
    m = json.loads(g.run([exe, "skill", "show", sid, "--json"]).stdout)
    manifests[sid] = m
    gate.eq(m["id"], sid, f"{sid} id")
    gate.ok(m["description"] and m["when_to_use"], f"{sid} descriptions")
    gate.ok(isinstance(m.get("parameters"), dict), f"{sid} parameters schema")
for sid in ("flow_aggregate_window", "flow_consecutive_alert", "pipeline_builtin_rules"):
    m = manifests[sid]
    gate.eq(m["kind"], "template", f"{sid} kind")
    gate.ok(isinstance(m.get("template"), dict), f"{sid} template object")
    gate.ok(len(m["examples"]) >= 1, f"{sid} example")
    gate.ok(m["skill_md"].startswith("---\n"), f"{sid} SKILL.md frontmatter")
for sid in ("operator_selection_guide", "pipeline_troubleshooting"):
    gate.eq(manifests[sid]["kind"], "guide", f"{sid} kind")
    gate.ok("template" not in manifests[sid], f"{sid} has no template")
    gate.ok("tool" not in manifests[sid], f"{sid} has no tool")
export_dir = tmp / "export"
g.run([exe, "skill", "export", "--all", "--dir", export_dir])
for sid in ids:
    path = export_dir / sid / "SKILL.md"
    gate.ok(path.exists() and path.read_text().startswith("---\nname: " + sid), f"{sid} exported SKILL.md")
gate.ok(g.run([exe, "skill", "export", "pipeline_builtin_rules"]).stdout.startswith("---\n"), "export single prints SKILL.md")

# 1. CLI render + real parser validation
gate.leg("skill render --plan validates every template example with the real parser; bad params guide errors")
render_dir = tmp / "render"
render_dir.mkdir()
for sid in ("flow_aggregate_window", "flow_consecutive_alert", "pipeline_builtin_rules"):
    m = manifests[sid]
    for idx, example in enumerate(m["examples"]):
        params_file = tmp / f"{sid}-example-{idx}.json"
        params_file.write_text(json.dumps(example))
        p = g.run([exe, "skill", "render", sid, "--params-file", params_file,
                   "--plan", "--data-dir", render_dir])
        rendered = json.loads(p.stdout)
        gate.eq(rendered["skill"], sid, f"{sid} render skill echo")
        gate.ok(rendered["spec"]["metadata"]["name"] if sid == "pipeline_builtin_rules"
                else rendered["spec"]["id"], f"{sid} rendered spec identity")
        gate.ok(rendered["plan"]["plan_id"].startswith("sha256:"), f"{sid} plan_id")
gate.ok(not (render_dir / "topology.json").exists() and not (render_dir / "flows").exists(),
        "skill render --plan writes nothing")
bad_cases = [
    (["pipeline_builtin_rules", "--params", '{"name":"x"}'], "missing", "missing params"),
    (["pipeline_builtin_rules", "--params",
      json.dumps({**manifests["pipeline_builtin_rules"]["examples"][0], "bogus": 1})],
     "unknown", "unknown param"),
    (["pipeline_builtin_rules", "--params",
      json.dumps({**manifests["pipeline_builtin_rules"]["examples"][0], "filter_op": 7})],
     "bad_type", "bad param type"),
]
for args, needle, label in bad_cases:
    p = g.run([exe, "skill", "render", *args, "--data-dir", render_dir], check=False)
    gate.ok(p.returncode != 0, f"{label} rejected")
    gate.ok(needle in (p.stderr + p.stdout).lower(), f"{label} names the problem: {(p.stderr + p.stdout)[:300]}")
p = g.run([exe, "skill", "render", "operator_selection_guide", "--params", "{}"], check=False)
gate.ok(p.returncode != 0 and "guide" in p.stderr.lower(), "guide has no template")

# 2. read-only skill tools over MCP
gate.leg("MCP skill_list/skill_describe/template tools are read-only and schema-strict")
ro_dir = tmp / "ro"
ro_dir.mkdir()
resp = g.probe_stdio(exe, ro_dir, [
    {"id": 10, "method": "tools/call", "params": {"name": "moonflux_skill_list", "arguments": {}}},
    {"id": 11, "method": "tools/call", "params": {"name": "moonflux_skill_describe", "arguments": {"id": "pipeline_builtin_rules"}}},
    {"id": 12, "method": "tools/call", "params": {"name": "moonflux_skill_describe", "arguments": {"id": "operator_selection_guide"}}},
    {"id": 13, "method": "tools/call", "params": {"name": "moonflux_skill_pipeline_builtin_rules",
        "arguments": manifests["pipeline_builtin_rules"]["examples"][0]}},
])
slist = g.result_payload(resp[0])["data"]
gate.eq([s["id"] for s in slist["skills"]], expected_ids, "MCP skill_list ids")
sdesc = g.result_payload(resp[1])["data"]
gate.ok(isinstance(sdesc["template"], dict) and sdesc["tool"] == "moonflux_skill_pipeline_builtin_rules",
        "MCP skill_describe template/tool")
gdesc = g.result_payload(resp[2])["data"]
gate.ok("template" not in gdesc and "tool" not in gdesc, "guide describe has no template/tool")
rendered = g.result_payload(resp[3])["data"]
gate.eq(rendered["skill"], "pipeline_builtin_rules", "skill tool echo")
gate.ok(rendered["plan"]["plan_id"].startswith("sha256:"), "skill tool plan_id")
gate.ok(not (ro_dir / "topology.json").exists() and not (ro_dir / "flows").exists(),
        "read-only skill tools write nothing")
# schema-strict failures
bad_params = manifests["pipeline_builtin_rules"]["parameters"]
missing = dict(manifests["pipeline_builtin_rules"]["examples"][0]); missing.pop("path")
unknown = {**manifests["pipeline_builtin_rules"]["examples"][0], "bogus": 1}
wrong = {**manifests["pipeline_builtin_rules"]["examples"][0], "filter_op": "bogus-op"}
resp = g.probe_stdio(exe, ro_dir, [
    {"id": 14, "method": "tools/call", "params": {"name": "moonflux_skill_pipeline_builtin_rules", "arguments": missing}},
    {"id": 15, "method": "tools/call", "params": {"name": "moonflux_skill_pipeline_builtin_rules", "arguments": unknown}},
    {"id": 16, "method": "tools/call", "params": {"name": "moonflux_skill_pipeline_builtin_rules", "arguments": wrong}},
    {"id": 17, "method": "tools/call", "params": {"name": "moonflux_skill_operator_selection_guide", "arguments": {}}},
])
gate.eq(g.tool_call_error(resp[0])["code"], "missing_field", "skill missing param")
gate.eq(g.tool_call_error(resp[1])["code"], "unknown_field", "skill unknown param")
gate.eq(g.tool_call_error(resp[2])["code"], "bad_value", "skill wrong enum")
gate.eq(resp[3]["error"]["code"], -32602, "guide has no callable tool")
gate.ok(not (ro_dir / "topology.json").exists(), "failed skill calls write nothing")

# 3. flow apply: plan -> reject -> stale -> apply; CLI parity; stale after apply
gate.leg("flow Skill plan -> confirm/stale rejects (no write) -> apply; CLI parity; re-apply stale")
flow_dir = tmp / "flow-mcp"
flow_dir.mkdir()
flow_cli_dir = tmp / "flow-cli"
flow_cli_dir.mkdir()
flags = ["--allow-write"]
resp = g.probe_stdio(exe, flow_dir, [
    {"id": 20, "method": "tools/call", "params": {"name": "moonflux_skill_flow_consecutive_alert",
        "arguments": manifests["flow_consecutive_alert"]["examples"][0]}},
    {"id": 21, "method": "tools/call", "params": {"name": "moonflux_flow_plan",
        "arguments": {"flow": manifests["flow_consecutive_alert"]["template"]}}},
], flags=flags)
skill_flow = g.result_payload(resp[0])["data"]
flow_spec = skill_flow["spec"]
plan_id = skill_flow["plan"]["plan_id"]
gate.ok(not (flow_dir / "topology.json").exists() and not (flow_dir / "flows").exists(),
        "flow skill/plan leaves no applied state")
resp = g.probe_stdio(exe, flow_dir, [
    {"id": 22, "method": "tools/call", "params": {"name": "moonflux_flow_apply",
        "arguments": {"flow": flow_spec, "plan_id": plan_id, "confirm": False}}},
    {"id": 23, "method": "tools/call", "params": {"name": "moonflux_flow_apply",
        "arguments": {"flow": flow_spec, "plan_id": "sha256:deadbeef", "confirm": True}}},
], flags=flags)
gate.eq(g.tool_call_error(resp[0])["code"], "rejected", "confirm=false rejected")
gate.eq(g.tool_call_error(resp[1])["code"], "stale_plan", "wrong plan_id stale_plan")
gate.ok(not (flow_dir / "topology.json").exists() and not (flow_dir / "flows").exists(),
        "rejected/stale flow apply writes nothing")
resp = g.probe_stdio(exe, flow_dir, [
    {"id": 24, "method": "tools/call", "params": {"name": "moonflux_flow_apply",
        "arguments": {"flow": flow_spec, "plan_id": plan_id, "confirm": True}}},
], flags=flags)
summary = g.result_payload(resp[0])["data"]
gate.eq(summary["revision"], 1, "first flow apply revision")
gate.ok((flow_dir / "topology.json").exists() and (flow_dir / "flows").exists(), "flow apply persisted")
topology_before = (flow_dir / "topology.json").read_bytes()
record_before = (flow_dir / "flows" / (flow_spec["id"] + ".json")).read_bytes()
resp = g.probe_stdio(exe, flow_dir, [
    {"id": 25, "method": "tools/call", "params": {"name": "moonflux_flow_apply",
        "arguments": {"flow": flow_spec, "plan_id": plan_id, "confirm": True}}},
], flags=flags)
gate.eq(g.tool_call_error(resp[0])["code"], "stale_plan", "re-applying the same plan is stale")
gate.eq((flow_dir / "topology.json").read_bytes(), topology_before, "stale apply leaves topology unchanged")
gate.eq((flow_dir / "flows" / (flow_spec["id"] + ".json")).read_bytes(), record_before,
        "stale apply leaves flow record unchanged")
# CLI parity on a separate data dir
spec_file = tmp / "flow-spec.json"
spec_file.write_text(json.dumps(flow_spec))
p = g.run([exe, "flow", "plan", "-f", spec_file, "--data-dir", flow_cli_dir])
gate.ok("flow        " in p.stdout, "CLI flow plan runs the same flow")
g.run([exe, "flow", "apply", "-f", spec_file, "--data-dir", flow_cli_dir])
mcp_top = json.loads((flow_dir / "topology.json").read_text())
cli_top = json.loads((flow_cli_dir / "topology.json").read_text())
def task_view(topology):
    return [(t["pipeline"], t["spec"], t.get("functions", []), t.get("restart"), t.get("enabled"),
             t.get("target")) for t in topology["pipelines"]]
gate.eq(task_view(mcp_top), task_view(cli_top), "flow apply task set equals CLI")
mcp_record = json.loads((flow_dir / "flows" / (flow_spec["id"] + ".json")).read_text())
cli_record = json.loads((flow_cli_dir / "flows" / (flow_spec["id"] + ".json")).read_text())
for key in ("id", "revision", "computes", "dispatches", "projections", "result_topic",
            "state_topic", "data_topic", "operators"):
    gate.eq(mcp_record.get(key), cli_record.get(key), f"flow record {key} equals CLI")

# 4. pipeline apply: skill -> plan_id -> apply; CLI parity
gate.leg("pipeline Skill plan -> apply matches CLI pipeline apply")
pipe_dir = tmp / "pipe-mcp"
pipe_dir.mkdir()
pipe_cli_dir = tmp / "pipe-cli"
pipe_cli_dir.mkdir()
pipe_resp = g.probe_stdio(exe, pipe_dir, [
    {"id": 30, "method": "tools/call", "params": {"name": "moonflux_skill_pipeline_builtin_rules",
        "arguments": manifests["pipeline_builtin_rules"]["examples"][0]}},
], flags=flags)
pipe_skill = g.result_payload(pipe_resp[0])["data"]
pipe_spec = pipe_skill["spec"]
pipe_plan = pipe_skill["plan"]["plan_id"]
pipe_resp = g.probe_stdio(exe, pipe_dir, [
    {"id": 31, "method": "tools/call", "params": {"name": "moonflux_pipeline_apply",
        "arguments": {"spec": pipe_spec, "plan_id": pipe_plan, "confirm": True}}},
], flags=flags)
pipe_summary = g.result_payload(pipe_resp[0])["data"]
gate.eq(pipe_summary["action"], "added", "pipeline apply adds one task")
pipe_file = tmp / "pipe-spec.json"
pipe_file.write_text(json.dumps(pipe_spec))
g.run([exe, "pipeline", "apply", "-f", pipe_file, "--data-dir", pipe_cli_dir])
gate.eq(task_view(json.loads((pipe_dir / "topology.json").read_text())),
        task_view(json.loads((pipe_cli_dir / "topology.json").read_text())),
        "pipeline apply task set equals CLI")
# re-apply same plan is stale and writes nothing
bytes_before = (pipe_dir / "topology.json").read_bytes()
pipe_resp = g.probe_stdio(exe, pipe_dir, [
    {"id": 32, "method": "tools/call", "params": {"name": "moonflux_pipeline_apply",
        "arguments": {"spec": pipe_spec, "plan_id": pipe_plan, "confirm": True}}},
], flags=flags)
gate.eq(g.tool_call_error(pipe_resp[0])["code"], "stale_plan", "pipeline re-apply stale_plan")
gate.eq((pipe_dir / "topology.json").read_bytes(), bytes_before, "stale pipeline apply leaves state")

# 5. consume_preview: bounded, permission-gated, no side effects on missing topics
gate.leg("consume_preview: permission gate, 50-record/64KiB caps, truncation, offset errors, no mkdir on miss")
prev_dir = tmp / "preview"
prev_dir.mkdir()
in_file = tmp / "records.jsonl"
in_file.write_text("\n".join(json.dumps({"i": i, "text": "x" * 3000, "marker": "SECRET-RECORD-VALUE"})
                             for i in range(80)) + "\n")
g.run([exe, "produce", "--topic", "demo", "--file", in_file, "--data-dir", prev_dir])
# no data permission: tool absent, direct call forbidden with reason
resp = g.probe_stdio(exe, prev_dir, [
    {"id": 40, "method": "tools/list"},
    {"id": 41, "method": "tools/call", "params": {"name": "moonflux_consume_preview",
        "arguments": {"topic": "demo", "limit": 2}}},
])
gate.ok("moonflux_consume_preview" not in [t["name"] for t in resp[0]["result"]["tools"]],
        "preview absent without --allow-read-data")
gate.eq(resp[1]["error"]["code"], -28000, "preview forbidden without --allow-read-data")
gate.eq(resp[1]["error"]["data"]["reason"], "needs_data_read", "preview denial reason")
# enabled
resp = g.probe_stdio(exe, prev_dir, [
    {"id": 42, "method": "tools/call", "params": {"name": "moonflux_consume_preview",
        "arguments": {"topic": "demo", "limit": 3}}},
    {"id": 43, "method": "tools/call", "params": {"name": "moonflux_consume_preview",
        "arguments": {"topic": "demo", "limit": 50}}},
    {"id": 44, "method": "tools/call", "params": {"name": "moonflux_consume_preview",
        "arguments": {"topic": "demo", "limit": 51}}},
    {"id": 45, "method": "tools/call", "params": {"name": "moonflux_consume_preview",
        "arguments": {"topic": "demo", "from": 999999}}},
    {"id": 46, "method": "tools/call", "params": {"name": "moonflux_consume_preview",
        "arguments": {"topic": "no-such-topic"}}},
    {"id": 47, "method": "tools/call", "params": {"name": "moonflux_consume_preview",
        "arguments": {"topic": "demo", "limit": 5}}},
], flags=["--allow-read-data"])
small = g.result_payload(resp[0])
gate.eq(small["data"]["count"], 3, "limit=3 returns 3 records")
gate.eq(small["data"]["has_more"], True, "limit=3 reports has_more")
gate.eq(small["data"]["next_offset"], 3, "limit=3 next_offset")
gate.eq(small["truncated"], False, "small window not truncated")
gate.ok(len(resp[0]["result"]["content"][0]["text"].encode()) <= 65536, "small window under 64KiB")
big = g.result_payload(resp[1])
gate.ok(1 <= big["data"]["count"] < 50, f"limit=50 window bounded by bytes (got {big['data']['count']})")
gate.eq(big["truncated"], True, "oversize window flagged truncated")
gate.eq(big["data"]["truncated"], True, "data.truncated agrees")
gate.ok(len(resp[1]["result"]["content"][0]["text"].encode()) <= 65536,
        f"limit=50 text under 64KiB ({len(resp[1]['result']['content'][0]['text'].encode())})")
gate.ok(big["data"]["has_more"] is True, "limit=50 window has_more")
lim_err = g.tool_call_error(resp[2])
gate.eq(lim_err["path"], "$.limit", "limit>50 names limit")
gate.eq(g.tool_call_error(resp[3])["code"], "bad_value", "from beyond HW is bad_value")
gate.eq(g.tool_call_error(resp[4])["code"], "not_found", "missing topic is not_found")
gate.ok(not (prev_dir / "topics" / "no-such-topic").exists(), "missing topic read creates no directory")
# second small read sees the same window (no cursor mutation)
gate.eq(g.result_payload(resp[5])["data"]["next_offset"], 5, "preview is repeatable/read-only")

# 6. audit: writes/denials audited with hashes, no values/records/tokens; --audit-reads
gate.leg("audit records write/denial outcomes and hashes only; --audit-reads records names, never values")
audit = (flow_dir / "audit.log").read_text()
gate.ok('"outcome":"ok"' in audit and '"outcome":"denied"' in audit, "flow audit has ok and denied")
gate.ok('"tool":"moonflux_flow_apply"' in audit, "flow audit names the tool")
gate.ok('"plan_id":"sha256:' in audit and '"spec_sha":"' in audit, "flow audit carries plan/spec hashes")
gate.ok("cod-alert" not in audit and "examples/flows" not in audit and "300" not in audit,
        "flow audit contains no spec values or paths")
pipe_audit = (pipe_dir / "audit.log").read_text()
gate.ok('"tool":"moonflux_pipeline_apply"' in pipe_audit and '"outcome":"ok"' in pipe_audit,
        "pipeline audit records ok")
preview_audit = (prev_dir / "audit.log").read_text() if (prev_dir / "audit.log").exists() else ""
gate.ok("SECRET-RECORD-VALUE" not in preview_audit, "record values never enter audit")
# --audit-reads: arg names only, not values
read_dir = tmp / "audit-reads"
read_dir.mkdir()
resp = g.probe_stdio(exe, read_dir, [
    {"id": 50, "method": "tools/call", "params": {"name": "moonflux_operator_describe",
        "arguments": {"operator": "std.predicate@1.0.0"}}},
], flags=["--audit-reads"])
g.result_payload(resp[0])
ra = (read_dir / "audit.log").read_text()
gate.ok('"tool":"moonflux_operator_describe"' in ra and '"arg_names":"operator"' in ra,
        "audit-reads records tool and argument names")
gate.ok("std.predicate" not in ra, "audit-reads never records argument values")

gate.finish()
PY
