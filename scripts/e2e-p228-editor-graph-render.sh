#!/bin/bash
# E2E-P228-EDITOR-GRAPH-RENDER: the Web editor renders opt-in `spec.graph` DAGs.
#
# The page renders the kernel's model, never a second derivation (P4/P37-3).
# This gate proves the same model is now available for general-DAG documents
# and that the page actually draws it:
#
#   1. `mf_editor_view` and `pipeline view` are byte-identical for graph
#      documents too (branch + union merge + route `when`, on_no_match=
#      dead_letter + partitioning, keyed merge) and stay byte-identical for a
#      linear document. The model carries `edge_routing`, route `when` edges,
#      merge details and partitioning.
#   2. `mf_editor_validate` accepts graph documents: ok=true with
#      topology="general-dag", pipeline/topic, routing/on_no_match,
#      runnable, nodes/edges (no linear processes); linear reports keep their
#      process list; a bad graph (cycle) and bad JSON come back as structured
#      {ok:false, errors:[{path,code,message}]} / {error:[...]}, never a crash.
#   3. The page's own renderer runs (extracted from web/editor/index.html with
#      a tiny DOM stub) against the real kernel models: every node is drawn in
#      model order, every route edge is listed under its source with its
#      `when`, merge details and the model metadata (routing/on_no_match/
#      partitioning) are shown; the linear chain rendering is unchanged
#      (nodes, edge labels, read edge note).
#   4. Page integration: the load-spec UI and loaded-document mode exist; the
#      page calls the kernel for validate/view, renders the general-DAG branch
#      (including `when`), keeps loaded graph specs render-only for deploy/run/
#      consume (serve apply is linear; graph tasks run via pipeline/flow run),
#      exposes the view/load hooks, and its expected kernel ABI equals the
#      kernel's. The page's inline script parses as JavaScript.
#
# Boundaries: this slices RENDERING only. The drag builder still creates
# linear specs; loading a spec.graph document renders/validates it (no graph
# editing, no layout engine, no editor-side mbel edge-condition validation —
# the node compiles `when` at apply). `mf_editor_validate`/`mf_editor_view`
# share the same parsers as the CLI (parse_spec / parse_graph_document).
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p228.XXXXXX)"
PASS=0
fail() { echo "E2E-P228-EDITOR-GRAPH-RENDER FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P228-EDITOR-GRAPH-RENDER PASS: $*"; PASS=$((PASS + 1)); }
cleanup() { rm -rf "$WORK"; }
trap cleanup EXIT
[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }
command -v node > /dev/null 2>&1 || fail "node is required to run the page's kernel artifact"

moon build --target js apps/editor-kernel > /dev/null 2>&1 \
  || fail "the editor kernel does not build for js"
JS=$(ls "$ROOT"/_build/js/*/build/apps/editor-kernel/editor-kernel.js 2>/dev/null | head -1)
[ -n "$JS" ] || fail "editor-kernel.js is missing (moon build --target js apps/editor-kernel)"
cp "$JS" "$WORK/kernel.mjs"

# ---- fixtures ----------------------------------------------------------
cat > "$WORK/graph-branch.json" <<'JSON'
{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"p228-branch"},
 "spec":{"source":{"type":"file","path":"in.jsonl"},"topic":{"name":"p228-branch-in"},
 "state":{"topic":"p228-branch-state"},
 "graph":{"edge_routing":"first-match","on_no_match":"drop","nodes":[
   {"id":"fhi","kind":"transform","transform":{"type":"mbel-record","filter":"payload.score >= 80"}},
   {"id":"flo","kind":"transform","transform":{"type":"mbel-record","filter":"payload.score < 80"}},
   {"id":"m","kind":"merge","mode":"union"},
   {"id":"out","kind":"sink","sink":{"type":"file","path":"out.jsonl"}}],
  "edges":[{"from":"$source","to":"fhi","when":"payload.score >= 80"},
           {"from":"$source","to":"flo","when":"payload.score < 80"},
           {"from":"fhi","to":"m"},{"from":"flo","to":"m"},{"from":"m","to":"out"}]}}}
JSON

cat > "$WORK/graph-policy.json" <<'JSON'
{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"p228-policy"},
 "spec":{"source":{"type":"file","path":"in.jsonl"},"topic":{"name":"p228-policy-in"},
 "dead_letter":{"topic":"p228-policy-dlq"},
 "graph":{"edge_routing":"all","on_no_match":"dead_letter","partitions":3,
  "partition_by":"payload.score % 3","nodes":[
   {"id":"pass","kind":"transform","transform":{"type":"mbel-record","filter":"payload.score >= 0"}},
   {"id":"out","kind":"sink","sink":{"type":"topic","name":"p228-policy-out"}}],
  "edges":[{"from":"$source","to":"pass","when":"payload.score >= 0"},
           {"from":"pass","to":"out"}]}}}
JSON

cat > "$WORK/graph-keyed.json" <<'JSON'
{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"p228-keyed"},
 "spec":{"source":{"type":"file","path":"in.jsonl"},"topic":{"name":"p228-keyed-in"},
 "state":{"topic":"p228-keyed-state"},
 "graph":{"edge_routing":"all","nodes":[
   {"id":"a","kind":"transform","transform":{"type":"mbel-record","filter":"payload.score >= 80"}},
   {"id":"b","kind":"transform","transform":{"type":"mbel-record","filter":"payload.score < 80"}},
   {"id":"m","kind":"merge","mode":"keyed"},
   {"id":"out","kind":"sink","sink":{"type":"file","path":"out.jsonl"}}],
  "edges":[{"from":"$source","to":"a","when":"payload.score >= 80"},
           {"from":"$source","to":"b","when":"payload.score < 80"},
           {"from":"a","to":"m"},{"from":"b","to":"m"},{"from":"m","to":"out"}]}}}
JSON

cat > "$WORK/linear.json" <<'JSON'
{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"p228-linear"},
 "spec":{"source":{"type":"topic","name":"p228-linear-in","from":"beginning"},
 "topic":{"name":"p228-linear-in"},
 "transforms":[{"type":"expr","expr":"upper(value)"}],"sink":{"type":"stdout"}}}
JSON

cat > "$WORK/bad-cycle.json" <<'JSON'
{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"p228-cycle"},
 "spec":{"source":{"type":"file","path":"in.jsonl"},"topic":{"name":"p228-cycle-in"},
 "graph":{"nodes":[
   {"id":"a","kind":"transform","transform":{"type":"mbel-record","filter":"true"}},
   {"id":"b","kind":"transform","transform":{"type":"mbel-record","filter":"true"}},
   {"id":"out","kind":"sink","sink":{"type":"stdout"}}],
  "edges":[{"from":"$source","to":"a"},{"from":"a","to":"b"},{"from":"b","to":"a"},{"from":"a","to":"out"}]}}}
JSON

# ---- 1. CLI vs kernel byte equality + graph model shape -----------------
for name in graph-branch graph-policy graph-keyed linear; do
  "$EXE" pipeline view -f "$WORK/$name.json" > "$WORK/$name.cli" 2> "$WORK/$name.err" ||
    { cat "$WORK/$name.err"; fail "1: pipeline view failed for $name"; }
done
node --input-type=module - "$WORK/kernel.mjs" "$WORK" > "$WORK/kernel.out" <<'JS' ||
const kernel = await import(process.argv[2]);
const fs = await import("node:fs");
const dir = process.argv[3];
const out = {};
for (const name of ["graph-branch", "graph-policy", "graph-keyed", "linear"]) {
  const text = fs.readFileSync(`${dir}/${name}.json`, "utf8");
  out[name] = {
    view: kernel.mf_editor_view(text),
    validate: JSON.parse(kernel.mf_editor_validate(text)),
  };
}
out.badCycle = JSON.parse(kernel.mf_editor_validate(fs.readFileSync(`${dir}/bad-cycle.json`, "utf8")));
out.badCycleView = JSON.parse(kernel.mf_editor_view(fs.readFileSync(`${dir}/bad-cycle.json`, "utf8")));
out.badJson = JSON.parse(kernel.mf_editor_validate("{not json"));
out.linearValidate = out.linear.validate;
console.log(JSON.stringify(out));
JS
  fail "1: the page's kernel artifact failed to evaluate the fixtures"

python3 - "$WORK" <<'PY' || fail "1: kernel graph view/validate disagrees with the CLI or the expected model"
import json, pathlib, sys
w = pathlib.Path(sys.argv[1])
kernel = json.loads((w / "kernel.out").read_text())
for name in ("graph-branch", "graph-policy", "graph-keyed", "linear"):
    cli = (w / f"{name}.cli").read_text().strip()
    # console.log adds the trailing newline the CLI prints; compare lines
    view = kernel[name]["view"].strip()
    assert cli == view, f"{name}: CLI view != kernel view"
    assert kernel[name]["validate"]["ok"] is True, (name, kernel[name]["validate"])
model = json.loads((w / "graph-branch.cli").read_text())
assert model["topology"] == "general-dag" and model["edge_routing"] == "first-match"
assert model["on_no_match"] == "drop"
nodes = {n["id"]: n for n in model["nodes"]}
assert set(nodes) == {"$source", "fhi", "flo", "m", "out"}, nodes.keys()
assert nodes["m"]["kind"] == "merge" and nodes["m"]["detail"] == "merge: union", nodes["m"]
assert nodes["fhi"]["kind"] == "transform" and nodes["fhi"]["capability"] == "mbel"
by_pair = {(e["from"], e["to"]): e for e in model["edges"]}
assert by_pair[("$source", "fhi")]["when"] == "payload.score >= 80"
assert by_pair[("$source", "flo")]["when"] == "payload.score < 80"
assert "when" not in by_pair[("fhi", "m")]
assert all(n["runnable"] is True for n in model["nodes"])
policy = json.loads((w / "graph-policy.cli").read_text())
assert policy["edge_routing"] == "all" and policy["on_no_match"] == "dead_letter"
assert policy["partitioning"] == {"partitions": 3, "by": "payload.score % 3"}, policy.get("partitioning")
keyed = json.loads((w / "graph-keyed.cli").read_text())
assert keyed["edge_routing"] == "all"
kn = {n["id"]: n for n in keyed["nodes"]}
assert kn["m"]["detail"] == "merge: keyed", kn["m"]
linear = json.loads((w / "linear.cli").read_text())
assert "topology" not in linear and linear["pipeline"] == "p228-linear"
# validation reports
v = kernel["graph-branch"]["validate"]
assert v["topology"] == "general-dag" and v["pipeline"] == "p228-branch" and v["topic"] == "p228-branch-in"
assert v["edge_routing"] == "first-match" and v["on_no_match"] == "drop" and v["runnable"] is True
assert len(v["nodes"]) == 5 and len(v["edges"]) == 5 and "processes" not in v
vp = kernel["graph-policy"]["validate"]
assert vp["topology"] == "general-dag" and vp["edge_routing"] == "all"
assert vp["on_no_match"] == "dead_letter" and vp["partitioning"]["partitions"] == 3
vl = kernel["linearValidate"]
assert vl["ok"] is True and vl["topology"] == "linear-chain-with-fanout"
assert vl["pipeline"] == "p228-linear" and vl["topic"] == "p228-linear-in"
assert isinstance(vl["processes"], list) and len(vl["processes"]) >= 1
assert "nodes" not in vl
# structured refusals
bc = kernel["badCycle"]
assert bc["ok"] is False and bc["errors"], bc
assert bc["errors"][0]["code"] == "bad-value" and "cycle" in bc["errors"][0]["message"], bc
assert "path" in bc["errors"][0] and "graph" in bc["errors"][0]["path"], bc
bcv = kernel["badCycleView"]
assert "error" in bcv and "cycle" in bcv["error"][0]["message"], bcv
bj = kernel["badJson"]
assert bj["ok"] is False and bj["errors"][0]["code"] == "invalid-json", bj
PY
pass "1. mf_editor_view equals pipeline view for graph and linear docs; graph model carries routing, when edges, merge details and partitioning; validate reports general-dag with nodes/edges and refuses bad graphs with structured errors"

# ---- 2. the page's own renderer, executed with a DOM stub ---------------
node --input-type=module - "$WORK/kernel.mjs" "$ROOT/web/editor/index.html" "$WORK/linear.json" > "$WORK/render.out" <<'JS' ||
const kernel = await import(process.argv[2]);
const fs = await import("node:fs");
const html = fs.readFileSync(process.argv[3], "utf8");
const linearText = fs.readFileSync(process.argv[4], "utf8");
const start = html.indexOf("function renderGraph(model)");
const end = html.indexOf('$("btn-tasks").addEventListener');
if (start < 0 || end < 0 || end <= start) throw new Error("render functions not found in page");
const src = html.slice(start, end);

class El {
  constructor(tag) { this.tagName = tag; this.children = []; this._text = ""; this.className = ""; this.title = ""; this.dataset = {}; }
  set textContent(v) { this._text = String(v); if (v === "") this.children = []; }
  get textContent() { return this._text; }
  append(...kids) { for (const k of kids) this.children.push(k); }
}
const host = new El("div");
const document = { createElement: (tag) => new El(tag) };
const $ = (id) => (id === "graph" ? host : null);
const api = new Function("document", "$", src + "\nreturn { renderGraph };")(document, $);

function texts(el) {
  const out = [];
  if (el._text) out.push(el._text);
  for (const c of el.children) out.push(...texts(c));
  return out;
}
function run(model) {
  host.textContent = "";
  api.renderGraph(model);
  return {
    all: texts(host),
    nodes: host.children.filter((c) => (c.className || "").startsWith("node ")).map((c) => texts(c)),
    edges: host.children.filter((c) => c.className === "edge").map((c) => c._text),
  };
}
const out = {};
for (const name of ["graph-branch", "graph-policy", "graph-keyed"]) {
  const m = JSON.parse(kernel.mf_editor_view(fs.readFileSync(process.argv[2].replace("kernel.mjs", `${name}.json`), "utf8")));
  out[name] = run(m);
}
out.linear = run(JSON.parse(kernel.mf_editor_view(linearText)));
console.log(JSON.stringify(out));
JS
  fail "2: the page's renderer failed under the DOM stub"

python3 - "$WORK" <<'PY' || fail "2: the page renderer did not draw the graph model / regressed the linear chain"
import json, pathlib, sys
w = pathlib.Path(sys.argv[1])
r = json.loads((w / "render.out").read_text())
g = r["graph-branch"]
joined = "\n".join(g["all"])
assert "topology: general-dag" in joined and "routing=first-match" in joined and "on_no_match=drop" in joined, joined
for nid in ("$source", "fhi", "flo", "m", "out"):
    assert any(nid in t for n in g["nodes"] for t in n), (nid, g["nodes"])
assert any("merge: union" in t for n in g["nodes"] for t in n), g["nodes"]
assert g["edges"] == [
    "route → fhi when payload.score >= 80",
    "route → flo when payload.score < 80",
    "route → m",
    "route → m",
    "route → out",
], g["edges"]
p = r["graph-policy"]
pj = "\n".join(p["all"])
assert "routing=all" in pj and "on_no_match=dead_letter" in pj and "partitions=3 by=payload.score % 3" in pj, pj
assert p["edges"] == ["route → pass when payload.score >= 0", "route → out"], p["edges"]
k = r["graph-keyed"]
assert any("merge: keyed" in t for n in k["nodes"] for t in n), k["nodes"]
assert k["edges"] == ["route → a when payload.score >= 80", "route → b when payload.score < 80",
                      "route → m", "route → m", "route → out"], k["edges"]
# linear chain: nodes and consume/append labels + read-edge note still rendered
lin = r["linear"]
lin_all = "\n".join(lin["all"])
for nid in ("source-runner", "broker", "transform-0", "sink-runner"):
    assert any(nid in t for t in lin["all"]), (nid, lin["all"])
assert any("append → broker" in t for t in lin["all"]), lin["all"]
assert any("read → source-runner" in t for t in lin["all"]), lin["all"]
assert lin["edges"] == [
    "append → broker",
    "consume → transform-0",
    "consume → sink-runner",
], lin["edges"]
PY
pass "2. the page renderer draws every graph node and route edge (with when), merge details and model metadata; the linear chain rendering is unchanged"

# ---- 3. page integration + ABI -----------------------------------------
python3 - "$ROOT/web/editor/index.html" <<'PY' || fail "3: page integration for loaded specs / graph rendering is incomplete"
import pathlib, re, sys
html = pathlib.Path(sys.argv[1]).read_text(encoding="utf-8")
need = [
    'id="spec-load"',
    'id="btn-load-spec"',
    'id="btn-builder-spec"',
    'loadedSpec',
    'loadedGraph',
    'model.topology === "general-dag"',
    'function renderDagModel',
    'edge.when',
    'topology: ${model.topology}',
    'mf_editor_validate',
    'mf_editor_view',
    'if (loadedGraph) return say(',
    'view: () => lastViewModel',
    'loadSpec:',
    'loadedGraph, activeName, activeTopic',
    'A loaded <code>spec.graph</code> document is',
    'render-only',
]
missing = [n for n in need if n not in html]
assert not missing, missing
# the page never parses a loaded document itself
assert 'JSON.parse(loadedSpec' not in html and 'JSON.parse($("spec-load")' not in html
assert 'kernel.mf_editor_view(candidate)' in html
assert 'kernel.mf_editor_validate(candidate)' in html
assert html.count('if (loadedGraph) return say(') >= 2
PY
# the page's inline script must parse as JavaScript
python3 - "$ROOT/web/editor/index.html" "$WORK/page.mjs" <<'PY' || fail "3: could not extract the page script"
import pathlib, sys
html = pathlib.Path(sys.argv[1]).read_text(encoding="utf-8")
start = html.index('<script type="module">') + len('<script type="module">')
end = html.index("</script>", start)
pathlib.Path(sys.argv[2]).write_text(html[start:end], encoding="utf-8")
PY
node --check "$WORK/page.mjs" || fail "3: the page script has a syntax error"
KERNEL_ABI=$(node --input-type=module -e "const k=await import('$WORK/kernel.mjs'); console.log(k.mf_editor_abi_version())")
PAGE_ABI=$(sed -n 's/.*this page expects \([0-9]*\);.*/\1/p' "$ROOT/web/editor/index.html" | head -1)
[ -n "$PAGE_ABI" ] || fail "3: the page does not state the ABI it expects"
[ "$PAGE_ABI" = "$KERNEL_ABI" ] || fail "3: the page expects ABI $PAGE_ABI but the kernel reports $KERNEL_ABI"
[ "$KERNEL_ABI" = "6" ] || fail "3: the editor kernel ABI should be 6 for the graph-aware view/validate surface (got $KERNEL_ABI)"
pass "3. page integration: load-spec UI, loaded-document render path, graph renderer and render-only guards exist, the script parses, and the page/kernel ABI agree at 6"

echo "E2E-P228-EDITOR-GRAPH-RENDER: $PASS passed"
