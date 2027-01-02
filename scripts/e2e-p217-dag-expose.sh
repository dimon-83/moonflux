#!/bin/bash
# E2E-P217-DAG-EXPOSE: B4 — the general static graph on the operator surface.
#
#   1. `pipeline plan` accepts a graph spec and prints the graph contract:
#      topology=general-dag, branching=edge-routing, general_dag=supported,
#      dag_atomicity=unsupported, plus nodes/edges with `when`.
#   2. `pipeline apply` stores a graph task, `pipeline list` shows it, an
#      upsert keeps sibling tasks, `--replace` replaces the set, and
#      `pipeline run --name` executes the stored graph (first-match split).
#   3. `--set` accepts bare graph specs and stored graph tasks alongside a
#      legacy linear task; every task runs by name from the stored set.
#   4. plan diff against an applied graph reports a transform change as
#      `~ node <id> [transform]`, shows edge `when` changes, and reports a
#      node kind change as `[transform] -> [merge(union)]`; an unchanged
#      graph prints no diff.
#   5. `pipeline view` renders the graph model: topology general-dag, merge
#      nodes, and route edges carrying their `when`.
#   6. an invalid edge condition is refused by name at apply (single spec
#      and set import), naming the edge path, and nothing is stored.
#   7. the legacy linear spec keeps its exact plan semantics, view model and
#      apply/run-by-name behaviour (no graph lines leak into it).
#   8. the cluster path accepts the same graph document: `apply --remote`
#      (upsert and --set), `list --remote`, node adoption, running the adopted
#      task by name; an invalid edge condition is refused by the control plane,
#      and a node refuses a set whose graph has a bad edge (keeping its old set).
#   9. `pipeline plan` itself refuses an invalid edge condition by path, and
#      reports a graph<->linear replacement honestly (no misleading "none"
#      applied state and no process diff against the old graph's base spec).
#
# The runtime semantics (routing, state, outbox, merge) are pinned by
# p215/p216; the architecture contract is p172.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p217.XXXXXX)"
SC_PORT="${MOONFLUX_P217_SC_PORT:-21117}"
NODE_PORT="${MOONFLUX_P217_NODE_PORT:-21118}"
SC="127.0.0.1:$SC_PORT"
PIDS=""
PASS=0

fail() { echo "E2E-P217-DAG-EXPOSE FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P217-DAG-EXPOSE PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  for pid in $PIDS; do kill -9 "$pid" 2>/dev/null; done
  wait 2>/dev/null
  [ -n "$WORK" ] || return 0
  GATE_REAP_TARGET="$WORK" "$ROOT/scripts/gate-reap.sh" 2>/dev/null || true
  rm -rf "$WORK"
}
trap 'status=$?; cleanup; exit "$status"' EXIT
[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }

wait_listen() { # port tenths
  local port="$1" tenths="${2:-80}" i=0
  while [ "$i" -lt "$tenths" ]; do
    lsof -i ":$port" -sTCP:LISTEN > /dev/null 2>&1 && return 0
    sleep 0.1
    i=$((i + 1))
  done
  return 1
}

wait_log() { # file pattern tenths
  local file="$1" pattern="$2" tenths="${3:-150}" i=0
  while [ "$i" -lt "$tenths" ]; do
    grep -q "$pattern" "$file" 2>/dev/null && return 0
    sleep 0.1
    i=$((i + 1))
  done
  return 1
}

# Shared inputs: a two-record split for every graph in this gate.
printf '{"score":90,"name":"hi"}\n{"score":10,"name":"lo"}\n' > "$WORK/in.jsonl"
printf '{"v":5}\n' > "$WORK/lin-in.jsonl"

# graph.json: two conditional branches to two file sinks (5 nodes, 4 edges).
cat > "$WORK/graph.json" <<JSON
{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"dag-b4"},"spec":{"source":{"type":"file","path":"$WORK/in.jsonl"},"topic":{"name":"dag-b4-in"},"graph":{"edge_routing":"first-match","nodes":[{"id":"fhi","kind":"transform","transform":{"type":"mbel-record","filter":"payload.score >= 80"}},{"id":"flo","kind":"transform","transform":{"type":"mbel-record","filter":"payload.score < 80"}},{"id":"oh","kind":"sink","sink":{"type":"file","path":"$WORK/hi.jsonl"}},{"id":"ol","kind":"sink","sink":{"type":"file","path":"$WORK/lo.jsonl"}}],"edges":[{"from":"\$source","to":"fhi","when":"payload.score >= 80"},{"from":"\$source","to":"flo","when":"payload.score < 80"},{"from":"fhi","to":"oh"},{"from":"flo","to":"ol"}]}}}
JSON

# graph-merge.json: two branches union-merge before stdout (for view).
cat > "$WORK/graph-merge.json" <<JSON
{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"dag-merge"},"spec":{"source":{"type":"file","path":"$WORK/in.jsonl"},"topic":{"name":"dag-merge-in"},"graph":{"nodes":[{"id":"fhi","kind":"transform","transform":{"type":"mbel-record","filter":"payload.score >= 80"}},{"id":"flo","kind":"transform","transform":{"type":"mbel-record","filter":"payload.score < 80"}},{"id":"m","kind":"merge","mode":"union"},{"id":"out","kind":"sink","sink":{"type":"stdout"}}],"edges":[{"from":"\$source","to":"fhi","when":"payload.score >= 80"},{"from":"\$source","to":"flo","when":"payload.score < 80"},{"from":"fhi","to":"m"},{"from":"flo","to":"m"},{"from":"m","to":"out"}]}}}
JSON

# linear.json: the legacy shape that must not change.
cat > "$WORK/linear.json" <<JSON
{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"legacy-1"},"spec":{"source":{"type":"file","path":"$WORK/lin-in.jsonl"},"topic":{"name":"legacy-1-in"},"sink":{"type":"stdout"}}}
JSON

# ---- 1. plan declares the graph contract ----------------------------------
"$EXE" pipeline plan --file "$WORK/graph.json" --data-dir "$WORK/d-plan" \
  > "$WORK/plan.out" 2>&1 ||
  { cat "$WORK/plan.out" >&2; fail "1: pipeline plan refused a valid graph"; }
grep -qxF 'semantics: delivery=at-least-once; exactly_once=unsupported; transactions=unsupported; leader_epoch=absent; topology=general-dag; branching=edge-routing; edge_routing=first-match; general_dag=supported; dag_atomicity=unsupported; extra_sources=0; sinks=2; outbox=off' "$WORK/plan.out" ||
  { cat "$WORK/plan.out" >&2; fail "1: graph semantics declaration is missing or wrong"; }
grep -qxF 'graph: routing=first-match; nodes=5; edges=4' "$WORK/plan.out" ||
  { cat "$WORK/plan.out" >&2; fail "1: graph summary line is missing"; }
grep -qxF '  $source [source]' "$WORK/plan.out" &&
  grep -qxF '  fhi [transform]' "$WORK/plan.out" &&
  grep -qxF '  oh [sink]' "$WORK/plan.out" &&
  grep -qxF '  $source -> fhi [when: payload.score >= 80]' "$WORK/plan.out" &&
  grep -qxF '  fhi -> oh' "$WORK/plan.out" ||
  { cat "$WORK/plan.out" >&2; fail "1: graph nodes/edges are not listed with their conditions"; }
grep -qxF 'applied state: none (full create)' "$WORK/plan.out" ||
  { cat "$WORK/plan.out" >&2; fail "1: fresh graph plan should report no applied state"; }
pass "1: plan states general-dag, edge routing, non-atomic delivery, and lists nodes/edges with when"

# ---- 2. apply / list / upsert / replace / run by name ---------------------
"$EXE" pipeline apply --file "$WORK/graph.json" --data-dir "$WORK/d-run" \
  > "$WORK/apply.out" 2>&1 ||
  { cat "$WORK/apply.out" >&2; fail "2: pipeline apply refused a valid graph"; }
grep -qF 'added task dag-b4: 5 nodes, 4 edges, 1 task(s) in the set' "$WORK/apply.out" ||
  { cat "$WORK/apply.out" >&2; fail "2: graph apply message is not the graph shape"; }
"$EXE" pipeline list --data-dir "$WORK/d-run" > "$WORK/list.out" 2>&1 ||
  { cat "$WORK/list.out" >&2; fail "2: pipeline list failed after graph apply"; }
grep -qE '^dag-b4[[:space:]]+topic=dag-b4-in[[:space:]]+transforms=2' "$WORK/list.out" ||
  { cat "$WORK/list.out" >&2; fail "2: list does not show the stored graph task"; }

"$EXE" pipeline apply --file "$WORK/linear.json" --data-dir "$WORK/d-run" \
  > "$WORK/apply2.out" 2>&1 ||
  { cat "$WORK/apply2.out" >&2; fail "2: apply of a sibling legacy task failed"; }
"$EXE" pipeline apply --file "$WORK/graph.json" --data-dir "$WORK/d-run" \
  > "$WORK/apply3.out" 2>&1 ||
  { cat "$WORK/apply3.out" >&2; fail "2: re-apply of the graph task failed"; }
grep -qF 'updated task dag-b4: 5 nodes, 4 edges, 2 task(s) in the set' "$WORK/apply3.out" ||
  { cat "$WORK/apply3.out" >&2; fail "2: graph upsert did not preserve the sibling task"; }
"$EXE" pipeline apply --replace --file "$WORK/graph.json" --data-dir "$WORK/d-run" \
  > "$WORK/replace.out" 2>&1 ||
  { cat "$WORK/replace.out" >&2; fail "2: --replace with a graph task failed"; }
grep -qF 'replaced the set with task dag-b4: 5 nodes, 4 edges' "$WORK/replace.out" ||
  { cat "$WORK/replace.out" >&2; fail "2: --replace message is not the graph shape"; }
"$EXE" pipeline list --data-dir "$WORK/d-run" > "$WORK/list2.out" 2>&1 ||
  { cat "$WORK/list2.out" >&2; fail "2: pipeline list failed after --replace"; }
if grep -q 'legacy-1' "$WORK/list2.out"; then
  cat "$WORK/list2.out" >&2
  fail "2: --replace with a graph task left the sibling task in the set"
fi

"$EXE" pipeline run --name dag-b4 --data-dir "$WORK/d-run" \
  > "$WORK/run.out" 2> "$WORK/run.err" ||
  { tail -20 "$WORK/run.err" >&2; fail "2: pipeline run --name refused the stored graph task"; }
[ -f "$WORK/hi.jsonl" ] && [ -f "$WORK/lo.jsonl" ] ||
  { tail -20 "$WORK/run.err" >&2; fail "2: stored graph run wrote no branch outputs"; }
python3 - "$WORK/hi.jsonl" "$WORK/lo.jsonl" <<'PY' ||
import json, sys
hi_path, lo_path = sys.argv[1:]
hi = [json.loads(l) for l in open(hi_path, encoding="utf-8") if l.strip()]
lo = [json.loads(l) for l in open(lo_path, encoding="utf-8") if l.strip()]
assert hi == [{"score": 90, "name": "hi"}], hi
assert lo == [{"score": 10, "name": "lo"}], lo
PY
  fail "2: stored graph run did not split records along the edge conditions"
pass "2: apply/list/upsert/replace store the graph task; run --name executes it"

# ---- 3. task set with bare graph, stored graph and legacy tasks -----------
python3 - "$WORK" <<'PY'
import json, sys
w = sys.argv[1]
bare = json.load(open(w + "/graph.json"))
bare["metadata"]["name"] = "dag-bare"
bare["spec"]["topic"]["name"] = "dag-bare-in"
bare["spec"]["graph"]["nodes"][0]["id"] = "pass"
bare["spec"]["graph"]["nodes"][1]["id"] = "drop"
bare["spec"]["graph"]["nodes"][2]["sink"]["path"] = w + "/bare.out"
bare["spec"]["graph"]["nodes"][3]["sink"]["path"] = w + "/bare-drop.out"
bare["spec"]["graph"]["edges"] = [
    {"from": "$source", "to": "pass", "when": "payload.score >= 80"},
    {"from": "$source", "to": "drop", "when": "payload.score < 80"},
    {"from": "pass", "to": "bare-pass"},
    {"from": "drop", "to": "bare-drop"},
]
bare["spec"]["graph"]["nodes"][2]["id"] = "bare-pass"
bare["spec"]["graph"]["nodes"][3]["id"] = "bare-drop"

stored = json.load(open(w + "/graph-merge.json"))
stored["metadata"]["name"] = "dag-stored"
stored["spec"]["topic"]["name"] = "dag-stored-in"
stored["spec"]["graph"]["nodes"][3]["sink"] = {"type": "file", "path": w + "/stored.out"}

legacy = json.load(open(w + "/linear.json"))
legacy["spec"]["sink"] = {"type": "file", "path": w + "/lin.out"}

set_doc = {"pipelines": [
    bare,
    {"pipeline": "dag-stored", "spec": stored, "restart": "on-failure", "enabled": True},
    legacy,
]}
json.dump(set_doc, open(w + "/set.json", "w"))
json.dump(bare, open(w + "/bare.json", "w"))
json.dump(stored, open(w + "/stored.json", "w"))
PY
"$EXE" pipeline apply --set --file "$WORK/set.json" --data-dir "$WORK/d-set" \
  > "$WORK/set.out" 2>&1 ||
  { cat "$WORK/set.out" >&2; fail "3: --set refused a mixed graph/legacy task set"; }
grep -qF 'applied 3 task(s) as the whole set' "$WORK/set.out" ||
  { cat "$WORK/set.out" >&2; fail "3: --set did not apply all three tasks"; }
"$EXE" pipeline list --data-dir "$WORK/d-set" > "$WORK/set-list.out" 2>&1 ||
  { cat "$WORK/set-list.out" >&2; fail "3: pipeline list failed for the mixed task set"; }
grep -qE '^dag-bare[[:space:]]+topic=dag-bare-in[[:space:]]+transforms=2' "$WORK/set-list.out" ||
  { cat "$WORK/set-list.out" >&2; fail "3: bare graph task is missing from list"; }
grep -qE '^dag-stored[[:space:]]+topic=dag-stored-in[[:space:]]+transforms=2' "$WORK/set-list.out" ||
  { cat "$WORK/set-list.out" >&2; fail "3: stored graph task is missing from list"; }
grep -qE '^legacy-1[[:space:]]+topic=legacy-1-in[[:space:]]+transforms=0' "$WORK/set-list.out" ||
  { cat "$WORK/set-list.out" >&2; fail "3: legacy task is missing from list"; }

"$EXE" pipeline plan --file "$WORK/bare.json" --data-dir "$WORK/d-set" \
  > "$WORK/set-plan.out" 2>&1 ||
  { cat "$WORK/set-plan.out" >&2; fail "3: plan of the bare graph task failed"; }
grep -qxF 'applied state: dag-bare' "$WORK/set-plan.out" &&
  ! grep -qF 'graph diff:' "$WORK/set-plan.out" ||
  { cat "$WORK/set-plan.out" >&2; fail "3: stored bare graph should match its plan with no diff"; }

for task in dag-bare dag-stored legacy-1; do
  "$EXE" pipeline run --name "$task" --data-dir "$WORK/d-set" \
    > "$WORK/run-$task.out" 2> "$WORK/run-$task.err" ||
    { tail -20 "$WORK/run-$task.err" >&2; fail "3: run --name $task failed"; }
done
python3 - "$WORK/bare.out" "$WORK/bare-drop.out" "$WORK/stored.out" "$WORK/lin.out" <<'PY' ||
import json, sys
bare, drop, stored, lin = sys.argv[1:]
def rows(path):
    return [json.loads(l) for l in open(path, encoding="utf-8") if l.strip()]
assert rows(bare) == [{"score": 90, "name": "hi"}], rows(bare)
assert rows(drop) == [{"score": 10, "name": "lo"}], rows(drop)
assert sorted(r["score"] for r in rows(stored)) == [10, 90], rows(stored)
assert rows(lin) == [{"v": 5}], rows(lin)
PY
  fail "3: task-set runs did not execute the stored graph/legacy tasks"
pass "3: --set stores bare and wrapped graph tasks beside a legacy task; all run by name"

# ---- 4. graph diff against the applied task --------------------------------
"$EXE" pipeline apply --file "$WORK/graph.json" --data-dir "$WORK/d-diff" \
  > /dev/null 2>&1 ||
  fail "4: apply for diff setup failed"
python3 - "$WORK" <<'PY'
import json, sys
w = sys.argv[1]
g = json.load(open(w + "/graph.json"))
changed = json.loads(json.dumps(g))
changed["spec"]["graph"]["nodes"][0]["transform"]["filter"] = "payload.score >= 95"
changed["spec"]["graph"]["edges"][0]["when"] = "payload.score >= 95"
json.dump(changed, open(w + "/graph-filter.json", "w"))
kind = json.loads(json.dumps(g))
kind["spec"]["graph"]["nodes"][0] = {"id": "fhi", "kind": "merge", "mode": "union"}
json.dump(kind, open(w + "/graph-kind.json", "w"))
PY
"$EXE" pipeline plan --file "$WORK/graph-filter.json" --data-dir "$WORK/d-diff" \
  > "$WORK/diff-filter.out" 2>&1 ||
  { cat "$WORK/diff-filter.out" >&2; fail "4: plan of the changed graph failed"; }
grep -qxF '~ node fhi [transform]' "$WORK/diff-filter.out" &&
  grep -qxF '~ edge $source -> fhi: when payload.score >= 80 -> payload.score >= 95' "$WORK/diff-filter.out" ||
  { cat "$WORK/diff-filter.out" >&2; fail "4: transform/edge diff lines are missing"; }
"$EXE" pipeline plan --file "$WORK/graph-kind.json" --data-dir "$WORK/d-diff" \
  > "$WORK/diff-kind.out" 2>&1 ||
  { cat "$WORK/diff-kind.out" >&2; fail "4: plan of the kind-changed graph failed"; }
grep -qxF '~ node fhi: [transform] -> [merge(union)]' "$WORK/diff-kind.out" ||
  { cat "$WORK/diff-kind.out" >&2; fail "4: node kind diff line is missing"; }
"$EXE" pipeline plan --file "$WORK/graph.json" --data-dir "$WORK/d-diff" \
  > "$WORK/diff-same.out" 2>&1 ||
  { cat "$WORK/diff-same.out" >&2; fail "4: plan of the unchanged graph failed"; }
if grep -qF 'graph diff:' "$WORK/diff-same.out"; then
  cat "$WORK/diff-same.out" >&2
  fail "4: unchanged graph printed a diff"
fi
pass "4: applied graph diff reports node/edge changes and stays empty when unchanged"

# ---- 5. view renders the graph model ---------------------------------------
"$EXE" pipeline view --file "$WORK/graph-merge.json" > "$WORK/view.json" 2> "$WORK/view.err" ||
  { cat "$WORK/view.err" >&2; fail "5: pipeline view failed on a graph spec"; }
python3 - "$WORK/view.json" <<'PY' ||
import json, sys
doc = json.load(open(sys.argv[1], encoding="utf-8"))
assert doc["model"] == 1, doc
assert doc["pipeline"] == "dag-merge", doc
assert doc["topic"] == "dag-merge-in", doc
assert doc["topology"] == "general-dag", doc
nodes = {n["id"]: n for n in doc["nodes"]}
assert set(nodes) == {"$source", "fhi", "flo", "m", "out"}, nodes
assert nodes["$source"]["kind"] == "source", nodes["$source"]
assert nodes["fhi"]["kind"] == "transform" and nodes["fhi"]["capability"] == "mbel", nodes["fhi"]
assert nodes["m"]["kind"] == "merge" and nodes["m"]["detail"] == "merge: union", nodes["m"]
assert nodes["m"]["role"] == "merge-runner" and nodes["m"]["runnable"] is True, nodes["m"]
assert nodes["out"]["kind"] == "sink", nodes["out"]
edges = doc["edges"]
assert len(edges) == 5, edges
assert all(e["kind"] == "route" for e in edges), edges
by_pair = {(e["from"], e["to"]): e for e in edges}
assert by_pair[("$source", "fhi")]["when"] == "payload.score >= 80", by_pair[("$source", "fhi")]
assert by_pair[("$source", "flo")]["when"] == "payload.score < 80", by_pair[("$source", "flo")]
assert "when" not in by_pair[("fhi", "m")], by_pair[("fhi", "m")]
assert "when" not in by_pair[("m", "out")], by_pair[("m", "out")]
PY
  fail "5: graph view model does not match the graph IR"
pass "5: view renders general-dag with merge nodes and route edges carrying when"

# ---- 6. invalid edge condition is refused by name --------------------------
python3 - "$WORK" <<'PY'
import json, sys
w = sys.argv[1]
bad = json.load(open(w + "/graph.json"))
bad["metadata"]["name"] = "dag-bad-edge"
bad["spec"]["graph"]["edges"][0]["when"] = "payload.score >>> 80"
json.dump(bad, open(w + "/bad.json", "w"))
json.dump({"pipelines": [bad]}, open(w + "/badset.json", "w"))
PY
if "$EXE" pipeline apply --file "$WORK/bad.json" --data-dir "$WORK/d-bad" \
    > "$WORK/bad.out" 2> "$WORK/bad.err"; then
  fail "6: apply accepted a graph with an invalid mbel edge condition"
fi
grep -qF 'graph edge rejected' "$WORK/bad.err" &&
  grep -qF '$.spec.graph.edges[0].when' "$WORK/bad.err" &&
  grep -qF 'invalid edge condition' "$WORK/bad.err" ||
  { cat "$WORK/bad.err" >&2; fail "6: single-spec refusal did not name the edge condition"; }
if "$EXE" pipeline apply --set --file "$WORK/badset.json" --data-dir "$WORK/d-badset" \
    > "$WORK/badset.out" 2> "$WORK/badset.err"; then
  fail "6: set import accepted a graph with an invalid mbel edge condition"
fi
grep -qF 'graph edge rejected' "$WORK/badset.err" &&
  grep -qF '$.spec.graph.edges[0].when' "$WORK/badset.err" ||
  { cat "$WORK/badset.err" >&2; fail "6: set-import refusal did not name the edge condition"; }
"$EXE" pipeline list --data-dir "$WORK/d-bad" > "$WORK/bad-list.out" 2>&1 || true
if grep -q 'dag-bad-edge' "$WORK/bad-list.out"; then
  cat "$WORK/bad-list.out" >&2
  fail "6: a rejected graph task was stored"
fi
pass "6: invalid edge conditions are refused by name at apply and set import, storing nothing"

# ---- 7. legacy linear path is unchanged ------------------------------------
"$EXE" pipeline plan --file "$WORK/linear.json" --data-dir "$WORK/d-legacy" \
  > "$WORK/lin-plan.out" 2>&1 ||
  { cat "$WORK/lin-plan.out" >&2; fail "7: legacy linear plan failed"; }
grep -qxF 'semantics: delivery=at-least-once; exactly_once=unsupported; transactions=unsupported; leader_epoch=absent; topology=linear-chain-with-fanout; branching=sink-fanout-only; general_dag=unsupported; extra_sources=0; sinks=1; outbox=off' "$WORK/lin-plan.out" ||
  { cat "$WORK/lin-plan.out" >&2; fail "7: legacy plan semantics changed"; }
if grep -qE '^graph: |^graph diff:' "$WORK/lin-plan.out"; then
  cat "$WORK/lin-plan.out" >&2
  fail "7: graph lines leaked into the legacy linear plan"
fi
"$EXE" pipeline view --file "$WORK/linear.json" > "$WORK/lin-view.json" 2>&1 ||
  { cat "$WORK/lin-view.json" >&2; fail "7: legacy linear view failed"; }
python3 - "$WORK/lin-view.json" <<'PY' ||
import json, sys
doc = json.load(open(sys.argv[1], encoding="utf-8"))
assert "topology" not in doc, doc.keys()
assert [n["id"] for n in doc["nodes"]] == ["broker", "source-runner", "sink-runner"], doc["nodes"]
assert all("when" not in e for e in doc["edges"]), doc["edges"]
PY
  fail "7: legacy view model changed"
"$EXE" pipeline apply --file "$WORK/linear.json" --data-dir "$WORK/d-legacy" \
  > "$WORK/lin-apply.out" 2>&1 ||
  { cat "$WORK/lin-apply.out" >&2; fail "7: legacy linear apply failed"; }
"$EXE" pipeline run --name legacy-1 --data-dir "$WORK/d-legacy" \
  > "$WORK/lin-run.out" 2> "$WORK/lin-run.err" ||
  { tail -20 "$WORK/lin-run.err" >&2; fail "7: legacy run --name failed"; }
grep -qF '{"v":5}' "$WORK/lin-run.out" ||
  { cat "$WORK/lin-run.out" >&2; fail "7: legacy run output changed"; }
pass "7: legacy linear plan/view/apply/run are unchanged and carry no graph lines"

# ---- 8. cluster: remote apply, adoption, run by name, bad edge -----------
# The cluster applies the SAME document through the control plane; the node
# adopts it into its own task set and runs it by name.
python3 - "$WORK" <<'PY'
import json, sys
w = sys.argv[1]
g = json.load(open(w + "/graph.json"))
cluster = json.loads(json.dumps(g))
cluster["metadata"]["name"] = "dag-cluster"
cluster["spec"]["topic"]["name"] = "dag-cluster-in"
cluster["spec"]["graph"]["nodes"][2]["sink"]["path"] = w + "/cluster.out"
cluster["spec"]["graph"]["nodes"][3]["sink"]["path"] = w + "/cluster-lo.out"
json.dump(cluster, open(w + "/cluster.json", "w"))
bad = json.loads(json.dumps(cluster))
bad["metadata"]["name"] = "dag-cluster-bad"
bad["spec"]["topic"]["name"] = "dag-cluster-bad-in"
bad["spec"]["graph"]["edges"][0]["when"] = "payload.score >>> 80"
json.dump(bad, open(w + "/cluster-bad.json", "w"))
json.dump({"pipelines": [bad]}, open(w + "/cluster-bad-set.json", "w"))
PY
mkdir -p "$WORK/sc"
"$EXE" sc --listen "$SC" --data-dir "$WORK/sc" > "$WORK/sc.log" 2>&1 &
SC_PID=$!
PIDS="$PIDS $SC_PID"
wait_listen "$SC_PORT" || { cat "$WORK/sc.log" >&2; fail "8: the control plane did not start"; }

"$EXE" pipeline apply --remote "$SC" --file "$WORK/cluster.json" \
  > "$WORK/cluster-apply.out" 2>&1 ||
  { cat "$WORK/cluster-apply.out" >&2; fail "8: remote apply refused a graph spec"; }
grep -qF 'upsert published to the cluster at revision 1' "$WORK/cluster-apply.out" ||
  { cat "$WORK/cluster-apply.out" >&2; fail "8: remote graph upsert did not publish revision 1"; }
"$EXE" pipeline list --remote "$SC" > "$WORK/cluster-list.out" 2>&1 ||
  { cat "$WORK/cluster-list.out" >&2; fail "8: remote list failed"; }
grep -qE '^dag-cluster[[:space:]]+topic=dag-cluster-in[[:space:]]+transforms=2' "$WORK/cluster-list.out" &&
  grep -qxF 'cluster_revision=1' "$WORK/cluster-list.out" ||
  { cat "$WORK/cluster-list.out" >&2; fail "8: remote list does not show the graph task at revision 1"; }

"$EXE" spu --id n1 --listen "127.0.0.1:$NODE_PORT" --data-dir "$WORK/n-cluster" \
  --sc "$SC" > "$WORK/n-cluster.log" 2>&1 &
NODE_PID=$!
PIDS="$PIDS $NODE_PID"
wait_log "$WORK/n-cluster.log" 'task set revision 1 adopted (1 task(s): dag-cluster)' 200 ||
  { cat "$WORK/n-cluster.log" >&2; fail "8: the node did not adopt the graph task set"; }
python3 - "$WORK/n-cluster/topology.json" <<'PY' ||
import json, sys
doc = json.load(open(sys.argv[1], encoding="utf-8"))
assert doc["cluster_revision"] == 1, doc.get("cluster_revision")
task = doc["pipelines"][0]
assert task["pipeline"] == "dag-cluster", task.get("pipeline")
assert "graph" in task["spec"]["spec"], task["spec"]["spec"].keys()
PY
  fail "8: the adopted node set does not carry the graph document at revision 1"

# The control plane refuses a bad edge for both one-spec and set publishes,
# and a refused publish does not move the revision.
if "$EXE" pipeline apply --remote "$SC" --file "$WORK/cluster-bad.json" \
    > "$WORK/cluster-bad-single.out" 2>&1; then
  cat "$WORK/cluster-bad-single.out" >&2
  fail "8: remote single apply accepted a graph with an invalid edge"
fi
grep -qF 'graph edge rejected' "$WORK/cluster-bad-single.out" &&
  grep -qF '$.spec.graph.edges[0].when' "$WORK/cluster-bad-single.out" ||
  { cat "$WORK/cluster-bad-single.out" >&2; fail "8: remote single refusal did not name the edge"; }
if "$EXE" pipeline apply --remote "$SC" --set --file "$WORK/cluster-bad-set.json" \
    > "$WORK/cluster-bad-set.out" 2>&1; then
  cat "$WORK/cluster-bad-set.out" >&2
  fail "8: remote set apply accepted a graph with an invalid edge"
fi
grep -qF 'graph edge rejected' "$WORK/cluster-bad-set.out" &&
  grep -qF '$.spec.graph.edges[0].when' "$WORK/cluster-bad-set.out" ||
  { cat "$WORK/cluster-bad-set.out" >&2; fail "8: remote set refusal did not name the edge"; }
"$EXE" pipeline list --remote "$SC" > "$WORK/cluster-list2.out" 2>&1 || true
grep -qxF 'cluster_revision=1' "$WORK/cluster-list2.out" ||
  { cat "$WORK/cluster-list2.out" >&2; fail "8: a refused remote graph publish moved the revision"; }
if grep -q 'dag-cluster-bad' "$WORK/cluster-list2.out"; then
  cat "$WORK/cluster-list2.out" >&2
  fail "8: a refused remote graph task reached the cluster set"
fi

# Node-side defence: inject a graph with a bad edge at revision 2 directly
# into the control plane's file and restart it. The node must refuse the set
# (naming the edge) and keep its revision-1 set.
kill -9 "$SC_PID" 2>/dev/null
wait "$SC_PID" 2>/dev/null
python3 - "$WORK/sc/pipeline.json" "$WORK/cluster-bad.json" <<'PY'
import json, sys
path, bad_path = sys.argv[1:]
doc = json.load(open(path))
bad = json.load(open(bad_path))
stored = dict(doc["pipelines"][0])
stored["pipeline"] = bad["metadata"]["name"]
stored["spec"] = bad
doc["revision"] = 2
doc["pipelines"] = [stored]
json.dump(doc, open(path, "w"), indent=2)
PY
"$EXE" sc --listen "$SC" --data-dir "$WORK/sc" > "$WORK/sc2.log" 2>&1 &
SC_PID=$!
PIDS="$PIDS $SC_PID"
wait_listen "$SC_PORT" || { cat "$WORK/sc2.log" >&2; fail "8: the control plane did not restart"; }
wait_log "$WORK/n-cluster.log" 'task dag-cluster-bad graph edge rejected' 250 ||
  { cat "$WORK/n-cluster.log" >&2; fail "8: the node did not refuse the bad-edge graph set"; }
python3 - "$WORK/n-cluster/topology.json" <<'PY' ||
import json, sys
doc = json.load(open(sys.argv[1], encoding="utf-8"))
assert doc["cluster_revision"] == 1, doc.get("cluster_revision")
assert [t["pipeline"] for t in doc["pipelines"]] == ["dag-cluster"], doc["pipelines"]
PY
  fail "8: the node changed its running set after a bad-edge graph document"

# Stop the node, then run the adopted graph task from its local set.
kill -9 "$NODE_PID" 2>/dev/null
wait "$NODE_PID" 2>/dev/null
"$EXE" pipeline run --name dag-cluster --data-dir "$WORK/n-cluster" \
  > "$WORK/cluster-run.out" 2> "$WORK/cluster-run.err" ||
  { tail -20 "$WORK/cluster-run.err" >&2; fail "8: run --name failed for the adopted graph task"; }
python3 - "$WORK/cluster.out" "$WORK/cluster-lo.out" <<'PY' ||
import json, sys
hi_path, lo_path = sys.argv[1:]
def rows(path):
    return [json.loads(l) for l in open(path, encoding="utf-8") if l.strip()]
assert rows(hi_path) == [{"score": 90, "name": "hi"}], rows(hi_path)
assert rows(lo_path) == [{"score": 10, "name": "lo"}], rows(lo_path)
PY
  fail "8: the adopted graph run did not split records along its edges"
pass "8: cluster remote apply/list/adopt/run --name work for graph; bad edges are refused at SC and at the node"

# ---- 9. plan validates edges and reports graph<->linear replacement --------
if "$EXE" pipeline plan --file "$WORK/bad.json" --data-dir "$WORK/d-plan-bad" \
    > "$WORK/plan-bad.out" 2>&1; then
  cat "$WORK/plan-bad.out" >&2
  fail "9: pipeline plan accepted a graph with an invalid edge condition"
fi
grep -qF 'graph edge rejected' "$WORK/plan-bad.out" &&
  grep -qF '$.spec.graph.edges[0].when' "$WORK/plan-bad.out" ||
  { cat "$WORK/plan-bad.out" >&2; fail "9: plan edge refusal did not name the edge condition"; }

python3 - "$WORK" <<'PY'
import json, sys
w = sys.argv[1]
linear = json.load(open(w + "/linear.json"))
linear["metadata"]["name"] = "dag-switch"
linear["spec"]["topic"]["name"] = "dag-switch-in"
json.dump(linear, open(w + "/switch-linear.json", "w"))
g = json.load(open(w + "/graph.json"))
g["metadata"]["name"] = "dag-switch"
g["spec"]["topic"]["name"] = "dag-switch-in"
json.dump(g, open(w + "/switch-graph.json", "w"))
PY

# linear applied -> plan graph of the same name: full replacement, not "none"
"$EXE" pipeline apply --file "$WORK/switch-linear.json" --data-dir "$WORK/d-switch-lin" \
  > /dev/null 2>&1 || fail "9: could not apply the linear task for the switch test"
"$EXE" pipeline plan --file "$WORK/switch-graph.json" --data-dir "$WORK/d-switch-lin" \
  > "$WORK/plan-switch-graph.out" 2>&1 ||
  { cat "$WORK/plan-switch-graph.out" >&2; fail "9: plan of a graph replacing a linear task failed"; }
grep -qxF 'applied state: dag-switch' "$WORK/plan-switch-graph.out" &&
  grep -qxF 'topology switch: linear-chain-with-fanout -> general-dag (full replace)' "$WORK/plan-switch-graph.out" &&
  ! grep -qF 'applied state: none' "$WORK/plan-switch-graph.out" ||
  { cat "$WORK/plan-switch-graph.out" >&2; fail "9: linear->graph plan reported a misleading applied state"; }

# graph applied -> plan linear of the same name: full replacement, no bogus diff
"$EXE" pipeline apply --file "$WORK/switch-graph.json" --data-dir "$WORK/d-switch-graph" \
  > /dev/null 2>&1 || fail "9: could not apply the graph task for the switch test"
"$EXE" pipeline plan --file "$WORK/switch-linear.json" --data-dir "$WORK/d-switch-graph" \
  > "$WORK/plan-switch-linear.out" 2>&1 ||
  { cat "$WORK/plan-switch-linear.out" >&2; fail "9: plan of a linear task replacing a graph failed"; }
grep -qxF 'applied state: dag-switch' "$WORK/plan-switch-linear.out" &&
  grep -qxF 'topology switch: general-dag -> linear-chain-with-fanout (full replace)' "$WORK/plan-switch-linear.out" ||
  { cat "$WORK/plan-switch-linear.out" >&2; fail "9: graph->linear plan did not report the topology switch"; }
if grep -qE '^  [~+-] broker|^diff:|^graph diff:' "$WORK/plan-switch-linear.out"; then
  cat "$WORK/plan-switch-linear.out" >&2
  fail "9: graph->linear plan emitted a meaningless process/graph diff"
fi
pass "9: plan refuses bad edge conditions and reports graph<->linear replacement without bogus diffs"

echo "E2E-P217-DAG-EXPOSE: $PASS/9 passed"
