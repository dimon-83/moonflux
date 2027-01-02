#!/bin/bash
# E2E-P221-CLUSTER-DAG-PLAN: control-plane plan/diff (read-only) for the
# cluster task set, shared with the local plan vocabulary.
#
#   1. an empty cluster plans a graph upsert: plan mode/base revision, task
#      block, graph semantics/nodes/edges, summary, plan_id; nothing is stored,
#      no revision is bumped, and the plan_id is stable across identical plans.
#   2. after apply, the same document plans as `unchanged`; a changed graph
#      plans as `update` with the graph diff (node + edge when) and does not
#      write or bump the revision.
#   3. a linear document plans as `add` with the old linear semantics and a
#      process diff; both graph and linear tasks keep their local vocabularies.
#   4. --set plans add/update/unchanged/remove across tasks; --replace plans
#      replacement and removal of the other task.
#   5. plan_id pins apply --remote: a stale plan_id (revision/document moved)
#      is refused as stale_plan without writing; a fresh plan_id is accepted
#      and bumps the revision; apply without --plan-id keeps working.
#   6. an invalid graph edge is refused by the control plane at plan time
#      (`graph edge rejected` at the edge path), with no revision change.
#   7. --plan-id without --remote is refused by the CLI.
#
# Planning never changes the cluster's desired state or dials data nodes.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p221.XXXXXX)"
SC_PORT="${MOONFLUX_P221_SC_PORT:-21196}"
SC="127.0.0.1:$SC_PORT"
PIDS=""
PASS=0

fail() { echo "E2E-P221-CLUSTER-DAG-PLAN FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P221-CLUSTER-DAG-PLAN PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  for pid in $PIDS; do kill -9 "$pid" 2>/dev/null; done
  wait 2>/dev/null
  [ -n "$WORK" ] || return 0
  GATE_REAP_TARGET="$WORK" "$ROOT/scripts/gate-reap.sh" 2>/dev/null || true
  rm -rf "$WORK"
}
trap 'status=$?; cleanup; exit "$status"' EXIT
[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }
if lsof -i ":$SC_PORT" -sTCP:LISTEN >/dev/null 2>&1; then
  fail "port $SC_PORT is already in use; set MOONFLUX_P221_SC_PORT"
fi

wait_listen() {
  local port="$1" i=0
  while [ "$i" -lt 100 ]; do
    lsof -i ":$port" -sTCP:LISTEN >/dev/null 2>&1 && return 0
    sleep 0.1
    i=$((i + 1))
  done
  return 1
}

printf '{"score":90}\n{"score":10}\n' > "$WORK/in.jsonl"
python3 - "$WORK" <<'PY'
import json, sys
w = sys.argv[1]
def graph(name, topic, filter_expr="payload.score >= 80", when="payload.score >= 80"):
    return {
        "apiVersion": "moonflux.io/v1alpha1",
        "kind": "Pipeline",
        "metadata": {"name": name},
        "spec": {
            "source": {"type": "file", "path": w + "/in.jsonl"},
            "topic": {"name": topic},
            "graph": {
                "nodes": [
                    {"id": "pass", "kind": "transform", "transform": {
                        "type": "mbel-record", "filter": filter_expr}},
                    {"id": "out", "kind": "sink", "sink": {"type": "stdout"}},
                ],
                "edges": [
                    {"from": "$source", "to": "pass", "when": when},
                    {"from": "pass", "to": "out"},
                ],
            },
        },
    }
def linear(name, topic):
    return {
        "apiVersion": "moonflux.io/v1alpha1",
        "kind": "Pipeline",
        "metadata": {"name": name},
        "spec": {
            "source": {"type": "file", "path": w + "/in.jsonl"},
            "topic": {"name": topic},
            "sink": {"type": "stdout"},
        },
    }
g = graph("dag-cp", "dag-cp-in")
g_update = graph("dag-cp", "dag-cp-in", "payload.score >= 95", "payload.score >= 95")
lin = linear("lin-cp", "lin-cp-in")
bad = graph("dag-bad", "dag-bad-in", "payload.score >= 80", "payload.score >>> 80")
for name, doc in [("graph", g), ("graph-update", g_update), ("linear", lin),
                  ("bad-edge", bad)]:
    json.dump(doc, open(w + "/" + name + ".json", "w"), indent=2)
json.dump({"pipelines": [g, lin]}, open(w + "/set.json", "w"), indent=2)
json.dump({"pipelines": [lin]}, open(w + "/set-lin.json", "w"), indent=2)
PY

mkdir -p "$WORK/sc"
"$EXE" sc --listen "$SC" --data-dir "$WORK/sc" > "$WORK/sc.log" 2>&1 &
PIDS="$PIDS $!"
wait_listen "$SC_PORT" || { cat "$WORK/sc.log" >&2; fail "setup: control plane did not start"; }

revision() { "$EXE" pipeline plan --remote "$SC" -f "$WORK/graph.json" 2>/dev/null | sed -n 's/^cluster_revision=//p'; }
plan_id() { sed -n 's/^plan_id=//p' "$1"; }

# ---- 1. empty cluster plan graph -----------------------------------------
"$EXE" pipeline plan --remote "$SC" -f "$WORK/graph.json" > "$WORK/p1.out" 2>&1 ||
  { cat "$WORK/p1.out" >&2; fail "1: cluster plan of a graph failed"; }
grep -qxF 'cluster task set plan (base revision 0; mode upsert)' "$WORK/p1.out" &&
  grep -qxF 'pipeline dag-cp (cluster; add)' "$WORK/p1.out" &&
  grep -qF 'topology=general-dag' "$WORK/p1.out" &&
  grep -qF 'general_dag=supported' "$WORK/p1.out" &&
  grep -qxF 'graph: routing=first-match; nodes=3; edges=2' "$WORK/p1.out" &&
  grep -qxF '  $source -> pass [when: payload.score >= 80]' "$WORK/p1.out" &&
  grep -qxF 'summary: add=1 update=0 replace=0 unchanged=0 remove=0' "$WORK/p1.out" &&
  grep -qxF 'cluster_revision=0' "$WORK/p1.out" &&
  grep -q '^plan_id=sha256:' "$WORK/p1.out" ||
  { cat "$WORK/p1.out" >&2; fail "1: empty-cluster graph plan is missing expected lines"; }
[ ! -f "$WORK/sc/pipeline.json" ] ||
  fail "1: plan wrote pipeline.json on an empty cluster"
"$EXE" pipeline plan --remote "$SC" -f "$WORK/graph.json" > "$WORK/p1b.out" 2>&1 ||
  { cat "$WORK/p1b.out" >&2; fail "1: second plan failed"; }
[ "$(plan_id "$WORK/p1.out")" = "$(plan_id "$WORK/p1b.out")" ] ||
  fail "1: identical plans produced different plan_id values"
[ "$(revision)" = "0" ] || fail "1: plan moved the cluster revision"
pass "1: empty-cluster graph plan is read-only, states the graph contract, and has a stable plan_id"

# ---- 2. apply then plan unchanged / changed ------------------------------
"$EXE" pipeline apply --remote "$SC" -f "$WORK/graph.json" > /dev/null 2>&1 ||
  fail "2: could not apply the graph task"
"$EXE" pipeline plan --remote "$SC" -f "$WORK/graph.json" > "$WORK/p2.out" 2>&1 ||
  { cat "$WORK/p2.out" >&2; fail "2: plan of the unchanged graph failed"; }
grep -qxF 'cluster task set plan (base revision 1; mode upsert)' "$WORK/p2.out" &&
  grep -qxF 'pipeline dag-cp (cluster; unchanged)' "$WORK/p2.out" &&
  grep -qxF 'summary: add=0 update=0 replace=0 unchanged=1 remove=0' "$WORK/p2.out" &&
  grep -qxF 'cluster_revision=1' "$WORK/p2.out" ||
  { cat "$WORK/p2.out" >&2; fail "2: unchanged graph plan is wrong"; }
[ "$(plan_id "$WORK/p1.out")" != "$(plan_id "$WORK/p2.out")" ] ||
  fail "2: plan_id did not change with the cluster revision"
"$EXE" pipeline plan --remote "$SC" -f "$WORK/graph-update.json" > "$WORK/p2u.out" 2>&1 ||
  { cat "$WORK/p2u.out" >&2; fail "2: plan of the changed graph failed"; }
grep -qxF 'pipeline dag-cp (cluster; update)' "$WORK/p2u.out" &&
  grep -qxF 'graph diff:' "$WORK/p2u.out" &&
  grep -qxF '~ node pass [transform]' "$WORK/p2u.out" &&
  grep -qxF '~ edge $source -> pass: when payload.score >= 80 -> payload.score >= 95' "$WORK/p2u.out" &&
  grep -qxF 'summary: add=0 update=1 replace=0 unchanged=0 remove=0' "$WORK/p2u.out" ||
  { cat "$WORK/p2u.out" >&2; fail "2: changed graph plan is missing the graph diff"; }
[ "$(revision)" = "1" ] || fail "2: planning a change moved the cluster revision"
pass "2: applied graph plans as unchanged when identical and as update with node/edge diffs when changed"

# ---- 3. linear plan add ---------------------------------------------------
"$EXE" pipeline plan --remote "$SC" -f "$WORK/linear.json" > "$WORK/p3.out" 2>&1 ||
  { cat "$WORK/p3.out" >&2; fail "3: cluster plan of a linear task failed"; }
grep -qxF 'pipeline lin-cp (cluster; add)' "$WORK/p3.out" &&
  grep -qF 'semantics: delivery=at-least-once; exactly_once=unsupported; transactions=unsupported; leader_epoch=absent; topology=linear-chain-with-fanout; branching=sink-fanout-only; general_dag=unsupported; extra_sources=0; sinks=1; outbox=off' "$WORK/p3.out" &&
  grep -qxF 'processes:' "$WORK/p3.out" &&
  grep -qF 'diff: 3 to add, 0 to update, 0 to remove' "$WORK/p3.out" &&
  grep -qxF 'summary: add=1 update=0 replace=0 unchanged=0 remove=0' "$WORK/p3.out" ||
  { cat "$WORK/p3.out" >&2; fail "3: linear cluster plan lost the linear semantics/process diff"; }
pass "3: linear document plans as add with the old linear semantics and process diff"

# ---- 4. --set and --replace plans ----------------------------------------
"$EXE" pipeline apply --remote "$SC" --set -f "$WORK/set.json" > /dev/null 2>&1 ||
  fail "4: could not apply the two-task set"
"$EXE" pipeline plan --remote "$SC" --set -f "$WORK/set.json" > "$WORK/p4.out" 2>&1 ||
  { cat "$WORK/p4.out" >&2; fail "4: --set plan of the unchanged set failed"; }
grep -qxF 'cluster task set plan (base revision 2; mode set)' "$WORK/p4.out" &&
  grep -qxF 'pipeline dag-cp (cluster; unchanged)' "$WORK/p4.out" &&
  grep -qxF 'pipeline lin-cp (cluster; unchanged)' "$WORK/p4.out" &&
  grep -qxF 'summary: add=0 update=0 replace=0 unchanged=2 remove=0' "$WORK/p4.out" ||
  { cat "$WORK/p4.out" >&2; fail "4: --set plan of the unchanged set is wrong"; }
"$EXE" pipeline plan --remote "$SC" --set -f "$WORK/set-lin.json" > "$WORK/p4r.out" 2>&1 ||
  { cat "$WORK/p4r.out" >&2; fail "4: --set plan removing a task failed"; }
grep -qxF 'cluster task set plan (base revision 2; mode set)' "$WORK/p4r.out" &&
  grep -qxF 'pipeline lin-cp (cluster; unchanged)' "$WORK/p4r.out" &&
  grep -qxF 'pipeline dag-cp (cluster; remove)' "$WORK/p4r.out" &&
  grep -qxF 'summary: add=0 update=0 replace=0 unchanged=1 remove=1' "$WORK/p4r.out" ||
  { cat "$WORK/p4r.out" >&2; fail "4: --set plan did not show the removed task"; }
"$EXE" pipeline plan --remote "$SC" --replace -f "$WORK/graph-update.json" > "$WORK/p4rep.out" 2>&1 ||
  { cat "$WORK/p4rep.out" >&2; fail "4: --replace plan failed"; }
grep -qxF 'cluster task set plan (base revision 2; mode replace)' "$WORK/p4rep.out" &&
  grep -qxF 'pipeline dag-cp (cluster; replace)' "$WORK/p4rep.out" &&
  grep -qxF 'pipeline lin-cp (cluster; remove)' "$WORK/p4rep.out" &&
  grep -qxF 'summary: add=0 update=0 replace=1 unchanged=0 remove=1' "$WORK/p4rep.out" ||
  { cat "$WORK/p4rep.out" >&2; fail "4: --replace plan did not show replace/remove actions"; }
[ "$(revision)" = "2" ] || fail "4: set/replace plans moved the cluster revision"
pass "4: --set plans add/unchanged/remove and --replace plans replace/remove without writing"

# ---- 5. plan_id pins apply --remote --------------------------------------
"$EXE" pipeline plan --remote "$SC" -f "$WORK/graph.json" > "$WORK/p5.out" 2>&1 ||
  { cat "$WORK/p5.out" >&2; fail "5: plan before stale checks failed"; }
STALE="$(plan_id "$WORK/p5.out")"
[ -n "$STALE" ] || fail "5: plan_id missing"
"$EXE" pipeline apply --remote "$SC" -f "$WORK/linear.json" > /dev/null 2>&1 ||
  fail "5: sibling apply failed"
"$EXE" pipeline apply --remote "$SC" -f "$WORK/graph-update.json" --plan-id "$STALE" \
  > "$WORK/stale.out" 2>&1 && fail "5: apply accepted a stale plan_id"
grep -qF 'stale_plan:' "$WORK/stale.out" ||
  { cat "$WORK/stale.out" >&2; fail "5: stale plan refusal lacks stale_plan"; }
[ "$(revision)" = "3" ] || fail "5: stale plan rejection changed the revision"
"$EXE" pipeline plan --remote "$SC" -f "$WORK/graph-update.json" > "$WORK/p5b.out" 2>&1 ||
  { cat "$WORK/p5b.out" >&2; fail "5: fresh plan failed"; }
FRESH="$(plan_id "$WORK/p5b.out")"
"$EXE" pipeline apply --remote "$SC" -f "$WORK/graph-update.json" --plan-id "$FRESH" \
  > "$WORK/fresh.out" 2>&1 ||
  { cat "$WORK/fresh.out" >&2; fail "5: apply rejected a fresh plan_id"; }
grep -qF 'upsert published to the cluster at revision 4' "$WORK/fresh.out" ||
  { cat "$WORK/fresh.out" >&2; fail "5: fresh plan_id apply did not bump the revision"; }
"$EXE" pipeline apply --remote "$SC" -f "$WORK/graph.json" > "$WORK/no-pid.out" 2>&1 ||
  { cat "$WORK/no-pid.out" >&2; fail "5: apply without --plan-id stopped working"; }
[ "$(revision)" = "5" ] || fail "5: apply without plan-id did not bump the revision"
pass "5: stale plan_id is refused without writing; a fresh plan_id is accepted; no-plan-id apply still works"

# ---- 6. invalid graph edge at plan time ----------------------------------
if "$EXE" pipeline plan --remote "$SC" -f "$WORK/bad-edge.json" > "$WORK/bad.out" 2>&1; then
  cat "$WORK/bad.out" >&2
  fail "6: cluster plan accepted an invalid graph edge"
fi
grep -qF 'graph edge rejected' "$WORK/bad.out" &&
  grep -qF '$.spec.graph.edges[0].when' "$WORK/bad.out" ||
  { cat "$WORK/bad.out" >&2; fail "6: invalid edge refusal did not name the edge path"; }
[ "$(revision)" = "5" ] || fail "6: invalid graph plan moved the revision"
pass "6: invalid graph edge is refused by the control plane at plan time with the edge path"

# ---- 7. --plan-id requires --remote --------------------------------------
if "$EXE" pipeline apply --plan-id x -f "$WORK/graph.json" --data-dir "$WORK/d-local" \
    > "$WORK/local-pid.out" 2>&1; then
  cat "$WORK/local-pid.out" >&2
  fail "7: local apply accepted --plan-id"
fi
grep -qF -- '--plan-id requires --remote' "$WORK/local-pid.out" ||
  { cat "$WORK/local-pid.out" >&2; fail "7: local --plan-id refusal lacks its reason"; }
pass "7: --plan-id is refused without --remote"

echo "E2E-P221-CLUSTER-DAG-PLAN: $PASS/7 passed"
