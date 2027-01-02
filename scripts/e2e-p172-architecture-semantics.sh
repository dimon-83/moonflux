#!/bin/bash
# E2E-P172-ARCHITECTURE-SEMANTICS: the pipeline plan must state the delivery
# and topology contract it actually provides. This is a CONTRACT GUARD:
# exactly-once, transactions and leader epochs remain unsupported; a general
# static DAG is now supported only through the opt-in `spec.graph` shape
# (non-atomic, README 326-328). The gate pins both declarations and proves
# unsupported semantic switches are refused at apply.
#
#   1. a linear single-sink pipeline declares at-least-once, no EOS, no
#      transactions, no leader epoch, linear topology, sink-fanout-only
#      branching and no general DAG.
#   2. an outbox pipeline with two sinks is still at-least-once: outbox changes
#      crash recovery, not the transaction guarantee, and the sink count is
#      visible.
#   3. an opt-in graph pipeline declares at-least-once, general DAG,
#      edge-routing and explicitly unsupported cross-branch atomicity; apply
#      accepts it and stores it as a graph task.
#   4. exactly_once, transactions, delivery.exactly_once, leader_epoch, nodes,
#      edges and branches are unknown fields (fail closed), not silent knobs.
#   5. delivery.transactional is no longer an unknown field: it is the C4
#      opt-in narrow loop and is refused by name for unsupported shapes
#      (here a file source / stdout sink); the default semantics line stays
#      at-least-once + transactions=unsupported.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
[ -x "$EXE" ] || EXE="$ROOT/_build/native/release/build/apps/moonflux/moonflux.exe"
WORK="$(mktemp -d /tmp/moonflux-p172.XXXXXX)"
PASS=0

fail() { echo "E2E-P172-ARCHITECTURE-SEMANTICS FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P172-ARCHITECTURE-SEMANTICS PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  GATE_REAP_TARGET="$WORK" "$ROOT/scripts/gate-reap.sh" 2>/dev/null || true
  [ -n "$WORK" ] && rm -rf "$WORK"
}
trap 'status=$?; cleanup; exit "$status"' EXIT
[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }
command -v python3 > /dev/null 2>&1 || fail "python3 is required to write fixtures"

printf '{"v":1}\n' > "$WORK/in.txt"
python3 - "$WORK" <<'PY'
import json
import sys

work = sys.argv[1]
base = {
    "apiVersion": "moonflux.io/v1alpha1",
    "kind": "Pipeline",
    "metadata": {"name": "sem-single"},
    "spec": {
        "source": {"type": "file", "path": work + "/in.txt"},
        "topic": {"name": "sem-single-events"},
        "sink": {"type": "stdout"},
    },
}
json.dump(base, open(work + "/single.json", "w"))

fanout = {
    "apiVersion": "moonflux.io/v1alpha1",
    "kind": "Pipeline",
    "metadata": {"name": "sem-fanout"},
    "spec": {
        "source": {"type": "file", "path": work + "/in.txt"},
        "topic": {"name": "sem-fanout-events"},
        "state": {"topic": "sem-fanout-state"},
        "sinks": [
            {"type": "file", "path": work + "/a.out"},
            {"type": "file", "path": work + "/b.out"},
        ],
        "delivery": {"outbox": True},
    },
}
json.dump(fanout, open(work + "/fanout.json", "w"))

graph = {
    "apiVersion": "moonflux.io/v1alpha1",
    "kind": "Pipeline",
    "metadata": {"name": "sem-graph"},
    "spec": {
        "source": {"type": "file", "path": work + "/in.txt"},
        "topic": {"name": "sem-graph-events"},
        "graph": {
            "edge_routing": "first-match",
            "nodes": [
                {"id": "out", "kind": "sink", "sink": {"type": "stdout"}},
            ],
            "edges": [{"from": "$source", "to": "out"}],
        },
    },
}
json.dump(graph, open(work + "/graph.json", "w"))

refuse = {
    "apiVersion": "moonflux.io/v1alpha1",
    "kind": "Pipeline",
    "metadata": {"name": "sem-refuse"},
    "spec": {
        "source": {"type": "file", "path": work + "/in.txt"},
        "topic": {"name": "sem-refuse-events"},
        "state": {"topic": "sem-refuse-state"},
        "sink": {"type": "stdout"},
    },
}
fields = {
    "exactly_once": True,
    "transactions": {},
    "leader_epoch": 1,
    "nodes": [],
    "edges": [],
    "branches": [],
}
for key, value in fields.items():
    doc = json.loads(json.dumps(refuse))
    doc["spec"][key] = value
    json.dump(doc, open(work + "/refuse-" + key + ".json", "w"))
doc = json.loads(json.dumps(refuse))
doc["spec"]["delivery"] = {"outbox": True, "exactly_once": True}
json.dump(doc, open(work + "/refuse-delivery-exactly_once.json", "w"))
doc = json.loads(json.dumps(refuse))
doc["spec"]["delivery"] = {"transactional": True}
json.dump(doc, open(work + "/refuse-delivery-transactional.json", "w"))
PY

"$EXE" pipeline plan -f "$WORK/single.json" --data-dir "$WORK/single-data" \
  > "$WORK/single.plan" 2>&1 ||
  { cat "$WORK/single.plan" >&2; fail "single-sink plan failed"; }
grep -qxF "semantics: delivery=at-least-once; exactly_once=unsupported; transactions=unsupported; leader_epoch=absent; topology=linear-chain-with-fanout; branching=sink-fanout-only; general_dag=unsupported; extra_sources=0; sinks=1; outbox=off" "$WORK/single.plan" ||
  fail "single-sink semantics declaration is missing or changed: $(grep '^semantics:' "$WORK/single.plan" || true)"
pass "1. a linear single-sink plan declares at-least-once, no EOS/transactions, no leader epoch, sink-fanout-only branching and no general DAG"

"$EXE" pipeline plan -f "$WORK/fanout.json" --data-dir "$WORK/fanout-data" \
  > "$WORK/fanout.plan" 2>&1 ||
  { cat "$WORK/fanout.plan" >&2; fail "fanout/outbox plan failed"; }
grep -qxF "semantics: delivery=at-least-once; exactly_once=unsupported; transactions=unsupported; leader_epoch=absent; topology=linear-chain-with-fanout; branching=sink-fanout-only; general_dag=unsupported; extra_sources=0; sinks=2; outbox=on" "$WORK/fanout.plan" ||
  fail "two-sink outbox plan does not declare two sinks and the same at-least-once contract: $(grep '^semantics:' "$WORK/fanout.plan" || true)"
pass "2. two sinks with delivery.outbox still report at-least-once and no EOS/transactions (outbox is crash recovery, not a transaction)"

"$EXE" pipeline plan -f "$WORK/graph.json" --data-dir "$WORK/graph-data" \
  > "$WORK/graph.plan" 2>&1 ||
  { cat "$WORK/graph.plan" >&2; fail "graph plan failed"; }
grep -qxF "semantics: delivery=at-least-once; exactly_once=unsupported; transactions=unsupported; leader_epoch=absent; topology=general-dag; branching=edge-routing; edge_routing=first-match; general_dag=supported; dag_atomicity=unsupported; extra_sources=0; sinks=1; outbox=off" "$WORK/graph.plan" ||
  fail "graph semantics declaration is missing or changed: $(grep '^semantics:' "$WORK/graph.plan" || true)"
grep -qF 'graph: routing=first-match; nodes=2; edges=1' "$WORK/graph.plan" ||
  fail "graph plan did not print its routing/node/edge summary: $(cat "$WORK/graph.plan")"
"$EXE" pipeline apply -f "$WORK/graph.json" --data-dir "$WORK/graph-data" \
  > "$WORK/graph.apply" 2>&1 ||
  { cat "$WORK/graph.apply" >&2; fail "graph apply failed"; }
"$EXE" pipeline list --data-dir "$WORK/graph-data" > "$WORK/graph.list" 2>&1 ||
  { cat "$WORK/graph.list" >&2; fail "graph list failed"; }
grep -qF 'sem-graph' "$WORK/graph.list" ||
  { cat "$WORK/graph.list" >&2; fail "graph task was not stored/listed"; }
pass "3. an opt-in graph plan declares general DAG + edge routing + non-atomic delivery, and apply stores it"

for key in exactly_once transactions leader_epoch nodes edges branches; do
  if "$EXE" pipeline apply -f "$WORK/refuse-$key.json" --data-dir "$WORK/refuse-data" \
    > "$WORK/refuse-$key.out" 2>&1; then
    fail "an unsupported architecture-semantics field was accepted: spec.$key"
  fi
  grep -qF "\$.spec.$key: [unknown-field] not allowed here" "$WORK/refuse-$key.out" ||
    fail "spec.$key refusal does not name the unknown field: $(cat "$WORK/refuse-$key.out")"
done
if "$EXE" pipeline apply -f "$WORK/refuse-delivery-exactly_once.json" --data-dir "$WORK/refuse-data" \
  > "$WORK/refuse-delivery-exactly_once.out" 2>&1; then
  fail "delivery.exactly_once was accepted"
fi
grep -qF '$.spec.delivery.exactly_once: [unknown-field] not allowed here' "$WORK/refuse-delivery-exactly_once.out" ||
  fail "delivery.exactly_once refusal does not name the unknown field: $(cat "$WORK/refuse-delivery-exactly_once.out")"
pass "4. exactly_once, transactions, delivery.exactly_once, leader_epoch, nodes, edges and branches are refused as unknown fields"

if "$EXE" pipeline apply -f "$WORK/refuse-delivery-transactional.json" --data-dir "$WORK/refuse-data" \
  > "$WORK/refuse-delivery-transactional.out" 2>&1; then
  fail "delivery.transactional was accepted for a file -> stdout shape"
fi
grep -qF '$.spec.delivery.transactional: [unsupported-transactional]' "$WORK/refuse-delivery-transactional.out" ||
  fail "delivery.transactional did not name the unsupported shape: $(cat "$WORK/refuse-delivery-transactional.out")"
grep -qF 'transactional mode supports only a topic or group source' "$WORK/refuse-delivery-transactional.out" ||
  fail "delivery.transactional refusal did not name the source/sink boundary: $(cat "$WORK/refuse-delivery-transactional.out")"
# The default contract line remains at-least-once; the opt-in is the only
# way a plan prints transactions=supported.
grep -qF 'semantics: delivery=at-least-once; exactly_once=unsupported; transactions=unsupported;' "$WORK/single.plan" ||
  fail "default plan no longer declares at-least-once + unsupported EOS"
pass "5. delivery.transactional is opt-in only for the narrow topic/group -> topic loop and refuses other shapes by name"

echo "E2E-P172-ARCHITECTURE-SEMANTICS: $PASS passed"
