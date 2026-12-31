#!/bin/bash
# E2E-P172-ARCHITECTURE-SEMANTICS: the pipeline plan must state the delivery
# and topology contract it actually provides. This is a CONTRACT GUARD, not a
# feature gate for exactly-once, leader epochs, or a general DAG: those remain
# unimplemented (README decisions 78 and 260). The gate pins the current words
# and proves unsupported semantic switches are refused at apply.
#
#   1. a linear single-sink pipeline declares at-least-once, no EOS, no
#      transactions, no leader epoch, linear topology, sink-fanout-only
#      branching and no general DAG.
#   2. an outbox pipeline with two sinks is still at-least-once: outbox changes
#      crash recovery, not the transaction guarantee, and the sink count is
#      visible.
#   3. exactly_once, transactions, delivery.exactly_once, leader_epoch, nodes,
#      edges and branches are unknown fields (fail closed), not silent knobs.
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
pass "3. exactly_once, transactions, delivery.exactly_once, leader_epoch, nodes, edges and branches are refused as unknown fields"

echo "E2E-P172-ARCHITECTURE-SEMANTICS: $PASS passed"
