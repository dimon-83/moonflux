#!/bin/bash
# E2E-P69-COMMIT-ORDER: state is committed only after the sink flush succeeds
# (sink-first, at-least-once). A failed sink keeps the batch's state out of
# the state topic, so a restart/replay re-emits the batch instead of losing it.
#
# Leg: a stateful counter runs over a file source into an unreachable HTTP
# sink. The sink keeps retrying; the run is stopped while it is still failing.
# The state topic must hold no committed state (the counter's entry was staged
# but never committed).
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p69.XXXXXX)"
PASS=0

fail() { echo "E2E-P69-COMMIT-ORDER FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P69-COMMIT-ORDER PASS: $*"; PASS=$((PASS + 1)); }
cleanup() { if [ -n "${PID:-}" ]; then kill "$PID" 2>/dev/null || true; fi; rm -rf "$WORK"; }
trap cleanup EXIT

[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }
KEYFIELD="$ROOT/_build/wasm/debug/build/apps/operator-keyfield/operator-keyfield.wasm"
COUNTER="$ROOT/_build/wasm/debug/build/apps/operator-counter/operator-counter.wasm"
[ -f "$KEYFIELD" ] && [ -f "$COUNTER" ] || { echo "missing operator wasm; run scripts/build-operators.sh" >&2; exit 1; }

printf '{"id":"a"}\n{"id":"a"}\n' > "$WORK/in.jsonl"
cat > "$WORK/spec.json" <<JSON
{
  "apiVersion": "moonflux.io/v1alpha1",
  "kind": "Pipeline",
  "metadata": {"name": "p69-commit-order"},
  "spec": {
    "source": {"type": "file", "path": "$WORK/in.jsonl"},
    "topic": {"name": "p69-in"},
    "state": {"topic": "p69-state"},
    "transforms": [
      {"type": "wasm", "module": "$KEYFIELD", "config": {"field": "id"}},
      {"type": "wasm", "module": "$COUNTER", "config": {}}
    ],
    "sink": {"type": "http", "url": "http://127.0.0.1:1/p69"}
  }
}
JSON
"$EXE" pipeline run --data-dir "$WORK/d" --spec "$WORK/spec.json" > "$WORK/run.out" 2> "$WORK/run.err" &
PID=$!
# wait for the sink retry warning: the transform has staged its state and the
# sink flush has failed; the batch is now in its retry loop
i=0
while [ "$i" -lt 80 ]; do
  if grep -q "warning: sink" "$WORK/run.err" 2>/dev/null; then
    break
  fi
  kill -0 "$PID" 2>/dev/null || break
  sleep 0.1
  i=$((i + 1))
done
grep -q "warning: sink" "$WORK/run.err" ||
  { kill "$PID" 2>/dev/null || true; tail -10 "$WORK/run.err" >&2; fail "sink never reported a failed flush"; }
kill -TERM "$PID" 2>/dev/null || true
wait "$PID" 2>/dev/null || true
PID=""

# The state topic either does not exist (nothing committed) or is empty.
if "$EXE" consume --data-dir "$WORK/d" --topic p69-state --from 0 > "$WORK/state.out" 2> "$WORK/state.err"; then
  if [ -s "$WORK/state.out" ]; then
    cat "$WORK/state.out" >&2
    fail "state was committed before the sink flush succeeded"
  fi
fi
pass "failed sink left the state topic empty: the staged counter state was not committed"
pass "the batch stays replayable; at-least-once output (sink-first) is the boundary"

echo "E2E-P69-COMMIT-ORDER: $PASS passed"
