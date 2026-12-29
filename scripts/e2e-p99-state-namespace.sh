#!/bin/bash
# E2E-P99-STATE-NAMESPACE: per-operator state namespaces.
#
# Two stateful nodes using the same state topic and the same record key used
# to share one state row: the second counter saw the first counter's value and
# produced 2. Now the guest still sees its own key `a` but the host stores
# `<pipeline>/<node-index>/a` under __moonflux_op__/:
#   1. pipeline with keyfield + counter + counter -> stdout "1" (each counter
#      starts from zero), state topic has two namespaced rows and no raw `a`
#   2. running the same task again resumes BOTH namespaces ('2')
#   3. a second task sharing the same state topic starts its own namespace ('1')
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/cli/cli.exe}"
WORK="$(mktemp -d /tmp/moonflux-p99.XXXXXX)"
PASS=0
fail() { echo "E2E-P99-STATE-NAMESPACE FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P99-STATE-NAMESPACE PASS: $*"; PASS=$((PASS + 1)); }
cleanup() { rm -rf "$WORK"; }
trap cleanup EXIT
[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }

KEYFIELD="$ROOT/_build/wasm/debug/build/apps/operator-keyfield/operator-keyfield.wasm"
COUNTER="$ROOT/_build/wasm/debug/build/apps/operator-counter/operator-counter.wasm"
[ -f "$KEYFIELD" ] && [ -f "$COUNTER" ] ||
  { "$ROOT/scripts/build-operators.sh" > "$WORK/build.log" 2>&1 || { tail -10 "$WORK/build.log" >&2; fail "could not build operators"; }; }

printf '{"point":"a"}\n' > "$WORK/in.jsonl"
# make_spec <task-name> <state-topic>
make_spec() {
  cat > "$WORK/$1.json" <<EOF
{
  "apiVersion": "moonflux.io/v1alpha1",
  "kind": "Pipeline",
  "metadata": {"name": "$1"},
  "spec": {
    "source": {"type": "file", "path": "$WORK/in.jsonl"},
    "topic": {"name": "p99-in"},
    "state": {"topic": "$2"},
    "transforms": [
      {"type": "wasm", "module": "$KEYFIELD", "config": {"field": "point"}},
      {"type": "wasm", "module": "$COUNTER", "config": {}},
      {"type": "wasm", "module": "$COUNTER", "config": {}}
    ],
    "sink": {"type": "stdout"}
  }
}
EOF
}
run_task() { # task-name
  "$EXE" pipeline run --data-dir "$WORK/d" --spec "$WORK/$1.json" > "$WORK/out" 2> "$WORK/err" ||
    { tail -5 "$WORK/err" >&2; fail "pipeline $1 failed"; }
}
state_rows() { # state-topic
  "$EXE" consume --topic "$1" --data-dir "$WORK/d" --from 0 2>/dev/null | cut -f3,4
}

make_spec ns-task p99-state
run_task ns-task
[ "$(cat "$WORK/out")" = "1" ] || { cat "$WORK/out" >&2; fail "1: two stateful nodes shared a state row (expected 1)"; }
state_rows p99-state > "$WORK/state1.txt"
grep -q "^__moonflux_op__/ns-task/1/a	1$" "$WORK/state1.txt" ||
  { cat "$WORK/state1.txt" >&2; fail "1: first stateful node has no namespaced row"; }
grep -q "^__moonflux_op__/ns-task/2/a	1$" "$WORK/state1.txt" ||
  { cat "$WORK/state1.txt" >&2; fail "1: second stateful node has no namespaced row"; }
if grep -q "^a	" "$WORK/state1.txt"; then
  cat "$WORK/state1.txt" >&2; fail "1: raw un-namespaced state row was written"
fi
pass "1. two counter nodes keep separate namespaced rows; final record is 1 and no raw key exists"

run_task ns-task
[ "$(cat "$WORK/out")" = "2" ] || { cat "$WORK/out" >&2; fail "2: namespaced state did not resume (expected 2)"; }
state_rows p99-state > "$WORK/state2.txt"
grep -q "^__moonflux_op__/ns-task/1/a	2$" "$WORK/state2.txt" ||
  { cat "$WORK/state2.txt" >&2; fail "2: first namespace did not advance to 2"; }
grep -q "^__moonflux_op__/ns-task/2/a	2$" "$WORK/state2.txt" ||
  { cat "$WORK/state2.txt" >&2; fail "2: second namespace did not advance to 2"; }
pass "2. re-running the task resumes both namespaces independently (2, 2)"

make_spec ns-other p99-state
run_task ns-other
[ "$(cat "$WORK/out")" = "1" ] || { cat "$WORK/out" >&2; fail "3: another task sharing the state topic collided with ns-task"; }
state_rows p99-state > "$WORK/state3.txt"
grep -q "^__moonflux_op__/ns-other/1/a	1$" "$WORK/state3.txt" ||
  { cat "$WORK/state3.txt" >&2; fail "3: second task has no namespaced row"; }
grep -q "^__moonflux_op__/ns-task/1/a	2$" "$WORK/state3.txt" ||
  { cat "$WORK/state3.txt" >&2; fail "3: second task overwrote the first task's row"; }
pass "3. a separate task sharing the state topic gets its own namespace and leaves the first intact"

echo "E2E-P99-STATE-NAMESPACE: $PASS passed"
