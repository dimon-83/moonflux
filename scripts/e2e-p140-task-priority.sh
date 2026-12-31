#!/bin/bash
# E2E-P140-TASK-PRIORITY: task-set priority decides who gets a scarce worker
# capacity credit (and, per the unit tests, a scarce tenant task quota).
#
#   1. two floating tasks relay-a (priority 1) and relay-b (priority 9), one
#      worker with --max-tasks 1: the higher-priority relay-b gets the slot
#      and relay-a stays pending with the capacity reason. The names sort
#      relay-a before relay-b, so only priority can explain the outcome.
#   2. priority 101 is refused at apply time by name.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p140.XXXXXX)"
PASS=0
PIDS=""
SC_PORT="${MOONFLUX_P140_SC_PORT:-19997}"

fail() { echo "E2E-P140-TASK-PRIORITY FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P140-TASK-PRIORITY PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  for pid in $PIDS; do kill -9 "$pid" 2>/dev/null || true; done
  for pid in $PIDS; do wait "$pid" 2>/dev/null || true; done
  [ -n "$WORK" ] || return 0
  GATE_REAP_TARGET="$WORK" "$ROOT/scripts/gate-reap.sh" 2>/dev/null || true
  sleep 0.3
  rm -rf "$WORK"
}
trap 'status=$?; cleanup; exit "$status"' EXIT
[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }
export MOONFLUX_EXE="$EXE"

wait_for() { # file text [tenths]
  local i=0
  while [ "$i" -lt "${3:-150}" ]; do
    grep -qF "$2" "$1" 2>/dev/null && return 0
    sleep 0.1; i=$((i + 1))
  done
  return 1
}
schedule() { "$EXE" task schedule --remote "$SC" 2>/dev/null || true; }

if lsof -i ":$SC_PORT" -sTCP:LISTEN >/dev/null 2>&1; then
  fail "port $SC_PORT is already in use; stop the process that owns it"
fi
SC="127.0.0.1:$SC_PORT"
"$EXE" sc --listen "$SC" --data-dir "$WORK/sc" > "$WORK/sc.log" 2>&1 & PIDS="$PIDS $!"
wait_for "$WORK/sc.log" "moonflux sc listening" 150 ||
  { cat "$WORK/sc.log"; fail "setup: sc did not start"; }
for t in in-relay-a in-relay-b; do
  "$EXE" topic create --name "$t" --partitions 1 --replication-factor 1 \
    --remote "$SC" > "$WORK/topic-$t.out" 2>&1 ||
    { cat "$WORK/topic-$t.out"; fail "setup: topic $t failed"; }
done
cat > "$WORK/set.json" <<'JSON'
{"pipelines":[
 {"pipeline":"relay-a","priority":1,
  "spec":{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"relay-a"},
   "spec":{"source":{"type":"topic","name":"in-relay-a","from":"beginning"},"topic":{"name":"in-relay-a"},
    "transforms":[],"sink":{"type":"stdout"}}}},
 {"pipeline":"relay-b","priority":9,
  "spec":{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"relay-b"},
   "spec":{"source":{"type":"topic","name":"in-relay-b","from":"beginning"},"topic":{"name":"in-relay-b"},
    "transforms":[],"sink":{"type":"stdout"}}}}
]}
JSON
"$EXE" pipeline apply -f "$WORK/set.json" --set --data-dir "$WORK/w" \
  > "$WORK/apply-local.out" 2>&1 || { cat "$WORK/apply-local.out"; fail "setup: local apply failed"; }
"$EXE" pipeline apply -f "$WORK/set.json" --set --remote "$SC" \
  > "$WORK/apply.out" 2>&1 || { cat "$WORK/apply.out"; fail "setup: cluster apply failed"; }
"$EXE" runner --data-dir "$WORK/w" --control "$SC" --worker worker-a --max-tasks 1 \
  > "$WORK/runner.out" 2> "$WORK/runner.err" & PIDS="$PIDS $!"

SCHED=""
for _ in $(seq 1 160); do
  SCHED="$(schedule)"
  printf '%s\n' "$SCHED" | grep '^relay-b' | grep -q 'owner=worker-a' &&
    printf '%s\n' "$SCHED" | grep '^relay-a' | grep -q 'owner=-' && break
  sleep 0.1
done
ROW_B="$(printf '%s\n' "$SCHED" | grep '^relay-b' || true)"
ROW_A="$(printf '%s\n' "$SCHED" | grep '^relay-a' || true)"
printf '%s\n' "$ROW_B" | grep -q 'owner=worker-a' ||
  { printf '%s\n' "$SCHED" >&2; cat "$WORK/runner.err" >&2; fail "1: relay-b (priority 9) did not get the only capacity credit"; }
printf '%s\n' "$ROW_A" | grep -q 'owner=-\tstate=pending' ||
  { printf '%s\n' "$SCHED" >&2; fail "1: relay-a (priority 1) is not pending while the credit is taken"; }
printf '%s\n' "$ROW_A" | grep -q 'every live worker is at capacity' ||
  { printf '%s\n' "$SCHED" >&2; fail "1: relay-a is pending without the capacity reason"; }
pass "1. with one capacity credit relay-b (priority 9) is assigned before relay-a (priority 1); relay-a stays pending with the capacity reason"

# ---- 2. invalid priorities are refused at apply time -----------------------
cat > "$WORK/bad.json" <<'JSON'
{"pipelines":[
 {"pipeline":"relay-a","priority":101,
  "spec":{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"relay-a"},
   "spec":{"source":{"type":"topic","name":"in-relay-a","from":"beginning"},"topic":{"name":"in-relay-a"},
    "transforms":[],"sink":{"type":"stdout"}}}}
]}
JSON
if "$EXE" pipeline apply -f "$WORK/bad.json" --set --remote "$SC" \
    > "$WORK/bad.out" 2>&1; then
  cat "$WORK/bad.out" >&2
  fail "2: priority 101 was accepted"
fi
grep -q "priority must be an integer 0..100" "$WORK/bad.out" ||
  { cat "$WORK/bad.out" >&2; fail "2: the refusal did not name the priority range"; }
SCHED2="$(schedule)"
printf '%s\n' "$SCHED2" | grep '^relay-b' | grep -q 'owner=worker-a' ||
  { printf '%s\n' "$SCHED2" >&2; fail "2: a refused set changed the live schedule"; }
pass "2. priority 101 is refused by name and the previous set stays scheduled"

echo "E2E-P140-TASK-PRIORITY: $PASS passed"
