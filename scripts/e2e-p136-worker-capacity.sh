#!/bin/bash
# E2E-P136-WORKER-CAPACITY: workers advertise a task capacity (`runner
# --max-tasks N`) and the control-plane scheduler treats it as a credit: it
# never places more than N tasks on that worker, and a task that cannot be
# placed says why (pending with a capacity reason) instead of disappearing.
#
#   1. four floating tasks, worker-a with capacity 2 and worker-b with 1:
#      exactly three tasks get owners (2 and 1 respectively); the fourth is
#      pending with "every live worker is at capacity". No owner exceeds its
#      advertised capacity.
#   2. stopping one assigned task frees its worker's credit: the pending task
#      is assigned on the next reconcile and the stopped task becomes disabled.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p136.XXXXXX)"
PASS=0
PIDS=""
SC_PORT="${MOONFLUX_P136_SC_PORT:-19991}"

fail() { echo "E2E-P136-WORKER-CAPACITY FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P136-WORKER-CAPACITY PASS: $*"; PASS=$((PASS + 1)); }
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
# the runner spawns task children from this binary; without the env it
# refuses to start ("runner needs --cli <path> (or MOONFLUX_EXE)")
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
owner_count() { # schedule output, owner id
  printf '%s\n' "$1" | grep -F "owner=$2" | grep -c . || true
}

if lsof -i ":$SC_PORT" -sTCP:LISTEN >/dev/null 2>&1; then
  fail "port $SC_PORT is already in use; stop the process that owns it"
fi
SC="127.0.0.1:$SC_PORT"
"$EXE" sc --listen "$SC" --data-dir "$WORK/sc" > "$WORK/sc.log" 2>&1 & PIDS="$PIDS $!"
wait_for "$WORK/sc.log" "moonflux sc listening" 150 ||
  { cat "$WORK/sc.log"; fail "setup: sc did not start"; }

for i in 1 2 3 4; do
  "$EXE" topic create --name "in-$i" --partitions 1 --replication-factor 1 \
    --remote "$SC" > "$WORK/topic-$i.out" 2>&1 ||
    { cat "$WORK/topic-$i.out"; fail "setup: topic in-$i failed"; }
done
cat > "$WORK/set.json" <<'JSON'
{"pipelines":[
 {"pipeline":"relay-1",
  "spec":{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"relay-1"},
   "spec":{"source":{"type":"topic","name":"in-1","from":"beginning"},"topic":{"name":"in-1"},
    "transforms":[],"sink":{"type":"stdout"}}}},
 {"pipeline":"relay-2",
  "spec":{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"relay-2"},
   "spec":{"source":{"type":"topic","name":"in-2","from":"beginning"},"topic":{"name":"in-2"},
    "transforms":[],"sink":{"type":"stdout"}}}},
 {"pipeline":"relay-3",
  "spec":{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"relay-3"},
   "spec":{"source":{"type":"topic","name":"in-3","from":"beginning"},"topic":{"name":"in-3"},
    "transforms":[],"sink":{"type":"stdout"}}}},
 {"pipeline":"relay-4",
  "spec":{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"relay-4"},
   "spec":{"source":{"type":"topic","name":"in-4","from":"beginning"},"topic":{"name":"in-4"},
    "transforms":[],"sink":{"type":"stdout"}}}}
]}
JSON
"$EXE" pipeline apply -f "$WORK/set.json" --set --remote "$SC" > "$WORK/apply.out" 2>&1 ||
  { cat "$WORK/apply.out"; fail "setup: task set apply failed"; }

# A scheduled runner reads task specs from its local data dir (the control
# plane only decides the names), so seed each worker with the same set first.
for d in w-a w-b; do
  "$EXE" pipeline apply -f "$WORK/set.json" --set --data-dir "$WORK/$d" > "$WORK/apply-$d.out" 2>&1 ||
    { cat "$WORK/apply-$d.out"; fail "setup: local task set apply for $d failed"; }
done
"$EXE" runner --data-dir "$WORK/w-a" --control "$SC" --worker worker-a --max-tasks 2 \
  > "$WORK/wa.out" 2> "$WORK/wa.err" & PIDS="$PIDS $!"
"$EXE" runner --data-dir "$WORK/w-b" --control "$SC" --worker worker-b --max-tasks 1 \
  > "$WORK/wb.out" 2> "$WORK/wb.err" & PIDS="$PIDS $!"
SCHED=""
for _ in $(seq 1 150); do
  SCHED="$(schedule)"
  [ "$(printf '%s\n' "$SCHED" | grep -c '^relay-')" -eq 4 ] &&
    [ "$(printf '%s\n' "$SCHED" | grep -v 'owner=-' | grep -c '^relay-')" -eq 3 ] && break
  sleep 0.1
done
[ "$(printf '%s\n' "$SCHED" | grep -c '^relay-')" -eq 4 ] ||
  { printf '%s\n' "$SCHED" >&2; cat "$WORK/wa.err" "$WORK/wb.err" >&2; fail "1: the four tasks are not in the schedule"; }
A_COUNT="$(owner_count "$SCHED" worker-a)"
B_COUNT="$(owner_count "$SCHED" worker-b)"
[ "$A_COUNT" -eq 2 ] ||
  { printf '%s\n' "$SCHED" >&2; fail "1: worker-a owns $A_COUNT tasks, expected 2 (its capacity)"; }
[ "$B_COUNT" -eq 1 ] ||
  { printf '%s\n' "$SCHED" >&2; fail "1: worker-b owns $B_COUNT tasks, expected 1 (its capacity)"; }
PENDING="$(printf '%s\n' "$SCHED" | grep '^relay-' | grep 'owner=-')"
[ "$(printf '%s\n' "$PENDING" | grep -c .)" -eq 1 ] ||
  { printf '%s\n' "$SCHED" >&2; fail "1: expected exactly one pending task at full capacity"; }
printf '%s\n' "$PENDING" | grep -q 'state=pending.*every live worker is at capacity' ||
  { printf '%s\n' "$SCHED" >&2; fail "1: the pending task does not say the workers are at capacity"; }
PENDING_TASK="$(printf '%s\n' "$PENDING" | cut -f1)"
pass "1. capacity respected: worker-a owns 2, worker-b owns 1, the fourth is pending with a capacity reason"

# ---- 2. stopping a task frees a credit --------------------------------------
STOP_TASK="$(printf '%s\n' "$SCHED" | grep "owner=worker-a" | head -1 | cut -f1)"
[ -n "$STOP_TASK" ] || { printf '%s\n' "$SCHED" >&2; fail "2: worker-a owns no task to stop"; }
"$EXE" task stop --name "$STOP_TASK" --remote "$SC" > "$WORK/stop.out" 2>&1 ||
  { cat "$WORK/stop.out"; fail "2: task stop failed"; }
MOVED=no
for _ in $(seq 1 150); do
  SCHED="$(schedule)"
  NOW="$(printf '%s\n' "$SCHED" | grep "^$PENDING_TASK" || true)"
  case "$NOW" in
    *"owner=-"*) ;;
    *) MOVED=yes; break ;;
  esac
  sleep 0.1
done
[ "$MOVED" = "yes" ] ||
  { printf '%s\n' "$SCHED" >&2; fail "2: the pending task was not assigned after a credit was freed"; }
STOPPED="$(printf '%s\n' "$SCHED" | grep "^$STOP_TASK" || true)"
printf '%s\n' "$STOPPED" | grep -q 'state=disabled' ||
  { printf '%s\n' "$SCHED" >&2; fail "2: the stopped task is not disabled in the schedule"; }
if [ "$(owner_count "$SCHED" worker-a)" -gt 2 ] || [ "$(owner_count "$SCHED" worker-b)" -gt 1 ]; then
  printf '%s\n' "$SCHED" >&2
  fail "2: a worker was assigned more tasks than its advertised capacity"
fi
pass "2. stopping a task freed its worker's credit and the pending task was placed without overrunning capacity"

echo "E2E-P136-WORKER-CAPACITY: $PASS passed"
