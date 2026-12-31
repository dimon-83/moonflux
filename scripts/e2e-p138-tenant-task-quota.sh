#!/bin/bash
# E2E-P138-TENANT-TASK-QUOTA: a tenant's max_tasks caps how many of its tasks
# the scheduler assigns at once. Tasks are attributed by the tenant's
# run_prefix (longest match); a task matching no tenant prefix is unscoped.
#
#   1. auth.json tenants acme (run_prefix acme-, max_tasks 1) and beta
#      (beta-, 1). Four tasks: acme-t1, acme-t2, beta-t1, plain-t1, one
#      unlimited worker. acme-t1/beta-t1/plain-t1 are assigned; acme-t2 stays
#      pending with "tenant acme task quota reached (max_tasks=1)".
#   2. task stop acme-t1 frees the tenant's quota: acme-t2 becomes assigned
#      on the next reconcile and acme-t1 is disabled.
#   3. max_tasks without a run_prefix is refused at auth load (SC startup).
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p138.XXXXXX)"
PASS=0
PIDS=""
SC_PORT="${MOONFLUX_P138_SC_PORT:-19996}"
TOKEN="root-token-123456"

fail() { echo "E2E-P138-TENANT-TASK-QUOTA FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P138-TENANT-TASK-QUOTA PASS: $*"; PASS=$((PASS + 1)); }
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
schedule() { "$EXE" task schedule --remote "$SC" --token "$TOKEN" 2>/dev/null || true; }

if lsof -i ":$SC_PORT" -sTCP:LISTEN >/dev/null 2>&1; then
  fail "port $SC_PORT is already in use; stop the process that owns it"
fi
SC="127.0.0.1:$SC_PORT"

mkdir -p "$WORK/sc"
cat > "$WORK/sc/auth.json" <<'JSON'
{"tenants":{
  "acme":{"run_prefix":"acme-","max_tasks":1},
  "beta":{"run_prefix":"beta-","max_tasks":1}},
 "credentials":[{"name":"root","token":"root-token-123456","role":"root"}]}
JSON
"$EXE" sc --listen "$SC" --data-dir "$WORK/sc" > "$WORK/sc.log" 2>&1 & PIDS="$PIDS $!"
wait_for "$WORK/sc.log" "moonflux sc listening" 150 ||
  { cat "$WORK/sc.log"; fail "setup: sc did not start"; }
wait_for "$WORK/sc.log" "authentication ENABLED" 50 ||
  { cat "$WORK/sc.log"; fail "setup: sc did not announce authentication"; }

for t in in-acme-1 in-acme-2 in-beta-1 in-plain-1; do
  "$EXE" topic create --name "$t" --partitions 1 --replication-factor 1 \
    --remote "$SC" --token "$TOKEN" > "$WORK/topic-$t.out" 2>&1 ||
    { cat "$WORK/topic-$t.out"; fail "setup: topic $t failed"; }
done
cat > "$WORK/set.json" <<'JSON'
{"pipelines":[
 {"pipeline":"acme-t1",
  "spec":{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"acme-t1"},
   "spec":{"source":{"type":"topic","name":"in-acme-1","from":"beginning"},"topic":{"name":"in-acme-1"},
    "transforms":[],"sink":{"type":"stdout"}}}},
 {"pipeline":"acme-t2",
  "spec":{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"acme-t2"},
   "spec":{"source":{"type":"topic","name":"in-acme-2","from":"beginning"},"topic":{"name":"in-acme-2"},
    "transforms":[],"sink":{"type":"stdout"}}}},
 {"pipeline":"beta-t1",
  "spec":{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"beta-t1"},
   "spec":{"source":{"type":"topic","name":"in-beta-1","from":"beginning"},"topic":{"name":"in-beta-1"},
    "transforms":[],"sink":{"type":"stdout"}}}},
 {"pipeline":"plain-t1",
  "spec":{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"plain-t1"},
   "spec":{"source":{"type":"topic","name":"in-plain-1","from":"beginning"},"topic":{"name":"in-plain-1"},
    "transforms":[],"sink":{"type":"stdout"}}}}
]}
JSON
"$EXE" pipeline apply -f "$WORK/set.json" --set --remote "$SC" --token "$TOKEN" \
  > "$WORK/apply.out" 2>&1 || { cat "$WORK/apply.out"; fail "setup: task set apply failed"; }
"$EXE" pipeline apply -f "$WORK/set.json" --set --data-dir "$WORK/w" \
  > "$WORK/apply-local.out" 2>&1 || { cat "$WORK/apply-local.out"; fail "setup: local task set apply failed"; }

"$EXE" runner --data-dir "$WORK/w" --control "$SC" --worker worker-a --token "$TOKEN" \
  > "$WORK/runner.out" 2> "$WORK/runner.err" & PIDS="$PIDS $!"
SCHED=""
for _ in $(seq 1 160); do
  SCHED="$(schedule)"
  [ "$(printf '%s\n' "$SCHED" | grep -Ec '^(acme|beta|plain)-')" -eq 4 ] &&
    [ "$(printf '%s\n' "$SCHED" | grep -v 'owner=-' | grep -Ec '^(acme|beta|plain)-')" -eq 3 ] &&
    break
  sleep 0.1
done
[ "$(printf '%s\n' "$SCHED" | grep -Ec '^(acme|beta|plain)-')" -eq 4 ] ||
  { printf '%s\n' "$SCHED" >&2; cat "$WORK/runner.err" >&2; fail "1: the four tasks are not in the schedule"; }
ROW=''
ROW="$(printf '%s\n' "$SCHED" | grep '^acme-t1' || true)"
printf '%s\n' "$ROW" | grep -q 'owner=worker-a' ||
  { printf '%s\n' "$SCHED" >&2; cat "$WORK/runner.err" >&2; fail "1: acme-t1 was not assigned"; }
ROW="$(printf '%s\n' "$SCHED" | grep '^acme-t2' || true)"
printf '%s\n' "$ROW" | grep -q 'owner=-\tstate=pending' ||
  { printf '%s\n' "$SCHED" >&2; fail "1: acme-t2 (second task of tenant acme) was not pending"; }
printf '%s\n' "$ROW" | grep -q 'tenant acme task quota reached (max_tasks=1)' ||
  { printf '%s\n' "$SCHED" >&2; fail "1: the pending task does not name the tenant quota"; }
for t in beta-t1 plain-t1; do
  printf '%s\n' "$SCHED" | grep "^$t" | grep -q 'owner=worker-a' ||
    { printf '%s\n' "$SCHED" >&2; fail "1: $t was not assigned (other tenants and unscoped tasks are not capped)"; }
done
pass "1. acme is capped at one task: acme-t1 assigned, acme-t2 pending with the tenant quota reason; beta-t1 and plain-t1 assigned"

# ---- 2. disabling the assigned task frees the quota -------------------------
"$EXE" task stop --name acme-t1 --remote "$SC" --token "$TOKEN" > "$WORK/stop.out" 2>&1 ||
  { cat "$WORK/stop.out"; fail "2: task stop failed"; }
MOVED=no
for _ in $(seq 1 150); do
  SCHED="$(schedule)"
  if printf '%s\n' "$SCHED" | grep '^acme-t2' | grep -q 'owner=worker-a'; then
    MOVED=yes; break
  fi
  sleep 0.1
done
[ "$MOVED" = "yes" ] ||
  { printf '%s\n' "$SCHED" >&2; fail "2: acme-t2 was not assigned after acme-t1 was stopped"; }
printf '%s\n' "$SCHED" | grep '^acme-t1' | grep -q 'state=disabled' ||
  { printf '%s\n' "$SCHED" >&2; fail "2: acme-t1 is not disabled in the schedule"; }
pass "2. stopping acme-t1 freed the tenant quota and acme-t2 became assigned"

# ---- 3. max_tasks without run_prefix is refused at startup ------------------
mkdir -p "$WORK/bad"
cat > "$WORK/bad/auth.json" <<'JSON'
{"tenants":{"acme":{"max_tasks":1}},
 "credentials":[{"name":"root","token":"root-token-123456","role":"root"}]}
JSON
if "$EXE" sc --listen 127.0.0.1:0 --data-dir "$WORK/bad" > "$WORK/bad.out" 2>&1; then
  cat "$WORK/bad.out" >&2
  fail "3: max_tasks without a run_prefix was accepted"
fi
grep -q "max_tasks requires a non-empty run_prefix" "$WORK/bad.out" ||
  { cat "$WORK/bad.out" >&2; fail "3: the refusal did not explain that max_tasks needs run_prefix"; }
pass "3. max_tasks without a run_prefix is refused with the named reason"

echo "E2E-P138-TENANT-TASK-QUOTA: $PASS passed"
