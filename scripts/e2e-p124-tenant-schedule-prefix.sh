#!/bin/bash
# E2E-P124-TENANT-SCHEDULE-PREFIX: the tenant run_prefix also bounds the
# scheduling table and task start/stop, because a scheduled task is the
# name a run will report under.
#
#   1. a cluster task set with acme-task, beta-task and legacy-task:
#      alice (read-write acme) sees only acme-task, bob only beta-task;
#      acme-bound root only acme; global root and no-prefix carol see all.
#   2. acme-bound root may stop/start acme-task; it cannot stop beta-task
#      (code 10, "outside tenant acme", audited with a task field).
#   3. a global unscoped root still manages every task.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p124.XXXXXX)"
PASS=0
PIDS=""

fail() { echo "E2E-P124-TENANT-SCHEDULE-PREFIX FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P124-TENANT-SCHEDULE-PREFIX PASS: $*"; PASS=$((PASS + 1)); }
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

cat > "$WORK/auth.json" <<'JSON'
{"tenants":{
   "acme":{"run_prefix":"acme-"},
   "beta":{"run_prefix":"beta-"},
   "legacy":{}},
 "credentials":[
  {"name":"alice","token":"alice-secret-1234","role":"read-write","tenant":"acme"},
  {"name":"bob","token":"bob-secret-123456","role":"read-write","tenant":"beta"},
  {"name":"carol","token":"carol-secret-1234","role":"read-write","tenant":"legacy"},
  {"name":"rootacme","token":"root-acme-secret-1","role":"root","tenant":"acme"},
  {"name":"rootbeta","token":"root-beta-secret-1","role":"root","tenant":"beta"},
  {"name":"globalroot","token":"root-global-123456","role":"root"}
 ]}
JSON
ALICE_TOKEN="alice-secret-1234"
BOB_TOKEN="bob-secret-123456"
CAROL_TOKEN="carol-secret-1234"
ROOTACME_TOKEN="root-acme-secret-1"
GLOBAL_TOKEN="root-global-123456"

wait_for() { # file text [tenths]
  local i=0
  while [ "$i" -lt "${3:-150}" ]; do
    grep -qF "$2" "$1" 2>/dev/null && return 0
    sleep 0.1; i=$((i + 1))
  done
  return 1
}
sched() { # token
  "$EXE" task schedule --remote "$SC" --token "$1" 2>/dev/null
}
sched_has() { # output task
  printf '%s\n' "$1" | grep -q "^$2"$'\t'
}
sched_lacks() { # output task
  ! printf '%s\n' "$1" | grep -q "^$2"$'\t'
}
stop_task() { # token task
  "$EXE" task stop --remote "$SC" --name "$2" --token "$1" > "$WORK/task.out" 2>&1
}
start_task() { # token task
  "$EXE" task start --remote "$SC" --name "$2" --token "$1" > "$WORK/task.out" 2>&1
}

cat > "$WORK/set.json" <<'JSON'
{"pipelines":[
 {"pipeline":"acme-task","restart":"never",
  "spec":{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"acme-task"},
   "spec":{"source":{"type":"topic","name":"acme-in","from":"beginning"},"topic":{"name":"acme-in"},
    "transforms":[],"sink":{"type":"stdout"}}}},
 {"pipeline":"beta-task","restart":"never",
  "spec":{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"beta-task"},
   "spec":{"source":{"type":"topic","name":"beta-in","from":"beginning"},"topic":{"name":"beta-in"},
    "transforms":[],"sink":{"type":"stdout"}}}},
 {"pipeline":"legacy-task","restart":"never",
  "spec":{"apiVersion":"moonflux.io/v1alpha1","kind":"Pipeline","metadata":{"name":"legacy-task"},
   "spec":{"source":{"type":"topic","name":"legacy-in","from":"beginning"},"topic":{"name":"legacy-in"},
    "transforms":[],"sink":{"type":"stdout"}}}}
]}
JSON

mkdir -p "$WORK/sc"
cp "$WORK/auth.json" "$WORK/sc/auth.json"
"$EXE" sc --listen 127.0.0.1:0 --data-dir "$WORK/sc" \
  > "$WORK/sc.log" 2>&1 & PIDS="$PIDS $!"
wait_for "$WORK/sc.log" "moonflux sc listening" 150 ||
  { cat "$WORK/sc.log" >&2; fail "setup: sc did not start"; }
SCPORT="$(grep "moonflux sc listening" "$WORK/sc.log" | sed -E 's/.*127\.0\.0\.1:([0-9]+).*/\1/' | head -1)"
[ -n "$SCPORT" ] || { cat "$WORK/sc.log" >&2; fail "setup: could not parse the sc port"; }
SC="127.0.0.1:$SCPORT"

"$EXE" pipeline apply -f "$WORK/set.json" --set --remote "$SC" \
  --token "$GLOBAL_TOKEN" > "$WORK/apply.out" 2>&1 ||
  { cat "$WORK/apply.out" >&2; fail "setup: global root could not apply the task set"; }
for _ in $(seq 1 150); do
  OUT="$(sched "$GLOBAL_TOKEN")"
  sched_has "$OUT" acme-task && sched_has "$OUT" beta-task &&
    sched_has "$OUT" legacy-task && break
  sleep 0.1
done
sched_has "$OUT" acme-task && sched_has "$OUT" beta-task &&
  sched_has "$OUT" legacy-task ||
  { printf '%s\n' "$OUT" >&2; fail "setup: the three tasks did not appear in the schedule"; }

# ---- 1. the schedule table is filtered by the same prefix ---------------
OUT="$(sched "$ALICE_TOKEN")"
sched_has "$OUT" acme-task && sched_lacks "$OUT" beta-task &&
  sched_lacks "$OUT" legacy-task ||
  { printf '%s\n' "$OUT" >&2; fail "1: alice's schedule was not limited to acme-*"; }
OUT="$(sched "$BOB_TOKEN")"
sched_has "$OUT" beta-task && sched_lacks "$OUT" acme-task ||
  { printf '%s\n' "$OUT" >&2; fail "1: bob's schedule was not limited to beta-*"; }
OUT="$(sched "$ROOTACME_TOKEN")"
sched_has "$OUT" acme-task && sched_lacks "$OUT" beta-task &&
  sched_lacks "$OUT" legacy-task ||
  { printf '%s\n' "$OUT" >&2; fail "1: the acme-bound root escaped its schedule prefix"; }
OUT="$(sched "$GLOBAL_TOKEN")"
sched_has "$OUT" acme-task && sched_has "$OUT" beta-task &&
  sched_has "$OUT" legacy-task ||
  { printf '%s\n' "$OUT" >&2; fail "1: the global root did not see the entire schedule"; }
OUT="$(sched "$CAROL_TOKEN")"
sched_has "$OUT" acme-task && sched_has "$OUT" beta-task &&
  sched_has "$OUT" legacy-task ||
  { printf '%s\n' "$OUT" >&2; fail "1: the no-prefix tenant lost the full schedule"; }
pass "1. the scheduling table is filtered by tenant run_prefix (acme/beta/legacy, global and tenant-bound roots)"

# ---- 2. task start/stop is allowed inside the prefix, refused outside ----
stop_task "$ROOTACME_TOKEN" acme-task ||
  { cat "$WORK/task.out" >&2; fail "2: acme-bound root could not stop acme-task"; }
start_task "$ROOTACME_TOKEN" acme-task ||
  { cat "$WORK/task.out" >&2; fail "2: acme-bound root could not start acme-task"; }
if stop_task "$ROOTACME_TOKEN" beta-task; then
  cat "$WORK/task.out" >&2
  fail "2: acme-bound root stopped beta-task"
fi
grep -q "code 10" "$WORK/task.out" && grep -q "outside tenant acme" "$WORK/task.out" ||
  { cat "$WORK/task.out" >&2; fail "2: cross-tenant task stop did not carry the tenant reason"; }
grep -q '"task":"beta-task"' "$WORK/sc/audit.log" &&
  grep -q "outside tenant acme" "$WORK/sc/audit.log" ||
  { cat "$WORK/sc/audit.log" >&2; fail "2: the cross-tenant task denial was not audited with a task field"; }
stop_task "$GLOBAL_TOKEN" beta-task ||
  { cat "$WORK/task.out" >&2; fail "2: global root could not stop beta-task"; }
pass "2. a tenant-bound root can flip only its prefixed tasks; cross-tenant stop is code 10 and audited"

echo "E2E-P124-TENANT-SCHEDULE-PREFIX: $PASS passed"
