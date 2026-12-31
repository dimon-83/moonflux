#!/bin/bash
# E2E-P125-GLOBAL-TASK-SET-SCOPE: the cluster-wide task-set document is global,
# not a tenant namespace. A credential bound to a tenant may not apply, delete
# or fetch it; an unscoped root or Node may.
#
#   1. an unscoped root applies a two-task set; a tenant-bound root cannot
#      apply a set or delete one of its prefixed tasks (code 10, audited with
#      scope=cluster-task-set), while the global root still can.
#   2. fetch (CMD 33): tenant-bound root and tenant-bound Node are refused;
#      global root and global Node can read the document.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
PROBE="$ROOT/scripts/mfs_probe.py"
WORK="$(mktemp -d /tmp/moonflux-p125.XXXXXX)"
PASS=0
PIDS=""

fail() { echo "E2E-P125-GLOBAL-TASK-SET-SCOPE FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P125-GLOBAL-TASK-SET-SCOPE PASS: $*"; PASS=$((PASS + 1)); }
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
{"tenants":{"acme":{"topic_prefix":"acme-","group_prefix":"acme-g-","run_prefix":"acme-"}},
 "credentials":[
  {"name":"rootacme","token":"root-acme-secret-1","role":"root","tenant":"acme"},
  {"name":"globalroot","token":"root-global-123456","role":"root"},
  {"name":"nodeacme","token":"node-acme-secret-1","role":"node","tenant":"acme"},
  {"name":"nodeglobal","token":"node-global-secret","role":"node"}
 ]}
JSON
ROOTACME="root-acme-secret-1"
GLOBAL="root-global-123456"
NODEACME="node-acme-secret-1"
NODEGLOBAL="node-global-secret"

wait_for() { # file text [tenths]
  local i=0
  while [ "$i" -lt "${3:-150}" ]; do
    grep -qF "$2" "$1" 2>/dev/null && return 0
    sleep 0.1; i=$((i + 1))
  done
  return 1
}
fetch() { # token payload-or-empty
  if [ -n "$2" ]; then
    python3 "$PROBE" "$SC" --cmd 33 --token "$1" --payload "$2" > "$WORK/fetch.out" 2>&1
  else
    python3 "$PROBE" "$SC" --cmd 33 --token "$1" > "$WORK/fetch.out" 2>&1
  fi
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

# ---- 1. apply/delete are global-root only --------------------------------
if "$EXE" pipeline apply -f "$WORK/set.json" --set --remote "$SC" \
    --token "$ROOTACME" > "$WORK/apply.out" 2>&1; then
  cat "$WORK/apply.out" >&2
  fail "1: the tenant-bound root applied the global task set"
fi
grep -Eq 'code[ =]10' "$WORK/apply.out" &&
  grep -q "global cluster task set" "$WORK/apply.out" ||
  { cat "$WORK/apply.out" >&2; fail "1: tenant-bound apply was not refused with the global-scope reason"; }
grep -q '"scope":"cluster-task-set"' "$WORK/sc/audit.log" ||
  { cat "$WORK/sc/audit.log" >&2; fail "1: the task-set denial was not audited with scope=cluster-task-set"; }

"$EXE" pipeline apply -f "$WORK/set.json" --set --remote "$SC" \
  --token "$GLOBAL" > "$WORK/apply-ok.out" 2>&1 ||
  { cat "$WORK/apply-ok.out" >&2; fail "1: the global root could not apply the task set"; }

if "$EXE" pipeline delete --name acme-task --remote "$SC" \
    --token "$ROOTACME" > "$WORK/delete.out" 2>&1; then
  cat "$WORK/delete.out" >&2
  fail "1: the tenant-bound root deleted a task from the global task set"
fi
grep -Eq 'code[ =]10' "$WORK/delete.out" &&
  grep -q "global cluster task set" "$WORK/delete.out" ||
  { cat "$WORK/delete.out" >&2; fail "1: tenant-bound delete was not refused with the global-scope reason"; }
"$EXE" pipeline delete --name beta-task --remote "$SC" \
  --token "$GLOBAL" > "$WORK/delete-ok.out" 2>&1 ||
  { cat "$WORK/delete-ok.out" >&2; fail "1: the global root could not delete a task"; }
pass "1. apply/delete of the global task set are refused to tenant-bound credentials and audited; unscoped root succeeds"

# ---- 2. fetch across the tenant boundary ---------------------------------
if fetch "$ROOTACME" 00; then
  cat "$WORK/fetch.out" >&2
  fail "2: the tenant-bound root fetched the global task set document"
fi
grep -q "REFUSED 10" "$WORK/fetch.out" &&
  grep -q "global cluster task set" "$WORK/fetch.out" ||
  { cat "$WORK/fetch.out" >&2; fail "2: tenant-bound fetch was not refused with the global-scope reason"; }
if fetch "$NODEACME" 00; then
  cat "$WORK/fetch.out" >&2
  fail "2: the tenant-bound Node fetched the global task set document"
fi
grep -q "REFUSED 10" "$WORK/fetch.out" ||
  { cat "$WORK/fetch.out" >&2; fail "2: tenant-bound Node fetch was not refused"; }
fetch "$GLOBAL" 00 ||
  { cat "$WORK/fetch.out" >&2; fail "2: the global root could not fetch the task set"; }
fetch "$NODEGLOBAL" 00 ||
  { cat "$WORK/fetch.out" >&2; fail "2: the unscoped Node could not fetch the task set"; }
pass "2. tenant-bound root and Node cannot fetch the global task set; unscoped root and Node can"

echo "E2E-P125-GLOBAL-TASK-SET-SCOPE: $PASS passed"
