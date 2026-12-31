#!/bin/bash
# E2E-P123-TENANT-RUN-PREFIX: a tenant's optional run_prefix scopes run
# registration and the run list on both coordinators (serve and SC).
#
#   1. serve: acme/beta/legacy-bound root credentials register runs whose id
#      and task both start with their prefix; a run outside it (bad id, bad
#      task, or both) is refused with code 10 and audited with a `run` field.
#      alice (read-write acme) sees only acme-*, bob only beta-*, carol
#      (legacy, no prefix) sees all; the global root sees all.
#   2. sc: the same checks go through the control plane's run dispatcher.
#   3. tenant run_prefix must be non-empty; the rejection is at auth load.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p123.XXXXXX)"
PASS=0
PIDS=""

fail() { echo "E2E-P123-TENANT-RUN-PREFIX FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P123-TENANT-RUN-PREFIX PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  for pid in $PIDS; do kill -9 "$pid" 2>/dev/null; wait "$pid" 2>/dev/null; done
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
  {"name":"rootlegacy","token":"root-legacy-secret","role":"root","tenant":"legacy"},
  {"name":"globalroot","token":"root-global-123456","role":"root"}
 ]}
JSON
ALICE_TOKEN="alice-secret-1234"
BOB_TOKEN="bob-secret-123456"
CAROL_TOKEN="carol-secret-1234"
ROOTACME_TOKEN="root-acme-secret-1"
ROOTBETA_TOKEN="root-beta-secret-1"
ROOTLEGACY_TOKEN="root-legacy-secret"
GLOBAL_TOKEN="root-global-123456"

wait_for() { # file text [tenths]
  local i=0
  while [ "$i" -lt "${3:-150}" ]; do
    grep -qF "$2" "$1" 2>/dev/null && return 0
    sleep 0.1; i=$((i + 1))
  done
  return 1
}
register_run() { # remote token id task
  python3 "$ROOT/scripts/mfs_probe.py" "$1" --cmd 38 --token "$2" \
    --payload "run:$3|$4|1|node1|1234|/tmp/$3|3|0" \
    > "$WORK/probe.out" 2>&1
}
list_runs() { # remote token
  "$EXE" run list --remote "$1" --token "$2" 2>/dev/null
}
list_has() { # output id
  printf '%s\n' "$1" | grep -q "^$2"$'\t'
}
list_lacks() { # output id
  ! printf '%s\n' "$1" | grep -q "^$2"$'\t'
}

check_coordinator() { # remote audit-path label
  local R="$1" AUDIT="$2" LABEL="$3"
  register_run "$R" "$ROOTACME_TOKEN" acme-r1 acme-task ||
    { cat "$WORK/probe.out" >&2; fail "$LABEL: acme-bound root could not report acme-r1"; }
  register_run "$R" "$ROOTBETA_TOKEN" beta-r1 beta-task ||
    { cat "$WORK/probe.out" >&2; fail "$LABEL: beta-bound root could not report beta-r1"; }
  register_run "$R" "$ROOTLEGACY_TOKEN" legacy-r1 legacy-task ||
    { cat "$WORK/probe.out" >&2; fail "$LABEL: no-prefix root could not report legacy-r1"; }
  register_run "$R" "$GLOBAL_TOKEN" global-r1 global-task ||
    { cat "$WORK/probe.out" >&2; fail "$LABEL: global root could not report global-r1"; }

  if register_run "$R" "$ROOTACME_TOKEN" beta-rx beta-task; then
    cat "$WORK/probe.out" >&2
    fail "$LABEL: acme-bound root reported a beta run"
  fi
  grep -q "REFUSED 10" "$WORK/probe.out" &&
    grep -q "outside tenant acme" "$WORK/probe.out" &&
    grep -q "run prefix acme-" "$WORK/probe.out" ||
    { cat "$WORK/probe.out" >&2; fail "$LABEL: the cross-tenant run refusal did not carry the tenant reason"; }
  if register_run "$R" "$ROOTACME_TOKEN" beta-rx acme-task; then
    cat "$WORK/probe.out" >&2
    fail "$LABEL: a run id outside the prefix was accepted"
  fi
  if register_run "$R" "$ROOTACME_TOKEN" acme-rx beta-task; then
    cat "$WORK/probe.out" >&2
    fail "$LABEL: a task outside the prefix was accepted"
  fi

  local OUT=""
  OUT="$(list_runs "$R" "$ALICE_TOKEN")"
  list_has "$OUT" acme-r1 && list_lacks "$OUT" beta-r1 &&
    list_lacks "$OUT" legacy-r1 && list_lacks "$OUT" global-r1 ||
    { printf '%s\n' "$OUT" >&2; fail "$LABEL: alice's run list was not limited to acme-*"; }
  OUT="$(list_runs "$R" "$BOB_TOKEN")"
  list_has "$OUT" beta-r1 && list_lacks "$OUT" acme-r1 ||
    { printf '%s\n' "$OUT" >&2; fail "$LABEL: bob's run list was not limited to beta-*"; }
  OUT="$(list_runs "$R" "$ROOTACME_TOKEN")"
  list_has "$OUT" acme-r1 && list_lacks "$OUT" beta-r1 &&
    list_lacks "$OUT" global-r1 ||
    { printf '%s\n' "$OUT" >&2; fail "$LABEL: the acme-bound root escaped its run prefix"; }
  OUT="$(list_runs "$R" "$GLOBAL_TOKEN")"
  list_has "$OUT" acme-r1 && list_has "$OUT" beta-r1 &&
    list_has "$OUT" legacy-r1 && list_has "$OUT" global-r1 ||
    { printf '%s\n' "$OUT" >&2; fail "$LABEL: the global root did not see all runs"; }
  OUT="$(list_runs "$R" "$CAROL_TOKEN")"
  list_has "$OUT" acme-r1 && list_has "$OUT" beta-r1 &&
    list_has "$OUT" legacy-r1 && list_has "$OUT" global-r1 ||
    { printf '%s\n' "$OUT" >&2; fail "$LABEL: the no-prefix tenant lost the all-runs behaviour"; }
  grep -q '"run":"beta-rx"' "$AUDIT" &&
    grep -q "outside tenant acme" "$AUDIT" ||
    { cat "$AUDIT" >&2; fail "$LABEL: the cross-tenant run denial was not audited with a run field"; }
}

# ---- 1. standalone serve ------------------------------------------------
mkdir -p "$WORK/serve"
cp "$WORK/auth.json" "$WORK/serve/auth.json"
"$EXE" serve --listen 127.0.0.1:0 --data-dir "$WORK/serve" \
  > "$WORK/serve.log" 2>&1 & PIDS="$PIDS $!"
wait_for "$WORK/serve.log" "moonflux serve listening" 150 ||
  { cat "$WORK/serve.log" >&2; fail "1: serve did not start"; }
PORT="$(grep "moonflux serve listening" "$WORK/serve.log" | sed -E 's/.*127\.0\.0\.1:([0-9]+).*/\1/' | head -1)"
[ -n "$PORT" ] || { cat "$WORK/serve.log" >&2; fail "1: could not parse the serve port"; }
check_coordinator "127.0.0.1:$PORT" "$WORK/serve/audit.log" "1"
pass "1. serve scopes run registration and run list by tenant run_prefix, with audit"

# ---- 2. cluster SC coordinator -----------------------------------------
mkdir -p "$WORK/sc"
cp "$WORK/auth.json" "$WORK/sc/auth.json"
"$EXE" sc --listen 127.0.0.1:0 --data-dir "$WORK/sc" \
  > "$WORK/sc.log" 2>&1 & PIDS="$PIDS $!"
wait_for "$WORK/sc.log" "moonflux sc listening" 150 ||
  { cat "$WORK/sc.log" >&2; fail "2: sc did not start"; }
SCPORT="$(grep "moonflux sc listening" "$WORK/sc.log" | sed -E 's/.*127\.0\.0\.1:([0-9]+).*/\1/' | head -1)"
[ -n "$SCPORT" ] || { cat "$WORK/sc.log" >&2; fail "2: could not parse the sc port"; }
check_coordinator "127.0.0.1:$SCPORT" "$WORK/sc/audit.log" "2"
pass "2. the SC run dispatcher enforces the same run_prefix on report and list"

# ---- 3. invalid tenant configuration -----------------------------------
mkdir -p "$WORK/bad"
cat > "$WORK/bad/auth.json" <<'JSON'
{"tenants":{"acme":{"run_prefix":""}},
 "credentials":[{"name":"root","token":"root-secret-1234","role":"root","tenant":"acme"}]}
JSON
if "$EXE" serve --listen 127.0.0.1:0 --data-dir "$WORK/bad" \
    > "$WORK/bad.out" 2>&1; then
  cat "$WORK/bad.out" >&2
  fail "3: an empty run_prefix was accepted"
fi
grep -q "run_prefix must not be empty" "$WORK/bad.out" ||
  { cat "$WORK/bad.out" >&2; fail "3: the empty run_prefix refusal did not name the field"; }
pass "3. an empty tenant run_prefix is a startup error"

echo "E2E-P123-TENANT-RUN-PREFIX: $PASS passed"
