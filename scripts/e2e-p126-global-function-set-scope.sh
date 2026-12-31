#!/bin/bash
# E2E-P126-GLOBAL-FUNCTION-SET-SCOPE: function sets are node-wide assets shared
# by every pipeline on that node, not a tenant namespace. A credential bound to
# a tenant may not create, list, get, delete or fetch them.
#
#   1. on SC: the global root creates and reads a function set; the acme-bound
#      root is refused (code 10, scope=function-set) for create, list, get and
#      delete, with the attempted action audited.
#   2. fetch (CMD 34): tenant-bound root and Node are refused; the global root
#      and unscoped Node fetch the stored document.
#   3. on standalone serve: the same create/list/get/delete boundary holds.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
PROBE="$ROOT/scripts/mfs_probe.py"
WORK="$(mktemp -d /tmp/moonflux-p126.XXXXXX)"
PASS=0
PIDS=""

fail() { echo "E2E-P126-GLOBAL-FUNCTION-SET-SCOPE FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P126-GLOBAL-FUNCTION-SET-SCOPE PASS: $*"; PASS=$((PASS + 1)); }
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

cat > "$WORK/fns.json" <<'JSON'
{"name":"textkit","version":1,
 "functions":[{"name":"shout","params":["x"],"body":"x + \"!\"","description":"exclaim"}]}
JSON
cat > "$WORK/fns2.json" <<'JSON'
{"name":"acmekit","version":1,
 "functions":[{"name":"shout","params":["x"],"body":"x + \"!\"","description":"exclaim"}]}
JSON

wait_for() { # file text [tenths]
  local i=0
  while [ "$i" -lt "${3:-150}" ]; do
    grep -qF "$2" "$1" 2>/dev/null && return 0
    sleep 0.1; i=$((i + 1))
  done
  return 1
}
fetch() { # token
  python3 "$PROBE" "$SC" --cmd 34 --token "$1" --payload 746578746b6974 \
    > "$WORK/fetch.out" 2>&1
}
deny_case() { # label output-file audit-pattern expected-command tokens...
  local LABEL="$1" OUT="$2" AUDIT="$3" ACTION="$4" MESSAGE="$5"
  grep -Eq 'code[ =]10' "$OUT" &&
    grep -q "$MESSAGE" "$OUT" ||
    { cat "$OUT" >&2; fail "$LABEL: not refused with code 10 and the global-asset reason"; }
  grep -q "\"scope\":\"function-set\",\"action\":\"$ACTION\"" "$AUDIT" ||
    { cat "$AUDIT" >&2; fail "$LABEL: the $ACTION denial was not audited with scope=function-set"; }
}

mkdir -p "$WORK/sc"
cp "$WORK/auth.json" "$WORK/sc/auth.json"
"$EXE" sc --listen 127.0.0.1:0 --data-dir "$WORK/sc" \
  > "$WORK/sc.log" 2>&1 & PIDS="$PIDS $!"
wait_for "$WORK/sc.log" "moonflux sc listening" 150 ||
  { cat "$WORK/sc.log" >&2; fail "setup: sc did not start"; }
SCPORT="$(grep "moonflux sc listening" "$WORK/sc.log" | sed -E 's/.*127\.0\.0\.1:([0-9]+).*/\1/' | head -1)"
[ -n "$SCPORT" ] || { cat "$WORK/sc.log" >&2; fail "setup: could not parse the sc port"; }
SC="127.0.0.1:$SCPORT"

# ---- 1. SC CRUD boundary ---------------------------------------------------
"$EXE" function-set create --file "$WORK/fns.json" --remote "$SC" \
  --token "$GLOBAL" > "$WORK/create-ok.out" 2>&1 ||
  { cat "$WORK/create-ok.out" >&2; fail "1: the global root could not create a function set"; }
"$EXE" function-set get --name textkit --remote "$SC" --token "$GLOBAL" \
  | grep -q '"name": "textkit"' ||
  fail "1: the global root could not read the function set"
"$EXE" function-set list --remote "$SC" --token "$GLOBAL" \
  | grep -q "textkit" ||
  fail "1: the global root could not list the function set"

if "$EXE" function-set create --file "$WORK/fns2.json" --remote "$SC" \
    --token "$ROOTACME" > "$WORK/create.out" 2>&1; then
  cat "$WORK/create.out" >&2
  fail "1: the tenant-bound root created a global function set"
fi
deny_case "1 create" "$WORK/create.out" "$WORK/sc/audit.log" "create" \
  "global function set"

if "$EXE" function-set list --remote "$SC" --token "$ROOTACME" \
    > "$WORK/list.out" 2>&1; then
  cat "$WORK/list.out" >&2
  fail "1: the tenant-bound root listed global function sets"
fi
deny_case "1 list" "$WORK/list.out" "$WORK/sc/audit.log" "list" \
  "global function set"

if "$EXE" function-set get --name textkit --remote "$SC" --token "$ROOTACME" \
    > "$WORK/get.out" 2>&1; then
  cat "$WORK/get.out" >&2
  fail "1: the tenant-bound root read a global function set"
fi
deny_case "1 get" "$WORK/get.out" "$WORK/sc/audit.log" "get" \
  "global function set"

if "$EXE" function-set delete --name textkit --remote "$SC" \
    --token "$ROOTACME" > "$WORK/delete.out" 2>&1; then
  cat "$WORK/delete.out" >&2
  fail "1: the tenant-bound root deleted a global function set"
fi
deny_case "1 delete" "$WORK/delete.out" "$WORK/sc/audit.log" "delete" \
  "global function set"

"$EXE" function-set get --name textkit --remote "$SC" --token "$GLOBAL" \
  | grep -q '"name": "textkit"' ||
  fail "1: a denied tenant delete damaged the stored function set"
"$EXE" function-set list --remote "$SC" --token "$GLOBAL" \
  | grep -q "acmekit" &&
  fail "1: the refused tenant create leaked a function set into metadata"
pass "1. SC function-set create/list/get/delete are global-root only, refused with code 10 and audited"

# ---- 2. FETCH boundary -----------------------------------------------------
if fetch "$ROOTACME"; then
  cat "$WORK/fetch.out" >&2
  fail "2: the tenant-bound root fetched a global function set"
fi
grep -q "REFUSED 10" "$WORK/fetch.out" &&
  grep -q "global function set" "$WORK/fetch.out" ||
  { cat "$WORK/fetch.out" >&2; fail "2: tenant-bound root fetch was not refused with the global-asset reason"; }
if fetch "$NODEACME"; then
  cat "$WORK/fetch.out" >&2
  fail "2: the tenant-bound Node fetched a global function set"
fi
grep -q "REFUSED 10" "$WORK/fetch.out" &&
  grep -q "global function set" "$WORK/fetch.out" ||
  { cat "$WORK/fetch.out" >&2; fail "2: tenant-bound Node fetch was not refused with the global-asset reason"; }
grep -q "\"scope\":\"function-set\",\"action\":\"fetch\"" "$WORK/sc/audit.log" ||
  { cat "$WORK/sc/audit.log" >&2; fail "2: the fetch denial was not audited with action=fetch"; }
fetch "$GLOBAL" ||
  { cat "$WORK/fetch.out" >&2; fail "2: the global root could not fetch a function set"; }
fetch "$NODEGLOBAL" ||
  { cat "$WORK/fetch.out" >&2; fail "2: the unscoped Node could not fetch a function set"; }
grep -q '"name":"textkit"' "$WORK/fetch.out" ||
  { cat "$WORK/fetch.out" >&2; fail "2: the fetch reply was not the stored function-set document"; }
pass "2. tenant-bound root and Node cannot fetch a global function set; unscoped root and Node can"

# ---- 3. standalone serve CRUD boundary -------------------------------------
mkdir -p "$WORK/serve"
cp "$WORK/auth.json" "$WORK/serve/auth.json"
"$EXE" serve --listen 127.0.0.1:0 --data-dir "$WORK/serve" \
  > "$WORK/serve.log" 2>&1 & PIDS="$PIDS $!"
wait_for "$WORK/serve.log" "moonflux serve listening" 150 ||
  { cat "$WORK/serve.log" >&2; fail "3: serve did not start"; }
PORT="$(grep "moonflux serve listening" "$WORK/serve.log" | sed -E 's/.*127\.0\.0\.1:([0-9]+).*/\1/' | head -1)"
[ -n "$PORT" ] || { cat "$WORK/serve.log" >&2; fail "3: could not parse the serve port"; }
SERVE="127.0.0.1:$PORT"

"$EXE" function-set create --file "$WORK/fns.json" --remote "$SERVE" \
  --token "$GLOBAL" > "$WORK/screate-ok.out" 2>&1 ||
  { cat "$WORK/screate-ok.out" >&2; fail "3: the global root could not create a function set on serve"; }
if "$EXE" function-set list --remote "$SERVE" --token "$ROOTACME" \
    > "$WORK/slist.out" 2>&1; then
  cat "$WORK/slist.out" >&2
  fail "3: the tenant-bound root listed function sets on serve"
fi
deny_case "3 list" "$WORK/slist.out" "$WORK/serve/audit.log" "list" \
  "global function set"
if "$EXE" function-set get --name textkit --remote "$SERVE" --token "$ROOTACME" \
    > "$WORK/sget.out" 2>&1; then
  cat "$WORK/sget.out" >&2
  fail "3: the tenant-bound root read a function set on serve"
fi
deny_case "3 get" "$WORK/sget.out" "$WORK/serve/audit.log" "get" \
  "global function set"
if "$EXE" function-set create --file "$WORK/fns2.json" --remote "$SERVE" \
    --token "$ROOTACME" > "$WORK/screate.out" 2>&1; then
  cat "$WORK/screate.out" >&2
  fail "3: the tenant-bound root created a function set on serve"
fi
deny_case "3 create" "$WORK/screate.out" "$WORK/serve/audit.log" "create" \
  "global function set"
if "$EXE" function-set delete --name textkit --remote "$SERVE" \
    --token "$ROOTACME" > "$WORK/sdelete.out" 2>&1; then
  cat "$WORK/sdelete.out" >&2
  fail "3: the tenant-bound root deleted a function set on serve"
fi
deny_case "3 delete" "$WORK/sdelete.out" "$WORK/serve/audit.log" "delete" \
  "global function set"
"$EXE" function-set list --remote "$SERVE" --token "$GLOBAL" \
  | grep -q "textkit" ||
  fail "3: the global root lost the ability to list function sets on serve"
"$EXE" function-set delete --name textkit --remote "$SERVE" --token "$GLOBAL" \
  > /dev/null 2>&1 ||
  fail "3: the global root could not delete its function set on serve"
pass "3. standalone serve enforces the same global function-set boundary"

echo "E2E-P126-GLOBAL-FUNCTION-SET-SCOPE: $PASS passed"
