#!/bin/bash
# E2E-P127-CLUSTER-VIEW-SCOPE: the cluster-wide node placement view and node
# drain are infrastructure operations, not tenant namespaces. A credential
# bound to a tenant may not read the node view or drain a node.
#
#   1. with an authenticated SC and an actual registered spu, the global root's
#      `cluster nodes` sees it; the acme-bound root is refused with code 10 and
#      an audit record carrying scope=cluster-view, action=nodes.
#   2. `cluster drain --status` is refused to the tenant-bound root with code
#      10 and action=drain; the global root's status query succeeds. The drain
#      guard runs before the node address is parsed or the placement changes.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p127.XXXXXX)"
PASS=0
PIDS=""

fail() { echo "E2E-P127-CLUSTER-VIEW-SCOPE FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P127-CLUSTER-VIEW-SCOPE PASS: $*"; PASS=$((PASS + 1)); }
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
  {"name":"nodeglobal","token":"node-global-secret","role":"node"}
 ]}
JSON
ROOTACME="root-acme-secret-1"
GLOBAL="root-global-123456"
NODEGLOBAL="node-global-secret"

wait_for() { # file text [tenths]
  local i=0
  while [ "$i" -lt "${3:-150}" ]; do
    grep -qF "$2" "$1" 2>/dev/null && return 0
    sleep 0.1; i=$((i + 1))
  done
  return 1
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

"$EXE" spu --id spu-a --listen 127.0.0.1:0 --data-dir "$WORK/spu" \
  --sc "$SC" --token "$NODEGLOBAL" > "$WORK/spu.log" 2>&1 & PIDS="$PIDS $!"
wait_for "$WORK/spu.log" "listening on" 150 ||
  { cat "$WORK/spu.log" >&2; fail "setup: spu did not start"; }
NODES=""
for _ in $(seq 1 120); do
  NODES="$("$EXE" cluster nodes --remote "$SC" --token "$GLOBAL" 2>/dev/null || true)"
  case "$NODES" in *spu-a*) break ;; esac
  sleep 0.25
done
case "$NODES" in
  *spu-a*) ;;
  *) cat "$WORK/sc.log" >&2; fail "setup: the spu did not register with the authenticated SC" ;;
esac

# ---- 1. cluster node view ---------------------------------------------------
"$EXE" cluster nodes --remote "$SC" --token "$GLOBAL" > "$WORK/nodes-global.out" 2>&1 ||
  { cat "$WORK/nodes-global.out" >&2; fail "1: the global root could not read the node view"; }
grep -q "spu-a" "$WORK/nodes-global.out" ||
  { cat "$WORK/nodes-global.out" >&2; fail "1: the global root's node view did not include the registered spu"; }
if "$EXE" cluster nodes --remote "$SC" --token "$ROOTACME" \
    > "$WORK/nodes-tenant.out" 2>&1; then
  cat "$WORK/nodes-tenant.out" >&2
  fail "1: the tenant-bound root read the global cluster node view"
fi
grep -Eq 'code[ =]10' "$WORK/nodes-tenant.out" &&
  grep -q "global cluster node view" "$WORK/nodes-tenant.out" ||
  { cat "$WORK/nodes-tenant.out" >&2; fail "1: tenant-bound node view was not refused with the global-view reason"; }
grep -q '"scope":"cluster-view","action":"nodes"' "$WORK/sc/audit.log" ||
  { cat "$WORK/sc/audit.log" >&2; fail "1: the node-view denial was not audited with scope=cluster-view/action=nodes"; }
pass "1. cluster nodes is global-root only; a tenant-bound root is refused with code 10 and audited"

# ---- 2. node drain ----------------------------------------------------------
ADDR="$(printf '%s\n' "$NODES" | awk -F '\t' '/spu-a/ {print $2; exit}')"
[ -n "$ADDR" ] || { printf '%s\n' "$NODES" >&2; fail "2: could not parse the spu address"; }
if "$EXE" cluster drain --node "$ADDR" --status --remote "$SC" \
    --token "$ROOTACME" > "$WORK/drain-tenant.out" 2>&1; then
  cat "$WORK/drain-tenant.out" >&2
  fail "2: the tenant-bound root queried the global node drain"
fi
grep -Eq 'code[ =]10' "$WORK/drain-tenant.out" &&
  grep -q "global cluster node view or placement" "$WORK/drain-tenant.out" ||
  { cat "$WORK/drain-tenant.out" >&2; fail "2: tenant-bound drain status was not refused with the global-placement reason"; }
grep -q '"scope":"cluster-view","action":"drain"' "$WORK/sc/audit.log" ||
  { cat "$WORK/sc/audit.log" >&2; fail "2: the drain denial was not audited with scope=cluster-view/action=drain"; }
"$EXE" cluster drain --node "$ADDR" --status --remote "$SC" --token "$GLOBAL" \
  > "$WORK/drain-global.out" 2>&1 ||
  { cat "$WORK/drain-global.out" >&2; fail "2: the global root could not query node drain status"; }
grep -q "active=false led=0 pending=0" "$WORK/drain-global.out" ||
  { cat "$WORK/drain-global.out" >&2; fail "2: the global root's drain status was not the expected empty state"; }
pass "2. node drain is global-root only; tenant-bound status is refused before the node address is handled"

echo "E2E-P127-CLUSTER-VIEW-SCOPE: $PASS passed"
