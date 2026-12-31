#!/bin/bash
# E2E-P146-TENANT-NODE-INFRA: a Node credential bound to a tenant is not a
# cluster-wide data node. It is refused the node infrastructure commands before
# any payload is parsed, while an unbound Node credential keeps replicating.
#
#   1. authenticated SC with a global Node credential: a data node registers,
#      a topic is created, records are produced and offsets advance.
#   2. with a tenant-bound Node credential, an independent probe sends each of
#      REGISTER, HEARTBEAT, LEADER, SYNC_FETCH, SYNC_ACK, CONFIRM, SYNC_DIGEST
#      and SYNC_SURVIVOR with an empty payload: every command is refused with
#      code 10 naming tenant acme and the requirement for an unbound Node; no
#      node is added.
#   3. a data node launched with the tenant-bound credential never registers;
#      the unbound node keeps serving. The same tenant-bound Node credential
#      can still report a run inside its tenant's run_prefix, showing worker/
#      report commands were not swept into the infrastructure boundary.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
PROBE="$ROOT/scripts/mfs_probe.py"
WORK="$(mktemp -d /tmp/moonflux-p146.XXXXXX)"
PASS=0
PIDS=""
SC_PORT="${MOONFLUX_P146_SC_PORT:-19935}"
OK_PORT="${MOONFLUX_P146_OK_PORT:-19936}"
BAD_PORT="${MOONFLUX_P146_BAD_PORT:-19937}"
ROOT_TOKEN="root-token-123456"
NODE_OK="node-ok-secret-1"
NODE_ACME="node-acme-secret-1"
ROOT_ACME="root-acme-secret-1"

fail() { echo "E2E-P146-TENANT-NODE-INFRA FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P146-TENANT-NODE-INFRA PASS: $*"; PASS=$((PASS + 1)); }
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
[ -f "$PROBE" ] || { echo "missing $PROBE" >&2; exit 1; }

wait_for() { # file text [tenths]
  local i=0
  while [ "$i" -lt "${3:-150}" ]; do
    grep -qF "$2" "$1" 2>/dev/null && return 0
    sleep 0.1; i=$((i + 1))
  done
  return 1
}
wait_nodes() {
  for _ in $(seq 1 140); do
    NODES="$("$EXE" cluster nodes --remote "$SC" --token "$ROOT_TOKEN" 2>/dev/null || true)"
    case "$NODES" in *"$1"*) return 0 ;; esac
    sleep 0.25
  done
  return 1
}
wait_offsets() { # expected
  local out=""
  for _ in $(seq 1 80); do
    out="$("$EXE" cluster offsets --topic t --partition 0 --remote "$LEADER" --token "$ROOT_TOKEN" 2>/dev/null || true)"
    [ "$out" = "$1" ] && { printf '%s' "$out"; return 0; }
    sleep 0.25
  done
  printf '%s' "$out"
  return 1
}

for port in "$SC_PORT" "$OK_PORT" "$BAD_PORT"; do
  if lsof -i ":$port" -sTCP:LISTEN >/dev/null 2>&1; then
    fail "port $port is already in use; stop the process that owns it"
  fi
done
SC="127.0.0.1:$SC_PORT"
OK="127.0.0.1:$OK_PORT"
BAD="127.0.0.1:$BAD_PORT"
mkdir -p "$WORK/sc"
cat > "$WORK/sc/auth.json" <<'JSON'
{"tenants":{"acme":{"run_prefix":"acme-"}},
 "credentials":[
   {"name":"root","token":"root-token-123456","role":"root"},
   {"name":"nodeglobal","token":"node-ok-secret-1","role":"node"},
   {"name":"nodeacme","token":"node-acme-secret-1","role":"node","tenant":"acme"},
   {"name":"rootacme","token":"root-acme-secret-1","role":"root","tenant":"acme"}
 ]}
JSON
"$EXE" sc --listen "$SC" --data-dir "$WORK/sc" > "$WORK/sc.log" 2>&1 & PIDS="$PIDS $!"
wait_for "$WORK/sc.log" "moonflux sc listening" 150 ||
  { cat "$WORK/sc.log"; fail "setup: sc did not start"; }
"$EXE" spu --id spu-ok --listen "$OK" --data-dir "$WORK/ok" --sc "$SC" \
  --token "$NODE_OK" > "$WORK/ok.log" 2>&1 & PIDS="$PIDS $!"
wait_for "$WORK/ok.log" "listening on" 150 ||
  { cat "$WORK/ok.log"; fail "setup: spu-ok did not start"; }
wait_nodes spu-ok || { cat "$WORK/sc.log"; fail "setup: unbound Node did not register"; }
"$EXE" topic create --name t --partitions 1 --replication-factor 1 \
  --remote "$SC" --token "$ROOT_TOKEN" > "$WORK/topic.out" 2>&1 ||
  { cat "$WORK/topic.out"; fail "setup: topic create failed"; }
LEADER=""
for _ in $(seq 1 120); do
  LEADER="$("$EXE" cluster leader --topic t --partition 0 --remote "$SC" --token "$ROOT_TOKEN" 2>/dev/null || true)"
  [ -n "$LEADER" ] && break
  sleep 0.25
done
[ -n "$LEADER" ] || { cat "$WORK/sc.log"; fail "setup: topic t has no leader"; }
printf 'r1\nr2\n' > "$WORK/rec.txt"
"$EXE" produce --topic t --partition 0 --file "$WORK/rec.txt" \
  --remote "$LEADER" --token "$ROOT_TOKEN" > "$WORK/prod.out" 2>&1 ||
  { cat "$WORK/prod.out"; fail "1: produce through the unbound node failed"; }
OUT="$(wait_offsets "2 2")"
[ "$OUT" = "2 2" ] || { cat "$WORK/sc.log"; fail "1: unbound node did not replicate to 2 2 (got $OUT)"; }
pass "1. an unbound Node credential registered, a topic got a leader, and two records reached offsets 2 2"

# ---- 2. every Node infrastructure command is refused before payload parse ---
"$EXE" cluster nodes --remote "$SC" --token "$ROOT_TOKEN" > "$WORK/nodes-before.out" 2>&1
for cmd in 7 8 10 11 12 14 43 45; do
  python3 "$PROBE" "$SC" --cmd "$cmd" --token "$NODE_ACME" --payload "" \
    > "$WORK/probe-$cmd.out" 2>&1
  grep -q "REFUSED 10:" "$WORK/probe-$cmd.out" ||
    { cat "$WORK/probe-$cmd.out" >&2; fail "2: tenant-bound Node was not refused code 10 for command $cmd"; }
  grep -q "bound to tenant acme" "$WORK/probe-$cmd.out" &&
    grep -q "cluster node infrastructure command $cmd" "$WORK/probe-$cmd.out" &&
    grep -q "unbound Node credential" "$WORK/probe-$cmd.out" ||
    { cat "$WORK/probe-$cmd.out" >&2; fail "2: the refusal for command $cmd did not name the tenant and the unbound-Node requirement"; }
done
# a tenant-bound Root is also not a data node: it cannot register or forge
# replication/election commands (LEADER alone remains readable to it).
for cmd in 7 8 11 12 14 43 45; do
  python3 "$PROBE" "$SC" --cmd "$cmd" --token "$ROOT_ACME" --payload "" \
    > "$WORK/probe-root-$cmd.out" 2>&1
  grep -q "REFUSED 10:" "$WORK/probe-root-$cmd.out" ||
    { cat "$WORK/probe-root-$cmd.out" >&2; fail "2: tenant-bound Root was not refused code 10 for command $cmd"; }
  grep -q "bound to tenant acme" "$WORK/probe-root-$cmd.out" &&
    grep -q "cluster node infrastructure command $cmd" "$WORK/probe-root-$cmd.out" &&
    grep -q "unbound Node credential" "$WORK/probe-root-$cmd.out" ||
    { cat "$WORK/probe-root-$cmd.out" >&2; fail "2: the Root refusal for command $cmd did not name the tenant and the unbound-Node requirement"; }
done
"$EXE" cluster nodes --remote "$SC" --token "$ROOT_TOKEN" > "$WORK/nodes-after.out" 2>&1
cmp -s "$WORK/nodes-before.out" "$WORK/nodes-after.out" ||
  { cat "$WORK/nodes-after.out" >&2; fail "2: refused infrastructure commands changed the node table"; }
pass "2. tenant-bound Node REGISTER/HEARTBEAT/LEADER/SYNC_FETCH/SYNC_ACK/CONFIRM/SYNC_DIGEST/SYNC_SURVIVOR and tenant-bound Root registration/replication/confirm are all refused code 10 before payload parse, naming tenant acme and the unbound-Node requirement"

# ---- 3. a tenant-bound spu never registers; run reports still work ----------
"$EXE" spu --id spu-bad --listen "$BAD" --data-dir "$WORK/bad" --sc "$SC" \
  --token "$NODE_ACME" > "$WORK/bad.log" 2>&1 & PIDS="$PIDS $!"
sleep 1.5
"$EXE" cluster nodes --remote "$SC" --token "$ROOT_TOKEN" > "$WORK/nodes-bad.out" 2>&1
if grep -q "spu-bad" "$WORK/nodes-bad.out"; then
  cat "$WORK/nodes-bad.out" >&2
  fail "3: a data node launched with a tenant-bound Node credential registered"
fi
grep -q "spu-ok" "$WORK/nodes-bad.out" ||
  { cat "$WORK/nodes-bad.out" >&2; fail "3: the unbound node disappeared while the tenant-bound one was refused"; }
OUT="$("$EXE" cluster offsets --topic t --partition 0 --remote "$LEADER" --token "$ROOT_TOKEN" 2>/dev/null || true)"
[ "$OUT" = "2 2" ] || { cat "$WORK/sc.log"; fail "3: the unbound node's offsets changed to $OUT"; }
python3 "$PROBE" "$SC" --cmd 38 --token "$NODE_ACME" \
  --payload "run:acme-r1|acme-task|7|some-host|4321|/tmp/acme|3|0" \
  > "$WORK/run.out" 2>&1 ||
  { cat "$WORK/run.out" >&2; fail "3: a tenant-bound Node could not report a run in its run_prefix"; }
grep -q "ACCEPTED" "$WORK/run.out" ||
  { cat "$WORK/run.out" >&2; fail "3: the tenant-prefixed run report was not accepted"; }
"$EXE" run list --remote "$SC" --token "$ROOT_TOKEN" | grep -q '^acme-r1'$'\t' ||
  { "$EXE" run list --remote "$SC" --token "$ROOT_TOKEN" >&2; fail "3: the accepted run report did not appear"; }
pass "3. a data node using the tenant-bound credential never registered; the unbound node kept serving, and a tenant-prefixed run report from that Node credential is still accepted"

echo "E2E-P146-TENANT-NODE-INFRA: $PASS passed"
