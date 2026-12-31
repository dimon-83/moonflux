#!/bin/bash
# E2E-P161-SC-GATEWAY: a stable TCP entry point for a control-plane pair.
# The gateway reads the active holder from the shared HA lease and forwards
# bytes to it; after the active SC dies and the standby takes over, new
# connections through the same address reach the new active SC. This is an
# application-level stable endpoint, not a kernel VIP.
#
#   1. two SCs share one data dir with --ha; one active, one standby. A
#      gateway listens on a third port and routes topic create to the active.
#   2. kill the active SC; wait for the standby to become active (lease
#      takeover), then the same gateway address accepts a new declaration.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p161.XXXXXX)"
PASS=0
PIDS=""
SC1_PORT="${MOONFLUX_P161_SC1_PORT:-19948}"
SC2_PORT="${MOONFLUX_P161_SC2_PORT:-19949}"
GW_PORT="${MOONFLUX_P161_GW_PORT:-19950}"

fail() { echo "E2E-P161-SC-GATEWAY FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P161-SC-GATEWAY PASS: $*"; PASS=$((PASS + 1)); }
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

wait_for() { # file text [tenths]
  local i=0
  while [ "$i" -lt "${3:-150}" ]; do
    grep -qF "$2" "$1" 2>/dev/null && return 0
    sleep 0.1; i=$((i + 1))
  done
  return 1
}
for port in "$SC1_PORT" "$SC2_PORT" "$GW_PORT"; do
  if lsof -i ":$port" -sTCP:LISTEN >/dev/null 2>&1; then
    fail "port $port is already in use; stop the process that owns it"
  fi
done
mkdir -p "$WORK/sc"
# ---- 1. two SCs + gateway; gateway reaches the active ---------------------
"$EXE" sc --ha --data-dir "$WORK/sc" --listen "127.0.0.1:$SC1_PORT" \
  > "$WORK/sc1.log" 2>&1 & SC1_PID=$!; PIDS="$PIDS $SC1_PID"
wait_for "$WORK/sc1.log" "ACTIVE" 150 ||
  { cat "$WORK/sc1.log"; fail "1: first SC never became active"; }
"$EXE" sc --ha --data-dir "$WORK/sc" --listen "127.0.0.1:$SC2_PORT" \
  > "$WORK/sc2.log" 2>&1 & SC2_PID=$!; PIDS="$PIDS $SC2_PID"
wait_for "$WORK/sc2.log" "standby" 150 ||
  { cat "$WORK/sc2.log"; fail "1: second SC never became standby"; }
"$EXE" gateway --listen "127.0.0.1:$GW_PORT" --ha-dir "$WORK/sc" \
  > "$WORK/gw.log" 2>&1 & PIDS="$PIDS $!"
wait_for "$WORK/gw.log" "gateway listening on" 150 ||
  { cat "$WORK/gw.log"; fail "1: gateway did not start"; }
"$EXE" topic create --name via-gw --partitions 1 --replication-factor 1 \
  --remote "127.0.0.1:$GW_PORT" > "$WORK/create1.out" 2>&1 ||
  { cat "$WORK/create1.out" "$WORK/gw.log"; fail "1: topic create through the gateway failed"; }
"$EXE" topic list --remote "127.0.0.1:$GW_PORT" > "$WORK/list1.out" 2>&1 ||
  { cat "$WORK/list1.out"; fail "1: topic list through the gateway failed"; }
grep -q "via-gw" "$WORK/list1.out" || { cat "$WORK/list1.out"; fail "1: declaration made through the gateway is missing"; }
grep -q "via-gw" "$WORK/sc1.log" || true
pass "1. gateway forwarded a declaration and listing to the active SC"

# ---- 2. active dies; standby takes over; same gateway address works --------
kill -9 "$SC1_PID" 2>/dev/null || fail "2: could not kill the active SC"
wait "$SC1_PID" 2>/dev/null || true
wait_for "$WORK/sc2.log" "ACTIVE" 200 ||
  { cat "$WORK/sc2.log"; fail "2: standby did not take over the lease"; }
OK=no
for _ in $(seq 1 100); do
  if "$EXE" topic create --name via-gw2 --partitions 1 --replication-factor 1 \
      --remote "127.0.0.1:$GW_PORT" > "$WORK/create2.out" 2>&1; then
    OK=yes; break
  fi
  sleep 0.1
done
[ "$OK" = "yes" ] ||
  { cat "$WORK/create2.out" "$WORK/gw.log" "$WORK/sc2.log"; fail "2: gateway did not route to the new active SC after failover"; }
"$EXE" topic list --remote "127.0.0.1:$GW_PORT" > "$WORK/list2.out" 2>&1 ||
  { cat "$WORK/list2.out"; fail "2: topic list through the gateway failed after failover"; }
grep -q "via-gw2" "$WORK/list2.out" || { cat "$WORK/list2.out"; fail "2: post-failover declaration is missing"; }
pass "2. after the active SC died, the standby took over and the same gateway address served a new declaration"

echo "E2E-P161-SC-GATEWAY: $PASS passed"
