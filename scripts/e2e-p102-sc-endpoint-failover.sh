#!/bin/bash
# E2E-P102-SC-ENDPOINT-FAILOVER: comma-separated control-plane endpoints as
# the client-side stand-in for a VIP.
#
#   1. two sc --ha processes on one shared data dir: first ACTIVE, second
#      STANDBY; a client using "--remote host1,host2" reaches the active.
#   2. a data node started with "--sc host1,host2" registers through the list.
#   3. the active is killed; the standby takes over; the SAME endpoint list
#      keeps working for topic create / metadata show / node registration
#      because the dead first endpoint is skipped.
#   4. the data plane keeps serving (produce/consume against the leader).
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p102.XXXXXX)"
PASS=0
P1="${MOONFLUX_P102_SC1_PORT:-19831}"
P2="${MOONFLUX_P102_SC2_PORT:-19832}"
SPU="${MOONFLUX_P102_SPU_PORT:-19833}"
SC1=""; SC2=""; SPU_PID=""
fail() { echo "E2E-P102-SC-ENDPOINT-FAILOVER FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P102-SC-ENDPOINT-FAILOVER PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  for pid in $SC1 $SC2 $SPU_PID; do kill -9 "$pid" 2>/dev/null; wait "$pid" 2>/dev/null; done
  rm -rf "$WORK"
}
trap cleanup EXIT
[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }
wait_for() {
  local i=0
  while [ "$i" -lt "${3:-100}" ]; do grep -qF "$2" "$1" 2>/dev/null && return 0; sleep 0.1; i=$((i + 1)); done
  return 1
}
LIST="127.0.0.1:$P1,127.0.0.1:$P2"
mkdir -p "$WORK/ha"
"$EXE" sc --ha --listen "127.0.0.1:$P1" --data-dir "$WORK/ha" > "$WORK/sc1.log" 2>&1 &
SC1=$!
wait_for "$WORK/sc1.log" "is ACTIVE" || { cat "$WORK/sc1.log" >&2; fail "1: first sc did not become ACTIVE"; }
"$EXE" sc --ha --listen "127.0.0.1:$P2" --data-dir "$WORK/ha" > "$WORK/sc2.log" 2>&1 &
SC2=$!
wait_for "$WORK/sc2.log" "is STANDBY" || { cat "$WORK/sc2.log" >&2; fail "1: second sc did not become STANDBY"; }

"$EXE" topic create --name events --partitions 1 --replication-factor 1 \
  --remote "$LIST" > "$WORK/topic.out" 2>&1 ||
  { cat "$WORK/topic.out" >&2; fail "1: topic create through endpoint list failed"; }
"$EXE" topic list --remote "$LIST" > "$WORK/show.out" 2>&1 ||
  { cat "$WORK/show.out" >&2; fail "1: topic list through endpoint list failed"; }
grep -q "^events	partitions=1	replication_factor=1$" "$WORK/show.out" ||
  { cat "$WORK/show.out" >&2; fail "1: topic list did not list the declared topic"; }
pass "1. active/standby sc --ha; endpoint list reaches the active for topic create and topic list"

"$EXE" spu --id spu-list --listen "127.0.0.1:$SPU" --data-dir "$WORK/spu" \
  --sc "$LIST" > "$WORK/spu.log" 2>&1 &
SPU_PID=$!
for _ in $(seq 1 100); do
  "$EXE" cluster nodes --remote "$LIST" 2>/dev/null | grep -q spu-list && break
  sleep 0.25
done
"$EXE" cluster nodes --remote "$LIST" 2>/dev/null | grep -q spu-list ||
  { cat "$WORK/spu.log" >&2; fail "2: data node did not register through the endpoint list"; }
pass "2. data node started with --sc host1,host2 registered through the list"

# ---- 3. kill the active; standby takes over; the same list works ----
kill -9 "$SC1" 2>/dev/null; wait "$SC1" 2>/dev/null || true; SC1=""
wait_for "$WORK/sc2.log" "is ACTIVE" 150 || { tail -5 "$WORK/sc2.log" >&2; fail "3: standby did not take over"; }
"$EXE" topic create --name events2 --partitions 1 --replication-factor 1 \
  --remote "$LIST" > "$WORK/topic2.out" 2>&1 ||
  { cat "$WORK/topic2.out" >&2; fail "3: topic create through list failed after active died"; }
"$EXE" topic list --remote "$LIST" > "$WORK/show2.out" 2>&1 ||
  { cat "$WORK/show2.out" >&2; fail "3: topic list through list failed after takeover"; }
grep -q "^events2	partitions=1	replication_factor=1$" "$WORK/show2.out" ||
  { cat "$WORK/show2.out" >&2; fail "3: new topic missing from promoted active metadata"; }
for _ in $(seq 1 100); do
  "$EXE" cluster nodes --remote "$LIST" 2>/dev/null | grep -q spu-list && break
  sleep 0.25
done
"$EXE" cluster nodes --remote "$LIST" 2>/dev/null | grep -q spu-list ||
  { cat "$WORK/spu.log" >&2; fail "3: data node did not re-register with the new active through the list"; }
pass "3. after killing the active, the same endpoint list works against the promoted standby"

# ---- 4. data plane still serves ----
LEADER=""
for _ in $(seq 1 80); do
  LEADER="$("$EXE" cluster leader --topic events --remote "$LIST" 2>/dev/null || true)"
  [ -n "$LEADER" ] && break
  sleep 0.25
done
[ -n "$LEADER" ] || { cat "$WORK/sc2.log" >&2; fail "4: no leader assigned for events"; }
printf 'still-here\n' > "$WORK/in.txt"
"$EXE" produce --topic events --file "$WORK/in.txt" --remote "$LEADER" > "$WORK/produce.out" 2>&1 ||
  { cat "$WORK/produce.out" >&2; fail "4: produce to the data leader failed"; }
"$EXE" consume --topic events --remote "$LEADER" > "$WORK/read.out" 2> "$WORK/read.err" ||
  { cat "$WORK/read.err" >&2; fail "4: consume from the data leader failed"; }
grep -q $'\tstill-here' "$WORK/read.out" || { cat "$WORK/read.out" >&2; fail "4: record not readable"; }
pass "4. data plane still served produce/consume after the control-plane failover"

echo "E2E-P102-SC-ENDPOINT-FAILOVER: $PASS passed"
