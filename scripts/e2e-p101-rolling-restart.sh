#!/bin/bash
# E2E-P101-ROLLING-RESTART: restarting data nodes one at a time while a
# single-partition RF=2 topic keeps taking writes.
#
#   1. sc + 2 spu, RF=2 events: 2 records replicated, HW/LEO 2 2.
#   2. Restart the follower: the leader still accepts a write while it is
#      down; after the follower returns, HW catches up to 3 3 and the
#      segment bytes are identical.
#   3. Restart the leader: the control plane elects the surviving replica;
#      a write to the new leader succeeds; the old leader returns, rejoins
#      as a follower, both converge and HW reaches 5 5 with 5 records
#      readable from the current leader.
#
# This is a rolling-restart gate on one binary version, not a cross-version
# wire-compatibility test. During the leader restart there is a short window
# with no leader until the control plane promotes the survivor (no VIP/LB).
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p101.XXXXXX)"
PASS=0
SC_PORT="${MOONFLUX_P101_SC_PORT:-19821}"
A_PORT="${MOONFLUX_P101_A_PORT:-19822}"
B_PORT="${MOONFLUX_P101_B_PORT:-19823}"
A_PID=""; B_PID=""; SC_PID=""
fail() { echo "E2E-P101-ROLLING-RESTART FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P101-ROLLING-RESTART PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  for pid in $A_PID $B_PID $SC_PID; do kill -9 "$pid" 2>/dev/null; wait "$pid" 2>/dev/null; done
  rm -rf "$WORK"
}
trap cleanup EXIT
[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }

wait_for() {
  local i=0
  while [ "$i" -lt "${3:-100}" ]; do grep -qF "$2" "$1" 2>/dev/null && return 0; sleep 0.1; i=$((i + 1)); done
  return 1
}
leader() {
  local out=""
  for _ in $(seq 1 80); do
    out="$("$EXE" cluster leader --topic events --remote "127.0.0.1:$SC_PORT" 2>/dev/null || true)"
    [ -n "$out" ] && break
    sleep 0.25
  done
  printf '%s' "$out"
}
wait_hw_leo() {
  local out=""
  for _ in $(seq 1 100); do
    out="$("$EXE" cluster offsets --topic events --remote "$1" 2>/dev/null || true)"
    [ "$out" = "$2" ] && return 0
    sleep 0.25
  done
  return 1
}
parts() { cat "$1"/topics/events/partition-0/*.log 2>/dev/null; }
start_a() {
  "$EXE" spu --id spu-a --listen "127.0.0.1:$A_PORT" --data-dir "$WORK/spu-a" \
    --sc "127.0.0.1:$SC_PORT" >> "$WORK/spu-a.log" 2>&1 &
  A_PID=$!
}
start_b() {
  "$EXE" spu --id spu-b --listen "127.0.0.1:$B_PORT" --data-dir "$WORK/spu-b" \
    --sc "127.0.0.1:$SC_PORT" >> "$WORK/spu-b.log" 2>&1 &
  B_PID=$!
}
nodes_have() { "$EXE" cluster nodes --remote "127.0.0.1:$SC_PORT" 2>/dev/null | grep -q "$1"; }

"$EXE" sc --listen "127.0.0.1:$SC_PORT" --data-dir "$WORK/sc" > "$WORK/sc.log" 2>&1 &
SC_PID=$!
wait_for "$WORK/sc.log" "moonflux sc listening" || { cat "$WORK/sc.log" >&2; fail "setup: sc did not start"; }
start_a; start_b
for _ in $(seq 1 80); do nodes_have spu-a && nodes_have spu-b && break; sleep 0.25; done
nodes_have spu-a && nodes_have spu-b || { cat "$WORK/sc.log" >&2; fail "setup: nodes did not register"; }
"$EXE" topic create --name events --partitions 1 --replication-factor 2 \
  --remote "127.0.0.1:$SC_PORT" > "$WORK/topic.out" 2>&1 || { cat "$WORK/topic.out" >&2; fail "setup: topic create failed"; }
L="$(leader)"; [ -n "$L" ] || { cat "$WORK/sc.log" >&2; fail "setup: no leader"; }
if [ "$L" = "127.0.0.1:$A_PORT" ]; then L_DIR="$WORK/spu-a"; F_DIR="$WORK/spu-b"; F_PORT="$B_PORT"; F_LOG="$WORK/spu-b.log"; else L_DIR="$WORK/spu-b"; F_DIR="$WORK/spu-a"; F_PORT="$A_PORT"; F_LOG="$WORK/spu-a.log"; fi
printf 'r0\nr1\n' > "$WORK/in1.txt"
"$EXE" produce --topic events --file "$WORK/in1.txt" --remote "$L" > "$WORK/p1.out" 2>&1 || { cat "$WORK/p1.out" >&2; fail "1: initial produce failed"; }
wait_hw_leo "$L" "2 2" || fail "1: HW/LEO did not reach 2 2"
cmp -s <(parts "$L_DIR") <(parts "$F_DIR") || fail "1: replicas do not match"
pass "1. RF=2 topic replicated two records (HW/LEO 2 2)"

# ---- 2. restart the follower; leader keeps accepting ----
if [ "$F_DIR" = "$WORK/spu-a" ]; then kill -9 "$A_PID" 2>/dev/null; wait "$A_PID" 2>/dev/null || true; A_PID=""; else kill -9 "$B_PID" 2>/dev/null; wait "$B_PID" 2>/dev/null || true; B_PID=""; fi
printf 'r2\n' > "$WORK/in2.txt"
"$EXE" produce --topic events --file "$WORK/in2.txt" --remote "$L" > "$WORK/p2.out" 2>&1 || { cat "$WORK/p2.out" >&2; fail "2: produce while follower is down failed"; }
wait_hw_leo "$L" "2 3" || fail "2: HW should stay 2 while the follower is down (LEO 3)"
if [ "$F_DIR" = "$WORK/spu-a" ]; then start_a; else start_b; fi
wait_for "$F_LOG" "spu-$( [ "$F_DIR" = "$WORK/spu-a" ] && echo a || echo b )" 80 || true
for _ in $(seq 1 80); do nodes_have spu-a && nodes_have spu-b && break; sleep 0.25; done
wait_hw_leo "$L" "3 3" || fail "2: HW did not catch up to 3 3 after the follower returned"
cmp -s <(parts "$L_DIR") <(parts "$F_DIR") || fail "2: replicas do not match after follower restart"
pass "2. follower restarted: leader kept accepting, HW caught up, replicas identical"

# ---- 3. restart the leader; survivor is promoted and accepts ----
if [ "$L" = "127.0.0.1:$A_PORT" ]; then kill -9 "$A_PID" 2>/dev/null; wait "$A_PID" 2>/dev/null || true; A_PID=""; else kill -9 "$B_PID" 2>/dev/null; wait "$B_PID" 2>/dev/null || true; B_PID=""; fi
L2=""
for _ in $(seq 1 120); do
  L2="$("$EXE" cluster leader --topic events --remote "127.0.0.1:$SC_PORT" 2>/dev/null || true)"
  [ -n "$L2" ] && [ "$L2" != "$L" ] && break
  L2=""
  sleep 0.25
done
[ -n "$L2" ] || { cat "$WORK/sc.log" >&2; fail "3: no new leader after the old leader stopped"; }
printf 'r3\nr4\n' > "$WORK/in3.txt"
"$EXE" produce --topic events --file "$WORK/in3.txt" --remote "$L2" > "$WORK/p3.out" 2>&1 || { cat "$WORK/p3.out" >&2; fail "3: produce to the new leader failed"; }
OK=0
for _ in $(seq 1 80); do
  OFF="$("$EXE" cluster offsets --topic events --remote "$L2" 2>/dev/null || true)"
  set -- $OFF
  if [ "${2:-}" = "5" ] && [ "${1:-5}" -lt 5 ] 2>/dev/null; then OK=1; break; fi
  sleep 0.25
done
[ "$OK" = "1" ] || fail "3: new leader did not reach LEO=5 while keeping HW below 5 with the old leader down"
# bring the old leader back
if [ "$L" = "127.0.0.1:$A_PORT" ]; then start_a; else start_b; fi
for _ in $(seq 1 100); do nodes_have spu-a && nodes_have spu-b && break; sleep 0.25; done
wait_hw_leo "$L2" "5 5" || fail "3: HW/LEO did not reach 5 5 after the old leader returned"
cmp -s <(parts "$WORK/spu-a") <(parts "$WORK/spu-b") || fail "3: replicas do not match after leader restart"
"$EXE" consume --topic events --remote "$L2" > "$WORK/read.out" 2> "$WORK/read.err" || { cat "$WORK/read.err" >&2; fail "3: consume from the new leader failed"; }
for want in r0 r1 r2 r3 r4; do
  grep -q $"\t$want" "$WORK/read.out" || { cat "$WORK/read.out" >&2; fail "3: record $want is missing after rolling restart"; }
done
pass "3. leader restarted: survivor promoted, old leader rejoined, all 5 records readable and replicas identical"

echo "E2E-P101-ROLLING-RESTART: $PASS passed"
