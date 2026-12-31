#!/bin/bash
# E2E-P118-ONLINE-DRAIN: an operator can hand a data node's leadership to
# caught-up replicas without stopping the node.
#
#   1. `cluster drain --node <leader> --wait` hands the RF=2 partition from
#      the old leader to the other replica: the old process is still alive,
#      the command reports led=0/pending=0, a new leader is visible, writes
#      succeed there, and both replicas converge byte for byte.
#   2. The drain survives a control-plane restart. While the node is still
#      drained, the new leader is killed: the drained node is NOT re-elected,
#      so the partition has no leader. The drained node also refuses a write
#      as leader. `--cancel` makes it eligible again; it becomes leader,
#      accepts a write, and catches the restarted replica up to byte-identical
#      logs.
#   3. A node leading a partition with no other online replica cannot be
#      drained: the request is refused by name, the leader is unchanged and
#      still accepts writes.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
EXE="${MOONFLUX_EXE:-$ROOT/_build/native/debug/build/apps/moonflux/moonflux.exe}"
WORK="$(mktemp -d /tmp/moonflux-p118.XXXXXX)"
PASS=0
SC_PORT="${MOONFLUX_P118_SC_PORT:-19871}"
A_PORT="${MOONFLUX_P118_A_PORT:-19872}"
B_PORT="${MOONFLUX_P118_B_PORT:-19873}"
A_ADDR="127.0.0.1:$A_PORT"
B_ADDR="127.0.0.1:$B_PORT"
SC_PID=""; A_PID=""; B_PID=""
fail() { echo "E2E-P118-ONLINE-DRAIN FAIL: $*" >&2; exit 1; }
pass() { echo "E2E-P118-ONLINE-DRAIN PASS: $*"; PASS=$((PASS + 1)); }
cleanup() {
  for pid in $A_PID $B_PID $SC_PID; do
    [ -n "$pid" ] && kill -9 "$pid" 2>/dev/null || true
    [ -n "$pid" ] && wait "$pid" 2>/dev/null || true
  done
  [ -n "$WORK" ] && rm -rf "$WORK"
}
trap cleanup EXIT
[ -x "$EXE" ] || { echo "missing $EXE (build first)" >&2; exit 1; }

wait_for() {
  local i=0
  while [ "$i" -lt "${3:-100}" ]; do grep -qF "$2" "$1" 2>/dev/null && return 0; sleep 0.1; i=$((i + 1)); done
  return 1
}
nodes_have() { "$EXE" cluster nodes --remote "127.0.0.1:$SC_PORT" 2>/dev/null | grep -q "$1"; }
leader() {
  local out=""
  for _ in $(seq 1 80); do
    out="$("$EXE" cluster leader --topic events --remote "127.0.0.1:$SC_PORT" 2>/dev/null || true)"
    [ -n "$out" ] && break
    out=""
    sleep 0.25
  done
  printf '%s' "$out"
}
solo_leader() {
  "$EXE" cluster leader --topic solo --remote "127.0.0.1:$SC_PORT" 2>/dev/null || true
}
wait_hw_leo() {
  local out=""
  for _ in $(seq 1 120); do
    out="$("$EXE" cluster offsets --topic events --remote "$1" 2>/dev/null || true)"
    [ "$out" = "$2" ] && return 0
    sleep 0.25
  done
  return 1
}
parts() { cat "$1"/topics/events/partition-0/*.log 2>/dev/null; }
start_sc() {
  "$EXE" sc --listen "127.0.0.1:$SC_PORT" --data-dir "$WORK/sc" >> "$WORK/sc.log" 2>&1 &
  SC_PID=$!
  wait_for "$WORK/sc.log" "moonflux sc listening" || { cat "$WORK/sc.log" >&2; fail "sc did not start"; }
}
start_a() {
  "$EXE" spu --id spu-a --listen "$A_ADDR" --data-dir "$WORK/spu-a" \
    --sc "127.0.0.1:$SC_PORT" >> "$WORK/spu-a.log" 2>&1 &
  A_PID=$!
}
start_b() {
  "$EXE" spu --id spu-b --listen "$B_ADDR" --data-dir "$WORK/spu-b" \
    --sc "127.0.0.1:$SC_PORT" >> "$WORK/spu-b.log" 2>&1 &
  B_PID=$!
}
pid_of() {
  if [ "$1" = "$A_ADDR" ]; then printf '%s' "$A_PID"; else printf '%s' "$B_PID"; fi
}
killed() {
  if [ "$1" = "$A_ADDR" ]; then kill -9 "$A_PID" 2>/dev/null || true; wait "$A_PID" 2>/dev/null || true; A_PID=""
  else kill -9 "$B_PID" 2>/dev/null || true; wait "$B_PID" 2>/dev/null || true; B_PID=""; fi
}

# ---- setup: SC + two data nodes, one RF=2 partition ----------------------
start_sc
start_a; start_b
for _ in $(seq 1 100); do nodes_have spu-a && nodes_have spu-b && break; sleep 0.25; done
nodes_have spu-a && nodes_have spu-b || { cat "$WORK/sc.log" >&2; fail "setup: nodes did not register"; }
"$EXE" topic create --name events --partitions 1 --replication-factor 2 \
  --remote "127.0.0.1:$SC_PORT" > "$WORK/topic.out" 2>&1 || { cat "$WORK/topic.out" >&2; fail "setup: topic create failed"; }
L="$(leader)"; [ -n "$L" ] || { cat "$WORK/sc.log" >&2; fail "setup: no leader"; }
printf 'e0\ne1\ne2\n' > "$WORK/in0.txt"
"$EXE" produce --topic events --file "$WORK/in0.txt" --remote "$L" > "$WORK/p0.out" 2>&1 || { cat "$WORK/p0.out" >&2; fail "setup: initial produce failed"; }
wait_hw_leo "$L" "3 3" || fail "setup: HW/LEO did not reach 3 3"
cmp -s <(parts "$WORK/spu-a") <(parts "$WORK/spu-b") || fail "setup: replicas do not match"

# ---- 1. drain the leader while it keeps running -------------------------
DRAIN_OUT="$("$EXE" cluster drain --node "$L" --wait --remote "127.0.0.1:$SC_PORT" 2>&1)" ||
  { printf '%s\n' "$DRAIN_OUT" >&2; fail "1: draining the leader was refused"; }
printf '%s\n' "$DRAIN_OUT" | grep -q "active=true led=0 pending=0" ||
  { printf '%s\n' "$DRAIN_OUT" >&2; fail "1: --wait returned before the handoff completed"; }
kill -0 "$(pid_of "$L")" 2>/dev/null || fail "1: draining stopped the old leader process"
L2=""
for _ in $(seq 1 120); do
  L2="$("$EXE" cluster leader --topic events --remote "127.0.0.1:$SC_PORT" 2>/dev/null || true)"
  [ -n "$L2" ] && [ "$L2" != "$L" ] && break
  L2=""
  sleep 0.25
done
[ -n "$L2" ] || { cat "$WORK/sc.log" >&2; fail "1: no new leader after the drain"; }
printf 'e3\ne4\n' > "$WORK/in1.txt"
"$EXE" produce --topic events --file "$WORK/in1.txt" --remote "$L2" > "$WORK/p1.out" 2>&1 || { cat "$WORK/p1.out" >&2; fail "1: the new leader could not take a write"; }
wait_hw_leo "$L2" "5 5" || fail "1: HW/LEO did not reach 5 5 after the handoff"
cmp -s <(parts "$WORK/spu-a") <(parts "$WORK/spu-b") || fail "1: replicas do not match after the handoff"
"$EXE" consume --topic events --remote "$L2" > "$WORK/read1.out" 2> "$WORK/read1.err" || { cat "$WORK/read1.err" >&2; fail "1: consume from the new leader failed"; }
for want in e0 e1 e2 e3 e4; do
  grep -q $"\t$want" "$WORK/read1.out" || { cat "$WORK/read1.out" >&2; fail "1: record $want is missing after the drain"; }
done
grep -q "stepped down:" "$WORK/spu-a.log" "$WORK/spu-b.log" ||
  fail "1: the old leader never logged that it stepped down"
pass "1. drain handed leadership to the other replica while the old leader kept running; writes and logs converged"

# ---- 2. a drained node stays excluded across a control-plane restart -----
# Restarting SC must reload the drain: if the mark were only in memory, the
# old leader could be elected again while the operator is still draining it.
kill -9 "$SC_PID" 2>/dev/null || true
wait "$SC_PID" 2>/dev/null || true
SC_PID=""
start_sc
for _ in $(seq 1 100); do nodes_have spu-a && nodes_have spu-b && break; sleep 0.25; done
nodes_have spu-a && nodes_have spu-b || { cat "$WORK/sc.log" >&2; fail "2: nodes did not re-register after the SC restart"; }
STATUS_OUT="$("$EXE" cluster drain --node "$L" --status --remote "127.0.0.1:$SC_PORT" 2>&1)" ||
  { printf '%s\n' "$STATUS_OUT" >&2; fail "2: drain status failed after the SC restart"; }
printf '%s\n' "$STATUS_OUT" | grep -q "active=true led=0 pending=0" ||
  { printf '%s\n' "$STATUS_OUT" >&2; fail "2: the drain was lost across the SC restart"; }

# ---- 2b. a drained node is excluded from elections until --cancel -------
killed "$L2"
NO_LEADER=0
for _ in $(seq 1 120); do
  CUR="$("$EXE" cluster leader --topic events --remote "127.0.0.1:$SC_PORT" 2>/dev/null || true)"
  if [ -z "$CUR" ]; then
    sleep 0.5
    CUR2="$("$EXE" cluster leader --topic events --remote "127.0.0.1:$SC_PORT" 2>/dev/null || true)"
    if [ -z "$CUR2" ]; then NO_LEADER=1; break; fi
  fi
  sleep 0.25
done
[ "$NO_LEADER" = "1" ] || { cat "$WORK/sc.log" >&2; fail "2: the draining node was re-elected after the new leader died"; }
printf 'e5\n' > "$WORK/in2.txt"
if "$EXE" produce --topic events --file "$WORK/in2.txt" --remote "$L" > "$WORK/p2.out" 2>&1; then
  cat "$WORK/p2.out" >&2
  fail "2: the drained follower accepted a write as if it were leader"
fi
CANCEL_OUT="$("$EXE" cluster drain --node "$L" --cancel --remote "127.0.0.1:$SC_PORT" 2>&1)" ||
  { printf '%s\n' "$CANCEL_OUT" >&2; fail "2: --cancel was refused after the handoff finished"; }
READY=""
for _ in $(seq 1 120); do
  READY="$("$EXE" cluster leader --topic events --remote "127.0.0.1:$SC_PORT" 2>/dev/null || true)"
  [ "$READY" = "$L" ] && break
  READY=""
  sleep 0.25
done
[ "$READY" = "$L" ] || { cat "$WORK/sc.log" >&2; fail "2: the cancelled node did not become eligible for leadership again"; }
"$EXE" produce --topic events --file "$WORK/in2.txt" --remote "$L" > "$WORK/p2b.out" 2>&1 || { cat "$WORK/p2b.out" >&2; fail "2: the restored leader could not write"; }
if [ "$L2" = "$A_ADDR" ]; then start_a; else start_b; fi
for _ in $(seq 1 100); do nodes_have spu-a && nodes_have spu-b && break; sleep 0.25; done
wait_hw_leo "$L" "6 6" || fail "2: HW/LEO did not reach 6 6 after the cancelled node took over and the replica returned"
cmp -s <(parts "$WORK/spu-a") <(parts "$WORK/spu-b") || fail "2: replicas do not match after cancel and restart"
pass "2. drain survived an SC restart; the drained node stayed out of the election, refused writes, then led again after --cancel"

# ---- 3. a partition without a replacement refuses the whole drain --------
"$EXE" topic create --name solo --partitions 1 --replication-factor 1 \
  --remote "127.0.0.1:$SC_PORT" > "$WORK/solo.out" 2>&1 || { cat "$WORK/solo.out" >&2; fail "3: creating the RF=1 topic failed"; }
S="$(solo_leader)"
[ -n "$S" ] || { cat "$WORK/sc.log" >&2; fail "3: the RF=1 topic has no leader"; }
if "$EXE" cluster drain --node "$S" --remote "127.0.0.1:$SC_PORT" > "$WORK/drain-solo.out" 2>&1; then
  cat "$WORK/drain-solo.out" >&2
  fail "3: draining a node whose partition has no replacement was accepted"
fi
grep -q "no eligible online replacement for solo\[0\]" "$WORK/drain-solo.out" ||
  { cat "$WORK/drain-solo.out" >&2; fail "3: the refusal did not name the blocking partition"; }
[ "$(solo_leader)" = "$S" ] || fail "3: the refused drain still moved solo's leader"
printf 's0\n' > "$WORK/in3.txt"
"$EXE" produce --topic solo --file "$WORK/in3.txt" --remote "$S" > "$WORK/p3.out" 2>&1 || { cat "$WORK/p3.out" >&2; fail "3: the RF=1 leader stopped accepting writes after the refused drain"; }
pass "3. a drain with no eligible online replacement was refused by name and changed nothing"

echo "E2E-P118-ONLINE-DRAIN: $PASS passed"
